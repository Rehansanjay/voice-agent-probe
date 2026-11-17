"""Same Pipecat agent, same questions, three ways in. How much does each path add?

    python ab.py direct  --runs 3     # probe talks Twilio's websocket protocol straight to the agent, no network
    python ab.py webrtc  --runs 3     # probe connects with WebRTC (aiortc) on this machine
    python ab.py phone   --runs 3     # probe phones the agent's Twilio number (not validated yet)

Run from this folder with Pipecat 1.15 installed with the webrtc and silero
extras, plus the probe's requirements. Results go to ./results.

Every arm runs voice-agent-probe's own script (greeting, simple question, long
question, barge-in) and its own speech detector, timed from the audio as it
arrives at the caller. The agent's UserBotLatencyObserver numbers are logged for
the same turns, so "what Pipecat reports" sits next to "what the caller hears".

Agent: Deepgram STT, an OpenAI-compatible LLM, Deepgram TTS, Silero VAD, the same
code for every arm. Telephony arms run the pipeline at 8 kHz, WebRTC at 16k in /
24k out, as a real deployment of each would.
"""

from __future__ import annotations

import argparse
import asyncio
import audioop
import base64
import fractions
import json
import os
import sys
import time
from collections import deque
from dataclasses import asdict
from pathlib import Path
from xml.sax.saxutils import quoteattr

HERE = Path(__file__).parent
PROBE = Path(os.environ.get("PROBE_DIR", HERE.parent.parent))  # the voice-agent-probe checkout
sys.path.insert(0, str(PROBE))

import aiohttp  # noqa: E402
import av  # noqa: E402
import numpy as np  # noqa: E402
from dotenv import load_dotenv  # noqa: E402
from fastapi import Request, Response, WebSocket  # noqa: E402
from loguru import logger  # noqa: E402

load_dotenv(PROBE / ".env")  # DEEPGRAM_API_KEY, OPENAI_API_KEY (+ OPENAI_BASE_URL, LLM_MODEL)

from pipecat.audio.vad.silero import SileroVADAnalyzer  # noqa: E402
from pipecat.frames.frames import TTSSpeakFrame  # noqa: E402
from pipecat.observers.user_bot_latency_observer import UserBotLatencyObserver  # noqa: E402
from pipecat.pipeline.pipeline import Pipeline  # noqa: E402
from pipecat.pipeline.worker import PipelineParams, PipelineWorker  # noqa: E402
from pipecat.processors.aggregators.llm_context import LLMContext  # noqa: E402
from pipecat.processors.aggregators.llm_response_universal import (  # noqa: E402
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.serializers.twilio import TwilioFrameSerializer  # noqa: E402
from pipecat.services.deepgram.stt import DeepgramSTTService  # noqa: E402
from pipecat.services.deepgram.tts import DeepgramTTSService  # noqa: E402
from pipecat.services.openai.llm import OpenAILLMService  # noqa: E402
from pipecat.transports.base_transport import TransportParams  # noqa: E402
from pipecat.transports.smallwebrtc.request_handler import (  # noqa: E402
    SmallWebRTCRequest,
    SmallWebRTCRequestHandler,
)
from pipecat.transports.smallwebrtc.transport import SmallWebRTCTransport  # noqa: E402
from pipecat.transports.websocket.fastapi import (  # noqa: E402
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.workers.runner import WorkerRunner  # noqa: E402

import probe.call as pc  # noqa: E402
from probe.detector import RATE  # noqa: E402
from probe.providers import Twilio  # noqa: E402

SYSTEM = (
    "You are a friendly assistant on a voice call. You help people book appointments "
    "and answer questions about how booking works. Answer in plain spoken sentences, "
    "no lists or symbols. Keep simple answers to one or two sentences; when asked to "
    "explain step by step, give a few sentences."
)
GREETING = "Hi, thanks for calling. How can I help you today?"
PORT = 8765

observed: list[dict] = []  # UserBotLatencyObserver output, per arm and turn
current_arm = {"name": "?", "call": 0}


# ------------------------------------------------------------------ the agent

def make_worker(transport, in_rate: int, out_rate: int) -> PipelineWorker:
    current_arm["call"] += 1
    call_no = current_arm["call"]
    stt = DeepgramSTTService(api_key=os.environ["DEEPGRAM_API_KEY"])
    llm = OpenAILLMService(
        api_key=os.environ["OPENAI_API_KEY"],
        base_url=os.getenv("OPENAI_BASE_URL") or None,
        settings=OpenAILLMService.Settings(
            model=os.getenv("LLM_MODEL", "gpt-4o-mini"), system_instruction=SYSTEM
        ),
    )
    tts = DeepgramTTSService(
        api_key=os.environ["DEEPGRAM_API_KEY"],
        settings=DeepgramTTSService.Settings(voice="aura-2-helena-en"),
    )
    agg = LLMContextAggregatorPair(
        LLMContext(), user_params=LLMUserAggregatorParams(vad_analyzer=SileroVADAnalyzer())
    )
    latency = UserBotLatencyObserver(enable_metrics=True)

    @latency.event_handler("on_latency_measured")
    async def _measured(_obs, seconds):
        observed.append({"arm": current_arm["name"], "call": call_no, "t": time.time(), "observer_s": round(seconds, 3)})
        logger.info(f"[{current_arm['name']}] UserBotLatencyObserver: {seconds:.3f} s")

    @latency.event_handler("on_latency_breakdown")
    async def _breakdown(_obs, b):
        lines = b.turn_contribution_lines()
        if observed:
            observed[-1]["breakdown"] = lines
        logger.info("breakdown:\n  " + "\n  ".join(lines))

    return PipelineWorker(
        Pipeline([transport.input(), stt, agg.user(), llm, tts, transport.output(), agg.assistant()]),
        params=PipelineParams(audio_in_sample_rate=in_rate, audio_out_sample_rate=out_rate, enable_metrics=True),
        observers=[latency],
    )


async def run_agent(transport, worker: PipelineWorker, connected_event: str):
    @transport.event_handler(connected_event)
    async def _hi(_t, _c):
        await worker.queue_frames([TTSSpeakFrame(GREETING)])

    @transport.event_handler("on_client_disconnected")
    async def _bye(_t, _c):
        await worker.cancel()

    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await runner.run()


def mount_agent(app, state: dict):
    """Agent endpoints next to the probe's own: Twilio TwiML + websocket, WebRTC offer."""

    @app.post("/agent/twiml")
    async def twiml(request: Request):
        url = quoteattr(f"wss://{state['host']}/agent/ws")
        return Response(f"<Response><Connect><Stream url={url} /></Connect></Response>", media_type="text/xml")

    @app.websocket("/agent/ws")
    async def agent_ws(ws: WebSocket):
        await ws.accept()
        stream_sid = call_sid = None
        while stream_sid is None:  # "connected", then "start" carries the ids
            msg = json.loads(await ws.receive_text())
            if msg.get("event") == "start":
                stream_sid = msg["start"]["streamSid"]
                call_sid = msg["start"].get("callSid")
        serializer = TwilioFrameSerializer(
            stream_sid=stream_sid,
            call_sid=call_sid,
            account_sid=os.environ.get("TWILIO_ACCOUNT_SID"),
            auth_token=os.environ.get("TWILIO_AUTH_TOKEN"),
            params=TwilioFrameSerializer.InputParams(auto_hang_up=False),
        )
        transport = FastAPIWebsocketTransport(
            websocket=ws,
            params=FastAPIWebsocketParams(
                audio_in_enabled=True, audio_out_enabled=True, add_wav_header=False, serializer=serializer
            ),
        )
        await run_agent(transport, make_worker(transport, 8000, 8000), "on_client_connected")

    handler = SmallWebRTCRequestHandler()

    @app.post("/agent/offer")
    async def offer(request: Request):
        body = await request.json()

        async def on_conn(conn):
            transport = SmallWebRTCTransport(
                webrtc_connection=conn,
                params=TransportParams(audio_in_enabled=True, audio_out_enabled=True),
            )
            asyncio.create_task(run_agent(transport, make_worker(transport, 16000, 24000), "on_client_connected"))

        return await handler.handle_web_request(
            SmallWebRTCRequest(sdp=body["sdp"], type=body["type"]), on_conn
        )


metas: list[dict] = []  # per run: wall-clock end of q1 and q2


def record_meta(call):
    spans = pc._spans_of(call.outbound)
    off = time.time() - time.monotonic() + call.t0  # call seconds -> wall clock
    metas.append({"q_end_wall": [spans[i][1] + off if i < len(spans) else None for i in range(2)]})


_orig_save = pc._save


async def _save_with_meta(state, result, out_dir, label, run, with_transcript):
    if state.get("call") is not None:
        record_meta(state["call"])
    else:
        metas.append({"q_end_wall": [None, None]})
    await _orig_save(state, result, out_dir, label, run, with_transcript)


pc._save = _save_with_meta

_orig_build_app = pc.build_app


def build_app(state: dict):
    app = _orig_build_app(state)
    mount_agent(app, state)
    return app


pc.build_app = build_app  # _serve() looks the name up at call time


# --------------------------------------------------------- probe call adapters

class _Base(pc.Call):
    """pc.Call without a FastAPI websocket; subclasses supply transport."""

    def __init__(self, lines):
        self.ws = None
        self.lines = lines
        self.provider = None
        self.det = pc.SpeechDetector()
        self.call_id = None
        self.stream_id = None
        self.seq = 0
        self.t0 = time.monotonic()
        self.inbound = []
        self.outbound = []
        self.started = asyncio.Event()
        self.closed = asyncio.Event()

    def heard(self, pcm8k: bytes, t: float):
        self.inbound.append((t, pcm8k))
        self.det.feed(pcm8k, t)


class DirectCall(_Base):
    """Speaks Twilio's media-stream protocol straight to the agent's websocket.

    Pipecat sends audio faster than real time and Twilio buffers it, so this
    plays it out the way Twilio would: each chunk starts when the previous one
    ends, and a "clear" message drops what has not played yet.
    """

    def __init__(self, lines, ws: aiohttp.ClientWebSocketResponse):
        super().__init__(lines)
        self.ws = ws
        self.stream_id = "MZdirect"
        self.call_id = "CAdirect"
        self.queue: deque[bytes] = deque()

    async def receive(self):
        player = asyncio.create_task(self._play())
        try:
            async for msg in self.ws:
                if msg.type != aiohttp.WSMsgType.TEXT:
                    break
                m = json.loads(msg.data)
                if m.get("event") == "media":
                    self.queue.append(audioop.ulaw2lin(base64.b64decode(m["media"]["payload"]), 2))
                elif m.get("event") == "clear":
                    self.queue.clear()
        finally:
            player.cancel()
            self.det.close(self.now())
            self.closed.set()

    async def _play(self):
        nxt = time.monotonic()
        silence = b"\x00\x00" * pc.CHUNK
        while True:
            buf = b""
            while len(buf) < pc.CHUNK * 2 and self.queue:
                take = self.queue.popleft()
                need = pc.CHUNK * 2 - len(buf)
                buf += take[:need]
                if len(take) > need:
                    self.queue.appendleft(take[need:])
            self.heard((buf + silence)[: pc.CHUNK * 2], self.now())
            nxt += pc.CHUNK / RATE
            await asyncio.sleep(max(0.0, nxt - time.monotonic()))

    async def send_loop(self):
        """Like a phone line: a 20 ms frame every 20 ms, our line or silence."""
        self.out = bytearray()
        self.on_sent = None
        nxt = time.monotonic()
        while not self.closed.is_set():
            chunk = bytes(self.out[: pc.CHUNK * 2])
            del self.out[: pc.CHUNK * 2]
            if chunk:
                self.outbound.append((self.now(), chunk))
                if self.on_sent:
                    self.on_sent(len(self.out) == 0)
            frame = chunk.ljust(pc.CHUNK * 2, b"\x00")
            try:
                await self.ws.send_str(json.dumps(
                    {"event": "media", "streamSid": self.stream_id,
                     "media": {"payload": base64.b64encode(audioop.lin2ulaw(frame, 2)).decode()}}))
            except Exception:
                break
            nxt += pc.CHUNK / RATE
            await asyncio.sleep(max(0.0, nxt - time.monotonic()))

    async def say(self, name):
        done, first = asyncio.Event(), []

        def on_sent(empty):
            if not first:
                first.append(self.now())
            if empty:
                done.set()

        self.on_sent = on_sent
        self.out += self.lines[name]
        await done.wait()
        self.on_sent = None
        return first[0], self.now()


async def run_direct(label: str, out_dir: Path) -> pc.Result:
    lines = pc.load_lines()
    result = pc.Result(label=label, to="direct websocket", provider="direct")
    async with aiohttp.ClientSession() as http:
        ws = await http.ws_connect(f"ws://127.0.0.1:{PORT}/agent/ws")
        await ws.send_str(json.dumps({"event": "connected"}))
        await ws.send_str(json.dumps({"event": "start", "streamSid": "MZdirect",
                                      "start": {"streamSid": "MZdirect", "callSid": "CAdirect"}}))
        call = DirectCall(lines, ws)
        call.started.set()
        rx = asyncio.create_task(call.receive())
        tx = asyncio.create_task(call.send_loop())
        await asyncio.sleep(0.05)
        try:
            await pc.run_script(call, result, 40.0)
        finally:
            tx.cancel()
            await ws.send_str(json.dumps({"event": "stop"}))
            await ws.close()
            await asyncio.wait([rx], timeout=5)
    result.answered = True
    return await save(call, result, out_dir, label)


class _MicTrack:
    """An outgoing WebRTC audio track: our lines when we speak, silence otherwise."""

    kind = "audio"

    def __init__(self):
        from aiortc.mediastreams import MediaStreamTrack

        class T(MediaStreamTrack):
            kind = "audio"

            def __init__(s):
                super().__init__()
                s.buf = bytearray()
                s.pts = 0
                s.start = None
                s.on_chunk = None

            async def recv(s):
                n = 960  # 20 ms at 48 kHz
                if s.start is None:
                    s.start = time.monotonic()
                wait = s.start + s.pts / 48000 - time.monotonic()
                if wait > 0:
                    await asyncio.sleep(wait)
                chunk = bytes(s.buf[: n * 2])
                del s.buf[: n * 2]
                if s.on_chunk and chunk:
                    s.on_chunk(len(s.buf) == 0)
                chunk = chunk.ljust(n * 2, b"\x00")
                frame = av.AudioFrame.from_ndarray(np.frombuffer(chunk, np.int16).reshape(1, -1), format="s16", layout="mono")
                frame.sample_rate = 48000
                frame.pts = s.pts
                frame.time_base = fractions.Fraction(1, 48000)
                s.pts += n
                return frame

        self.track = T()


class WebRTCCall(_Base):
    def __init__(self, lines, mic: _MicTrack):
        super().__init__(lines)
        self.mic = mic
        self.call_id = "webrtc"

    async def receive_track(self, track):
        res = av.AudioResampler(format="s16", layout="mono", rate=RATE)
        self.started.set()
        try:
            while True:
                frame = await track.recv()
                t = self.now()
                for f in res.resample(frame):
                    self.heard(f.to_ndarray().tobytes(), t)
        except Exception:
            pass
        finally:
            self.det.close(self.now())
            self.closed.set()

    async def say(self, name):
        pcm = self.lines[name]
        up, _ = audioop.ratecv(pcm, 2, 1, RATE, 48000, None)
        done = asyncio.Event()
        first: list[float] = []
        loop = asyncio.get_running_loop()

        def on_chunk(empty: bool):
            if not first:
                first.append(self.now())
            if empty:
                loop.call_soon(done.set)

        self.mic.track.on_chunk = on_chunk
        self.outbound.append((self.now(), pcm))
        self.mic.track.buf += up
        await done.wait()
        self.mic.track.on_chunk = None
        return (first[0] if first else self.now()), self.now()


async def run_webrtc(label: str, out_dir: Path) -> pc.Result:
    from aiortc import RTCPeerConnection, RTCSessionDescription

    lines = pc.load_lines()
    result = pc.Result(label=label, to="webrtc (localhost)", provider="webrtc")
    pcn = RTCPeerConnection()
    mic = _MicTrack()
    call = WebRTCCall(lines, mic)
    pcn.addTrack(mic.track)
    pcn.createDataChannel("chat")  # browser clients open one; Pipecat waits for it
    rx: list[asyncio.Task] = []

    @pcn.on("track")
    def _on_track(track):
        if track.kind == "audio":
            rx.append(asyncio.create_task(call.receive_track(track)))

    await pcn.setLocalDescription(await pcn.createOffer())
    async with aiohttp.ClientSession() as http:
        async with http.post(f"http://127.0.0.1:{PORT}/agent/offer",
                             json={"sdp": pcn.localDescription.sdp, "type": pcn.localDescription.type}) as r:
            ans = await r.json()
    await pcn.setRemoteDescription(RTCSessionDescription(sdp=ans["sdp"], type=ans["type"]))
    try:
        await pc.run_script(call, result, 40.0)
    finally:
        await pcn.close()
        if rx:
            await asyncio.wait(rx, timeout=5)
    result.answered = True
    return await save(call, result, out_dir, label)


async def save(call, result: pc.Result, out_dir: Path, label: str) -> pc.Result:
    record_meta(call)
    stem = out_dir / f"{time.strftime('%Y%m%d-%H%M%S')}_{label}"
    result.longest_turn_s = result.longest_turn_s
    pc.write_wav(stem.with_suffix(".wav"), call)
    stem.with_suffix(".json").write_text(json.dumps(asdict(result), indent=2), encoding="utf-8")
    stem.with_suffix(".md").write_text(pc.markdown(result), encoding="utf-8")
    print(pc.markdown(result))
    return result


# ------------------------------------------------------------------ the phone

def load_twilio_env():
    """TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN and TWILIO_FROM_NUMBER (the number the
    agent answers on) come from the environment or the probe's .env."""
    for k in ("TWILIO_ACCOUNT_SID", "TWILIO_AUTH_TOKEN", "TWILIO_FROM_NUMBER"):
        if not os.environ.get(k):
            raise SystemExit(f"{k} is not set")


async def twilio_number(http: aiohttp.ClientSession) -> dict:
    sid = os.environ["TWILIO_ACCOUNT_SID"]
    async with http.get(f"https://api.twilio.com/2010-04-01/Accounts/{sid}/IncomingPhoneNumbers.json") as r:
        nums = (await r.json())["incoming_phone_numbers"]
    want = os.environ["TWILIO_FROM_NUMBER"].replace(" ", "")
    return next(n for n in nums if n["phone_number"] == want)


async def set_voice_url(http, num: dict, url: str, method: str):
    sid = os.environ["TWILIO_ACCOUNT_SID"]
    async with http.post(
        f"https://api.twilio.com/2010-04-01/Accounts/{sid}/IncomingPhoneNumbers/{num['sid']}.json",
        data={"VoiceUrl": url, "VoiceMethod": method},
    ) as r:
        got = await r.json()
        if r.status >= 300:
            raise RuntimeError(f"Twilio refused the VoiceUrl change: {got}")
        return got["voice_url"]


async def run_phone(runs: int, host: str, out_dir: Path) -> list[pc.Result]:
    load_twilio_env()
    auth = aiohttp.BasicAuth(os.environ["TWILIO_ACCOUNT_SID"], os.environ["TWILIO_AUTH_TOKEN"])
    async with aiohttp.ClientSession(auth=auth) as http:
        num = await twilio_number(http)
        orig_url, orig_method = num["voice_url"], num["voice_method"]
        (out_dir / "twilio-voice-url-before.txt").write_text(f"{orig_method} {orig_url}\n", encoding="utf-8")
        print(f"number's VoiceUrl was {orig_method} {orig_url}; pointing it at the test agent")
        await set_voice_url(http, num, f"https://{host}/agent/twiml", "POST")
        try:
            # The probe dials the agent's Twilio number from an EnableX line, so the
            # call crosses the real phone network. NOT validated yet (see README).
            from probe.providers import EnableX
            to = os.environ["TWILIO_FROM_NUMBER"]
            return await pc.run_calls(EnableX(), host, to, "ab-phone",
                                      calls=runs, gap_s=8, budget_s=40.0, port=PORT, out_dir=out_dir)
        finally:
            back = await set_voice_url(http, num, orig_url, orig_method)
            print(f"VoiceUrl restored: {orig_method} {back}")


# ------------------------------------------------------------------- main

async def main():
    p = argparse.ArgumentParser()
    p.add_argument("arm", choices=["direct", "webrtc", "phone"])
    p.add_argument("--runs", type=int, default=3)
    args = p.parse_args()
    current_arm["name"] = args.arm
    out_dir = HERE / "results"
    out_dir.mkdir(exist_ok=True)

    if args.arm == "phone":
        host = (await pc.ngrok_host()).removeprefix("https://").rstrip("/")
        if not host:
            raise SystemExit("start ngrok first")
        results = await run_phone(args.runs, host, out_dir)
    else:
        state = {"host": "127.0.0.1", "lines": pc.load_lines(), "provider": Twilio(), "budget_s": 40.0,
                 "result": None, "events": [], "over": asyncio.Event(), "t0": time.monotonic(), "call": None}
        server, serving = await pc._serve(state, PORT)
        results = []
        try:
            for i in range(args.runs):
                if i:
                    await asyncio.sleep(3)
                fn = run_direct if args.arm == "direct" else run_webrtc
                results.append(await fn(f"ab-{args.arm}_{i + 1}", out_dir))
        finally:
            server.should_exit = True
            await serving

    (out_dir / f"observer_{args.arm}_{time.strftime('%Y%m%d-%H%M%S')}.json").write_text(
        json.dumps(observed, indent=2), encoding="utf-8")
    print("\n== summary:", args.arm)
    pairs = []
    for n, (r, m) in enumerate(zip(results, metas), 1):
        for q, h, qend in zip(("q1", "q2"), (r.q1_reply_after_s, r.q2_reply_after_s), m["q_end_wall"]):
            o = None
            if h is not None and qend is not None:
                # the observer fires when the bot starts speaking on the server,
                # between the end of our question and when we heard the reply
                cands = [x for x in observed if qend - 0.5 <= x["t"] <= qend + h + 0.5]
                o = cands[-1]["observer_s"] if cands else None
            gap = round(h - o, 3) if h is not None and o is not None else None
            pairs.append({"run": n, "q": q, "caller_heard_s": h, "observer_s": o, "unseen_s": gap})
            print(f"  run {n} {q}: caller heard {h}  observer {o}  unseen {gap}")
        print(f"  run {n} greet {r.greeting_after_s}  barge-in {r.bargein} {r.bargein_stop_after_s}  "
              f"spoke over us {r.spoke_over_us}  notes {r.notes}")
    (out_dir / f"pairs_{args.arm}_{time.strftime('%Y%m%d-%H%M%S')}.json").write_text(
        json.dumps(pairs, indent=2), encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
