"""A real call from the probe to a robot with known timing, placed through the MCP server.

    # the robot answers a Twilio number you own (needs ngrok http 8700)
    python -m tests.robot_call --number +1XXXXXXXXXX
    # the robot sits in a LiveKit room, reached at your project's SIP address (needs ngrok http 8765)
    python -m tests.robot_call --livekit --sip-host xxxx.sip.livekit.cloud

The robot is the rehearsal's fake agent turned around. It greets GREET_DELAY
after the call's audio starts and replies REPLY_DELAY after it hears the caller
stop (END_GAP of quiet), so the probe's numbers can be checked against a known
schedule plus the network in between.

--number: one port (8700) serves the robot under /robot/ and forwards everything
else to the probe on 8765, so one tunnel covers both. While it runs, the
number's voice webhook points at the robot; the old one is saved first
(--restore-file) and put back after.

--livekit: Twilio calls the LiveKit project's SIP address over the internet
(no phone network, so times come out lower than a real phone call). A temporary
inbound trunk with a one-off password and a dispatch rule send the call into a
room the robot has already joined; both are deleted after. Reads LIVEKIT_URL,
LIVEKIT_API_KEY and LIVEKIT_API_SECRET from the environment.
"""

import argparse
import asyncio
import audioop
import base64
import json
import os
import secrets
import sys
import time
from pathlib import Path

import aiohttp
from aiohttp import web
from mcp.client import Client
from mcp.client.stdio import StdioServerParameters

from tests import rehearse as rh

REPO = Path(__file__).resolve().parent.parent
PORT = 8700
PROBE_PORT = 8765
RATE = 8000
FRAME = 320  # bytes in 20 ms of 8 kHz 16-bit mono
HEARD_RMS = 400  # a frame louder than this counts as the caller speaking; line noise sits well under it
SIP_USER_PART = "+15550001234"  # what the probe dials at the SIP host; never reaches the phone network


class Ears:
    """When the caller started and last made sound, from 16-bit frames."""

    def __init__(self):
        self.last = 0.0
        self.since: float | None = None

    def hear(self, pcm: bytes) -> None:
        if audioop.rms(pcm, 2) < HEARD_RMS:
            return
        now = time.monotonic()
        if self.since is None or now - self.last > rh.END_GAP:
            self.since = now
        self.last = now


async def act(send, clear, ears: Ears, clips: dict[str, bytes], log: dict) -> None:
    """The robot's side of the call. send() takes 20 ms of 8 kHz 16-bit audio; clear() drops queued audio."""

    async def speak(pcm: bytes, interruptible=False) -> str:
        pcm += b"\x00" * (-len(pcm) % FRAME)
        start = nxt = time.monotonic()
        i = 0
        while i < len(pcm):
            if (interruptible and ears.since and ears.since > start
                    and time.monotonic() - ears.since >= rh.BARGE_NOTICE):
                stop_at = ears.since + rh.BARGE_NOTICE + rh.BARGE_STOP
                while time.monotonic() < stop_at and i < len(pcm):
                    await send(pcm[i:i + FRAME]); i += FRAME
                    nxt += 0.02; await asyncio.sleep(max(0, nxt - time.monotonic()))
                await clear()
                log["barge_true"] = round(time.monotonic() - ears.since, 2)
                return "interrupted"
            await send(pcm[i:i + FRAME]); i += FRAME
            nxt += 0.02
            await asyncio.sleep(max(0, nxt - time.monotonic()))
        return "done"

    async def wait_for_caller_to_finish():
        seen = ears.last
        while not (ears.last > seen and time.monotonic() - ears.last >= rh.END_GAP):
            await asyncio.sleep(0.02)

    log["audio_started"] = time.monotonic()
    await asyncio.sleep(rh.GREET_DELAY)
    await speak(clips["greeting"])
    for name in ("answer", "long"):
        await wait_for_caller_to_finish()
        await asyncio.sleep(rh.REPLY_DELAY)
        log[name] = await speak(clips[name], interruptible=(name == "long"))
    await asyncio.sleep(10)  # the probe hangs up when its script ends


# --- Twilio number --------------------------------------------------------------------------

def build_router(host: str, clips: dict[str, bytes], log: dict) -> web.Application:
    async def voice(_):
        twiml = f'<Response><Connect><Stream url="wss://{host}/robot/stream" /></Connect></Response>'
        return web.Response(text=twiml, content_type="text/xml")

    async def stream(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        sid = None
        while sid is None:
            msg = json.loads((await ws.receive()).data)
            if msg.get("event") == "start":
                sid = msg["start"]["streamSid"]
        ears = Ears()

        async def listen():
            async for raw in ws:
                msg = json.loads(raw.data)
                if msg.get("event") == "media":
                    ears.hear(audioop.ulaw2lin(base64.b64decode(msg["media"]["payload"]), 2))

        async def send(pcm):
            payload = base64.b64encode(audioop.lin2ulaw(pcm, 2)).decode()
            await ws.send_str(json.dumps({"event": "media", "streamSid": sid, "media": {"payload": payload}}))

        async def clear():
            await ws.send_str(json.dumps({"event": "clear", "streamSid": sid}))

        listener = asyncio.create_task(listen())
        try:
            await act(send, clear, ears, clips, log)
        finally:
            listener.cancel()
        return ws

    async def forward(request: web.Request):
        url = f"http://127.0.0.1:{PROBE_PORT}{request.rel_url}"
        if request.headers.get("Upgrade", "").lower() == "websocket":
            outer = web.WebSocketResponse()
            await outer.prepare(request)
            async with aiohttp.ClientSession() as http, http.ws_connect(url.replace("http", "ws", 1)) as inner:
                async def pump(src, dst):
                    async for m in src:
                        if m.type == aiohttp.WSMsgType.TEXT:
                            await dst.send_str(m.data)
                        elif m.type == aiohttp.WSMsgType.BINARY:
                            await dst.send_bytes(m.data)
                    await dst.close()
                await asyncio.gather(pump(outer, inner), pump(inner, outer), return_exceptions=True)
            return outer
        async with aiohttp.ClientSession() as http:
            async with http.request(request.method, url, data=await request.read(),
                                    headers={"Content-Type": request.headers.get("Content-Type", "")}) as r:
                return web.Response(body=await r.read(), status=r.status,
                                    content_type=r.content_type if r.content_type != "application/octet-stream" else None)

    app = web.Application()
    app.router.add_post("/robot/voice", voice)
    app.router.add_get("/robot/stream", stream)
    app.router.add_route("*", "/{tail:.*}", forward)
    return app


async def twilio(method: str, path: str, data=None) -> dict:
    sid, token = os.environ["TWILIO_ACCOUNT_SID"], os.environ["TWILIO_AUTH_TOKEN"]
    async with aiohttp.ClientSession(auth=aiohttp.BasicAuth(sid, token)) as http:
        async with http.request(method, f"https://api.twilio.com/2010-04-01/Accounts/{sid}{path}", data=data) as r:
            return await r.json(content_type=None)


async def borrow_number(number: str, host: str, clips, log, restore_file: Path):
    runner = web.AppRunner(build_router(host, clips, log))
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", PORT).start()
    numbers = (await twilio("GET", "/IncomingPhoneNumbers.json")).get("incoming_phone_numbers", [])
    match = [n for n in numbers if n["phone_number"] == number]
    if not match:
        await runner.cleanup()
        raise SystemExit(f"{number} is not a number on this Twilio account.")
    pn = match[0]
    saved = {"sid": pn["sid"], "voice_url": pn.get("voice_url"), "voice_method": pn.get("voice_method")}
    restore_file.write_text(json.dumps(saved), encoding="utf-8")
    print(f"saved the current webhook to {restore_file}")
    await twilio("POST", f"/IncomingPhoneNumbers/{pn['sid']}.json",
                 {"VoiceUrl": f"https://{host}/robot/voice", "VoiceMethod": "POST"})

    async def undo():
        back = await twilio("POST", f"/IncomingPhoneNumbers/{pn['sid']}.json",
                            {"VoiceUrl": saved["voice_url"] or "", "VoiceMethod": saved["voice_method"] or "POST"})
        ok = back.get("voice_url") == saved["voice_url"]
        print(f"webhook restored: {'yes' if ok else 'NO, restore by hand from ' + str(restore_file)}")
        await runner.cleanup()

    return number, {}, undo


# --- LiveKit SIP ----------------------------------------------------------------------------

async def livekit_room(sip_host: str, clips, log):
    from livekit import api, rtc

    url = os.environ["LIVEKIT_URL"]
    key, secret = os.environ["LIVEKIT_API_KEY"], os.environ["LIVEKIT_API_SECRET"]
    tag = secrets.token_hex(4)
    room_name, user, password = f"probe-robot-{tag}", f"probe{tag}", secrets.token_urlsafe(18)
    lk = api.LiveKitAPI(url.replace("wss://", "https://"), key, secret)
    made: list = []

    async def delete_all():
        for kind, ident in reversed(made):
            try:
                if kind == "rule":
                    await lk.sip.delete_sip_dispatch_rule(api.DeleteSIPDispatchRuleRequest(sip_dispatch_rule_id=ident))
                else:
                    await lk.sip.delete_sip_trunk(api.DeleteSIPTrunkRequest(sip_trunk_id=ident))
                print(f"deleted {kind} {ident}")
            except Exception as e:  # keep deleting the rest
                print(f"COULD NOT delete {kind} {ident}: {e}")

    try:
        trunk = await lk.sip.create_sip_inbound_trunk(api.CreateSIPInboundTrunkRequest(trunk=api.SIPInboundTrunkInfo(
            name=room_name, numbers=[SIP_USER_PART], auth_username=user, auth_password=password)))
        made.append(("trunk", trunk.sip_trunk_id))
        rule = await lk.sip.create_sip_dispatch_rule(api.CreateSIPDispatchRuleRequest(
            name=room_name, trunk_ids=[trunk.sip_trunk_id],
            rule=api.SIPDispatchRule(dispatch_rule_direct=api.SIPDispatchRuleDirect(room_name=room_name))))
        made.append(("rule", rule.sip_dispatch_rule_id))
        print(f"made trunk {trunk.sip_trunk_id} and rule {rule.sip_dispatch_rule_id} into room {room_name}")

        room = rtc.Room()
        source = rtc.AudioSource(RATE, 1)
        caller_track: asyncio.Future = asyncio.get_running_loop().create_future()

        @room.on("track_subscribed")
        def _(track, _pub, participant):
            if track.kind == rtc.TrackKind.KIND_AUDIO and not caller_track.done():
                log["caller"] = participant.identity
                caller_track.set_result(track)

        token = (api.AccessToken(key, secret).with_identity("robot")
                 .with_grants(api.VideoGrants(room_join=True, room=room_name)).to_jwt())
        await room.connect(url, token)
        await room.local_participant.publish_track(
            rtc.LocalAudioTrack.create_audio_track("robot", source),
            rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE))
    except BaseException:
        await delete_all()
        await lk.aclose()
        raise

    async def robot():
        track = await asyncio.wait_for(caller_track, timeout=120)
        ears = Ears()

        async def listen():
            async for ev in rtc.AudioStream(track, sample_rate=RATE, num_channels=1):
                ears.hear(ev.frame.data.tobytes())

        async def send(pcm):
            await source.capture_frame(rtc.AudioFrame(pcm, RATE, 1, len(pcm) // 2))

        async def clear():
            source.clear_queue()

        listener = asyncio.create_task(listen())
        try:
            await act(send, clear, ears, clips, log)
        finally:
            listener.cancel()

    task = asyncio.create_task(robot())

    async def undo():
        task.cancel()
        await room.disconnect()
        await delete_all()
        await lk.aclose()

    extra = {"TWILIO_SIP_USERNAME": user, "TWILIO_SIP_PASSWORD": password}
    return f"sip:{SIP_USER_PART}@{sip_host}", extra, undo


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    which = ap.add_mutually_exclusive_group(required=True)
    which.add_argument("--number", help="a Twilio number on this account to point at the robot")
    which.add_argument("--livekit", action="store_true", help="put the robot in a LiveKit room reached over SIP")
    ap.add_argument("--sip-host", default=os.environ.get("LIVEKIT_SIP_HOST"),
                    help="--livekit: the project's SIP address, e.g. xxxx.sip.livekit.cloud")
    ap.add_argument("--from-number", default=os.environ.get("TWILIO_PHONE_NUMBER"),
                    help="caller ID, a Twilio number on this account (default: $TWILIO_PHONE_NUMBER)")
    ap.add_argument("--host", help="public host; default: the ngrok tunnel")
    ap.add_argument("--restore-file", type=Path, default=Path("robot_restore.json"))
    args = ap.parse_args()
    if args.livekit and not args.sip_host:
        raise SystemExit("--livekit needs --sip-host (Project settings in the LiveKit dashboard).")

    host = (args.host or await rh.pc.ngrok_host()).removeprefix("https://").rstrip("/")
    if not host:
        raise SystemExit(f"No public host. Start ngrok on {PORT if args.number else PROBE_PORT}.")

    clips = {k: rh.pc.read_wav(rh.CLIPS / f"{k}.wav") for k in ("greeting", "answer", "long")}
    log: dict = {}
    if args.livekit:
        to, extra_env, undo = await livekit_room(args.sip_host, clips, log)
        label = "robot-livekit"
    else:
        to, extra_env, undo = await borrow_number(args.number, host, clips, log, args.restore_file)
        label = "robot-twilio"
    env = {**os.environ, **extra_env, "PROBE_PROVIDER": "twilio", "PROBE_ALLOWED_NUMBERS": to,
           "PROBE_PUBLIC_HOST": host, "TWILIO_FROM_NUMBER": args.from_number or args.number}
    params = StdioServerParameters(command=sys.executable, args=[str(REPO / "probe" / "mcp_server.py")], env=env)
    try:
        async with Client(params, read_timeout_seconds=300) as c:
            r = await c.call_tool("call_agent", {"to": to, "label": label, "calls": 1}, read_timeout_seconds=300)
        print(json.dumps(r.structured_content, indent=2) if r.structured_content
              else "".join(getattr(c, "text", "") for c in r.content))
    finally:
        await undo()

    built = {
        "greeting_after_s": rh.GREET_DELAY + rh.pc.speech_lead_s(clips["greeting"]),
        "q1_reply_after_s": rh.END_GAP + rh.REPLY_DELAY + rh.pc.speech_lead_s(clips["answer"]),
        "q2_reply_after_s": rh.END_GAP + rh.REPLY_DELAY + rh.pc.speech_lead_s(clips["long"]),
    }
    print("\nbuilt into the robot (no network):")
    for k, v in built.items():
        print(f"  {k}: {v:.2f}")
    print("robot log:", {k: v for k, v in log.items() if k != "audio_started"})


if __name__ == "__main__":
    asyncio.run(main())
