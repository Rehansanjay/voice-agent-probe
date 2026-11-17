# What Pipecat's latency number doesn't show you

Pipecat's `UserBotLatencyObserver` reports how long the bot took to answer. I wanted to know how
close that is to what the caller actually hears, so I measured both on every reply.

**Short answer:** in my setup the caller heard the reply 0.2 to 0.6 s later than the observer said,
and WebRTC added about 0.2 s of that on its own. Interruptions were slower by about the same amount.

## What the observer measures

From Pipecat 1.15's source:

- **Start:** when the user's last speech reached the server (the VAD's stop time minus its
  `stop_secs`).
- **Stop:** when the server hands the bot's first audio to the transport (`BotStartedSpeakingFrame`).

So it can't see the user's audio travelling to the server, or the bot's audio travelling back,
being buffered, decoded and played. Those are server-side numbers, which is what an observer can
measure. The question is how big the rest is.

## Setup

- One Pipecat 1.15 agent: Deepgram STT and TTS, `gpt-4o-mini`, Silero VAD. The same code for every
  path.
- A scripted caller: a short greeting, a simple question (q1), a longer question (q2), then it talks
  over the answer to test barge-in. It times everything from the audio as it arrives at the caller,
  using this repo's speech detector.
- For every reply, "caller heard" is paired with the observer's number for that same reply, matched
  by timestamp. **Unseen = caller heard − observer.**
- Two paths, everything on one machine:
  - **Direct:** the caller speaks Twilio's media-stream protocol straight to the agent's websocket.
    No network, no codec. This shows how much of the gap is just my measuring.
  - **WebRTC:** the caller connects with aiortc to Pipecat's `SmallWebRTCTransport`.
- 13 runs per path (one reply was lost to matching on the direct path).

## Results

| | Direct | WebRTC | WebRTC adds |
|---|---|---|---|
| Unseen, simple question (median) | 0.32 s | 0.57 s | +0.25 s |
| Unseen, long question (median) | 0.21 s | 0.41 s | +0.20 s |
| Unseen, all replies (range) | 0.06 – 0.49 s | 0.39 – 0.76 s | |
| Bot stopped after being talked over (median) | 0.37 s | 0.63 s | +0.26 s |

What this means:

1. **The observer number is not the user's number.** Even with no network at all, the caller heard
   the reply about 0.2 to 0.3 s after the observer said it started. Part of that is my detector,
   which needs about 0.1 s of speech before it calls an onset, so treat the direct column as the
   floor of the method, not as Pipecat overhead.
2. **WebRTC adds about 0.2 s the observer can't see,** on the same machine, before any real network.
   Over the internet, add the round trip on top.
3. **Barge-in pays the same tax.** The bot kept talking about 0.26 s longer over WebRTC after the
   caller cut in, because the audio already sent still has to drain on the caller's side.

## What I'd do with this

- Don't put the observer's number in front of a customer as "response time". Add a transport
  allowance, or better, measure from the client side.
- If you tune latency on the server (turn detection, LLM, TTS), the observer is the right tool.
  If you're asked "how fast does it feel", it isn't.
- Measure barge-in from the client too. A bot that "stopped" on the server can still be talking in
  the user's ear.

## Limits

- My WebRTC client is aiortc, not a browser or a production SDK, and everything ran on one machine.
  A browser's jitter buffer may behave differently.
- 13 runs per path, one LLM, one voice. The ranges are tight, but this is one setup.
- The simple question shows a bigger gap than the long one on **both** paths. I think it's how its
  last word ends, which changes when the VAD decides speech stopped, but I haven't proved it.
  Compare paths per question, not across questions.
- **The phone path isn't here yet.** My Twilio account can't call US numbers until a business profile
  is approved. I'll add it then.

## Reproduce

The script is [`experiments/observer-gap/ab.py`](../experiments/observer-gap/ab.py):
`python ab.py direct --runs 10` and `python ab.py webrtc --runs 10`. Each run writes the probe's
usual report and recording, and a `pairs_*.json` with caller-heard, observer and unseen for every reply.
