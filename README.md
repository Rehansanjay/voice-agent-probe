# voice-agent-probe

**Phone your voice agent and find out how fast it really is, as a caller hears it.**

Voice agents get tested in the dashboard, over WebRTC, or with logs from the
server. Callers hear something else: the phone network both ways, the
telephony provider's buffering, and your endpointing settings, all stacked
together. "Sub-second" on a laptop can turn into three or four seconds on a
real phone line.

This tool places a real phone call to your agent, has a short scripted
conversation with it, and times everything from the audio as it arrives:

| Measure | What it tells you |
|---|---|
| First words after answering | Does the caller sit in silence after pickup? |
| Reply to a simple question | The gap a caller actually waits through, network included |
| Reply to a longer question | Whether harder turns are slower |
| When talked over | Does it stop when interrupted? The first pause, and when it's fully quiet |
| Started talking while we were mid-sentence | Is endpointing cutting callers off? |
| Longest time talking without a break | Monologues that callers can't get a word into |

Each call also saves a **stereo recording** (agent on the left, caller on the
right, lined up in time), so you can hear every gap the numbers describe.

## A sample report

From a test call over EnableX, with a person on a phone playing the agent to
check the numbers against the recording:

```
| Answered the call                          | yes                   |
| First words after answering                | 1.28 s                |
| Greeting length                            | 3.19 s                |
| Reply to a simple question after           | 1.88 s                |
| Reply to a longer question after           | 1.69 s                |
| When talked over                           | stopped, after 1.27 s |
| Started talking while we were mid-sentence | 0                     |
| Call length                                | 20.72 s               |
```

## Run it

You need Python 3.10+, an account with a telephony provider that can place
calls (Twilio or EnableX for now), and [ngrok](https://ngrok.com) or any other
public tunnel to your machine.

```bash
git clone https://github.com/Rehansanjay/voice-agent-probe
cd voice-agent-probe
pip install -r requirements.txt
cp .env.example .env        # fill in your provider's credentials
```

In one terminal:

```bash
ngrok http 8765
```

In another:

```bash
python -m probe.call --to +14155550100 --label my-agent
```

The report prints when the call ends, and is saved with the recording under
`results/<when>_<label>.{md,json,wav}`.

Call **your own agent**, or one whose owner has published the number as a
demo line. Each call is short, under a minute.

## Does it let callers finish a number?

People read phone numbers and PIN codes in chunks: "nine eight four zero one
... two three four five six". An agent tuned to reply fast can take the pause
as the end of the turn and answer half a number. This script reads a mobile
number and a PIN code that way, with a pause in the middle of each:

```bash
python -m probe.call --to +14155550100 --label my-agent --script number
python -m probe.call --to +14155550100 --label my-agent --script number --pause 1.5
```

For each number the report says whether the agent cut in during the pause
(and how far into it), or waited and how long it took to reply after the
whole number. Before each number it waits for 1.5 s of real quiet, so an agent
finishing its own sentence isn't mistaken for a cut-in; if the agent talks
while the first chunk is read anyway, that number is marked as not a clean
test.

To send the result to the agent's owner:

```bash
python -m probe.share results/<when>_my-agent.json --name "My Agent"
```

This writes one self-contained HTML page (`results/<when>_my-agent_share.html`,
audio included, under 1 MB) with the verdict for each number and a short clip
of each moment to listen to. It opens in any browser and can go out as an
email attachment; nothing is uploaded.

How often this happens, and a fix: [numhold](https://github.com/Rehansanjay/numhold).

## When the agent calls you

Some demos have no number to dial: you type your number into a form and the
agent phones you. The probe can pick up instead (Twilio only for now):

```bash
ngrok http 8765
python -m probe.answer --label my-agent
```

In the Twilio console, set your number's "A call comes in" webhook to
`https://<your tunnel>/twilio/incoming`, then trigger the call. Your Twilio
number has to be one the agent is able to dial. If the agent stays quiet for
1.5 s after pickup, the probe says "Hello?", as a person would, and its first
words are timed from the end of that.

Use a number that is yours, and only on demos a company offers publicly. This
mode has passed the rehearsal below but has not yet been run on a live call.

## Compare two versions of your agent

One call is one sample, so for a decision, make a few calls under one label per
version, then compare:

```bash
python -m probe.call --to +14155550100 --label v1 --calls 3
# deploy the change
python -m probe.call --to +14155550100 --label v2 --calls 3
python -m probe.compare v1 v2
```

Real output from the rehearsal below, where v2 is the fake agent changed to
reply 1 s later (one call each):

```
|                                      | v1      | v2      | Change                  |
| Calls answered                       | 1 of 1  | 1 of 1  |                         |
| First words after answering          | 0.85 s  | 0.85 s  | +0.00 s, about the same |
| Reply to a simple question           | 1.74 s  | 2.59 s  | +0.85 s, slower         |
| Reply to a longer question           | 1.49 s  | 2.50 s  | +1.01 s, slower         |
| Stopped after being talked over      | 0.64 s  | 0.62 s  | -0.02 s, about the same |
| Longest time talking without a break | 3.16 s  | 3.33 s  | +0.17 s, about the same |
| Stopped when talked over             | 1 of 1  | 1 of 1  |                         |
| Talked over the caller               | 0 times | 0 times |                         |
```

Times are medians, with the range beside them. A change under 0.25 s is
reported as "about the same". A bigger one is only called slower or faster when
the two sets of calls don't overlap; otherwise it says "unclear", because the
same agent can move by more than that between calls.
`python -m probe.compare v1` on its own summarises one label's calls.

### Providers

| `--provider` | Notes |
|---|---|
| `twilio` | Needs an upgraded account: trial calls play a notice and wait for a key press, which an agent never gives. |
| `enablex` | Trial calls are cut at 45 s; the script stops at 40 s to fit. |

Both stream the call as 8 kHz μ-law over a websocket. Adding a provider
(Telnyx, Plivo, Exotel and so on) means one small class in
[`probe/providers.py`](probe/providers.py): how to dial, how to hang up, and
the shape of its media messages.

With `--provider twilio`, `--to` can also be a SIP address
(`sip:+15550001234@your-project.sip.livekit.cloud`), so you can reach an agent
that has a SIP address and no phone number. Set `TWILIO_SIP_USERNAME` and
`TWILIO_SIP_PASSWORD` if the SIP side asks Twilio to sign in.

Most live calls so far went through EnableX. The Twilio path has had one real
call: to a robot with known timing in a LiveKit room, over SIP, placed through
the MCP server below (`python -m tests.robot_call --livekit`). Every number in
its report matched the stereo recording within about 0.1 s. A Twilio call over
the phone network itself hasn't been run yet.

## Let your coding agent run it (MCP)

`probe/mcp_server.py` puts the probe behind four MCP tools, so Claude Code,
Cursor, Codex or any MCP client can phone your agent before and after a change
and tell you what moved:

| Tool | What it does |
|---|---|
| `call_agent` | 1-5 real calls under a label; returns what was measured, what stayed unknown, and the limits of the measurement |
| `compare_labels` | the same summary or before/after comparison as `probe.compare` |
| `list_results` | recent reports, newest first |
| `read_report` | one full report, plus where its recording is |

The server only dials what you allow, and that is enforced in the tool, not
left to the agent's judgement. Add to `.env`:

```bash
PROBE_ALLOWED_NUMBERS=+14155550100          # your agent's number(s), comma-separated
PROBE_DAILY_CALLS_PER_NUMBER=3              # optional, default 3
PROBE_PUBLIC_HOST=                          # optional; default is the ngrok tunnel
```

Then register it (absolute paths, so it starts from any folder):

```bash
claude mcp add voice-agent-probe -- /path/to/python /path/to/voice-agent-probe/probe/mcp_server.py
```

`skills/voice-agent-probe/SKILL.md` tells the agent the before/after loop and
how to read the numbers; copy it into your agent's skills folder. Keep ngrok
running while it calls. `python -m tests.mcp_check` checks the server over
stdio and against the fake agent below, without a real call.

## Case studies

[**"Sorry, are you still there?" just as the caller starts talking**](case-studies/are-you-still-there.md):
a real call caught a voice agent prompting callers right as they replied. The
cause was a timer that started when a reply was generated, not when it finished
playing. The write-up covers the fix and a before-and-after call.

[**What Pipecat's latency number doesn't show you**](case-studies/observer-vs-caller.md):
the caller heard replies 0.2 to 0.6 s later than `UserBotLatencyObserver` reported, and WebRTC added
about 0.2 s of that, to replies and to barge-in alike.

## How it measures

- **Speech detection.** Silero VAD scores every 32 ms of incoming audio. A
  window counts as speech only if it is also loud enough, because phone-line
  hum can fool Silero on its own. Three speech windows in a row start a turn,
  and 0.8 s of silence ends it.
- **Times are arrival times on your machine.** A reply time is measured from
  the moment our question finished playing to the moment the agent's voice
  arrived back. That is the gap a caller sits through, including the network
  both ways.
- **It never talks over the agent on purpose,** except in the barge-in test.
  It waits for the agent to finish before asking the next question, so slow
  answers aren't blamed on rude timing.
- **The script.** It waits for a greeting, asks "Hi, what can you help me
  with?", then asks for a step-by-step explanation. 1.5 s into that answer, it
  says "Sorry, can I stop you there for a second?" and waits up to 4 s for the
  agent to stop. The lines are recordings in [`probe/lines/`](probe/lines/);
  swap in your own (8 kHz 16-bit mono wav), or edit the text and run
  `python -m probe.make_lines`.
- **Transcript.** If `DEEPGRAM_API_KEY` is set, the report also says what the
  agent said.

## Checked against a fake agent with known timing

```bash
python -m tests.rehearse
```

This plays a stand-in agent over each provider's wire format. The agent
greets, answers and stops when interrupted on a fixed schedule. No call is
placed and no account is needed. Measured times land within 0.15 s of the
built-in ones. It then runs a second version of the fake that replies 1 s
later, and checks that `probe.compare` reports exactly that: both replies
slower, and the greeting unchanged. It also rehearses `probe.answer`, with
an agent that speaks first and one that waits for a hello, and the number
script against a fake that cuts in after 0.3 s of silence (it must be caught)
and one that waits 1.5 s (it must not be). Add `--calls 2` to
check back-to-back calls too.

The barge-in numbers read about 0.25 s early, because they mark the last
moment of speech and the fake's final syllables before it stops are partly
quiet. On real calls an agent often stops, then answers the interruption, so
the report gives both the first pause of 0.25 s or more and the time it went
fully quiet. A pause inside a sentence can also count as a first pause, so
listen to the recording before drawing a conclusion from it.

## Limits

- One call is one sample. Network and model latency vary from call to call,
  so run a few before drawing conclusions.
- The script is in English and fixed. An agent that leads the caller through
  a flow of its own may answer something other than the question asked; the
  timings still hold.
- It measures behaviour, not correctness. It does not judge whether the
  answers were right.

## Need more than a few calls?

I'm Rehan; I build and debug voice agents on Pipecat and LiveKit. I also run
paid tests: 20 calls across different times of day, a recording of every
call, and a written list of what to change in your endpointing, interruption
and telephony settings to close the gaps. Open an issue or email
rehansanjay28@gmail.com.

MIT licensed.
