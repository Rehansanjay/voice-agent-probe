---
name: voice-agent-probe
description: Measure a voice agent over a real phone call, as a caller hears it (time to first words, reply latency, whether it stops when interrupted, monologues), and check whether a code or config change made it faster or slower. Use when someone changes a voice agent's latency, endpointing, VAD, turn-taking or interruption handling and wants to know what callers will notice. Needs the voice-agent-probe MCP server.
---

# voice-agent-probe

The tools place real phone calls, so each call costs telephony minutes and
reaches a real line. The server only dials numbers the owner put on its allow
list and caps calls per number per day; if it refuses, pass its `how_to_fix` to
the user rather than working around it. Never edit the allow list yourself.

## Before / after a change

1. `call_agent(to, label="before", calls=3)` on the current version.
2. Make the change and deploy it to the number being called.
3. `call_agent(to, label="after", calls=3)`.
4. `compare_labels("before", "after")`.

Three calls a side is the minimum for a verdict. With fewer, say it is a first
look. A difference under 0.25 s, or one where the two sets of calls overlap,
is not a change; `compare_labels` already reports it that way, so don't round
it into one.

## Reading results

Each call returns `measured_s` (seconds), `unknown` (what the call couldn't
measure, e.g. the agent never replied) and `limits`. Report numbers with those
limits: the times include the phone network, so they are what callers hear, not
server latency. An unknown is not a zero.

`script="number"` reads a phone number and a pin in two chunks with a pause and
checks whether the agent cuts in during the pause; use it for endpointing
changes.

For detail, `read_report(report)` returns the full report and the path of the
stereo recording (agent left, caller right).
