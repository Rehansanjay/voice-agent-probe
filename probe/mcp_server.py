"""voice-agent-probe as an MCP server: let a coding agent phone your voice agent and measure it.

    claude mcp add voice-agent-probe -- /path/to/python /path/to/voice-agent-probe/probe/mcp_server.py

Tools:
  call_agent      place 1-5 real calls to a number on your allow list, return the measurements
  compare_labels  summarise one label's calls, or compare two (before / after a change)
  list_results    the most recent reports, newest first
  read_report     one report in full

Guardrails live here, in the tool, not in instructions to the agent:
  * PROBE_ALLOWED_NUMBERS (comma-separated, in .env) is the only set of numbers it will dial.
    Empty means it dials nothing. List only numbers you own or have permission to test.
  * PROBE_DAILY_CALLS_PER_NUMBER (default 3) caps calls to one number per day, counted from
    the reports already in results/, so a looping agent can't hammer a line.

Every result separates what was measured from what is unknown and from the limits of the
measurement, and stays short: the full report, recording and events are on disk.
"""

import contextlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Literal

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:  # run as a script by an MCP client, from any directory
    sys.path.insert(0, str(REPO))

from dotenv import load_dotenv  # noqa: E402
from mcp.server.mcpserver import MCPServer  # noqa: E402
from mcp.types import ToolAnnotations  # noqa: E402

load_dotenv(REPO / ".env")

from probe import call as pc  # noqa: E402
from probe import compare as cmp  # noqa: E402
from probe.providers import PROVIDERS  # noqa: E402

RESULTS = Path(os.environ.get("PROBE_RESULTS_DIR") or REPO / "results").resolve()
MAX_CALLS_PER_REQUEST = 5

# What a caller-side measurement can't promise. Returned with every call so the
# agent reports numbers with their caveats instead of as exact truths.
LIMITS = [
    "Times include the phone network both ways and the telephony provider: what a caller hears, "
    "not the agent's server-side latency.",
    "Each call is one sample; compare medians across 3+ calls before calling a change.",
    "'Fully quiet after being talked over' can read up to ~0.3 s early when words end quietly.",
    "The probe's lines are in English; an agent answering in another language may time differently.",
]

FIELDS = [k for k, _ in cmp.TIMINGS]

instructions = (
    "Phones a voice agent over a real phone line and measures it as a caller hears it: time to "
    "first words, reply latency, whether it stops when interrupted, monologues. Typical loop: "
    "call_agent with label 'before', change the agent, call_agent with label 'after', then "
    "compare_labels('before', 'after'). Use 3 calls per label for a verdict. Only numbers on the "
    "owner's allow list can be called. Report numbers with the limits each result returns."
)
mcp = MCPServer("voice-agent-probe", instructions=instructions)


def normalise(number: str) -> str:
    """+91 98 450-12345 -> +919845012345; a sip: address is only trimmed and lowercased.
    Identity for the allow list, not for display."""
    number = number.strip()
    if number.lower().startswith("sip:"):
        return number.lower()
    return re.sub(r"[\s\-().]", "", number)


def allowed_numbers() -> set[str]:
    raw = os.environ.get("PROBE_ALLOWED_NUMBERS", "")
    return {normalise(n) for n in raw.split(",") if n.strip()}


def daily_cap() -> int:
    try:
        return max(0, int(os.environ.get("PROBE_DAILY_CALLS_PER_NUMBER", "3")))
    except ValueError:
        return 3


def calls_today(to: str) -> int:
    """Calls to this number already saved today. The reports are the record; there is no second ledger."""
    today = time.strftime("%Y%m%d")
    n = 0
    for f in RESULTS.glob(f"{today}-*.json"):
        try:
            if normalise(json.loads(f.read_text(encoding="utf-8")).get("to", "")) == to:
                n += 1
        except (OSError, json.JSONDecodeError, AttributeError):
            continue
    return n


def evidence(r: dict, report: str) -> dict:
    """Compact view of one call: measured values, what stayed unknown, where the full record is."""
    measured = {k: r[k] for k in FIELDS if r.get(k) is not None}
    out = {
        "report": report,
        "answered": r.get("answered", False),
        "measured_s": measured,
        "unknown": [k for k in FIELDS if r.get(k) is None] if r.get("answered") else [],
        "bargein": r.get("bargein"),
        "talked_over_caller": r.get("spoke_over_us", 0),
        "end_reason": r.get("end_reason"),
    }
    if r.get("script") == "number":
        out["number_splits"] = r.get("splits", [])
    if r.get("notes"):
        out["notes"] = r["notes"]
    return out


def refuse(reason: str, fix: str) -> dict:
    return {"refused": reason, "how_to_fix": fix}


@mcp.tool(
    annotations=ToolAnnotations(title="Phone a voice agent and measure it", readOnlyHint=False,
                                destructiveHint=False, idempotentHint=False, openWorldHint=True),
)
async def call_agent(
    to: str,
    label: str,
    calls: int = 1,
    script: Literal["default", "number"] = "default",
    gap_s: float = 10.0,
) -> dict:
    """Place real phone calls to a voice agent and measure each one as a caller hears it.

    to: the agent's number with country code, e.g. +14155550100. Must be on the owner's allow list.
    label: name for this version of the agent, e.g. "before" or "v2"; compare labels afterwards.
    calls: 1-5 calls, one after another. Use 3 when you want a verdict, not a first look.
    script: "default" = greeting, two questions, an interruption.
            "number" = read a phone number and a pin code with a pause, see if the agent cuts in.
    gap_s: seconds between calls.

    Takes roughly 1 minute per call. Costs real telephony minutes.
    """
    target = normalise(to)
    allow = allowed_numbers()
    if target not in allow:
        return refuse(
            f"{to} is not on the allow list ({len(allow)} number(s) allowed).",
            "The owner adds numbers they own or may test to PROBE_ALLOWED_NUMBERS in "
            f"{REPO / '.env'}, comma-separated, then restarts the MCP server. Do not edit it yourself.",
        )
    if not 1 <= calls <= MAX_CALLS_PER_REQUEST:
        return refuse(f"calls must be 1-{MAX_CALLS_PER_REQUEST}, got {calls}.", "Ask for fewer calls.")
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,40}", label):
        return refuse(f"label {label!r} is not usable in a filename.", "Use letters, digits, . _ - (max 40).")
    done, cap = calls_today(target), daily_cap()
    if done + calls > cap:
        return refuse(
            f"{done} call(s) to {to} already today; {calls} more would pass the daily cap of {cap}.",
            "Wait until tomorrow, or the owner raises PROBE_DAILY_CALLS_PER_NUMBER.",
        )

    name = os.environ.get("PROBE_PROVIDER", "twilio")
    if name not in PROVIDERS:
        return refuse(f"PROBE_PROVIDER={name!r} is not one of {sorted(PROVIDERS)}.", "Fix it in .env.")
    provider = PROVIDERS[name]()
    try:
        with contextlib.redirect_stdout(sys.stderr):
            provider.check_env()
    except SystemExit as e:
        return refuse(f"{name} credentials missing: {e}", f"The owner fills them in {REPO / '.env'}.")

    host = os.environ.get("PROBE_PUBLIC_HOST") or await pc.ngrok_host()
    host = host.removeprefix("https://").rstrip("/")
    if not host:
        return refuse("No public host for the provider to stream audio to.",
                      "Start `ngrok http 8765`, or set PROBE_PUBLIC_HOST in .env.")

    before = set(RESULTS.glob("*.json"))
    # The runner prints progress for terminal users; keep it off the MCP wire.
    with contextlib.redirect_stdout(sys.stderr):
        await pc.run_calls(provider, host, to, label, calls=calls, gap_s=gap_s, out_dir=RESULTS,
                           script=script, with_transcript=bool(os.environ.get("DEEPGRAM_API_KEY")))
    return {
        "label": label,
        "provider": name,
        "calls": [evidence(json.loads(f.read_text(encoding="utf-8")), f.stem)
                  for f in sorted(set(RESULTS.glob("*.json")) - before)],
        "limits": LIMITS,
        "next": f"compare_labels('{label}') for a summary, or compare_labels('<old>', '{label}').",
    }


@mcp.tool(annotations=ToolAnnotations(title="Compare calls by label", readOnlyHint=True, openWorldHint=False))
def compare_labels(old: str, new: str | None = None) -> str:
    """Summarise one label's calls (medians and ranges), or compare two labels, old first.

    A change under 0.25 s, or one whose two sets of calls overlap, is reported as not a real change.
    """
    sums = []
    for label in [old] + ([new] if new else []):
        runs = cmp.load(label, RESULTS)
        if not runs:
            have = ", ".join(cmp.labels_in(RESULTS)) or "none"
            return f"No calls labelled {label!r}. Labels found: {have}"
        sums.append(cmp.summarise(label, runs))
    return cmp.table(sums)


@mcp.tool(annotations=ToolAnnotations(title="List recent probe reports", readOnlyHint=True, openWorldHint=False))
def list_results(label: str | None = None, limit: int = 10) -> list[dict]:
    """The most recent call reports, newest first, optionally only one label."""
    rows = []
    for f in sorted(RESULTS.glob("*.json"), reverse=True):
        try:
            r = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if label and r.get("label") != label:
            continue
        rows.append({"report": f.stem, "label": r.get("label"), "answered": r.get("answered"),
                     "q1_reply_after_s": r.get("q1_reply_after_s"), "bargein": r.get("bargein")})
        if len(rows) >= max(1, min(limit, 50)):
            break
    return rows


@mcp.tool(annotations=ToolAnnotations(title="Read one probe report", readOnlyHint=True, openWorldHint=False))
def read_report(report: str) -> str:
    """One report in full (markdown), by the name list_results or call_agent returned.

    The stereo recording sits beside it as <report>.wav: agent left, caller right.
    """
    path = (RESULTS / f"{report}.md").resolve()
    if path.parent != RESULTS or not path.is_file():
        return f"No report named {report!r}. Use list_results to see the names."
    wav = path.with_suffix(".wav")
    tail = f"\n\nRecording: {wav}" if wav.is_file() else ""
    return path.read_text(encoding="utf-8") + tail


def main() -> None:
    mcp.run("stdio")


if __name__ == "__main__":
    main()
