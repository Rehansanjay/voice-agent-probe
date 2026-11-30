"""Check the MCP server end to end, without placing a real call.

    python -m tests.mcp_check

1. Over real stdio, the way Claude Code / Cursor / Codex start it: the tools are
   listed, an unlisted number is refused, a path outside results/ can't be read.
2. Over an in-memory MCP client, with the rehearsal's fake agent standing in for
   the phone call: two calls are measured and returned as evidence, a third and
   fourth hit the daily cap, compare/list/read work on what was saved.
"""

import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path

from mcp.client import Client
from mcp.client.stdio import StdioServerParameters

REPO = Path(__file__).resolve().parent.parent
ALLOWED = "+1 555 000-1111"
FAILS = []


def expect(ok: bool, what: str) -> None:
    print(f"{'OK ' if ok else 'BAD'} {what}")
    if not ok:
        FAILS.append(what)


def payload(result) -> object:
    """A tool's return value, from structured content if present, else its text."""
    if result.structured_content is not None:
        sc = result.structured_content
        return sc.get("result", sc) if isinstance(sc, dict) and set(sc) == {"result"} else sc
    text = "".join(getattr(c, "text", "") for c in result.content)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


async def over_stdio(results: Path) -> None:
    env = {**os.environ, "PROBE_RESULTS_DIR": str(results), "PROBE_ALLOWED_NUMBERS": ALLOWED}
    params = StdioServerParameters(command=sys.executable, args=[str(REPO / "probe" / "mcp_server.py")],
                                   env=env, cwd=str(Path(tempfile.gettempdir())))
    async with Client(params) as c:
        names = sorted(t.name for t in (await c.list_tools()).tools)
        expect(names == ["call_agent", "compare_labels", "list_results", "read_report"], f"stdio tools: {names}")
        r = payload(await c.call_tool("call_agent", {"to": "+919999999999", "label": "x"}))
        expect(isinstance(r, dict) and "not on the allow list" in r.get("refused", ""), f"unlisted number refused: {r}")
        r = payload(await c.call_tool("read_report", {"report": "../.env"}))
        expect(isinstance(r, str) and r.startswith("No report named"), "read_report stays inside results/")
        r = payload(await c.call_tool("compare_labels", {"old": "nothing"}))
        expect(isinstance(r, str) and "No calls labelled" in r, "compare on an empty folder explains itself")


async def with_fake_agent(results: Path) -> None:
    os.environ.update(PROBE_RESULTS_DIR=str(results), PROBE_ALLOWED_NUMBERS=ALLOWED, PROBE_PROVIDER="twilio",
                      PROBE_PUBLIC_HOST="fake.example", PROBE_DAILY_CALLS_PER_NUMBER="3",
                      TWILIO_ACCOUNT_SID="ACfake", TWILIO_AUTH_TOKEN="fake", TWILIO_FROM_NUMBER="+15550000000")
    os.environ.pop("DEEPGRAM_API_KEY", None)
    from probe import mcp_server as ms
    from tests import rehearse as rh

    clips = {k: rh.pc.read_wav(rh.CLIPS / f"{k}.wav") for k in ("greeting", "answer", "long")}
    log: dict = {}
    ms.PROVIDERS = {"twilio": lambda: rh.fake_provider("twilio", 8765, clips, log, rh.REPLY_DELAY)}

    async with Client(ms.mcp) as c:
        r = payload(await c.call_tool("call_agent", {"to": "+15550001111", "label": "before", "calls": 2,
                                                     "gap_s": 1}))
        calls = r.get("calls", []) if isinstance(r, dict) else []
        expect(len(calls) == 2, f"two calls returned ({len(calls)})")
        for i, call in enumerate(calls, 1):
            m = call.get("measured_s", {})
            want = rh.END_GAP + rh.REPLY_DELAY + rh.pc.speech_lead_s(clips["answer"])
            got = m.get("q1_reply_after_s")
            expect(call.get("answered") and got is not None and abs(got - want) <= 0.15,
                   f"call {i}: reply measured {got}, built in {want:.2f}")
            expect(call.get("bargein") == "stopped", f"call {i}: barge-in {call.get('bargein')}")
        expect(bool(r.get("limits")) if isinstance(r, dict) else False, "limits travel with the numbers")
        expect(len(json.dumps(r)) < 3000, f"result stays small ({len(json.dumps(r))} chars)")

        r = payload(await c.call_tool("call_agent", {"to": ALLOWED, "label": "after", "calls": 2}))
        expect(isinstance(r, dict) and "daily cap" in r.get("refused", ""), f"cap counts saved calls: {r}")

        r = payload(await c.call_tool("compare_labels", {"old": "before"}))
        expect(isinstance(r, str) and "2 of 2" in r, "compare summarises the saved calls")
        rows = payload(await c.call_tool("list_results", {"label": "before"}))
        expect(isinstance(rows, list) and len(rows) == 2, f"list_results finds both ({rows!r:.120})")
        text = payload(await c.call_tool("read_report", {"report": rows[0]["report"]})) if rows else ""
        expect(isinstance(text, str) and "Recording:" in text, "read_report returns the report and recording path")


async def main() -> None:
    with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
        print("-- over stdio")
        await over_stdio(Path(a))
        print("-- in memory, fake agent")
        await with_fake_agent(Path(b))
    print("PASS" if not FAILS else f"FAIL ({len(FAILS)})")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    asyncio.run(main())
