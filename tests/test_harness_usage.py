"""Token accounting off a dsh session log (cornerstone/fleet: 0 budget events).

The ledger recorded zero `budget` events for every attempt the fleet ever ran,
so `budget_today`, the token meters and every cap that would stop a pod burning
tokens on reasoning were blind.  The plumbing was all there —
`HarnessResult.tokens_*` → `store.add_tokens` → a `budget` event — and it was
fed by a parser that looked for field names dsh does not write.

These fixtures are the shapes `@deepseek-ai/dsh-llm-pi-ai` (`mapUsage`) and
`dsh-token-meter` actually use on a real install, plus the OpenAI/Anthropic
spellings the parser still accepts.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import pytest
import zstandard

from fleet.harness import dsh
from fleet.harness.dsh import decode_session_log, read_tokens, session_records
from fleet.model import Limits, ModelRef


@pytest.mark.parametrize("ordinary_kind", ["assistant/message", "assistant/chunk"])
def test_compaction_requests_are_charged_once_alongside_normal_or_legacy_usage(tmp_path, ordinary_kind):
    log = tmp_path / "compacted.jsonl"
    normal = {"inputTokens": 100, "outputTokens": 10}
    summary = {"inputTokens": 200, "outputTokens": 20, "cacheReadTokens": 50}
    records = [
        {"type": "session", "version": 3},
        {"type": ordinary_kind, "data": {"usage": normal}},
        {"type": "assistant/chunk", "data": {"usage": normal}},
        {"type": "compaction/summary", "data": {
            "usage": summary, "rawOutput": {"usage": summary}, "shadowedTokenCount": 999999,
        }},
        {"type": "user/message", "data": {"content": "summary checkpoint"}},
    ]
    log.write_text(''.join(json.dumps(r) + '\n' for r in records))
    assert read_tokens(log) == (350, 30, 50)


def write_log(path: Path, *frames: list[dict]) -> Path:
    """A session log the way dsh grows one: one zstd frame appended per batch."""
    blob = b""
    for records in frames:
        text = "".join(json.dumps(r) + "\n" for r in records)
        blob += zstandard.ZstdCompressor().compress(text.encode())
    path.write_bytes(blob)
    return path


def turn(*usages: dict) -> list[dict]:
    """A turn the way dsh writes one: per model request, a chunk then an identical message."""
    out: list[dict] = [{"type": "turn/start", "data": {}}]
    for usage in usages:
        out.append({"type": "assistant/chunk", "data": {"message": {"usage": usage}}})
        out.append({"type": "assistant/message", "data": {"message": {"usage": usage}}})
    out.append({"type": "turn/end", "data": {}})
    return out


def test_one_request_is_one_charge(tmp_path: Path) -> None:
    """The shape of the first real pod logs (6de5.2, 5543.1 on CT 100).

    Each `assistant/message` is one model request: its input is that request's
    own prompt — rising as the conversation grows, because the whole history is
    re-sent and re-billed every time — and its output is that request's
    completion, which goes up and down. So requests sum. Taking the largest
    request instead reported 18k of a turn that really cost 347k.
    """
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        turn(
            {"inputTokens": 10246, "outputTokens": 52, "totalTokens": 10298},
            {"inputTokens": 12702, "outputTokens": 308, "totalTokens": 13010},
            {"inputTokens": 13302, "outputTokens": 154, "totalTokens": 13456},
        ),
        turn({"inputTokens": 20465, "outputTokens": 142, "cacheReadTokens": 500, "cacheWriteTokens": 100}),
    )
    assert read_tokens(log) == (10246 + 12702 + 13302 + 20465, 52 + 308 + 154 + 142, 600)


def test_a_chunk_never_doubles_the_message_it_precedes(tmp_path: Path) -> None:
    """21 of 21 chunk/message pairs on the real logs carried identical numbers."""
    log = write_log(tmp_path / "session.jsonl.zstd", turn({"inputTokens": 900, "outputTokens": 30}))
    assert read_tokens(log) == (900, 30, 0)


def test_v3_canonical_usage_counts_once_and_normalizes_cached_input(tmp_path: Path) -> None:
    """Captured V3 shape: stream replay duplicates canonical pi-ai usage."""
    from fleet.config import charged_tokens

    usage = {"inputTokens": 60, "outputTokens": 10, "cacheReadTokens": 40, "totalTokens": 110}
    record = {
        "type": "assistant/message",
        "data": {
            "usage": usage,
            "stream": [{"chunk": {"usage": usage}}],
        },
    }
    log = write_log(tmp_path / "session.v3.jsonl.zstd", [{"type": "session", "version": 3}, record], [record])
    # Two identical completions are two charges; each embedded replay is zero.
    assert read_tokens(log) == (200, 20, 80)
    assert charged_tokens(*read_tokens(log)) == 140


def test_v3_zero_canonical_usage_does_not_fall_back_to_stream(tmp_path: Path) -> None:
    log = write_log(
        tmp_path / "session.v3.jsonl.zstd",
        [
            {"type": "session", "version": 3},
            {
                "type": "assistant/message",
                "data": {
                    "usage": {"inputTokens": 0, "outputTokens": 0},
                    "stream": [{"chunk": {"usage": {"inputTokens": 60, "outputTokens": 10}}}],
                },
            },
        ],
    )
    assert read_tokens(log) == (0, 0, 0)


def test_upstream_telemetry_disable_survives_sandbox_filter(tmp_path: Path) -> None:
    from fleet.sandbox import filter_env

    harness = dsh.DshHarness()
    model = ModelRef(name="test", endpoint="http://model.test/v1")
    env = harness.env(tmp_path, model, base={"DSH_TELEMETRY_DISABLED": "", "GITEA_TOKEN": "secret"})
    filtered = filter_env(env, harness.env_allow)
    assert filtered["DSH_TELEMETRY_DISABLED"] == "1"
    assert "GITEA_TOKEN" not in filtered


def test_a_log_with_only_chunks_still_counts_once_per_request(tmp_path: Path) -> None:
    """A harness that never writes the final message must not report zero — or double."""
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        [
            {"type": "turn/start"},
            {"type": "assistant/chunk", "data": {"usage": {"inputTokens": 100, "outputTokens": 5}}},
            {"type": "assistant/chunk", "data": {"usage": {"inputTokens": 100, "outputTokens": 5}}},
            {"type": "assistant/chunk", "data": {"usage": {"inputTokens": 140, "outputTokens": 9}}},
            {"type": "turn/end"},
        ],
    )
    assert read_tokens(log) == (240, 14, 0)


def test_the_openai_and_anthropic_spellings_still_count(tmp_path: Path) -> None:
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        turn({"prompt_tokens": 700, "completion_tokens": 90, "cached_tokens": 10}),
    )
    assert read_tokens(log) == (700, 90, 10)


def test_usage_in_a_later_frame_is_not_lost(tmp_path: Path) -> None:
    """dsh appends a frame as the session grows; a single-frame read sees only the preamble."""
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        [{"type": "session", "data": {}}, {"type": "request/header", "data": {"maxTokens": 256000}}],
        turn({"inputTokens": 42, "outputTokens": 7}),
    )
    assert len(list(session_records(log))) == 6  # both frames, not just the preamble
    assert read_tokens(log) == (42, 7, 0)


def test_a_session_that_never_reached_the_model_reports_zero(tmp_path: Path) -> None:
    """The one real log on the box: a full turn, no usage anywhere (it died on a credential)."""
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        [{"type": "turn/start"}, {"type": "assistant/chunk", "data": {"text": "..."}}, {"type": "turn/end"}],
    )
    assert read_tokens(log) == (0, 0, 0)


def test_maxTokens_is_a_setting_not_usage(tmp_path: Path) -> None:
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        [{"type": "request/header", "data": {"header": {"config": {"maxTokens": 256000}}}}],
    )
    assert read_tokens(log) == (0, 0, 0)


@pytest.mark.parametrize("body", [b"", b"not zstd, not json\n", b"\x28\xb5\x2f\xfdtruncated"])
def test_an_unreadable_log_is_never_an_attempt_failure(tmp_path: Path, body: bytes) -> None:
    log = tmp_path / "session.jsonl.zstd"
    log.write_bytes(body)
    assert read_tokens(log) == (0, 0, 0)


def test_missing_log_reports_zero(tmp_path: Path) -> None:
    assert read_tokens(None) == (0, 0, 0)
    assert read_tokens(tmp_path / "nope.jsonl.zstd") == (0, 0, 0)


def test_plain_jsonl_is_read_too(tmp_path: Path) -> None:
    log = tmp_path / "session.jsonl"
    log.write_text("".join(json.dumps(r) + "\n" for r in turn({"inputTokens": 5, "outputTokens": 6})))
    assert "turn/start" in decode_session_log(log)
    assert read_tokens(log) == (5, 6, 0)


def test_records_outside_a_turn_still_count(tmp_path: Path) -> None:
    """Turn markers are not required: the unit of charge is the request, not the turn."""
    log = write_log(
        tmp_path / "session.jsonl.zstd",
        [{"type": "assistant/message", "data": {"usage": {"inputTokens": 11, "outputTokens": 22}}}],
    )
    assert read_tokens(log) == (11, 22, 0)


# ------------------------------------------------------ live samples (#179)
#
# Two GPUs at 100%, twelve pods running, and `fleet watch` said `0/min` with
# every pod row at `↓ 0`: the bill landed once, at turn end, and pods that ran
# for a day and a half never showed a token. The stall watchdog already polls
# the log every second; now it reports what grew.


class _Proc:
    """Just enough of an `asyncio.subprocess.Process` for the watchdog."""

    def __init__(self) -> None:
        self.returncode: int | None = None
        self.pid = 4242

    def kill(self) -> None:
        self.returncode = -9


def _session_dir(tmp_path: Path) -> Path:
    home = tmp_path / "dsh-home" / "sessions" / "s1"
    home.mkdir(parents=True)
    return home


async def _settle() -> None:
    for _ in range(20):
        await asyncio.sleep(0.02)


async def test_the_watchdog_reports_growth_while_the_pod_runs(tmp_path: Path, monkeypatch) -> None:
    from fleet.harness.dsh import DshHarness, UsageMeter

    monkeypatch.setattr(dsh, "POLL_S", 0.01)
    monkeypatch.setattr(dsh, "USAGE_SAMPLE_S", 0.0)
    home = _session_dir(tmp_path)
    log = home / "session.jsonl.zstd"
    proc = _Proc()
    reported: list[tuple[int, int, int]] = []

    async def on_usage(tin: int, tout: int, tcache: int) -> None:
        reported.append((tin, tout, tcache))

    async def beat() -> None:
        pass

    meter = UsageMeter()
    task = asyncio.create_task(
        DshHarness()._watch_session_log(proc, tmp_path / "dsh-home", 0, beat, on_usage=on_usage, meter=meter)
    )
    write_log(log, turn({"inputTokens": 100, "outputTokens": 10}))
    await _settle()
    assert reported == [(100, 10, 0)]

    # The next request is its own charge; only the growth is reported.
    write_log(log, turn({"inputTokens": 100, "outputTokens": 10}), turn({"inputTokens": 150, "outputTokens": 20}))
    await _settle()
    assert reported == [(100, 10, 0), (150, 20, 0)]

    proc.returncode = 0
    assert await task is False
    # The turn-end read owes nothing: everything reached the ledger live.
    assert meter.remainder(read_tokens(log)) == (0, 0, 0)


async def test_a_sample_the_sentinel_could_not_take_is_offered_again(tmp_path: Path, monkeypatch) -> None:
    """A store blip delays a number; it must never lose one, because the
    turn-end read subtracts whatever the meter says was reported."""
    from fleet.harness.dsh import DshHarness, UsageMeter

    monkeypatch.setattr(dsh, "POLL_S", 0.01)
    monkeypatch.setattr(dsh, "USAGE_SAMPLE_S", 0.0)
    home = _session_dir(tmp_path)
    log = home / "session.jsonl.zstd"
    proc = _Proc()
    calls: list[tuple[int, int, int]] = []
    fail = {"n": 1}

    async def flaky(tin: int, tout: int, tcache: int) -> None:
        calls.append((tin, tout, tcache))
        if fail["n"]:
            fail["n"] -= 1
            raise RuntimeError("postgres went away")

    async def beat() -> None:
        pass

    meter = UsageMeter()
    task = asyncio.create_task(
        DshHarness()._watch_session_log(proc, tmp_path / "dsh-home", 0, beat, on_usage=flaky, meter=meter)
    )
    write_log(log, turn({"inputTokens": 100, "outputTokens": 10}))
    await _settle()
    assert calls == [(100, 10, 0)]
    assert meter.reported == (0, 0, 0)  # not committed: the sentinel never took it

    write_log(log, turn({"inputTokens": 100, "outputTokens": 10}), turn({"inputTokens": 50, "outputTokens": 5}))
    await _settle()
    assert calls[-1] == (150, 15, 0)  # the whole unreported total, again
    assert meter.reported == (150, 15, 0)
    proc.returncode = 0
    await task


def test_the_meter_never_bills_twice_and_never_goes_backwards() -> None:
    from fleet.harness.dsh import UsageMeter

    meter = UsageMeter()
    meter.commit((100, 10, 0))
    assert meter.remainder((250, 30, 0)) == (150, 20, 0)
    # A read that failed mid-frame reports zeros: nothing new, nothing negative.
    assert meter.delta((0, 0, 0)) == (0, 0, 0)
    meter.commit((0, 0, 0))
    assert meter.reported == (100, 10, 0)


async def test_run_returns_only_what_the_samples_missed(tmp_path: Path, monkeypatch) -> None:
    """`HarnessResult.tokens_*` is the unreported tail, so the sentinel's final
    `add_tokens` lands on top of the live `budget` events without doubling."""
    from fleet.harness.dsh import DshHarness

    monkeypatch.setattr(dsh, "POLL_S", 0.01)
    monkeypatch.setattr(dsh, "USAGE_SAMPLE_S", 0.0)
    home = _session_dir(tmp_path)
    log = home / "session.jsonl.zstd"
    write_log(log, turn({"inputTokens": 100, "outputTokens": 10}))
    reported: list[tuple[int, int, int]] = []

    async def on_usage(tin: int, tout: int, tcache: int) -> None:
        reported.append((tin, tout, tcache))
        # dsh keeps writing after the last sample the watchdog will take.
        monkeypatch.setattr(dsh, "USAGE_SAMPLE_S", 3600.0)
        write_log(log, turn({"inputTokens": 100, "outputTokens": 10}), turn({"inputTokens": 7, "outputTokens": 3}))

    async def beat() -> None:
        pass

    harness = DshHarness()
    harness.command = lambda task_path: [sys.executable, "-c", "import time; time.sleep(0.3); print('done')"]  # type: ignore[method-assign]
    harness.env = lambda dsh_home, model: dict(os.environ)  # type: ignore[method-assign]
    task = tmp_path / "task.md"
    task.write_text("do it\n", encoding="utf-8")
    result = await harness.run(
        workdir=tmp_path,
        task_path=task,
        dsh_home=tmp_path / "dsh-home",
        model=ModelRef(name="m", endpoint="http://x", served_name="m"),
        mcp_cmd=[],
        limits=Limits(stall_s=0),
        on_heartbeat=beat,
        on_usage=on_usage,
    )
    assert reported and reported[0] == (100, 10, 0)
    assert (result.tokens_in, result.tokens_out) == (7, 3)


async def test_flat_log_is_not_a_stall_while_the_pod_waits_on_an_answer(tmp_path: Path) -> None:
    """cornerstone/fleet#300: the sentinel holds its stall clock while the attempt
    is `needs_answer`; the harness's own flat-log kill must hold the same way."""
    _session_dir(tmp_path)
    proc = _Proc()
    waiting = True

    async def beat() -> None:
        pass

    task = asyncio.create_task(
        dsh.DshHarness()._watch_session_log(proc, tmp_path / "dsh-home", 1, beat, is_waiting=lambda: waiting)
    )
    await asyncio.sleep(2.5)
    assert not task.done(), "a pod blocked on ask was killed for a flat session log"
    waiting = False
    await asyncio.sleep(2.5)
    assert task.done() and task.result() is True, "once the wait ends the flat-log clock must run again"


async def test_subagent_usage_is_added_live_without_losing_parent_growth(tmp_path: Path, monkeypatch) -> None:
    """A newer, smaller child log must not replace the conductor's bill."""
    monkeypatch.setattr(dsh, "POLL_S", 0.01)
    monkeypatch.setattr(dsh, "USAGE_SAMPLE_S", 0.0)
    home = tmp_path / "dsh-home"
    parent = _session_dir(tmp_path) / "session.jsonl.zstd"
    child = parent.parent / "child.jsonl.zstd"
    proc = _Proc()
    reported = []

    async def on_usage(*tokens):
        reported.append(tokens)

    async def beat():
        pass

    meter = dsh.UsageMeter()
    task = asyncio.create_task(
        dsh.DshHarness()._watch_session_log(
            proc,
            home,
            0,
            beat,
            on_usage=on_usage,
            meter=meter,
        )
    )
    try:
        write_log(parent, turn({"inputTokens": 100, "outputTokens": 10}))
        await _settle()
        write_log(parent, turn({"inputTokens": 150, "outputTokens": 20}))
        write_log(child, turn({"inputTokens": 30, "outputTokens": 3, "cacheReadTokens": 4}))
        await _settle()
        assert tuple(map(sum, zip(*reported, strict=True))) == (180, 23, 4)
        # A parent read temporarily fails while the child keeps growing. Each
        # session needs its own high-water mark, not just the aggregate's max.
        parent.write_bytes(b"\x28\xb5\x2f\xfdtruncated")
        write_log(child, turn({"inputTokens": 40, "outputTokens": 5, "cacheReadTokens": 4}))
        await _settle()
        assert tuple(map(sum, zip(*reported, strict=True))) == (190, 25, 4)
        write_log(parent, turn({"inputTokens": 170, "outputTokens": 21}))
        await _settle()
        assert tuple(map(sum, zip(*reported, strict=True))) == (210, 26, 4)
    finally:
        proc.returncode = 0
        await task


async def test_final_usage_includes_all_children(tmp_path: Path):
    home = tmp_path / "dsh-home"
    parent = _session_dir(tmp_path) / "session.jsonl.zstd"
    write_log(parent, turn({"inputTokens": 100, "outputTokens": 10}))
    write_log(parent.parent / "child.jsonl.zstd", turn({"inputTokens": 30, "outputTokens": 3}))
    harness = dsh.DshHarness()
    harness.command = lambda _: [sys.executable, "-c", "print('done')"]

    async def beat():
        pass

    result = await harness.run(
        workdir=tmp_path,
        task_path=tmp_path / "task.md",
        dsh_home=home,
        model=ModelRef(name="m", endpoint="http://x"),
        mcp_cmd=[],
        limits=Limits(stall_s=0),
        on_heartbeat=beat,
    )
    assert (result.tokens_in, result.tokens_out, result.tokens_cache) == (130, 13, 0)


@pytest.mark.parametrize("stop", ["cancel", "stall"])
async def test_stopping_a_pod_flushes_unreported_child_usage(tmp_path, monkeypatch, stop):
    """Budget/pause cancellation must not discard the last completed requests."""
    home = tmp_path / "dsh-home"
    parent = _session_dir(tmp_path) / "session.jsonl.zstd"
    write_log(parent, turn({"inputTokens": 100, "outputTokens": 10}))
    write_log(parent.parent / "child.jsonl.zstd", turn({"inputTokens": 30, "outputTokens": 3}))
    monkeypatch.setattr(dsh, "POLL_S", 0.01)
    monkeypatch.setattr(dsh, "USAGE_SAMPLE_S", 3600)
    processes = []
    create = asyncio.create_subprocess_exec

    async def capture(*args, **kwargs):
        proc = await create(*args, **kwargs)
        processes.append(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture)
    harness = dsh.DshHarness()
    harness.command = lambda _: [sys.executable, "-c", "import time; time.sleep(10)"]
    started = asyncio.Event()
    reported = []

    async def beat():
        started.set()

    async def usage(*tokens):
        reported.append(tokens)

    task = asyncio.create_task(
        harness.run(
            workdir=tmp_path,
            task_path=tmp_path / "task.md",
            dsh_home=home,
            model=ModelRef(name="m", endpoint="http://x"),
            mcp_cmd=[],
            limits=Limits(stall_s=1 if stop == "stall" else 0),
            on_heartbeat=beat,
            on_usage=usage,
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        if stop == "cancel":
            task.cancel()
        with pytest.raises(asyncio.CancelledError if stop == "cancel" else dsh.HarnessStalled):
            await task
        assert reported == [(130, 13, 0)]
        assert all(proc.returncode is not None for proc in processes)
    finally:
        for proc in processes:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
