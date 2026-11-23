"""DSH's final report is a message, never its multiplexed terminal transcript."""
import json
import os
import sys

import pytest
import zstandard

from fleet.harness import dsh
from fleet.model import Limits, ModelRef, Outcome


def message(*blocks):
    return {"type": "assistant/message", "data": {"message": {"role": "assistant", "content": list(blocks)}}}


def text(value):
    return {"type": "text", "text": value}


def write_session(path, workdir, messages, *, depth=0):
    path.parent.mkdir(parents=True, exist_ok=True)
    header = {"type": "session", "version": 3, "cwd": str(workdir), "delegationDepth": depth}
    # Separate zstd frames, as the live session appends them.
    path.write_bytes(b"".join(zstandard.ZstdCompressor().compress((json.dumps(r)+"\n").encode())
                             for r in [header, *messages]))
    return path


def test_final_report_excludes_reasoning_tools_and_newer_children(tmp_path):
    home = tmp_path / "home"
    main = write_session(home / "main.jsonl.zstd", tmp_path, [
        message(text("Let me inspect this"), {"type": "tool-call", "name": "read"}),
        {"type": "tool/result", "data": {"text": "DECLINED: an unrelated tool example"}},
        message({"type": "reasoning", "text": "I'll write the final body now"},
                text("Fixed the crop parser. Tests pass.")),
    ])
    child = write_session(home / "child.jsonl.zstd", tmp_path, [message(text("DECLINED: child task"))], depth=1)
    os.utime(child, ns=(main.stat().st_mtime_ns + 1000,) * 2)
    assert dsh.final_session_message(home, tmp_path, {}) == (main, "Fixed the crop parser. Tests pass.")


def test_old_success_cannot_mask_current_incomplete_root(tmp_path):
    home = tmp_path / "home"
    write_session(home / "old.jsonl.zstd", tmp_path, [message(text("Earlier success"))])
    before = dsh.session_log_stats(home)
    current = write_session(home / "current.jsonl.zstd", tmp_path, [
        message(text("Intermediate note"), {"type": "tool-call", "name": "read"}),
    ])
    assert dsh.final_session_message(home, tmp_path, before) == (current, "")


@pytest.mark.parametrize("content", [[{"type": "reasoning", "text": "DECLINED: thought only"}], []])
def test_reasoning_only_is_not_a_final_report(tmp_path, content):
    log = write_session(tmp_path / "root.jsonl.zstd", tmp_path, [message(*content)])
    assert dsh.final_session_message(tmp_path, tmp_path, {}) == (log, "")


def test_final_report_is_bounded_and_unrelated_workdirs_are_ignored(tmp_path):
    log = write_session(tmp_path / "root.jsonl.zstd", tmp_path, [message(text("x" * 100_000))])
    assert len(dsh.final_session_message(tmp_path, tmp_path, {})[1]) == dsh.FINAL_MESSAGE_CHARS
    assert dsh.final_session_message(tmp_path, tmp_path / "other", {}) is None
    assert dsh.final_session_message(tmp_path, tmp_path, dsh.session_log_stats(tmp_path)) is None
    assert log.exists()


def test_corrupt_session_log_does_not_crash_final_report_selection(tmp_path):
    (tmp_path / "broken.jsonl.zstd").write_bytes(dsh.ZSTD_MAGIC + b"broken")
    assert dsh.final_session_message(tmp_path, tmp_path, {}) is None


@pytest.mark.parametrize("interactive", [False, True])
async def test_harness_uses_final_message_for_report_and_outcome(tmp_path, monkeypatch, interactive):
    home = tmp_path / "home"
    main = home / "session.jsonl.zstd"
    final = "Fixed the timeout. test_workflow_budget proves the limit is preserved."
    transcript = "dsh: reasoning:\nLet me consider DECLINED: a rejected approach\n" + final
    harness = dsh.DshHarness(interactive=interactive, attempt_id="test.1")
    if interactive:
        async def run_session(*args, **kwargs):
            write_session(main, tmp_path, [message({"type": "reasoning", "text": "Let me think"}, text(final))])
            return 0, transcript, None
        monkeypatch.setattr(dsh.tmux, "run_session", run_session)
    else:
        records = [{"type": "session", "version": 3, "cwd": str(tmp_path), "delegationDepth": 0},
                   message({"type": "reasoning", "text": "Let me think"}, text(final))]
        code = ("from pathlib import Path; p=Path(" + repr(str(main)) + "); p.parent.mkdir(parents=True); "
                "p.write_text(" + repr("".join(json.dumps(r)+"\n" for r in records))
                + "); print(" + repr(transcript) + ")")
        harness.command = lambda _: [sys.executable, "-c", code]

    async def beat():
        pass

    result = await harness.run(workdir=tmp_path, task_path=tmp_path / "task.md", dsh_home=home,
                               model=ModelRef(name="m", endpoint="http://x"), mcp_cmd=[],
                               limits=Limits(stall_s=0), on_heartbeat=beat)
    assert result.outcome == Outcome.DONE
    assert result.summary == final
    assert result.session_log == str(main)
    assert "dsh: reasoning" in result.output_tail, "diagnostic evidence is retained separately"
