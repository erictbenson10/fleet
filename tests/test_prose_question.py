"""A question written in prose is not a question anybody was asked.

On 2026-09-04, 13 of 14 parked attempts ended the same way: the model wrote
"Options: 1. Ask a human… 2. Reject… 3. Implement" into its final message
instead of calling `ask`. No question was opened, nothing changed, and the run
burned an attempt on a decision no human ever saw (cornerstone/fleet#76). The
classifier below is deliberately narrow — the sentinel only consults it for a
turn that produced no commits and opened no question — but narrow is not the
same as sloppy, so the false-positive cases are tested as hard as the true ones.
"""

from __future__ import annotations

import pytest

from fleet.sentinel import looks_like_options_in_prose, strip_reasoning

# The shape that actually happened, as one paragraph.
INCIDENT = (
    "I cannot tell which behaviour is intended here.\n\n"
    "Options: 1. Ask a human what the button should do 2. Reject the issue as "
    "underspecified 3. Implement my best guess and note it in the PR"
)


@pytest.mark.parametrize(
    "message",
    [
        INCIDENT,
        "Options:\n1. Ask a human\n2. Reject the issue\n3. Implement my best guess",
        "Two options:\n\n- keep the column and deprecate it\n- drop it in this PR",
        "- **Option A**: keep the column\n- **Option B**: drop it",
        "1. Option A — keep the column\n2. Option B — drop it",
        "**Options**\n\nI see three:\n(1) ask, (2) reject, (3) guess",
        "dsh: reasoning: weighing it up\nOptions:\n* ask a human\n* decline the issue",
    ],
)
def test_a_question_written_as_a_list_of_options_is_recognised(message: str):
    assert looks_like_options_in_prose(message) is True


@pytest.mark.parametrize(
    "message",
    [
        "",
        "   \n\n",
        "Fixed the off-by-one in queue.py; test_queue_wraps_at_the_boundary proves it.",
        # A list of work done is not a question.
        "What I did:\n1. reproduced the bug\n2. fixed it in store.py\n3. ran the suite",
        # One option is a decision, not a fork in the road.
        "Options:\n- I went with the narrower fix",
        # The word alone, with nothing enumerated.
        "There were options here but the issue names the one it wants.",
        # Thinking that never reached the human is not the final message.
        "<think>Options: 1. ask 2. reject 3. guess</think>\n\nFixed it in one line.",
        "dsh: reasoning: Options: 1. ask a human 2. reject\ndsh: reasoning: I will just fix it",
        # A declared decline is already the right ending; it must not be re-read as a question.
        "**DECLINED:** the issue asks for a product decision, not a bug fix.",
    ],
)
def test_everything_else_is_left_alone(message: str):
    assert looks_like_options_in_prose(message) is False


def test_strip_reasoning_removes_both_shapes_of_thinking():
    assert strip_reasoning("<think>hmm</think>the answer") == "the answer"
    assert strip_reasoning("<thinking>a\nb</thinking>  done  ") == "done"
    # A stream cut mid-thought leaves the block open; it is still thinking.
    assert strip_reasoning("visible\n<think>cut off here") == "visible"
    assert strip_reasoning("dsh: reasoning: I'll read CONTEXT.md\nthe answer") == "the answer"
    assert strip_reasoning("dsh: reasoning: only ever thought about it") == ""
    assert strip_reasoning("") == ""
    # Prose that merely mentions the word survives intact.
    assert strip_reasoning("my reasoning is in the PR body") == "my reasoning is in the PR body"
