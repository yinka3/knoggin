"""Remove a plain reply's written-out plan and tool calls, keeping its answer.

Measured runs (Gemma 4 31B) sometimes answered in plain text that copied the
prompt's scaffolding: an ``<execution_phase>`` plan, tool calls written as
``<tool_use>`` markup or the model's own call syntax, ``<thought>`` notes and
a ``<cited_references>`` list. Gemma 4 26B added submit_answer written out
with its JSON arguments, its own tags (``<status_report>``) and ``<cite>``
tags around notebook labels. A plain reply is taken as the final answer, so
all of that reached the user. Only plain replies are cleaned: an answer given
through submit_answer may legitimately discuss such markup.
"""

from __future__ import annotations

import json
import re

# Blocks that are never part of the answer, removed with what they hold.
_BLOCKS = (
    "execution_phase", "thought", "thinking", "plan", "tool_use", "tool_call",
    "tool_code", "cited_references", "question_type",
)
# Wrappers around the answer itself: the tags go, the text stays.
_WRAPPERS = ("synthesize", "answer", "final_answer", "response")

_BLOCK = re.compile(
    r"<(?P<tag>" + "|".join(_BLOCKS) + r")\b[^>]*?(?:>|\n).*?</(?P=tag)\s*>",
    re.IGNORECASE | re.DOTALL,
)
# An opened block the reply never closed runs to the end of the reply.
_UNCLOSED = re.compile(
    r"<(?:" + "|".join(_BLOCKS) + r")\b.*\Z", re.IGNORECASE | re.DOTALL
)
_WRAPPER = re.compile(r"</?(?:" + "|".join(_WRAPPERS) + r")\s*>", re.IGNORECASE)
# A call in the model's own syntax: <call:name{...}> ... </call>.
_CALL = re.compile(r"<call:[^>]*>.*?(?:</call>|\Z)", re.IGNORECASE | re.DOTALL)
# A call in special-token form, <|tool_call>call:name{...}<tool_call|>, often
# left unclosed (Gemma 4 26B); a written-out tool response is removed the same way.
_TOKEN_CALL = re.compile(
    r"<\|(?P<tag>tool_call|tool_response)>.*?(?:<(?P=tag)\|>|\Z)", re.DOTALL
)
_EMPTY_CODE = re.compile(r"<code>\s*</code>", re.IGNORECASE)
# Any other tag with an underscore in its name (<status_report>) is the
# model's own markup, never HTML: the tags go, the text stays.
_UNDERSCORE_TAG = re.compile(r"</?[a-z]+(?:_[a-z]+)+\s*>", re.IGNORECASE)
# A <cite> holding only notebook labels (<cite>C1</cite>, <cite>M2, ep_ab12</cite>).
_LABEL = r"(?:[A-Za-z]{1,3}\d+|ep_[0-9a-f]+)"
_CITE_LABELS = re.compile(
    rf"<cite>\s*{_LABEL}(?:\s*,\s*{_LABEL})*\s*</cite>", re.IGNORECASE
)
_CITED_LINE = re.compile(r"^\s*cited references\s*:.*$", re.IGNORECASE | re.MULTILINE)
_BLANK_LINES = re.compile(r"\n{3,}")
# submit_answer written out as text, with the answer in it, in either form
# measured: <submit_answer content="..."/> or <submit_answer><content>...</content>.
_SUBMIT_ATTRIBUTE = re.compile(r'<submit_answer\b[^>]*?\bcontent="([^"]*)"', re.IGNORECASE)
_SUBMIT_ELEMENT = re.compile(
    r"<submit_answer\b[^>]*>.*?<content>(.*?)</content>", re.IGNORECASE | re.DOTALL
)
# ...or with the call's JSON arguments inside: <submit_answer>{"content": ...}.
_SUBMIT_JSON = re.compile(
    r"<submit_answer\b[^>]*>\s*(\{.*\})\s*(?:</submit_answer>|\Z)",
    re.IGNORECASE | re.DOTALL,
)


def _submitted_answer(text: str) -> str | None:
    """The answer in a submit_answer written out as text, if there is one."""

    match = _SUBMIT_ATTRIBUTE.search(text) or _SUBMIT_ELEMENT.search(text)
    if match is not None:
        return match.group(1)
    match = _SUBMIT_JSON.search(text)
    if match is None:
        return None
    try:
        content = json.loads(match.group(1)).get("content")
    except (ValueError, AttributeError):
        return None
    return content if isinstance(content, str) and content.strip() else None


def strip_reply_scaffolding(text: str) -> str:
    """The reply without written-out plans, tool calls or citation lists.

    A reply that wrote out submit_answer keeps only the answer it gave there.
    """

    submitted = _submitted_answer(text)
    if submitted is not None:
        text = submitted
    cleaned = _BLOCK.sub("", text)
    cleaned = _CALL.sub("", cleaned)
    cleaned = _TOKEN_CALL.sub("", cleaned)
    cleaned = _UNCLOSED.sub("", cleaned)
    cleaned = _EMPTY_CODE.sub("", cleaned)
    cleaned = _WRAPPER.sub("", cleaned)
    cleaned = _UNDERSCORE_TAG.sub("", cleaned)
    cleaned = _CITE_LABELS.sub("", cleaned)
    cleaned = _CITED_LINE.sub("", cleaned)
    return _BLANK_LINES.sub("\n\n", cleaned).strip()
