"""Name what a plain-text answer relied on, after it was written.

An answer normally comes through submit_answer with its cited_references.
When the model answers in plain text instead, the executor keeps that text as
the answer (it has already streamed to the user), but nothing is cited: its
sources, the tool track record and the Brain lines it followed all go
uncredited. One short call to the small model, with thinking off, recovers
the citations for the text as it is.
"""

from __future__ import annotations

from typing import Any, List

from pydantic import BaseModel, Field

from common.schema.agent.brain import QUESTION_TYPES

SYSTEM = f"""\
An assistant answered a question in plain text without listing its citations.
Name the labels it relied on: notebook labels (such as M1, D2, WR1, FL1, CMD1)
whose evidence the answer states or uses, and working-memory labels (BR1, ...)
for lines the answer followed, including a length, format or tone preference
it applied. Name only labels that appear below; leave out anything the answer
did not use. Also say what kind of question it was, one of:
{", ".join(QUESTION_TYPES)}.
Return JSON: {{"cited_references": ["M1"], "question_type": "other"}}
"""


class AnswerCitations(BaseModel):
    cited_references: List[str] = Field(default_factory=list)
    question_type: str = "other"


def citation_prompt(*, query: str, answer: str, evidence: str, working_memory: str) -> str:
    parts = [f"QUESTION:\n{query}"]
    if evidence:
        parts.append(f"EVIDENCE (the run notebook):\n{evidence}")
    if working_memory:
        parts.append(f"WORKING MEMORY:\n{working_memory}")
    parts.append(f"ANSWER:\n{answer}")
    return "\n\n".join(parts)


async def recover_citations(
    llm: Any,
    *,
    query: str,
    answer: str,
    evidence: str,
    working_memory: str,
    model: str | None = None,
    aac_budget: Any = None,
) -> AnswerCitations:
    """Ask once which labels the answer relied on; the caller drops unknown ones."""

    return await llm.generate_structured(
        response_model=AnswerCitations,
        system=SYSTEM,
        user=citation_prompt(
            query=query, answer=answer, evidence=evidence, working_memory=working_memory
        ),
        model=model,
        temperature=0.0,
        reasoning="off",
        aac_budget=aac_budget,
    )
