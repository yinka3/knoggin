"""A second look at Context blocks an update added beside existing ones.

The update prompt says to replace a block when its fact changes, but models
often add the new state beside the old one ("Moved to Denver" next to "Lives
in Boston"), and both then read as current. A narrow follow-up question is
easier to get right than that rule inside a long reconciliation: for each
added block, does it update one of the existing blocks in its section? When
it does, the add becomes a replace whose text keeps what is still true.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from loguru import logger

from common.schema.context import (
    AssertionKind,
    ContextAdd,
    ContextBlockRecord,
    ContextDelete,
    ContextReplace,
    LLMContextAdditionChecks,
    LLMContextUpdate,
)
from core.knowledge.context.prompts import get_context_addition_check_prompt

_WORD = re.compile(r"[a-z0-9]+")
# Words that say nothing about which fact a block is about.
_FILLER = frozenset({
    "the", "and", "for", "with", "that", "this", "from", "has", "have", "had",
    "was", "were", "are", "is", "his", "her", "their", "they", "user", "about",
    "into", "now", "not", "but", "also", "who", "which", "will", "would",
})


@dataclass(frozen=True, slots=True)
class _Addition:
    index: int  # position in the update's operations
    operation: ContextAdd
    candidates: tuple[str, ...]  # C handles, most similar first


def _words(markdown: str) -> set[str]:
    return {
        word for word in _WORD.findall(markdown.lower())
        if len(word) > 2 and word not in _FILLER
    }


class ContextAdditionChecker:
    """Turn an added block into a replace when it is a newer state of an
    existing one. Any failure keeps the update as the model wrote it."""

    def __init__(self, *, llm: Any, model: str | None = None, max_candidates: int = 12) -> None:
        self._llm = llm
        self._model = model
        self._max_candidates = max_candidates

    def additions(
        self, output: LLMContextUpdate, blocks: dict[str, ContextBlockRecord]
    ) -> list[_Addition]:
        """Added blocks with existing blocks in their section to compare."""

        # A block another edit already changes, or a forget removes, is not a
        # candidate; user-written blocks are the user's to change.
        taken = {
            operation.target.handle
            for operation in output.operations
            if isinstance(operation, (ContextReplace, ContextDelete))
        } | {block.handle for request in output.forget for block in request.blocks}
        found = []
        for index, operation in enumerate(output.operations):
            if not isinstance(operation, ContextAdd):
                continue
            words = _words(operation.markdown)
            ranked = sorted(
                (
                    handle for handle, block in blocks.items()
                    if block.section_key == operation.section_key
                    and block.assertion_kind is not AssertionKind.HUMAN_ASSERTED
                    and handle not in taken
                ),
                # Most shared words first; the same fact can share none
                # ("Lives in Boston", "Moved to Denver"), so none is not out.
                key=lambda handle: -len(words & _words(blocks[handle].markdown)),
            )
            if ranked:
                found.append(_Addition(index, operation, tuple(ranked[: self._max_candidates])))
        return found

    async def check(
        self,
        *,
        user_name: str,
        output: LLMContextUpdate,
        blocks: dict[str, ContextBlockRecord],
    ) -> tuple[LLMContextUpdate, tuple[str, ...]]:
        """The update with confirmed additions turned into replaces, and the
        C handles they replace."""

        additions = self.additions(output, blocks)
        if not additions:
            return output, ()
        try:
            decided = await self._llm.generate_structured(
                response_model=LLMContextAdditionChecks,
                system=get_context_addition_check_prompt(user_name),
                user=_brief(additions, blocks),
                temperature=0.0,
                model=self._model,
            )
        except Exception as exc:
            logger.warning("Context addition check failed; keeping the additions: {}", exc)
            return output, ()
        by_handle = {f"N{number}": addition for number, addition in enumerate(additions, start=1)}
        operations = list(output.operations)
        replaced: list[str] = []
        decided_new: set[str] = set()
        for check in decided.checks:
            addition = by_handle.get(check.new)
            if addition is None or check.new in decided_new or check.replaces is None:
                continue
            decided_new.add(check.new)
            target = check.replaces.handle
            if target not in addition.candidates or target in replaced:
                logger.warning(
                    "Context addition check named {} for {}, which it may not replace",
                    target, check.new,
                )
                continue
            payload = addition.operation.model_dump(exclude={"operation", "source_time_ms"})
            operations[addition.index] = ContextReplace.model_validate({
                **payload,
                "operation": "replace",
                "target": {"handle": target},
                "markdown": check.markdown or addition.operation.markdown,
            })
            replaced.append(target)
        if not replaced:
            return output, ()
        logger.info("Context addition check turned {} additions into replaces", len(replaced))
        return output.model_copy(update={"operations": operations}), tuple(replaced)


def _brief(additions: list[_Addition], blocks: dict[str, ContextBlockRecord]) -> str:
    lines = ["NEW BLOCKS:"]
    for number, addition in enumerate(additions, start=1):
        lines.extend((
            f"[N{number}] section={addition.operation.section_key} "
            f"candidates={', '.join(addition.candidates)}",
            "<block>",
            addition.operation.markdown.strip(),
            "</block>",
        ))
    lines.extend(("", "CANDIDATES:"))
    shown = dict.fromkeys(handle for addition in additions for handle in addition.candidates)
    for handle in shown:
        lines.extend((f"[{handle}]", "<block>", blocks[handle].markdown.strip(), "</block>"))
    return "\n".join(lines)
