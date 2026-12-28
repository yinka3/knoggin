"""The brain stage: one model call per semantic window and agent.

After a window completes, each agent that talked in it gets one pass, or
one per part of at most 80 messages when it said more than that. The
model reads the window and returns small updates: user-model statements
and domain lessons it proposes; judgments on items that were
shown, suspended, or current; and open loops the agent missed. Only items
backed by messages in the window are applied, each citing them as supports.

The pass is best effort and runs at most once per window: it never fails or
delays memory building, and a pass that fails is not retried.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Dict, List, Literal, Optional, Sequence

from loguru import logger
from pydantic import BaseModel, ConfigDict, Field

from common.utils.prompt_loader import load_named_prompt
from core.agent.brain_store import (
    BrainStore,
    normalize_text,
    same_content,
    similarity_text,
)
from core.project.open_loops import OpenLoopStore

_MESSAGE_CHARS = 2_000
_MAX_MESSAGES = 80
# A new proposal this close to an item the model was not shown rewords it,
# so it confirms that item. Measured on hand-written pairs with
# bge-base-en-v1.5: duplicate lessons scored 0.84-0.86 and different ones at
# most 0.72; duplicate statements 0.73-0.84 against at most 0.76.
_DUPLICATE_SIMILARITY = {"user_model": 0.80, "track_record": 0.80}
# Closer than this but not merged: logged, to tune the thresholds from.
_NEAR_SIMILARITY = 0.72
# A statement and a domain lesson this close hold one instruction twice.
# Measured with bge-base-en-v1.5: one instruction written both ways scored
# 0.72-0.93, different instructions at most 0.73, so this catches the close
# copies only. It cannot tell an instruction from a changed version of it
# (0.75-0.82), so it is only used where the two are known to be one version.
_SAME_INSTRUCTION_SIMILARITY = 0.80
# Of the window, this much text says what it is about.
_WINDOW_TEXT_CHARS = 1_500


class _Draft(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _Proposal(_Draft):
    # The B handle of a listed item this proposal is another version of.
    same_as: Optional[str] = Field(default=None, max_length=10)


class StatementDraft(_Proposal):
    statement: str = Field(min_length=1, max_length=300)
    evidence: List[str] = Field(min_length=1, max_length=10)


class DomainDraft(_Proposal):
    topic: str = Field(min_length=1, max_length=80)
    lesson: str = Field(min_length=1, max_length=300)
    keywords: List[str] = Field(min_length=1, max_length=6)
    evidence: List[str] = Field(min_length=1, max_length=10)


class JudgmentDraft(_Draft):
    item: str = Field(min_length=1, max_length=10)
    verdict: Literal["held_up", "pushed_back", "confirm", "retire"]
    evidence: List[str] = Field(default_factory=list, max_length=10)


class LoopDraft(_Draft):
    kind: Literal["commitment", "follow_up", "hypothesis"]
    statement: str = Field(min_length=1, max_length=500)
    mention_terms: List[str] = Field(default_factory=list, max_length=5)
    at_next_session: bool = True
    evidence: List[str] = Field(min_length=1, max_length=10)


class BrainConsolidation(_Draft):
    user_model: List[StatementDraft] = Field(default_factory=list, max_length=3)
    domain_lessons: List[DomainDraft] = Field(default_factory=list, max_length=3)
    judgments: List[JudgmentDraft] = Field(default_factory=list, max_length=30)
    open_loops: List[LoopDraft] = Field(default_factory=list, max_length=3)


_normalize = normalize_text


@dataclass
class AgentWindow:
    """One agent's messages in one window, with the handles the prompt uses."""

    agent_id: str
    messages: List[Dict[str, Any]]
    handles: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for index, message in enumerate(self.messages[-_MAX_MESSAGES:], start=1):
            self.handles[f"M{index}"] = message

    @property
    def user_message_ids(self) -> List[int]:
        """The user's messages the model is shown; only their exposures are judged."""
        return [m["message_id"] for m in self.handles.values() if m["role"] == "user"]

    def evidence(self, handles: Sequence[str]) -> List[Dict[str, Any]]:
        return [self.handles[h] for h in dict.fromkeys(handles) if h in self.handles]


def window_parts(messages: List[Dict[str, Any]]) -> List[List[Dict[str, Any]]]:
    """Split a window's messages into parts the model can be shown whole.

    A part holds at most ``_MAX_MESSAGES`` and, where it can, starts at a
    user message, so an exchange is not split from its reply.
    """
    parts: List[List[Dict[str, Any]]] = []
    rest = list(messages)
    while len(rest) > _MAX_MESSAGES:
        cut = _MAX_MESSAGES
        while cut > 1 and rest[cut]["role"] != "user":
            cut -= 1
        if cut == 1:
            cut = _MAX_MESSAGES
        parts.append(rest[:cut])
        rest = rest[cut:]
    if rest:
        parts.append(rest)
    return parts


def _describe(item: Dict[str, Any]) -> str:
    payload = item["payload"]
    layer = item["layer"]
    if layer == "user_model":
        return f"user tends to: {payload.get('statement')}"
    if layer == "vocabulary":
        return f'"{payload.get("user_term")}" means {payload.get("canonical_term")}'
    if payload.get("kind") == "domain":
        return f"lesson on {payload.get('topic')}: {payload.get('lesson')}"
    return str(payload)


def build_prompt_input(
    window: AgentWindow,
    view: Dict[str, List[Dict[str, Any]]],
    open_loops: Sequence[str],
) -> tuple[str, Dict[str, Dict[str, Any]]]:
    """The user message for the model, and the B handles it may judge."""

    lines = ["CONVERSATION (this window, oldest first):"]
    for handle, message in window.handles.items():
        text = message["content"][:_MESSAGE_CHARS]
        lines.append(f"[{handle}] {message['role']}: {text}")
    items: Dict[str, Dict[str, Any]] = {}

    def section(title: str, rows: List[Dict[str, Any]], kind: str, extra=None) -> None:
        lines.extend(["", f"{title}:"])
        if not rows:
            lines.append("(none)")
        for row in rows:
            handle = f"B{len(items) + 1}"
            row = dict(row)
            detail = extra(row) if extra else ""
            items[handle] = {**row, "kind": kind}
            if row.get("status") == "candidate":
                detail += " (unconfirmed)"
            lines.append(f"[{handle}] {_describe(row)}{detail}")

    by_message = {m["message_id"]: h for h, m in window.handles.items()}
    section(
        "ITEMS THE AGENT'S ANSWERS FOLLOWED", view["shown"], "shown",
        lambda row: f" (followed for {by_message.get(row['user_message_id'], 'an earlier message')})",
    )
    evidence_count = 0

    def suspended_evidence(row: Dict[str, Any]) -> str:
        """The item's evidence as it now reads; only the user's words get a label.

        A confirm may cite these E labels: the edited text still says it.
        The agent's own replies are shown for context but cannot be cited.
        """
        nonlocal evidence_count
        if not row.get("evidence"):
            return "; its evidence is gone"
        row["evidence_handles"] = {}
        parts = ["; evidence now reads:"]
        for message in row["evidence"]:
            text = str(message.get("content") or "")[:400]
            if message.get("role") == "user":
                evidence_count += 1
                handle = f"E{evidence_count}"
                row["evidence_handles"][handle] = message.get("message_id")
                parts.append(f"\n    [{handle}] user: {text}")
            else:
                parts.append(f"\n    ({message.get('role')}: {text})")
        return "".join(parts)

    section(
        "SUSPENDED (their evidence changed)", view["suspended"], "suspended",
        suspended_evidence,
    )
    section("CURRENT", view["current"], "current")
    lines.extend(["", "OPEN LOOPS:"])
    if open_loops:
        lines.extend(f"- {statement}" for statement in open_loops)
    else:
        lines.append("(none)")
    return "\n".join(lines), items


class BrainConsolidator:
    """Runs the brain stage for one window."""

    def __init__(
        self, llm, *, postgres, model: Optional[str] = None, embedder: Any = None
    ) -> None:
        self._llm = llm
        self._postgres = postgres
        self._model = model
        # Optional: without it items are listed by strength and not compared.
        self._embedder = embedder

    async def consolidate_window(
        self, *, window_id: str, user_name: str, project_id: str
    ) -> Dict[str, int]:
        """Apply one window's lessons to each agent that talked in it, once."""

        claimed = await self._postgres.fetch_one(
            """
            INSERT INTO public.brain_window_passes (window_id, project_id)
            SELECT %(window_id)s, project.project_id FROM public.projects AS project
            WHERE project.project_id = %(project_id)s AND project.user_name = %(user_name)s
            ON CONFLICT DO NOTHING
            RETURNING window_id
            """,
            {"window_id": window_id, "project_id": project_id, "user_name": user_name},
        )
        if claimed is None:
            return {"agents": 0, "applied": 0}
        rows = await self._postgres.fetch_all(
            """
            SELECT membership.message_id, membership.session_id, membership.role,
                   membership.exchange_user_message_id, message.content,
                   COALESCE(session.agent_id, (
                       SELECT agent.agent_id FROM public.agents AS agent
                       WHERE agent.user_name = session.user_name AND agent.is_default
                       ORDER BY agent.agent_id LIMIT 1
                   )) AS agent_id
            FROM public.project_semantic_window_messages AS membership
            JOIN public.messages AS message
              ON message.message_id = membership.message_id
             AND message.project_id = membership.project_id
             AND message.session_id = membership.session_id
            JOIN public.sessions AS session
              ON session.session_id = membership.session_id
             AND session.project_id = membership.project_id
            WHERE membership.window_id = %(window_id)s
              AND membership.project_id = %(project_id)s
              AND session.user_name = %(user_name)s
              AND message.lifecycle_state <> 'forgotten'
            ORDER BY membership.ordinal
            """,
            {"window_id": window_id, "project_id": project_id, "user_name": user_name},
        )
        by_agent: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            if row["agent_id"]:
                by_agent.setdefault(row["agent_id"], []).append(dict(row))
        applied = 0
        for agent_id, messages in by_agent.items():
            # A long window gets one pass per part, oldest first, so every
            # message is seen by the pass that judges it.
            for part in window_parts(messages):
                try:
                    applied += await self._consolidate_agent(
                        AgentWindow(agent_id, part), user_name=user_name,
                        project_id=project_id,
                    )
                except Exception:
                    logger.exception(
                        "Brain pass failed for agent {} in window {}", agent_id, window_id
                    )
        return {"agents": len(by_agent), "applied": applied}

    async def _consolidate_agent(
        self, window: AgentWindow, *, user_name: str, project_id: str
    ) -> int:
        store = BrainStore(self._postgres, user_name=user_name, agent_id=window.agent_id)
        loops = OpenLoopStore(self._postgres, user_name=user_name, project_id=project_id)
        fingerprint, window_vector = await self._prepare_similarity(store, window)
        view = await store.consolidation_view(
            project_id=project_id, user_message_ids=window.user_message_ids,
            window_vector=window_vector, fingerprint=fingerprint,
        )
        open_rows = await self._postgres.fetch_all(
            "SELECT statement FROM public.project_open_loops "
            "WHERE project_id = %(project_id)s AND status = 'open' "
            "ORDER BY created_at DESC LIMIT 20",
            {"project_id": project_id},
        )
        user_input, items = build_prompt_input(
            window, view, [row["statement"] for row in open_rows]
        )
        output = await self._llm.generate_structured(
            response_model=BrainConsolidation,
            system=load_named_prompt("consolidate_brain", user_name=user_name),
            user=user_input,
            model=self._model,
            temperature=0.2,
        )
        return await self.apply(
            output, window=window, items=items, store=store, loops=loops,
            project_id=project_id,
            existing_loops={row["statement"].casefold() for row in open_rows},
            fingerprint=fingerprint,
        )

    async def _prepare_similarity(
        self, store: BrainStore, window: AgentWindow
    ) -> tuple[Optional[str], Optional[List[float]]]:
        """Give items missing a vector one, and embed what the window is about.

        Best effort: on any failure the pass lists items by strength alone.
        """

        if self._embedder is None:
            return None, None
        try:
            fingerprint = self._embedder.configuration_fingerprint
            missing = [
                (str(row["item_id"]), similarity_text(row["layer"], row["payload"]))
                for row in await store.items_to_embed(fingerprint)
            ]
            missing = [(item_id, text) for item_id, text in missing if text]
            if missing:
                vectors = await self._embedder.encode([text for _, text in missing])
                await store.store_embeddings(
                    {item_id: vector for (item_id, _), vector in zip(missing, vectors)},
                    fingerprint,
                )
            text = " ".join(
                str(message["content"]) for message in window.handles.values()
                if message["role"] == "user"
            )[:_WINDOW_TEXT_CHARS]
            vector = await self._embedder.encode_query(text) if text.strip() else None
            return fingerprint, vector
        except Exception:
            logger.warning("Brain pass: item similarity unavailable", exc_info=True)
            return None, None

    async def _proposal_vectors(
        self, learned: Sequence[tuple], fingerprint: Optional[str]
    ) -> Dict[int, List[float]]:
        """Each proposal's vector by its position, or none at all on failure."""

        if self._embedder is None or not fingerprint:
            return {}
        texts = {
            index: text for index, (layer, _key, payload, _draft) in enumerate(learned)
            if (text := similarity_text(layer, payload))
        }
        if not texts:
            return {}
        try:
            vectors = await self._embedder.encode(list(texts.values()))
        except Exception:
            logger.warning("Brain pass: could not embed proposals", exc_info=True)
            return {}
        return dict(zip(texts, vectors))

    @staticmethod
    def _statements_repeating_lessons(
        learned: Sequence[tuple],
        vectors: Dict[int, List[float]],
        items: Dict[str, Dict[str, Any]],
        *,
        has_evidence,
    ) -> Dict[int, tuple[int, Optional[str]]]:
        """Statements in this reply that say what a lesson in it says.

        One reply learns each instruction once, as the lesson. By each such
        statement's position: the lesson's position, and the listed
        statement it named as its earlier version, if any.
        """

        repeats: Dict[int, tuple[int, Optional[str]]] = {}
        for index, (layer, _key, payload, draft) in enumerate(learned):
            if layer != "user_model" or index not in vectors:
                continue
            for other, (kind, _other_key, lesson, lesson_draft) in enumerate(learned):
                if kind != "track_record" or other not in vectors or not has_evidence(lesson_draft):
                    continue
                similarity = _cosine(vectors[index], vectors[other])
                if similarity < _SAME_INSTRUCTION_SIMILARITY:
                    continue
                logger.info(
                    "Brain pass: statement {!r} says what lesson {!r} says ({:.2f})",
                    similarity_text(layer, payload), similarity_text(kind, lesson), similarity,
                )
                repeats[index] = (other, _same_as_target(items.get(draft.same_as or ""), layer))
                break
        return repeats

    @staticmethod
    async def _unlisted_duplicate(
        cursor,
        store: BrainStore,
        *,
        layer: str,
        key: str,
        payload: Dict[str, Any],
        vector: Sequence[float],
        fingerprint: str,
        exclude: set[str],
    ) -> Optional[str]:
        """An item the model was not shown that this proposal rewords, if any.

        A proposal under an existing key is that item already. Items the
        model was shown are left to its judgment (it could have named them).
        """

        if await store.has_key(cursor, layer=layer, key=key):
            return None
        near = await store.nearest_item(
            cursor, layer=layer, vector=vector, fingerprint=fingerprint,
            exclude_item_ids=exclude,
        )
        if near is None or near["similarity"] < _NEAR_SIMILARITY:
            return None
        proposed = similarity_text(layer, payload)
        existing = similarity_text(layer, near["payload"])
        threshold = _DUPLICATE_SIMILARITY.get(layer)
        if threshold is not None and near["similarity"] >= threshold:
            logger.info(
                "Brain pass: {} {!r} rewords unlisted item {!r} ({:.2f}); confirming it",
                layer, proposed, existing, near["similarity"],
            )
            return near["item_id"]
        logger.info(
            "Brain pass: {} {!r} is close to item {!r} ({:.2f}) but kept apart",
            layer, proposed, existing, near["similarity"],
        )
        return None

    async def apply(
        self,
        output: BrainConsolidation,
        *,
        window: AgentWindow,
        items: Dict[str, Dict[str, Any]],
        store: BrainStore,
        loops: OpenLoopStore,
        project_id: str,
        existing_loops: set[str],
        fingerprint: Optional[str] = None,
    ) -> int:
        """Write what the model returned; anything without window evidence is dropped.

        With a ``fingerprint`` (and the embedder that made it), a new
        statement or lesson that rewords an item the model was not shown
        confirms that item instead of starting a second one.

        One instruction is held once, as a statement or as a lesson:

        - a statement that says what a lesson in the same reply says is
          dropped once that lesson is stored, and the statement it named
          with same_as is retired; if the lesson is not stored, the
          statement is learned as usual;
        - a lesson pushed back on in this window is replaced by a new
          version of it proposed here, instead of conflicting with it;
        - an item of the other kind that says what a retired item said is
          retired with it, unless this window confirmed or learned it.
        """

        applied = 0

        def evidence_ids(handles: Sequence[str]) -> List[int]:
            return [message["message_id"] for message in window.evidence(handles)]

        touched: List[str] = []
        retire: List[str] = []
        # Items this window already counted a success for: one window
        # confirms an item once, however often it repeats it.
        confirmed: set[str] = set()
        # What happened, for one log line per agent and window.
        tally: Dict[str, int] = {}
        learned = (
            [("user_model", f"user:{_normalize(d.statement)}", {
                "statement": d.statement,
            }, d) for d in output.user_model]
            + [("track_record", f"domain:{_normalize(d.topic)}", {
                "kind": "domain", "topic": d.topic, "lesson": d.lesson,
                "keywords": d.keywords,
            }, d) for d in output.domain_lessons]
        )
        vectors = await self._proposal_vectors(learned, fingerprint)
        listed = {str(item["item_id"]) for item in items.values() if item.get("item_id")}
        # Decided once the lessons are learned: a statement is dropped only
        # when the lesson it repeats was stored.
        repeats = self._statements_repeating_lessons(
            learned, vectors, items, has_evidence=lambda draft: bool(evidence_ids(draft.evidence)),
        )
        # Lessons pushed back on in this window, which a new version may replace.
        pushed_back: Dict[str, Dict[str, Any]] = {}
        async with self._postgres.transaction() as cursor:
            # Judgments first, so a proposal meets the state the model meant:
            # a lesson it retired here can be proposed again as a new version.
            for judgment in output.judgments:
                item = items.get(judgment.item)
                if item is None:
                    continue
                # held_up on an item no answer followed means the window
                # supports it again: a confirm, which still needs evidence.
                if judgment.verdict == "held_up" and item["kind"] != "shown":
                    judgment = judgment.model_copy(update={"verdict": "confirm"})
                if not _allowed(item["kind"], judgment.verdict):
                    continue
                item_id = str(item["item_id"])
                ids = evidence_ids(judgment.evidence)
                if judgment.verdict == "confirm" and not ids:
                    # A suspended item may come back on its own evidence as
                    # it now reads (its E labels): no new success, and it
                    # keeps the supports it has. Otherwise it needs evidence.
                    own = item.get("evidence_handles") or {}
                    if item["kind"] == "suspended" and any(
                        handle in own for handle in judgment.evidence
                    ):
                        touched.append(item_id)
                        confirmed.add(item_id)
                        tally["restored"] = tally.get("restored", 0) + 1
                        applied += 1
                    continue
                await store.judge(
                    cursor, item_id=item_id, verdict=judgment.verdict,
                    project_id=project_id, evidence_message_ids=ids,
                )
                tally[judgment.verdict] = tally.get(judgment.verdict, 0) + 1
                touched.append(item_id)
                if judgment.verdict in {"held_up", "confirm"}:
                    confirmed.add(item_id)
                if judgment.verdict == "pushed_back" and item["layer"] == "track_record":
                    pushed_back[item_id] = item
                # Push-back retires a statement about the user outright.
                if judgment.verdict == "retire" or (
                    judgment.verdict == "pushed_back" and item["layer"] == "user_model"
                ):
                    retire.append(item_id)
                applied += 1
            # The user corrected a lesson and this window says what to do
            # instead: the new version replaces it rather than conflicting.
            for index, (layer, key, payload, draft) in enumerate(learned):
                if layer != "track_record" or not evidence_ids(draft.evidence):
                    continue
                named = _same_as_target(items.get(draft.same_as or ""), layer)
                for item_id, item in pushed_back.items():
                    old = item.get("payload") or {}
                    same_topic = key == f"domain:{_normalize(old.get('topic'))}"
                    if (named == item_id or same_topic) and not same_content(layer, old, payload):
                        retire.append(item_id)
                        tally["track_record:replaced after push-back"] = (
                            tally.get("track_record:replaced after push-back", 0) + 1
                        )
            retire = list(dict.fromkeys(retire))
            await store.rescore(cursor, list(dict.fromkeys(touched)), retire=retire)
            # Read before this window's new versions take their vectors.
            copies = []
            if fingerprint and retire:
                copies = await store.other_kind_copies(
                    cursor, item_ids=retire, fingerprint=fingerprint,
                    min_similarity=_SAME_INSTRUCTION_SIMILARITY,
                    exclude_item_ids=set(touched) | confirmed | set(retire),
                )

            learned_ids: List[str] = []

            async def learn_proposal(index: int) -> Optional[str]:
                """Store one proposal; the item now holding it, if it was stored."""
                nonlocal applied
                layer, key, payload, draft = learned[index]
                ids = evidence_ids(draft.evidence)
                if not ids or not key.split(":", 1)[1]:
                    return None
                target = _same_as_target(items.get(draft.same_as or ""), layer)
                matched = "same_as"
                vector = vectors.get(index)
                if target is None and vector is not None and fingerprint:
                    target = await self._unlisted_duplicate(
                        cursor, store, layer=layer, key=key, payload=payload,
                        vector=vector, fingerprint=fingerprint,
                        exclude=listed | confirmed,
                    )
                    matched = "duplicate"
                if target is not None and target in confirmed:
                    return target
                outcome = None
                if target is not None:
                    outcome = await store.confirm_listed(
                        cursor, item_id=target, layer=layer, payload=payload,
                        project_id=project_id, evidence_message_ids=ids,
                    )
                    item_id = target
                if outcome is None:
                    outcome, item_id = await store.learn(
                        cursor, layer=layer, key=key, payload=payload,
                        project_id=project_id, evidence_message_ids=ids,
                        skip_item_ids=confirmed,
                    )
                else:
                    outcome = matched
                tally[f"{layer}:{outcome}"] = tally.get(f"{layer}:{outcome}", 0) + 1
                if item_id is None or outcome in {"conflict", "skipped"}:
                    return None
                if vector is not None and fingerprint and outcome in {"created", "restarted"}:
                    await store.store_embeddings({item_id: vector}, fingerprint, cursor=cursor)
                confirmed.add(item_id)
                learned_ids.append(item_id)
                applied += 1
                return item_id

            stored: Dict[int, str] = {}
            for index in range(len(learned)):
                if index not in repeats and (item_id := await learn_proposal(index)):
                    stored[index] = item_id
            # A statement repeating a stored lesson is dropped, and the
            # statement it named ends with it. If the lesson was not stored
            # (it conflicted with an established one), the statement is
            # learned after all, so the instruction is not lost.
            ended: List[str] = []
            for index, (lesson_index, earlier) in repeats.items():
                if lesson_index not in stored:
                    tally["user_model:kept, its lesson was not stored"] = (
                        tally.get("user_model:kept, its lesson was not stored", 0) + 1
                    )
                    await learn_proposal(index)
                    continue
                tally["user_model:same as a lesson"] = (
                    tally.get("user_model:same as a lesson", 0) + 1
                )
                if earlier is not None and earlier not in confirmed:
                    ended.append(earlier)
            if ended:
                await store.rescore(cursor, [], retire=ended)
                if fingerprint:
                    copies += await store.other_kind_copies(
                        cursor, item_ids=ended, fingerprint=fingerprint,
                        min_similarity=_SAME_INSTRUCTION_SIMILARITY,
                        exclude_item_ids=set(touched) | confirmed | set(retire) | set(ended),
                    )
            # Retiring one copy of an instruction ends the other kind's copy,
            # unless this window confirmed or learned that copy itself.
            copies = list({
                copy["item_id"]: copy for copy in copies if copy["item_id"] not in confirmed
            }.values())
            for copy in copies:
                logger.info(
                    "Brain pass: retiring {} {!r}: it says what retired {} {!r} said ({:.2f})",
                    copy["layer"], similarity_text(copy["layer"], copy["payload"]),
                    copy["of_layer"], similarity_text(copy["of_layer"], copy["of_payload"]),
                    copy["similarity"],
                )
            if copies:
                await store.rescore(cursor, [], retire=[copy["item_id"] for copy in copies])
                tally["retired with their copy"] = len(copies)
            await store.rescore(cursor, learned_ids)
            await store.mark_judged(
                cursor, project_id=project_id, user_message_ids=window.user_message_ids
            )

        for draft in output.open_loops:
            evidence = window.evidence(draft.evidence)
            if not evidence or draft.statement.casefold() in existing_loops:
                continue
            first = evidence[0]
            try:
                await loops.open(
                    kind=draft.kind, statement=draft.statement,
                    session_id=first["session_id"], agent_id=window.agent_id,
                    source_message_id=first["exchange_user_message_id"],
                    mention_terms=draft.mention_terms,
                    at_next_session=draft.at_next_session or not draft.mention_terms,
                )
                applied += 1
            except ValueError as exc:
                logger.info("Brain pass skipped an open loop: {}", exc)
            else:
                tally["open_loops"] = tally.get("open_loops", 0) + 1
        logger.info(
            "Brain pass for agent {} over {} messages: {}",
            window.agent_id, len(window.messages),
            ", ".join(f"{key} {count}" for key, count in sorted(tally.items()))
            or "no changes",
        )
        return applied


def _cosine(a: Sequence[float], b: Sequence[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    norm = math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b))
    return dot / norm if norm else 0.0


def _same_as_target(item: Optional[Dict[str, Any]], layer: str) -> Optional[str]:
    """The listed item a proposal names as its earlier version, if it is one.

    It must be the same kind of lesson: a statement for a statement, a
    domain lesson for a domain lesson.
    """
    if item is None or item.get("layer") != layer:
        return None
    if layer == "track_record" and (item.get("payload") or {}).get("kind") != "domain":
        return None
    return str(item["item_id"])


def _allowed(kind: str, verdict: str) -> bool:
    return verdict in {
        # Retiring a shown item lets the window replace what it says.
        "shown": {"held_up", "pushed_back", "retire"},
        "suspended": {"confirm", "retire"},
        "current": {"confirm", "retire"},
    }[kind]
