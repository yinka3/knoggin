"""Application-owned, user-global entity identity maintenance."""

from __future__ import annotations

import hashlib
import json
import uuid
from contextlib import asynccontextmanager
from typing import Any, Iterable

from loguru import logger

from common.schema.evidence import EvidencePointer, EvidenceSnapshot
from core.knowledge.db.readers.semantic_window_reader import SemanticWindowReader
from core.knowledge.db.writers.global_entity_merge_writer import (
    EntityMergeConflict,
    GlobalEntityMergeWriter,
)
from core.knowledge.db.writers.maintenance_review_writer import MaintenanceReviewWriter
from core.knowledge.entity.merge_advisor import EntityMergeAdvisor
from core.knowledge.entity.name_words import generic_only, name_words, words_cover
from core.knowledge.maintenance.maintenance_reviews import (
    EntityContextMergeChoice,
    EntityMergePlan,
    EntityMergeRollbackPlan,
)
from infrastructure.postgres_client import PostgresClient

_CANDIDATE_PAGE_SIZE = 100
_MAX_CANDIDATE_PAGES = 10



# A word in more entity names than this is too common to pair names on.
_PAIRING_WORD_MAX_NAMES = 50


def name_form_pairs(names: dict[int, str]) -> list[tuple[int, int]]:
    """Pairs of entities, lower id first, one of whose names is a shorter form
    of the other's ("P. Raman" and "Priya Raman"), or that have the same
    words. Only names sharing a word are compared, and not on a word so
    common that most names would pair on it.

    A generic name ("the team", "the clinic") is paired only when the names
    it is a form of are one thing: "the clinic" pairs with the user's one
    clinic, but "the team" is left alone when there are several teams.
    """

    words = {
        entity_id: {word for word in name_words(name) if len(word) > 1}
        for entity_id, name in names.items()
    }
    by_word: dict[str, set[int]] = {}
    for entity_id, found in words.items():
        for word in found:
            by_word.setdefault(word, set()).add(entity_id)
    pairs: set[tuple[int, int]] = set()
    for entity_id, found in words.items():
        others = set().union(*(
            by_word[word] for word in found
            if len(by_word[word]) <= _PAIRING_WORD_MAX_NAMES
        ))
        for other in others:
            if other <= entity_id:
                continue
            first, second = names[entity_id], names[other]
            if (
                # The same words ("P. Raman", "P Raman"); a pair the exact
                # match also finds keeps its exact signal.
                name_words(first) == name_words(second)
                or words_cover(first, second)
                or words_cover(second, first)
            ):
                pairs.add((entity_id, other))
    return sorted(pairs - _generic_pairs_that_fit_several(names, pairs))


def _generic_pairs_that_fit_several(
    names: dict[int, str], pairs: set[tuple[int, int]]
) -> set[tuple[int, int]]:
    """The pairs in which a generic name is a form of names that are not one
    thing, where the names it fits do not all pair with one another."""

    fits: dict[int, set[int]] = {}
    for a, b in pairs:
        if name_words(names[a]) == name_words(names[b]):
            continue
        for short, other in ((a, b), (b, a)):
            if generic_only(names[short]) and words_cover(names[short], names[other]):
                fits.setdefault(short, set()).add(other)
    dropped: set[tuple[int, int]] = set()
    for short, others in fits.items():
        group = {other: other for other in others}

        def root(entity_id: int) -> int:
            while group[entity_id] != entity_id:
                entity_id = group[entity_id]
            return entity_id

        for a, b in pairs:
            if a in group and b in group:
                group[root(a)] = root(b)
        if len({root(other) for other in others}) > 1:
            dropped.update((min(short, other), max(short, other)) for other in others)
    return dropped


class EntityMaintenanceService:
    """Repair user-global identity without requiring a project runtime.

    Candidate discovery is deliberately deterministic.  A caller may use the
    returned evidence to ask an LLM for bounded reasoning, but only a typed
    :class:`EntityMergePlan` reaches ``GlobalEntityMergeWriter``.
    """

    def __init__(
        self,
        postgres: PostgresClient,
        user_name: str,
        llm=None,
    ) -> None:
        if postgres is None:
            raise ValueError("EntityMaintenanceService requires PostgreSQL")
        if not user_name or not user_name.strip():
            raise ValueError("EntityMaintenanceService requires user_name")
        self.postgres = postgres
        self.user_name = user_name.strip()
        self.writer = GlobalEntityMergeWriter(postgres)
        self.review_writer = MaintenanceReviewWriter(postgres)
        self.semantic_window_reader = SemanticWindowReader(postgres)
        self.merge_advisor = (
            EntityMergeAdvisor(postgres, llm, self.user_name) if llm is not None else None
        )

    @asynccontextmanager
    async def _cursor(self, cur=None):
        if cur is not None:
            yield cur
            return
        async with self.postgres.transaction() as transaction_cursor:
            yield transaction_cursor

    async def discover_duplicate_candidates(
        self,
        *,
        user_name: str | None = None,
        limit: int = 100,
        offset: int = 0,
        skip_handled: bool = False,
    ) -> list[dict[str, Any]]:
        """Find deterministic global duplicate signals, without choosing a survivor.

        `skip_handled` leaves out pairs with an open or dismissed merge review
        or a dismissed check, so they do not use up the limit.
        """

        actor = user_name or self.user_name
        if not actor or not actor.strip():
            raise ValueError("user_name is required for global maintenance")
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 500:
            raise ValueError("limit must be between 1 and 500")
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        handled_filter = ""
        handled_params: tuple[Any, ...] = ()
        if skip_handled:
            handled_filter = """
            WHERE NOT EXISTS (
                SELECT 1 FROM public.maintenance_reviews review
                WHERE review.user_name = %s AND review.kind = 'entity_merge'
                  AND review.status IN ('open', 'dismissed')
                  AND review.dedupe_key IN (
                      p.entity_a_id || ':' || p.entity_b_id,
                      p.entity_b_id || ':' || p.entity_a_id))
              AND NOT EXISTS (
                SELECT 1 FROM public.entity_duplicate_checks dismissed
                WHERE dismissed.user_name = %s AND dismissed.verdict = 'dismissed'
                  AND dismissed.entity_a_id = p.entity_a_id
                  AND dismissed.entity_b_id = p.entity_b_id)
            """
            handled_params = (actor.strip(), actor.strip())
        named = await self.postgres.fetch_all(
            "SELECT entity_id, canonical_name FROM public.entities "
            "WHERE user_name = %s AND status = 'active' AND entity_id <> 1",
            (actor.strip(),),
        )
        forms = name_form_pairs(
            {int(row["entity_id"]): row["canonical_name"] or "" for row in named}
        )
        rows = await self.postgres.fetch_all(
            f"""
            WITH active AS (
                SELECT e.entity_id, e.canonical_name,
                       lower(regexp_replace(btrim(e.canonical_name), '\\s+', ' ', 'g')) AS normalized_name
                FROM public.entities e
                WHERE e.user_name = %s AND e.status = 'active'
                  AND e.entity_id <> 1
            ), found AS (
                SELECT a.entity_id AS entity_a_id,
                       b.entity_id AS entity_b_id,
                       a.canonical_name AS name_a,
                       b.canonical_name AS name_b,
                       CASE WHEN a.normalized_name = b.normalized_name
                            THEN 'canonical_name' ELSE 'alias' END AS signal,
                       CASE WHEN a.normalized_name = b.normalized_name
                            THEN 0 ELSE 1 END AS strength
                FROM active a
                JOIN active b ON b.entity_id > a.entity_id
                WHERE a.normalized_name = b.normalized_name
                   OR EXISTS (
                       SELECT 1 FROM public.entity_aliases alias
                       WHERE alias.entity_id = a.entity_id
                         AND lower(regexp_replace(btrim(alias.alias), '\\s+', ' ', 'g'))
                             = b.normalized_name
                   )
                   OR EXISTS (
                       SELECT 1 FROM public.entity_aliases alias
                       WHERE alias.entity_id = b.entity_id
                         AND lower(regexp_replace(btrim(alias.alias), '\\s+', ' ', 'g'))
                             = a.normalized_name
                   )
                UNION ALL
                -- One name a shorter form of the other ("P. Raman", "Priya Raman"),
                -- for entities given the same type somewhere ("Priya" the
                -- person is not paired with "Priya Labs" the company).
                SELECT a.entity_id, b.entity_id, a.canonical_name, b.canonical_name,
                       'name_form', 2
                FROM unnest(%s::bigint[], %s::bigint[]) AS form(a_id, b_id)
                JOIN active a ON a.entity_id = form.a_id
                JOIN active b ON b.entity_id = form.b_id
                WHERE EXISTS (
                    SELECT 1
                    FROM public.project_entity_contexts type_a
                    JOIN public.project_entity_contexts type_b
                      ON type_b.entity_type = type_a.entity_type
                    WHERE type_a.entity_id = a.entity_id AND type_a.user_name = %s
                      AND type_b.entity_id = b.entity_id AND type_b.user_name = %s
                )
            ), pairs AS (
                SELECT DISTINCT ON (entity_a_id, entity_b_id)
                       entity_a_id, entity_b_id, name_a, name_b, signal
                FROM found
                ORDER BY entity_a_id, entity_b_id, strength
            )
            SELECT p.entity_a_id, p.entity_b_id, p.name_a, p.name_b, p.signal,
                   COALESCE(array_agg(DISTINCT context.project_id)
                            FILTER (WHERE context.project_id IS NOT NULL), '{{}}') AS project_ids,
                   (SELECT count(DISTINCT ref.message_id) FROM public.message_entity_refs ref
                    WHERE ref.entity_id IN (p.entity_a_id, p.entity_b_id)) AS message_ref_count
            FROM pairs p
            LEFT JOIN public.project_entity_contexts context
              ON context.entity_id IN (p.entity_a_id, p.entity_b_id)
            {handled_filter}
            GROUP BY p.entity_a_id, p.entity_b_id, p.name_a, p.name_b, p.signal
            ORDER BY message_ref_count DESC, p.entity_a_id, p.entity_b_id
            LIMIT %s OFFSET %s
            """,
            (
                actor.strip(), [a for a, _ in forms], [b for _, b in forms],
                actor.strip(), actor.strip(),
                *handled_params, limit, offset,
            ),
        )
        return [
            {
                "entity_a_id": int(row["entity_a_id"]),
                "entity_b_id": int(row["entity_b_id"]),
                "name_a": row["name_a"],
                "name_b": row["name_b"],
                "signal": row["signal"],
                "project_ids": list(row.get("project_ids") or []),
                "message_ref_count": int(row.get("message_ref_count") or 0),
                "survivor_required": True,
            }
            for row in rows
        ]

    async def preview_merge(
        self,
        *,
        user_name: str | None = None,
        survivor_entity_id: int,
        retired_entity_id: int,
        context_choices: Iterable[EntityContextMergeChoice | dict[str, Any]] = (),
        capture_frontiers: bool = True,
        cur=None,
    ) -> dict[str, Any]:
        """Build a typed merge plan and expose any required context decisions."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        snapshot = await self.writer.snapshot(
            actor,
            survivor_entity_id,
            retired_entity_id,
            cur=cur,
        )
        entities = {int(row["entity_id"]): row for row in snapshot["entities"]}
        if set(entities) != {survivor_entity_id, retired_entity_id}:
            raise ValueError("both active entities must exist in the user's scope")
        if any(row["status"] != "active" for row in entities.values()):
            raise ValueError("only active entities can be merged")
        if any(
            context["human_correction_review_id"] is not None
            for context in snapshot["contexts"]
        ):
            raise ValueError("Reopen active human context corrections before merging")
        choices: dict[str, dict[str, str]] = {}
        for raw_choice in context_choices:
            choice = (
                raw_choice
                if isinstance(raw_choice, EntityContextMergeChoice)
                else EntityContextMergeChoice.model_validate(raw_choice)
            )
            choices[choice.project_id] = {
                "entity_type": choice.entity_type,
                "topic": choice.topic,
            }
        by_project: dict[str, dict[int, dict[str, Any]]] = {}
        for context in snapshot["contexts"]:
            by_project.setdefault(context["project_id"], {})[
                int(context["entity_id"])
            ] = context
        conflicts = []
        for project_id, contexts in by_project.items():
            primary = contexts.get(survivor_entity_id)
            secondary = contexts.get(retired_entity_id)
            if primary and secondary and (
                primary["entity_type"] != secondary["entity_type"]
                or primary["topic"] != secondary["topic"]
            ) and project_id not in choices:
                conflicts.append(
                    {
                        "project_id": project_id,
                        "survivor": {"entity_type": primary["entity_type"], "topic": primary["topic"]},
                        "retired": {"entity_type": secondary["entity_type"], "topic": secondary["topic"]},
                    }
                )
        frontiers = (
            await self.capture_frontier(by_project, cur=cur)
            if capture_frontiers
            else {project_id: {"token": ""} for project_id in by_project}
        )
        definition_versions = await self._definition_versions(
            actor,
            by_project,
            cur=cur,
        )
        plan = EntityMergePlan(
            survivor_entity_id=survivor_entity_id,
            retired_entity_id=retired_entity_id,
            context_choices=[
                EntityContextMergeChoice(
                    project_id=project_id,
                    entity_type=value["entity_type"],
                    topic=value["topic"],
                )
                for project_id, value in sorted(choices.items())
            ],
            frontier_tokens={
                project_id: frontier["token"]
                for project_id, frontier in sorted(frontiers.items())
            },
            definition_versions=definition_versions,
            expected_state_hash=self.state_hash(snapshot),
        )
        return {
            "plan": plan,
            "snapshot": snapshot,
            "affected_project_ids": sorted(by_project),
            "context_conflicts": conflicts,
            "ready": not conflicts,
            "state_hash": self.state_hash(snapshot),
            "frontiers": frontiers,
            "definition_versions": definition_versions,
        }

    async def advise_merge(
        self,
        *,
        user_name: str | None = None,
        survivor_entity_id: int,
        retired_entity_id: int,
        preview: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Return bounded model advice without opening or applying a merge review.

        Pass `preview` to reuse a preview the caller already built.
        """

        if self.merge_advisor is None:
            raise RuntimeError("Entity merge advisor has no configured LLM")
        actor = user_name or self.user_name
        if actor != self.user_name:
            raise ValueError("merge advisor cannot cross its user scope")
        if preview is None:
            preview = await self.preview_merge(
                user_name=actor,
                survivor_entity_id=survivor_entity_id,
                retired_entity_id=retired_entity_id,
            )
        advice = await self.merge_advisor.advise(preview)
        return {
            "candidate_entity_ids": [survivor_entity_id, retired_entity_id],
            "state_hash": preview["state_hash"],
            "context_conflicts": preview["context_conflicts"],
            "context_plan_ready": preview["ready"],
            **advice,
        }

    async def propose(
        self,
        *,
        user_name: str | None = None,
        survivor_entity_id: int,
        retired_entity_id: int,
        reasoning: str,
        evidence_refs: Iterable[EvidencePointer | dict[str, Any] | int] = (),
        context_choices: Iterable[EntityContextMergeChoice | dict[str, Any]] = (),
        expected_state_hash: str | None = None,
        preview: dict[str, Any] | None = None,
    ):
        """Persist an explicit global merge review; no mutation occurs.

        Pass `preview` (built without context choices) to reuse it.
        """

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        if preview is None:
            preview = await self.preview_merge(
                user_name=actor,
                survivor_entity_id=survivor_entity_id,
                retired_entity_id=retired_entity_id,
                context_choices=context_choices,
            )
        if (
            expected_state_hash is not None
            and preview["state_hash"] != expected_state_hash
        ):
            raise ValueError("candidate state changed before the merge review was opened")
        if not preview["ready"]:
            raise ValueError(
                "merge review requires a valid choice for every project context conflict"
            )
        refs = [
            value
            if isinstance(value, EvidencePointer)
            else EvidencePointer.for_observation(value)
            if isinstance(value, int) and not isinstance(value, bool)
            else EvidencePointer.model_validate(value)
            for value in evidence_refs
        ]
        if not refs:
            raise ValueError("at least one merge evidence reference is required")
        valid_message_ids = {
            str(item["message_id"]) for item in preview["snapshot"]["message_refs"]
        }
        valid_episode_ids = {
            str(item["episode_id"])
            for item in preview["snapshot"]["episode_entities"]
        }
        invalid_refs = [
            ref
            for ref in refs
            if ref.kind not in {"message", "episode"}
            or (ref.kind == "message" and ref.identifier not in valid_message_ids)
            or (ref.kind == "episode" and ref.identifier not in valid_episode_ids)
        ]
        if invalid_refs:
            raise ValueError("merge evidence must belong to one of the candidate entities")
        return await self.review_writer.open(
            user_name=actor,
            scope="user-global",
            project_id=None,
            kind="entity_merge",
            reasoning=reasoning,
            proposed_plan=preview["plan"],
            evidence_refs=refs,
            evidence_snapshot=EvidenceSnapshot(
                pointers=tuple(refs),
                total_nodes=len(refs),
                state_token=preview["state_hash"],
            ),
            expected_state={
                "state_hash": preview["state_hash"],
                "frontiers": preview["frontiers"],
                "definition_versions": preview["definition_versions"],
            },
            dedupe_key=f"{survivor_entity_id}:{retired_entity_id}",
        )

    async def review_duplicates(self, *, max_pairs: int) -> dict[str, Any]:
        """Ask the merge model about up to `max_pairs` duplicate candidates and
        open a merge review for each one it confirms. Nothing is merged: the
        user approves each review.

        A pair is checked again only once its entities change, and never while
        it has an open or dismissed review, so a pair the user rejected is
        not proposed again and an unchanged pair costs nothing.
        """

        result = {"checked": 0, "proposed": 0, "blocked": 0, "failed": 0}
        if self.merge_advisor is None:
            return {**result, "reason": "no merge model configured"}
        # Pairs the user already settled are excluded in the query, and the
        # rest are paged, so a full page of unchanged pairs cannot hide the
        # lower-ranked ones.
        pairs: list[tuple[int, int]] = []
        for page in range(_MAX_CANDIDATE_PAGES):
            candidates = await self.discover_duplicate_candidates(
                limit=_CANDIDATE_PAGE_SIZE,
                offset=page * _CANDIDATE_PAGE_SIZE,
                skip_handled=True,
            )
            pairs.extend((c["entity_a_id"], c["entity_b_id"]) for c in candidates)
            if len(candidates) < _CANDIDATE_PAGE_SIZE:
                break
        if not pairs:
            return result
        reviewed = {
            row["dedupe_key"] for row in await self.postgres.fetch_all(
                """SELECT dedupe_key FROM public.maintenance_reviews
                   WHERE user_name = %s AND kind = 'entity_merge'
                     AND status IN ('open', 'dismissed') AND dedupe_key = ANY(%s)""",
                (self.user_name, [f"{a}:{b}" for a, b in pairs] + [f"{b}:{a}" for a, b in pairs]),
            )
        }
        checked = {
            (int(row["entity_a_id"]), int(row["entity_b_id"])): row
            for row in await self.postgres.fetch_all(
                """SELECT entity_a_id, entity_b_id, state_hash, verdict
                   FROM public.entity_duplicate_checks WHERE user_name = %s""",
                (self.user_name,),
            )
        }
        for a, b in pairs:
            if result["checked"] >= max_pairs:
                break
            if (
                f"{a}:{b}" in reviewed or f"{b}:{a}" in reviewed
                or (checked.get((a, b)) or {}).get("verdict") == "dismissed"
            ):
                continue
            try:
                preview = await self.preview_merge(survivor_entity_id=a, retired_entity_id=b)
            except (ValueError, RuntimeError):
                # Not mergeable yet (recent messages not yet in memory, or a
                # human correction to reopen); try again next run.
                continue
            if (checked.get((a, b)) or {}).get("state_hash") == preview["state_hash"]:
                continue
            result["checked"] += 1
            try:
                advice = await self.advise_merge(
                    survivor_entity_id=a, retired_entity_id=b, preview=preview
                )
            except Exception:
                # Not recorded, so a provider outage does not hide the pair.
                logger.exception("Duplicate check failed for entities {} and {}", a, b)
                result["failed"] += 1
                continue
            verdict = advice["verdict"]
            if verdict == "merge":
                survivor = advice.get("preferred_survivor_id") or a
                try:
                    await self.propose(
                        survivor_entity_id=survivor,
                        retired_entity_id=b if survivor == a else a,
                        # The preview is symmetric in the pair, so it is reused.
                        preview=preview if survivor == a else None,
                        reasoning=advice["reasoning"],
                        evidence_refs=[
                            *({"kind": "message", "identifier": str(message_id)}
                              for message_id in advice["evidence_message_ids"]),
                            *({"kind": "episode", "identifier": str(episode_id)}
                              for episode_id in advice["evidence_episode_ids"]),
                        ],
                    )
                    result["proposed"] += 1
                except ValueError:
                    # Differing types or topics in a project need a choice the
                    # model cannot make; the pair waits in the user's inbox.
                    verdict = "blocked"
                    result["blocked"] += 1
                except Exception:
                    # One bad pair must not stop the run; it is retried next time.
                    logger.exception("Merge review failed for entities {} and {}", a, b)
                    result["failed"] += 1
                    continue
            await self._record_duplicate_check(a, b, preview["state_hash"], verdict, advice)
        return result

    async def _record_duplicate_check(
        self, a: int, b: int, state_hash: str, verdict: str, advice: dict[str, Any],
    ) -> None:
        kept = {key: advice.get(key) for key in (
            "preferred_survivor_id", "reasoning", "evidence_message_ids", "evidence_episode_ids",
        )}
        await self.postgres.execute(
            """INSERT INTO public.entity_duplicate_checks
                   (user_name, entity_a_id, entity_b_id, state_hash, verdict, advice)
               VALUES (%s, %s, %s, %s, %s, %s::jsonb)
               ON CONFLICT (user_name, entity_a_id, entity_b_id) DO UPDATE
               SET state_hash = EXCLUDED.state_hash, verdict = EXCLUDED.verdict,
                   advice = EXCLUDED.advice, checked_at = now()""",
            (self.user_name, a, b, state_hash, verdict, json.dumps(kept)),
        )

    async def list_blocked_duplicates(self) -> list[dict[str, Any]]:
        """Pairs the merge model confirmed but that need the user to pick a
        type or topic per project. Preview a pair with its choices, then
        propose it, through the ordinary merge routes."""

        rows = await self.postgres.fetch_all(
            """SELECT check_row.entity_a_id, check_row.entity_b_id, check_row.advice,
                      check_row.checked_at, a.canonical_name AS name_a, b.canonical_name AS name_b
               FROM public.entity_duplicate_checks check_row
               JOIN public.entities a ON a.entity_id = check_row.entity_a_id AND a.status = 'active'
               JOIN public.entities b ON b.entity_id = check_row.entity_b_id AND b.status = 'active'
               WHERE check_row.user_name = %s AND check_row.verdict = 'blocked'
                 AND NOT EXISTS (
                     SELECT 1 FROM public.maintenance_reviews review
                     WHERE review.user_name = check_row.user_name AND review.kind = 'entity_merge'
                       AND review.status IN ('open', 'dismissed', 'applied')
                       AND review.dedupe_key IN (
                           check_row.entity_a_id || ':' || check_row.entity_b_id,
                           check_row.entity_b_id || ':' || check_row.entity_a_id))
               ORDER BY check_row.checked_at DESC""",
            (self.user_name,),
        )
        items = []
        for row in rows:
            a, b, advice = int(row["entity_a_id"]), int(row["entity_b_id"]), row["advice"] or {}
            survivor = advice.get("preferred_survivor_id") or a
            names = {a: row["name_a"], b: row["name_b"]}
            if survivor not in names:
                continue
            items.append({
                "survivor_entity_id": survivor, "survivor_name": names[survivor],
                "retired_entity_id": b if survivor == a else a,
                "retired_name": names[b if survivor == a else a],
                "reasoning": advice.get("reasoning"),
                "evidence_refs": [
                    *({"kind": "message", "identifier": str(i)} for i in advice.get("evidence_message_ids") or ()),
                    *({"kind": "episode", "identifier": str(i)} for i in advice.get("evidence_episode_ids") or ()),
                ],
                "checked_at": row["checked_at"],
            })
        return items

    async def dismiss_duplicate(self, entity_id: int, other_entity_id: int) -> bool:
        """The user says these are not the same: never check the pair again."""

        a, b = sorted((entity_id, other_entity_id))
        return bool(await self.postgres.execute(
            """UPDATE public.entity_duplicate_checks SET verdict = 'dismissed', checked_at = now()
               WHERE user_name = %s AND entity_a_id = %s AND entity_b_id = %s""",
            (self.user_name, a, b),
        ))

    async def merge(
        self,
        plan: EntityMergePlan | dict[str, Any],
        *,
        user_name: str | None = None,
        expected_state_hash: str | None = None,
        review_id: str | None = None,
        review_expected_state: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute a previously inspected typed plan."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        typed_plan = (
            plan if isinstance(plan, EntityMergePlan) else EntityMergePlan.model_validate(plan)
        )
        merge_id = str(uuid.uuid4())
        choices = {
            choice.project_id: {
                "entity_type": choice.entity_type,
                "topic": choice.topic,
            }
            for choice in typed_plan.context_choices
        }
        async with self.postgres.transaction() as cur:
            await cur.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"entity-merge:{actor}",),
            )
            preview = await self.preview_merge(
                user_name=actor,
                survivor_entity_id=typed_plan.survivor_entity_id,
                retired_entity_id=typed_plan.retired_entity_id,
                context_choices=typed_plan.context_choices,
                capture_frontiers=False,
                cur=cur,
            )
            if preview["context_conflicts"]:
                raise EntityMergeConflict(preview["context_conflicts"])
            expected_hash = expected_state_hash or typed_plan.expected_state_hash
            if not expected_hash:
                raise ValueError("merge plan requires an expected state hash")
            if expected_hash != preview["state_hash"]:
                raise ValueError("merge plan is stale; entity evidence changed")
            if preview["affected_project_ids"] and set(typed_plan.frontier_tokens) != set(
                preview["affected_project_ids"]
            ):
                raise ValueError(
                    "merge plan requires a frontier token for every affected project"
                )
            expected_frontiers = {
                project_id: {"token": token}
                for project_id, token in typed_plan.frontier_tokens.items()
            }
            if not await self.revalidate_frontier(
                expected_frontiers,
                user_name=actor,
                cur=cur,
            ):
                raise ValueError("merge plan is stale; ingestion advanced after review")
            current_versions = await self._definition_versions(
                actor,
                preview["frontiers"],
                cur=cur,
            )
            if current_versions != typed_plan.definition_versions:
                raise ValueError("merge plan is stale; project definition changed")
            result = await self.writer.merge(
                user_name=actor,
                survivor_id=typed_plan.survivor_entity_id,
                retired_id=typed_plan.retired_entity_id,
                context_choices=choices,
                plan=typed_plan.model_dump(mode="json"),
                merge_id=merge_id,
                cur=cur,
            )
            if review_id is not None:
                await self.review_writer.transition(
                    review_id,
                    user_name=actor,
                    status="applied",
                    expected_state=review_expected_state,
                    actor=actor,
                    reason="Confirmed global entity merge applied",
                    cur=cur,
                )
        return result

    async def apply_merge_review(
        self,
        review_id: str,
        *,
        user_name: str | None = None,
        expected_state: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute one open, user-confirmed global merge review."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        review = await self.review_writer.get(review_id, user_name=actor)
        if (
            review is None
            or review.scope != "user-global"
            or review.kind != "entity_merge"
            or review.status != "open"
            or not isinstance(review.proposed_plan, EntityMergePlan)
        ):
            raise ValueError("Unknown or already-resolved global entity merge review")
        if expected_state is not None and review.expected_state != expected_state:
            raise ValueError("Maintenance review expected state no longer matches")
        result = await self.merge(
            review.proposed_plan,
            user_name=user_name,
            expected_state_hash=review.expected_state.get("state_hash"),
            review_id=review.review_id,
            review_expected_state=review.expected_state,
        )
        result["review_id"] = review.review_id
        return result

    @staticmethod
    def state_hash(snapshot: dict[str, Any]) -> str:
        payload = json.dumps(snapshot, sort_keys=True, default=str, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    async def plan_rollback(
        self,
        merge_id: str,
        *,
        user_name: str | None = None,
    ) -> dict[str, Any]:
        """Classify a merge inverse without mutating knowledge."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        result = await self.writer.plan_rollback(merge_id=merge_id, user_name=actor)
        typed_plan = EntityMergeRollbackPlan(
            merge_id=merge_id,
            safe_mutation_ids=result["safe_mutation_ids"],
            conflicting_mutation_ids=[
                int(item["mutation_id"])
                for item in result["conflicting_mutations"]
            ],
            required_decisions=[
                f"Review post-merge change to {item['object_kind']}:{item['object_key']}"
                for item in result["conflicting_mutations"]
            ],
        )
        return {**result, "plan": typed_plan}

    async def rollback(
        self,
        merge_id: str,
        *,
        user_name: str | None = None,
        approved_mutation_ids: Iterable[int] = (),
    ) -> dict[str, Any]:
        """Apply safe inverse mutations and open a review for conflicts."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        plan = await self.plan_rollback(merge_id, user_name=actor)
        approved_ids = sorted({int(item) for item in approved_mutation_ids})
        requested_ids = sorted(
            set(plan["safe_mutation_ids"]) | set(approved_ids)
        )
        result = await self.writer.rollback_safe(
            merge_id=merge_id,
            user_name=actor,
            safe_mutation_ids=requested_ids,
            force_mutation_ids=approved_ids,
        )
        conflicts = [
            item
            for item in plan["conflicting_mutations"]
            if int(item["mutation_id"]) not in set(approved_ids)
        ]
        concurrent_ids = set(result.get("concurrent_conflicts") or [])
        if concurrent_ids:
            conflicts.extend(
                {
                    "mutation_id": mutation_id,
                    "object_kind": "concurrent_change",
                    "object_key": str(mutation_id),
                    "expected": None,
                    "current": None,
                }
                for mutation_id in sorted(concurrent_ids)
            )
        if conflicts:
            review = await self.review_writer.open(
                user_name=actor,
                scope="user-global",
                project_id=None,
                kind="entity_merge_rollback_conflict",
                reasoning="Post-merge changes make part of the inverse ambiguous.",
                proposed_plan=plan["plan"],
                evidence_refs=[
                    EvidencePointer(
                        kind="merge_mutation",
                        identifier=str(item["mutation_id"]),
                    )
                    for item in conflicts
                ],
                expected_state={"merge_id": merge_id},
                dedupe_key=merge_id,
            )
            result.update(
                {
                    "policy_result": "partially_rolled_back",
                    "conflicts": conflicts,
                    "review_id": review.review_id,
                }
            )
        else:
            result["policy_result"] = "rolled_back"
        return result

    async def dismiss_review(
        self,
        review_id: str,
        *,
        user_name: str | None = None,
        expected_state: dict[str, Any] | None = None,
        reason: str | None = None,
    ):
        """Dismiss an open user-global review without mutating knowledge."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        review = await self.review_writer.get(review_id, user_name=actor)
        if review is None or review.scope != "user-global" or review.status != "open":
            raise ValueError("Unknown or already-resolved global maintenance review")
        return await self.review_writer.transition(
            review_id,
            user_name=actor,
            status="dismissed",
            expected_state=expected_state,
            actor=actor,
            reason=reason,
        )

    async def list_reviews(self, *, user_name: str | None = None):
        """Return user-global maintenance history for the local user."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        return await self.review_writer.list(
            user_name=actor,
            scope="user-global",
        )

    async def capture_frontier(
        self,
        project_ids: Iterable[str],
        *,
        user_name: str | None = None,
        cur=None,
    ) -> dict[str, dict[str, Any]]:
        """Capture a quiescent semantic boundary for every affected Project."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        normalized_projects = sorted({str(project_id).strip() for project_id in project_ids if str(project_id).strip()})
        result: dict[str, dict[str, Any]] = {}
        async with self._cursor(cur) as active_cur:
            for project_id in normalized_projects:
                frontier = self._normalize_frontier(
                    await self.semantic_window_reader.get_maintenance_quiescence(
                        user_name=actor,
                        project_id=project_id,
                        cur=active_cur,
                    )
                )
                if frontier["pending_exchange_count"]:
                    raise RuntimeError(
                        "project "
                        f"{project_id} has {frontier['pending_exchange_count']} eligible "
                        "exchanges pending semantic completion"
                    )
                if frontier["active_window_count"]:
                    raise RuntimeError(
                        "project "
                        f"{project_id} has {frontier['active_window_count']} "
                        "active semantic windows"
                    )
                await active_cur.execute(
                    """
                    INSERT INTO public.maintenance_frontiers
                        (user_name, project_id, frontier_message_id,
                         frontier_timestamp_ms, frontier_token)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (user_name, project_id) DO UPDATE SET
                        frontier_message_id = EXCLUDED.frontier_message_id,
                        frontier_timestamp_ms = EXCLUDED.frontier_timestamp_ms,
                        frontier_token = EXCLUDED.frontier_token,
                        updated_at = now()
                    """,
                    (
                        actor,
                        project_id,
                        frontier["message_id"],
                        frontier["timestamp_ms"],
                        frontier["token"],
                    ),
                )
                result[project_id] = {
                    "project_id": project_id,
                    "message_id": frontier["message_id"],
                    "timestamp_ms": frontier["timestamp_ms"],
                    "completed_window_boundary": frontier["completed_window_boundary"],
                    "token": frontier["token"],
                }
        return result

    async def revalidate_frontier(
        self,
        frontiers: dict[str, dict[str, Any]],
        *,
        user_name: str | None = None,
        cur=None,
    ) -> bool:
        """Return false when semantic work advanced or live work appeared."""

        actor = user_name or self.user_name
        if not actor:
            raise ValueError("user_name is required for global maintenance")
        for project_id, frontier in frontiers.items():
            current = self._normalize_frontier(
                await self.semantic_window_reader.get_maintenance_quiescence(
                    user_name=actor,
                    project_id=project_id,
                    cur=cur,
                )
            )
            if current["pending_exchange_count"] or current["active_window_count"]:
                return False
            if current["token"] != frontier.get("token"):
                return False
        return True

    async def preflight(self, *, user_name: str | None = None) -> dict[str, Any]:
        """Run cheap signals before any optional maintenance model call."""

        candidates = await self.discover_duplicate_candidates(user_name=user_name, limit=100)
        return {
            "candidate_count": len(candidates),
            "candidates": candidates,
            "llm_required": bool(candidates),
            "reason": "deterministic duplicate signals found"
            if candidates
            else "no deterministic maintenance candidates",
        }

    @staticmethod
    def _frontier_token(
        message_id: int,
        timestamp_ms: int | None,
        completed_window_boundary: str,
    ) -> str:
        payload = json.dumps(
            {
                "completed_window_boundary": completed_window_boundary,
                "message_id": int(message_id),
                "timestamp_ms": timestamp_ms,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @classmethod
    def _normalize_frontier(cls, state: dict[str, Any]) -> dict[str, Any]:
        message_id = int(state.get("frontier_message_id") or 0)
        timestamp_ms = state.get("frontier_timestamp_ms")
        if timestamp_ms is not None:
            timestamp_ms = int(timestamp_ms)
        completed_window_boundary = str(state.get("completed_window_boundary") or "")
        return {
            "pending_exchange_count": int(state.get("pending_exchange_count") or 0),
            "active_window_count": int(state.get("active_window_count") or 0),
            "message_id": message_id,
            "timestamp_ms": timestamp_ms,
            "completed_window_boundary": completed_window_boundary,
            "token": cls._frontier_token(
                message_id,
                timestamp_ms,
                completed_window_boundary,
            ),
        }

    async def _definition_versions(
        self,
        user_name: str,
        project_ids: Iterable[str] | dict[str, Any],
        *,
        cur=None,
    ) -> dict[str, int]:
        ids = project_ids.keys() if isinstance(project_ids, dict) else project_ids
        normalized = sorted({str(project_id) for project_id in ids})
        if not normalized:
            return {}
        query = """
            SELECT project_id, COALESCE((domain_config->>'version')::integer, 0) AS version
            FROM public.projects
            WHERE user_name = %s AND project_id = ANY(%s)
            """
        if cur is None:
            rows = await self.postgres.fetch_all(query, (user_name, normalized))
        else:
            await cur.execute(query, (user_name, normalized))
            rows = await cur.fetchall()
        return {str(row["project_id"]): int(row["version"] or 0) for row in rows}
