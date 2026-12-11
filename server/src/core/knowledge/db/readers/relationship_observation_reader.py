"""Reads relationship evidence and derives unknown-pattern advisories."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from common.scoping import require_scope_value
from core.knowledge.db.readers.forgotten_notes import forgotten_support_sql
from core.knowledge.db.writers.maintenance_review_writer import MaintenanceReviewWriter
from core.knowledge.maintenance.maintenance_reviews import RelationshipAdvisoryPlan
from core.knowledge.relationship_advisories import (
    AdvisoryThresholds,
    RelationshipAdvisory,
    RelationshipAdvisoryDecision,
    build_relationship_advisories,
)
from infrastructure.postgres_client import PostgresClient


class RelationshipObservationReader:
    def __init__(self, client: PostgresClient):
        self.client = client

    async def get_unrecognized_observations(
        self,
        *,
        user_name: str,
        project_id: str,
    ) -> list[dict[str, Any]]:
        user_name = require_scope_value(
            user_name,
            "user_name",
            "get_unrecognized_relationship_observations",
        )
        project_id = require_scope_value(
            project_id,
            "project_id",
            "get_unrecognized_relationship_observations",
        )
        return await self.client.fetch_all(
            f"""
            SELECT
                relationship_observations.observation_id,
                relationship_observations.relationship_id,
                relationship_observations.user_name,
                relationship_observations.project_id,
                relationship_observations.semantic_window_id,
                relationship_observations.source_entity_id,
                relationship_observations.target_entity_id,
                relationship_observations.observed_relationship_label,
                relationship_observations.interpretation_source,
                source_context.entity_type AS source_type,
                target_context.entity_type AS target_type,
                CASE WHEN {forgotten_support_sql("relationship_observations")}
                     THEN NULL ELSE relationship_observations.context END AS context,
                relationship_observations.observed_at_ms,
                CASE WHEN EXISTS (
                    SELECT 1
                    FROM public.relationship_observation_messages AS message_support
                    WHERE message_support.observation_id = relationship_observations.observation_id
                      AND message_support.project_id = relationship_observations.project_id
                ) THEN 'conversation' ELSE 'independent' END AS evidence_origin
            FROM relationship_observations
            LEFT JOIN project_entity_contexts source_context
              ON source_context.project_id = relationship_observations.project_id
             AND source_context.entity_id = relationship_observations.source_entity_id
            LEFT JOIN project_entity_contexts target_context
              ON target_context.project_id = relationship_observations.project_id
             AND target_context.entity_id = relationship_observations.target_entity_id
            WHERE relationship_observations.user_name = %s
              AND relationship_observations.project_id = %s
              AND relationship_observations.interpretation_source = 'observed'
              AND relationship_observations.retired_at IS NULL
            ORDER BY relationship_observations.observed_at_ms,
                     relationship_observations.observation_id
            """,
            (user_name, project_id),
        )

    async def get_notes_with_forgotten_support(
        self, *, user_name: str, project_id: str, limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Observations citing both forgotten and remaining messages, with
        the remaining messages their note can be written again from.

        Observations citing only forgotten messages are not listed:
        forget_graph deletes them.
        """

        user_name = require_scope_value(user_name, "user_name", "get_notes_with_forgotten_support")
        project_id = require_scope_value(project_id, "project_id", "get_notes_with_forgotten_support")
        if not 1 <= limit <= 500:
            raise ValueError("limit must be between 1 and 500")
        return await self.client.fetch_all(
            """
            WITH affected AS (
                SELECT observation.observation_id
                FROM public.relationship_observations AS observation
                WHERE observation.user_name = %(user_name)s
                  AND observation.project_id = %(project_id)s
                  AND EXISTS (
                      SELECT 1 FROM public.relationship_observation_messages AS support
                      JOIN public.messages AS message
                        ON message.message_id = support.message_id
                       AND message.project_id = support.project_id
                      WHERE support.observation_id = observation.observation_id
                        AND support.project_id = observation.project_id
                        AND message.lifecycle_state = 'forgotten')
                  AND EXISTS (
                      SELECT 1 FROM public.relationship_observation_messages AS support
                      JOIN public.messages AS message
                        ON message.message_id = support.message_id
                       AND message.project_id = support.project_id
                      WHERE support.observation_id = observation.observation_id
                        AND support.project_id = observation.project_id
                        AND message.lifecycle_state <> 'forgotten')
                ORDER BY observation.observation_id
                LIMIT %(limit)s
            )
            SELECT observation.observation_id,
                   observation.context,
                   observation.retired_at IS NOT NULL AS retired,
                   observation.observed_relationship_label AS label,
                   source.canonical_name AS source,
                   target.canonical_name AS target,
                   array_agg(message.message_id ORDER BY message.message_id)
                       FILTER (WHERE message.lifecycle_state = 'forgotten') AS forgotten_ids,
                   jsonb_agg(jsonb_build_object(
                       'message_id', message.message_id,
                       'role', message.role,
                       'content', left(message.content, 2000)
                   ) ORDER BY message.message_id)
                       FILTER (WHERE message.lifecycle_state <> 'forgotten') AS messages,
                   -- Phrases the user asked to forget; a new note must not repeat one.
                   (SELECT array_agg(DISTINCT value)
                    FROM public.project_forget_records AS record, unnest(record.values) AS value
                    WHERE record.project_id = %(project_id)s
                      AND record.user_name = %(user_name)s) AS forgotten_values
            FROM affected
            JOIN public.relationship_observations AS observation USING (observation_id)
            JOIN public.entities AS source ON source.entity_id = observation.source_entity_id
            JOIN public.entities AS target ON target.entity_id = observation.target_entity_id
            JOIN public.relationship_observation_messages AS support
              ON support.observation_id = observation.observation_id
             AND support.project_id = observation.project_id
            JOIN public.messages AS message
              ON message.message_id = support.message_id
             AND message.project_id = support.project_id
            GROUP BY observation.observation_id, observation.context, observation.retired_at,
                     observation.observed_relationship_label, source.canonical_name,
                     target.canonical_name
            ORDER BY observation.observation_id
            """,
            {"user_name": user_name, "project_id": project_id, "limit": limit},
        )

    async def get_advisories(
        self,
        *,
        user_name: str,
        project_id: str,
        thresholds: AdvisoryThresholds | None = None,
    ) -> list[RelationshipAdvisory]:
        observations = await self.get_unrecognized_observations(
            user_name=user_name,
            project_id=project_id,
        )
        advisories = build_relationship_advisories(
            observations,
            thresholds=thresholds,
        )
        decisions = await self.get_advisory_decisions(
            user_name=user_name,
            project_id=project_id,
        )
        return [
            replace(
                advisory,
                disposition=decision.disposition,
                proposed_relationship_type=decision.proposed_relationship_type,
                decision_note=decision.decision_note,
                last_action=decision.last_action,
                decision_revision=decision.revision,
            )
            if (decision := decisions.get(advisory.pattern_key)) is not None
            else advisory
            for advisory in advisories
        ]

    async def get_advisory_decisions(
        self,
        *,
        user_name: str,
        project_id: str,
    ) -> dict[str, RelationshipAdvisoryDecision]:
        user_name = require_scope_value(
            user_name,
            "user_name",
            "get_relationship_advisory_decisions",
        )
        project_id = require_scope_value(
            project_id,
            "project_id",
            "get_relationship_advisory_decisions",
        )
        reviews = await MaintenanceReviewWriter(self.client).list(
            user_name=user_name,
            project_id=project_id,
        )
        decisions: dict[str, RelationshipAdvisoryDecision] = {}
        for review in reviews:
            if review.kind != "relationship_advisory":
                continue
            plan = review.proposed_plan
            if not isinstance(plan, RelationshipAdvisoryPlan):
                continue
            disposition = "pending"
            if review.status == "applied":
                disposition = "accepted"
            elif review.status == "dismissed":
                disposition = "dismissed"
            previous = decisions.get(plan.pattern_key)
            stored_revision = review.expected_state.get("revision")
            revision = (
                int(stored_revision)
                if isinstance(stored_revision, int)
                and not isinstance(stored_revision, bool)
                and stored_revision >= 0
                else (previous.revision + 1 if previous else 1)
            )
            decisions[plan.pattern_key] = RelationshipAdvisoryDecision(
                pattern_key=plan.pattern_key,
                disposition=disposition,
                proposed_relationship_type=plan.proposed_relationship_type,
                last_action="dismiss" if plan.action == "suppress" else plan.action,
                decision_note=plan.note,
                revision=revision,
            )
        return decisions
