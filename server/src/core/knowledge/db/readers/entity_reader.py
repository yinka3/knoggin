import json
import re
from typing import Dict, List, Optional, Tuple

from loguru import logger

from common.exceptions import StorageReadError
from common.scoping import (
    IDENTITY_ENTITY_ID,
    require_scope_value,
    require_visible_project_ids,
)
from core.knowledge.db.readers.forgotten_notes import (
    NOTE_WITHHELD,
    forgotten_support_sql,
)
from infrastructure.postgres_client import PostgresClient

_MAX_QUERY_LIMIT = 100
_MAX_ENTITY_LIST_OFFSET = 10_000
# Newest supporting messages returned per relationship; the count stays exact.
_MAX_EVIDENCE_REFS_PER_RELATIONSHIP = 10


class EntityReader:
    def __init__(self, client: PostgresClient):
        self.client = client

    def _parse_json_value(self, val):
        """Decode a JSON string value; other values pass through unchanged."""
        if not val:
            return val
        if isinstance(val, str):
            try:
                return json.loads(val)
            except json.JSONDecodeError:
                pass
        return val

    @staticmethod
    def _clean_string(value):
        if isinstance(value, str):
            return value.strip('"')
        return value

    @staticmethod
    def _ms_to_seconds(value) -> float:
        return float(value or 0) / 1000

    @staticmethod
    def _validate_query_limit(limit: int, operation: str) -> int:
        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= _MAX_QUERY_LIMIT
        ):
            raise ValueError(
                f"{operation}: limit must be an integer between 1 and "
                f"{_MAX_QUERY_LIMIT}"
            )
        return limit

    @staticmethod
    def _validate_entity_list_offset(offset: int) -> int:
        if (
            not isinstance(offset, int)
            or isinstance(offset, bool)
            or not 0 <= offset <= _MAX_ENTITY_LIST_OFFSET
        ):
            raise ValueError(
                "list_entities: offset must be an integer between 0 and "
                f"{_MAX_ENTITY_LIST_OFFSET}"
            )
        return offset

    def _parse_aliases(self, value) -> List[str]:
        aliases = self._parse_json_value(value) or []
        if isinstance(aliases, str):
            cleaned = self._clean_string(aliases)
            return [cleaned] if cleaned else []
        return [self._clean_string(alias) for alias in aliases if alias]

    @staticmethod
    def _raise_storage_read(operation: str, exc: Exception) -> None:
        logger.error("Storage read failed for {}: {}", operation, exc)
        raise StorageReadError(
            operation,
            details={"error_type": type(exc).__name__},
        ) from exc


    def _hydrate_entity_row(
        self,
        row: Dict,
        contexts: List[Dict] | None = None,
    ) -> Dict:
        entity = {
            "id": int(row["id"]) if row["id"] else None,
            "canonical_name": self._clean_string(row["canonical_name"]),
            "aliases": self._parse_aliases(row.get("aliases")),
            "user_name": self._clean_string(row.get("user_name")),
            "contexts": contexts or [],
        }
        return entity

    def _parse_contexts(self, value) -> List[Dict]:
        contexts = self._parse_json_value(value) or []
        if isinstance(contexts, dict):
            contexts = [contexts]
        if not isinstance(contexts, (list, tuple)):
            return []

        parsed_contexts = []
        for context in contexts:
            context = self._parse_json_value(context)
            if not isinstance(context, dict):
                continue
            parsed_contexts.append(
                {
                    "project_id": self._clean_string(context.get("project_id")),
                    "entity_type": self._clean_string(context.get("entity_type")),
                    "topic": self._clean_string(context.get("topic")),
                    "last_mentioned_ms": context.get("last_mentioned_ms"),
                }
            )
        return parsed_contexts

    async def _fetch_contexts(
        self, entity_ids: List[int], visible_project_ids: List[str]
    ) -> Dict[int, List[Dict]]:
        if not entity_ids:
            return {}
        rows = await self.client.fetch_all(
            """
            SELECT entity_id, project_id, entity_type, topic, last_mentioned_ms
            FROM project_entity_contexts
            WHERE entity_id = ANY(%s) AND project_id = ANY(%s)
            ORDER BY entity_id, project_id
            """,
            (entity_ids, visible_project_ids),
        )
        contexts: Dict[int, List[Dict]] = {}
        for row in rows:
            contexts.setdefault(int(row["entity_id"]), []).append(
                {
                    "project_id": self._clean_string(row["project_id"]),
                    "entity_type": self._clean_string(row["entity_type"]),
                    "topic": self._clean_string(row["topic"]),
                    "last_mentioned_ms": row.get("last_mentioned_ms"),
                }
            )
        return contexts



    async def list_entities(
        self,
        limit: int = 20,
        offset: int = 0,
        *,
        visible_project_ids: List[str],
        topic: Optional[str] = None,
        entity_type: Optional[str] = None,
        search: Optional[str] = None,
    ) -> Tuple[List[Dict], int]:
        """Paginated entity listing with optional filters."""
        limit = self._validate_query_limit(limit, "list_entities")
        offset = self._validate_entity_list_offset(offset)
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "list_entities",
        )
        where_clauses = ["context.project_id = ANY(%s)", "e.status = 'active'"]
        params = [visible_project_ids]

        if entity_type:
            where_clauses.append("context.entity_type = %s")
            params.append(entity_type)

        if search:
            # Match the text literally: % and _ in it are not wildcards.
            where_clauses.append(r"lower(e.canonical_name) LIKE lower(%s) ESCAPE '\'")
            escaped = search.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            params.append(f"%{escaped}%")

        if topic:
            where_clauses.append("context.topic = %s")
            params.append(topic)

        where_str = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""
        count_query = f"""SELECT count(DISTINCT e.entity_id) AS total
        FROM entities e JOIN project_entity_contexts context
          ON context.entity_id = e.entity_id {where_str}"""
        data_query = f"""
        SELECT
            e.entity_id AS id,
            e.canonical_name,
            max(context.last_mentioned_ms) AS last_mentioned
        FROM entities e
        JOIN project_entity_contexts context ON context.entity_id = e.entity_id
        {where_str}
        GROUP BY e.entity_id, e.canonical_name
        ORDER BY max(context.last_mentioned_ms) DESC NULLS LAST, e.entity_id
        OFFSET %s
        LIMIT %s
        """

        try:
            async with self.client.transaction() as cur:
                await cur.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                )
                await cur.execute(count_query, tuple(params))
                count_row = await cur.fetchone()
                total = (
                    int(count_row["total"])
                    if count_row and count_row["total"]
                    else 0
                )

                if total == 0:
                    return [], 0

                await cur.execute(data_query, (*params, offset, limit))
                entities_res = await cur.fetchall()
            entities = []
            for row in entities_res:
                entities.append(
                    {
                        "id": int(row["id"]),
                        "canonical_name": row["canonical_name"],
                        "last_mentioned": self._ms_to_seconds(
                            row["last_mentioned"]
                        ),
                        "summary": None,
                    }
                )
            return entities, total
        except Exception as e:
            self._raise_storage_read("list_entities", e)

    async def get_entity_by_id(
        self,
        entity_id: int,
        *,
        visible_project_ids: List[str],
    ) -> Optional[Dict]:
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_entity_by_id",
        )
        entities = await self.get_entities_by_ids(
            [entity_id], visible_project_ids=visible_project_ids
        )
        return entities[0] if entities else None

    async def get_entities_by_ids(
        self,
        entity_ids: List[int],
        *,
        visible_project_ids: List[str],
    ) -> List[Dict]:
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_entities_by_ids",
        )
        if not entity_ids:
            return []

        query = """
        SELECT
            e.entity_id AS id,
            e.user_name,
            e.canonical_name,
            COALESCE(
                array_agg(a.alias ORDER BY a.alias)
                    FILTER (WHERE a.alias IS NOT NULL),
                '{}'
            ) AS aliases
        FROM entities e
        LEFT JOIN entity_aliases a ON a.entity_id = e.entity_id
        WHERE e.entity_id = ANY(%s)
          AND e.status = 'active'
          AND (e.entity_id = %s OR EXISTS (
              SELECT 1 FROM project_entity_contexts context
              WHERE context.entity_id = e.entity_id
                AND context.project_id = ANY(%s)
          ))
        GROUP BY e.entity_id
        ORDER BY e.entity_id
        """

        try:
            res = await self.client.fetch_all(
                query,
                (entity_ids, IDENTITY_ENTITY_ID, visible_project_ids),
            )
            contexts_map = await self._fetch_contexts(entity_ids, visible_project_ids)

            entities = []
            for row in res:
                eid = int(row["id"])
                entities.append(
                    self._hydrate_entity_row(
                        row,
                        contexts=contexts_map.get(eid, []),
                    )
                )
            return entities
        except Exception as e:
            self._raise_storage_read("get_entities_by_ids", e)

    async def get_entity_ids_for_messages(
        self,
        message_ids: List[int],
        *,
        user_name: str,
        session_id: str,
        project_id: str,
    ) -> Dict[int, List[int]]:
        """Return every resolved entity ID for each scoped canonical message."""

        user_name = require_scope_value(
            user_name, "user_name", "get_entity_ids_for_messages"
        )
        session_id = require_scope_value(
            session_id, "session_id", "get_entity_ids_for_messages"
        )
        project_id = require_scope_value(
            project_id, "project_id", "get_entity_ids_for_messages"
        )
        normalized_message_ids = sorted({int(message_id) for message_id in message_ids})
        if not normalized_message_ids:
            return {}

        query = """
        SELECT mer.message_id, mer.entity_id
        FROM message_entity_refs mer
        JOIN messages m ON m.message_id = mer.message_id
        JOIN entities e ON e.entity_id = mer.entity_id
        WHERE mer.message_id = ANY(%s)
          AND m.user_name = %s
          AND m.session_id = %s
          AND m.project_id = %s
          AND (e.entity_id = %s OR EXISTS (
              SELECT 1 FROM project_entity_contexts context
              WHERE context.entity_id = e.entity_id AND context.project_id = %s
          ))
        ORDER BY mer.message_id, mer.entity_id
        """
        try:
            rows = await self.client.fetch_all(
                query,
                (
                    normalized_message_ids,
                    user_name,
                    session_id,
                    project_id,
                    IDENTITY_ENTITY_ID,
                    project_id,
                ),
            )
        except Exception as e:
            self._raise_storage_read("get_entity_ids_for_messages", e)

        entities_by_message = {message_id: [] for message_id in normalized_message_ids}
        for row in rows:
            entities_by_message[int(row["message_id"])].append(
                int(row["entity_id"])
            )
        return entities_by_message

    async def get_entities_by_names(
        self,
        names: List[str],
        *,
        visible_project_ids: List[str],
    ) -> List[Dict]:
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_entities_by_names",
        )
        if not names:
            return []

        lower_names = list(
            dict.fromkeys(name.strip().lower() for name in names if name.strip())
        )
        if not lower_names:
            return []
        params = [lower_names, lower_names, IDENTITY_ENTITY_ID, visible_project_ids]

        query = """
        SELECT
            e.entity_id AS id
        FROM entities e
        WHERE (
            lower(btrim(e.canonical_name)) = ANY(%s)
            OR EXISTS (
                SELECT 1
                FROM entity_aliases ea
                WHERE ea.entity_id = e.entity_id
                  AND lower(btrim(ea.alias)) = ANY(%s)
            )
        )
        AND e.status = 'active'
        AND (e.entity_id = %s OR EXISTS (
            SELECT 1 FROM project_entity_contexts context
            WHERE context.entity_id = e.entity_id
              AND context.project_id = ANY(%s)
        ))
        """
        try:
            res = await self.client.fetch_all(
                query,
                params,
            )
            return await self.get_entities_by_ids(
                [int(row["id"]) for row in res],
                visible_project_ids=visible_project_ids,
            )
        except Exception as e:
            self._raise_storage_read("get_entities_by_names", e)

    async def get_visible_entities_for_resolution(
        self,
        *,
        visible_project_ids: List[str],
    ) -> List[Dict]:
        """Load the complete scoped identity catalog used for fuzzy matching."""

        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_visible_entities_for_resolution",
        )
        try:
            rows = await self.client.fetch_all(
                """
                SELECT
                    entity.entity_id AS id,
                    entity.user_name,
                    entity.canonical_name,
                    COALESCE(aliases.aliases, '{}'::text[]) AS aliases,
                    COALESCE(contexts.contexts, '[]'::jsonb) AS contexts
                FROM public.entities AS entity
                LEFT JOIN LATERAL (
                    SELECT array_agg(alias.alias ORDER BY alias.alias) AS aliases
                    FROM public.entity_aliases AS alias
                    WHERE alias.entity_id = entity.entity_id
                ) AS aliases ON TRUE
                LEFT JOIN LATERAL (
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'project_id', context.project_id,
                            'entity_type', context.entity_type,
                            'topic', context.topic,
                            'last_mentioned_ms', context.last_mentioned_ms
                        )
                        ORDER BY context.project_id
                    ) AS contexts
                    FROM public.project_entity_contexts AS context
                    WHERE context.entity_id = entity.entity_id
                      AND context.project_id = ANY(%s)
                ) AS contexts ON TRUE
                WHERE entity.status = 'active'
                  AND (
                      entity.entity_id = %s
                      OR EXISTS (
                          SELECT 1
                          FROM public.project_entity_contexts AS context
                          WHERE context.entity_id = entity.entity_id
                            AND context.project_id = ANY(%s)
                      )
                  )
                ORDER BY entity.entity_id
                """,
                (visible_project_ids, IDENTITY_ENTITY_ID, visible_project_ids),
            )
            return [
                self._hydrate_entity_row(
                    row,
                    contexts=self._parse_contexts(row.get("contexts")),
                )
                for row in rows
            ]
        except Exception as exc:
            self._raise_storage_read("get_visible_entities_for_resolution", exc)

    async def search_by_name(
        self,
        query: str,
        *,
        visible_project_ids: List[str],
        limit: int = 5,
    ) -> List[Dict]:
        """Discover visible global identities and their project contexts."""

        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "search_by_name",
        )
        limit = self._validate_query_limit(limit, "search_by_name")
        clean_query = re.sub(r"[^\w\s.\-']", "", query).strip()
        if not clean_query:
            return []

        entity_query = r"""
        SELECT
            entity.entity_id AS id,
            entity.canonical_name,
            max(context.last_mentioned_ms) AS last_mentioned,
            COALESCE(
                array_agg(DISTINCT alias.alias) FILTER (WHERE alias.alias IS NOT NULL),
                '{}'::text[]
            ) AS aliases
        FROM entities entity
        JOIN project_entity_contexts context ON context.entity_id = entity.entity_id
        LEFT JOIN entity_aliases alias ON alias.entity_id = entity.entity_id
        WHERE (
            entity.canonical_name ILIKE %s ESCAPE '\'
            OR EXISTS (
                SELECT 1
                FROM entity_aliases entity_alias
                WHERE entity_alias.entity_id = entity.entity_id
                  AND entity_alias.alias ILIKE %s ESCAPE '\'
            )
        )
          AND entity.status = 'active'
          AND context.project_id = ANY(%s)
        """
        # Match the text literally: % and _ in it are not wildcards.
        escaped = clean_query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        params: tuple = (
            f"%{escaped}%",
            f"%{escaped}%",
            visible_project_ids,
        )
        entity_query += """
        GROUP BY entity.entity_id
        ORDER BY max(context.last_mentioned_ms) DESC NULLS LAST, entity.entity_id
        LIMIT %s
        """
        params = (*params, limit)

        try:
            entity_rows = await self.client.fetch_all(entity_query, params)
            entity_ids = [int(row["id"]) for row in entity_rows]
            contexts_map = await self._fetch_contexts(entity_ids, visible_project_ids)
            return [
                {
                    "entity_id": int(row["id"]),
                    "canonical_name": self._clean_string(row["canonical_name"]),
                    "aliases": self._parse_aliases(row["aliases"]),
                    "contexts": contexts_map.get(int(row["id"]), []),
                }
                for row in entity_rows
            ]
        except Exception as exc:
            self._raise_storage_read("search_by_name", exc)

    @staticmethod
    async def validate_existing_ids(
        cur,
        ids,
        *,
        user_name: str,
        visible_project_ids: List[str],
    ) -> set[int]:
        """Return which of ``ids`` are active entities this user can see in
        the given projects (the identity entity is always visible).

        It runs on the caller's cursor, so a writer can check every ID it is
        about to touch in one query inside its own transaction.
        """

        user_name = require_scope_value(user_name, "user_name", "validate_existing_ids")
        visible_project_ids = require_visible_project_ids(
            visible_project_ids, "validate_existing_ids"
        )
        ids = sorted({int(entity_id) for entity_id in ids})
        if not ids:
            return set()
        await cur.execute(
            """
            SELECT entity.entity_id
            FROM public.entities AS entity
            WHERE entity.entity_id = ANY(%s)
              AND entity.user_name = %s
              AND entity.status = 'active'
              AND (entity.entity_id = %s OR EXISTS (
                  SELECT 1 FROM public.project_entity_contexts AS context
                  WHERE context.entity_id = entity.entity_id
                    AND context.user_name = %s
                    AND context.project_id = ANY(%s)
              ))
            """,
            (ids, user_name, IDENTITY_ENTITY_ID, user_name, visible_project_ids),
        )
        return {int(row["entity_id"]) for row in await cur.fetchall()}

    async def preview_project_entity_cleanup(
        self,
        *,
        user_name: str,
        project_id: str,
        limit: int = 100,
    ) -> List[Dict]:
        """Return project-owned derived entities with deletion decision evidence."""

        project_id = require_scope_value(
            project_id,
            "project_id",
            "preview_project_entity_cleanup",
        )
        if not user_name or not user_name.strip():
            raise ValueError("preview_project_entity_cleanup requires user_name")
        limit = self._validate_query_limit(limit, "preview_project_entity_cleanup")
        query = """
        SELECT
            e.entity_id,
            e.canonical_name,
            context.entity_type AS type,
            context.topic,
            COALESCE(array_agg(DISTINCT alias.alias)
                FILTER (WHERE alias.alias IS NOT NULL), ARRAY[]::TEXT[]) AS aliases,
            context.last_mentioned_ms,
            (
                SELECT COUNT(DISTINCT mer.message_id)
                FROM public.message_entity_refs mer
                JOIN public.messages message
                  ON message.message_id = mer.message_id
                 AND message.project_id = context.project_id
                WHERE mer.entity_id = e.entity_id
            ) AS message_reference_count,
            (
                SELECT COUNT(*)
                FROM public.relationships relationship
                WHERE relationship.project_id = context.project_id
                  AND (
                    relationship.entity_a_id = e.entity_id
                    OR relationship.entity_b_id = e.entity_id
                  )
            ) AS relationship_count,
            (
                SELECT COUNT(DISTINCT episode_entity.episode_id)
                FROM public.episode_entities episode_entity
                WHERE episode_entity.project_id = context.project_id
                  AND episode_entity.entity_id = e.entity_id
            ) AS episode_reference_count
        FROM public.entities e
        JOIN public.project_entity_contexts context
            ON context.entity_id = e.entity_id
        LEFT JOIN public.entity_aliases alias
            ON alias.entity_id = e.entity_id
        WHERE e.user_name = %s
          AND context.project_id = %s
          AND e.entity_id <> %s
        GROUP BY e.entity_id, e.canonical_name, context.project_id, context.entity_type, context.topic, context.last_mentioned_ms
        ORDER BY context.last_mentioned_ms NULLS FIRST, e.entity_id
        LIMIT %s
        """
        try:
            rows = await self.client.fetch_all(
                query,
                (user_name, project_id, IDENTITY_ENTITY_ID, limit),
            )
            return [dict(row) for row in rows]
        except Exception as e:
            self._raise_storage_read("preview_project_entity_cleanup", e)

    async def get_entity_count_by_type(
        self, *, visible_project_ids: List[str]
    ) -> List[Dict]:
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_entity_count_by_type",
        )
        query = """
        SELECT context.entity_type AS type, count(DISTINCT context.entity_id) AS count
        FROM project_entity_contexts context
        JOIN entities e ON e.entity_id = context.entity_id AND e.status = 'active'
        WHERE context.project_id = ANY(%s)
        GROUP BY context.entity_type
        ORDER BY count DESC, type
        """
        try:
            res = await self.client.fetch_all(
                query,
                (visible_project_ids,),
            )
            return [
                {
                    "type": self._clean_string(r["type"]),
                    "count": int(r["count"]),
                }
                for r in res
            ]
        except Exception as e:
            self._raise_storage_read("get_entity_count_by_type", e)

    async def get_entity_count_by_topic(
        self, *, visible_project_ids: List[str]
    ) -> List[Dict]:
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_entity_count_by_topic",
        )
        query = """
        SELECT context.topic AS topic, count(DISTINCT context.entity_id) AS count
        FROM project_entity_contexts context
        JOIN entities e ON e.entity_id = context.entity_id AND e.status = 'active'
        WHERE context.project_id = ANY(%s)
        GROUP BY context.topic
        ORDER BY count DESC, topic
        """
        try:
            res = await self.client.fetch_all(
                query,
                (visible_project_ids,),
            )
            return [
                {
                    "topic": self._clean_string(r["topic"]),
                    "count": int(r["count"]),
                }
                for r in res
            ]
        except Exception as e:
            self._raise_storage_read("get_entity_count_by_topic", e)

    async def get_related_entities(
        self,
        entity_ids: List[int],
        *,
        visible_project_ids: List[str],
        limit: int = 25,
    ) -> List[Dict]:
        """Return relationships from their durable stored endpoints.

        The queried IDs only select the incident relationships.  They do not
        change endpoint order: for directional relationships ``source`` is
        always ``relationships.entity_a_id`` and ``target`` is always
        ``relationships.entity_b_id``.
        """

        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "get_related_entities",
        )
        limit = self._validate_query_limit(limit, "get_related_entities")
        if not entity_ids:
            return []

        query = f"""
        SELECT
            relationship.project_id,
            relationship.entity_a_id AS source_entity_id,
            relationship.entity_b_id AS target_entity_id,
            source.canonical_name AS source,
            target.canonical_name AS target,
            relationship.relationship_id,
            relationship.relationship_type,
            relationship."symmetric",
            COUNT(DISTINCT observation.observation_id)::INTEGER AS observation_count,
            COUNT(DISTINCT support.message_id)::INTEGER AS evidence_message_count,
            COALESCE((
                SELECT jsonb_agg(
                    jsonb_build_object(
                        'project_id', recent.project_id,
                        'user_name', recent.user_name,
                        'session_id', recent.session_id,
                        'message_id', recent.message_id
                    )
                    ORDER BY recent.newest_ms DESC NULLS LAST, recent.message_id DESC
                )
                FROM (
                    SELECT
                        recent_observation.project_id,
                        recent_observation.user_name,
                        recent_support.session_id,
                        recent_support.message_id,
                        MAX(recent_support.timestamp_ms) AS newest_ms
                    FROM relationship_observations recent_observation
                    JOIN relationship_observation_messages recent_link
                      ON recent_link.observation_id = recent_observation.observation_id
                     AND recent_link.project_id = recent_observation.project_id
                    JOIN messages recent_support
                      ON recent_support.message_id = recent_link.message_id
                     AND recent_support.lifecycle_state <> 'forgotten'
                    WHERE recent_observation.relationship_id = relationship.relationship_id
                      AND recent_observation.project_id = relationship.project_id
                      AND recent_observation.retired_at IS NULL
                    GROUP BY
                        recent_observation.project_id,
                        recent_observation.user_name,
                        recent_support.session_id,
                        recent_support.message_id
                    ORDER BY newest_ms DESC NULLS LAST, recent_support.message_id DESC
                    LIMIT {_MAX_EVIDENCE_REFS_PER_RELATIONSHIP}
                ) recent
            ), '[]'::jsonb) AS evidence_refs,
            COALESCE(
                jsonb_agg(DISTINCT
                    jsonb_build_object(
                        'observation_id', observation.observation_id,
                        'observed_relationship_label', observation.observed_relationship_label,
                        'relationship_type', relationship.relationship_type,
                        'observed_at_ms', observation.observed_at_ms,
                        'context', CASE WHEN {forgotten_support_sql("observation")}
                            THEN '{NOTE_WITHHELD}'
                            ELSE left(COALESCE(observation.context, ''), 600) END
                    )
                ) FILTER (WHERE observation.observation_id IS NOT NULL),
                '[]'::jsonb
            ) AS observation_refs,
            MIN(observation.observed_at_ms) AS first_observed,
            MAX(observation.observed_at_ms) AS last_observed
        FROM relationships relationship
        JOIN entities source ON source.entity_id = relationship.entity_a_id
        JOIN entities target ON target.entity_id = relationship.entity_b_id
        JOIN project_entity_contexts source_context
          ON source_context.entity_id = source.entity_id
         AND source_context.project_id = relationship.project_id
        JOIN project_entity_contexts target_context
          ON target_context.entity_id = target.entity_id
         AND target_context.project_id = relationship.project_id
        LEFT JOIN relationship_observations observation
          ON observation.relationship_id = relationship.relationship_id
         AND observation.project_id = relationship.project_id
         AND observation.retired_at IS NULL
        LEFT JOIN relationship_observation_messages observation_message
          ON observation_message.observation_id = observation.observation_id
         AND observation_message.project_id = observation.project_id
        -- A forgotten message is no longer evidence anyone may read, even
        -- while it still supports an observation that has other support.
        LEFT JOIN messages support
          ON support.message_id = observation_message.message_id
         AND support.lifecycle_state <> 'forgotten'
        WHERE (
              relationship.entity_a_id = ANY(%s)
              OR relationship.entity_b_id = ANY(%s)
          )
          AND relationship.project_id = ANY(%s)
        """
        params: tuple = (
            entity_ids,
            entity_ids,
            visible_project_ids,
        )
        query += """
        GROUP BY
            relationship.project_id,
            relationship.entity_a_id,
            relationship.entity_b_id,
            source.canonical_name,
            target.canonical_name,
            relationship.relationship_id,
            relationship.relationship_type,
            relationship."symmetric"
        ORDER BY observation_count DESC, last_observed DESC
        LIMIT %s
        """
        params = (*params, limit)

        try:
            rows = await self.client.fetch_all(query, params)
            return [
                {
                    "project_id": row["project_id"],
                    "source_entity_id": int(row["source_entity_id"]),
                    "target_entity_id": int(row["target_entity_id"]),
                    "source": row["source"],
                    "target": row["target"],
                    "relationship_id": row["relationship_id"],
                    "relationship_type": row["relationship_type"],
                    "symmetric": bool(row["symmetric"]),
                    "relationship_semantics": "observed_evidence",
                    "connection_strength": float(row["observation_count"] or 0),
                    "evidence_refs": row["evidence_refs"] or [],
                    "observation_refs": row["observation_refs"] or [],
                    "evidence_message_count": int(
                        row["evidence_message_count"] or 0
                    ),
                    "observation_count": int(row["observation_count"] or 0),
                    "first_observed": row["first_observed"],
                    "last_observed": row["last_observed"],
                }
                for row in rows
            ]
        except Exception as exc:
            self._raise_storage_read("get_related_entities", exc)

