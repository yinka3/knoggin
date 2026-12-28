"""Owner-only forget history and detail-free agent reminders."""

from common.scoping import require_scope_value
from infrastructure.postgres_client import PostgresClient


class ForgetReader:
    def __init__(self, client: PostgresClient):
        self.client = client

    async def get_due_forget_records(self, *, user_name: str, project_id: str, cutoff) -> list[dict]:
        user_name = require_scope_value(user_name, 'user_name', 'get_due_forget_records')
        project_id = require_scope_value(project_id, 'project_id', 'get_due_forget_records')
        return await self.client.fetch_all(
            # An edit keeps the words it replaced; only its cleanup runs.
            """SELECT forget_id FROM project_forget_records
               WHERE user_name = %s AND project_id = %s AND requested_at <= %s
                 AND cleanup_completed_at IS NOT NULL AND origin <> 'edit'
               ORDER BY requested_at, forget_id""",
            (user_name, project_id, cutoff),
        )

    async def get_forget_cleanup_work(self, *, user_name: str, project_id: str) -> dict:
        """What forgetting still has to do in this project.

        ``block_ids`` are current Context blocks a forget named or that a
        forgotten message supports; erasure waits until Context drops them.
        ``pending`` says some request still has Episodes or notes to rewrite.
        """
        user_name = require_scope_value(user_name, 'user_name', 'get_forget_cleanup_work')
        project_id = require_scope_value(project_id, 'project_id', 'get_forget_cleanup_work')
        rows = await self.client.fetch_all(
            """SELECT membership.block_id
               FROM projects project
               JOIN project_contexts root ON root.project_id = project.project_id
               JOIN project_context_revision_blocks membership
                 ON membership.project_id = root.project_id
                AND membership.revision_id = root.current_revision_id
               WHERE project.project_id = %(project_id)s AND project.user_name = %(user_name)s
                 AND (EXISTS (
                         SELECT 1 FROM project_forget_records record
                         WHERE record.project_id = project.project_id
                           AND membership.block_id = ANY(record.block_ids))
                      OR EXISTS (
                         SELECT 1 FROM project_context_block_supports support
                         JOIN messages message
                           ON message.project_id = support.project_id
                          AND message.message_id = support.message_id
                         WHERE support.project_id = project.project_id
                           AND support.block_id = membership.block_id
                           AND message.lifecycle_state = 'forgotten'))
               ORDER BY membership.block_id""",
            {'project_id': project_id, 'user_name': user_name},
        )
        pending = await self.client.fetch_one(
            """SELECT EXISTS (SELECT 1 FROM project_forget_records
                   WHERE project_id = %s AND user_name = %s
                     AND cleanup_completed_at IS NULL) AS pending""",
            (project_id, user_name),
        )
        return {'block_ids': [row['block_id'] for row in rows],
                'pending': bool(pending and pending['pending'])}

    async def list_forget_records(self, *, user_name: str, project_id: str) -> list[dict]:
        user_name = require_scope_value(user_name, 'user_name', 'list_forget_records')
        project_id = require_scope_value(project_id, 'project_id', 'list_forget_records')
        rows = await self.client.fetch_all(
            """SELECT forget_id, origin, values, requested_at, cardinality(message_ids) AS message_count,
                      cleanup_completed_at IS NOT NULL AS cleanup_completed,
                      COALESCE((SELECT jsonb_agg(jsonb_build_object(
                          'episode_id', episode.episode_id, 'date', episode.first_message_at)
                          ORDER BY episode.first_message_at, episode.episode_id)
                          FROM episodes episode WHERE episode.project_id = record.project_id
                            AND episode.episode_id = ANY(record.rewritten_episode_ids)), '[]'::jsonb) AS episodes
               FROM project_forget_records record
               WHERE project_id = %s AND user_name = %s AND origin <> 'edit'
               ORDER BY requested_at DESC, forget_id DESC""", (project_id, user_name),
        )
        return [{**row, 'forget_id': str(row['forget_id']),
                 'requested_at': row['requested_at'].isoformat()} for row in rows]

    async def forgotten_name_notes(self, *, user_name: str, project_id: str,
                                   names: list[str]) -> list[dict]:
        user_name = require_scope_value(user_name, 'user_name', 'forgotten_name_notes')
        project_id = require_scope_value(project_id, 'project_id', 'forgotten_name_notes')
        if not names:
            return []
        rows = await self.client.fetch_all(
            """SELECT DISTINCT name FROM project_forget_records record,
                      unnest(record.deleted_names) AS name
               WHERE record.project_id = %s AND record.user_name = %s
                 AND lower(btrim(name)) = ANY(%s) ORDER BY name""",
            (project_id, user_name, sorted({name.strip().lower() for name in names if name.strip()})),
        )
        return [{'name': row['name'], 'forget_note':
                 f"An entity named '{row['name']}' was previously forgotten at the user's request. "
                 "Whether this is the same entity is unknown; its forgotten details are unavailable."}
                for row in rows]
