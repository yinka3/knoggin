"""Which historical Context blocks a forget covers.

A forget removes blocks from current Context at once, but erasure waits, so
older revisions still hold the original words for a while. Reading history
masks these blocks and a restore leaves them out. Both use this one query, so
they can never disagree. The writer runs it again under the Context lock.
"""

from core.knowledge.db.writers.forget_writer import ERASED_CONTEXT

# Parameters: project_id and block_ids (the candidates). Returns block_id and
# reason, which is "erased" when erasure already replaced the words and
# "forgotten" when it has not happened yet.
#
# A block is covered when a forget named it, when a forgotten message supports
# it or is the source it cites, when it is an older version of such a block,
# or when its words contain a forgotten value.
FORGOTTEN_CONTEXT_BLOCKS_SQL = """
WITH RECURSIVE named AS (
    SELECT unnest(forget.block_ids) AS block_id
    FROM public.project_forget_records AS forget
    WHERE forget.project_id = %(project_id)s
    UNION
    SELECT support.block_id
    FROM public.project_context_block_supports AS support
    JOIN public.messages AS message ON message.message_id = support.message_id
    WHERE support.project_id = %(project_id)s
      AND message.lifecycle_state = 'forgotten'
    UNION
    SELECT support.block_id
    FROM public.project_context_block_supports AS support
    JOIN public.message_source_refs AS ref ON ref.source_ref_id = support.source_ref_id
    JOIN public.messages AS source ON source.message_id = ref.source_message_id
    WHERE support.project_id = %(project_id)s
      AND source.lifecycle_state = 'forgotten'
),
versions AS (
    SELECT block.block_id, block.supersedes_block_id
    FROM public.project_context_blocks AS block
    JOIN named USING (block_id)
    WHERE block.project_id = %(project_id)s
    UNION
    SELECT older.block_id, older.supersedes_block_id
    FROM public.project_context_blocks AS older
    JOIN versions ON older.block_id = versions.supersedes_block_id
    WHERE older.project_id = %(project_id)s
)
SELECT block.block_id,
       CASE WHEN block.markdown = %(erased)s THEN 'erased' ELSE 'forgotten' END AS reason
FROM public.project_context_blocks AS block
WHERE block.project_id = %(project_id)s
  AND block.block_id = ANY(%(block_ids)s::uuid[])
  AND (
      block.markdown = %(erased)s
      OR block.block_id IN (SELECT block_id FROM versions)
      OR EXISTS (
          SELECT 1
          FROM public.project_forget_records AS forget,
               unnest(forget."values") AS value
          WHERE forget.project_id = %(project_id)s
            AND strpos(lower(block.markdown), lower(value)) > 0
      )
  )
"""


def forgotten_blocks_params(project_id: str, block_ids) -> dict:
    return {
        "project_id": project_id,
        "block_ids": [str(block_id) for block_id in block_ids],
        "erased": ERASED_CONTEXT,
    }
