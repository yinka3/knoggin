-- Source refs no longer pin a parse snapshot, and their locator is a hint
-- saved when the source was read, not a coordinate the database enforces.
-- A document passage is identified by its document, its content hash, and its
-- excerpt; staleness compares content hashes, so a reindex of unchanged
-- content no longer makes a ref stale. Each kind keeps only the fields that
-- identify it. Existing rows satisfy the new checks unchanged.
--
-- The whole check is wrapped in COALESCE: a CHECK passes when it evaluates
-- to NULL, so a missing key or NULL column would otherwise slip through.
ALTER TABLE public.message_source_refs
    DROP CONSTRAINT message_source_refs_source_shape_check,
    DROP CONSTRAINT message_source_refs_snapshot_shape_check,
    DROP CONSTRAINT message_source_refs_locator_range_check;

ALTER TABLE public.message_source_refs
    ADD CONSTRAINT message_source_refs_source_shape_check CHECK (COALESCE(
        jsonb_typeof(locator) = 'object'
        AND COALESCE(locator ->> 'kind', '') <> ''
        AND (
            (
                source_kind IN ('pdf_document', 'text_document')
                AND document_id IS NOT NULL
                AND source_project_id IS NOT NULL
                AND canonical_url IS NULL
                AND source_message_id IS NULL
                AND (
                    (tool_call_id IS NOT NULL AND encounter_kind IN ('document_search', 'document_read'))
                    OR (tool_call_id IS NULL AND encounter_kind = 'document_selection')
                )
                AND COALESCE(metadata ->> 'document_name', '') <> ''
            )
            OR (
                source_kind = 'user_pasted_text'
                AND document_id IS NULL
                AND parse_snapshot_id IS NULL
                AND canonical_url IS NULL
                AND source_message_id IS NOT NULL
                AND tool_call_id IS NULL
                AND encounter_kind = 'user_pasted_text'
            )
            OR (
                source_kind IN ('web_search_result', 'news_search_result')
                AND document_id IS NULL
                AND parse_snapshot_id IS NULL
                AND source_message_id IS NULL
                AND canonical_url ~ '^https?://[^[:space:]#]+$'
                AND tool_call_id IS NOT NULL
                AND COALESCE(metadata ->> 'title', '') <> ''
                AND metadata -> 'discovery_snippet' = 'true'::jsonb
                AND (
                    (source_kind = 'web_search_result' AND encounter_kind = 'web_search')
                    OR (source_kind = 'news_search_result' AND encounter_kind = 'news_search')
                )
            )
            OR (
                source_kind IN ('web_page', 'web_pdf')
                AND document_id IS NULL
                AND parse_snapshot_id IS NULL
                AND source_message_id IS NULL
                AND canonical_url ~ '^https?://[^[:space:]#]+$'
                AND tool_call_id IS NOT NULL
                AND encounter_kind = 'web_read'
                AND metadata -> 'discovery_snippet' IS DISTINCT FROM 'true'::jsonb
            )
        ),
        false
    ));
