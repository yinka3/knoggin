-- Workspace files and command output become sources an answer can cite.
--
-- A workspace file the agent reads (read_project_file) or finds
-- (grep_project_files) is recorded as a document ref when the file is in the
-- document catalog; files the catalog leaves out, such as credentials, get no
-- ref. Output of a workspace or approved command is a new kind,
-- command_output: a point-in-time capture with no document or URL behind it.
--
-- As in 0013, the shape check is wrapped in COALESCE so a NULL fails it.
ALTER TABLE public.message_source_refs
    DROP CONSTRAINT message_source_refs_encounter_check,
    DROP CONSTRAINT message_source_refs_kind_check,
    DROP CONSTRAINT message_source_refs_source_shape_check;

ALTER TABLE public.message_source_refs
    ADD CONSTRAINT message_source_refs_encounter_check CHECK (encounter_kind = ANY (ARRAY[
        'document_search', 'document_read', 'document_selection', 'user_pasted_text',
        'web_search', 'news_search', 'web_read', 'file_read', 'file_search', 'command_run'
    ])),
    ADD CONSTRAINT message_source_refs_kind_check CHECK (source_kind = ANY (ARRAY[
        'pdf_document', 'text_document', 'user_pasted_text', 'web_search_result',
        'news_search_result', 'web_page', 'web_pdf', 'command_output'
    ])),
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
                    (tool_call_id IS NOT NULL AND encounter_kind IN (
                        'document_search', 'document_read', 'file_read', 'file_search'
                    ))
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
            OR (
                source_kind = 'command_output'
                AND document_id IS NULL
                AND parse_snapshot_id IS NULL
                AND source_project_id IS NULL
                AND canonical_url IS NULL
                AND source_message_id IS NULL
                AND tool_call_id IS NOT NULL
                AND encounter_kind = 'command_run'
                AND COALESCE(metadata ->> 'command', '') <> ''
                AND jsonb_typeof(metadata -> 'network') = 'boolean'
            )
        ),
        false
    ));
