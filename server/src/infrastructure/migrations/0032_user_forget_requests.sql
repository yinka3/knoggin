-- A user can forget from the app or the API, not only by asking in a chat.
-- Such a request has no request message, so it is keyed by its own id; a
-- request made in conversation stays keyed by the messages that asked.
ALTER TABLE public.project_forget_records
    ADD COLUMN origin text NOT NULL DEFAULT 'conversation'
        CONSTRAINT project_forget_records_origin_check
        CHECK (origin IN ('conversation', 'user'));

ALTER TABLE public.project_forget_records
    DROP CONSTRAINT project_forget_records_request_message_ids_check;
ALTER TABLE public.project_forget_records
    ADD CONSTRAINT project_forget_records_request_message_ids_check
    CHECK ((origin = 'conversation') = (cardinality(request_message_ids) > 0));

ALTER TABLE public.project_forget_records
    DROP CONSTRAINT project_forget_records_project_id_request_message_ids_key;
CREATE UNIQUE INDEX project_forget_records_request_key
    ON public.project_forget_records (project_id, request_message_ids)
    WHERE origin = 'conversation';

-- The semantic job looks for unfinished cleanup on every run.
CREATE INDEX project_forget_records_pending_idx
    ON public.project_forget_records (project_id)
    WHERE cleanup_completed_at IS NULL;
