-- Editing a message forgets the exchange it replaces, so its memory is
-- cleaned up like any forget. Such a record has origin 'edit'; erasure skips
-- it, so the earlier wording is kept.
ALTER TABLE public.project_forget_records
    DROP CONSTRAINT project_forget_records_origin_check;
ALTER TABLE public.project_forget_records
    ADD CONSTRAINT project_forget_records_origin_check
    CHECK (origin = ANY (ARRAY['conversation'::text, 'user'::text, 'edit'::text]));
