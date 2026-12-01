-- A saved link promoted from a source an answer used records that source, so
-- the bookmark can say which answer found it. Links the user saves directly
-- have none. Forgetting the answer's messages removes the source and clears
-- this column; the bookmark itself stays, because the user chose to keep it.
ALTER TABLE public.saved_web_links
    ADD COLUMN source_ref_id uuid,
    ADD CONSTRAINT saved_web_links_source_ref_fkey FOREIGN KEY (source_ref_id)
        REFERENCES public.message_source_refs(source_ref_id) ON DELETE SET NULL;
CREATE INDEX saved_web_links_source_ref_idx
    ON public.saved_web_links USING btree (source_ref_id)
    WHERE source_ref_id IS NOT NULL;
