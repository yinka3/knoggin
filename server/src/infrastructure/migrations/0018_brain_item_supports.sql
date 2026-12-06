-- What each learned Brain item was learned from, so corrections reach it.
--
-- A support names one piece of project evidence: for now the user message of
-- the run that taught or confirmed the item. When that message is edited,
-- the item goes stale (it stops being used until new evidence confirms it);
-- when it is forgotten, or its project deleted, the support goes, and an
-- item left with no support is deleted, as the graph forgets.
--
-- Track record items count outcomes across many runs and have no supports;
-- forgetting one conversation does not undo what a tool's results were worth.
CREATE TABLE public.brain_item_supports (
    item_id uuid NOT NULL,
    support_kind text NOT NULL,
    ref_id text NOT NULL,
    project_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT brain_item_supports_pkey PRIMARY KEY (item_id, support_kind, ref_id),
    CONSTRAINT brain_item_supports_item_fkey FOREIGN KEY (item_id)
        REFERENCES public.brain_items(item_id) ON DELETE CASCADE,
    CONSTRAINT brain_item_supports_project_fkey FOREIGN KEY (project_id)
        REFERENCES public.projects(project_id) ON DELETE CASCADE,
    CONSTRAINT brain_item_supports_kind_check CHECK (support_kind = ANY (ARRAY[
        'message', 'context_block', 'episode', 'observation', 'correction'
    ])),
    CONSTRAINT brain_item_supports_ref_check CHECK (length(btrim(ref_id)) > 0)
);
CREATE INDEX brain_item_supports_ref_idx
    ON public.brain_item_supports USING btree (project_id, support_kind, ref_id);
