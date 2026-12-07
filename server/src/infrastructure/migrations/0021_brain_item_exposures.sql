-- Which Brain items an agent was shown while answering which user message.
--
-- The brain stage reads these to judge an item by what followed: a user who
-- pushed back on an answer counts against the items shown for it. Forgetting
-- the message forgets the exposure.
CREATE TABLE public.brain_item_exposures (
    item_id uuid NOT NULL,
    project_id text NOT NULL,
    user_message_id bigint NOT NULL,
    judged boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT brain_item_exposures_pkey PRIMARY KEY (item_id, project_id, user_message_id),
    CONSTRAINT brain_item_exposures_item_fkey FOREIGN KEY (item_id)
        REFERENCES public.brain_items(item_id) ON DELETE CASCADE,
    CONSTRAINT brain_item_exposures_project_fkey FOREIGN KEY (project_id)
        REFERENCES public.projects(project_id) ON DELETE CASCADE
);
CREATE INDEX brain_item_exposures_message_idx
    ON public.brain_item_exposures USING btree (project_id, user_message_id);
