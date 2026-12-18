-- What answers in one project cited, kept so salience can count it.
--
-- Salience is project memory: what one project is focused on now. Scores are
-- never stored. They are read from the user's messages, the project's current
-- Context, and these rows (see core/project/salience.py). Each row names the
-- message whose answer cited something and either the cited message or the
-- cited entity. Forgetting either message deletes the row, so a forgotten
-- message stops counting at once. The rows go with the project and survive a
-- Brain wipe.
CREATE TABLE public.project_salience_citations (
    citation_id bigserial PRIMARY KEY,
    project_id text NOT NULL
        REFERENCES public.projects(project_id) ON DELETE CASCADE,
    agent_run_id text NOT NULL,
    question_message_id bigint NOT NULL
        REFERENCES public.messages(message_id) ON DELETE CASCADE,
    cited_message_id bigint
        REFERENCES public.messages(message_id) ON DELETE CASCADE,
    entity_id bigint
        REFERENCES public.entities(entity_id) ON DELETE CASCADE,
    cited_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_salience_citations_target_check
        CHECK ((cited_message_id IS NULL) <> (entity_id IS NULL))
);
CREATE UNIQUE INDEX project_salience_citations_message_once
    ON public.project_salience_citations (agent_run_id, cited_message_id)
    WHERE cited_message_id IS NOT NULL;
CREATE UNIQUE INDEX project_salience_citations_entity_once
    ON public.project_salience_citations (agent_run_id, entity_id)
    WHERE entity_id IS NOT NULL;
CREATE INDEX project_salience_citations_recent_idx
    ON public.project_salience_citations (project_id, cited_at);
CREATE INDEX project_salience_citations_question_idx
    ON public.project_salience_citations (question_message_id);
CREATE INDEX project_salience_citations_cited_idx
    ON public.project_salience_citations (cited_message_id)
    WHERE cited_message_id IS NOT NULL;
