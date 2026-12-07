-- Past questions an agent answered, with the question type it gave each, so
-- a new question's type can be guessed from its nearest neighbours before the
-- run starts. Working memory uses the guess to show the tool that best served
-- that kind of question.
--
-- Rows are compared only under the embedding configuration that made them, so
-- a model change starts collecting afresh instead of mixing vector spaces.
-- Each agent keeps its newest few hundred; forgetting the question's message
-- forgets the row, and the agent's or project's deletion removes it.
CREATE TABLE public.brain_question_examples (
    example_id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_name text NOT NULL,
    agent_id text NOT NULL,
    project_id text NOT NULL,
    user_message_id bigint,
    question_type text NOT NULL,
    embedding public.vector(768) NOT NULL,
    embedding_fingerprint text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT brain_question_examples_pkey PRIMARY KEY (example_id),
    CONSTRAINT brain_question_examples_agent_fkey FOREIGN KEY (agent_id)
        REFERENCES public.agents(agent_id) ON DELETE CASCADE,
    CONSTRAINT brain_question_examples_project_fkey FOREIGN KEY (project_id)
        REFERENCES public.projects(project_id) ON DELETE CASCADE,
    CONSTRAINT brain_question_examples_type_check CHECK (question_type = ANY (ARRAY[
        'past_conversations', 'project_files', 'people_and_things', 'web', 'advice', 'other'
    ]))
);
CREATE INDEX brain_question_examples_agent_idx ON public.brain_question_examples
    USING btree (user_name, agent_id, embedding_fingerprint, created_at DESC);
CREATE INDEX brain_question_examples_message_idx ON public.brain_question_examples
    USING btree (project_id, user_message_id) WHERE user_message_id IS NOT NULL;
