-- Things an agent said it would do, follow up on, or check, in one project.
--
-- Open loops are project memory, not part of an agent's Brain: they are
-- commitments made inside a project and fire there. They are deleted with
-- the project, survive a Brain wipe, and are forgotten with the message the
-- run that opened them answered.
--
-- A loop fires at the start of a run when it is due, when the question
-- mentions one of its terms, or, for at_next_session loops, in the first run
-- of a later chat. A due or next-chat loop fires once per chat until closed.
CREATE TABLE public.project_open_loops (
    loop_id uuid NOT NULL,
    project_id text NOT NULL,
    user_name text NOT NULL,
    agent_id text,
    kind text NOT NULL,
    statement text NOT NULL,
    due_at timestamp with time zone,
    mention_terms text[] DEFAULT '{}'::text[] NOT NULL,
    at_next_session boolean DEFAULT false NOT NULL,
    status text DEFAULT 'open'::text NOT NULL,
    close_note text,
    source_session_id text NOT NULL,
    source_message_id bigint,
    last_surfaced_session_id text,
    last_surfaced_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone,
    closed_at timestamp with time zone,
    CONSTRAINT project_open_loops_pkey PRIMARY KEY (loop_id),
    CONSTRAINT project_open_loops_project_fkey FOREIGN KEY (project_id)
        REFERENCES public.projects(project_id) ON DELETE CASCADE,
    CONSTRAINT project_open_loops_agent_fkey FOREIGN KEY (agent_id)
        REFERENCES public.agents(agent_id) ON DELETE SET NULL,
    CONSTRAINT project_open_loops_kind_check CHECK (
        kind = ANY (ARRAY['commitment', 'follow_up', 'hypothesis'])
    ),
    CONSTRAINT project_open_loops_status_check CHECK (
        status = ANY (ARRAY['open', 'done', 'dropped'])
    ),
    CONSTRAINT project_open_loops_statement_check CHECK (
        length(btrim(statement)) BETWEEN 1 AND 500
    ),
    CONSTRAINT project_open_loops_trigger_check CHECK (
        due_at IS NOT NULL OR at_next_session OR cardinality(mention_terms) > 0
    ),
    CONSTRAINT project_open_loops_closed_check CHECK (
        (status = 'open') = (closed_at IS NULL)
    )
);
CREATE INDEX project_open_loops_open_idx
    ON public.project_open_loops USING btree (project_id, status);
CREATE INDEX project_open_loops_source_idx
    ON public.project_open_loops USING btree (project_id, source_message_id)
    WHERE source_message_id IS NOT NULL;
