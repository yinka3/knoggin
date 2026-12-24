-- Agent runs recorded for offline replay.
--
-- A capture holds what a run was given (question, conversation, Context,
-- working memory, settings), each step's model settings and output, and
-- every tool call with its exact result, so every prompt of the run can be
-- built again from it. The row is written when the run starts, so its start
-- is a database time a forget can compare: erasing a forget removes every
-- capture that could have read the project and started before the forget's
-- cleanup finished, since its tool results may quote the forgotten messages
-- or text drawn from them.
CREATE TABLE public.agent_run_captures (
    run_id text PRIMARY KEY,
    user_name text NOT NULL,
    project_id text NOT NULL REFERENCES public.projects(project_id) ON DELETE CASCADE,
    session_id text NOT NULL REFERENCES public.sessions(session_id) ON DELETE CASCADE,
    -- Every project whose memory the run could read, its own included.
    readable_project_ids text[] NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    status text DEFAULT 'running' NOT NULL,
    inputs jsonb NOT NULL,
    outcome jsonb,
    -- Some tool results were recorded without their bodies (size limit).
    truncated boolean DEFAULT false NOT NULL,
    capture_version integer DEFAULT 1 NOT NULL,
    CONSTRAINT agent_run_captures_status_check CHECK (
        status = ANY (ARRAY['running', 'answered', 'clarification', 'failed', 'stopped'])
    ),
    CONSTRAINT agent_run_captures_readable_check CHECK (project_id = ANY (readable_project_ids))
);

CREATE INDEX agent_run_captures_project_idx
    ON public.agent_run_captures USING btree (project_id, started_at DESC);
CREATE INDEX agent_run_captures_readable_idx
    ON public.agent_run_captures USING gin (readable_project_ids);

CREATE TABLE public.agent_run_capture_events (
    run_id text NOT NULL REFERENCES public.agent_run_captures(run_id) ON DELETE CASCADE,
    sequence integer NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (run_id, sequence),
    CONSTRAINT agent_run_capture_events_kind_check CHECK (
        kind = ANY (ARRAY['briefing', 'step', 'step_output', 'tool_result', 'tool_skipped'])
    )
);
