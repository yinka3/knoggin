-- Semantic windows whose Brain consolidation pass has run, so a retried or
-- repeated finalization never applies the same window's lessons twice. The
-- pass is best effort: a window whose pass failed is not retried, and memory
-- building never waits on it.
CREATE TABLE public.brain_window_passes (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT brain_window_passes_pkey PRIMARY KEY (window_id),
    CONSTRAINT brain_window_passes_project_fkey FOREIGN KEY (project_id)
        REFERENCES public.projects(project_id) ON DELETE CASCADE
);
