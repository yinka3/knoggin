-- How deep a project's runs go when the user sets no mode and their words
-- ask for none: saved when the user confirms a "from now on" ask. NULL is the
-- usual run.
ALTER TABLE public.projects
    ADD COLUMN default_run_depth text
        CONSTRAINT projects_default_run_depth_check
        CHECK (default_run_depth IN ('quick', 'standard', 'research', 'deep_research'));
