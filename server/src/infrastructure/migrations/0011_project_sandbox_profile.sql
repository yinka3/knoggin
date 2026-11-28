-- The sandbox profile (image) this project's commands run in. NULL uses
-- developer_settings.workspace_commands.default_profile.
ALTER TABLE public.projects ADD COLUMN sandbox_profile text;
ALTER TABLE public.projects
    ADD CONSTRAINT projects_sandbox_profile_check
    CHECK (sandbox_profile IS NULL OR sandbox_profile IN ('minimal', 'full', 'cpp', 'go'));
