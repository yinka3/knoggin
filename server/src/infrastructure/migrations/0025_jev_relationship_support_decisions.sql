-- When forgetting leaves a relationship whose remaining messages the model
-- says no longer show it, JEV may keep it. Every JEV verdict is kept here so
-- its record can be checked before it is trusted with more. No message text
-- is stored, only the verdict and what was done.
CREATE TABLE public.project_jev_relationship_support_decisions (
    decision_id bigserial PRIMARY KEY,
    project_id text NOT NULL REFERENCES public.projects(project_id) ON DELETE CASCADE,
    user_name text NOT NULL,
    observation_id bigint NOT NULL,
    relationship_id text NOT NULL,
    model_supported boolean NOT NULL,
    jev_choice text NOT NULL,
    jev_confidence double precision NOT NULL,
    jev_probabilities jsonb NOT NULL,
    kept boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_jev_relationship_support_decisions_choice_check
        CHECK (jev_choice IN ('shown', 'not_shown', 'insufficient_evidence')),
    CONSTRAINT project_jev_relationship_support_decisions_probabilities_check
        CHECK (jsonb_typeof(jev_probabilities) = 'object')
);
CREATE INDEX project_jev_relationship_support_decisions_project_idx
    ON public.project_jev_relationship_support_decisions (project_id, created_at);
