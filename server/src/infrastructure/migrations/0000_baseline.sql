-- The whole schema, squashed from the migrations before it on 2026-12-28.
-- Put schema changes in the next numbered file (0001_...), not here.
-- This is a pg_dump snapshot: functions first, then tables, their defaults,
-- keys, indexes, triggers and foreign keys.

CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;
CREATE SCHEMA IF NOT EXISTS public;

-- ============================================================================
-- Functions
-- ============================================================================
CREATE FUNCTION public.brain_items_clear_stale_embedding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.payload IS DISTINCT FROM OLD.payload
       AND NEW.embedding IS NOT DISTINCT FROM OLD.embedding THEN
        NEW.embedding := NULL;
        NEW.embedding_fingerprint := NULL;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.enforce_message_entity_ref_scope() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    message_user_name TEXT;
    message_project_id TEXT;
BEGIN
    SELECT user_name, project_id
    INTO message_user_name, message_project_id
    FROM public.messages
    WHERE message_id = NEW.message_id;
    IF NOT FOUND OR NOT EXISTS (
        SELECT 1
        FROM public.entities entity
        WHERE entity.entity_id = NEW.entity_id
          AND entity.user_name = message_user_name
          AND (
              entity.entity_id = 1
              OR EXISTS (
                  SELECT 1
                  FROM public.project_entity_contexts context
                  WHERE context.entity_id = entity.entity_id
                    AND context.project_id = message_project_id
              )
          )
    ) THEN
        RAISE EXCEPTION
            'message entity reference must use an entity visible to its message scope'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.enforce_relationship_scope() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM public.entities entity
        WHERE entity.entity_id = NEW.entity_a_id
          AND entity.user_name = NEW.user_name
          AND (
              entity.entity_id = 1
              OR EXISTS (
                  SELECT 1
                  FROM public.project_entity_contexts context
                  WHERE context.entity_id = entity.entity_id
                    AND context.project_id = NEW.project_id
              )
          )
    ) OR NOT EXISTS (
        SELECT 1
        FROM public.entities entity
        WHERE entity.entity_id = NEW.entity_b_id
          AND entity.user_name = NEW.user_name
          AND (
              entity.entity_id = 1
              OR EXISTS (
                  SELECT 1
                  FROM public.project_entity_contexts context
                  WHERE context.entity_id = entity.entity_id
                    AND context.project_id = NEW.project_id
              )
          )
    ) THEN
        RAISE EXCEPTION
            'relationship endpoints must belong to the relationship user and project scope'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.reject_entity_identity_mutation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.user_name IS DISTINCT FROM OLD.user_name THEN
        RAISE EXCEPTION 'Entity user ownership is immutable';
    END IF;
    IF NEW.canonical_name IS DISTINCT FROM OLD.canonical_name
       AND current_setting('knoggin.project_deletion_name_cleanup', true)
           IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'Entity canonical_name is immutable';
    END IF;
    NEW.updated_at_ms := floor(extract(epoch FROM clock_timestamp()) * 1000)::BIGINT;
    RETURN NEW;
END;
$$;

SET default_tablespace = '';

SET default_table_access_method = heap;

-- ============================================================================
-- Tables and their sequences
-- ============================================================================
CREATE TABLE public.aac_discussions (
    discussion_id text NOT NULL,
    user_name text NOT NULL,
    topic text NOT NULL,
    status text DEFAULT 'active'::text NOT NULL,
    end_reason text,
    token_budget bigint NOT NULL,
    tokens_used bigint DEFAULT 0 NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    ended_at timestamp with time zone,
    CONSTRAINT aac_discussions_end_reason_check CHECK (((end_reason IS NULL) OR (end_reason = ANY (ARRAY['completed'::text, 'token_budget'::text, 'user_stopped'::text, 'no_participants'::text, 'shutdown'::text, 'failed'::text, 'startup_recovery'::text, 'interrupted'::text])))),
    CONSTRAINT aac_discussions_status_check CHECK ((status = ANY (ARRAY['active'::text, 'completed'::text, 'stopped'::text, 'interrupted'::text, 'failed'::text]))),
    CONSTRAINT aac_discussions_token_budget_check CHECK ((token_budget >= 0)),
    CONSTRAINT aac_discussions_tokens_used_check CHECK ((tokens_used >= 0))
);

CREATE TABLE public.aac_insight_votes (
    insight_id text NOT NULL,
    voter_agent_id text NOT NULL,
    vote text NOT NULL,
    reason text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT aac_insight_votes_reason_check CHECK ((length(TRIM(BOTH FROM reason)) > 0)),
    CONSTRAINT aac_insight_votes_vote_check CHECK ((vote = ANY (ARRAY['up'::text, 'down'::text])))
);

CREATE TABLE public.aac_insights (
    insight_id text NOT NULL,
    user_name text NOT NULL,
    discussion_id text,
    author_agent_id text NOT NULL,
    visibility text DEFAULT 'shared'::text NOT NULL,
    content text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT aac_insights_visibility_check CHECK ((visibility = ANY (ARRAY['shared'::text, 'private'::text])))
);

CREATE TABLE public.aac_timeline (
    timeline_id text NOT NULL,
    event_sequence bigint NOT NULL,
    discussion_id text NOT NULL,
    kind text NOT NULL,
    agent_id text,
    content text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT aac_timeline_kind_check CHECK ((kind = ANY (ARRAY['agent_message'::text, 'system_event'::text])))
);

ALTER TABLE public.aac_timeline ALTER COLUMN event_sequence ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.aac_timeline_event_sequence_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE public.agent_brain_snapshots (
    agent_id text NOT NULL,
    revision integer NOT NULL,
    user_name text NOT NULL,
    content text NOT NULL,
    edited_by text DEFAULT 'agent'::text NOT NULL,
    change_type text DEFAULT 'initial_seed'::text NOT NULL,
    changed_section text,
    change_summary text DEFAULT 'Initial Brain'::text NOT NULL,
    restored_from_revision integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agent_brain_snapshots_revision_check CHECK ((revision >= 1))
);

CREATE TABLE public.agent_run_capture_events (
    run_id text NOT NULL,
    sequence integer NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    CONSTRAINT agent_run_capture_events_kind_check CHECK ((kind = ANY (ARRAY['briefing'::text, 'step'::text, 'step_output'::text, 'tool_result'::text, 'tool_skipped'::text])))
);

CREATE TABLE public.agent_run_captures (
    run_id text NOT NULL,
    user_name text NOT NULL,
    project_id text NOT NULL,
    session_id text NOT NULL,
    readable_project_ids text[] NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    status text DEFAULT 'running'::text NOT NULL,
    inputs jsonb NOT NULL,
    outcome jsonb,
    truncated boolean DEFAULT false NOT NULL,
    capture_version integer DEFAULT 1 NOT NULL,
    CONSTRAINT agent_run_captures_readable_check CHECK ((project_id = ANY (readable_project_ids))),
    CONSTRAINT agent_run_captures_status_check CHECK ((status = ANY (ARRAY['running'::text, 'answered'::text, 'clarification'::text, 'failed'::text, 'stopped'::text])))
);

CREATE TABLE public.agent_tool_audits (
    audit_id uuid NOT NULL,
    user_name text NOT NULL,
    agent_id text NOT NULL,
    project_id text,
    session_id text NOT NULL,
    run_id text NOT NULL,
    tool_name text NOT NULL,
    capability text NOT NULL,
    arguments jsonb DEFAULT '{}'::jsonb NOT NULL,
    result jsonb,
    status text NOT NULL,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT agent_tool_audits_capability_check CHECK ((capability = ANY (ARRAY['reversible_write'::text, 'configuration_write'::text, 'identity_write'::text]))),
    CONSTRAINT agent_tool_audits_status_check CHECK ((status = ANY (ARRAY['started'::text, 'succeeded'::text, 'rejected'::text, 'failed'::text, 'handed_off'::text])))
);

CREATE TABLE public.agents (
    agent_id text NOT NULL,
    user_name text NOT NULL,
    name text NOT NULL,
    persona text,
    brain text,
    model text,
    temperature double precision,
    enabled_tools jsonb,
    is_default boolean DEFAULT false NOT NULL,
    aac_enabled boolean DEFAULT false NOT NULL,
    spawned_by text,
    brain_revision integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    last_turn_at timestamp with time zone,
    CONSTRAINT agents_brain_revision_check CHECK ((brain_revision >= 1))
);

CREATE TABLE public.background_work (
    work_id text NOT NULL,
    user_name text NOT NULL,
    kind text NOT NULL,
    project_id text NOT NULL,
    session_id text NOT NULL,
    state text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT background_work_kind_check CHECK ((kind = ANY (ARRAY['background_task'::text, 'folder_notice'::text, 'tool_handoff'::text])))
);

CREATE TABLE public.brain_item_exposures (
    item_id uuid NOT NULL,
    project_id text NOT NULL,
    user_message_id bigint NOT NULL,
    judged boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    used boolean DEFAULT false NOT NULL
);

CREATE TABLE public.brain_item_supports (
    item_id uuid NOT NULL,
    support_kind text NOT NULL,
    ref_id text NOT NULL,
    project_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT brain_item_supports_kind_check CHECK ((support_kind = ANY (ARRAY['message'::text, 'context_block'::text, 'episode'::text, 'observation'::text, 'correction'::text]))),
    CONSTRAINT brain_item_supports_ref_check CHECK ((length(btrim(ref_id)) > 0))
);

CREATE TABLE public.brain_items (
    item_id uuid NOT NULL,
    user_name text NOT NULL,
    agent_id text NOT NULL,
    layer text NOT NULL,
    item_key text NOT NULL,
    status text DEFAULT 'candidate'::text NOT NULL,
    payload jsonb NOT NULL,
    learned_in text[] DEFAULT '{}'::text[] NOT NULL,
    strength real DEFAULT 0 NOT NULL,
    uses integer DEFAULT 0 NOT NULL,
    successes integer DEFAULT 0 NOT NULL,
    failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    last_confirmed_at timestamp with time zone,
    expires_at timestamp with time zone,
    embedding public.vector(768),
    embedding_fingerprint text,
    CONSTRAINT brain_items_counts_check CHECK (((uses >= 0) AND (successes >= 0) AND (failures >= 0))),
    CONSTRAINT brain_items_key_check CHECK (((length(btrim(item_key)) >= 1) AND (length(btrim(item_key)) <= 300))),
    CONSTRAINT brain_items_layer_check CHECK ((layer = ANY (ARRAY['vocabulary'::text, 'track_record'::text, 'user_model'::text]))),
    CONSTRAINT brain_items_payload_check CHECK ((jsonb_typeof(payload) = 'object'::text)),
    CONSTRAINT brain_items_status_check CHECK ((status = ANY (ARRAY['candidate'::text, 'active'::text, 'suspended'::text, 'retired'::text]))),
    CONSTRAINT brain_items_strength_check CHECK (((strength >= (0)::double precision) AND (strength <= (1)::double precision)))
);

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
    CONSTRAINT brain_question_examples_type_check CHECK ((question_type = ANY (ARRAY['past_conversations'::text, 'project_files'::text, 'people_and_things'::text, 'web'::text, 'advice'::text, 'other'::text])))
);

CREATE TABLE public.brain_window_passes (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.document_chunks (
    chunk_id uuid NOT NULL,
    document_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    chunk_index integer NOT NULL,
    content text NOT NULL,
    relative_path text NOT NULL,
    embedding public.vector(768) NOT NULL,
    language text,
    chunk_kind text DEFAULT 'text'::text NOT NULL,
    symbol_name text,
    page_number integer,
    start_line integer,
    end_line integer,
    start_row integer,
    end_row integer,
    section_path text[],
    start_paragraph integer,
    end_paragraph integer,
    layout_region jsonb,
    search_vector tsvector GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, ((((((content || ' '::text) || relative_path) || ' '::text) || COALESCE(symbol_name, ''::text)) || ' '::text) || COALESCE(language, ''::text)))) STORED,
    CONSTRAINT document_chunks_index_check CHECK ((chunk_index >= 0)),
    CONSTRAINT document_chunks_layout_region_check CHECK (((layout_region IS NULL) OR (jsonb_typeof(layout_region) = 'object'::text))),
    CONSTRAINT document_chunks_line_range_check CHECK ((((start_line IS NULL) AND (end_line IS NULL)) OR ((start_line >= 1) AND (end_line >= start_line)))),
    CONSTRAINT document_chunks_page_number_check CHECK (((page_number IS NULL) OR (page_number >= 1))),
    CONSTRAINT document_chunks_paragraph_range_check CHECK ((((start_paragraph IS NULL) AND (end_paragraph IS NULL)) OR ((start_paragraph >= 1) AND (end_paragraph >= start_paragraph)))),
    CONSTRAINT document_chunks_row_range_check CHECK ((((start_row IS NULL) AND (end_row IS NULL)) OR ((start_row >= 1) AND (end_row >= start_row))))
);

CREATE TABLE public.document_parse_snapshots (
    snapshot_id uuid NOT NULL,
    document_id uuid NOT NULL,
    source_content_hash text NOT NULL,
    parser_name text NOT NULL,
    parser_version text NOT NULL,
    parser_fingerprint text NOT NULL,
    snapshot jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT document_parse_snapshots_hash_check CHECK ((source_content_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT document_parse_snapshots_parser_check CHECK (((btrim(parser_name) <> ''::text) AND (btrim(parser_version) <> ''::text) AND (parser_fingerprint ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT document_parse_snapshots_payload_check CHECK ((jsonb_typeof(snapshot) = 'object'::text))
);

CREATE TABLE public.embedding_configuration (
    singleton boolean DEFAULT true NOT NULL,
    fingerprint text NOT NULL,
    CONSTRAINT embedding_configuration_singleton_check CHECK (singleton)
);

CREATE TABLE public.entities (
    entity_id bigint NOT NULL,
    user_name text NOT NULL,
    canonical_name text NOT NULL,
    status text DEFAULT 'active'::text NOT NULL,
    redirect_entity_id bigint,
    created_at_ms bigint DEFAULT (floor((EXTRACT(epoch FROM clock_timestamp()) * (1000)::numeric)))::bigint NOT NULL,
    updated_at_ms bigint DEFAULT (floor((EXTRACT(epoch FROM clock_timestamp()) * (1000)::numeric)))::bigint NOT NULL,
    CONSTRAINT entities_canonical_name_nonblank_check CHECK ((btrim(canonical_name) <> ''::text)),
    CONSTRAINT entities_id_positive_check CHECK ((entity_id > 0)),
    CONSTRAINT entities_redirect_status_check CHECK (((status = 'redirected'::text) = (redirect_entity_id IS NOT NULL))),
    CONSTRAINT entities_status_check CHECK ((status = ANY (ARRAY['active'::text, 'redirected'::text, 'retired'::text])))
);

CREATE TABLE public.entity_aliases (
    entity_id bigint NOT NULL,
    alias text NOT NULL
);

CREATE TABLE public.entity_duplicate_checks (
    user_name text NOT NULL,
    entity_a_id bigint NOT NULL,
    entity_b_id bigint NOT NULL,
    state_hash text NOT NULL,
    verdict text NOT NULL,
    advice jsonb DEFAULT '{}'::jsonb NOT NULL,
    checked_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.entity_global_merge_audits (
    merge_id text NOT NULL,
    user_name text NOT NULL,
    survivor_entity_id bigint NOT NULL,
    retired_entity_id bigint NOT NULL,
    plan jsonb NOT NULL,
    affected_project_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    status text DEFAULT 'executed'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    failure_reason text,
    CONSTRAINT entity_global_merge_audits_affected_project_ids_check CHECK ((jsonb_typeof(affected_project_ids) = 'array'::text)),
    CONSTRAINT entity_global_merge_audits_distinct_entities CHECK ((survivor_entity_id <> retired_entity_id)),
    CONSTRAINT entity_global_merge_audits_plan_check CHECK ((jsonb_typeof(plan) = 'object'::text)),
    CONSTRAINT entity_global_merge_audits_status_check CHECK ((status = ANY (ARRAY['executing'::text, 'executed'::text, 'rolled_back'::text, 'failed'::text])))
);

CREATE TABLE public.entity_global_merge_mutations (
    mutation_id bigint NOT NULL,
    merge_id text NOT NULL,
    object_kind text NOT NULL,
    object_key text NOT NULL,
    before_value jsonb,
    after_value jsonb,
    inverse_status text DEFAULT 'safe'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT entity_global_merge_mutations_inverse_status_check CHECK ((inverse_status = ANY (ARRAY['safe'::text, 'conflict'::text, 'applied'::text])))
);

CREATE SEQUENCE public.entity_global_merge_mutations_mutation_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.entity_global_merge_mutations_mutation_id_seq OWNED BY public.entity_global_merge_mutations.mutation_id;

CREATE SEQUENCE public.entity_id_seq
    START WITH 2
    INCREMENT BY 1
    MINVALUE 2
    NO MAXVALUE
    CACHE 1;

CREATE TABLE public.entity_name_supports (
    entity_id bigint NOT NULL,
    name text NOT NULL,
    project_id text,
    source_kind text NOT NULL,
    source_key text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT entity_name_supports_name_check CHECK ((btrim(name) <> ''::text)),
    CONSTRAINT entity_name_supports_source_shape_check CHECK ((((source_kind = 'project'::text) AND (project_id IS NOT NULL) AND (source_key = project_id)) OR ((source_kind = 'user'::text) AND (project_id IS NULL) AND (btrim(source_key) <> ''::text))))
);

CREATE TABLE public.episode_entities (
    episode_id text NOT NULL,
    project_id text NOT NULL,
    entity_id bigint NOT NULL,
    occurrence_provenance_complete boolean DEFAULT false NOT NULL,
    source_message_count integer DEFAULT 0 NOT NULL,
    first_seen_at timestamp with time zone,
    last_seen_at timestamp with time zone,
    CONSTRAINT episode_entities_source_message_count_check CHECK ((source_message_count >= 0))
);

CREATE TABLE public.episode_entity_occurrences (
    episode_id text NOT NULL,
    project_id text NOT NULL,
    window_id uuid NOT NULL,
    pass_number integer NOT NULL,
    occurrence_index integer NOT NULL,
    message_id bigint NOT NULL,
    resolved_entity_id bigint NOT NULL,
    corrected_entity_id bigint,
    human_correction_review_id text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.episode_events (
    episode_id text NOT NULL,
    project_id text NOT NULL,
    ordinal integer NOT NULL,
    what text NOT NULL,
    kind text NOT NULL,
    start_date date,
    end_date date,
    "precision" text NOT NULL,
    date_text text,
    source_message_ids bigint[] NOT NULL,
    CONSTRAINT episode_events_range_check CHECK (((start_date IS NULL) OR (end_date IS NULL) OR (end_date >= start_date))),
    CONSTRAINT episode_events_sources_check CHECK ((cardinality(source_message_ids) > 0))
);

CREATE TABLE public.episode_messages (
    episode_id text NOT NULL,
    project_id text NOT NULL,
    session_id text NOT NULL,
    message_id bigint NOT NULL,
    message_position integer NOT NULL,
    attached_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT episode_messages_message_position_check CHECK ((message_position >= 0))
);

CREATE TABLE public.episode_relationships (
    episode_id text NOT NULL,
    project_id text NOT NULL,
    relationship_id text NOT NULL,
    source_message_count integer DEFAULT 0 NOT NULL,
    CONSTRAINT episode_relationships_source_message_count_check CHECK ((source_message_count >= 0))
);

CREATE TABLE public.episodes (
    episode_id text NOT NULL,
    project_id text NOT NULL,
    summary text NOT NULL,
    new_developments jsonb DEFAULT '[]'::jsonb NOT NULL,
    updates jsonb DEFAULT '[]'::jsonb NOT NULL,
    unresolved jsonb DEFAULT '[]'::jsonb NOT NULL,
    source_message_count integer DEFAULT 0 NOT NULL,
    first_message_at timestamp with time zone,
    last_message_at timestamp with time zone,
    embedding public.vector(768),
    generator_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    user_modified boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    search_tsvector tsvector GENERATED ALWAYS AS (to_tsvector('english'::regconfig, ((((((summary || ' '::text) || (new_developments)::text) || ' '::text) || (updates)::text) || ' '::text) || (unresolved)::text))) STORED,
    CONSTRAINT episodes_source_message_count_check CHECK ((source_message_count >= 0))
);

CREATE TABLE public.exchange_embeddings (
    project_id text NOT NULL,
    session_id text NOT NULL,
    user_message_id bigint NOT NULL,
    embedding public.vector(768) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.llm_budget_reservations (
    reservation_id uuid NOT NULL,
    reset_key text NOT NULL,
    reserved_usd double precision NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    status text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    recorded_at timestamp with time zone,
    CONSTRAINT llm_budget_reservations_status_check CHECK ((status = ANY (ARRAY['active'::text, 'recorded'::text, 'expired'::text])))
);

CREATE TABLE public.llm_budget_windows (
    reset_key text NOT NULL,
    spent_usd double precision DEFAULT 0 NOT NULL,
    reserved_usd double precision DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.maintenance_frontiers (
    user_name text NOT NULL,
    project_id text NOT NULL,
    frontier_message_id bigint DEFAULT 0 NOT NULL,
    frontier_timestamp_ms bigint,
    frontier_token text NOT NULL,
    captured_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT maintenance_frontiers_frontier_message_id_check CHECK ((frontier_message_id >= 0))
);

CREATE TABLE public.maintenance_reinterpretation_audits (
    audit_id uuid NOT NULL,
    user_name text NOT NULL,
    project_id text NOT NULL,
    observation_ids jsonb NOT NULL,
    changes jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT maintenance_reinterpretation_audits_changes_check CHECK ((jsonb_typeof(changes) = 'array'::text)),
    CONSTRAINT maintenance_reinterpretation_audits_observation_ids_check CHECK ((jsonb_typeof(observation_ids) = 'array'::text))
);

CREATE TABLE public.maintenance_review_checkpoints (
    user_name text NOT NULL,
    project_id text NOT NULL,
    last_reviewed_observation_id bigint DEFAULT 0 NOT NULL,
    last_completed_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT maintenance_review_checkpoin_last_reviewed_observation_id_check CHECK ((last_reviewed_observation_id >= 0))
);

CREATE TABLE public.maintenance_review_events (
    event_id bigint NOT NULL,
    review_id text NOT NULL,
    status text NOT NULL,
    actor text NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT maintenance_review_events_status_check CHECK ((status = ANY (ARRAY['open'::text, 'applied'::text, 'dismissed'::text, 'stale'::text])))
);

CREATE SEQUENCE public.maintenance_review_events_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.maintenance_review_events_event_id_seq OWNED BY public.maintenance_review_events.event_id;

CREATE TABLE public.maintenance_review_evidence (
    review_id text NOT NULL,
    evidence_kind text NOT NULL,
    evidence_id text NOT NULL,
    observation_id bigint,
    snapshot jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE public.maintenance_review_resolutions (
    review_id text NOT NULL,
    resolution_kind text NOT NULL,
    resolution_note text,
    resolved_by text NOT NULL,
    resolved_at timestamp with time zone NOT NULL,
    CONSTRAINT maintenance_review_resolutions_kind_check CHECK ((resolution_kind = ANY (ARRAY['confirmed_conflict'::text, 'normal_temporal_change'::text, 'not_a_conflict'::text, 'insufficient_evidence'::text, 'custom'::text]))),
    CONSTRAINT maintenance_review_resolutions_resolved_by_nonblank_check CHECK ((btrim(resolved_by) <> ''::text))
);

CREATE TABLE public.maintenance_reviews (
    review_id text NOT NULL,
    user_name text NOT NULL,
    scope text NOT NULL,
    project_id text,
    kind text NOT NULL,
    dedupe_key text,
    evidence_refs jsonb DEFAULT '[]'::jsonb NOT NULL,
    evidence_snapshot jsonb DEFAULT '{}'::jsonb NOT NULL,
    reasoning text NOT NULL,
    proposed_plan jsonb NOT NULL,
    expected_state jsonb DEFAULT '{}'::jsonb NOT NULL,
    status text DEFAULT 'open'::text NOT NULL,
    signature text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    CONSTRAINT maintenance_reviews_evidence_refs_check CHECK ((jsonb_typeof(evidence_refs) = 'array'::text)),
    CONSTRAINT maintenance_reviews_evidence_snapshot_check CHECK ((jsonb_typeof(evidence_snapshot) = 'object'::text)),
    CONSTRAINT maintenance_reviews_expected_state_check CHECK ((jsonb_typeof(expected_state) = 'object'::text)),
    CONSTRAINT maintenance_reviews_project_scope_fk CHECK (((scope = 'user-global'::text) OR (project_id IS NOT NULL))),
    CONSTRAINT maintenance_reviews_proposed_plan_check CHECK ((jsonb_typeof(proposed_plan) = 'object'::text)),
    CONSTRAINT maintenance_reviews_reasoning_check CHECK ((btrim(reasoning) <> ''::text)),
    CONSTRAINT maintenance_reviews_scope_check CHECK ((scope = ANY (ARRAY['project'::text, 'user-global'::text]))),
    CONSTRAINT maintenance_reviews_status_check CHECK ((status = ANY (ARRAY['open'::text, 'applied'::text, 'dismissed'::text, 'stale'::text])))
);

CREATE TABLE public.message_entity_occurrences (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    pass_number integer NOT NULL,
    occurrence_index integer NOT NULL,
    message_id bigint NOT NULL,
    resolved_entity_id bigint NOT NULL,
    mention_text text NOT NULL,
    identity_decision_key text,
    corrected_entity_id bigint,
    human_correction_review_id text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT message_entity_occurrences_mention_check CHECK ((btrim(mention_text) <> ''::text))
);

CREATE TABLE public.message_entity_refs (
    message_id bigint NOT NULL,
    entity_id bigint NOT NULL,
    occurrence_provenance_complete boolean DEFAULT false NOT NULL
);

CREATE SEQUENCE public.message_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE TABLE public.message_revisions (
    user_name text NOT NULL,
    session_id text NOT NULL,
    project_id text NOT NULL,
    message_id bigint NOT NULL,
    revision integer NOT NULL,
    content text NOT NULL,
    created_at_ms bigint NOT NULL
);

CREATE TABLE public.message_source_refs (
    source_ref_id uuid NOT NULL,
    project_id text NOT NULL,
    session_id text NOT NULL,
    message_id bigint NOT NULL,
    source_kind text NOT NULL,
    document_id uuid,
    parse_snapshot_id uuid,
    source_project_id text,
    canonical_url text,
    source_message_id bigint,
    content_hash text NOT NULL,
    locator jsonb NOT NULL,
    excerpt text NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    encounter_kind text NOT NULL,
    agent_run_id text NOT NULL,
    tool_call_id text,
    result_position integer NOT NULL,
    idempotency_key text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    cited boolean DEFAULT false NOT NULL,
    CONSTRAINT message_source_refs_encounter_check CHECK ((encounter_kind = ANY (ARRAY['document_search'::text, 'document_read'::text, 'document_selection'::text, 'user_pasted_text'::text, 'web_search'::text, 'news_search'::text, 'web_read'::text, 'file_read'::text, 'file_search'::text, 'command_run'::text]))),
    CONSTRAINT message_source_refs_excerpt_check CHECK ((length(btrim(excerpt)) > 0)),
    CONSTRAINT message_source_refs_hash_check CHECK ((content_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT message_source_refs_kind_check CHECK ((source_kind = ANY (ARRAY['pdf_document'::text, 'text_document'::text, 'user_pasted_text'::text, 'web_search_result'::text, 'news_search_result'::text, 'web_page'::text, 'web_pdf'::text, 'command_output'::text]))),
    CONSTRAINT message_source_refs_position_check CHECK ((result_position >= 0)),
    CONSTRAINT message_source_refs_source_project_shape_check CHECK ((((source_kind = ANY (ARRAY['pdf_document'::text, 'text_document'::text])) AND (source_project_id IS NOT NULL)) OR ((source_kind <> ALL (ARRAY['pdf_document'::text, 'text_document'::text])) AND (source_project_id IS NULL)))),
    CONSTRAINT message_source_refs_source_shape_check CHECK (COALESCE(((jsonb_typeof(locator) = 'object'::text) AND (COALESCE((locator ->> 'kind'::text), ''::text) <> ''::text) AND (((source_kind = ANY (ARRAY['pdf_document'::text, 'text_document'::text])) AND (document_id IS NOT NULL) AND (source_project_id IS NOT NULL) AND (canonical_url IS NULL) AND (source_message_id IS NULL) AND (((tool_call_id IS NOT NULL) AND (encounter_kind = ANY (ARRAY['document_search'::text, 'document_read'::text, 'file_read'::text, 'file_search'::text]))) OR ((tool_call_id IS NULL) AND (encounter_kind = 'document_selection'::text))) AND (COALESCE((metadata ->> 'document_name'::text), ''::text) <> ''::text)) OR ((source_kind = 'user_pasted_text'::text) AND (document_id IS NULL) AND (parse_snapshot_id IS NULL) AND (canonical_url IS NULL) AND (source_message_id IS NOT NULL) AND (tool_call_id IS NULL) AND (encounter_kind = 'user_pasted_text'::text)) OR ((source_kind = ANY (ARRAY['web_search_result'::text, 'news_search_result'::text])) AND (document_id IS NULL) AND (parse_snapshot_id IS NULL) AND (source_message_id IS NULL) AND (canonical_url ~ '^https?://[^[:space:]#]+$'::text) AND (tool_call_id IS NOT NULL) AND (COALESCE((metadata ->> 'title'::text), ''::text) <> ''::text) AND ((metadata -> 'discovery_snippet'::text) = 'true'::jsonb) AND (((source_kind = 'web_search_result'::text) AND (encounter_kind = 'web_search'::text)) OR ((source_kind = 'news_search_result'::text) AND (encounter_kind = 'news_search'::text)))) OR ((source_kind = ANY (ARRAY['web_page'::text, 'web_pdf'::text])) AND (document_id IS NULL) AND (parse_snapshot_id IS NULL) AND (source_message_id IS NULL) AND (canonical_url ~ '^https?://[^[:space:]#]+$'::text) AND (tool_call_id IS NOT NULL) AND (encounter_kind = 'web_read'::text) AND ((metadata -> 'discovery_snippet'::text) IS DISTINCT FROM 'true'::jsonb)) OR ((source_kind = 'command_output'::text) AND (document_id IS NULL) AND (parse_snapshot_id IS NULL) AND (source_project_id IS NULL) AND (canonical_url IS NULL) AND (source_message_id IS NULL) AND (tool_call_id IS NOT NULL) AND (encounter_kind = 'command_run'::text) AND (COALESCE((metadata ->> 'command'::text), ''::text) <> ''::text) AND (jsonb_typeof((metadata -> 'network'::text)) = 'boolean'::text)))), false))
);

CREATE TABLE public.messages (
    user_name text NOT NULL,
    session_id text NOT NULL,
    message_id bigint NOT NULL,
    project_id text NOT NULL,
    role text NOT NULL,
    content text NOT NULL,
    search_tsvector tsvector GENERATED ALWAYS AS (to_tsvector('english'::regconfig, content)) STORED,
    user_msg_id bigint,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    acceptance_key text,
    timestamp_ms bigint,
    lifecycle_state text DEFAULT 'sealed'::text NOT NULL,
    editable_until_ms bigint,
    sealed_at_ms bigint,
    selected_revision integer DEFAULT 1 NOT NULL,
    replaces_message_id bigint,
    superseded_at_ms bigint,
    exchange_state text DEFAULT 'open'::text NOT NULL,
    exchange_outcome text,
    exchange_closed_at_ms bigint,
    forgotten_at timestamp with time zone,
    CONSTRAINT messages_exchange_state_check CHECK ((exchange_state = ANY (ARRAY['open'::text, 'closed'::text]))),
    CONSTRAINT messages_exchange_user_shape_check CHECK ((((role = 'user'::text) AND (((exchange_state = 'open'::text) AND (exchange_outcome IS NULL) AND (exchange_closed_at_ms IS NULL)) OR ((exchange_state = 'closed'::text) AND (exchange_outcome = ANY (ARRAY['assistant_final'::text, 'clarification'::text, 'failed'::text, 'cancelled'::text, 'user_only'::text])) AND (exchange_closed_at_ms IS NOT NULL) AND (exchange_closed_at_ms >= 0)))) OR ((role = 'assistant'::text) AND (((exchange_state = 'open'::text) AND (exchange_outcome IS NULL) AND (exchange_closed_at_ms IS NULL)) OR ((exchange_state = 'closed'::text) AND (exchange_outcome = 'assistant_only'::text) AND (user_msg_id IS NULL) AND (exchange_closed_at_ms IS NOT NULL) AND (exchange_closed_at_ms >= 0)))))),
    CONSTRAINT messages_id_positive_check CHECK ((message_id > 0)),
    CONSTRAINT messages_lifecycle_state_check CHECK ((lifecycle_state = ANY (ARRAY['editable'::text, 'sealed'::text, 'superseded'::text, 'forgotten'::text])))
);

CREATE TABLE public.project_artifact_revisions (
    artifact_id uuid NOT NULL,
    revision integer NOT NULL,
    schema_version integer NOT NULL,
    kind text NOT NULL,
    title text NOT NULL,
    status text NOT NULL,
    blocks jsonb NOT NULL,
    markdown text NOT NULL,
    content_hash text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_artifact_revisions_blocks_check CHECK (((jsonb_typeof(blocks) = 'array'::text) AND (jsonb_array_length(blocks) > 0))),
    CONSTRAINT project_artifact_revisions_hash_check CHECK ((content_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT project_artifact_revisions_kind_check CHECK ((kind = ANY (ARRAY['general'::text, 'research_brief'::text, 'research_report'::text]))),
    CONSTRAINT project_artifact_revisions_markdown_check CHECK (((length(btrim(markdown)) > 0) AND (length(markdown) <= 100000))),
    CONSTRAINT project_artifact_revisions_revision_check CHECK (((revision >= 1) AND (schema_version >= 1))),
    CONSTRAINT project_artifact_revisions_status_check CHECK ((status = ANY (ARRAY['complete'::text, 'incomplete'::text])))
);

CREATE TABLE public.project_artifacts (
    artifact_id uuid NOT NULL,
    user_name text NOT NULL,
    project_id text NOT NULL,
    session_id text NOT NULL,
    originating_message_id bigint NOT NULL,
    kind text NOT NULL,
    title text NOT NULL,
    status text DEFAULT 'complete'::text NOT NULL,
    current_revision integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_artifacts_kind_check CHECK ((kind = ANY (ARRAY['general'::text, 'research_brief'::text, 'research_report'::text]))),
    CONSTRAINT project_artifacts_revision_check CHECK ((current_revision >= 1)),
    CONSTRAINT project_artifacts_status_check CHECK ((status = ANY (ARRAY['complete'::text, 'incomplete'::text]))),
    CONSTRAINT project_artifacts_title_check CHECK (((length(btrim(title)) > 0) AND (length(title) <= 200)))
);

CREATE TABLE public.project_context_block_supports (
    block_id uuid NOT NULL,
    project_id text NOT NULL,
    message_id bigint NOT NULL,
    session_id text NOT NULL,
    source_ref_id uuid,
    support_kind text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_context_block_supports_kind_check CHECK ((support_kind = ANY (ARRAY['user_message'::text, 'assistant_message'::text, 'assistant_source'::text]))),
    CONSTRAINT project_context_block_supports_source_shape_check CHECK ((((support_kind = 'assistant_source'::text) AND (source_ref_id IS NOT NULL)) OR ((support_kind <> 'assistant_source'::text) AND (source_ref_id IS NULL))))
);

CREATE TABLE public.project_context_blocks (
    block_id uuid NOT NULL,
    project_id text NOT NULL,
    section_key text NOT NULL,
    markdown text NOT NULL,
    content_hash text NOT NULL,
    assertion_kind text NOT NULL,
    supersedes_block_id uuid,
    source_time_ms bigint,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_context_blocks_assertion_kind_check CHECK ((assertion_kind = ANY (ARRAY['user_asserted'::text, 'source_grounded'::text, 'agent_derived'::text, 'human_asserted'::text]))),
    CONSTRAINT project_context_blocks_content_hash_check CHECK ((content_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT project_context_blocks_markdown_check CHECK (((length(btrim(markdown)) > 0) AND (length(markdown) <= 50000))),
    CONSTRAINT project_context_blocks_section_key_check CHECK ((section_key ~ '^[a-z][a-z0-9_]{0,39}$'::text)),
    CONSTRAINT project_context_blocks_source_time_check CHECK (((source_time_ms IS NULL) OR (source_time_ms >= 0)))
);

CREATE TABLE public.project_context_revision_blocks (
    revision_id uuid NOT NULL,
    project_id text NOT NULL,
    block_id uuid NOT NULL,
    ordinal integer NOT NULL,
    CONSTRAINT project_context_revision_blocks_ordinal_check CHECK ((ordinal >= 0))
);

CREATE TABLE public.project_context_revision_impact_blocks (
    revision_id uuid NOT NULL,
    project_id text NOT NULL,
    block_id uuid NOT NULL
);

CREATE TABLE public.project_context_revisions (
    revision_id uuid NOT NULL,
    project_id text NOT NULL,
    revision_number integer NOT NULL,
    parent_revision_id uuid,
    window_id uuid,
    origin text NOT NULL,
    domain_version integer NOT NULL,
    edit_summary text DEFAULT ''::text NOT NULL,
    content_hash text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    maintained boolean DEFAULT false NOT NULL,
    CONSTRAINT project_context_revisions_content_hash_check CHECK ((content_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT project_context_revisions_domain_version_check CHECK ((domain_version >= 0)),
    CONSTRAINT project_context_revisions_edit_summary_check CHECK ((length(edit_summary) <= 2000)),
    CONSTRAINT project_context_revisions_origin_check CHECK ((origin = ANY (ARRAY['conversation'::text, 'human_edit'::text]))),
    CONSTRAINT project_context_revisions_revision_number_check CHECK ((revision_number >= 1))
);

CREATE TABLE public.project_contexts (
    project_id text NOT NULL,
    user_name text NOT NULL,
    current_revision_id uuid,
    projection_revision_id uuid,
    projection_hash text,
    projection_pending_revision_id uuid,
    projection_pending_hash text,
    projection_failure_code text,
    projection_failure_summary text,
    projection_failure_at timestamp with time zone,
    projection_synced_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_contexts_projection_failure_shape_check CHECK (((projection_failure_code IS NULL) = (projection_failure_summary IS NULL))),
    CONSTRAINT project_contexts_projection_hash_check CHECK (((projection_hash IS NULL) OR (projection_hash ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT project_contexts_projection_pending_hash_check CHECK (((projection_pending_hash IS NULL) OR (projection_pending_hash ~ '^[0-9a-f]{64}$'::text)))
);

CREATE TABLE public.project_document_scan_settings (
    project_id text NOT NULL,
    settings jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.project_documents (
    document_id uuid NOT NULL,
    project_id text NOT NULL,
    original_name text NOT NULL,
    relative_path text NOT NULL,
    extension text DEFAULT ''::text NOT NULL,
    size_bytes bigint NOT NULL,
    content_hash text NOT NULL,
    extraction_mode text DEFAULT 'standard'::text NOT NULL,
    extraction_strategy text DEFAULT 'auto'::text NOT NULL,
    scan_managed boolean DEFAULT false NOT NULL,
    current_snapshot_id uuid,
    status text DEFAULT 'queued'::text NOT NULL,
    index_attempt_count integer DEFAULT 0 NOT NULL,
    next_index_retry_at timestamp with time zone,
    last_index_failure_kind text,
    deleted_at timestamp with time zone,
    indexed_at timestamp with time zone,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    derived_from_web boolean DEFAULT false NOT NULL,
    unreadable_since timestamp with time zone,
    CONSTRAINT project_documents_extraction_mode_check CHECK ((extraction_mode = ANY (ARRAY['standard'::text, 'ocr'::text]))),
    CONSTRAINT project_documents_extraction_strategy_check CHECK ((extraction_strategy = ANY (ARRAY['auto'::text, 'full'::text, 'bounded'::text]))),
    CONSTRAINT project_documents_index_attempt_count_check CHECK ((index_attempt_count >= 0)),
    CONSTRAINT project_documents_index_failure_kind_check CHECK (((last_index_failure_kind IS NULL) OR (last_index_failure_kind = ANY (ARRAY['transient_dependency'::text, 'invalid_content'::text])))),
    CONSTRAINT project_documents_relative_path_size_check CHECK (((octet_length(relative_path) >= 1) AND (octet_length(relative_path) <= 2048))),
    CONSTRAINT project_documents_size_check CHECK ((size_bytes >= 0)),
    CONSTRAINT project_documents_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'indexing'::text, 'indexed'::text, 'skipped'::text, 'failed'::text, 'deleted'::text])))
);

CREATE TABLE public.project_entity_contexts (
    project_id text NOT NULL,
    entity_id bigint NOT NULL,
    user_name text NOT NULL,
    entity_type text NOT NULL,
    topic text DEFAULT 'General'::text NOT NULL,
    human_correction_review_id text,
    last_mentioned_ms bigint,
    created_at_ms bigint DEFAULT (floor((EXTRACT(epoch FROM clock_timestamp()) * (1000)::numeric)))::bigint NOT NULL,
    updated_at_ms bigint DEFAULT (floor((EXTRACT(epoch FROM clock_timestamp()) * (1000)::numeric)))::bigint NOT NULL,
    CONSTRAINT project_entity_contexts_topic_nonblank_check CHECK ((btrim(topic) <> ''::text)),
    CONSTRAINT project_entity_contexts_type_nonblank_check CHECK ((btrim(entity_type) <> ''::text))
);

CREATE TABLE public.project_file_cleanup_tasks (
    project_id text NOT NULL,
    user_name text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_file_cleanup_tasks_project_id_check CHECK ((btrim(project_id) <> ''::text)),
    CONSTRAINT project_file_cleanup_tasks_user_name_check CHECK ((btrim(user_name) <> ''::text))
);

CREATE TABLE public.project_forget_records (
    forget_id uuid NOT NULL,
    project_id text NOT NULL,
    user_name text NOT NULL,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    request_message_ids bigint[] NOT NULL,
    "values" text[] NOT NULL,
    block_ids uuid[] DEFAULT '{}'::uuid[] NOT NULL,
    message_ids bigint[] DEFAULT '{}'::bigint[] NOT NULL,
    episode_ids text[] DEFAULT '{}'::text[] NOT NULL,
    rewritten_episode_ids text[] DEFAULT '{}'::text[] NOT NULL,
    deleted_entity_ids bigint[] DEFAULT '{}'::bigint[] NOT NULL,
    deleted_names text[] DEFAULT '{}'::text[] NOT NULL,
    cleanup_completed_at timestamp with time zone,
    origin text DEFAULT 'conversation'::text NOT NULL,
    CONSTRAINT project_forget_records_origin_check CHECK ((origin = ANY (ARRAY['conversation'::text, 'user'::text]))),
    CONSTRAINT project_forget_records_request_message_ids_check CHECK (((origin = 'conversation'::text) = (cardinality(request_message_ids) > 0)))
);

CREATE TABLE public.project_jev_classification_decisions (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    pass_number integer NOT NULL,
    occurrence_key text NOT NULL,
    decision jsonb NOT NULL,
    entity_id bigint NOT NULL,
    entity_type text NOT NULL,
    baseline_topic text NOT NULL,
    suggested_topic text,
    accepted_topic text,
    aggregation_status text NOT NULL,
    operational_topic text NOT NULL,
    option_set_truncated boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_jev_classification_decisions_json_check CHECK ((jsonb_typeof(decision) = 'object'::text)),
    CONSTRAINT project_jev_classification_decisions_pass_check CHECK (((pass_number >= 1) AND (pass_number <= 2))),
    CONSTRAINT project_jev_classification_decisions_status_check CHECK ((aggregation_status = ANY (ARRAY['consistent_proposal'::text, 'conflicting_proposals'::text, 'no_proposal'::text])))
);

CREATE TABLE public.project_jev_identity_decisions (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    pass_number integer NOT NULL,
    occurrence_key text NOT NULL,
    decision jsonb NOT NULL,
    baseline_entity_id bigint,
    suggested_entity_id bigint,
    accepted_entity_id bigint,
    eligible_candidate_count integer NOT NULL,
    offered_candidate_count integer NOT NULL,
    candidate_set_truncated boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_jev_identity_decisions_counts_check CHECK (((eligible_candidate_count >= offered_candidate_count) AND (offered_candidate_count >= 1))),
    CONSTRAINT project_jev_identity_decisions_json_check CHECK ((jsonb_typeof(decision) = 'object'::text)),
    CONSTRAINT project_jev_identity_decisions_pass_check CHECK (((pass_number >= 1) AND (pass_number <= 2)))
);

CREATE TABLE public.project_jev_relationship_support_decisions (
    decision_id bigint NOT NULL,
    project_id text NOT NULL,
    user_name text NOT NULL,
    observation_id bigint NOT NULL,
    relationship_id text NOT NULL,
    model_supported boolean NOT NULL,
    jev_choice text NOT NULL,
    jev_confidence double precision NOT NULL,
    jev_probabilities jsonb NOT NULL,
    kept boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_jev_relationship_support_decisions_choice_check CHECK ((jev_choice = ANY (ARRAY['shown'::text, 'not_shown'::text, 'insufficient_evidence'::text]))),
    CONSTRAINT project_jev_relationship_support_decisions_probabilities_check CHECK ((jsonb_typeof(jev_probabilities) = 'object'::text))
);

CREATE SEQUENCE public.project_jev_relationship_support_decisions_decision_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.project_jev_relationship_support_decisions_decision_id_seq OWNED BY public.project_jev_relationship_support_decisions.decision_id;

CREATE TABLE public.project_notebooks (
    notebook_id uuid NOT NULL,
    project_id text NOT NULL,
    user_name text NOT NULL,
    title text NOT NULL,
    view text NOT NULL,
    entries jsonb DEFAULT '[]'::jsonb NOT NULL,
    board_state jsonb DEFAULT '{"questions": []}'::jsonb NOT NULL,
    revision integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_notebooks_board_state_check CHECK ((jsonb_typeof(board_state) = 'object'::text)),
    CONSTRAINT project_notebooks_entries_check CHECK (((jsonb_typeof(entries) = 'array'::text) AND (jsonb_array_length(entries) <= 100))),
    CONSTRAINT project_notebooks_revision_check CHECK ((revision >= 1)),
    CONSTRAINT project_notebooks_title_check CHECK (((length(btrim(title)) > 0) AND (length(title) <= 200))),
    CONSTRAINT project_notebooks_view_check CHECK ((view = ANY (ARRAY['source_desk'::text, 'timeline'::text, 'evidence_board'::text])))
);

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
    CONSTRAINT project_open_loops_closed_check CHECK (((status = 'open'::text) = (closed_at IS NULL))),
    CONSTRAINT project_open_loops_kind_check CHECK ((kind = ANY (ARRAY['commitment'::text, 'follow_up'::text, 'hypothesis'::text]))),
    CONSTRAINT project_open_loops_statement_check CHECK (((length(btrim(statement)) >= 1) AND (length(btrim(statement)) <= 500))),
    CONSTRAINT project_open_loops_status_check CHECK ((status = ANY (ARRAY['open'::text, 'done'::text, 'dropped'::text]))),
    CONSTRAINT project_open_loops_trigger_check CHECK (((due_at IS NOT NULL) OR at_next_session OR (cardinality(mention_terms) > 0)))
);

CREATE TABLE public.project_read_scopes (
    user_name text NOT NULL,
    project_id text NOT NULL,
    readable_project_id text NOT NULL,
    CONSTRAINT project_read_scopes_check CHECK ((project_id <> readable_project_id))
);

CREATE TABLE public.project_salience_citations (
    citation_id bigint NOT NULL,
    project_id text NOT NULL,
    agent_run_id text NOT NULL,
    question_message_id bigint NOT NULL,
    cited_message_id bigint,
    entity_id bigint,
    cited_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_salience_citations_target_check CHECK (((cited_message_id IS NULL) <> (entity_id IS NULL)))
);

CREATE SEQUENCE public.project_salience_citations_citation_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.project_salience_citations_citation_id_seq OWNED BY public.project_salience_citations.citation_id;

CREATE TABLE public.project_semantic_window_episodes (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    episode_id text NOT NULL,
    ordinal integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT project_semantic_window_episodes_ordinal_check CHECK ((ordinal >= 0))
);

CREATE TABLE public.project_semantic_window_messages (
    window_id uuid NOT NULL,
    project_id text NOT NULL,
    message_id bigint NOT NULL,
    session_id text NOT NULL,
    exchange_user_message_id bigint NOT NULL,
    role text NOT NULL,
    ordinal integer NOT NULL,
    CONSTRAINT project_semantic_window_messages_exchange_message_check CHECK ((exchange_user_message_id > 0)),
    CONSTRAINT project_semantic_window_messages_ordinal_check CHECK ((ordinal >= 0)),
    CONSTRAINT project_semantic_window_messages_role_check CHECK ((role = ANY (ARRAY['user'::text, 'assistant'::text])))
);

CREATE TABLE public.project_semantic_windows (
    window_id uuid NOT NULL,
    user_name text NOT NULL,
    project_id text NOT NULL,
    origin text DEFAULT 'conversation'::text NOT NULL,
    stage text DEFAULT 'claimed'::text NOT NULL,
    domain_version integer NOT NULL,
    policy_snapshot jsonb NOT NULL,
    source_token_count bigint DEFAULT 0 NOT NULL,
    token_estimator text NOT NULL,
    token_estimator_version text NOT NULL,
    overfill_tokens bigint DEFAULT 0 NOT NULL,
    overfill_ratio double precision DEFAULT 0 NOT NULL,
    episode_result_recorded boolean DEFAULT false NOT NULL,
    context_revision_id uuid,
    attempt_count integer DEFAULT 0 NOT NULL,
    last_failure_stage text,
    last_failure_code text,
    last_failure_at_ms bigint,
    last_error_summary text,
    next_retry_at_ms bigint,
    claimed_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT project_semantic_windows_attempt_count_check CHECK ((attempt_count >= 0)),
    CONSTRAINT project_semantic_windows_domain_version_check CHECK ((domain_version >= 0)),
    CONSTRAINT project_semantic_windows_failure_shape_check CHECK ((((last_failure_stage IS NULL) AND (last_failure_code IS NULL) AND (last_failure_at_ms IS NULL) AND (last_error_summary IS NULL)) OR ((last_failure_stage IS NOT NULL) AND (last_failure_code IS NOT NULL) AND (last_failure_at_ms IS NOT NULL) AND (last_error_summary IS NOT NULL)))),
    CONSTRAINT project_semantic_windows_origin_check CHECK ((origin = ANY (ARRAY['conversation'::text, 'human_edit'::text]))),
    CONSTRAINT project_semantic_windows_overfill_check CHECK (((overfill_tokens >= 0) AND (overfill_ratio >= (0)::double precision))),
    CONSTRAINT project_semantic_windows_policy_snapshot_check CHECK ((jsonb_typeof(policy_snapshot) = 'object'::text)),
    CONSTRAINT project_semantic_windows_source_token_count_check CHECK ((source_token_count >= 0)),
    CONSTRAINT project_semantic_windows_stage_check CHECK ((stage = ANY (ARRAY['claimed'::text, 'context_committed'::text, 'knowledge_committed'::text, 'completed'::text]))),
    CONSTRAINT project_semantic_windows_terminal_shape_check CHECK ((((stage = 'completed'::text) AND (completed_at IS NOT NULL)) OR ((stage <> 'completed'::text) AND (completed_at IS NULL)))),
    CONSTRAINT project_semantic_windows_token_estimator_check CHECK (((btrim(token_estimator) <> ''::text) AND (btrim(token_estimator_version) <> ''::text)))
);

CREATE TABLE public.projects (
    project_id text NOT NULL,
    user_name text NOT NULL,
    name text NOT NULL,
    description text,
    status text DEFAULT 'active'::text NOT NULL,
    domain_config jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    archived_at timestamp with time zone,
    deleted_at timestamp with time zone,
    last_activity_at timestamp with time zone,
    workspaces jsonb DEFAULT '{}'::jsonb NOT NULL,
    connections text[] DEFAULT '{}'::text[] NOT NULL,
    sandbox_profile text,
    default_run_depth text,
    CONSTRAINT projects_default_run_depth_check CHECK ((default_run_depth = ANY (ARRAY['quick'::text, 'standard'::text, 'research'::text, 'deep_research'::text]))),
    CONSTRAINT projects_domain_config_check CHECK ((jsonb_typeof(domain_config) = 'object'::text)),
    CONSTRAINT projects_sandbox_profile_check CHECK (((sandbox_profile IS NULL) OR (sandbox_profile = ANY (ARRAY['minimal'::text, 'full'::text, 'cpp'::text, 'go'::text])))),
    CONSTRAINT projects_status_check CHECK ((status = ANY (ARRAY['active'::text, 'archived'::text, 'deleted'::text]))),
    CONSTRAINT projects_workspaces_object_check CHECK ((jsonb_typeof(workspaces) = 'object'::text))
);

CREATE TABLE public.relationship_observation_messages (
    observation_id bigint NOT NULL,
    project_id text NOT NULL,
    message_id bigint NOT NULL
);

CREATE TABLE public.relationship_observations (
    observation_id bigint NOT NULL,
    relationship_id text,
    project_id text NOT NULL,
    user_name text NOT NULL,
    semantic_window_id uuid NOT NULL,
    source_entity_id bigint NOT NULL,
    target_entity_id bigint NOT NULL,
    observed_relationship_label text NOT NULL,
    support_key text NOT NULL,
    interpretation_source text DEFAULT 'observed'::text NOT NULL,
    context text,
    observed_at_ms bigint NOT NULL,
    retired_at timestamp with time zone,
    retired_reason text,
    CONSTRAINT relationship_observations_distinct_entities CHECK ((source_entity_id <> target_entity_id)),
    CONSTRAINT relationship_observations_interpretation_source_check CHECK ((interpretation_source = ANY (ARRAY['observed'::text, 'domain'::text, 'review'::text]))),
    CONSTRAINT relationship_observations_observed_relationship_label_check CHECK ((btrim(observed_relationship_label) <> ''::text)),
    CONSTRAINT relationship_observations_retirement_shape_check CHECK ((((retired_at IS NULL) AND (retired_reason IS NULL)) OR ((retired_at IS NOT NULL) AND (btrim(retired_reason) <> ''::text)))),
    CONSTRAINT relationship_observations_support_key_check CHECK ((support_key ~ '^[0-9a-f]{32}$'::text))
);

CREATE SEQUENCE public.relationship_observations_observation_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.relationship_observations_observation_id_seq OWNED BY public.relationship_observations.observation_id;

CREATE TABLE public.relationships (
    relationship_id text NOT NULL,
    user_name text NOT NULL,
    project_id text NOT NULL,
    entity_a_id bigint NOT NULL,
    entity_b_id bigint NOT NULL,
    relationship_type text NOT NULL,
    "symmetric" boolean DEFAULT false NOT NULL,
    CONSTRAINT relationships_distinct_entities CHECK ((entity_a_id <> entity_b_id)),
    CONSTRAINT relationships_identity_matches_fields CHECK ((relationship_id = format('%s:%s:%s:%s'::text, project_id,
CASE
    WHEN "symmetric" THEN LEAST(entity_a_id, entity_b_id)
    ELSE entity_a_id
END,
CASE
    WHEN "symmetric" THEN GREATEST(entity_a_id, entity_b_id)
    ELSE entity_b_id
END, lower(regexp_replace(btrim(relationship_type), '\s+'::text, ' '::text, 'g'::text))))),
    CONSTRAINT relationships_relationship_type_check CHECK ((btrim(relationship_type) <> ''::text))
);

CREATE TABLE public.saved_web_links (
    link_id uuid NOT NULL,
    project_id text NOT NULL,
    url text NOT NULL,
    title text,
    summary text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    source_ref_id uuid,
    CONSTRAINT saved_web_links_url_check CHECK ((url ~* '^https?://[^[:space:]]+$'::text))
);

CREATE TABLE public.sessions (
    session_id text NOT NULL,
    user_name text NOT NULL,
    project_id text NOT NULL,
    model text,
    agent_id text,
    enabled_tools jsonb,
    document_focus jsonb,
    status text DEFAULT 'open'::text NOT NULL,
    semantic_participation_enabled boolean DEFAULT true NOT NULL,
    semantic_participation_after_message_id bigint DEFAULT 0 NOT NULL,
    chat_summary text,
    chat_summary_through_message_id bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_active_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT sessions_semantic_participation_after_message_id_check CHECK ((semantic_participation_after_message_id >= 0)),
    CONSTRAINT sessions_status_check CHECK ((status = ANY (ARRAY['open'::text, 'deleted'::text])))
);

CREATE TABLE public.web_page_cache (
    project_id text NOT NULL,
    final_url text NOT NULL,
    content_hash text NOT NULL,
    requested_urls text[] DEFAULT '{}'::text[] NOT NULL,
    kind text NOT NULL,
    title text,
    html_canonical_url text,
    page_text text,
    pdf_pages jsonb,
    size_bytes integer NOT NULL,
    fetched_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    CONSTRAINT web_page_cache_expiry_check CHECK ((expires_at > fetched_at)),
    CONSTRAINT web_page_cache_hash_check CHECK ((content_hash ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT web_page_cache_kind_check CHECK (COALESCE((((kind = 'page'::text) AND (page_text IS NOT NULL) AND (pdf_pages IS NULL)) OR ((kind = 'pdf'::text) AND (pdf_pages IS NOT NULL) AND (jsonb_typeof(pdf_pages) = 'array'::text) AND (page_text IS NULL))), false)),
    CONSTRAINT web_page_cache_size_check CHECK ((size_bytes >= 0)),
    CONSTRAINT web_page_cache_url_check CHECK ((final_url ~ '^https?://[^[:space:]#]+$'::text))
);

-- ============================================================================
-- Column defaults
-- ============================================================================
ALTER TABLE ONLY public.entity_global_merge_mutations ALTER COLUMN mutation_id SET DEFAULT nextval('public.entity_global_merge_mutations_mutation_id_seq'::regclass);

ALTER TABLE ONLY public.maintenance_review_events ALTER COLUMN event_id SET DEFAULT nextval('public.maintenance_review_events_event_id_seq'::regclass);

ALTER TABLE ONLY public.project_jev_relationship_support_decisions ALTER COLUMN decision_id SET DEFAULT nextval('public.project_jev_relationship_support_decisions_decision_id_seq'::regclass);

ALTER TABLE ONLY public.project_salience_citations ALTER COLUMN citation_id SET DEFAULT nextval('public.project_salience_citations_citation_id_seq'::regclass);

ALTER TABLE ONLY public.relationship_observations ALTER COLUMN observation_id SET DEFAULT nextval('public.relationship_observations_observation_id_seq'::regclass);

-- ============================================================================
-- Keys and checks
-- ============================================================================
ALTER TABLE ONLY public.aac_discussions
    ADD CONSTRAINT aac_discussions_pkey PRIMARY KEY (discussion_id);

ALTER TABLE ONLY public.aac_insight_votes
    ADD CONSTRAINT aac_insight_votes_pkey PRIMARY KEY (insight_id, voter_agent_id);

ALTER TABLE ONLY public.aac_insights
    ADD CONSTRAINT aac_insights_pkey PRIMARY KEY (insight_id);

ALTER TABLE ONLY public.aac_timeline
    ADD CONSTRAINT aac_timeline_pkey PRIMARY KEY (timeline_id);

ALTER TABLE ONLY public.agent_brain_snapshots
    ADD CONSTRAINT agent_brain_snapshots_pkey PRIMARY KEY (agent_id, revision);

ALTER TABLE ONLY public.agent_run_capture_events
    ADD CONSTRAINT agent_run_capture_events_pkey PRIMARY KEY (run_id, sequence);

ALTER TABLE ONLY public.agent_run_captures
    ADD CONSTRAINT agent_run_captures_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY public.agent_tool_audits
    ADD CONSTRAINT agent_tool_audits_pkey PRIMARY KEY (audit_id);

ALTER TABLE ONLY public.agents
    ADD CONSTRAINT agents_pkey PRIMARY KEY (agent_id);

ALTER TABLE ONLY public.background_work
    ADD CONSTRAINT background_work_pkey PRIMARY KEY (work_id);

ALTER TABLE ONLY public.brain_item_exposures
    ADD CONSTRAINT brain_item_exposures_pkey PRIMARY KEY (item_id, project_id, user_message_id);

ALTER TABLE ONLY public.brain_item_supports
    ADD CONSTRAINT brain_item_supports_pkey PRIMARY KEY (item_id, support_kind, ref_id);

ALTER TABLE ONLY public.brain_items
    ADD CONSTRAINT brain_items_key UNIQUE (user_name, agent_id, layer, item_key);

ALTER TABLE ONLY public.brain_items
    ADD CONSTRAINT brain_items_pkey PRIMARY KEY (item_id);

ALTER TABLE ONLY public.brain_question_examples
    ADD CONSTRAINT brain_question_examples_pkey PRIMARY KEY (example_id);

ALTER TABLE ONLY public.brain_window_passes
    ADD CONSTRAINT brain_window_passes_pkey PRIMARY KEY (window_id);

ALTER TABLE ONLY public.document_chunks
    ADD CONSTRAINT document_chunks_pkey PRIMARY KEY (chunk_id);

ALTER TABLE ONLY public.document_chunks
    ADD CONSTRAINT document_chunks_snapshot_index_unique UNIQUE (snapshot_id, chunk_index);

ALTER TABLE ONLY public.document_parse_snapshots
    ADD CONSTRAINT document_parse_snapshots_pkey PRIMARY KEY (snapshot_id);

ALTER TABLE ONLY public.document_parse_snapshots
    ADD CONSTRAINT document_parse_snapshots_snapshot_document_unique UNIQUE (snapshot_id, document_id);

ALTER TABLE ONLY public.embedding_configuration
    ADD CONSTRAINT embedding_configuration_pkey PRIMARY KEY (singleton);

ALTER TABLE ONLY public.entities
    ADD CONSTRAINT entities_id_user_key UNIQUE (entity_id, user_name);

ALTER TABLE ONLY public.entities
    ADD CONSTRAINT entities_pkey PRIMARY KEY (entity_id);

ALTER TABLE ONLY public.entity_aliases
    ADD CONSTRAINT entity_aliases_pkey PRIMARY KEY (entity_id, alias);

ALTER TABLE ONLY public.entity_duplicate_checks
    ADD CONSTRAINT entity_duplicate_checks_pkey PRIMARY KEY (user_name, entity_a_id, entity_b_id);

ALTER TABLE ONLY public.entity_global_merge_audits
    ADD CONSTRAINT entity_global_merge_audits_pkey PRIMARY KEY (merge_id);

ALTER TABLE ONLY public.entity_global_merge_mutations
    ADD CONSTRAINT entity_global_merge_mutations_merge_id_object_kind_object_k_key UNIQUE (merge_id, object_kind, object_key);

ALTER TABLE ONLY public.entity_global_merge_mutations
    ADD CONSTRAINT entity_global_merge_mutations_pkey PRIMARY KEY (mutation_id);

ALTER TABLE ONLY public.entity_name_supports
    ADD CONSTRAINT entity_name_supports_pkey PRIMARY KEY (entity_id, name, source_kind, source_key);

ALTER TABLE ONLY public.episode_entities
    ADD CONSTRAINT episode_entities_pkey PRIMARY KEY (episode_id, entity_id);

ALTER TABLE ONLY public.episode_entity_occurrences
    ADD CONSTRAINT episode_entity_occurrences_pkey PRIMARY KEY (episode_id, window_id, pass_number, occurrence_index, message_id);

ALTER TABLE ONLY public.episode_events
    ADD CONSTRAINT episode_events_pkey PRIMARY KEY (episode_id, ordinal);

ALTER TABLE ONLY public.episode_messages
    ADD CONSTRAINT episode_messages_episode_id_message_position_key UNIQUE (episode_id, message_position);

ALTER TABLE ONLY public.episode_messages
    ADD CONSTRAINT episode_messages_pkey PRIMARY KEY (episode_id, message_id);

ALTER TABLE ONLY public.episode_relationships
    ADD CONSTRAINT episode_relationships_pkey PRIMARY KEY (episode_id, relationship_id);

ALTER TABLE ONLY public.episodes
    ADD CONSTRAINT episodes_id_project_key UNIQUE (episode_id, project_id);

ALTER TABLE ONLY public.episodes
    ADD CONSTRAINT episodes_pkey PRIMARY KEY (episode_id);

ALTER TABLE ONLY public.exchange_embeddings
    ADD CONSTRAINT exchange_embeddings_pkey PRIMARY KEY (project_id, user_message_id);

ALTER TABLE ONLY public.llm_budget_reservations
    ADD CONSTRAINT llm_budget_reservations_pkey PRIMARY KEY (reservation_id);

ALTER TABLE ONLY public.llm_budget_windows
    ADD CONSTRAINT llm_budget_windows_pkey PRIMARY KEY (reset_key);

ALTER TABLE ONLY public.maintenance_frontiers
    ADD CONSTRAINT maintenance_frontiers_pkey PRIMARY KEY (user_name, project_id);

ALTER TABLE ONLY public.maintenance_reinterpretation_audits
    ADD CONSTRAINT maintenance_reinterpretation_audits_pkey PRIMARY KEY (audit_id);

ALTER TABLE ONLY public.maintenance_review_checkpoints
    ADD CONSTRAINT maintenance_review_checkpoints_pkey PRIMARY KEY (user_name, project_id);

ALTER TABLE ONLY public.maintenance_review_events
    ADD CONSTRAINT maintenance_review_events_pkey PRIMARY KEY (event_id);

ALTER TABLE ONLY public.maintenance_review_evidence
    ADD CONSTRAINT maintenance_review_evidence_pkey PRIMARY KEY (review_id, evidence_kind, evidence_id);

ALTER TABLE ONLY public.maintenance_review_resolutions
    ADD CONSTRAINT maintenance_review_resolutions_pkey PRIMARY KEY (review_id);

ALTER TABLE ONLY public.maintenance_reviews
    ADD CONSTRAINT maintenance_reviews_pkey PRIMARY KEY (review_id);

ALTER TABLE ONLY public.maintenance_reviews
    ADD CONSTRAINT maintenance_reviews_signature_key UNIQUE (signature);

ALTER TABLE ONLY public.message_entity_occurrences
    ADD CONSTRAINT message_entity_occurrences_pkey PRIMARY KEY (window_id, pass_number, occurrence_index, message_id);

ALTER TABLE ONLY public.message_entity_refs
    ADD CONSTRAINT message_entity_refs_pkey PRIMARY KEY (message_id, entity_id);

ALTER TABLE ONLY public.message_revisions
    ADD CONSTRAINT message_revisions_pkey PRIMARY KEY (user_name, session_id, message_id, revision);

ALTER TABLE ONLY public.message_source_refs
    ADD CONSTRAINT message_source_refs_id_message_scope_key UNIQUE (source_ref_id, message_id, project_id, session_id);

ALTER TABLE ONLY public.message_source_refs
    ADD CONSTRAINT message_source_refs_idempotency_key_key UNIQUE (idempotency_key);

ALTER TABLE ONLY public.message_source_refs
    ADD CONSTRAINT message_source_refs_pkey PRIMARY KEY (source_ref_id);

ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_id_project_session_key UNIQUE (message_id, project_id, session_id);

ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_message_id_key UNIQUE (message_id);

ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_pkey PRIMARY KEY (user_name, session_id, message_id);

ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_scope_project_key UNIQUE (user_name, session_id, message_id, project_id);

ALTER TABLE ONLY public.project_artifact_revisions
    ADD CONSTRAINT project_artifact_revisions_pkey PRIMARY KEY (artifact_id, revision);

ALTER TABLE ONLY public.project_artifacts
    ADD CONSTRAINT project_artifacts_origin_message_unique UNIQUE (originating_message_id);

ALTER TABLE ONLY public.project_artifacts
    ADD CONSTRAINT project_artifacts_pkey PRIMARY KEY (artifact_id);

ALTER TABLE ONLY public.project_context_blocks
    ADD CONSTRAINT project_context_blocks_id_project_key UNIQUE (block_id, project_id);

ALTER TABLE ONLY public.project_context_blocks
    ADD CONSTRAINT project_context_blocks_pkey PRIMARY KEY (block_id);

ALTER TABLE ONLY public.project_context_revision_blocks
    ADD CONSTRAINT project_context_revision_blocks_ordinal_key UNIQUE (revision_id, ordinal);

ALTER TABLE ONLY public.project_context_revision_blocks
    ADD CONSTRAINT project_context_revision_blocks_pkey PRIMARY KEY (revision_id, block_id);

ALTER TABLE ONLY public.project_context_revision_impact_blocks
    ADD CONSTRAINT project_context_revision_impact_blocks_pkey PRIMARY KEY (revision_id, block_id);

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_id_project_key UNIQUE (revision_id, project_id);

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_pkey PRIMARY KEY (revision_id);

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_project_number_key UNIQUE (project_id, revision_number);

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_window_key UNIQUE (window_id);

ALTER TABLE ONLY public.project_contexts
    ADD CONSTRAINT project_contexts_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY public.project_contexts
    ADD CONSTRAINT project_contexts_project_user_key UNIQUE (project_id, user_name);

ALTER TABLE ONLY public.project_document_scan_settings
    ADD CONSTRAINT project_document_scan_settings_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY public.project_documents
    ADD CONSTRAINT project_documents_id_project_key UNIQUE (document_id, project_id);

ALTER TABLE ONLY public.project_documents
    ADD CONSTRAINT project_documents_pkey PRIMARY KEY (document_id);

ALTER TABLE ONLY public.project_entity_contexts
    ADD CONSTRAINT project_entity_contexts_pkey PRIMARY KEY (project_id, entity_id);

ALTER TABLE ONLY public.project_file_cleanup_tasks
    ADD CONSTRAINT project_file_cleanup_tasks_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY public.project_forget_records
    ADD CONSTRAINT project_forget_records_pkey PRIMARY KEY (forget_id);

ALTER TABLE ONLY public.project_jev_classification_decisions
    ADD CONSTRAINT project_jev_classification_decisions_pkey PRIMARY KEY (window_id, pass_number, occurrence_key);

ALTER TABLE ONLY public.project_jev_identity_decisions
    ADD CONSTRAINT project_jev_identity_decisions_pkey PRIMARY KEY (window_id, pass_number, occurrence_key);

ALTER TABLE ONLY public.project_jev_relationship_support_decisions
    ADD CONSTRAINT project_jev_relationship_support_decisions_pkey PRIMARY KEY (decision_id);

ALTER TABLE ONLY public.project_notebooks
    ADD CONSTRAINT project_notebooks_pkey PRIMARY KEY (notebook_id);

ALTER TABLE ONLY public.project_open_loops
    ADD CONSTRAINT project_open_loops_pkey PRIMARY KEY (loop_id);

ALTER TABLE ONLY public.project_read_scopes
    ADD CONSTRAINT project_read_scopes_pkey PRIMARY KEY (user_name, project_id, readable_project_id);

ALTER TABLE ONLY public.project_salience_citations
    ADD CONSTRAINT project_salience_citations_pkey PRIMARY KEY (citation_id);

ALTER TABLE ONLY public.project_semantic_window_episodes
    ADD CONSTRAINT project_semantic_window_episodes_ordinal_key UNIQUE (window_id, ordinal);

ALTER TABLE ONLY public.project_semantic_window_episodes
    ADD CONSTRAINT project_semantic_window_episodes_pkey PRIMARY KEY (window_id, episode_id);

ALTER TABLE ONLY public.project_semantic_window_messages
    ADD CONSTRAINT project_semantic_window_messages_message_key UNIQUE (message_id);

ALTER TABLE ONLY public.project_semantic_window_messages
    ADD CONSTRAINT project_semantic_window_messages_ordinal_key UNIQUE (window_id, ordinal);

ALTER TABLE ONLY public.project_semantic_window_messages
    ADD CONSTRAINT project_semantic_window_messages_pkey PRIMARY KEY (window_id, message_id);

ALTER TABLE ONLY public.project_semantic_windows
    ADD CONSTRAINT project_semantic_windows_id_project_key UNIQUE (window_id, project_id);

ALTER TABLE ONLY public.project_semantic_windows
    ADD CONSTRAINT project_semantic_windows_pkey PRIMARY KEY (window_id);

ALTER TABLE ONLY public.projects
    ADD CONSTRAINT projects_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY public.projects
    ADD CONSTRAINT projects_user_name_project_id_key UNIQUE (user_name, project_id);

ALTER TABLE ONLY public.relationship_observation_messages
    ADD CONSTRAINT relationship_observation_messages_pkey PRIMARY KEY (observation_id, message_id);

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_id_project_key UNIQUE (observation_id, project_id);

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_pkey PRIMARY KEY (observation_id);

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_unique_semantic_window_evidence UNIQUE (project_id, semantic_window_id, source_entity_id, target_entity_id, observed_relationship_label, support_key);

ALTER TABLE ONLY public.relationships
    ADD CONSTRAINT relationships_id_project_key UNIQUE (relationship_id, project_id);

ALTER TABLE ONLY public.relationships
    ADD CONSTRAINT relationships_pkey PRIMARY KEY (relationship_id);

ALTER TABLE ONLY public.relationships
    ADD CONSTRAINT relationships_project_pair_type_key UNIQUE (project_id, entity_a_id, entity_b_id, relationship_type);

ALTER TABLE ONLY public.saved_web_links
    ADD CONSTRAINT saved_web_links_pkey PRIMARY KEY (link_id);

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_id_project_key UNIQUE (session_id, project_id);

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_pkey PRIMARY KEY (session_id);

ALTER TABLE ONLY public.web_page_cache
    ADD CONSTRAINT web_page_cache_pkey PRIMARY KEY (project_id, final_url, content_hash);

-- ============================================================================
-- Indexes
-- ============================================================================
CREATE INDEX aac_discussions_user_started_idx ON public.aac_discussions USING btree (user_name, started_at DESC);

CREATE INDEX aac_insights_user_visibility_created_idx ON public.aac_insights USING btree (user_name, visibility, created_at DESC);

CREATE INDEX aac_timeline_discussion_created_idx ON public.aac_timeline USING btree (discussion_id, created_at, timeline_id);

CREATE UNIQUE INDEX aac_timeline_discussion_sequence_idx ON public.aac_timeline USING btree (discussion_id, event_sequence);

CREATE INDEX agent_brain_snapshots_user_idx ON public.agent_brain_snapshots USING btree (user_name, agent_id, revision DESC);

CREATE INDEX agent_run_captures_project_idx ON public.agent_run_captures USING btree (project_id, started_at DESC);

CREATE INDEX agent_run_captures_readable_idx ON public.agent_run_captures USING gin (readable_project_ids);

CREATE INDEX agent_tool_audits_run_idx ON public.agent_tool_audits USING btree (run_id, created_at);

CREATE INDEX agent_tool_audits_scope_idx ON public.agent_tool_audits USING btree (user_name, project_id, created_at DESC);

CREATE UNIQUE INDEX agents_one_default_per_user_idx ON public.agents USING btree (user_name) WHERE is_default;

CREATE INDEX background_work_user_kind_idx ON public.background_work USING btree (user_name, kind, created_at);

CREATE INDEX brain_item_exposures_message_idx ON public.brain_item_exposures USING btree (project_id, user_message_id);

CREATE INDEX brain_item_supports_ref_idx ON public.brain_item_supports USING btree (project_id, support_kind, ref_id);

CREATE INDEX brain_items_agent_layer_idx ON public.brain_items USING btree (user_name, agent_id, layer, status);

CREATE INDEX brain_question_examples_agent_idx ON public.brain_question_examples USING btree (user_name, agent_id, embedding_fingerprint, created_at DESC);

CREATE INDEX brain_question_examples_message_idx ON public.brain_question_examples USING btree (project_id, user_message_id) WHERE (user_message_id IS NOT NULL);

CREATE INDEX document_chunks_document_idx ON public.document_chunks USING btree (document_id);

CREATE INDEX document_chunks_embedding_idx ON public.document_chunks USING hnsw (embedding public.vector_cosine_ops);

CREATE INDEX document_chunks_search_vector_idx ON public.document_chunks USING gin (search_vector);

CREATE INDEX document_parse_snapshots_document_created_idx ON public.document_parse_snapshots USING btree (document_id, created_at DESC, snapshot_id DESC);

CREATE INDEX entities_user_name_idx ON public.entities USING btree (user_name, canonical_name);

CREATE INDEX entity_aliases_alias_idx ON public.entity_aliases USING btree (alias);

CREATE INDEX entity_global_merge_audits_user_idx ON public.entity_global_merge_audits USING btree (user_name, created_at DESC);

CREATE INDEX entity_global_merge_mutations_merge_idx ON public.entity_global_merge_mutations USING btree (merge_id, mutation_id);

CREATE INDEX entity_name_supports_project_idx ON public.entity_name_supports USING btree (project_id, entity_id);

CREATE INDEX episode_entities_lookup_idx ON public.episode_entities USING btree (entity_id, episode_id);

CREATE INDEX episode_entity_occurrences_link_idx ON public.episode_entity_occurrences USING btree (project_id, episode_id, resolved_entity_id);

CREATE INDEX episode_events_project_date_idx ON public.episode_events USING btree (project_id, start_date, end_date);

CREATE INDEX episode_messages_message_idx ON public.episode_messages USING btree (message_id, episode_id);

CREATE INDEX episode_relationships_lookup_idx ON public.episode_relationships USING btree (relationship_id, episode_id);

CREATE INDEX episodes_embedding_idx ON public.episodes USING hnsw (embedding public.vector_cosine_ops) WHERE (embedding IS NOT NULL);

CREATE INDEX episodes_project_updated_idx ON public.episodes USING btree (project_id, updated_at DESC);

CREATE INDEX episodes_search_tsvector_idx ON public.episodes USING gin (search_tsvector);

CREATE INDEX exchange_embeddings_embedding_idx ON public.exchange_embeddings USING hnsw (embedding public.vector_cosine_ops);

CREATE INDEX llm_budget_reservations_expiry_idx ON public.llm_budget_reservations USING btree (reset_key, expires_at) WHERE (status = 'active'::text);

CREATE INDEX maintenance_frontiers_updated_idx ON public.maintenance_frontiers USING btree (user_name, updated_at DESC);

CREATE INDEX maintenance_reinterpretation_audits_project_idx ON public.maintenance_reinterpretation_audits USING btree (project_id, created_at DESC);

CREATE INDEX maintenance_review_events_review_idx ON public.maintenance_review_events USING btree (review_id, created_at, event_id);

CREATE INDEX maintenance_review_evidence_observation_idx ON public.maintenance_review_evidence USING btree (observation_id) WHERE (observation_id IS NOT NULL);

CREATE INDEX maintenance_reviews_key_idx ON public.maintenance_reviews USING btree (user_name, project_id, kind, dedupe_key, created_at DESC);

CREATE INDEX maintenance_reviews_open_idx ON public.maintenance_reviews USING btree (user_name, project_id, status, created_at DESC);

CREATE INDEX message_entity_occurrences_entity_idx ON public.message_entity_occurrences USING btree (project_id, resolved_entity_id);

CREATE INDEX message_entity_occurrences_ref_idx ON public.message_entity_occurrences USING btree (message_id, resolved_entity_id);

CREATE INDEX message_entity_refs_entity_idx ON public.message_entity_refs USING btree (entity_id, message_id);

CREATE INDEX message_source_refs_episode_lookup_idx ON public.message_source_refs USING btree (project_id, session_id, message_id, created_at);

CREATE INDEX message_source_refs_message_scope_idx ON public.message_source_refs USING btree (message_id, project_id, session_id);

CREATE UNIQUE INDEX messages_acceptance_key_idx ON public.messages USING btree (user_name, session_id, acceptance_key) WHERE (acceptance_key IS NOT NULL);

CREATE UNIQUE INDEX messages_one_assistant_per_exchange_idx ON public.messages USING btree (user_name, project_id, session_id, user_msg_id) WHERE (role = 'assistant'::text);

CREATE INDEX messages_project_idx ON public.messages USING btree (user_name, project_id, message_id);

CREATE INDEX messages_search_tsvector_idx ON public.messages USING gin (search_tsvector);

CREATE INDEX project_artifacts_project_updated_idx ON public.project_artifacts USING btree (project_id, updated_at DESC);

CREATE INDEX project_artifacts_session_updated_idx ON public.project_artifacts USING btree (session_id, updated_at DESC);

CREATE UNIQUE INDEX project_context_block_supports_with_source_unique_idx ON public.project_context_block_supports USING btree (block_id, message_id, session_id, source_ref_id, support_kind) WHERE (source_ref_id IS NOT NULL);

CREATE UNIQUE INDEX project_context_block_supports_without_source_unique_idx ON public.project_context_block_supports USING btree (block_id, message_id, session_id, support_kind) WHERE (source_ref_id IS NULL);

CREATE INDEX project_context_blocks_project_section_idx ON public.project_context_blocks USING btree (project_id, section_key, created_at);

CREATE INDEX project_context_revision_blocks_snapshot_idx ON public.project_context_revision_blocks USING btree (revision_id, ordinal);

CREATE INDEX project_context_revision_impact_blocks_project_idx ON public.project_context_revision_impact_blocks USING btree (project_id, block_id);

CREATE INDEX project_context_revisions_project_created_idx ON public.project_context_revisions USING btree (project_id, revision_number DESC);

CREATE INDEX project_documents_hash_idx ON public.project_documents USING btree (project_id, content_hash);

CREATE UNIQUE INDEX project_documents_live_path_idx ON public.project_documents USING btree (project_id, relative_path) WHERE (status <> 'deleted'::text);

CREATE INDEX project_documents_project_idx ON public.project_documents USING btree (project_id, created_at DESC);

CREATE INDEX project_documents_retry_idx ON public.project_documents USING btree (project_id, next_index_retry_at) WHERE ((status = ANY (ARRAY['queued'::text, 'failed'::text])) AND (next_index_retry_at IS NOT NULL));

CREATE INDEX project_entity_contexts_activity_idx ON public.project_entity_contexts USING btree (project_id, last_mentioned_ms DESC NULLS LAST);

CREATE INDEX project_entity_contexts_entity_idx ON public.project_entity_contexts USING btree (user_name, entity_id);

CREATE INDEX project_entity_contexts_topic_idx ON public.project_entity_contexts USING btree (project_id, topic);

CREATE INDEX project_file_cleanup_tasks_user_idx ON public.project_file_cleanup_tasks USING btree (user_name, created_at, project_id);

CREATE INDEX project_forget_records_due_idx ON public.project_forget_records USING btree (requested_at);

CREATE INDEX project_forget_records_pending_idx ON public.project_forget_records USING btree (project_id) WHERE (cleanup_completed_at IS NULL);

CREATE UNIQUE INDEX project_forget_records_request_key ON public.project_forget_records USING btree (project_id, request_message_ids) WHERE (origin = 'conversation'::text);

CREATE INDEX project_jev_relationship_support_decisions_project_idx ON public.project_jev_relationship_support_decisions USING btree (project_id, created_at);

CREATE INDEX project_open_loops_open_idx ON public.project_open_loops USING btree (project_id, status);

CREATE INDEX project_open_loops_source_idx ON public.project_open_loops USING btree (project_id, source_message_id) WHERE (source_message_id IS NOT NULL);

CREATE INDEX project_salience_citations_cited_idx ON public.project_salience_citations USING btree (cited_message_id) WHERE (cited_message_id IS NOT NULL);

CREATE UNIQUE INDEX project_salience_citations_entity_once ON public.project_salience_citations USING btree (agent_run_id, entity_id) WHERE (entity_id IS NOT NULL);

CREATE UNIQUE INDEX project_salience_citations_message_once ON public.project_salience_citations USING btree (agent_run_id, cited_message_id) WHERE (cited_message_id IS NOT NULL);

CREATE INDEX project_salience_citations_question_idx ON public.project_salience_citations USING btree (question_message_id);

CREATE INDEX project_salience_citations_recent_idx ON public.project_salience_citations USING btree (project_id, cited_at);

CREATE INDEX project_semantic_window_episodes_window_ordinal_idx ON public.project_semantic_window_episodes USING btree (window_id, ordinal);

CREATE INDEX project_semantic_window_messages_window_ordinal_idx ON public.project_semantic_window_messages USING btree (window_id, ordinal);

CREATE UNIQUE INDEX project_semantic_windows_one_active_per_project_idx ON public.project_semantic_windows USING btree (project_id) WHERE (stage <> 'completed'::text);

CREATE INDEX project_semantic_windows_retry_idx ON public.project_semantic_windows USING btree (project_id, next_retry_at_ms) WHERE (stage <> 'completed'::text);

CREATE INDEX relationship_observation_messages_message_idx ON public.relationship_observation_messages USING btree (message_id, observation_id);

CREATE INDEX relationship_observations_active_support_idx ON public.relationship_observations USING btree (project_id, relationship_id) WHERE (retired_at IS NULL);

CREATE INDEX relationship_observations_pattern_idx ON public.relationship_observations USING btree (project_id, user_name, interpretation_source, observed_relationship_label);

CREATE INDEX relationship_observations_relationship_idx ON public.relationship_observations USING btree (relationship_id, project_id);

CREATE INDEX relationships_entity_a_idx ON public.relationships USING btree (entity_a_id);

CREATE INDEX relationships_entity_b_idx ON public.relationships USING btree (entity_b_id);

CREATE INDEX relationships_pair_type_idx ON public.relationships USING btree (project_id, entity_a_id, entity_b_id, relationship_type);

CREATE INDEX saved_web_links_project_updated_idx ON public.saved_web_links USING btree (project_id, updated_at DESC, link_id DESC);

CREATE UNIQUE INDEX saved_web_links_project_url_idx ON public.saved_web_links USING btree (project_id, url);

CREATE INDEX saved_web_links_source_ref_idx ON public.saved_web_links USING btree (source_ref_id) WHERE (source_ref_id IS NOT NULL);

CREATE INDEX sessions_project_idx ON public.sessions USING btree (user_name, project_id, created_at);

CREATE INDEX web_page_cache_expiry_idx ON public.web_page_cache USING btree (expires_at);

CREATE INDEX web_page_cache_lookup_idx ON public.web_page_cache USING btree (project_id, final_url, fetched_at DESC);

CREATE INDEX web_page_cache_requested_idx ON public.web_page_cache USING gin (requested_urls);

-- ============================================================================
-- Triggers
-- ============================================================================
CREATE TRIGGER brain_items_clear_stale_embedding BEFORE UPDATE OF payload ON public.brain_items FOR EACH ROW EXECUTE FUNCTION public.brain_items_clear_stale_embedding();

CREATE TRIGGER entities_identity_immutable_trigger BEFORE UPDATE ON public.entities FOR EACH ROW EXECUTE FUNCTION public.reject_entity_identity_mutation();

CREATE TRIGGER message_entity_refs_scope_trigger BEFORE INSERT OR UPDATE OF message_id, entity_id ON public.message_entity_refs FOR EACH ROW EXECUTE FUNCTION public.enforce_message_entity_ref_scope();

CREATE TRIGGER relationships_scope_trigger BEFORE INSERT OR UPDATE OF user_name, project_id, entity_a_id, entity_b_id ON public.relationships FOR EACH ROW EXECUTE FUNCTION public.enforce_relationship_scope();

-- ============================================================================
-- Foreign keys
-- ============================================================================
ALTER TABLE ONLY public.aac_insight_votes
    ADD CONSTRAINT aac_insight_votes_insight_id_fkey FOREIGN KEY (insight_id) REFERENCES public.aac_insights(insight_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.aac_insights
    ADD CONSTRAINT aac_insights_discussion_id_fkey FOREIGN KEY (discussion_id) REFERENCES public.aac_discussions(discussion_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.aac_timeline
    ADD CONSTRAINT aac_timeline_discussion_id_fkey FOREIGN KEY (discussion_id) REFERENCES public.aac_discussions(discussion_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.agent_brain_snapshots
    ADD CONSTRAINT agent_brain_snapshots_agent_id_fkey FOREIGN KEY (agent_id) REFERENCES public.agents(agent_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.agent_run_capture_events
    ADD CONSTRAINT agent_run_capture_events_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.agent_run_captures(run_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.agent_run_captures
    ADD CONSTRAINT agent_run_captures_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.agent_run_captures
    ADD CONSTRAINT agent_run_captures_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.sessions(session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.agent_tool_audits
    ADD CONSTRAINT agent_tool_audits_project_fk FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_item_exposures
    ADD CONSTRAINT brain_item_exposures_item_fkey FOREIGN KEY (item_id) REFERENCES public.brain_items(item_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_item_exposures
    ADD CONSTRAINT brain_item_exposures_project_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_item_supports
    ADD CONSTRAINT brain_item_supports_item_fkey FOREIGN KEY (item_id) REFERENCES public.brain_items(item_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_item_supports
    ADD CONSTRAINT brain_item_supports_project_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_items
    ADD CONSTRAINT brain_items_agent_fkey FOREIGN KEY (agent_id) REFERENCES public.agents(agent_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_question_examples
    ADD CONSTRAINT brain_question_examples_agent_fkey FOREIGN KEY (agent_id) REFERENCES public.agents(agent_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_question_examples
    ADD CONSTRAINT brain_question_examples_project_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.brain_window_passes
    ADD CONSTRAINT brain_window_passes_project_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.document_chunks
    ADD CONSTRAINT document_chunks_document_id_fkey FOREIGN KEY (document_id) REFERENCES public.project_documents(document_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.document_chunks
    ADD CONSTRAINT document_chunks_snapshot_document_fkey FOREIGN KEY (snapshot_id, document_id) REFERENCES public.document_parse_snapshots(snapshot_id, document_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.document_parse_snapshots
    ADD CONSTRAINT document_parse_snapshots_document_id_fkey FOREIGN KEY (document_id) REFERENCES public.project_documents(document_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.entities
    ADD CONSTRAINT entities_redirect_entity_fk FOREIGN KEY (redirect_entity_id) REFERENCES public.entities(entity_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.entity_aliases
    ADD CONSTRAINT entity_aliases_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.entity_global_merge_mutations
    ADD CONSTRAINT entity_global_merge_mutations_merge_id_fkey FOREIGN KEY (merge_id) REFERENCES public.entity_global_merge_audits(merge_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.entity_name_supports
    ADD CONSTRAINT entity_name_supports_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.entity_name_supports
    ADD CONSTRAINT entity_name_supports_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_entities
    ADD CONSTRAINT episode_entities_entity_context_fk FOREIGN KEY (project_id, entity_id) REFERENCES public.project_entity_contexts(project_id, entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_entities
    ADD CONSTRAINT episode_entities_episode_project_fk FOREIGN KEY (episode_id, project_id) REFERENCES public.episodes(episode_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_entity_occurrences
    ADD CONSTRAINT episode_entity_occurrences_corrected_entity_fk FOREIGN KEY (corrected_entity_id) REFERENCES public.entities(entity_id);

ALTER TABLE ONLY public.episode_entity_occurrences
    ADD CONSTRAINT episode_entity_occurrences_episode_fk FOREIGN KEY (episode_id, project_id) REFERENCES public.episodes(episode_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_entity_occurrences
    ADD CONSTRAINT episode_entity_occurrences_message_occurrence_fk FOREIGN KEY (window_id, pass_number, occurrence_index, message_id) REFERENCES public.message_entity_occurrences(window_id, pass_number, occurrence_index, message_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_events
    ADD CONSTRAINT episode_events_episode_scope_fk FOREIGN KEY (episode_id, project_id) REFERENCES public.episodes(episode_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_messages
    ADD CONSTRAINT episode_messages_episode_scope_fk FOREIGN KEY (episode_id, project_id) REFERENCES public.episodes(episode_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_messages
    ADD CONSTRAINT episode_messages_message_scope_fk FOREIGN KEY (message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_relationships
    ADD CONSTRAINT episode_relationships_episode_project_fk FOREIGN KEY (episode_id, project_id) REFERENCES public.episodes(episode_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episode_relationships
    ADD CONSTRAINT episode_relationships_relationship_project_fk FOREIGN KEY (relationship_id, project_id) REFERENCES public.relationships(relationship_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.episodes
    ADD CONSTRAINT episodes_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.exchange_embeddings
    ADD CONSTRAINT exchange_embeddings_message_scope_fk FOREIGN KEY (user_message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.llm_budget_reservations
    ADD CONSTRAINT llm_budget_reservations_reset_key_fkey FOREIGN KEY (reset_key) REFERENCES public.llm_budget_windows(reset_key) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_frontiers
    ADD CONSTRAINT maintenance_frontiers_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_reinterpretation_audits
    ADD CONSTRAINT maintenance_reinterpretation_audits_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_review_checkpoints
    ADD CONSTRAINT maintenance_review_checkpoints_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_review_events
    ADD CONSTRAINT maintenance_review_events_review_id_fkey FOREIGN KEY (review_id) REFERENCES public.maintenance_reviews(review_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_review_evidence
    ADD CONSTRAINT maintenance_review_evidence_observation_id_fkey FOREIGN KEY (observation_id) REFERENCES public.relationship_observations(observation_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.maintenance_review_evidence
    ADD CONSTRAINT maintenance_review_evidence_review_id_fkey FOREIGN KEY (review_id) REFERENCES public.maintenance_reviews(review_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_review_resolutions
    ADD CONSTRAINT maintenance_review_resolutions_review_id_fkey FOREIGN KEY (review_id) REFERENCES public.maintenance_reviews(review_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.maintenance_reviews
    ADD CONSTRAINT maintenance_reviews_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_entity_occurrences
    ADD CONSTRAINT message_entity_occurrences_corrected_entity_fk FOREIGN KEY (corrected_entity_id) REFERENCES public.entities(entity_id);

ALTER TABLE ONLY public.message_entity_occurrences
    ADD CONSTRAINT message_entity_occurrences_message_fk FOREIGN KEY (message_id) REFERENCES public.messages(message_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_entity_occurrences
    ADD CONSTRAINT message_entity_occurrences_window_fk FOREIGN KEY (window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_entity_refs
    ADD CONSTRAINT message_entity_refs_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_entity_refs
    ADD CONSTRAINT message_entity_refs_message_id_fkey FOREIGN KEY (message_id) REFERENCES public.messages(message_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_revisions
    ADD CONSTRAINT message_revisions_user_name_session_id_message_id_project__fkey FOREIGN KEY (user_name, session_id, message_id, project_id) REFERENCES public.messages(user_name, session_id, message_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_source_refs
    ADD CONSTRAINT message_source_refs_message_scope_fk FOREIGN KEY (message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.message_source_refs
    ADD CONSTRAINT message_source_refs_source_message_scope_fk FOREIGN KEY (source_message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_session_project_fk FOREIGN KEY (session_id, project_id) REFERENCES public.sessions(session_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_artifact_revisions
    ADD CONSTRAINT project_artifact_revisions_artifact_id_fkey FOREIGN KEY (artifact_id) REFERENCES public.project_artifacts(artifact_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_artifacts
    ADD CONSTRAINT project_artifacts_message_scope_fk FOREIGN KEY (originating_message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_artifacts
    ADD CONSTRAINT project_artifacts_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_artifacts
    ADD CONSTRAINT project_artifacts_session_scope_fk FOREIGN KEY (session_id, project_id) REFERENCES public.sessions(session_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_block_supports
    ADD CONSTRAINT project_context_block_supports_block_scope_fk FOREIGN KEY (block_id, project_id) REFERENCES public.project_context_blocks(block_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_block_supports
    ADD CONSTRAINT project_context_block_supports_message_scope_fk FOREIGN KEY (message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_block_supports
    ADD CONSTRAINT project_context_block_supports_source_scope_fk FOREIGN KEY (source_ref_id, message_id, project_id, session_id) REFERENCES public.message_source_refs(source_ref_id, message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_blocks
    ADD CONSTRAINT project_context_blocks_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_blocks
    ADD CONSTRAINT project_context_blocks_supersedes_scope_fk FOREIGN KEY (supersedes_block_id, project_id) REFERENCES public.project_context_blocks(block_id, project_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.project_context_revision_blocks
    ADD CONSTRAINT project_context_revision_blocks_block_scope_fk FOREIGN KEY (block_id, project_id) REFERENCES public.project_context_blocks(block_id, project_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.project_context_revision_blocks
    ADD CONSTRAINT project_context_revision_blocks_revision_scope_fk FOREIGN KEY (revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_revision_impact_blocks
    ADD CONSTRAINT project_context_revision_impact_blocks_block_scope_fk FOREIGN KEY (block_id, project_id) REFERENCES public.project_context_blocks(block_id, project_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.project_context_revision_impact_blocks
    ADD CONSTRAINT project_context_revision_impact_blocks_revision_scope_fk FOREIGN KEY (revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_parent_scope_fk FOREIGN KEY (parent_revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_context_revisions
    ADD CONSTRAINT project_context_revisions_window_scope_fk FOREIGN KEY (window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE SET NULL (window_id);

ALTER TABLE ONLY public.project_contexts
    ADD CONSTRAINT project_contexts_current_revision_scope_fk FOREIGN KEY (current_revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE SET NULL (current_revision_id);

ALTER TABLE ONLY public.project_contexts
    ADD CONSTRAINT project_contexts_project_scope_fk FOREIGN KEY (user_name, project_id) REFERENCES public.projects(user_name, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_contexts
    ADD CONSTRAINT project_contexts_projection_pending_revision_scope_fk FOREIGN KEY (projection_pending_revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE SET NULL (projection_pending_revision_id);

ALTER TABLE ONLY public.project_contexts
    ADD CONSTRAINT project_contexts_projection_revision_scope_fk FOREIGN KEY (projection_revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE SET NULL (projection_revision_id);

ALTER TABLE ONLY public.project_document_scan_settings
    ADD CONSTRAINT project_document_scan_settings_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_documents
    ADD CONSTRAINT project_documents_current_snapshot_id_fkey FOREIGN KEY (current_snapshot_id) REFERENCES public.document_parse_snapshots(snapshot_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.project_documents
    ADD CONSTRAINT project_documents_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_entity_contexts
    ADD CONSTRAINT project_entity_contexts_entity_id_user_name_fkey FOREIGN KEY (entity_id, user_name) REFERENCES public.entities(entity_id, user_name) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_entity_contexts
    ADD CONSTRAINT project_entity_contexts_user_name_project_id_fkey FOREIGN KEY (user_name, project_id) REFERENCES public.projects(user_name, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_forget_records
    ADD CONSTRAINT project_forget_records_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_jev_classification_decisions
    ADD CONSTRAINT project_jev_classification_decisions_window_scope_fk FOREIGN KEY (window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_jev_identity_decisions
    ADD CONSTRAINT project_jev_identity_decisions_window_scope_fk FOREIGN KEY (window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_jev_relationship_support_decisions
    ADD CONSTRAINT project_jev_relationship_support_decisions_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_notebooks
    ADD CONSTRAINT project_notebooks_project_scope_fk FOREIGN KEY (user_name, project_id) REFERENCES public.projects(user_name, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_open_loops
    ADD CONSTRAINT project_open_loops_agent_fkey FOREIGN KEY (agent_id) REFERENCES public.agents(agent_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.project_open_loops
    ADD CONSTRAINT project_open_loops_project_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_read_scopes
    ADD CONSTRAINT project_read_scopes_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_read_scopes
    ADD CONSTRAINT project_read_scopes_readable_project_id_fkey FOREIGN KEY (readable_project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_salience_citations
    ADD CONSTRAINT project_salience_citations_cited_message_id_fkey FOREIGN KEY (cited_message_id) REFERENCES public.messages(message_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_salience_citations
    ADD CONSTRAINT project_salience_citations_entity_id_fkey FOREIGN KEY (entity_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_salience_citations
    ADD CONSTRAINT project_salience_citations_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_salience_citations
    ADD CONSTRAINT project_salience_citations_question_message_id_fkey FOREIGN KEY (question_message_id) REFERENCES public.messages(message_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_semantic_window_episodes
    ADD CONSTRAINT project_semantic_window_episodes_episode_scope_fk FOREIGN KEY (episode_id, project_id) REFERENCES public.episodes(episode_id, project_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.project_semantic_window_episodes
    ADD CONSTRAINT project_semantic_window_episodes_window_scope_fk FOREIGN KEY (window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_semantic_window_messages
    ADD CONSTRAINT project_semantic_window_messages_exchange_scope_fk FOREIGN KEY (exchange_user_message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.project_semantic_window_messages
    ADD CONSTRAINT project_semantic_window_messages_message_scope_fk FOREIGN KEY (message_id, project_id, session_id) REFERENCES public.messages(message_id, project_id, session_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_semantic_window_messages
    ADD CONSTRAINT project_semantic_window_messages_window_scope_fk FOREIGN KEY (window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.project_semantic_windows
    ADD CONSTRAINT project_semantic_windows_context_revision_scope_fk FOREIGN KEY (context_revision_id, project_id) REFERENCES public.project_context_revisions(revision_id, project_id) ON DELETE SET NULL (context_revision_id);

ALTER TABLE ONLY public.project_semantic_windows
    ADD CONSTRAINT project_semantic_windows_project_scope_fk FOREIGN KEY (user_name, project_id) REFERENCES public.projects(user_name, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationship_observation_messages
    ADD CONSTRAINT relationship_observation_messages_message_fk FOREIGN KEY (message_id) REFERENCES public.messages(message_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationship_observation_messages
    ADD CONSTRAINT relationship_observation_messages_observation_fk FOREIGN KEY (observation_id, project_id) REFERENCES public.relationship_observations(observation_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_relationship_fk FOREIGN KEY (relationship_id, project_id) REFERENCES public.relationships(relationship_id, project_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_semantic_window_scope_fk FOREIGN KEY (semantic_window_id, project_id) REFERENCES public.project_semantic_windows(window_id, project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_source_entity_id_fkey FOREIGN KEY (source_entity_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationship_observations
    ADD CONSTRAINT relationship_observations_target_entity_id_fkey FOREIGN KEY (target_entity_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationships
    ADD CONSTRAINT relationships_entity_a_id_fkey FOREIGN KEY (entity_a_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.relationships
    ADD CONSTRAINT relationships_entity_b_id_fkey FOREIGN KEY (entity_b_id) REFERENCES public.entities(entity_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.saved_web_links
    ADD CONSTRAINT saved_web_links_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.saved_web_links
    ADD CONSTRAINT saved_web_links_source_ref_fkey FOREIGN KEY (source_ref_id) REFERENCES public.message_source_refs(source_ref_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_agent_id_fkey FOREIGN KEY (agent_id) REFERENCES public.agents(agent_id) ON DELETE SET NULL;

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.web_page_cache
    ADD CONSTRAINT web_page_cache_project_fkey FOREIGN KEY (project_id) REFERENCES public.projects(project_id) ON DELETE CASCADE;
