-- The agent Brain's learned layer, and which sources an answer relied on.
--
-- An answer now names the notebook evidence it used. A source the answer
-- cited is marked; the rest were consulted but not relied on.
ALTER TABLE public.message_source_refs
    ADD COLUMN cited boolean DEFAULT false NOT NULL;

-- One row per learned item of one agent. Items belong to the agent and
-- travel with it across projects: learned_in labels where an item was
-- learned, it does not limit where it applies. Project facts never go here;
-- they belong in PROJECT.md and CONTEXT.md.
--
-- item_key is unique per agent and layer: a vocabulary item's user term, a
-- track record's question type and tool. uses, successes, and failures count
-- outcomes; strength is the item's current confidence.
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
    CONSTRAINT brain_items_pkey PRIMARY KEY (item_id),
    CONSTRAINT brain_items_key UNIQUE (user_name, agent_id, layer, item_key),
    CONSTRAINT brain_items_agent_fkey FOREIGN KEY (agent_id)
        REFERENCES public.agents(agent_id) ON DELETE CASCADE,
    CONSTRAINT brain_items_layer_check CHECK (
        layer = ANY (ARRAY['procedure', 'vocabulary', 'track_record', 'user_model'])
    ),
    CONSTRAINT brain_items_status_check CHECK (
        status = ANY (ARRAY['candidate', 'active', 'stale', 'retired'])
    ),
    CONSTRAINT brain_items_key_check CHECK (length(btrim(item_key)) BETWEEN 1 AND 300),
    CONSTRAINT brain_items_payload_check CHECK (jsonb_typeof(payload) = 'object'),
    CONSTRAINT brain_items_strength_check CHECK (strength >= 0 AND strength <= 1),
    CONSTRAINT brain_items_counts_check CHECK (
        uses >= 0 AND successes >= 0 AND failures >= 0
    )
);
CREATE INDEX brain_items_agent_layer_idx
    ON public.brain_items USING btree (user_name, agent_id, layer, status);
