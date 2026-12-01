-- Web pages the agent read, kept for a few days so a later run can re-read
-- them without fetching again. Only extracted text (or PDF page text) is
-- kept, never raw HTML. Rows are per project, like documents: the pages
-- someone reads reveal what they are working on.
--
-- A page that changes within the window keeps both versions, each expiring
-- on its own, so a source ref's content hash still names the text the agent
-- saw. The cache is not part of document search.
CREATE TABLE public.web_page_cache (
    project_id text NOT NULL,
    final_url text NOT NULL,
    content_hash text NOT NULL,
    -- Every URL that led here: the URL as requested and before redirects.
    requested_urls text[] DEFAULT '{}'::text[] NOT NULL,
    kind text NOT NULL,
    title text,
    html_canonical_url text,
    page_text text,
    pdf_pages jsonb,
    size_bytes integer NOT NULL,
    fetched_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    CONSTRAINT web_page_cache_pkey PRIMARY KEY (project_id, final_url, content_hash),
    CONSTRAINT web_page_cache_project_fkey FOREIGN KEY (project_id)
        REFERENCES public.projects(project_id) ON DELETE CASCADE,
    CONSTRAINT web_page_cache_hash_check CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT web_page_cache_url_check CHECK (final_url ~ '^https?://[^[:space:]#]+$'),
    CONSTRAINT web_page_cache_size_check CHECK (size_bytes >= 0),
    CONSTRAINT web_page_cache_expiry_check CHECK (expires_at > fetched_at),
    CONSTRAINT web_page_cache_kind_check CHECK (COALESCE(
        (kind = 'page' AND page_text IS NOT NULL AND pdf_pages IS NULL)
        OR (kind = 'pdf' AND pdf_pages IS NOT NULL AND jsonb_typeof(pdf_pages) = 'array'
            AND page_text IS NULL),
        false
    ))
);
CREATE INDEX web_page_cache_expiry_idx ON public.web_page_cache USING btree (expires_at);
CREATE INDEX web_page_cache_lookup_idx
    ON public.web_page_cache USING btree (project_id, final_url, fetched_at DESC);
CREATE INDEX web_page_cache_requested_idx
    ON public.web_page_cache USING gin (requested_urls);
