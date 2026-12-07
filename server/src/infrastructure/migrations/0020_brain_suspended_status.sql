-- A Brain item whose evidence changed is paused, not aged out: it stops being
-- used until new evidence confirms it, and then it comes back. "suspended"
-- says that; "stale" suggested something that had simply grown old.
ALTER TABLE public.brain_items DROP CONSTRAINT brain_items_status_check;
UPDATE public.brain_items SET status = 'suspended' WHERE status = 'stale';
ALTER TABLE public.brain_items
    ADD CONSTRAINT brain_items_status_check CHECK (
        status = ANY (ARRAY['candidate', 'active', 'suspended', 'retired'])
    );
