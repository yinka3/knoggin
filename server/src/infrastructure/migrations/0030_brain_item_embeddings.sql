-- An embedding of what each Brain item says, so the brain stage can list the
-- items nearest a window and catch a proposal that rewords an item it was not
-- shown. Only procedures, user-model statements and domain lessons get one.
--
-- Vectors are compared only under the embedding configuration that made them.
-- A change to an item's wording clears its vector, which the next brain pass
-- computes again.
ALTER TABLE public.brain_items
    ADD COLUMN embedding public.vector(768),
    ADD COLUMN embedding_fingerprint text;

CREATE FUNCTION public.brain_items_clear_stale_embedding() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.payload IS DISTINCT FROM OLD.payload
       AND NEW.embedding IS NOT DISTINCT FROM OLD.embedding THEN
        NEW.embedding := NULL;
        NEW.embedding_fingerprint := NULL;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER brain_items_clear_stale_embedding
    BEFORE UPDATE OF payload ON public.brain_items
    FOR EACH ROW EXECUTE FUNCTION public.brain_items_clear_stale_embedding();
