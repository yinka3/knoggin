-- The Brain no longer learns procedures (a sequence of tool steps for a kind
-- of question).
--
-- Measured on the agent scenario harness, runs answered the same with and
-- without a procedure shown: every model got every decision question right
-- either way, and read the user's messages whenever only they held the
-- reason. A procedure only added tool calls. Existing procedures go with
-- their exposures and supports.
DELETE FROM public.brain_items WHERE layer = 'procedure';

ALTER TABLE public.brain_items DROP CONSTRAINT brain_items_layer_check;
ALTER TABLE public.brain_items ADD CONSTRAINT brain_items_layer_check CHECK (
    layer = ANY (ARRAY['vocabulary', 'track_record', 'user_model'])
);
