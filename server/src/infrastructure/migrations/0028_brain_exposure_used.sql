-- Whether the answer relied on a Brain item it was shown.
--
-- The agent names the working-memory lines its answer followed. Only those
-- count as a use, and only those are judged by what followed: an item that
-- was shown but not used neither earns credit nor takes blame. Exposures
-- recorded before answers could name items keep their old meaning, used.
ALTER TABLE public.brain_item_exposures ADD COLUMN used boolean DEFAULT true NOT NULL;
ALTER TABLE public.brain_item_exposures ALTER COLUMN used SET DEFAULT false;
