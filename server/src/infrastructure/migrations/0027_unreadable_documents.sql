-- When the server last found a cataloged file it may not read: denied by
-- its permissions, inside a folder it may not list, or locked by another
-- program. The document keeps its status and last indexed version, so
-- search still finds what it said; the mark clears once the file can be
-- read again, and a changed file is indexed again as usual.
ALTER TABLE public.project_documents ADD COLUMN unreadable_since timestamp with time zone;
