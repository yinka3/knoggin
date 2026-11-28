-- A tool call whose work moved to the background when its run stopped. The
-- background item (tool handoffs) records how that work finished.
ALTER TABLE public.agent_tool_audits DROP CONSTRAINT agent_tool_audits_status_check;
ALTER TABLE public.agent_tool_audits
    ADD CONSTRAINT agent_tool_audits_status_check
    CHECK (status = ANY (ARRAY['started', 'succeeded', 'rejected', 'failed', 'handed_off']));
