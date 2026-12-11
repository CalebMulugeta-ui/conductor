-- The workflow's trace context (propagation headers, copied from WorkflowExecutionStarted when the task is
-- created). Travels with the task like a message header, so dispatch hands it to the worker without
-- reading history (SPEC §8).
ALTER TABLE tasks ADD COLUMN trace_context jsonb;
