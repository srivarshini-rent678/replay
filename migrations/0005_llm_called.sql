-- An LLM step can call the model many times. Only the kinds listed here happen
-- at most once per step.
DROP INDEX history_events_once;
CREATE UNIQUE INDEX history_events_once ON history_events (run_id, step_id, kind)
    WHERE kind IN ('step.completed', 'workflow.failed');
