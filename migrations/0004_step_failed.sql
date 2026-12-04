-- A step can also fail many times.
DROP INDEX history_events_once;
CREATE UNIQUE INDEX history_events_once ON history_events (run_id, step_id, kind)
    WHERE kind NOT IN ('lease.acquired', 'step.replayed', 'step.failed');
