-- A run can be leased, and its steps replayed, many times. Everything else
-- still happens at most once per step.
ALTER TABLE history_events DROP CONSTRAINT history_events_run_id_step_id_kind_key;
CREATE UNIQUE INDEX history_events_once ON history_events (run_id, step_id, kind)
    WHERE kind NOT IN ('lease.acquired', 'step.replayed');
