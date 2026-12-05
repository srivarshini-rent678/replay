-- A run that waits for its timer holds no lease: its task is 'waiting' until a
-- poller returns it to the queue.
ALTER TABLE tasks DROP CONSTRAINT tasks_status_check;
ALTER TABLE tasks ADD CHECK (status IN ('pending', 'leased', 'waiting', 'done'));

-- fired_at is set when the sleep step completes.
CREATE INDEX timers_due ON timers (due_at) WHERE fired_at IS NULL;
