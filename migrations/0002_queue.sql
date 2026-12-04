-- Each run has exactly one task.
ALTER TABLE tasks
    ALTER COLUMN status SET DEFAULT 'pending',
    ADD CHECK (status IN ('pending', 'leased', 'done')),
    ADD UNIQUE (run_id);

CREATE INDEX tasks_pending ON tasks (run_at) WHERE status = 'pending';
CREATE INDEX tasks_leased ON tasks (lease_expires_at) WHERE status = 'leased';

-- Runs started before the queue existed.
INSERT INTO tasks (run_id) SELECT id FROM workflow_runs WHERE status = 'running';
