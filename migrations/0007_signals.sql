-- The signal a waiting task waits for; NULL if it waits for its timer.
ALTER TABLE tasks ADD COLUMN wait_signal text;

-- The step that received the signal; NULL until one does.
ALTER TABLE signals ADD COLUMN step_id text;
CREATE INDEX signals_unreceived ON signals (run_id, name, id) WHERE step_id IS NULL;
