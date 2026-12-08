-- Every time a load-test step starts its work, keyed by the step's idempotency
-- key. Steps run at least once, so a key here twice is a step that ran again
-- after a crash: allowed, and counted by `replay loadtest`.
CREATE TABLE loadtest_attempts (
    key    text NOT NULL,
    worker text NOT NULL,
    at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX loadtest_attempts_key ON loadtest_attempts (key);
