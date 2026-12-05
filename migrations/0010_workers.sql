-- Workers say they are alive every few seconds, for the run viewer.
CREATE TABLE workers (
    id      text PRIMARY KEY,
    seen_at timestamptz NOT NULL
);
