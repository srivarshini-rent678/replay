CREATE TABLE workflow_runs (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    type       text NOT NULL,
    status     text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'completed', 'failed')),
    input      jsonb NOT NULL DEFAULT 'null',
    output     jsonb,
    version    int NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Append-only. seq orders the events of one run.
CREATE TABLE history_events (
    run_id     uuid NOT NULL REFERENCES workflow_runs (id),
    seq        bigint NOT NULL,
    step_id    text NOT NULL,
    kind       text NOT NULL,
    payload    json, -- not jsonb: replay needs the exact text back
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, step_id, kind)
);

-- The tables below are not used yet.

CREATE TABLE tasks (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           uuid NOT NULL REFERENCES workflow_runs (id),
    status           text NOT NULL DEFAULT 'queued',
    lease_owner      text,
    lease_expires_at timestamptz,
    fencing_token    bigint NOT NULL DEFAULT 0,
    attempts         int NOT NULL DEFAULT 0,
    run_at           timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE timers (
    run_id   uuid NOT NULL REFERENCES workflow_runs (id),
    step_id  text NOT NULL,
    due_at   timestamptz NOT NULL,
    fired_at timestamptz,
    PRIMARY KEY (run_id, step_id)
);

CREATE TABLE signals (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id     uuid NOT NULL REFERENCES workflow_runs (id),
    name       text NOT NULL,
    payload    jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       uuid NOT NULL REFERENCES workflow_runs (id),
    kind         text NOT NULL,
    payload      jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
