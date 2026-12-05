-- Each run's W3C trace context: its trace ID and the ID of its root span. Every
-- worker that executes the run makes its step spans children of that span.
ALTER TABLE workflow_runs ADD COLUMN trace_parent text NOT NULL
    DEFAULT '00-' || md5(random()::text) || '-' || left(md5(random()::text), 16) || '-01';
