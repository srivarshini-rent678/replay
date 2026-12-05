// Package outbox publishes workflow events to Kafka (Redpanda) with the outbox
// pattern: each state change writes its event to the outbox table in the same
// transaction, and a relay publishes the table's rows later. An event is
// published if and only if its state change committed, at least once.
package outbox

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
)

// Topic receives every event, keyed by run ID.
const Topic = "replay.events"

// Event kinds.
const (
	WorkflowStarted   = "workflow.started"
	StepCompleted     = "step.completed"
	WorkflowWaiting   = "workflow.waiting"
	WorkflowCompleted = "workflow.completed"
	WorkflowFailed    = "workflow.failed"
)

// Add writes an event to the outbox, in tx. Its payload is data, as a JSON
// object, plus event_id, kind, run_id and time.
func Add(ctx context.Context, tx pgx.Tx, runID, kind string, data map[string]any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (event_id, run_id, kind, topic, payload)
		SELECT e, $1, $2, $3,
		       $4::jsonb || jsonb_build_object('event_id', e, 'kind', $2::text, 'run_id', $1::uuid, 'time', now())
		FROM gen_random_uuid() AS e`, runID, kind, Topic, payload)
	return err
}
