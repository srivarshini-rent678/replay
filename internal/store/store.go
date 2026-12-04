// Package store reads and writes workflow runs and their history.
// Each method that changes state is one database transaction.
package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/internal/queue"
)

const (
	Running   = "running"
	Completed = "completed"
	Failed    = "failed"
)

type Store struct{ DB *pgxpool.Pool }

type Run struct {
	ID     string
	Type   string
	Status string
	Input  json.RawMessage
	Output json.RawMessage // nil until the run ends
}

// CreateRun adds a run for a worker to pick up and returns its ID.
func (s Store) CreateRun(ctx context.Context, workflowType string, input json.RawMessage) (string, error) {
	var id string
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx,
			`INSERT INTO workflow_runs (type, input) VALUES ($1, $2) RETURNING id`,
			workflowType, input).Scan(&id)
		if err != nil {
			return err
		}
		return queue.Enqueue(ctx, tx, id)
	})
	return id, err
}

// UnfinishedRuns returns the IDs of all running runs, oldest first.
func (s Store) UnfinishedRuns(ctx context.Context) ([]string, error) {
	rows, _ := s.DB.Query(ctx,
		`SELECT id::text FROM workflow_runs WHERE status = $1 ORDER BY created_at`, Running)
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s Store) GetRun(ctx context.Context, id string) (Run, error) {
	var r Run
	err := s.DB.QueryRow(ctx,
		`SELECT id, type, status, input, output FROM workflow_runs WHERE id = $1`, id).
		Scan(&r.ID, &r.Type, &r.Status, &r.Input, &r.Output)
	return r, err
}

// StepResults returns the saved result of every finished step, by step ID.
func (s Store) StepResults(ctx context.Context, runID string) (map[string]json.RawMessage, error) {
	rows, _ := s.DB.Query(ctx,
		`SELECT step_id, payload FROM history_events WHERE run_id = $1 AND kind = 'step.completed'`, runID)
	results := map[string]json.RawMessage{}
	var id string
	var payload json.RawMessage
	_, err := pgx.ForEachRow(rows, []any{&id, &payload}, func() error {
		results[id] = append(json.RawMessage(nil), payload...)
		return nil
	})
	return results, err
}

// SaveStep appends a finished step to the run's history. It fails if the step
// was already saved.
func (s Store) SaveStep(ctx context.Context, runID, stepID string, result json.RawMessage) error {
	_, err := s.DB.Exec(ctx, `
		INSERT INTO history_events (run_id, seq, step_id, kind, payload)
		SELECT $1::uuid, coalesce(max(seq), 0) + 1, $2::text, 'step.completed', $3::json
		FROM history_events WHERE run_id = $1::uuid`,
		runID, stepID, result)
	return err
}

// FinishRun sets a running run's final status and output.
func (s Store) FinishRun(ctx context.Context, id, status string, output json.RawMessage) error {
	tag, err := s.DB.Exec(ctx,
		`UPDATE workflow_runs SET status = $2, output = $3 WHERE id = $1 AND status = $4`,
		id, status, output, Running)
	if err == nil && tag.RowsAffected() == 0 {
		err = fmt.Errorf("run %s is not running", id)
	}
	return err
}
