// Package store reads and writes workflow runs and their history.
// Each method that changes state is one database transaction.
package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/internal/outbox"
	"github.com/srivarshini-rent678/replay/internal/queue"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

const (
	Running   = "running"
	Completed = "completed"
	Failed    = "failed"
)

type Store struct{ DB *pgxpool.Pool }

type Run struct {
	ID     string          `json:"id"`
	Type   string          `json:"workflow"`
	Status string          `json:"status"`
	Input  json.RawMessage `json:"input"`
	Output json.RawMessage `json:"output,omitempty"` // nil until the run ends
	// "timer" or "signal:<name>" while the run waits, and empty otherwise.
	WaitingFor string    `json:"waiting_for,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	// The run's W3C trace context, with the trace ID and the root span's ID.
	TraceParent string `json:"trace_parent"`
	// The version of the workflow's code that the run was started with.
	Version int `json:"version"`
}

// CreateRun adds a run of version 1 of a workflow for a worker to pick up, and
// returns its ID.
func (s Store) CreateRun(ctx context.Context, workflowType string, input json.RawMessage) (string, error) {
	return s.CreateVersionedRun(ctx, workflowType, 1, input)
}

// CreateVersionedRun adds a run of the given version of a workflow for a worker
// to pick up, and returns its ID. A worker runs it only if it has the same
// version of the workflow.
func (s Store) CreateVersionedRun(ctx context.Context, workflowType string, version int, input json.RawMessage) (string, error) {
	var id string
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx,
			`INSERT INTO workflow_runs (type, input, version) VALUES ($1, $2, $3) RETURNING id`,
			workflowType, input, version).Scan(&id)
		if err != nil {
			return err
		}
		if err := queue.Enqueue(ctx, tx, id); err != nil {
			return err
		}
		return outbox.Add(ctx, tx, id, outbox.WorkflowStarted, map[string]any{"workflow": workflowType, "input": input})
	})
	return id, err
}

// Claim leases the next due task to a worker and records the lease in the run's
// history. It returns nil if no task is due.
//
// Events between one lease.acquired and the next were all written under the
// first lease, because writes from a lost lease are rejected.
func (s Store) Claim(ctx context.Context, workerID string, d time.Duration) (*queue.Lease, error) {
	var l *queue.Lease
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var err error
		l, err = queue.Claim(ctx, tx, workerID, d)
		if err != nil || l == nil {
			return err
		}
		payload, err := json.Marshal(map[string]any{"worker_id": workerID, "fencing_token": l.Token})
		if err != nil {
			return err
		}
		return appendEvent(ctx, tx, l.RunID, "", "lease.acquired", payload)
	})
	return l, err
}

const selectRuns = `
	SELECT r.id, r.type, r.status, r.input, r.output,
	       CASE WHEN t.status = 'waiting' THEN coalesce('signal:' || t.wait_signal, 'timer') ELSE '' END,
	       r.created_at, r.trace_parent, r.version
	FROM workflow_runs r LEFT JOIN tasks t ON t.run_id = r.id`

// WorkerSeen records that a worker is alive.
func (s Store) WorkerSeen(ctx context.Context, id string) error {
	_, err := s.DB.Exec(ctx, `
		INSERT INTO workers (id, seen_at) VALUES ($1, now())
		ON CONFLICT (id) DO UPDATE SET seen_at = now()`, id)
	return err
}

// WorkerGone records that a worker has stopped.
func (s Store) WorkerGone(ctx context.Context, id string) error {
	_, err := s.DB.Exec(ctx, `DELETE FROM workers WHERE id = $1`, id)
	return err
}

// GetRun returns the run, or ErrNotFound.
func (s Store) GetRun(ctx context.Context, id string) (Run, error) {
	rows, _ := s.DB.Query(ctx, selectRuns+` WHERE r.id = $1`, id)
	r, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Run])
	return r, notFound(err)
}

// ListRuns returns the latest runs, newest first.
func (s Store) ListRuns(ctx context.Context, limit int) ([]Run, error) {
	rows, _ := s.DB.Query(ctx, selectRuns+` ORDER BY r.created_at DESC, r.id LIMIT $1`, limit)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Run])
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

// Event is one entry in a run's history.
type Event struct {
	Seq     int64           `json:"seq"`
	StepID  string          `json:"step_id,omitempty"` // empty if the event is about the whole run
	Kind    string          `json:"kind"`
	Payload json.RawMessage `json:"payload"`
	Time    time.Time       `json:"time"`
}

// History returns the run's events, oldest first.
func (s Store) History(ctx context.Context, runID string) ([]Event, error) {
	rows, _ := s.DB.Query(ctx,
		`SELECT seq, step_id, kind, payload, created_at FROM history_events WHERE run_id = $1 ORDER BY seq`, runID)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Event])
}

// SaveStep appends a finished step to the run's history. It fails if the step
// was already saved or the lease is lost.
func (s Store) SaveStep(ctx context.Context, l queue.Lease, stepID string, result json.RawMessage) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := l.ResetAttempts(ctx, tx); err != nil {
			return err
		}
		return completeStep(ctx, tx, l.RunID, stepID, result)
	})
}

// StepReplayed records that a worker took a step's result from history.
func (s Store) StepReplayed(ctx context.Context, l queue.Lease, stepID string) error {
	return s.record(ctx, l, stepID, "step.replayed")
}

// LLMCalled records a call to a language model, before it is made.
func (s Store) LLMCalled(ctx context.Context, l queue.Lease, stepID string) error {
	return s.record(ctx, l, stepID, "llm.called")
}

// LLMReplied records the tokens of an LLM reply and returns the tokens the run's
// replies have used in all.
func (s Store) LLMReplied(ctx context.Context, l queue.Lease, stepID string, tokens int) (used int, err error) {
	payload, err := json.Marshal(map[string]int{"tokens": tokens})
	if err != nil {
		return 0, err
	}
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := l.Fence(ctx, tx); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, l.RunID, stepID, "llm.replied", payload); err != nil {
			return err
		}
		used, err = tokensUsed(ctx, tx, l.RunID)
		return err
	})
	return used, err
}

// TokensUsed returns the tokens the run's LLM replies have used so far.
func (s Store) TokensUsed(ctx context.Context, runID string) (int, error) {
	return tokensUsed(ctx, s.DB, runID)
}

func tokensUsed(ctx context.Context, db queue.DB, runID string) (int, error) {
	var used int
	err := db.QueryRow(ctx, `
		SELECT coalesce(sum((payload->>'tokens')::int), 0) FROM history_events
		WHERE run_id = $1 AND kind = 'llm.replied'`, runID).Scan(&used)
	return used, err
}

func (s Store) record(ctx context.Context, l queue.Lease, stepID, kind string) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := l.Fence(ctx, tx); err != nil {
			return err
		}
		return appendEvent(ctx, tx, l.RunID, stepID, kind, nil)
	})
}

// Sleep starts the step's timer, due d from now, unless it was started before,
// and returns when it is due. If it is due, Sleep completes the step.
func (s Store) Sleep(ctx context.Context, l queue.Lease, stepID string, d time.Duration) (due time.Time, fired bool, err error) {
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := l.ResetAttempts(ctx, tx); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO timers (run_id, step_id, due_at) VALUES ($1, $2, now() + $3::interval)
			ON CONFLICT DO NOTHING`, l.RunID, stepID, d)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `SELECT due_at, due_at <= now() FROM timers WHERE run_id = $1 AND step_id = $2`,
			l.RunID, stepID).Scan(&due, &fired)
		if err != nil || !fired {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE timers SET fired_at = now() WHERE run_id = $1 AND step_id = $2`, l.RunID, stepID)
		if err != nil {
			return err
		}
		return completeStep(ctx, tx, l.RunID, stepID, json.RawMessage("null"))
	})
	return due, fired, err
}

// Suspend releases a run that waits for its timer or a signal. If the signal
// arrived after the run looked for it, the run goes straight back to the queue.
func (s Store) Suspend(ctx context.Context, l queue.Lease, waiting *workflow.Waiting) error {
	event := map[string]any{"step_id": waiting.StepID, "until": waiting.Until}
	if waiting.Signal != "" {
		event = map[string]any{"step_id": waiting.StepID, "signal": waiting.Signal}
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		// SendSignal locks the task too, so the check below sees every signal
		// that is not sent after the task starts waiting.
		if err := l.Fence(ctx, tx); err != nil {
			return err
		}
		if waiting.Signal != "" {
			var arrived bool
			err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM signals WHERE run_id = $1 AND name = $2 AND step_id IS NULL)`,
				l.RunID, waiting.Signal).Scan(&arrived)
			if err != nil || arrived {
				return cmp.Or(err, l.Requeue(ctx, tx))
			}
		}
		if err := l.Wait(ctx, tx, waiting.Signal); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, l.RunID, waiting.StepID, "run.waiting", payload); err != nil {
			return err
		}
		return outbox.Add(ctx, tx, l.RunID, outbox.WorkflowWaiting, event)
	})
}

// ReceiveSignal takes the oldest signal with the given name that no step has
// received yet, and saves its payload as the step's result. It returns false if
// there is none.
func (s Store) ReceiveSignal(ctx context.Context, l queue.Lease, stepID, name string) (payload json.RawMessage, ok bool, err error) {
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := l.ResetAttempts(ctx, tx); err != nil {
			return err
		}
		var id int64
		err := tx.QueryRow(ctx, `
			SELECT id, coalesce(payload, 'null') FROM signals
			WHERE run_id = $1 AND name = $2 AND step_id IS NULL
			ORDER BY id LIMIT 1 FOR UPDATE`, l.RunID, name).Scan(&id, &payload)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		ok = true
		if _, err := tx.Exec(ctx, `UPDATE signals SET step_id = $2 WHERE id = $1`, id, stepID); err != nil {
			return err
		}
		return completeStep(ctx, tx, l.RunID, stepID, payload)
	})
	return payload, ok, err
}

var (
	ErrNotFound = errors.New("run not found")
	ErrFinished = errors.New("run has finished")
)

// SendSignal stores a signal for a run and, if the run waits for it, returns
// the run to the queue. An empty payload is sent as null.
func (s Store) SendSignal(ctx context.Context, runID, name string, payload json.RawMessage) error {
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		// The lock orders this with Suspend and with the run finishing.
		var status string
		err := tx.QueryRow(ctx, `
			SELECT r.status FROM workflow_runs r JOIN tasks t ON t.run_id = r.id
			WHERE r.id = $1 FOR UPDATE OF t`, runID).Scan(&status)
		if err != nil {
			return notFound(err)
		}
		if status != Running {
			return fmt.Errorf("%w: it is %s", ErrFinished, status)
		}
		_, err = tx.Exec(ctx, `INSERT INTO signals (run_id, name, payload) VALUES ($1, $2, $3)`, runID, name, payload)
		if err != nil {
			return err
		}
		return queue.WakeSignal(ctx, tx, runID, name)
	})
}

// notFound turns the errors for a missing run, or a malformed run ID, into
// ErrNotFound.
func notFound(err error) error {
	var pgErr *pgconn.PgError
	if errors.Is(err, pgx.ErrNoRows) || errors.As(err, &pgErr) && pgErr.Code == "22P02" {
		return ErrNotFound
	}
	return err
}

// FailStep records a failed attempt at a step. The run is retried after a
// backoff or fails with the given output, if the step has no attempts left or
// went over the token budget.
func (s Store) FailStep(ctx context.Context, l queue.Lease, failure *workflow.StepError, backoffBase time.Duration, output json.RawMessage) (retry bool, err error) {
	payload := failurePayload(failure.Err, failure.Stack)
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var err error
		if errors.Is(failure, workflow.ErrTokenBudget) {
			err = l.Fence(ctx, tx)
		} else {
			retry, err = l.Retry(ctx, tx, backoffBase)
		}
		if err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, l.RunID, failure.StepID, "step.failed", payload); err != nil || retry {
			return err
		}
		return finishRun(ctx, tx, l, Failed, output)
	})
	return retry, err
}

// CompleteRun saves the output of a run that succeeded.
func (s Store) CompleteRun(ctx context.Context, l queue.Lease, output json.RawMessage) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		return finishRun(ctx, tx, l, Completed, output)
	})
}

// FailRun ends a run whose workflow function returned an error or panicked.
// stack is empty unless it panicked.
func (s Store) FailRun(ctx context.Context, l queue.Lease, failure error, stack string, output json.RawMessage) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := finishRun(ctx, tx, l, Failed, output); err != nil {
			return err
		}
		return appendEvent(ctx, tx, l.RunID, "", "workflow.failed", failurePayload(failure, stack))
	})
}

func failurePayload(failure error, stack string) json.RawMessage {
	event := map[string]string{"error": failure.Error()}
	if stack != "" {
		event["stack"] = stack
	}
	payload, _ := json.Marshal(event) // cannot fail
	return payload
}

// finishRun sets the run's final status and output, and finishes its task.
func finishRun(ctx context.Context, tx pgx.Tx, l queue.Lease, status string, output json.RawMessage) error {
	if err := l.Done(ctx, tx); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`UPDATE workflow_runs SET status = $2, output = $3 WHERE id = $1`, l.RunID, status, output)
	if err != nil {
		return err
	}
	kind := outbox.WorkflowCompleted
	if status == Failed {
		kind = outbox.WorkflowFailed
	}
	return outbox.Add(ctx, tx, l.RunID, kind, map[string]any{"output": output})
}

// completeStep saves a step's result in history and in the outbox.
func completeStep(ctx context.Context, tx pgx.Tx, runID, stepID string, result json.RawMessage) error {
	if err := appendEvent(ctx, tx, runID, stepID, "step.completed", result); err != nil {
		return err
	}
	return outbox.Add(ctx, tx, runID, outbox.StepCompleted, map[string]any{"step_id": stepID, "result": result})
}

func appendEvent(ctx context.Context, tx pgx.Tx, runID, stepID, kind string, payload json.RawMessage) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO history_events (run_id, seq, step_id, kind, payload)
		SELECT $1::uuid, coalesce(max(seq), 0) + 1, $2::text, $3::text, $4::json
		FROM history_events WHERE run_id = $1::uuid`,
		runID, stepID, kind, payload)
	return err
}
