// Package queue hands out tasks to workers. Each workflow run has one task.
package queue

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB is a connection pool or a transaction.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Lease is one worker's temporary claim on a task. Token goes up by one each
// time the task is claimed.
type Lease struct {
	TaskID   int64
	RunID    string
	Token    int64
	Attempts int // failed attempts at the run's current step
}

// Enqueue adds a run's task, ready to be claimed.
func Enqueue(ctx context.Context, db DB, runID string) error {
	_, err := db.Exec(ctx, `INSERT INTO tasks (run_id) VALUES ($1)`, runID)
	return err
}

// Claim leases the task that has been due longest, or returns nil if none is
// due. SKIP LOCKED makes concurrent workers pick different tasks instead of
// waiting for each other.
func Claim(ctx context.Context, db DB, workerID string, d time.Duration) (*Lease, error) {
	var l Lease
	err := db.QueryRow(ctx, `
		UPDATE tasks
		SET status = 'leased', lease_owner = $1, lease_expires_at = now() + $2::interval,
		    fencing_token = fencing_token + 1
		WHERE id = (
			SELECT id FROM tasks
			WHERE status = 'pending' AND run_at <= now()
			ORDER BY run_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, run_id, fencing_token, attempts`, workerID, d).
		Scan(&l.TaskID, &l.RunID, &l.Token, &l.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &l, err
}

// ErrLeaseLost means the lease has expired, so the task may already belong to
// another worker.
var ErrLeaseLost = errors.New("lease lost")

// update changes the task only while the lease is still valid. Every write a
// worker makes to its task goes through here.
func (l Lease) update(ctx context.Context, db DB, set string, args ...any) error {
	tag, err := db.Exec(ctx, `UPDATE tasks SET `+set+`
		WHERE id = $1 AND fencing_token = $2 AND status = 'leased' AND lease_expires_at > now()`,
		append([]any{l.TaskID, l.Token}, args...)...)
	if err == nil && tag.RowsAffected() == 0 {
		err = ErrLeaseLost
	}
	return err
}

// Fence locks the task and fails with ErrLeaseLost if the lease is no longer
// valid. Run it first in the transaction of every history write: a stale
// worker's write then rolls back, and nobody can claim the task until a valid
// one commits.
func (l Lease) Fence(ctx context.Context, tx pgx.Tx) error {
	return l.update(ctx, tx, `fencing_token = fencing_token`)
}

// Extend makes the lease last for d from now.
func (l Lease) Extend(ctx context.Context, db DB, d time.Duration) error {
	return l.update(ctx, db, `lease_expires_at = now() + $3::interval`, d)
}

// ResetAttempts is a Fence that also starts the next step's attempts from zero.
func (l Lease) ResetAttempts(ctx context.Context, tx pgx.Tx) error {
	return l.update(ctx, tx, `attempts = 0`)
}

// Retry counts a failed attempt at the current step. If the step has attempts
// left, the task goes back to pending after a backoff; otherwise Retry returns
// false and the worker keeps the task.
func (l Lease) Retry(ctx context.Context, tx pgx.Tx, base time.Duration) (bool, error) {
	if err := l.update(ctx, tx, `attempts = attempts + 1`); err != nil {
		return false, err
	}
	var attempts int
	err := tx.QueryRow(ctx, `SELECT attempts FROM tasks WHERE id = $1`, l.TaskID).Scan(&attempts)
	if err != nil || attempts >= MaxAttempts {
		return false, err
	}
	return true, l.update(ctx, tx, `status = 'pending', run_at = now() + $3::interval`,
		backoff(base, attempts))
}

// MaxAttempts is how many times a step may fail before its run fails.
const MaxAttempts = 5

const maxBackoff = time.Minute

// backoff doubles base after each failed attempt, up to maxBackoff, and picks a
// random delay up to that (full jitter), so failed runs don't retry in step.
func backoff(base time.Duration, attempts int) time.Duration {
	d := base
	for i := 1; i < attempts && d < maxBackoff; i++ {
		d *= 2
	}
	return time.Duration(rand.Int64N(int64(min(d, maxBackoff)) + 1))
}

// Wait releases the task until the named signal arrives (see WakeSignal) or,
// if signal is empty, until the run's timer is due (see WakeTimers).
func (l Lease) Wait(ctx context.Context, db DB, signal string) error {
	return l.update(ctx, db, `status = 'waiting', wait_signal = nullif($3, '')`, signal)
}

// Requeue releases the task, ready to be claimed again.
func (l Lease) Requeue(ctx context.Context, db DB) error {
	return l.update(ctx, db, `status = 'pending', run_at = now()`)
}

// WakeSignal returns the run's task to the queue if it waits for the signal.
func WakeSignal(ctx context.Context, db DB, runID, signal string) error {
	_, err := db.Exec(ctx, `
		UPDATE tasks SET status = 'pending', run_at = now(), wait_signal = NULL
		WHERE run_id = $1 AND status = 'waiting' AND wait_signal = $2`, runID, signal)
	return err
}

// WakeTimers returns the waiting tasks whose timer is due to the queue, and
// reports how many.
func WakeTimers(ctx context.Context, db DB) (int64, error) {
	tag, err := db.Exec(ctx, `
		UPDATE tasks SET status = 'pending', run_at = now()
		WHERE status = 'waiting' AND wait_signal IS NULL AND run_id IN (
			SELECT run_id FROM timers WHERE fired_at IS NULL AND due_at <= now()
		)`)
	return tag.RowsAffected(), err
}

// Done marks the task as finished for good.
func (l Lease) Done(ctx context.Context, db DB) error {
	return l.update(ctx, db, `status = 'done'`)
}

// Reap returns tasks with expired leases to pending and reports how many.
func Reap(ctx context.Context, db DB) (int64, error) {
	tag, err := db.Exec(ctx, `
		UPDATE tasks SET status = 'pending'
		WHERE id IN (
			SELECT id FROM tasks
			WHERE status = 'leased' AND lease_expires_at <= now()
			FOR UPDATE SKIP LOCKED
		)`)
	return tag.RowsAffected(), err
}

// Idle reports whether every task is done or waits for a signal. Until a
// signal is sent, no worker has anything to do.
func Idle(ctx context.Context, db DB) (bool, error) {
	var idle bool
	err := db.QueryRow(ctx, `
		SELECT NOT EXISTS (
			SELECT FROM tasks
			WHERE status IN ('pending', 'leased') OR (status = 'waiting' AND wait_signal IS NULL)
		)`).Scan(&idle)
	return idle, err
}
