// Package queue hands out tasks to workers. Each workflow run has one task.
package queue

import (
	"context"
	"errors"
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
	TaskID int64
	RunID  string
	Token  int64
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
		RETURNING id, run_id, fencing_token`, workerID, d).
		Scan(&l.TaskID, &l.RunID, &l.Token)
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

// Empty reports whether every task is done.
func Empty(ctx context.Context, db DB) (bool, error) {
	var empty bool
	err := db.QueryRow(ctx, `SELECT NOT EXISTS (SELECT FROM tasks WHERE status <> 'done')`).Scan(&empty)
	return empty, err
}
