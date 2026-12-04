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
