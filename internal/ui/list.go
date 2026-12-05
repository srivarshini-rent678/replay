package ui

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// onlineWindow is how recently a worker must have said it is alive.
const onlineWindow = 10 * time.Second

// listLimit is how many runs the runs page shows.
const listLimit = 200

// overview is what the top bar and the summary line show.
type overview struct {
	WorkersOnline   int
	QueueDepth      int // runs ready for a worker
	Running         int // running and not waiting
	Waiting         int
	Completed       int
	Failed          int
	DuplicateSteps  int // steps completed more than once: must be 0
	LLMCallsAvoided int // LLM calls avoided by replay: LLM steps served from history
}

func loadOverview(ctx context.Context, st store.Store) (overview, error) {
	var o overview
	err := st.DB.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM workers WHERE seen_at > now() - $1::interval),
			(SELECT count(*) FROM tasks WHERE status = 'pending' AND run_at <= now()),
			(SELECT count(*) FROM workflow_runs r LEFT JOIN tasks t ON t.run_id = r.id
			 WHERE r.status = 'running' AND t.status IS DISTINCT FROM 'waiting'),
			(SELECT count(*) FROM tasks WHERE status = 'waiting'),
			(SELECT count(*) FROM workflow_runs WHERE status = 'completed'),
			(SELECT count(*) FROM workflow_runs WHERE status = 'failed'),
			(SELECT count(*) FROM (
				SELECT FROM history_events WHERE kind = 'step.completed'
				GROUP BY run_id, step_id HAVING count(*) > 1) d),
			(SELECT count(*) FROM history_events r
			 WHERE r.kind = 'step.replayed' AND EXISTS (
				SELECT FROM history_events c
				WHERE c.run_id = r.run_id AND c.step_id = r.step_id AND c.kind = 'llm.called'))`,
		onlineWindow).Scan(&o.WorkersOnline, &o.QueueDepth, &o.Running, &o.Waiting,
		&o.Completed, &o.Failed, &o.DuplicateSteps, &o.LLMCallsAvoided)
	return o, err
}

// runRow is a line of the runs table.
type runRow struct {
	ID          string
	Workflow    string
	Status      string
	WaitingFor  string
	CurrentStep string // of the latest event that has one
	Leases      int
	Started     time.Time
	Duration    time.Duration // until the last event, or now while running
}

// filters are the status filters, in the order the page shows them.
var filters = []string{"", "running", "waiting", "completed", "failed"}

func loadRuns(ctx context.Context, st store.Store, status string) ([]runRow, error) {
	rows, _ := st.DB.Query(ctx, `
		SELECT r.id, r.type, r.status,
		       CASE WHEN t.status = 'waiting' THEN coalesce('signal:' || t.wait_signal, 'timer') ELSE '' END,
		       coalesce((SELECT step_id FROM history_events h
		                 WHERE h.run_id = r.id AND step_id <> '' ORDER BY seq DESC LIMIT 1), ''),
		       (SELECT count(*) FROM history_events h WHERE h.run_id = r.id AND kind = 'lease.acquired'),
		       r.created_at,
		       CASE WHEN r.status = 'running' THEN now()
		            ELSE coalesce((SELECT max(created_at) FROM history_events h WHERE h.run_id = r.id), r.created_at)
		       END - r.created_at
		FROM workflow_runs r LEFT JOIN tasks t ON t.run_id = r.id
		WHERE CASE $1
			WHEN 'running' THEN r.status = 'running' AND t.status IS DISTINCT FROM 'waiting'
			WHEN 'waiting' THEN t.status = 'waiting'
			WHEN '' THEN true
			ELSE r.status = $1
		END
		ORDER BY r.created_at DESC, r.id
		LIMIT $2`, status, listLimit)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[runRow])
}
