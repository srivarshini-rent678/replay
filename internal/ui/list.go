package ui

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// onlineWindow is how recently a worker must have said it is alive.
const onlineWindow = 10 * time.Second

// listLimit is how many runs the runs page shows.
const listLimit = 100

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
	Started     time.Time
	Duration    time.Duration // until the last event, or now while running
	History     miniStrip
}

// filters are the status filters, in the order the page shows them.
var filters = []string{"", "running", "waiting", "completed", "failed"}

// filter is a status filter and how many runs it shows.
type filter struct {
	Status string
	Count  int
}

func (o overview) filters() []filter {
	counts := []int{o.Running + o.Waiting + o.Completed + o.Failed, o.Running, o.Waiting, o.Completed, o.Failed}
	out := make([]filter, len(filters))
	for i, f := range filters {
		out[i] = filter{f, counts[i]}
	}
	return out
}

// runsPage is everything the runs page shows.
type runsPage struct {
	Overview overview
	Nav      string
	Active   bool
	Filters  []filter
	Status   string
	Runs     []runRow
	Before   string // the run this page starts after, if it is not the first
	Older    string // the run the next page starts after, if there is one
}

// loadRuns returns a page of runs, newest first: those created before the
// run before, if it is set.
func loadRuns(ctx context.Context, st store.Store, status, before string) ([]runRow, string, error) {
	rows, _ := st.DB.Query(ctx, `
		SELECT r.id::text, r.type, r.status,
		       CASE WHEN t.status = 'waiting' THEN coalesce('signal:' || t.wait_signal, 'timer') ELSE '' END,
		       coalesce((SELECT step_id FROM history_events h
		                 WHERE h.run_id = r.id AND step_id <> '' ORDER BY seq DESC LIMIT 1), ''),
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
		AND ($2 = '' OR (r.created_at, r.id) < (SELECT created_at, id FROM workflow_runs WHERE id::text = $2))
		ORDER BY r.created_at DESC, r.id DESC
		LIMIT $3`, status, before, listLimit+1)
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (runRow, error) {
		var r runRow
		err := row.Scan(&r.ID, &r.Workflow, &r.Status, &r.WaitingFor, &r.CurrentStep, &r.Started, &r.Duration)
		return r, err
	})
	if err != nil {
		return nil, "", err
	}
	var older string
	if len(runs) > listLimit {
		runs = runs[:listLimit]
		older = runs[listLimit-1].ID
	}
	ids := make([]string, len(runs))
	for i, r := range runs {
		ids[i] = r.ID
	}
	histories, err := loadHistories(ctx, st, `run_id::text = ANY($1)`, ids)
	if err != nil {
		return nil, "", err
	}
	byID := map[string][]lease{}
	for _, h := range histories {
		byID[h.ID] = h.Leases
	}
	for i := range runs {
		runs[i].History = mini(byID[runs[i].ID])
	}
	return runs, older, nil
}

// miniStrip is a run's history in 120 by 12 pixels: a segment per lease,
// hollow if the lease ran no step itself, and a vermilion seam where a lease
// was lost.
type miniStrip struct {
	Segments []miniSegment
	Seams    []float64
	Title    string
}

type miniSegment struct {
	X, W   float64
	Hollow bool
}

const (
	miniWidth = 120
	miniGap   = 4
)

func mini(leases []lease) miniStrip {
	var m miniStrip
	n := len(leases)
	if n == 0 {
		m.Title = "no history yet"
		return m
	}
	w := (miniWidth - float64(miniGap*(n-1))) / float64(n)
	lost := 0
	for i, l := range leases {
		x := float64(i) * (w + miniGap)
		hollow := true
		for _, e := range l.Events {
			if e.Kind == "step.completed" || e.Kind == "step.failed" {
				hollow = false
			}
		}
		m.Segments = append(m.Segments, miniSegment{X: x, W: w, Hollow: hollow})
		if i+1 < n && l.lost() {
			m.Seams = append(m.Seams, x+w+miniGap/2-1)
			lost++
		}
	}
	m.Title = plural(n, "lease", "leases")
	if lost > 0 {
		m.Title += ", " + plural(lost, "lost", "lost")
	}
	return m
}

// ago is how long ago t was, in short words.
func ago(t, now time.Time) string {
	d := now.Sub(t)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", max(int(d.Seconds()), 0))
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}
