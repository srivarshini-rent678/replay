package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// loadReport is what the database says about the runs of a load test.
type loadReport struct {
	Runs, Steps int

	// Checks: each must be 0.
	Lost       int // runs that did not complete
	WrongSteps int // completed runs without exactly Steps step results
	Duplicates int // step results saved more than once

	// Steps run again because a worker died before saving their result. Steps
	// run at least once, so these are allowed; they are counted from
	// loadtest_attempts, and should all be in runs that lost a lease.
	Reruns, RerunRuns, RerunRunsLostLease int

	Wall               time.Duration // first run created to last step saved
	StepsSaved         int
	StepP50, StepP99   time.Duration   // a step: from the event before it to its result
	RunP50, RunP99     time.Duration   // a run: its first event to its last
	QueueP50, QueueP99 time.Duration   // a run: created to its first event
	Recoveries         []time.Duration // per lost lease: its last event to the next lease
}

// ok reports whether no run was lost and no step was missing or duplicated.
func (r loadReport) ok() bool { return r.Lost == 0 && r.WrongSteps == 0 && r.Duplicates == 0 }

// verifyLoad checks the runs' history in the database and measures them.
func verifyLoad(ctx context.Context, st store.Store, ids []string, steps int) (loadReport, error) {
	r := loadReport{Runs: len(ids), Steps: steps}
	q := func(sql string, dest ...any) error {
		return st.DB.QueryRow(ctx, sql, ids).Scan(dest...)
	}
	err := q(`SELECT count(*) FROM unnest($1::uuid[]) AS t(id) LEFT JOIN workflow_runs r USING (id)
		WHERE r.status IS DISTINCT FROM 'completed'`, &r.Lost)
	if err == nil {
		err = q(`SELECT count(*) FROM (
			SELECT count(h.seq) AS n FROM workflow_runs r
			LEFT JOIN history_events h ON h.run_id = r.id AND h.kind = 'step.completed'
			WHERE r.id = ANY($1::uuid[]) AND r.status = 'completed' GROUP BY r.id) AS t
			WHERE n <> `+fmt.Sprint(steps), &r.WrongSteps)
	}
	if err == nil {
		err = q(`SELECT count(*) FROM (
			SELECT 1 FROM history_events WHERE run_id = ANY($1::uuid[]) AND kind = 'step.completed'
			GROUP BY run_id, step_id HAVING count(*) > 1) AS t`, &r.Duplicates)
	}
	if err == nil {
		err = q(`WITH lost AS (
				SELECT DISTINCT h.run_id::text AS run FROM history_events h
				JOIN history_events p ON p.run_id = h.run_id AND p.seq = h.seq - 1
				WHERE h.run_id = ANY($1::uuid[]) AND h.kind = 'lease.acquired'
				  AND p.kind NOT IN ('run.waiting', 'step.failed', 'workflow.failed')),
			again AS (
				SELECT left(key, 36) AS run, count(*) - 1 AS n FROM loadtest_attempts
				WHERE left(key, 36) = ANY($1::text[]) GROUP BY key HAVING count(*) > 1)
			SELECT coalesce(sum(n), 0), count(DISTINCT run),
			       count(DISTINCT run) FILTER (WHERE run IN (SELECT run FROM lost))
			FROM again`, &r.Reruns, &r.RerunRuns, &r.RerunRunsLostLease)
	}
	if err == nil {
		err = q(`WITH ev AS (
				SELECT kind, created_at - lag(created_at) OVER (PARTITION BY run_id ORDER BY seq) AS took
				FROM history_events WHERE run_id = ANY($1::uuid[]))
			SELECT count(*), coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY took), '0'),
			       coalesce(percentile_disc(0.99) WITHIN GROUP (ORDER BY took), '0')
			FROM ev WHERE kind = 'step.completed'`, &r.StepsSaved, &r.StepP50, &r.StepP99)
	}
	if err == nil {
		err = q(`WITH runs AS (
				SELECT r.created_at AS created, min(h.created_at) AS began, max(h.created_at) AS ended
				FROM workflow_runs r JOIN history_events h ON h.run_id = r.id
				WHERE r.id = ANY($1::uuid[]) GROUP BY r.id, r.created_at)
			SELECT coalesce(max(ended) - min(created), '0'),
			       coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY ended - began), '0'),
			       coalesce(percentile_disc(0.99) WITHIN GROUP (ORDER BY ended - began), '0'),
			       coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY began - created), '0'),
			       coalesce(percentile_disc(0.99) WITHIN GROUP (ORDER BY began - created), '0')
			FROM runs`, &r.Wall, &r.RunP50, &r.RunP99, &r.QueueP50, &r.QueueP99)
	}
	if err != nil {
		return r, fmt.Errorf("verify: %w", err)
	}
	rows, _ := st.DB.Query(ctx, `
		SELECT h.created_at - p.created_at FROM history_events h
		JOIN history_events p ON p.run_id = h.run_id AND p.seq = h.seq - 1
		WHERE h.run_id = ANY($1::uuid[]) AND h.kind = 'lease.acquired'
		  AND p.kind NOT IN ('run.waiting', 'step.failed', 'workflow.failed')
		ORDER BY 1`, ids)
	r.Recoveries, err = pgx.CollectRows(rows, pgx.RowTo[time.Duration])
	if err != nil {
		return r, fmt.Errorf("verify: %w", err)
	}
	return r, nil
}

func (r loadReport) print(w io.Writer) {
	check := func(n int) string {
		if n == 0 {
			return "0"
		}
		return fmt.Sprintf("%d   FAILED: must be 0", n)
	}
	fmt.Fprintf(w, "\nverified from the database\n")
	fmt.Fprintf(w, "  runs completed           %d/%d\n", r.Runs-r.Lost, r.Runs)
	fmt.Fprintf(w, "  lost runs                %s\n", check(r.Lost))
	fmt.Fprintf(w, "  runs without %2d steps    %s\n", r.Steps, check(r.WrongSteps))
	fmt.Fprintf(w, "  duplicate step results   %s\n", check(r.Duplicates))
	fmt.Fprintf(w, "  steps run again          %d, in %d runs, %d of which lost a lease (allowed: steps run at least once)\n",
		r.Reruns, r.RerunRuns, r.RerunRunsLostLease)
	secs := r.Wall.Seconds()
	fmt.Fprintf(w, "\nthroughput, first run created to last step saved: %.1fs\n", secs)
	if secs > 0 {
		fmt.Fprintf(w, "  %.1f runs/s, %.0f steps/s\n", float64(r.Runs)/secs, float64(r.StepsSaved)/secs)
	}
	fmt.Fprintf(w, "latency, from history timestamps\n")
	fmt.Fprintf(w, "  step, event before to result   p50 %s, p99 %s\n", short(r.StepP50), short(r.StepP99))
	fmt.Fprintf(w, "  run, first event to last       p50 %s, p99 %s\n", short(r.RunP50), short(r.RunP99))
	fmt.Fprintf(w, "  queued, created to first event p50 %s, p99 %s\n", short(r.QueueP50), short(r.QueueP99))
	fmt.Fprintf(w, "recovery, from a lost lease's last event to the next lease\n")
	if len(r.Recoveries) == 0 {
		fmt.Fprintf(w, "  no lease lost\n")
	}
	for _, d := range r.Recoveries {
		fmt.Fprintf(w, "  %s\n", short(d))
	}
}

// short formats d in milliseconds under a second, else in seconds.
func short(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
	}
	return fmt.Sprintf("%.2fs", d.Seconds())
}
