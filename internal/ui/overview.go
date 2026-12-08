package ui

import (
	"context"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// timeRange is a choice of the overview's time range. A zero span means
// everything since the first run.
type timeRange struct {
	Name string
	Span time.Duration
}

var ranges = []timeRange{{"15m", 15 * time.Minute}, {"1h", time.Hour}, {"24h", 24 * time.Hour}, {"all", 0}}

const defaultRange = "1h"

// overviewPage is everything the overview shows.
type overviewPage struct {
	Overview   overview
	Nav        string
	Ranges     []timeRange
	Range      string
	Active     bool
	InRange    bool // some run has history in the range
	Steps      chart
	Crashes    chart
	Latency    chart
	InFlight   chart
	Recoveries []recovery // the last 5, of all time
}

// recovery is a lost lease and the lease that took over from it.
type recovery struct {
	RunID      string
	Step       string // where the new lease went on from history, if it did
	From, To   string // workers
	Lost       time.Time
	RecoveryIn time.Duration
}

// runHistory is a run's history, split by lease.
type runHistory struct {
	ID     string
	Leases []lease
}

// loadHistories returns the histories of the given runs. Payloads are kept
// only for lease.acquired, which the lease labels need.
func loadHistories(ctx context.Context, st store.Store, where string, arg any) ([]runHistory, error) {
	rows, _ := st.DB.Query(ctx, `
		SELECT run_id::text, seq, step_id, kind,
		       CASE WHEN kind = 'lease.acquired' THEN payload ELSE 'null' END, created_at
		FROM history_events WHERE `+where+`
		ORDER BY run_id, seq`, arg)
	var (
		runs   []runHistory
		events []store.Event
		last   string
	)
	flush := func() {
		if len(events) > 0 {
			runs = append(runs, runHistory{ID: last, Leases: splitLeases(events)})
		}
		events = nil
	}
	var id string
	var e store.Event
	_, err := pgx.ForEachRow(rows, []any{&id, &e.Seq, &e.StepID, &e.Kind, &e.Payload, &e.Time}, func() error {
		if id != last {
			flush()
			last = id
		}
		e.Payload = append([]byte(nil), e.Payload...)
		events = append(events, e)
		return nil
	})
	flush()
	return runs, err
}

// recoveries returns every lease that was lost, with the one that took over.
func recoveries(runs []runHistory) []recovery {
	var out []recovery
	for _, r := range runs {
		for i, l := range r.Leases[:max(len(r.Leases)-1, 0)] {
			if !l.lost() {
				continue
			}
			next := r.Leases[i+1]
			rec := recovery{RunID: r.ID, From: l.Worker, To: next.Worker, Lost: l.last().Time,
				RecoveryIn: next.Events[0].Time.Sub(l.last().Time)}
			for _, e := range next.Events {
				switch e.Kind {
				case "step.completed", "step.failed", "llm.called", "run.waiting":
					rec.Step, _, _ = strings.Cut(e.StepID, "#")
				}
				if rec.Step != "" {
					break
				}
			}
			out = append(out, rec)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Lost.After(out[j].Lost) })
	return out
}

// lastRecoveries returns the n latest lost leases of all time. Only the runs
// that lost a lease are read: those where a lease was acquired after an event
// that does not hand the run back (see lease.lost).
func lastRecoveries(ctx context.Context, st store.Store, n int) ([]recovery, error) {
	runs, err := loadHistories(ctx, st, `run_id IN (
		SELECT h.run_id FROM history_events h
		JOIN history_events p ON p.run_id = h.run_id AND p.seq = h.seq - 1
		WHERE h.kind = 'lease.acquired' AND h.seq > $1
		  AND p.kind NOT IN ('run.waiting', 'step.failed', 'workflow.failed'))`, 1)
	if err != nil {
		return nil, err
	}
	out := recoveries(runs)
	return out[:min(len(out), n)], nil
}

// zoom is the part of the range [from, to] that has activity: the first to
// the last event in it, with 5% to spare on each side, and 5 minutes at least.
func zoom(from, to time.Time, runs []runHistory) window {
	var first, last time.Time
	for _, r := range runs {
		for _, l := range r.Leases {
			for _, e := range l.Events {
				if e.Time.Before(from) || e.Time.After(to) {
					continue
				}
				if first.IsZero() || e.Time.Before(first) {
					first = e.Time
				}
				if e.Time.After(last) {
					last = e.Time
				}
			}
		}
	}
	if first.IsZero() {
		return window{from, to}
	}
	pad := last.Sub(first) / 20
	a, b := first.Add(-pad), last.Add(pad)
	if least := 5 * time.Minute; b.Sub(a) < least {
		mid := a.Add(b.Sub(a) / 2)
		a, b = mid.Add(-least/2), mid.Add(least/2)
	}
	if a.Before(from) {
		a, b = from, b.Add(from.Sub(a))
	}
	if b.After(to) {
		a, b = a.Add(-b.Sub(to)), to
	}
	if a.Before(from) {
		a = from
	}
	return window{a, b}
}

func loadOverviewPage(ctx context.Context, st store.Store, rangeName string, now time.Time) (overviewPage, error) {
	p := overviewPage{Nav: "overview", Ranges: ranges, Range: rangeName}
	var err error
	if p.Overview, err = loadOverview(ctx, st); err != nil {
		return p, err
	}
	p.Active = p.Overview.Running+p.Overview.Waiting > 0
	if p.Recoveries, err = lastRecoveries(ctx, st, 5); err != nil {
		return p, err
	}

	span := func(name string) time.Duration {
		for _, r := range ranges {
			if r.Name == name {
				return r.Span
			}
		}
		return 0
	}
	since := func(from time.Time) (bool, error) {
		var ok bool
		err := st.DB.QueryRow(ctx, `SELECT EXISTS (SELECT FROM history_events WHERE created_at >= $1)`, from).Scan(&ok)
		return ok, err
	}
	if p.Range == "" {
		p.Range = defaultRange
		if ok, err := since(now.Add(-span(defaultRange))); err != nil {
			return p, err
		} else if !ok {
			p.Range = "all"
		}
	}
	from := now.Add(-span(p.Range))
	if p.Range == "all" {
		var first *time.Time
		if err := st.DB.QueryRow(ctx, `SELECT min(created_at) FROM workflow_runs`).Scan(&first); err != nil {
			return p, err
		}
		from = now.Add(-time.Minute)
		if first != nil && first.Before(from) {
			from = *first
		}
	}
	if p.InRange, err = since(from); err != nil || !p.InRange {
		return p, err
	}

	runs, err := loadHistories(ctx, st,
		`run_id IN (SELECT run_id FROM history_events WHERE created_at >= $1)`, from)
	if err != nil {
		return p, err
	}
	var lost []recovery
	for _, r := range recoveries(runs) {
		if !r.Lost.Before(from) {
			lost = append(lost, r)
		}
	}

	spans, err := loadRunSpans(ctx, st, from)
	if err != nil {
		return p, err
	}
	w := zoom(from, now, runs)
	p.Steps = stepsChart(w, runs)
	var last *recovery
	if len(p.Recoveries) > 0 {
		last = &p.Recoveries[0]
	}
	p.Crashes = crashChart(w, lost, last, now)
	p.Latency = latencyChart(runs, from)
	p.InFlight = inFlightChart(w, spans, lost)
	return p, nil
}

// runSpan is when a run started and, if it has, when it ended.
type runSpan struct {
	Start time.Time
	End   *time.Time
}

// loadRunSpans returns the runs that were in flight at some time since from.
func loadRunSpans(ctx context.Context, st store.Store, from time.Time) ([]runSpan, error) {
	rows, _ := st.DB.Query(ctx, `
		WITH r AS (
			SELECT created_at,
			       CASE WHEN status = 'running' THEN NULL
			            ELSE coalesce((SELECT max(created_at) FROM history_events h WHERE h.run_id = r.id), created_at)
			       END AS ended
			FROM workflow_runs r)
		SELECT created_at, ended FROM r WHERE ended IS NULL OR ended >= $1`, from)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[runSpan])
}

// window is the time range the charts show.
type window struct{ From, To time.Time }

func (w window) frac(t time.Time) float64 {
	return math.Max(0, math.Min(1, float64(t.Sub(w.From))/float64(w.To.Sub(w.From))))
}

// waitName is what a wait step waits for, "Timer" or the signal's name with a
// capital, such as "Approval"; ok is false if the step does not wait. The SDK
// names these steps sleep and wait_for_<signal>.
func waitName(step string) (string, bool) {
	if step == "sleep" {
		return "Timer", true
	}
	if signal, ok := strings.CutPrefix(step, "wait_for_"); ok && signal != "" {
		return strings.ToUpper(signal[:1]) + signal[1:], true
	}
	return "", false
}

// stepDurations returns how long each executed step took, by step name, for
// the steps saved since from. Waits are left out: see waitDurations.
func stepDurations(runs []runHistory, from time.Time) map[string][]time.Duration {
	out := map[string][]time.Duration{}
	for _, r := range runs {
		for _, l := range r.Leases {
			starts := stepStarts(l)
			for _, e := range l.Events {
				name, _, _ := strings.Cut(e.StepID, "#")
				if _, wait := waitName(name); wait || e.Kind != "step.completed" || e.Time.Before(from) {
					continue
				}
				out[name] = append(out[name], e.Time.Sub(starts[e.Seq]))
			}
		}
	}
	return out
}

// waitDurations returns how long each wait that ended since from lasted, by
// what it waited for: from the run.waiting event to the step's completion, or,
// if the run never had to wait, the step's own time.
func waitDurations(runs []runHistory, from time.Time) map[string][]time.Duration {
	out := map[string][]time.Duration{}
	for _, r := range runs {
		waiting := map[string]time.Time{} // when each wait step first waited
		for _, l := range r.Leases {
			starts := stepStarts(l)
			for _, e := range l.Events {
				name, _, _ := strings.Cut(e.StepID, "#")
				label, wait := waitName(name)
				if !wait {
					continue
				}
				switch e.Kind {
				case "run.waiting":
					if _, ok := waiting[e.StepID]; !ok {
						waiting[e.StepID] = e.Time
					}
				case "step.completed":
					if e.Time.Before(from) {
						continue
					}
					start, ok := waiting[e.StepID]
					if !ok {
						start = starts[e.Seq]
					}
					out[label] = append(out[label], e.Time.Sub(start))
				}
			}
		}
	}
	return out
}

// percentile is the nearest-rank percentile of sorted durations.
func percentile(sorted []time.Duration, p float64) time.Duration {
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func sortedDurations(ds []time.Duration) []time.Duration {
	ds = slices.Clone(ds)
	slices.Sort(ds)
	return ds
}
