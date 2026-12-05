package ui

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// runView is everything the run page shows.
type runView struct {
	Overview overview
	Nav      string
	Run      store.Run
	Version  int
	Saved    string // what replay saved this run, in words
	TraceURL string
	Strip    strip
	Journal  []journalRow
	Active   bool // the page refreshes itself while the run is not over
}

// journalRow is a line of the journal: one history event.
type journalRow struct {
	Seq      int64
	Step     string
	Kind     string
	Lease    string // worker · token
	Duration string
	Preview  string
	Failure  bool
	Detail   detail
}

// detail is what the side panel shows for a journal row.
type detail struct {
	Input   string
	Output  string
	Attempt string
	Worker  string
	Token   string
	Key     string // idempotency key
	Origin  string // "executed" or "from history", for step results
}

// lease is the events written under one lease, starting with lease.acquired.
type lease struct {
	Worker string
	Token  int64
	Events []store.Event
}

func (l lease) label() string     { return fmt.Sprintf("%s · token %d", l.Worker, l.Token) }
func (l lease) last() store.Event { return l.Events[len(l.Events)-1] }

// lost reports whether the lease ended without handing the run back: its
// worker crashed, or froze past the lease.
func (l lease) lost() bool {
	switch l.last().Kind {
	case "run.waiting", "step.failed", "workflow.failed":
		return false
	}
	return true
}

func loadRun(ctx context.Context, st store.Store, id string) (runView, error) {
	v := runView{Nav: "runs"}
	var err error
	if v.Run, err = st.GetRun(ctx, id); err != nil {
		return v, err
	}
	if err := st.DB.QueryRow(ctx, `SELECT version FROM workflow_runs WHERE id = $1`, id).Scan(&v.Version); err != nil {
		return v, err
	}
	history, err := st.History(ctx, id)
	if err != nil {
		return v, err
	}
	if v.Overview, err = loadOverview(ctx, st); err != nil {
		return v, err
	}
	v.Active = v.Run.Status == store.Running
	if parts := strings.Split(v.Run.TraceParent, "-"); len(parts) == 4 {
		v.TraceURL = "http://localhost:16686/trace/" + parts[1]
	}

	leases := splitLeases(history)
	now := time.Now()
	v.Saved = saved(history)
	v.Journal = journal(v.Run, leases)
	v.Strip = layout(v.Run, leases, now)
	return v, nil
}

// splitLeases groups the history by the lease each event was written under.
// Writes from a lost lease are rejected, so every event after a lease.acquired
// belongs to that lease.
func splitLeases(history []store.Event) []lease {
	var leases []lease
	for _, e := range history {
		if e.Kind == "lease.acquired" {
			var p struct {
				WorkerID     string `json:"worker_id"`
				FencingToken int64  `json:"fencing_token"`
			}
			json.Unmarshal(e.Payload, &p)
			leases = append(leases, lease{Worker: p.WorkerID, Token: p.FencingToken})
		}
		if len(leases) == 0 {
			leases = append(leases, lease{Worker: "?"}) // history from before leases
		}
		leases[len(leases)-1].Events = append(leases[len(leases)-1].Events, e)
	}
	return leases
}

// saved says what replay saved: for each LLM step, how often the model was
// called and how often the step was served from history; then how many steps
// came from history in all.
func saved(history []store.Event) string {
	var llmSteps []string // in the order of their first call
	calls := map[string]int{}
	names := map[string]int{} // LLM steps by name, to tell repeated names apart
	for _, e := range history {
		if e.Kind == "llm.called" {
			if calls[e.StepID] == 0 {
				llmSteps = append(llmSteps, e.StepID)
				name, _, _ := strings.Cut(e.StepID, "#")
				names[name]++
			}
			calls[e.StepID]++
		}
	}
	replayed := map[string]int{}
	steps := 0
	for _, e := range history {
		if e.Kind == "step.replayed" {
			replayed[e.StepID]++
			steps++
		}
	}
	var parts []string
	for _, id := range llmSteps {
		label, _, _ := strings.Cut(id, "#")
		if names[label] > 1 {
			label = id
		}
		part := label + ": " + plural(calls[id], "call", "calls")
		if n := replayed[id]; n > 0 {
			part += fmt.Sprintf(", served from history %d×", n)
		}
		parts = append(parts, part)
	}
	if steps > 0 {
		parts = append(parts, plural(steps, "step", "steps")+" from history")
	}
	if len(parts) == 0 {
		return "nothing replayed"
	}
	return strings.Join(parts, " · ")
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// stepStarts returns, for each event in the lease that ends a step, when the
// step started: at the lease's previous event that is not about the step.
func stepStarts(l lease) map[int64]time.Time {
	starts := map[int64]time.Time{}
	current, start := "", l.Events[0].Time
	prev := start
	for _, e := range l.Events {
		if e.StepID != current {
			current, start = e.StepID, prev
		}
		starts[e.Seq] = start
		prev = e.Time
	}
	return starts
}

func journal(run store.Run, leases []lease) []journalRow {
	var rows []journalRow
	failures := map[string]int{} // failed attempts so far, by step
	results := map[string]json.RawMessage{}
	for _, l := range leases {
		for _, e := range l.Events {
			if e.Kind == "step.completed" {
				results[e.StepID] = e.Payload
			}
		}
	}
	for i, l := range leases {
		starts := stepStarts(l)
		for _, e := range l.Events {
			r := journalRow{
				Seq: e.Seq, Step: e.StepID, Kind: e.Kind, Lease: l.label(),
				Preview: preview(e.Payload),
				Failure: e.Kind == "step.failed" || e.Kind == "workflow.failed",
				Detail: detail{
					Output: pretty(e.Payload),
					Worker: l.Worker,
					Token:  fmt.Sprint(l.Token),
				},
			}
			switch e.Kind {
			case "step.completed", "step.failed", "step.replayed":
				r.Duration = formatDuration(e.Time.Sub(starts[e.Seq]))
			case "run.waiting":
				end := time.Now()
				if i+1 < len(leases) {
					end = leases[i+1].Events[0].Time
				}
				r.Duration = formatDuration(end.Sub(e.Time))
			}
			if e.StepID == "" {
				r.Detail.Input = pretty(run.Input)
			} else {
				r.Detail.Input = "Not recorded: a step saves only its result."
				r.Detail.Key = run.ID + ":" + e.StepID
			}
			switch e.Kind {
			case "step.completed", "step.failed":
				r.Detail.Attempt = fmt.Sprint(failures[e.StepID] + 1)
				r.Detail.Origin = "executed"
				if e.Kind == "step.failed" {
					failures[e.StepID]++
				}
			case "step.replayed":
				r.Detail.Origin = "from history"
				r.Detail.Output = pretty(results[e.StepID])
				r.Preview = preview(results[e.StepID])
			}
			rows = append(rows, r)
		}
	}
	return rows
}

// preview is the start of a payload, on one line.
func preview(payload json.RawMessage) string {
	s := string(payload)
	if s == "" || s == "null" {
		return ""
	}
	if r := []rune(s); len(r) > 90 {
		return string(r[:90]) + "…"
	}
	return s
}

func pretty(payload json.RawMessage) string {
	var buf bytes.Buffer
	if json.Indent(&buf, payload, "", "  ") != nil {
		return string(payload)
	}
	return buf.String()
}

// The replay strip: a lane per lease, one under the other, each starting where
// the one before ended. Bars follow each other in order; their widths grow
// with the log of their duration, so that a 5ms replay and a 3s step both stay
// readable. Gaps between leases are drawn as marks with their real duration.
const (
	stripPad   = 8
	stripTop   = 22 // room for seam labels
	laneHeight = 44
	barOffset  = 18 // from the top of a lane to its bars
	barHeight  = 18
	barGap     = 4
	charWidth  = 6.6 // of 11px Plex Mono
	seamWidth  = 56
)

type strip struct {
	Width, Height int
	Lanes         []stripLane
	Bars          []stripBar
	Waits         []stripWait
	Ticks         []stripTick
	Seams         []stripSeam
	Notes         []stripNote
	End           *stripEnd
}

type stripLane struct {
	X, Y  int
	Label string
}

type stripBar struct {
	X, Y, W int
	Label   string
	Title   string
	Hollow  bool // from history
}

type stripWait struct {
	X, Y, W int
	Label   string
	Timer   bool // dotted; a signal wait is dashed
}

type stripTick struct {
	X, Y  int
	Title string
}

type stripSeam struct {
	X, Y1, Y2 int
	Label     string
}

type stripNote struct {
	X, Y  int
	Label string
}

type stripEnd struct {
	X, Y   int
	Failed bool
}

func textWidth(s string) int { return int(math.Ceil(charWidth*float64(len([]rune(s))))) + 14 }

// width is a bar's width: enough for its label, and more the longer it took.
func width(d time.Duration, label string) int {
	byTime := int(24 * math.Log2(1+float64(d.Milliseconds())/20))
	return max(textWidth(label), min(byTime, 320), 24)
}

func layout(run store.Run, leases []lease, now time.Time) strip {
	s := strip{Height: stripTop + len(leases)*laneHeight}
	x := stripPad
	for i, l := range leases {
		y := stripTop + i*laneHeight
		s.Lanes = append(s.Lanes, stripLane{X: x, Y: y + 12, Label: l.label()})
		s.Width = max(s.Width, x+textWidth(l.label()))
		barY := y + barOffset
		starts := stepStarts(l)
		for _, e := range l.Events {
			name, _, _ := strings.Cut(e.StepID, "#")
			took := e.Time.Sub(starts[e.Seq])
			switch e.Kind {
			case "step.completed":
				w := width(took, name)
				s.Bars = append(s.Bars, stripBar{X: x, Y: barY, W: w, Label: name,
					Title: fmt.Sprintf("%s executed in %s", e.StepID, formatDuration(took))})
				x += w + barGap
			case "step.replayed":
				label := name + " · from history"
				w := width(took, label)
				s.Bars = append(s.Bars, stripBar{X: x, Y: barY, W: w, Label: label, Hollow: true,
					Title: e.StepID + " returned its saved result"})
				x += w + barGap
			case "step.failed", "workflow.failed":
				var p struct{ Error string }
				json.Unmarshal(e.Payload, &p)
				s.Ticks = append(s.Ticks, stripTick{X: x + 1, Y: barY, Title: strings.TrimSpace(e.StepID + " failed: " + p.Error)})
				x += 3 + barGap
			case "run.waiting":
				end := now
				if i+1 < len(leases) {
					end = leases[i+1].Events[0].Time
				}
				var p struct{ Signal string }
				json.Unmarshal(e.Payload, &p)
				label := "timer · " + formatDuration(end.Sub(e.Time))
				if p.Signal != "" {
					label = p.Signal + " · " + formatDuration(end.Sub(e.Time))
				}
				w := width(end.Sub(e.Time), label)
				s.Waits = append(s.Waits, stripWait{X: x, Y: barY, W: w, Label: label, Timer: p.Signal == ""})
				x += w + barGap
			}
		}
		if i+1 == len(leases) {
			break
		}
		next := leases[i+1].Events[0].Time
		switch {
		case l.lost():
			s.Seams = append(s.Seams, stripSeam{X: x + seamWidth/2, Y1: stripTop - 4, Y2: s.Height,
				Label: "recovered in " + formatDuration(next.Sub(l.last().Time))})
			x += seamWidth
		case l.last().Kind == "step.failed":
			label := "retry in " + formatDuration(next.Sub(l.last().Time))
			s.Notes = append(s.Notes, stripNote{X: x, Y: barY + 13, Label: label})
			x += textWidth(label) + barGap
		}
	}
	if run.Status != store.Running && len(leases) > 0 {
		s.End = &stripEnd{X: x + 4, Y: stripTop + (len(leases)-1)*laneHeight + barOffset + barHeight/2,
			Failed: run.Status == store.Failed}
		x += 12
	}
	s.Width = max(s.Width, x) + stripPad
	return s
}
