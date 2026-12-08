package ui

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	View     string // of the strip: sequence or time
	Strip    strip
	Sequence sequence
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
	v.Sequence = sequenceOf(v.Run, leases, now)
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

// unwrap replaces each JSON string in a payload that holds a JSON object or
// array, such as an LLM's answer, with that JSON, so it reads without escaped
// quotes. Keys keep their order. A payload that is not JSON is returned as it is.
func unwrap(payload json.RawMessage) json.RawMessage {
	var buf bytes.Buffer
	if unwrapInto(&buf, payload) != nil {
		return payload
	}
	return buf.Bytes()
}

func unwrapInto(buf *bytes.Buffer, raw json.RawMessage) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return errors.New("empty")
	}
	switch raw[0] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		if inner := bytes.TrimSpace([]byte(s)); len(inner) > 0 && (inner[0] == '{' || inner[0] == '[') && json.Valid(inner) {
			return unwrapInto(buf, inner)
		}
	case '{', '[':
		dec := json.NewDecoder(bytes.NewReader(raw))
		open, _ := dec.Token()
		buf.WriteString(fmt.Sprint(open))
		for i := 0; dec.More(); i++ {
			if i > 0 {
				buf.WriteByte(',')
			}
			if raw[0] == '{' {
				key, err := dec.Token()
				if err != nil {
					return err
				}
				k, _ := json.Marshal(key)
				buf.Write(k)
				buf.WriteByte(':')
			}
			var v json.RawMessage
			if err := dec.Decode(&v); err != nil {
				return err
			}
			if err := unwrapInto(buf, v); err != nil {
				return err
			}
		}
		closing, err := dec.Token()
		if err != nil {
			return err
		}
		buf.WriteString(fmt.Sprint(closing))
		return nil
	}
	if !json.Valid(raw) {
		return errors.New("not JSON")
	}
	buf.Write(raw)
	return nil
}

// preview is the start of a payload, on one line.
func preview(payload json.RawMessage) string {
	s := string(unwrap(payload))
	if s == "" || s == "null" {
		return ""
	}
	if r := []rune(s); len(r) > 90 {
		return string(r[:90]) + "…"
	}
	return s
}

func pretty(payload json.RawMessage) string {
	payload = unwrap(payload)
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
//
// The strip fills the width of the page: positions are laid out in units, and
// then drawn as percentages of the width. A label is shown only where it fits
// when the strip is as narrow as the page lets it be; a tooltip has it always.
const (
	stripTop   = 22 // room for seam labels
	laneHeight = 32
	barOffset  = 7 // from the top of a lane to its bars
	barHeight  = 18
	charWidth  = 6.6  // of 11px Plex Mono
	stripRef   = 800  // px: the strip's width in a 1024px window
	stripWide  = 1044 // px: its width when the page is at its widest
	unitGap    = 4
	seamUnits  = 28
	waitCap    = 100 // units: a long wait should not squeeze the steps
)

type strip struct {
	Height int
	Lanes  []string
	Bars   []stripBar
	Waits  []stripWait
	Ticks  []stripTick
	Seams  []stripSeam
	Gaps   []stripGap
	End    *stripEnd
}

// x and w are in units while the strip is laid out, and then in percent.
type stripBar struct {
	X, W   float64
	Y      int
	Label  string // empty if it does not fit
	Wide   bool   // the label fits only when the page is at its widest
	Title  string
	Hollow bool // from history
}

type stripWait struct {
	X, W  float64
	Y     int
	Label string
	Wide  bool
	Title string
	Timer bool // dotted; a signal wait is dashed
}

type stripTick struct {
	X     float64
	Y     int
	Title string
}

type stripSeam struct {
	X      float64
	Y2     int
	Label  string
	Anchor string
}

// stripGap is the wait before a retry.
type stripGap struct {
	X, W  float64
	Y     int
	Label string
	Wide  bool
	Title string
}

type stripEnd struct {
	X      float64
	Y      int
	Failed bool
}

// textWidth is the width a label needs inside a bar, padding included.
func textWidth(s string) float64 { return charWidth*float64(len([]rune(s))) + 10 }

// units is how wide something that took d is.
func units(d time.Duration) float64 {
	return 20 + 24*math.Log2(1+float64(max(d.Milliseconds(), 0))/20)
}

func layout(run store.Run, leases []lease, now time.Time) strip {
	s := strip{Height: stripTop + len(leases)*laneHeight + 4}
	x := 0.0
	for i, l := range leases {
		s.Lanes = append(s.Lanes, l.label())
		y := stripTop + i*laneHeight + barOffset
		starts := stepStarts(l)
		for _, e := range l.Events {
			name, _, _ := strings.Cut(e.StepID, "#")
			took := e.Time.Sub(starts[e.Seq])
			switch e.Kind {
			case "step.completed":
				w := units(took)
				s.Bars = append(s.Bars, stripBar{X: x, W: w, Y: y, Label: name,
					Title: fmt.Sprintf("%s executed in %s", e.StepID, formatDuration(took))})
				x += w + unitGap
			case "step.replayed":
				w := units(took)
				s.Bars = append(s.Bars, stripBar{X: x, W: w, Y: y, Label: name, Hollow: true,
					Title: e.StepID + " from history: returned its saved result"})
				x += w + unitGap
			case "step.failed", "workflow.failed":
				var p struct{ Error string }
				json.Unmarshal(e.Payload, &p)
				s.Ticks = append(s.Ticks, stripTick{X: x + 1, Y: y, Title: strings.TrimSpace(e.StepID + " failed: " + p.Error)})
				x += 3 + unitGap
			case "run.waiting":
				end := now
				if i+1 < len(leases) {
					end = leases[i+1].Events[0].Time
				}
				var p struct{ Signal string }
				json.Unmarshal(e.Payload, &p)
				label, title := "timer · "+formatDuration(end.Sub(e.Time)), "waiting for a timer"
				if p.Signal != "" {
					label, title = p.Signal+" · "+formatDuration(end.Sub(e.Time)), "waiting for the signal "+p.Signal
				}
				w := min(units(end.Sub(e.Time)), waitCap)
				s.Waits = append(s.Waits, stripWait{X: x, W: w, Y: y, Label: label, Title: title, Timer: p.Signal == ""})
				x += w + unitGap
			}
		}
		if i+1 == len(leases) {
			break
		}
		next := leases[i+1].Events[0].Time
		switch {
		case l.lost():
			s.Seams = append(s.Seams, stripSeam{X: x + seamUnits/2, Y2: s.Height,
				Label: "recovered in " + formatDuration(next.Sub(l.last().Time))})
			x += seamUnits
		case l.last().Kind == "step.failed":
			label := "retry in " + formatDuration(next.Sub(l.last().Time))
			w := min(units(next.Sub(l.last().Time)), waitCap)
			s.Gaps = append(s.Gaps, stripGap{X: x, W: w, Y: y, Label: label, Title: label})
			x += w + unitGap
		}
	}
	if run.Status != store.Running && len(leases) > 0 {
		s.End = &stripEnd{X: x + 4, Y: stripTop + (len(leases)-1)*laneHeight + barOffset + barHeight/2,
			Failed: run.Status == store.Failed}
		x += 10
	}

	// From units to percent; drop the labels that would not fit.
	total := max(x, 1)
	pct := func(u float64) float64 { return 100 * u / total }
	fits := func(w float64, label string) (string, bool) {
		switch need := textWidth(label); {
		case w/total*stripRef >= need:
			return label, false
		case w/total*stripWide >= need:
			return label, true
		}
		return "", false
	}
	for i := range s.Bars {
		b := &s.Bars[i]
		b.Label, b.Wide = fits(b.W, b.Label)
		b.X, b.W = pct(b.X), pct(b.W)
	}
	for i := range s.Waits {
		b := &s.Waits[i]
		b.Label, b.Wide = fits(b.W, b.Label)
		b.X, b.W = pct(b.X), pct(b.W)
	}
	for i := range s.Gaps {
		b := &s.Gaps[i]
		b.Label, b.Wide = fits(b.W, b.Label)
		b.X, b.W = pct(b.X), pct(b.W)
	}
	for i := range s.Ticks {
		s.Ticks[i].X = pct(s.Ticks[i].X)
	}
	for i := range s.Seams {
		m := &s.Seams[i]
		m.X = pct(m.X)
		half := 100 * textWidth(m.Label) / 2 / stripRef
		switch {
		case m.X < half:
			m.Anchor = "start"
		case m.X > 100-half:
			m.Anchor = "end"
		default:
			m.Anchor = "middle"
		}
	}
	if s.End != nil {
		s.End.X = pct(s.End.X)
	}
	return s
}

// The sequence view of the strip: each lane's steps as slots, in order, every
// lane from the left edge. A slot is as wide as its label, 72px at least, and
// a lane that does not fit wraps rather than scroll. A divider runs across the
// view between lanes and says why the next lease began.
type sequence struct {
	Lanes []seqLane
}

type seqLane struct {
	Label string
	Seam  *seqSeam // the divider above this lane
	Slots []seqSlot
	End   *stripEnd // on the last lane of a run that is over
}

// seqSeam is the divider before a lane: vermilion if the lease before it was
// lost, a hairline after a wait or a failed attempt.
type seqSeam struct {
	Lost  bool
	Label string
}

type seqSlot struct {
	Kind  string // executed, hollow, wait, timer or failed
	Name  string // in the slot
	Under string // under it: how long it took, or what it waited for
	Title string
}

func sequenceOf(run store.Run, leases []lease, now time.Time) sequence {
	var q sequence
	for i, l := range leases {
		lane := seqLane{Label: l.label()}
		if i > 0 {
			prev := leases[i-1]
			gap := formatDuration(l.Events[0].Time.Sub(prev.last().Time))
			switch last := prev.last(); {
			case prev.lost():
				lane.Seam = &seqSeam{Lost: true, Label: "lease lost · recovered in " + gap}
			case last.Kind == "step.failed":
				lane.Seam = &seqSeam{Label: "retried after " + gap}
			case last.Kind == "run.waiting":
				var p struct{ Signal string }
				json.Unmarshal(last.Payload, &p)
				lane.Seam = &seqSeam{Label: "resumed after timer"}
				if p.Signal != "" {
					lane.Seam.Label = "resumed after " + p.Signal
				}
			default:
				lane.Seam = &seqSeam{Label: "resumed"}
			}
		}
		starts := stepStarts(l)
		for _, e := range l.Events {
			name, _, _ := strings.Cut(e.StepID, "#")
			took := formatDuration(e.Time.Sub(starts[e.Seq]))
			switch e.Kind {
			case "step.completed":
				lane.Slots = append(lane.Slots, seqSlot{"executed", name, took, e.StepID + " executed in " + took})
			case "step.replayed":
				lane.Slots = append(lane.Slots, seqSlot{"hollow", name, took, e.StepID + " from history: returned its saved result"})
			case "step.failed", "workflow.failed":
				var p struct{ Error string }
				json.Unmarshal(e.Payload, &p)
				if name == "" {
					name = "workflow"
				}
				lane.Slots = append(lane.Slots, seqSlot{"failed", name, "failed", strings.TrimSpace(name + " failed: " + p.Error)})
			case "run.waiting":
				end := now
				if i+1 < len(leases) {
					end = leases[i+1].Events[0].Time
				}
				var p struct{ Signal string }
				json.Unmarshal(e.Payload, &p)
				waited := formatDuration(end.Sub(e.Time))
				slot := seqSlot{"timer", waited, "timer", "waited " + waited + " for a timer"}
				if p.Signal != "" {
					slot = seqSlot{"wait", waited, p.Signal, "waited " + waited + " for the signal " + p.Signal}
				}
				lane.Slots = append(lane.Slots, slot)
			}
		}
		q.Lanes = append(q.Lanes, lane)
	}
	if n := len(q.Lanes); n > 0 && run.Status != store.Running {
		q.Lanes[n-1].End = &stripEnd{Failed: run.Status == store.Failed}
	}
	return q
}
