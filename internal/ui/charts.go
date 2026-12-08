package ui

import (
	"fmt"
	"html/template"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
)

// The overview's charts are SVG, drawn here. Their x positions are percentages
// of the chart's width, so a chart fills its column at any width while its
// text keeps its size. Vertical positions are pixels.

// chart is one of the overview's charts: a title that states the finding, a
// subtitle that says what is drawn, and the drawing.
type chart struct {
	Title, Subtitle string
	Legend          bool   // executed and from history swatches, in the title row
	Empty           string // instead of the drawing
	SVG             template.HTML
	Notes           []string // lines under the drawing
}

const (
	plotLeft = 7.0                  // % of the width, for the y-axis labels
	plotTop  = 10                   // px
	plotH    = 206                  // px
	chartH   = plotTop + plotH + 24 // 240
)

func xPct(frac float64) float64 { return plotLeft + (100-plotLeft)*frac }
func yPx(v, top float64) float64 {
	if top == 0 {
		return plotTop + plotH
	}
	return plotTop + plotH*(1-v/top)
}

type svg struct{ strings.Builder }

func (b *svg) f(format string, args ...any) { fmt.Fprintf(&b.Builder, format, args...) }

func (b *svg) open(height int, label string) {
	b.f(`<svg width="100%%" height="%d" role="img" aria-label="%s">`, height, template.HTMLEscapeString(label))
}

func (b *svg) html() template.HTML {
	b.f(`</svg>`)
	return template.HTML(b.String())
}

// niceTop is the smallest of 1, 2 or 5 times a power of ten that is at least v.
func niceTop(v float64) float64 {
	if v <= 0 {
		return 1
	}
	p := math.Pow(10, math.Floor(math.Log10(v)))
	for _, m := range []float64{1, 2, 5, 10} {
		if m*p >= v {
			return m * p
		}
	}
	return 10 * p
}

func number(v float64) string {
	if v == math.Trunc(v) {
		return fmt.Sprint(int64(v))
	}
	return fmt.Sprintf("%.1f", v)
}

// yGrid draws hairlines at zero, half and the top of the y axis, labelled.
func (b *svg) yGrid(top float64, unit string) {
	for _, v := range []float64{0, top / 2, top} {
		y := yPx(v, top)
		b.f(`<line class="grid" x1="%.2f%%" x2="100%%" y1="%.1f" y2="%.1f"/>`, plotLeft, y, y)
		b.f(`<text class="axis" x="%.2f%%" y="%.1f" text-anchor="end">%s%s</text>`, plotLeft-1, y+4, number(v), unit)
	}
}

// floorLocal is t rounded down to a multiple of step on the local clock, so
// that ticks and bars fall on whole minutes and hours where the reader is.
func floorLocal(t time.Time, step time.Duration) time.Time {
	_, off := t.Local().Zone()
	shift := time.Duration(off) * time.Second
	return t.Add(shift).Truncate(step).Add(-shift)
}

// tickSteps are the intervals the time axis may label.
var tickSteps = []time.Duration{
	10 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
	time.Hour, 2 * time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 2 * 24 * time.Hour, 7 * 24 * time.Hour,
}

// ticks returns the times the axis labels, at the smallest interval that
// leaves room for each label, and their format.
func ticks(w window) ([]time.Time, string) {
	span := w.To.Sub(w.From)
	format := func(step time.Duration) (string, int) {
		switch {
		case step < time.Minute:
			return "15:04:05", 5
		case step >= 24*time.Hour:
			return "Jan 2", 5
		case span > 20*time.Hour:
			return "Jan 2 15:04", 4
		}
		return "15:04", 7
	}
	step := tickSteps[len(tickSteps)-1]
	for _, s := range tickSteps {
		if _, most := format(s); int(span/s) <= most {
			step = s
			break
		}
	}
	layout, _ := format(step)
	var out []time.Time
	for t := floorLocal(w.From, step); !t.After(w.To); t = t.Add(step) {
		if !t.Before(w.From) {
			out = append(out, t)
		}
	}
	return out, layout
}

// xTimes marks and labels the time axis at round times.
func (b *svg) xTimes(w window) {
	ts, layout := ticks(w)
	for _, t := range ts {
		x, anchor := xPct(w.frac(t)), "middle"
		if w.frac(t) > 0.96 {
			anchor = "end"
		}
		b.f(`<line class="grid" x1="%.3f%%" x2="%.3f%%" y1="%d" y2="%d"/>`, x, x, plotTop+plotH, plotTop+plotH+4)
		b.f(`<text class="axis" x="%.3f%%" y="%d" text-anchor="%s">%s</text>`, x, chartH-4, anchor, t.Local().Format(layout))
	}
}

// bucketSizes are the widths the steps chart may give its bars. Each is at
// most 2.5 times the one before, so the smallest that gives at most 60 bars
// gives at least 20 for any window over the 5 minutes the zoom allows.
var bucketSizes = []time.Duration{
	5 * time.Second, 10 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
	time.Hour, 2 * time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 2 * 24 * time.Hour, 5 * 24 * time.Hour,
}

// buckets returns the bar width for w, the start of the first bar, which is
// on a round time, and the number of bars.
func buckets(w window) (time.Duration, time.Time, int) {
	bucket := bucketSizes[len(bucketSizes)-1]
	for _, b := range bucketSizes {
		if w.To.Sub(w.From)/b <= 60 {
			bucket = b
			break
		}
	}
	start := floorLocal(w.From, bucket)
	n := int(math.Ceil(float64(w.To.Sub(start)) / float64(bucket)))
	return bucket, start, max(n, 1)
}

func stepsChart(w window, runs []runHistory) chart {
	bucket, start, n := buckets(w)
	executed, replayed := make([]float64, n), make([]float64, n)
	var nExecuted, nReplayed int
	for _, r := range runs {
		for _, l := range r.Leases {
			for _, e := range l.Events {
				if e.Time.Before(w.From) || e.Time.After(w.To) {
					continue
				}
				i := min(int(e.Time.Sub(start)/bucket), n-1)
				switch e.Kind {
				case "step.completed":
					executed[i]++
					nExecuted++
				case "step.replayed":
					replayed[i]++
					nReplayed++
				}
			}
		}
	}
	perMinute := bucket.Minutes()
	var peak float64
	for i := range executed {
		executed[i] /= perMinute
		replayed[i] /= perMinute
		peak = max(peak, executed[i]+replayed[i])
	}
	c := chart{Legend: true, Subtitle: "Steps per minute, executed and from history, one bar per " + strings.TrimPrefix(formatBucket(bucket), "1 ")}
	if nExecuted+nReplayed == 0 {
		c.Title, c.Empty = "No steps in this range", "No steps in this range"
		return c
	}
	c.Title = fmt.Sprintf("%d%% of steps served from history", int(math.Round(100*float64(nReplayed)/float64(nExecuted+nReplayed))))

	top := niceTop(peak)
	var b svg
	b.open(chartH, "Steps per minute, executed and from history")
	b.yGrid(top, "")
	for i := range n {
		t0 := start.Add(time.Duration(i) * bucket)
		x0, x1 := xPct(w.frac(t0)), xPct(w.frac(t0.Add(bucket)))
		x, wd := x0+(x1-x0)*0.15, (x1-x0)*0.7
		if executed[i] > 0 {
			y := yPx(executed[i], top)
			b.f(`<rect class="bar" x="%.3f%%" width="%.3f%%" y="%.1f" height="%.1f"><title>%s executed per minute</title></rect>`,
				x, wd, y, plotTop+plotH-y, number(executed[i]))
		}
		if replayed[i] > 0 {
			y0, y1 := yPx(executed[i], top), yPx(executed[i]+replayed[i], top)
			b.f(`<rect class="bar hollow" x="%.3f%%" width="%.3f%%" y="%.1f" height="%.1f"><title>%s from history per minute</title></rect>`,
				x, wd, y1+0.5, max(y0-y1-1, 0.5), number(replayed[i]))
		}
	}
	b.xTimes(w)
	c.SVG = b.html()
	return c
}

func formatBucket(d time.Duration) string {
	switch {
	case d >= 24*time.Hour:
		return plural(int(d/(24*time.Hour)), "day", "days")
	case d >= time.Hour:
		return plural(int(d/time.Hour), "hour", "hours")
	case d >= time.Minute:
		return plural(int(d/time.Minute), "minute", "minutes")
	default:
		return plural(int(d/time.Second), "second", "seconds")
	}
}

// crashChart draws the leases lost in w. last is the latest lease ever lost,
// for the title when none was lost in the range.
func crashChart(w window, lost []recovery, last *recovery, now time.Time) chart {
	c := chart{Subtitle: "One tick per lost lease; its height is the time until another worker took over"}
	longest := -1
	for i, r := range lost {
		if longest < 0 || r.RecoveryIn > lost[longest].RecoveryIn {
			longest = i
		}
	}
	switch len(lost) {
	case 0:
		c.Title = "No lost leases in this range"
		if last != nil {
			c.Title += " · last one " + ago(last.Lost, now)
		}
	case 1:
		c.Title = "1 lost lease, recovered in " + formatDuration(lost[0].RecoveryIn)
	default:
		c.Title = fmt.Sprintf("%d lost leases, longest recovery %s", len(lost), formatDuration(lost[longest].RecoveryIn))
	}
	top := 1.0
	if longest >= 0 {
		top = niceTop(lost[longest].RecoveryIn.Seconds())
	}
	var b svg
	b.open(chartH, "Lost leases and recovery time")
	b.yGrid(top, "s")
	for i, r := range lost {
		x, y := xPct(w.frac(r.Lost)), yPx(r.RecoveryIn.Seconds(), top)
		b.f(`<line class="crash" x1="%.3f%%" x2="%.3f%%" y1="%d" y2="%.1f"><title>run %s: lost at %s, recovered in %s</title></line>`,
			x, x, plotTop+plotH, y, r.RunID[:8], r.Lost.Local().Format("15:04:05"), formatDuration(r.RecoveryIn))
		if i == longest {
			anchor, dx := "start", 0.6
			if x > 70 {
				anchor, dx = "end", -0.6
			}
			b.f(`<text class="axis ink" x="%.3f%%" y="%.1f" text-anchor="%s">%s</text>`,
				x+dx, max(y+4, plotTop+8), anchor, formatDuration(r.RecoveryIn))
		}
	}
	b.xTimes(w)
	c.SVG = b.html()
	return c
}

func latencyChart(runs []runHistory, from time.Time) chart {
	c := chart{Subtitle: "Executed steps: dot at p50, line to p99. Replays and waits are not counted"}
	waits := waitDurations(runs, from)
	for _, name := range slices.Sorted(maps.Keys(waits)) {
		ds := sortedDurations(waits[name])
		c.Notes = append(c.Notes, fmt.Sprintf("%s waits: p50 %s, p99 %s",
			name, formatDuration(percentile(ds, 0.5)), formatDuration(percentile(ds, 0.99))))
	}
	type row struct {
		name     string
		p50, p99 time.Duration
	}
	var rows []row
	for name, ds := range stepDurations(runs, from) {
		ds = sortedDurations(ds)
		rows = append(rows, row{name, percentile(ds, 0.5), percentile(ds, 0.99)})
	}
	if len(rows) == 0 {
		c.Title, c.Empty = "No steps executed in this range", "No steps executed in this range"
		return c
	}
	slices.SortFunc(rows, func(a, b row) int {
		if a.p99 != b.p99 {
			return int(b.p99 - a.p99)
		}
		return strings.Compare(a.name, b.name)
	})
	c.Title = fmt.Sprintf("%s is the slowest step, p99 %s", rows[0].name, formatDuration(rows[0].p99))

	const (
		rowH      = 26
		nameEnd   = 28.0 // %
		plotStart = 30.0
		plotEnd   = 70.0
	)
	top := float64(rows[0].p99)
	x := func(d time.Duration) float64 { return plotStart + (plotEnd-plotStart)*float64(d)/top }
	height := len(rows)*rowH + 28
	var b svg
	b.open(height, "Step latency, p50 to p99")
	for i, r := range rows {
		class := "muted"
		if i == 0 {
			class = "ink"
		}
		y := float64(8 + i*rowH + rowH/2)
		b.f(`<g class="%s"><title>%s: p50 %s, p99 %s</title>`, class, template.HTMLEscapeString(r.name), formatDuration(r.p50), formatDuration(r.p99))
		b.f(`<text class="name" x="%.1f%%" y="%.1f" text-anchor="end">%s</text>`, nameEnd, y+4, template.HTMLEscapeString(r.name))
		b.f(`<line x1="%.3f%%" x2="%.3f%%" y1="%.1f" y2="%.1f"/>`, x(r.p50), x(r.p99), y, y)
		b.f(`<circle cx="%.3f%%" cy="%.1f" r="3.5"/>`, x(r.p50), y)
		b.f(`<text class="value" x="100%%" y="%.1f" text-anchor="end">p50 %s · p99 %s</text></g>`, y+4, formatDuration(r.p50), formatDuration(r.p99))
	}
	base := len(rows)*rowH + 8
	b.f(`<text class="axis" x="%.1f%%" y="%d">0</text>`, plotStart, base+16)
	b.f(`<text class="axis" x="%.1f%%" y="%d" text-anchor="end">%s</text>`, plotEnd, base+16, formatDuration(rows[0].p99))
	c.SVG = b.html()
	return c
}

func inFlightChart(w window, spans []runSpan, lost []recovery) chart {
	c := chart{Subtitle: "Runs started and not yet finished, waiting ones included. Ticks: lost leases"}
	const samples = 240
	counts := make([]int, samples+1)
	peak, peakAt := 0, w.From
	for i := range counts {
		t := w.From.Add(time.Duration(float64(i) / samples * float64(w.To.Sub(w.From))))
		for _, s := range spans {
			if !s.Start.After(t) && (s.End == nil || s.End.After(t)) {
				counts[i]++
			}
		}
		if counts[i] > peak {
			peak, peakAt = counts[i], t
		}
	}
	c.Title = fmt.Sprintf("Peak %s in flight", plural(peak, "run", "runs"))
	if peak > 0 {
		c.Title += ", at " + peakAt.Local().Format("15:04")
	}
	top := niceTop(float64(peak))
	var b svg
	b.open(chartH, "Runs in flight over time")
	b.yGrid(top, "")
	// The line is drawn in its own coordinates, stretched to the plot.
	b.f(`<svg x="%.2f%%" y="%d" width="%.2f%%" height="%d" viewBox="0 0 1000 %d" preserveAspectRatio="none" overflow="visible">`,
		plotLeft, plotTop, 100-plotLeft, plotH, plotH)
	b.f(`<polyline class="line" points="`)
	for i, n := range counts {
		b.f("%.1f,%.1f ", 1000*float64(i)/samples, yPx(float64(n), top)-plotTop)
	}
	b.f(`"/></svg>`)
	for _, r := range lost {
		x := xPct(w.frac(r.Lost))
		b.f(`<line class="crash" x1="%.3f%%" x2="%.3f%%" y1="%d" y2="%d"><title>lease lost: run %s</title></line>`,
			x, x, plotTop+plotH, plotTop+plotH+6, r.RunID[:8])
	}
	b.xTimes(w)
	c.SVG = b.html()
	return c
}
