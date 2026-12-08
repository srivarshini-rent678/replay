package ui

import (
	"strings"
	"testing"
	"time"

	"github.com/srivarshini-rent678/replay/internal/store"
)

func eventAt(t time.Time) store.Event { return store.Event{Kind: "step.completed", Time: t} }

func TestBucketsGiveTwentyToSixtyBars(t *testing.T) {
	from := time.Date(2026, 12, 8, 13, 2, 17, 0, time.UTC)
	for span := 5 * time.Minute; span <= 60*24*time.Hour; span += span / 7 {
		bucket, start, n := buckets(window{from, from.Add(span)})
		if n < 20 || n > 62 { // a bar each side may be part outside the window
			t.Errorf("%v: %d bars of %v", span, n, bucket)
		}
		if start.After(from) || from.Sub(start) >= bucket {
			t.Errorf("%v: the first bar starts at %v, not just before %v", span, start, from)
		}
	}
}

func TestZoomToActivity(t *testing.T) {
	now := time.Date(2026, 12, 8, 14, 0, 0, 0, time.UTC)
	from := now.Add(-24 * time.Hour)
	at := func(ts ...time.Time) []runHistory {
		var l lease
		for _, t := range ts {
			l.Events = append(l.Events, eventAt(t))
		}
		return []runHistory{{Leases: []lease{l}}}
	}
	// 20 minutes of activity, three hours ago: one minute to spare each side.
	first := now.Add(-3 * time.Hour)
	w := zoom(from, now, at(first, first.Add(20*time.Minute)))
	if want := (window{first.Add(-time.Minute), first.Add(21 * time.Minute)}); w != want {
		t.Errorf("zoom = %v, want %v", w, want)
	}
	// Under 5 minutes is widened to 5, kept inside the range.
	w = zoom(from, now, at(now.Add(-time.Minute), now.Add(-30*time.Second)))
	if w.To != now || w.To.Sub(w.From) != 5*time.Minute {
		t.Errorf("zoom = %v, want the last 5 minutes", w)
	}
	// Nothing in the range: the whole range.
	if w := zoom(from, now, nil); w != (window{from, now}) {
		t.Errorf("zoom = %v, want the range", w)
	}
}

func TestTicksAreRound(t *testing.T) {
	from := time.Date(2026, 12, 8, 13, 2, 17, 0, time.Local)
	for _, c := range []struct {
		span time.Duration
		step time.Duration
	}{
		{5 * time.Minute, time.Minute},
		{22 * time.Minute, 5 * time.Minute},
		{time.Hour, 10 * time.Minute},
	} {
		ts, _ := ticks(window{from, from.Add(c.span)})
		if len(ts) < 2 {
			t.Fatalf("%v: ticks %v", c.span, ts)
		}
		if got := ts[1].Sub(ts[0]); got != c.step {
			t.Errorf("%v: ticks every %v, want %v", c.span, got, c.step)
		}
		if ts[0].Second() != 0 || ts[0].Minute()%int(c.step.Minutes()) != 0 {
			t.Errorf("%v: first tick %v is not round", c.span, ts[0])
		}
	}
}

func TestNoLostLeasesInRange(t *testing.T) {
	now := time.Now()
	last := recovery{Lost: now.Add(-42 * time.Minute)}
	c := crashChart(window{now.Add(-15 * time.Minute), now}, nil, &last, now)
	if want := "No lost leases in this range · last one 42m ago"; c.Title != want {
		t.Errorf("title %q, want %q", c.Title, want)
	}
	if c := crashChart(window{now.Add(-15 * time.Minute), now}, nil, nil, now); strings.Contains(c.Title, "last one") {
		t.Errorf("title %q with no lease ever lost", c.Title)
	}
}

func TestPreviewUnwrapsJSONInAString(t *testing.T) {
	for in, want := range map[string]string{
		`"{\"vendor\": \"acme\", \"price\": 12}"`: `{"vendor":"acme","price":12}`,
		`"[1, 2]"`:    `[1,2]`,
		`"just text"`: `"just text"`,
		`"42"`:        `"42"`,
		`"{not json"`: `"{not json"`,
		`{"text": "{\"vendor\":\"Globex\"}", "tokens": 32}`: `{"text":{"vendor":"Globex"},"tokens":32}`,
		`{"z": 1, "a": ["[2]", "x"]}`:                       `{"z":1,"a":[[2],"x"]}`,
		`not json`:                                          `not json`,
	} {
		if got := preview([]byte(in)); got != want {
			t.Errorf("preview(%s) = %s, want %s", in, got, want)
		}
	}
}
