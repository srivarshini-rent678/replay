package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/srivarshini-rent678/replay/internal/kafkatest"
	"github.com/srivarshini-rent678/replay/internal/outbox"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/storetest"
	"github.com/srivarshini-rent678/replay/internal/worker"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

var errDone = errors.New("done")

// Runs that two workers execute, and two relays publish, produce an event for
// every state change, in order per run. A duplicate is dropped.
func TestEventsInOrder(t *testing.T) {
	st, _ := storetest.New(t)
	broker := kafkatest.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	workflows := map[string]workflow.Func{
		"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			if _, err := workflow.Step(wctx, "a", func(context.Context) (int, error) { return 1, nil }); err != nil {
				return nil, err
			}
			if _, err := workflow.WaitForSignal[int](wctx, "go"); err != nil {
				return nil, err
			}
			return workflow.Step(wctx, "b", func(context.Context) (int, error) { return 2, nil })
		},
	}
	const runs = 5
	var ids []string
	for range runs {
		id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	workCtx, stopWork := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := range 2 {
		client, err := kgo.NewClient(kgo.SeedBrokers(broker))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		w := worker.Worker{ID: fmt.Sprint("worker-", i), Store: st, Lease: 2 * time.Second, Workflows: workflows}
		wg.Add(2)
		go func() { defer wg.Done(); w.Run(workCtx, false) }()
		go func() { defer wg.Done(); outbox.Relay{DB: st.DB, Client: client}.Run(workCtx) }()
	}
	defer func() { stopWork(); wg.Wait() }()

	// Signal each run once it waits, so that it has a waiting event.
	for _, id := range ids {
		waitForRun(ctx, t, st, id, func(r store.Run) bool { return r.WaitingFor == "signal:go" })
		if err := st.SendSignal(ctx, id, "go", json.RawMessage("1")); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		waitForRun(ctx, t, st, id, func(r store.Run) bool { return r.Status == store.Completed })
	}

	want := []string{
		"workflow.started",
		"step.completed a#1",
		"workflow.waiting wait_for_go#2",
		"step.completed wait_for_go#2",
		"step.completed b#3",
		"workflow.completed",
	}
	got := consume(ctx, t, broker, runs*len(want), "")
	for _, id := range ids {
		if !slices.Equal(got[id], want) {
			t.Errorf("run %s: got events\n%s\nwant\n%s", id, strings.Join(got[id], "\n"), strings.Join(want, "\n"))
		}
	}

	// Publish the first event of a run again, as a relay that failed before
	// marking it would, then a new event. Consumers see the new one only.
	var first []byte
	err := st.DB.QueryRow(ctx, `SELECT payload FROM outbox WHERE run_id = $1 ORDER BY id LIMIT 1`, ids[0]).Scan(&first)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	marker := fmt.Sprintf(`{"event_id": "marker", "kind": "test.marker", "run_id": %q}`, ids[0])
	err = client.ProduceSync(ctx,
		&kgo.Record{Topic: outbox.Topic, Key: []byte(ids[0]), Value: first},
		&kgo.Record{Topic: outbox.Topic, Key: []byte(ids[0]), Value: []byte(marker)},
	).FirstErr()
	if err != nil {
		t.Fatal(err)
	}
	again := consume(ctx, t, broker, 0, "test.marker")
	if want := append(slices.Clone(want), "test.marker"); !slices.Equal(again[ids[0]], want) {
		t.Errorf("after a duplicate: got events\n%s\nwant\n%s", strings.Join(again[ids[0]], "\n"), strings.Join(want, "\n"))
	}
}

// consume reads the topic from the start until it has n events, or, if until
// is set, until it reads an event of that kind. It returns the events by run
// ID. Runs are spread over partitions, so only the events of the run with the
// until event are all there in that case.
func consume(ctx context.Context, t *testing.T, broker string, n int, until string) map[string][]string {
	t.Helper()
	client, err := outbox.NewConsumer([]string{broker})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	events := map[string][]string{}
	count := 0
	err = outbox.Consume(ctx, client, func(e outbox.Event) error {
		events[e.RunID] = append(events[e.RunID], strings.TrimSpace(e.Kind+" "+e.StepID))
		count++
		if (until == "" && count == n) || (until != "" && e.Kind == until) {
			return errDone
		}
		return nil
	})
	if !errors.Is(err, errDone) {
		t.Fatalf("after %d of %d events: %v", count, n, err)
	}
	if until == "" && count != n {
		t.Errorf("got %d events, want %d", count, n)
	}
	return events
}

func waitForRun(ctx context.Context, t *testing.T, st store.Store, id string, done func(store.Run) bool) {
	t.Helper()
	for {
		run, err := st.GetRun(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if done(run) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run %s: %v; it is %+v", id, ctx.Err(), run)
		case <-time.After(50 * time.Millisecond):
		}
	}
}
