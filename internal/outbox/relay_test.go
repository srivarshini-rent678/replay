package outbox_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/srivarshini-rent678/replay/internal/kafkatest"
	"github.com/srivarshini-rent678/replay/internal/outbox"
	"github.com/srivarshini-rent678/replay/internal/storetest"
)

// Two relays publish every outbox row once, keyed by run ID, and mark it.
func TestRelay(t *testing.T) {
	st, _ := storetest.New(t)
	broker := kafkatest.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var runs []string
	for range 5 {
		id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, id)
	}
	relayCtx, stopRelays := context.WithCancel(ctx)
	defer stopRelays()
	for range 2 {
		client, err := kgo.NewClient(kgo.SeedBrokers(broker))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		go outbox.Relay{DB: st.DB, Client: client}.Run(relayCtx)
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(outbox.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	got := map[string]int{} // events by run ID
	for n := 0; n < len(runs); {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("after %d events: %v", n, err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			var payload struct {
				Kind  string `json:"kind"`
				RunID string `json:"run_id"`
			}
			if err := json.Unmarshal(r.Value, &payload); err != nil || payload.Kind != outbox.WorkflowStarted || payload.RunID != string(r.Key) {
				t.Errorf("record %s: %s, %v; want workflow.started for the key's run", r.Key, r.Value, err)
			}
			got[string(r.Key)]++
			n++
		})
	}
	for _, id := range runs {
		if got[id] != 1 {
			t.Errorf("run %s: %d events, want 1", id, got[id])
		}
	}

	// The relay marks a batch after publishing it, in the same transaction.
	for {
		var unpublished int
		if err := st.DB.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&unpublished); err != nil {
			t.Fatal(err)
		}
		if unpublished == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("%d events not marked published", unpublished)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
