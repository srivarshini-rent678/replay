package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Event is a published event. Payload holds all of it, including the fields
// that depend on its kind.
type Event struct {
	EventID string          `json:"event_id"`
	Kind    string          `json:"kind"`
	RunID   string          `json:"run_id"`
	StepID  string          `json:"step_id"`
	Time    time.Time       `json:"time"`
	Payload json.RawMessage `json:"-"`
}

// NewConsumer returns a client that reads the events topic from the start.
func NewConsumer(brokers []string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
}

// Consume calls fn for each event that a consumer from NewConsumer reads, until
// ctx ends or fn fails. It drops events it has seen before, by event_id: the
// relay publishes some events more than once if it fails mid-batch. The
// events of a run come in the order they happened.
func Consume(ctx context.Context, client *kgo.Client, fn func(Event) error) error {
	seen := map[string]bool{}
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err := fetches.Err(); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		var err error
		fetches.EachRecord(func(r *kgo.Record) {
			if err != nil {
				return
			}
			var e Event
			if err = json.Unmarshal(r.Value, &e); err != nil {
				err = fmt.Errorf("event at offset %d: %w", r.Offset, err)
				return
			}
			if seen[e.EventID] {
				return
			}
			seen[e.EventID] = true
			e.Payload = r.Value
			err = fn(e)
		})
		if err != nil {
			return err
		}
	}
}
