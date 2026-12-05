package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/srivarshini-rent678/replay/internal/outbox"
)

// events prints every event in the topic, from the first, until interrupted.
func events(ctx context.Context) error {
	brokers := kafkaBrokers()
	if brokers == nil {
		return errors.New("KAFKA_BROKERS is none")
	}
	client, err := outbox.NewConsumer(brokers)
	if err != nil {
		return err
	}
	defer client.Close()
	return outbox.Consume(ctx, client, func(e outbox.Event) error {
		fmt.Printf("%s  %-18s %s  %-20s %s\n",
			e.Time.Local().Format(time.DateTime+".000"), e.Kind, e.RunID, e.StepID, details(e.Payload))
		return nil
	})
}

// details returns the event's fields that every event has not.
func details(payload json.RawMessage) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil {
		return string(payload)
	}
	for _, common := range []string{"event_id", "kind", "run_id", "step_id", "time"} {
		delete(fields, common)
	}
	if len(fields) == 0 {
		return ""
	}
	out, _ := json.Marshal(fields) // cannot fail
	return string(out)
}
