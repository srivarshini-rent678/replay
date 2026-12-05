package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	batchSize      = 100
	pollInterval   = 200 * time.Millisecond
	produceTimeout = 10 * time.Second
	partitions     = 3
)

// Relay publishes the outbox's rows to Kafka, oldest first, and marks them
// published. Every worker can run one: they take turns.
//
// A relay that dies after publishing a batch but before marking it publishes
// the batch again, so events are delivered at least once. Consumers drop
// duplicates by event_id.
type Relay struct {
	DB     *pgxpool.Pool
	Client *kgo.Client
}

// Run publishes events until ctx ends.
func (r Relay) Run(ctx context.Context) {
	for ctx.Err() == nil {
		err := EnsureTopic(ctx, r.Client)
		if err == nil || ctx.Err() != nil {
			break
		}
		slog.Error("create topic", "topic", Topic, "err", err)
		sleep(ctx, time.Second)
	}
	for ctx.Err() == nil {
		n, err := r.publish(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("publish events", "err", err)
		}
		if n < batchSize {
			sleep(ctx, pollInterval)
		}
	}
}

// Flush publishes events until none are left, or ctx ends.
func (r Relay) Flush(ctx context.Context) error {
	if err := EnsureTopic(ctx, r.Client); err != nil {
		return err
	}
	for {
		n, err := r.publish(ctx)
		if err != nil || n == 0 {
			return err
		}
	}
}

// publish publishes one batch of events and returns how many it published.
func (r Relay) publish(ctx context.Context) (int, error) {
	var published []int64
	err := pgx.BeginFunc(ctx, r.DB, func(tx pgx.Tx) error {
		// One relay at a time, so that a run's events are published in order.
		var mine bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(7202)`).Scan(&mine); err != nil || !mine {
			return err
		}
		rows, _ := tx.Query(ctx, `
			SELECT id, event_id, kind, topic, run_id, payload FROM outbox
			WHERE published_at IS NULL
			ORDER BY id LIMIT $1
			FOR UPDATE SKIP LOCKED`, batchSize)
		var ids []int64
		var records []*kgo.Record
		var id int64
		var eventID, kind, topic, runID string
		var payload []byte
		_, err := pgx.ForEachRow(rows, []any{&id, &eventID, &kind, &topic, &runID, &payload}, func() error {
			ids = append(ids, id)
			records = append(records, &kgo.Record{
				Topic: topic,
				Key:   []byte(runID),
				Value: append([]byte(nil), payload...),
				Headers: []kgo.RecordHeader{
					{Key: "event_id", Value: []byte(eventID)},
					{Key: "kind", Value: []byte(kind)},
				},
			})
			return nil
		})
		if err != nil || len(records) == 0 {
			return err
		}
		// The producer keeps the order of records with the same key.
		produceCtx, cancel := context.WithTimeout(ctx, produceTimeout)
		defer cancel()
		if err := r.Client.ProduceSync(produceCtx, records...).FirstErr(); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return err
		}
		published = ids
		return nil
	})
	return len(published), err
}

// EnsureTopic creates the events topic, unless it exists.
func EnsureTopic(ctx context.Context, client *kgo.Client) error {
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = Topic
	topic.NumPartitions = partitions
	topic.ReplicationFactor = -1 // the broker's default
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	if err := kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return err
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
