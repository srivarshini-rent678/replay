package main

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/examples/loadtest"
	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

var workflows = map[string]workflow.Func{
	"three-step":      threeStep(0),
	"three-step-slow": threeStep(time.Second),
	"procurement":     procurement.New(mocksURL()),
	"loadtest":        loadtest.New(nil), // workers record attempts: see withAttempts
}

// withAttempts returns the workflows with the load test's steps recording
// each attempt in loadtest_attempts, as the given worker.
func withAttempts(db *pgxpool.Pool, worker string) map[string]workflow.Func {
	out := maps.Clone(workflows)
	out["loadtest"] = loadtest.New(func(ctx context.Context, key string) error {
		_, err := db.Exec(ctx, `INSERT INTO loadtest_attempts (key, worker) VALUES ($1, $2)`, key, worker)
		return err
	})
	return out
}

// workflowTypes returns the names of the workflows, sorted.
func workflowTypes() []string {
	return slices.Sorted(maps.Keys(workflows))
}

func mocksURL() string {
	if url := os.Getenv("MOCKS_URL"); url != "" {
		return url
	}
	return "http://localhost:8090"
}

// threeStep is the smallest workflow that shows a run resuming: each step
// needs the result of the one before, and takes the given time.
func threeStep(stepTime time.Duration) workflow.Func {
	return func(ctx *workflow.Context, _ json.RawMessage) (any, error) {
		total := 0
		for _, name := range []string{"one", "two", "three"} {
			var err error
			total, err = workflow.Step(ctx, name, func(context.Context) (int, error) {
				time.Sleep(stepTime)
				return total + 1, nil
			})
			if err != nil {
				return nil, err
			}
		}
		return total, nil
	}
}
