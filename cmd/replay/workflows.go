package main

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/examples/loadtest"
	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// registry is every workflow this binary can run, by type. Bump a workflow's
// version when its steps change: runs started with another version then fail
// instead of replaying history the new code does not match.
var registry = map[string]registered{
	"three-step":      {threeStep(0), 1},
	"three-step-slow": {threeStep(time.Second), 1},
	"procurement":     {procurement.New(mocksURL()), 1},
	"loadtest":        {loadtest.New(nil), 1}, // workers record attempts: see withAttempts
}

// registered is a workflow and the version of its code.
type registered struct {
	fn      workflow.Func
	version int
}

// withAttempts returns the workflows with the load test's steps recording
// each attempt in loadtest_attempts, as the given worker.
func withAttempts(db *pgxpool.Pool, worker string) map[string]workflow.Func {
	out := map[string]workflow.Func{}
	for name, r := range registry {
		out[name] = r.fn
	}
	out["loadtest"] = loadtest.New(func(ctx context.Context, key string) error {
		_, err := db.Exec(ctx, `INSERT INTO loadtest_attempts (key, worker) VALUES ($1, $2)`, key, worker)
		return err
	})
	return out
}

// workflowVersions returns each workflow's version, by type.
func workflowVersions() map[string]int {
	out := map[string]int{}
	for name, r := range registry {
		out[name] = r.version
	}
	return out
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
