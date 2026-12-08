// Package loadtest is the workflow of the load test: a chain of steps that
// each do a few milliseconds of fake work, with no LLM and no signals.
package loadtest

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// Input is a run's input. Steps defaults to 10.
type Input struct {
	Steps int `json:"steps"`
}

// Work is how long each step's fake work takes.
const Work = 3 * time.Millisecond

// Recorder records that a step started its work, by its idempotency key, so
// that steps run again after a crash can be counted. Nil records nothing.
type Recorder func(ctx context.Context, key string) error

// New returns the workflow. Each step adds one to the result of the step
// before, so the run's output is its number of steps.
func New(record Recorder) workflow.Func {
	return func(ctx *workflow.Context, raw json.RawMessage) (any, error) {
		in := Input{Steps: 10}
		if len(raw) > 0 && string(raw) != "null" {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("input: %w", err)
			}
		}
		total := 0
		for i := 1; i <= in.Steps; i++ {
			var err error
			total, err = workflow.Step(ctx, fmt.Sprintf("step_%02d", i), func(c context.Context) (int, error) {
				if record != nil {
					if err := record(c, workflow.IdempotencyKey(c)); err != nil {
						return 0, err
					}
				}
				time.Sleep(Work)
				return total + 1, nil
			})
			if err != nil {
				return nil, err
			}
		}
		return total, nil
	}
}
