package worker

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/storetest"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// stepsThenWait calls the named steps, then waits for the signal "go".
func stepsThenWait(names ...string) workflow.Func {
	return func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
		for _, name := range names {
			if _, err := workflow.Step(wctx, name, func(context.Context) (string, error) { return name, nil }); err != nil {
				return nil, err
			}
		}
		_, err := workflow.WaitForSignal[json.RawMessage](wctx, "go")
		return nil, err
	}
}

// failure returns how the run ended: its status, the error saved with
// workflow.failed, and how many step.failed events it has (retries).
func failure(t *testing.T, st store.Store, runID string) (status, message string, stepFailures int) {
	t.Helper()
	ctx := context.Background()
	run, err := st.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	err = st.DB.QueryRow(ctx, `
		SELECT coalesce((SELECT payload->>'error' FROM history_events WHERE run_id = $1 AND kind = 'workflow.failed'), ''),
		       (SELECT count(*) FROM history_events WHERE run_id = $1 AND kind = 'step.failed')`, runID).
		Scan(&message, &stepFailures)
	if err != nil {
		t.Fatal(err)
	}
	return run.Status, message, stepFailures
}

// TestNondeterminismFailsTheRun saves the history of steps a and b, then
// replays it with code that calls other steps: the run fails at once.
func TestNondeterminismFailsTheRun(t *testing.T) {
	for _, c := range []struct {
		name string
		code workflow.Func
		want string
	}{
		{"a step changed", stepsThenWait("a", "c"), "non-determinism detected: expected b#2, got c#2"},
		{"steps swapped", stepsThenWait("b", "a"), "non-determinism detected: expected a#1, got b#1"},
		{"a step removed", stepsThenWait("a"), "non-determinism detected: expected b#2, got wait_for_go#2"},
		{"the code returns early", func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			_, err := workflow.Step(wctx, "a", func(context.Context) (string, error) { return "a", nil })
			return "done", err
		}, "non-determinism detected: expected b#2, got the end of the workflow"},
	} {
		t.Run(c.name, func(t *testing.T) {
			st, _ := storetest.New(t)
			ctx := context.Background()
			id, err := st.CreateRun(ctx, "wf", json.RawMessage("null"))
			if err != nil {
				t.Fatal(err)
			}
			before := Worker{ID: "before", Store: st, Lease: lease, Workflows: map[string]workflow.Func{"wf": stepsThenWait("a", "b")}}
			before.Run(ctx, true) // saves a#1 and b#2, then waits
			if err := st.SendSignal(ctx, id, "go", nil); err != nil {
				t.Fatal(err)
			}

			executions := 0
			code := c.code
			after := Worker{ID: "after", Store: st, Lease: lease, RetryBase: 1, Workflows: map[string]workflow.Func{
				"wf": func(wctx *workflow.Context, input json.RawMessage) (any, error) {
					executions++
					return code(wctx, input)
				},
			}}
			after.Run(ctx, true)

			status, message, retries := failure(t, st, id)
			if status != store.Failed || message != c.want || retries != 0 || executions != 1 {
				t.Errorf("got %s with %q, %d step failures, %d executions; want failed with %q, none, 1",
					status, message, retries, executions, c.want)
			}
		})
	}
}

// TestReplayOfUnchangedCode is the control: the same code finishes the run.
func TestReplayOfUnchangedCode(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	id, err := st.CreateRun(ctx, "wf", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{ID: "w", Store: st, Lease: lease, Workflows: map[string]workflow.Func{"wf": stepsThenWait("a", "b")}}
	w.Run(ctx, true)
	if err := st.SendSignal(ctx, id, "go", nil); err != nil {
		t.Fatal(err)
	}
	w.Run(ctx, true)
	if run, err := st.GetRun(ctx, id); err != nil || run.Status != store.Completed {
		t.Errorf("got %+v, %v; want the run completed", run, err)
	}
}
