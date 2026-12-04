// Package worker executes workflow runs.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// Worker executes runs one at a time. There are no leases yet, so only one
// worker may use a database at once.
type Worker struct {
	Store     store.Store
	Workflows map[string]workflow.Func // by workflow type
}

// RunAll executes every unfinished run once, then returns.
func (w *Worker) RunAll(ctx context.Context) error {
	ids, err := w.Store.UnfinishedRuns(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		if err := w.Run(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("run %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// Run executes one run, replaying the steps it has already finished. It
// returns an error if the run was interrupted; the run then stays unfinished
// and can be executed again. A workflow that fails is not an error here: the
// failure is saved as the run's outcome.
func (w *Worker) Run(ctx context.Context, id string) error {
	run, err := w.Store.GetRun(ctx, id)
	if err != nil {
		return err
	}
	fn, ok := w.Workflows[run.Type]
	if !ok {
		return fmt.Errorf("unknown workflow type %q", run.Type)
	}
	history, err := w.Store.StepResults(ctx, id)
	if err != nil {
		return err
	}
	slog.Info("run started", "run", id, "type", run.Type, "steps_in_history", len(history))

	wctx := workflow.NewContext(ctx, journal{w.Store, id}, history)
	result, err := fn(wctx, run.Input)

	// The error that stopped the run counts even if the workflow ignored it.
	if stopped := wctx.Err(); stopped != nil {
		var stepErr *workflow.StepError
		if !errors.As(stopped, &stepErr) {
			return stopped
		}
		err = stopped
	}

	status := store.Completed
	if err != nil {
		status = store.Failed
		result = map[string]string{"error": err.Error()}
	}
	output, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("encode output: %w", err)
	}
	if err := w.Store.FinishRun(ctx, id, status, output); err != nil {
		return err
	}
	slog.Info("run finished", "run", id, "status", status, "output", string(output))
	return nil
}

// journal saves the steps of one run.
type journal struct {
	store store.Store
	runID string
}

func (j journal) SaveStep(ctx context.Context, stepID string, result json.RawMessage) error {
	return j.store.SaveStep(ctx, j.runID, stepID, result)
}
