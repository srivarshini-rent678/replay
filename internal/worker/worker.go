// Package worker executes workflow runs.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// Worker executes runs one at a time. There are no leases yet, so only one
// worker may use a database at once.
type Worker struct {
	Store     store.Store
	Workflows map[string]workflow.Func // by workflow type

	// CrashAfter names a step. The worker kills its own process as soon as
	// that step is saved. For crash tests and demos only.
	CrashAfter string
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

	wctx := workflow.NewContext(ctx, journal{w.Store, id, w.CrashAfter}, history)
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
	store      store.Store
	runID      string
	crashAfter string
}

func (j journal) SaveStep(ctx context.Context, stepID string, result json.RawMessage) error {
	if err := j.store.SaveStep(ctx, j.runID, stepID, result); err != nil {
		return err
	}
	if name := stepID[:strings.LastIndexByte(stepID, '#')]; name == j.crashAfter {
		slog.Warn("crashing on purpose", "after_step", stepID)
		kill()
	}
	return nil
}

// kill ends the process at once with SIGKILL (TerminateProcess on Windows), so
// no deferred function or signal handler runs.
func kill() {
	p, err := os.FindProcess(os.Getpid())
	if err == nil {
		err = p.Kill()
	}
	if err != nil {
		panic(err)
	}
	select {} // until the signal arrives
}
