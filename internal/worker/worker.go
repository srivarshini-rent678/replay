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
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/srivarshini-rent678/replay/internal/queue"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/tracing"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

const pollInterval = 200 * time.Millisecond

// Worker claims tasks and executes their runs, one at a time. Any number of
// workers can share a database.
type Worker struct {
	ID        string
	Store     store.Store
	Workflows map[string]workflow.Func // by workflow type
	// Versions is the version of each workflow's code, by workflow type; 1 if
	// absent. A run started with another version fails without running.
	Versions  map[string]int
	Lease     time.Duration // how long a dead worker keeps its task
	RetryBase time.Duration // longest delay before a step's first retry
	LLM       workflow.LLMConfig
	Tracer    trace.Tracer // nil means the global tracer provider's

	// CrashAfter names a step. The worker kills its own process as soon as
	// that step is saved. For crash tests and demos only.
	CrashAfter string

	// PauseBeforeWrite freezes the worker, heartbeat included, for this long
	// before its next history write. For stale-lease tests only.
	PauseBeforeWrite time.Duration
	frozen           sync.Mutex // held while paused; heartbeats need it
}

// Run executes tasks until ctx is cancelled or, if drain is set, until every
// run has finished or waits for a signal.
func (w *Worker) Run(ctx context.Context, drain bool) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	go w.reap(ctx)
	go w.wakeTimers(ctx)
	go w.announce(ctx)

	for ctx.Err() == nil {
		lease, err := w.Store.Claim(ctx, w.ID, w.Lease)
		if err == nil && lease != nil {
			if err := w.execute(ctx, *lease); err != nil {
				// The lease expires, and then any worker can try again.
				slog.Error("run interrupted", "run", lease.RunID, "err", err)
			}
			continue
		}
		if err == nil && drain {
			var idle bool
			if idle, err = queue.Idle(ctx, w.Store.DB); idle {
				return
			}
		}
		if err != nil && ctx.Err() == nil {
			slog.Error("claim task", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}
}

// reap returns the tasks of dead workers to the queue.
func (w *Worker) reap(ctx context.Context) {
	tick := time.NewTicker(w.Lease / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if n, err := queue.Reap(ctx, w.Store.DB); err != nil && ctx.Err() == nil {
			slog.Error("reap expired leases", "err", err)
		} else if n > 0 {
			slog.Warn("expired leases returned to the queue", "tasks", n)
		}
	}
}

// presenceInterval is how often a worker says it is alive.
const presenceInterval = 2 * time.Second

// announce records that the worker is alive until ctx ends, and then that it
// has gone.
func (w *Worker) announce(ctx context.Context) {
	tick := time.NewTicker(presenceInterval)
	defer tick.Stop()
	for {
		if err := w.Store.WorkerSeen(ctx, w.ID); err != nil && ctx.Err() == nil {
			slog.Error("record presence", "err", err)
		}
		select {
		case <-ctx.Done():
			gone, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			w.Store.WorkerGone(gone, w.ID)
			return
		case <-tick.C:
		}
	}
}

// wakeTimers returns sleeping runs to the queue when their timer is due.
func (w *Worker) wakeTimers(ctx context.Context) {
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if _, err := queue.WakeTimers(ctx, w.Store.DB); err != nil && ctx.Err() == nil {
			slog.Error("wake timers", "err", err)
		}
	}
}

// heartbeat extends the lease until ctx ends. If the lease is lost, it calls
// stop to interrupt the run.
func (w *Worker) heartbeat(ctx context.Context, stop func(), lease queue.Lease) {
	tick := time.NewTicker(w.Lease / 3)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		w.frozen.Lock()
		err := lease.Extend(ctx, w.Store.DB, w.Lease)
		w.frozen.Unlock()
		if errors.Is(err, queue.ErrLeaseLost) {
			stop()
			return
		}
		if err != nil && ctx.Err() == nil {
			slog.Error("extend lease", "run", lease.RunID, "err", err)
		}
	}
}

// execute runs one workflow, replaying the steps it has already finished. It
// returns an error if the run was interrupted. A workflow that fails is not an
// error here: the failure is saved as the run's outcome.
func (w *Worker) execute(ctx context.Context, lease queue.Lease) error {
	run, err := w.Store.GetRun(ctx, lease.RunID)
	if err != nil {
		return err
	}
	fn, ok := w.Workflows[run.Type]
	if !ok {
		return fmt.Errorf("unknown workflow type %q", run.Type)
	}
	if mine := w.version(run.Type); run.Version != mine {
		// Its history was written by other code: replaying it here could take
		// different decisions. No other attempt would do better.
		return w.failRun(ctx, lease, run, fmt.Errorf("version mismatch: run v%d, worker v%d", run.Version, mine))
	}
	history, err := w.Store.StepResults(ctx, run.ID)
	if err != nil {
		return err
	}
	slog.Info("run started", "run", run.ID, "type", run.Type, "token", lease.Token, "steps_in_history", len(history))

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go w.heartbeat(runCtx, stop, lease)

	// Step spans are children of the run's root span, whichever worker runs them.
	runCtx = tracing.RunContext(runCtx, run.TraceParent)
	j := &journal{w: w, lease: lease, run: run, attempt: lease.Attempts + 1}
	wctx := workflow.NewContext(runCtx, run.ID, j, history, w.LLM)
	output, stack, err := wctx.Execute(fn, run.Input)
	stopped := wctx.Err()
	stop() // no heartbeat may run while the task is being finished

	// The error that stopped the run counts even if the workflow ignored it.
	var waiting *workflow.Waiting
	if errors.As(stopped, &waiting) {
		if err := w.Store.Suspend(ctx, lease, waiting); err != nil {
			return err
		}
		slog.Info("run waiting", "run", run.ID, "reason", waiting)
		return nil
	}
	var nondeterminism *workflow.NondeterminismError
	if errors.As(stopped, &nondeterminism) {
		// Replaying again would meet the same mismatch.
		return w.failRun(ctx, lease, run, nondeterminism)
	}
	if stopped != nil {
		var stepErr *workflow.StepError
		if !errors.As(stopped, &stepErr) {
			return stopped
		}
		retry, err := w.Store.FailStep(ctx, lease, stepErr, w.RetryBase, errorOutput(stepErr))
		if err != nil {
			return err
		}
		slog.Warn("step failed", "run", run.ID, "err", stepErr, "retry", retry)
		if !retry {
			w.endRun(run, store.Failed, stepErr)
		}
		return nil
	}

	status, failure := store.Completed, err
	if failure != nil {
		status = store.Failed
		output = errorOutput(failure)
		err = w.Store.FailRun(ctx, lease, failure, stack, output)
	} else {
		err = w.Store.CompleteRun(ctx, lease, output)
	}
	if err != nil {
		return err
	}
	slog.Info("run finished", "run", run.ID, "status", status, "output", string(output))
	w.endRun(run, status, failure)
	return nil
}

// version is the version of the worker's code for a workflow type.
func (w *Worker) version(workflowType string) int {
	if v, ok := w.Versions[workflowType]; ok {
		return v
	}
	return 1
}

// failRun ends a run that no retry can help, with workflow.failed in its
// history.
func (w *Worker) failRun(ctx context.Context, lease queue.Lease, run store.Run, failure error) error {
	if err := w.Store.FailRun(ctx, lease, failure, "", errorOutput(failure)); err != nil {
		return err
	}
	slog.Error("run failed", "run", run.ID, "err", failure)
	w.endRun(run, store.Failed, failure)
	return nil
}

func (w *Worker) tracer() trace.Tracer {
	if w.Tracer != nil {
		return w.Tracer
	}
	return otel.Tracer("github.com/srivarshini-rent678/replay/internal/worker")
}

// endRun records the run's root span, once the run has ended.
func (w *Worker) endRun(run store.Run, status string, failure error) {
	tracing.EndRun(w.tracer(), run.TraceParent, "run "+run.Type, run.CreatedAt, failure,
		attribute.String("run_id", run.ID),
		attribute.String("workflow", run.Type),
		attribute.String("status", status),
		attribute.String("worker_id", w.ID),
	)
}

// errorOutput is the output of a failed run.
func errorOutput(err error) json.RawMessage {
	output, _ := json.Marshal(map[string]string{"error": err.Error()}) // cannot fail
	return output
}

// journal saves and traces the steps of one execution of a run.
type journal struct {
	w       *Worker
	lease   queue.Lease
	run     store.Run
	attempt int // of the next step that is not replayed
}

func (j *journal) StartStep(ctx context.Context, stepID string, replayed bool) (context.Context, func(error)) {
	attrs := []attribute.KeyValue{
		attribute.String("run_id", j.run.ID),
		attribute.String("step_id", stepID),
		attribute.String("worker_id", j.w.ID),
		attribute.Int64("fencing_token", j.lease.Token),
		attribute.Bool("replayed", replayed),
	}
	if !replayed {
		attrs = append(attrs, attribute.Int("attempt", j.attempt))
	}
	name := stepID[:strings.LastIndexByte(stepID, '#')]
	ctx, span := j.w.tracer().Start(ctx, name, trace.WithAttributes(attrs...))
	return ctx, func(err error) {
		if !replayed {
			j.attempt = 1 // saving a step starts the next one's attempts from zero
		}
		var waiting *workflow.Waiting
		if errors.As(err, &waiting) {
			span.SetAttributes(attribute.String("waiting", waiting.Error()))
		} else if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}

func (j *journal) SaveStep(ctx context.Context, stepID string, result json.RawMessage) error {
	defer j.w.pause()()
	if err := j.w.Store.SaveStep(ctx, j.lease, stepID, result); err != nil {
		return err
	}
	j.completed(stepID)
	return nil
}

func (j *journal) Sleep(ctx context.Context, stepID string, d time.Duration) (time.Time, bool, error) {
	due, fired, err := j.w.Store.Sleep(ctx, j.lease, stepID, d)
	if fired && err == nil {
		j.completed(stepID)
	}
	return due, fired, err
}

func (j *journal) ReceiveSignal(ctx context.Context, stepID, name string) (json.RawMessage, bool, error) {
	payload, ok, err := j.w.Store.ReceiveSignal(ctx, j.lease, stepID, name)
	if ok && err == nil {
		j.completed(stepID)
	}
	return payload, ok, err
}

// completed is called once a step is saved.
func (j *journal) completed(stepID string) {
	if name := stepID[:strings.LastIndexByte(stepID, '#')]; name == j.w.CrashAfter {
		slog.Warn("crashing on purpose", "after_step", stepID)
		kill()
	}
}

func (j *journal) StepReplayed(ctx context.Context, stepID string) error {
	defer j.w.pause()()
	return j.w.Store.StepReplayed(ctx, j.lease, stepID)
}

func (j *journal) LLMCalled(ctx context.Context, stepID string) error {
	return j.w.Store.LLMCalled(ctx, j.lease, stepID)
}

func (j *journal) LLMReplied(ctx context.Context, stepID string, tokens int) (int, error) {
	return j.w.Store.LLMReplied(ctx, j.lease, stepID, tokens)
}

func (j *journal) TokensUsed(ctx context.Context) (int, error) {
	return j.w.Store.TokensUsed(ctx, j.lease.RunID)
}

// pause sleeps once if PauseBeforeWrite is set. The caller writes to history
// and then calls the returned function, which lets heartbeats continue.
func (w *Worker) pause() (resume func()) {
	d := w.PauseBeforeWrite
	if d == 0 {
		return func() {}
	}
	w.PauseBeforeWrite = 0
	w.frozen.Lock()
	slog.Warn("pausing on purpose", "for", d)
	time.Sleep(d)
	return w.frozen.Unlock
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
