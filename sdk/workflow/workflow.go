// Package workflow is the SDK for writing Replay workflows.
//
// A workflow is a Go function that does its work in steps. Each step's result
// is saved, so when a run is replayed after a crash, finished steps return
// their saved result instead of running again.
//
// Workflow code must be deterministic: given the same input and step results,
// it must call the same steps in the same order. Anything that can vary (the
// time, random numbers, network calls) belongs inside a step.
package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
)

// Func is a workflow. Its return value is saved as the run's output.
type Func func(ctx *Context, input json.RawMessage) (any, error)

// Journal writes the run's history, and traces its steps.
type Journal interface {
	// StartStep is called when a step starts. The returned function is called
	// when it ends, with the error that stopped the run, if any. A replayed step
	// ends at once.
	StartStep(ctx context.Context, stepID string, replayed bool) (context.Context, func(err error))
	SaveStep(ctx context.Context, stepID string, result json.RawMessage) error
	// StepReplayed records that a step returned its saved result.
	StepReplayed(ctx context.Context, stepID string) error
	// LLMCalled records that a step is about to call a language model.
	LLMCalled(ctx context.Context, stepID string) error
	// LLMReplied records the tokens of a reply, before the reply is checked,
	// and returns the tokens the run has used in all.
	LLMReplied(ctx context.Context, stepID string, tokens int) (used int, err error)
	// TokensUsed returns the tokens the run's LLM replies have used so far.
	TokensUsed(ctx context.Context) (int, error)
	// Sleep starts the step's timer, due d from now, unless it was started
	// before, and returns when it is due. If it is due, Sleep completes the step
	// and returns fired.
	Sleep(ctx context.Context, stepID string, d time.Duration) (due time.Time, fired bool, err error)
	// ReceiveSignal takes the oldest signal with the given name that no step
	// has received, and saves its payload as the step's result. It returns
	// false if there is none.
	ReceiveSignal(ctx context.Context, stepID, name string) (payload json.RawMessage, ok bool, err error)
}

// Context carries one execution of a run. Call its steps one at a time, from
// the workflow's own goroutine.
type Context struct {
	context.Context
	runID   string
	journal Journal
	history map[string]json.RawMessage // saved results by step ID
	order   []string                   // saved step IDs, in call order
	calls   int                        // steps called so far
	stepID  string                     // the latest of them
	llm     LLMConfig
	err     error // the error that stopped the run
}

// NewContext is called by the worker. history holds the results saved by
// earlier executions of the run, by step ID.
func NewContext(ctx context.Context, runID string, journal Journal, history map[string]json.RawMessage, llm LLMConfig) *Context {
	return &Context{Context: ctx, runID: runID, journal: journal, history: history, order: callOrder(history), llm: llm}
}

// callOrder returns the saved step IDs in the order they were called. A step
// ID ends with its call number, and steps finish in order, so a run's history
// holds the steps numbered 1 to len(history). An ID out of that range leaves
// its place empty, which no step matches.
func callOrder(history map[string]json.RawMessage) []string {
	order := make([]string, len(history))
	for id := range history {
		var n int
		if i := strings.LastIndexByte(id, '#'); i >= 0 {
			n, _ = strconv.Atoi(id[i+1:])
		}
		if n >= 1 && n <= len(order) {
			order[n-1] = id
		}
	}
	return order
}

// NondeterminismError reports that the workflow called a different step than
// its history has at that point, or returned before calling every step in its
// history: the code has changed, or depends on something that is not saved.
// The run fails, without a retry.
type NondeterminismError struct {
	Expected string // the step ID in history
	Got      string // the step ID the code called; empty if the workflow returned
}

func (e *NondeterminismError) Error() string {
	got := e.Got
	if got == "" {
		got = "the end of the workflow"
	}
	return fmt.Sprintf("non-determinism detected: expected %s, got %s", e.Expected, got)
}

// Err returns the error that stopped the run: a *StepError if a step failed,
// or any other error if the run was interrupted and should be replayed later.
func (c *Context) Err() error {
	if c.err != nil {
		return c.err
	}
	return c.Context.Err()
}

// Execute is called by the worker. It runs the workflow and returns its encoded
// output. If the workflow panics, it returns an error and the panic's stack.
//
// A workflow that returns before it has called every step in its history stops
// with a *NondeterminismError: see Err.
func (c *Context) Execute(fn Func, input json.RawMessage) (output json.RawMessage, stack string, err error) {
	return call(func() (json.RawMessage, error) {
		result, err := fn(c, input)
		if c.Err() == nil && c.calls < len(c.order) {
			c.err = &NondeterminismError{Expected: c.order[c.calls]}
		}
		if err != nil {
			return nil, err
		}
		return json.Marshal(result)
	})
}

// StepError reports that a step's function returned an error or panicked.
type StepError struct {
	StepID string
	Err    error
	Stack  string // where the step panicked, if it did
}

func (e *StepError) Error() string { return fmt.Sprintf("step %s: %v", e.StepID, e.Err) }
func (e *StepError) Unwrap() error { return e.Err }

type idempotencyKey struct{}

// IdempotencyKey returns the key of the step that ctx was passed to. It is the
// same every time the step runs, and different for every other step. Send it
// with external calls, so that the other system can drop duplicates.
func IdempotencyKey(ctx context.Context) string {
	key, _ := ctx.Value(idempotencyKey{}).(string)
	return key
}

// Step runs fn and saves its result, or returns the saved result if the step
// already finished in an earlier execution. T must survive a round trip
// through JSON.
//
// A crash after fn returns but before its result is saved makes fn run again,
// so steps run at least once, not exactly once. See IdempotencyKey.
//
// An error stops the run: every later Step returns the same error.
func Step[T any](ctx *Context, name string, fn func(context.Context) (T, error)) (T, error) {
	var result T
	raw, err := ctx.step(name, func(stepCtx context.Context) (any, error) { return fn(stepCtx) })
	if err != nil {
		return result, err
	}
	// Decode even when fn has just run, so that the workflow sees the same
	// value now as it would on replay.
	if err := json.Unmarshal(raw, &result); err != nil {
		ctx.err = fmt.Errorf("decode result of step %s: %w", name, err)
	}
	return result, ctx.err
}

// started is a step that has begun.
type started struct {
	id       string
	saved    json.RawMessage // the result from history, if replayed
	replayed bool
	ctx      context.Context // the step's own context, for tracing
	end      func(error)     // to call when a step that is not replayed ends
}

// begin starts the next step. If the step finished in an earlier execution,
// begin records the replay and returns the saved result.
func (c *Context) begin(name string) (started, error) {
	if err := c.Err(); err != nil {
		return started{}, err
	}
	c.calls++
	s := started{id: fmt.Sprintf("%s#%d", name, c.calls)}
	c.stepID = s.id

	// Until the run passes the end of its history, each call must be the step
	// that history has at that point.
	if c.calls <= len(c.order) && s.id != c.order[c.calls-1] {
		c.err = &NondeterminismError{Expected: c.order[c.calls-1], Got: s.id}
		return s, c.err
	}
	if saved, ok := c.history[s.id]; ok {
		slog.Info("step from history", "step", s.id)
		ctx, end := c.journal.StartStep(c.Context, s.id, true)
		if err := c.journal.StepReplayed(ctx, s.id); err != nil {
			c.err = fmt.Errorf("record replay of step %s: %w", s.id, err)
		}
		end(c.err)
		s.saved, s.replayed = saved, true
		return s, c.err
	}
	s.ctx, s.end = c.journal.StartStep(c.Context, s.id, false)
	return s, nil
}

func (c *Context) step(name string, fn func(context.Context) (any, error)) (json.RawMessage, error) {
	s, err := c.begin(name)
	if err != nil || s.replayed {
		return s.saved, err
	}
	defer func() { s.end(c.err) }()
	id := s.id

	slog.Info("step running", "step", id)
	stepCtx := context.WithValue(s.ctx, idempotencyKey{}, c.runID+":"+id)
	result, stack, err := call(func() (any, error) { return fn(stepCtx) })
	if err != nil {
		if c.Context.Err() != nil {
			c.err = fmt.Errorf("step %s interrupted: %w", id, err)
		} else {
			c.err = &StepError{StepID: id, Err: err, Stack: stack}
		}
		return nil, c.err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		c.err = &StepError{StepID: id, Err: err}
		return nil, c.err
	}
	if err := c.journal.SaveStep(s.ctx, id, raw); err != nil {
		c.err = fmt.Errorf("save step %s: %w", id, err)
		return nil, c.err
	}
	return raw, nil
}

// call runs fn and turns a panic into an error, so that it cannot take down the
// worker. A panic in a goroutine that fn starts cannot be caught here.
func call[T any](fn func() (T, error)) (result T, stack string, err error) {
	defer func() {
		if p := recover(); p != nil {
			stack = string(debug.Stack())
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	result, err = fn()
	return result, "", err
}
