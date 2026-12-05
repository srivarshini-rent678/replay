package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/srivarshini-rent678/replay/internal/queue"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/storetest"
	"github.com/srivarshini-rent678/replay/internal/tracing"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// lease is short so that tests recover from crashes quickly, but long enough
// that a slow CI machine does not miss heartbeats.
const lease = 2 * time.Second

func TestClaimsAreDistinct(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	const tasks = 50
	for range tasks {
		if _, err := st.CreateRun(ctx, "test", json.RawMessage("null")); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	claims := map[string]int{}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				l, err := queue.Claim(ctx, st.DB, fmt.Sprint("worker-", i), time.Minute)
				if err != nil {
					t.Error(err)
				}
				// SKIP LOCKED may miss a task that another worker is claiming,
				// but that worker then has it.
				if l == nil || err != nil {
					return
				}
				mu.Lock()
				claims[l.RunID]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(claims) != tasks {
		t.Errorf("%d tasks claimed, want %d", len(claims), tasks)
	}
	for id, n := range claims {
		if n != 1 {
			t.Errorf("task of run %s claimed %d times", id, n)
		}
	}
}

// Several workers share a queue, and one step outlives its lease. Heartbeats
// must keep every step from running twice.
func TestWorkersShareQueue(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	var mu sync.Mutex
	ran := map[string]int{}
	workflows := map[string]workflow.Func{
		"test": func(wctx *workflow.Context, input json.RawMessage) (any, error) {
			return workflow.Step(wctx, "step", func(context.Context) (int, error) {
				mu.Lock()
				ran[string(input)]++
				mu.Unlock()
				if string(input) == "0" {
					time.Sleep(2 * lease)
				}
				return 0, nil
			})
		},
	}
	const runs = 40
	for i := range runs {
		if _, err := st.CreateRun(ctx, "test", json.RawMessage(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := Worker{ID: fmt.Sprint("worker-", i), Store: st, Lease: lease, Workflows: workflows}
			w.Run(ctx, true)
		}()
	}
	wg.Wait()

	if len(ran) != runs {
		t.Errorf("%d runs executed, want %d", len(ran), runs)
	}
	for run, n := range ran {
		if n != 1 {
			t.Errorf("run %s executed %d times", run, n)
		}
	}
}

func TestReplay(t *testing.T) {
	st, _ := storetest.New(t)
	ctx, interrupt := context.WithCancel(context.Background())
	defer interrupt()

	calls := map[string]int{}
	var seen []string // what the workflow saw after two steps, per execution

	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			// Different on every call, so only a saved result can match.
			n, err := workflow.Step(wctx, "random", func(context.Context) (int64, error) {
				calls["random"]++
				return rand.Int63(), nil
			})
			if err != nil {
				return nil, err
			}
			// Raw JSON must come back byte for byte.
			raw, err := workflow.Step(wctx, "raw", func(context.Context) (json.RawMessage, error) {
				calls["raw"]++
				return json.RawMessage(`{"b":1e3,"a":2}`), nil
			})
			if err != nil {
				return nil, err
			}
			seen = append(seen, fmt.Sprintf("%d %s", n, raw))
			return workflow.Step(wctx, "last", func(context.Context) (string, error) {
				calls["last"]++
				if calls["last"] == 1 {
					interrupt()
					return "", errors.New("interrupted")
				}
				return "done", nil
			})
		},
	}}

	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	w.Run(ctx, true) // returns when the step interrupts it
	w.Run(context.Background(), true)

	if len(seen) != 2 || seen[0] != seen[1] {
		t.Errorf("replay saw different results: %q", seen)
	}
	if calls["random"] != 1 || calls["raw"] != 1 || calls["last"] != 2 {
		t.Errorf("got calls %v; finished steps must run once, the interrupted step twice", calls)
	}
	run, err := st.GetRun(context.Background(), id)
	if err != nil || run.Status != store.Completed || string(run.Output) != `"done"` {
		t.Errorf("got run %+v, %v; want it completed", run, err)
	}
}

// A worker freezes past its lease, and another takes over its run. When the
// first one wakes up, while the second is still running the same step, its
// write must be rejected.
func TestStaleLeaseWriteIsRejected(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}

	staleRunning := make(chan struct{})
	staleWrote := make(chan struct{})
	var staleErr error
	stale := Worker{ID: "stale", Store: st, Lease: lease, PauseBeforeWrite: 3 * lease, Workflows: map[string]workflow.Func{
		"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			_, staleErr = workflow.Step(wctx, "step", func(context.Context) (string, error) {
				close(staleRunning)
				return "stale", nil
			})
			close(staleWrote)
			return nil, staleErr
		},
	}}
	fresh := Worker{ID: "fresh", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			return workflow.Step(wctx, "step", func(context.Context) (string, error) {
				<-staleWrote
				return "fresh", nil
			})
		},
	}}

	staleCtx, stopStale := context.WithCancel(ctx)
	staleStopped := make(chan struct{})
	go func() {
		stale.Run(staleCtx, true)
		close(staleStopped)
	}()
	<-staleRunning
	fresh.Run(ctx, true)
	stopStale()
	<-staleStopped

	if !errors.Is(staleErr, queue.ErrLeaseLost) {
		t.Errorf("stale write: got %v, want %v", staleErr, queue.ErrLeaseLost)
	}
	if run, err := st.GetRun(ctx, id); err != nil || string(run.Output) != `"fresh"` {
		t.Errorf("got run %+v, %v; want the fresh worker's output", run, err)
	}
}

func TestRetries(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	calls := map[string]int{}
	// failing returns a step that fails the given number of times.
	failing := func(name string, failures int) func(context.Context) (int, error) {
		return func(context.Context) (int, error) {
			calls[name]++
			if calls[name] <= failures {
				return 0, errors.New("boom")
			}
			return 0, nil
		}
	}
	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"always-fails": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			return workflow.Step(wctx, "bad", failing("bad", 1000))
		},
		// Eight failures in all, but the limit is per step.
		"recovers": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			if _, err := workflow.Step(wctx, "a", failing("a", 4)); err != nil {
				return nil, err
			}
			return workflow.Step(wctx, "b", failing("b", 4))
		},
	}}
	want := map[string]string{"always-fails": store.Failed, "recovers": store.Completed}
	ids := map[string]string{}
	for name := range want {
		id, err := st.CreateRun(ctx, name, json.RawMessage("null"))
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = id
	}

	w.Run(ctx, true)

	for name, status := range want {
		if run, err := st.GetRun(ctx, ids[name]); err != nil || run.Status != status {
			t.Errorf("%s: got run %+v, %v; want it %s", name, run, err, status)
		}
	}
	if calls["bad"] != 5 || calls["a"] != 5 || calls["b"] != 5 {
		t.Errorf("got calls %v, want 5 of each", calls)
	}
}

func TestTokenBudget(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	calls := 0
	w := Worker{ID: "worker", Store: st, Lease: lease,
		LLM: workflow.LLMConfig{TokenBudget: 100, Backend: func(context.Context, string) (workflow.LLMReply, error) {
			calls++
			return workflow.LLMReply{Tokens: 60}, nil
		}},
		Workflows: map[string]workflow.Func{
			"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
				if _, err := workflow.LLM(wctx, "ask", "within the budget", nil); err != nil {
					return nil, err
				}
				return workflow.LLM(wctx, "ask", "over the budget", nil)
			},
		}}
	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}

	w.Run(ctx, true)

	run, err := st.GetRun(ctx, id)
	if err != nil || run.Status != store.Failed || !strings.Contains(string(run.Output), "token budget") {
		t.Errorf("got run %+v, %v; want it failed over its token budget", run, err)
	}
	var recorded int
	err = st.DB.QueryRow(ctx, `SELECT count(*) FROM history_events WHERE run_id = $1 AND kind = 'llm.called'`, id).Scan(&recorded)
	if err != nil || calls != 2 || recorded != calls {
		t.Errorf("%d LLM calls, %d in history, %v; want 2 and no retry", calls, recorded, err)
	}
}

// A rejected reply's tokens count, so the retry goes over the budget.
func TestTokenBudgetCountsRejectedReplies(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	calls := 0
	w := Worker{ID: "worker", Store: st, Lease: lease,
		LLM: workflow.LLMConfig{TokenBudget: 50, Backend: func(context.Context, string) (workflow.LLMReply, error) {
			calls++
			return workflow.LLMReply{Text: fmt.Sprint(calls), Tokens: 30}, nil
		}},
		Workflows: map[string]workflow.Func{
			"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
				return workflow.LLM(wctx, "ask", "hi", func(reply string) error {
					if reply == "1" {
						return errors.New("invalid")
					}
					return nil
				})
			},
		}}
	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}

	w.Run(ctx, true)

	run, err := st.GetRun(ctx, id)
	if err != nil || run.Status != store.Failed || !strings.Contains(string(run.Output), "60 used, budget is 50") {
		t.Errorf("got run %+v, %v; want it failed with 60 of 50 tokens used", run, err)
	}
	if calls != 2 {
		t.Errorf("got %d LLM calls, want 2", calls)
	}
}

func explode(context.Context) (int, error) { panic("boom") }

func TestPanickingStepFailsOnlyItsRun(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"panics": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			return workflow.Step(wctx, "bad", explode)
		},
		"works": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			return workflow.Step(wctx, "good", func(context.Context) (int, error) { return 1, nil })
		},
	}}
	// The panicking run is first in the queue, so the others need the worker to
	// survive it.
	want := []string{store.Failed, store.Completed, store.Completed}
	var ids []string
	for _, name := range []string{"panics", "works", "works"} {
		id, err := st.CreateRun(ctx, name, json.RawMessage("null"))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	w.Run(ctx, true)

	for i, id := range ids {
		if run, err := st.GetRun(ctx, id); err != nil || run.Status != want[i] {
			t.Errorf("run %d: got %+v, %v; want it %s", i, run, err, want[i])
		}
	}
	var failures, withStack int
	err := st.DB.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE payload->>'error' = 'panic: boom' AND payload->>'stack' LIKE '%worker.explode%')
		FROM history_events WHERE run_id = $1 AND kind = 'step.failed'`, ids[0]).Scan(&failures, &withStack)
	if err != nil || failures != queue.MaxAttempts || withStack != failures {
		t.Errorf("%d failures in history, %d with the panic's stack, %v; want %d of each", failures, withStack, err, queue.MaxAttempts)
	}
}

func TestPanickingWorkflowFailsWithoutRetry(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	calls := 0
	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"panics": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			calls++
			return explode(wctx)
		},
		"works": func(*workflow.Context, json.RawMessage) (any, error) { return 1, nil },
	}}
	panics, err := st.CreateRun(ctx, "panics", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	works, err := st.CreateRun(ctx, "works", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}

	w.Run(ctx, true)

	if run, err := st.GetRun(ctx, panics); err != nil || run.Status != store.Failed || calls != 1 {
		t.Errorf("got run %+v, %v after %d calls; want it failed after 1", run, err, calls)
	}
	if run, err := st.GetRun(ctx, works); err != nil || run.Status != store.Completed {
		t.Errorf("next run: got %+v, %v; want it completed", run, err)
	}
	var message, stack string
	err = st.DB.QueryRow(ctx, `
		SELECT payload->>'error', payload->>'stack'
		FROM history_events WHERE run_id = $1 AND kind = 'workflow.failed'`, panics).Scan(&message, &stack)
	if err != nil || message != "panic: boom" || !strings.Contains(stack, "worker.explode") {
		t.Errorf("got %q, %v in history; want the panic with its stack: %s", message, err, stack)
	}
}

// TestResumeAfterKill runs a worker in a child process that kills itself after
// step 2, then checks that this process resumes the run from step 3.
func TestResumeAfterKill(t *testing.T) {
	var ran []string
	workflows := map[string]workflow.Func{
		"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			for _, name := range []string{"one", "two", "three"} {
				_, err := workflow.Step(wctx, name, func(context.Context) (int, error) {
					ran = append(ran, name)
					return 0, nil
				})
				if err != nil {
					return nil, err
				}
			}
			return nil, nil
		},
	}
	ctx := context.Background()

	if url := os.Getenv("REPLAY_TEST_CHILD_DB"); url != "" {
		db, err := pgxpool.New(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		w := Worker{ID: "child", Store: store.Store{DB: db}, Lease: lease, Workflows: workflows, CrashAfter: "two"}
		w.Run(ctx, true)
		t.Fatal("child worker survived")
	}

	st, url := storetest.New(t)
	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestResumeAfterKill$")
	child.Env = append(os.Environ(), "REPLAY_TEST_CHILD_DB="+url)
	out, err := child.CombinedOutput()
	if err == nil || strings.Contains(string(out), "survived") {
		t.Fatalf("child was not killed: %v: %s", err, out)
	}
	if saved, err := st.StepResults(ctx, id); err != nil || len(saved) != 2 {
		t.Fatalf("after the kill: %d steps saved, %v; want 2: %s", len(saved), err, out)
	}

	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: workflows}
	w.Run(ctx, true)
	if len(ran) != 1 || ran[0] != "three" {
		t.Errorf("steps run after restart: %v; want only three", ran)
	}
	if run, err := st.GetRun(ctx, id); err != nil || run.Status != store.Completed {
		t.Errorf("got run %+v, %v; want it completed", run, err)
	}

	rows, _ := st.DB.Query(ctx, `
		SELECT concat_ws(' ', kind, nullif(step_id, ''), payload->>'worker_id', payload->>'fencing_token')
		FROM (SELECT seq, kind, step_id, CASE WHEN kind = 'lease.acquired' THEN payload END AS payload
		      FROM history_events WHERE run_id = $1) e
		ORDER BY seq`, id)
	events, err := pgx.CollectRows(rows, pgx.RowTo[string])
	want := []string{
		"lease.acquired child 1",
		"step.completed one#1",
		"step.completed two#2",
		"lease.acquired worker 2",
		"step.replayed one#1",
		"step.replayed two#2",
		"step.completed three#3",
	}
	if err != nil || !slices.Equal(events, want) {
		t.Errorf("got history %q, %v; want %q", events, err, want)
	}
}

// A sleeping run holds no worker: one worker finishes another run while the
// first one sleeps, and then resumes the first.
func TestSleepReleasesWorker(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	const nap = 1500 * time.Millisecond
	var order []string
	ran := func(name string) func(context.Context) (int, error) {
		return func(context.Context) (int, error) {
			order = append(order, name)
			return 0, nil
		}
	}
	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"sleepy": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			if _, err := workflow.Step(wctx, "before", ran("before")); err != nil {
				return nil, err
			}
			if err := workflow.Sleep(wctx, nap); err != nil {
				return nil, err
			}
			return workflow.Step(wctx, "after", ran("after"))
		},
		"quick": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			return workflow.Step(wctx, "quick", ran("quick"))
		},
	}}
	sleepy, err := st.CreateRun(ctx, "sleepy", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateRun(ctx, "quick", json.RawMessage("null")); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	w.Run(ctx, true)

	if want := []string{"before", "quick", "after"}; !slices.Equal(order, want) {
		t.Errorf("steps ran in order %v, want %v", order, want)
	}
	if elapsed := time.Since(start); elapsed < nap {
		t.Errorf("run finished after %v, sooner than its %v sleep", elapsed, nap)
	}
	if run, err := st.GetRun(ctx, sleepy); err != nil || run.Status != store.Completed {
		t.Errorf("got run %+v, %v; want it completed", run, err)
	}
	history, err := st.History(ctx, sleepy)
	var kinds []string
	for _, e := range history {
		kinds = append(kinds, strings.TrimSpace(e.Kind+" "+e.StepID))
	}
	want := []string{
		"lease.acquired", "step.completed before#1", "run.waiting sleep#2",
		"lease.acquired", "step.replayed before#1", "step.completed sleep#2", "step.completed after#3",
	}
	if err != nil || !slices.Equal(kinds, want) {
		t.Errorf("got history %q, %v; want %q", kinds, err, want)
	}
}

// A run that waits for a signal holds no worker and does not keep a draining
// worker busy. A signal sent before the run waits is kept for it.
func TestSignals(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"double": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			n, err := workflow.WaitForSignal[int](wctx, "number")
			return 2 * n, err
		},
	}}
	later, err := st.CreateRun(ctx, "double", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	early, err := st.CreateRun(ctx, "double", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SendSignal(ctx, early, "number", json.RawMessage("1")); err != nil {
		t.Fatal(err)
	}

	w.Run(ctx, true) // returns while one run waits
	if run, err := st.GetRun(ctx, early); err != nil || string(run.Output) != "2" {
		t.Errorf("signal sent early: got run %+v, %v; want output 2", run, err)
	}
	var status string
	if err := st.DB.QueryRow(ctx, `SELECT status FROM tasks WHERE run_id = $1`, later).Scan(&status); err != nil || status != "waiting" {
		t.Fatalf("task of the waiting run is %q, %v; want waiting", status, err)
	}
	if err := st.SendSignal(ctx, later, "other", json.RawMessage("5")); err != nil {
		t.Fatal(err)
	}
	if err := st.DB.QueryRow(ctx, `SELECT status FROM tasks WHERE run_id = $1`, later).Scan(&status); err != nil || status != "waiting" {
		t.Fatalf("after another signal, the task is %q, %v; want waiting", status, err)
	}
	if err := st.SendSignal(ctx, later, "number", json.RawMessage("21")); err != nil {
		t.Fatal(err)
	}
	w.Run(ctx, true)
	if run, err := st.GetRun(ctx, later); err != nil || string(run.Output) != "42" {
		t.Errorf("signal sent while waiting: got run %+v, %v; want output 42", run, err)
	}

	for id, want := range map[string]error{
		later:                                  store.ErrFinished,
		"00000000-0000-0000-0000-000000000000": store.ErrNotFound,
		"not-a-uuid":                           store.ErrNotFound,
	} {
		if err := st.SendSignal(ctx, id, "number", nil); !errors.Is(err, want) {
			t.Errorf("signal to %s: got %v, want %v", id, err, want)
		}
	}
}

// A run that waits for a signal on one worker and finishes on another has one
// trace: a root span with the ID stored with the run, and a span per step.
func TestTrace(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	exporter := tracetest.NewInMemoryExporter()
	tracer := tracing.NewProvider(sdktrace.WithSyncer(exporter)).Tracer("test")
	fn := func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
		if _, err := workflow.Step(wctx, "a", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return nil, err
		}
		if _, err := workflow.WaitForSignal[int](wctx, "go"); err != nil {
			return nil, err
		}
		return workflow.Step(wctx, "b", func(context.Context) (int, error) { return 2, nil })
	}
	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	for _, workerID := range []string{"w1", "w2"} {
		w := Worker{ID: workerID, Store: st, Lease: lease, Tracer: tracer, Workflows: map[string]workflow.Func{"test": fn}}
		w.Run(ctx, true)
		if err := st.SendSignal(ctx, id, "go", json.RawMessage("1")); err != nil && workerID == "w1" {
			t.Fatal(err)
		}
	}
	run, err := st.GetRun(ctx, id)
	if err != nil || run.Status != store.Completed {
		t.Fatalf("got run %+v, %v; want it completed", run, err)
	}
	root := trace.SpanContextFromContext(tracing.RunContext(ctx, run.TraceParent))

	var got []string
	for _, s := range exporter.GetSpans() {
		if s.SpanContext.TraceID() != root.TraceID() {
			t.Errorf("span %s is in trace %s, want %s", s.Name, s.SpanContext.TraceID(), root.TraceID())
		}
		attrs := map[string]string{}
		for _, a := range s.Attributes {
			attrs[string(a.Key)] = a.Value.Emit()
		}
		if s.Name == "run test" {
			if s.SpanContext.SpanID() != root.SpanID() || s.Parent.IsValid() || attrs["status"] != "completed" {
				t.Errorf("root span %s, parent %v, attributes %v; want ID %s, no parent, completed",
					s.SpanContext.SpanID(), s.Parent.SpanID(), attrs, root.SpanID())
			}
			got = append(got, "root")
			continue
		}
		if s.Parent.SpanID() != root.SpanID() {
			t.Errorf("span %s has parent %s, want the root %s", s.Name, s.Parent.SpanID(), root.SpanID())
		}
		if attrs["run_id"] != id {
			t.Errorf("span %s has run_id %q, want %q", s.Name, attrs["run_id"], id)
		}
		got = append(got, fmt.Sprintf("%s %s %s token=%s replayed=%s attempt=%s",
			s.Name, attrs["step_id"], attrs["worker_id"], attrs["fencing_token"], attrs["replayed"], attrs["attempt"]))
	}
	want := []string{
		"a a#1 w1 token=1 replayed=false attempt=1",
		"wait_for_go wait_for_go#2 w1 token=1 replayed=false attempt=1",
		"a a#1 w2 token=2 replayed=true attempt=",
		"wait_for_go wait_for_go#2 w2 token=2 replayed=false attempt=1",
		"b b#3 w2 token=2 replayed=false attempt=1",
		"root",
	}
	if !slices.Equal(got, want) {
		t.Errorf("got spans\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Every state change writes its event to the outbox, in order.
func TestOutbox(t *testing.T) {
	st, _ := storetest.New(t)
	ctx := context.Background()
	w := Worker{ID: "worker", Store: st, Lease: lease, Workflows: map[string]workflow.Func{
		"ok": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			if _, err := workflow.Step(wctx, "a", func(context.Context) (int, error) { return 1, nil }); err != nil {
				return nil, err
			}
			return workflow.WaitForSignal[int](wctx, "go")
		},
		"fails": func(*workflow.Context, json.RawMessage) (any, error) { return nil, errors.New("no") },
	}}
	ok, err := st.CreateRun(ctx, "ok", json.RawMessage(`{"n":1}`))
	if err != nil {
		t.Fatal(err)
	}
	fails, err := st.CreateRun(ctx, "fails", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	w.Run(ctx, true)
	if err := st.SendSignal(ctx, ok, "go", json.RawMessage("7")); err != nil {
		t.Fatal(err)
	}
	w.Run(ctx, true)

	want := map[string][]string{
		ok: {
			`workflow.started {"n": 1}`,
			`step.completed a#1 1`,
			`workflow.waiting wait_for_go#2`,
			`step.completed wait_for_go#2 7`,
			`workflow.completed 7`,
		},
		fails: {
			`workflow.started null`,
			`workflow.failed {"error": "no"}`,
		},
	}
	for id, want := range want {
		rows, _ := st.DB.Query(ctx, `
			SELECT concat_ws(' ', kind, payload->>'step_id', coalesce(payload->'input', payload->'result', payload->'output')::text)
			FROM outbox
			WHERE run_id = $1 AND topic = 'replay.events' AND payload->>'event_id' = event_id::text
			  AND payload->>'run_id' = run_id::text AND payload->>'kind' = kind AND published_at IS NULL
			ORDER BY id`, id)
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("run %s: got events %q, %v; want %q", id, got, err, want)
		}
	}
}
