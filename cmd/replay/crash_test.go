package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/storetest"
)

// The tests start this test binary again as the replay command, so that a
// worker can be killed without killing the test.
func TestMain(m *testing.M) {
	if os.Getenv("REPLAY_TEST_MAIN") != "" {
		main()
		return
	}
	os.Exit(m.Run())
}

// workerCmd is a worker process that drains the queue.
func workerCmd(dbURL, mocksURL string, env ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "worker", "-drain", "-lease", "2s")
	cmd.Env = append(os.Environ(), "REPLAY_TEST_MAIN=1", "DATABASE_URL="+dbURL, "MOCKS_URL="+mocksURL,
		"LLM=mock", "REPLAY_CRASH_AFTER=")
	cmd.Env = append(cmd.Env, env...)
	return cmd
}

// finishAfterCrash restarts the worker and checks that the run completes with
// one order and one LLM call.
func finishAfterCrash(t *testing.T, st store.Store, runID, dbURL, mocksURL string) {
	t.Helper()
	ctx := context.Background()
	if run, err := st.GetRun(ctx, runID); err != nil || run.Status != store.Running {
		t.Fatalf("after the crash: got run %+v, %v; want it running", run, err)
	}
	if out, err := workerCmd(dbURL, mocksURL).CombinedOutput(); err != nil {
		t.Fatalf("restarted worker: %v: %s", err, out)
	}
	if run, err := st.GetRun(ctx, runID); err != nil || run.Status != store.Completed {
		t.Errorf("after the restart: got run %+v, %v; want it completed", run, err)
	}
	resp, err := http.Get(mocksURL + "/orders/count")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if count, err := io.ReadAll(resp.Body); err != nil || strings.TrimSpace(string(count)) != `{"count":1}` {
		t.Errorf("got orders %s, %v; want 1", count, err)
	}
	history, err := st.History(ctx, runID)
	if n := llmCalls(history); err != nil || n != 1 {
		t.Errorf("got %d LLM calls, %v; want 1", n, err)
	}
}

// approvedRun starts a procurement run and approves it in advance.
func approvedRun(t *testing.T, st store.Store) string {
	t.Helper()
	ctx := context.Background()
	id, err := st.CreateRun(ctx, "procurement", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SendSignal(ctx, id, "approval", nil); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestCrashAfterEachStep(t *testing.T) {
	st, dbURL := storetest.New(t)
	ctx := context.Background()
	for _, step := range []string{"get_quotes", "llm_pick_vendor", "wait_for_approval", "create_po"} {
		t.Run(step, func(t *testing.T) {
			mocks := httptest.NewServer(procurement.Mocks())
			defer mocks.Close()
			id := approvedRun(t, st)
			out, err := workerCmd(dbURL, mocks.URL, "REPLAY_CRASH_AFTER="+step).CombinedOutput()
			if err == nil {
				t.Fatalf("worker did not crash: %s", out)
			}
			history, err := st.History(ctx, id)
			if err != nil || len(history) == 0 {
				t.Fatalf("no history after the crash: %v: %s", err, out)
			}
			if last := history[len(history)-1]; last.Kind != "step.completed" || !strings.HasPrefix(last.StepID, step+"#") {
				t.Fatalf("last event before the crash is %s %s, want %s completed: %s", last.Kind, last.StepID, step, out)
			}
			finishAfterCrash(t, st, id, dbURL, mocks.URL)
		})
	}
}

// The worker dies after the ERP has created the order, but before it can save
// the step. The step runs again, and only its idempotency key prevents a second
// order.
func TestCrashBeforeOrderIsSaved(t *testing.T) {
	st, dbURL := storetest.New(t)
	id := approvedRun(t, st)

	ordered := make(chan struct{})
	var posts atomic.Int32
	mocks := procurement.Mocks()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && posts.Add(1) == 1 {
			mocks.ServeHTTP(httptest.NewRecorder(), r)
			close(ordered)
			<-r.Context().Done() // never answer
			return
		}
		mocks.ServeHTTP(w, r)
	}))
	defer srv.Close()

	worker := workerCmd(dbURL, srv.URL)
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ordered:
	case <-time.After(30 * time.Second):
		t.Error("no order after 30s")
	}
	worker.Process.Kill()
	worker.Wait()
	finishAfterCrash(t, st, id, dbURL, srv.URL)
	if n := posts.Load(); n != 2 {
		t.Errorf("the ERP got %d order requests, want 2", n)
	}
}
