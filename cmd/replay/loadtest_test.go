package main

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/srivarshini-rent678/replay/internal/api"
	"github.com/srivarshini-rent678/replay/internal/storetest"
	"github.com/srivarshini-rent678/replay/internal/worker"
)

// TestLoadTest is `make loadtest` at the size CI can afford: 50 runs of 10
// steps on 4 workers, one of which dies halfway through a run.
func TestLoadTest(t *testing.T) {
	st, dbURL := storetest.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := httptest.NewServer(api.Handler(st, workflowVersions()))
	defer srv.Close()

	// One worker in its own process kills itself once step_05 of its first
	// run is saved; another worker takes the run over when the lease expires.
	crasher := workerCmd(dbURL, "", "REPLAY_CRASH_AFTER=step_05")
	crasher.Args = []string{os.Args[0], "worker", "-id", "worker-4", "-lease", "2s"}
	var crashLog bytes.Buffer
	crasher.Stdout, crasher.Stderr = &crashLog, &crashLog
	if err := crasher.Start(); err != nil {
		t.Fatal(err)
	}
	defer crasher.Process.Kill()

	var wg sync.WaitGroup
	for _, id := range []string{"worker-1", "worker-2", "worker-3"} {
		w := worker.Worker{ID: id, Store: st, Workflows: withAttempts(st.DB, id), Lease: 2 * time.Second, RetryBase: time.Second}
		wg.Add(1)
		go func() { defer wg.Done(); w.Run(ctx, false) }()
	}
	defer wg.Wait()
	defer cancel()

	var out bytes.Buffer
	err := loadTest(ctx, st, client{srv.URL}, loadConfig{Runs: 50, Steps: 10, Clients: 8, Timeout: 2 * time.Minute}, &out)
	t.Log(out.String())
	if err != nil {
		t.Fatalf("%v\ncrashed worker:\n%s", err, crashLog.String())
	}
	for _, want := range []string{
		"runs completed           50/50",
		"lost runs                0\n",
		"runs without 10 steps    0\n",
		"duplicate step results   0\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the report has no %q", want)
		}
	}
	if crasher.Wait() == nil {
		t.Errorf("worker-4 did not crash:\n%s", crashLog.String())
	}
	if strings.Contains(out.String(), "no lease lost") {
		t.Error("the report shows no lost lease, but worker-4 crashed")
	}
}
