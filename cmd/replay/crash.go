package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"time"

	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/internal/queue"
	"github.com/srivarshini-rent678/replay/internal/store"
)

// crashM2 starts a run and two workers, kills the worker that picked up the run
// while it is in the middle of it, and waits for the other one to finish it.
func crashM2(ctx context.Context, st store.Store) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute) // also ends the workers
	defer cancel()

	runID, err := st.CreateRun(ctx, "three-step-slow", json.RawMessage("null"))
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	workers := map[string]*exec.Cmd{}
	for _, id := range []string{"worker-1", "worker-2"} {
		cmd := exec.CommandContext(ctx, exe, "worker", "-drain", "-id", id, "-lease", "3s")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			return err
		}
		workers[id] = cmd
	}

	// Once step one is saved, step two is running.
	for {
		steps, err := st.StepResults(ctx, runID)
		if err != nil {
			return err
		}
		if len(steps) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	var owner string
	err = st.DB.QueryRow(ctx, `SELECT lease_owner FROM tasks WHERE run_id = $1`, runID).Scan(&owner)
	if err != nil {
		return err
	}
	victim := workers[owner]
	if victim == nil {
		return fmt.Errorf("the run was picked up by %s, which this demo did not start", owner)
	}
	fmt.Printf("--- killing %s (PID %d) in the middle of step two\n", owner, victim.Process.Pid)
	if err := forceKill(victim.Process.Pid); err != nil {
		return err
	}

	for id, cmd := range workers {
		if err := cmd.Wait(); err != nil && id != owner {
			return fmt.Errorf("%s: %w", id, err)
		}
	}
	run, err := st.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if run.Status != store.Completed {
		return fmt.Errorf("run %s is %s, want %s", runID, run.Status, store.Completed)
	}
	fmt.Printf("--- run %s %s, output %s\n", runID, run.Status, run.Output)
	return nil
}

// crashDemo runs the procurement workflow with a worker that kills itself after
// the LLM step, and lets a second worker finish it.
func crashDemo(ctx context.Context, st store.Store) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute) // a real LLM can be slow
	defer cancel()

	// A worker takes whatever run is due, so another one could crash instead.
	if idle, err := queue.Idle(ctx, st.DB); err != nil {
		return err
	} else if !idle {
		return errors.New("other runs are unfinished; run `go run ./cmd/replay mocks` in one terminal, " +
			"`make worker ARGS=-drain` in another, and try again")
	}

	mocks, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return err
	}
	defer mocks.Close()
	go http.Serve(mocks, procurement.Mocks())
	mocksURL := "http://" + mocks.Addr().String()

	runID, err := st.CreateRun(ctx, "procurement", json.RawMessage("null"))
	if err != nil {
		return err
	}
	if err := st.SendSignal(ctx, runID, "approval", nil); err != nil {
		return err
	}
	fmt.Println("--- the run is approved in advance, so it does not wait")
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	work := func(id, crashAfter string) error {
		cmd := exec.CommandContext(ctx, exe, "worker", "-drain", "-id", id, "-lease", "3s")
		cmd.Env = append(os.Environ(), "MOCKS_URL="+mocksURL, "REPLAY_CRASH_AFTER="+crashAfter)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}

	fmt.Println("--- worker-1 will be killed after the LLM step")
	if work("worker-1", "llm_pick_vendor") == nil {
		return errors.New("worker-1 was not killed; is another worker running?")
	}
	fmt.Println("--- worker-1 is dead; worker-2 takes over once its lease expires")
	if err := work("worker-2", ""); err != nil {
		return fmt.Errorf("worker-2: %w", err)
	}

	run, err := st.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	history, err := st.History(ctx, runID)
	if err != nil {
		return err
	}
	resp, err := http.Get(mocksURL + "/orders/count")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var orders struct{ Count int }
	if err := json.NewDecoder(resp.Body).Decode(&orders); err != nil {
		return err
	}

	fmt.Printf("\nHistory of run %s\n", runID)
	for _, e := range history {
		fmt.Printf("%3d  %-15s %-20s %s\n", e.Seq, e.Kind, e.StepID, e.Payload)
	}
	fmt.Printf("\nRun status:      %s\nPurchase orders: %d\nLLM calls:       %d\n", run.Status, orders.Count, llmCalls(history))
	if run.Status != store.Completed {
		return fmt.Errorf("run %s is %s, want %s", runID, run.Status, store.Completed)
	}
	return nil
}

func forceKill(pid int) error {
	cmd := exec.Command("kill", "-9", strconv.Itoa(pid))
	if runtime.GOOS == "windows" {
		cmd = exec.Command("taskkill", "/F", "/PID", strconv.Itoa(pid))
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%v: %w: %s", cmd.Args, err, out)
	}
	return nil
}

// llmCalls counts the real calls, not the replies taken from history.
func llmCalls(history []store.Event) int {
	n := 0
	for _, e := range history {
		if e.Kind == "llm.called" {
			n++
		}
	}
	return n
}
