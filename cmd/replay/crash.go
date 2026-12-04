package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"time"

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
