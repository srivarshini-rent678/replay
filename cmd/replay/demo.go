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
	"time"

	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/internal/api"
	"github.com/srivarshini-rent678/replay/internal/queue"
	"github.com/srivarshini-rent678/replay/internal/store"
)

// demo runs the procurement workflow from start to end through the HTTP API,
// with its own API server, mocks and workers. It sends the approval itself.
func demo(ctx context.Context, st store.Store) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute) // a real LLM can be slow
	defer cancel()
	if err := requireIdle(ctx, st); err != nil {
		return err
	}
	mocksURL, err := serveLocal(procurement.Mocks())
	if err != nil {
		return err
	}
	apiURL, err := serveLocal(api.Handler(st, workflowVersions()))
	if err != nil {
		return err
	}
	c := client{apiURL}

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	// A draining worker exits once the run waits or ends, and sends its spans
	// before it does.
	work := func(id string) error {
		cmd := exec.CommandContext(ctx, exe, "worker", "-drain", "-id", id)
		cmd.Env = append(os.Environ(), "MOCKS_URL="+mocksURL)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		return nil
	}

	fmt.Println("$ replay start procurement")
	id, err := c.start(ctx, "procurement", json.RawMessage("null"))
	if err != nil {
		return err
	}
	fmt.Println(id)
	if err := work("worker-1"); err != nil {
		return err
	}
	run, err := c.show(ctx, id)
	if err != nil {
		return err
	}
	if run.WaitingFor != "signal:approval" {
		return fmt.Errorf("run %s is %s, want it waiting for approval", id, run.Status)
	}
	fmt.Println("--- the run waits for approval; worker-1 has nothing left to do, and exits")

	fmt.Printf("$ replay signal %s approval\n", id)
	if err := c.signal(ctx, id, "approval"); err != nil {
		return err
	}
	if err := work("worker-2"); err != nil {
		return err
	}
	run, err = c.show(ctx, id)
	if err != nil {
		return err
	}

	fmt.Printf("\n$ replay show %s\n", id)
	printRun(run)
	orders, err := orderCount(ctx, mocksURL)
	if err != nil {
		return err
	}
	fmt.Printf("\nPurchase orders: %d\nLLM calls:       %d\n", orders, llmCalls(run.History))
	if run.Status != store.Completed {
		return fmt.Errorf("run %s is %s, want %s", id, run.Status, store.Completed)
	}
	return nil
}

// waitFor polls the run until done returns true.
func waitFor(ctx context.Context, c client, id string, done func(runDetails) bool) (runDetails, error) {
	for {
		run, err := c.show(ctx, id)
		if err != nil || done(run) {
			return run, err
		}
		select {
		case <-ctx.Done():
			return run, fmt.Errorf("run %s: %w", id, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// requireIdle fails if another run could keep the demo's workers busy. Demo
// workers take whatever run is due, so they could pick up an old one instead.
func requireIdle(ctx context.Context, st store.Store) error {
	idle, err := queue.Idle(ctx, st.DB)
	if err == nil && !idle {
		err = errors.New("other runs are unfinished; run `make mocks` in one terminal, " +
			"`make worker ARGS=-drain` in another, and try again")
	}
	return err
}

// serveLocal serves h on a free local port until the process exits, and
// returns its URL.
func serveLocal(h http.Handler) (string, error) {
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return "", err
	}
	go http.Serve(ln, h)
	return "http://" + ln.Addr().String(), nil
}

// orderCount asks the mock ERP how many orders it has.
func orderCount(ctx context.Context, mocksURL string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", mocksURL+"/orders/count", nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var orders struct{ Count int }
	err = json.NewDecoder(resp.Body).Decode(&orders)
	return orders.Count, err
}
