package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/srivarshini-rent678/replay/examples/loadtest"
	"github.com/srivarshini-rent678/replay/internal/store"
)

// loadConfig is what `replay loadtest` runs.
type loadConfig struct {
	Runs, Steps int
	Clients     int // runs started at the same time
	Timeout     time.Duration
}

// loadTest starts cfg.Runs runs of the loadtest workflow through the API and
// waits until every one has finished, printing progress once a second as
// "progress: <done>/<runs> completed, <n> failed, <s>s elapsed". Then it checks
// the runs' history in the database and prints what it found: see verifyLoad.
func loadTest(ctx context.Context, st store.Store, c client, cfg loadConfig, out io.Writer) error {
	if cfg.Runs < 1 || cfg.Steps < 1 || cfg.Clients < 1 {
		return errors.New("loadtest: -runs, -steps and -clients must be at least 1")
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	input, _ := json.Marshal(loadtest.Input{Steps: cfg.Steps})

	began := time.Now()
	ids, err := startRuns(ctx, c, cfg, input)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "started %d runs of %d steps in %.1fs\n", len(ids), cfg.Steps, time.Since(began).Seconds())

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		var completed, failed int
		err := st.DB.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE status = 'completed'), count(*) FILTER (WHERE status = 'failed')
			FROM workflow_runs WHERE id = ANY($1::uuid[])`, ids).Scan(&completed, &failed)
		if err != nil {
			return fmt.Errorf("loadtest: %w", err)
		}
		fmt.Fprintf(out, "progress: %d/%d completed, %d failed, %.1fs elapsed\n",
			completed, len(ids), failed, time.Since(began).Seconds())
		if completed+failed == len(ids) {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("loadtest: %d of %d runs not finished: %w", len(ids)-completed-failed, len(ids), ctx.Err())
		case <-tick.C:
		}
	}
	report, err := verifyLoad(ctx, st, ids, cfg.Steps)
	if err != nil {
		return err
	}
	report.print(out)
	if !report.ok() {
		return errors.New("loadtest: runs were lost, or steps missing or duplicated")
	}
	return nil
}

// startRuns starts the runs with cfg.Clients requests at a time.
func startRuns(ctx context.Context, c client, cfg loadConfig, input json.RawMessage) ([]string, error) {
	ids := make([]string, cfg.Runs)
	next := make(chan int)
	errs := make(chan error, cfg.Clients)
	var wg sync.WaitGroup
	for range cfg.Clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				id, err := c.start(ctx, "loadtest", input)
				if err != nil {
					errs <- fmt.Errorf("start run %d: %w", i+1, err)
					return
				}
				ids[i] = id
			}
		}()
	}
	var err error
send:
	for i := range cfg.Runs {
		select {
		case next <- i:
		case err = <-errs:
			break send
		}
	}
	close(next)
	wg.Wait()
	if err == nil {
		select {
		case err = <-errs:
		default:
		}
	}
	return ids, err
}
