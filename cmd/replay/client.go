package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// client calls the HTTP API.
type client struct{ url string }

func newClient() client {
	if u := os.Getenv("REPLAY_API"); u != "" {
		return client{u}
	}
	return client{"http://localhost:8080"}
}

// runDetails is a run with its history, as GET /runs/{id} returns it.
type runDetails struct {
	store.Run
	History []store.Event `json:"history"`
}

func (c client) start(ctx context.Context, workflow string, input json.RawMessage) (string, error) {
	body, err := json.Marshal(map[string]any{"workflow": workflow, "input": input})
	if err != nil {
		return "", err
	}
	var created struct{ ID string }
	err = c.do(ctx, "POST", "/runs", body, &created)
	return created.ID, err
}

func (c client) list(ctx context.Context) ([]store.Run, error) {
	var runs []store.Run
	return runs, c.do(ctx, "GET", "/runs", nil, &runs)
}

func (c client) show(ctx context.Context, id string) (runDetails, error) {
	var run runDetails
	return run, c.do(ctx, "GET", "/runs/"+url.PathEscape(id), nil, &run)
}

func (c client) signal(ctx context.Context, id, name string) error {
	return c.do(ctx, "POST", "/runs/"+url.PathEscape(id)+"/signals/"+url.PathEscape(name), nil, nil)
}

// do sends a request and decodes the JSON response into out, if it is not nil.
func (c client) do(ctx context.Context, method, path string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w (is `replay server` running? REPLAY_API sets its URL)", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		var apiErr struct{ Error string }
		if json.Unmarshal(raw, &apiErr) == nil && apiErr.Error != "" {
			return fmt.Errorf("%s: %s", resp.Status, apiErr.Error)
		}
		return fmt.Errorf("%s: %s", resp.Status, raw)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func printRuns(runs []store.Run) {
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tWORKFLOW\tSTATUS\tWAITING FOR\tCREATED")
	for _, r := range runs {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", r.ID, r.Type, r.Status, r.WaitingFor,
			r.CreatedAt.Local().Format(time.DateTime))
	}
	tw.Flush()
}

func printRun(run runDetails) {
	fmt.Printf("Run:         %s\nWorkflow:    %s\nStatus:      %s\n", run.ID, run.Type, run.Status)
	if run.WaitingFor != "" {
		fmt.Printf("Waiting for: %s\n", run.WaitingFor)
	}
	fmt.Printf("Input:       %s\n", run.Input)
	if run.Output != nil {
		fmt.Printf("Output:      %s\n", run.Output)
	}
	if parts := strings.Split(run.TraceParent, "-"); len(parts) == 4 {
		fmt.Printf("Trace:       http://localhost:16686/trace/%s\n", parts[1])
	}
	fmt.Println()
	printHistory(run.History)
}

func printHistory(history []store.Event) {
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SEQ\tTIME\tKIND\tSTEP\tPAYLOAD")
	for _, e := range history {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", e.Seq, e.Time.Local().Format("15:04:05.000"), e.Kind, e.StepID, e.Payload)
	}
	tw.Flush()
}
