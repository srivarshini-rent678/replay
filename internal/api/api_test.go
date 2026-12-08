package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/srivarshini-rent678/replay/internal/storetest"
	"github.com/srivarshini-rent678/replay/internal/worker"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

func TestAPI(t *testing.T) {
	st, _ := storetest.New(t)
	srv := httptest.NewServer(Handler(st, map[string]int{"echo": 3}))
	defer srv.Close()

	// call sends a request and decodes the JSON response into out.
	call := func(method, path, body string, wantStatus int, out any) {
		t.Helper()
		req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != wantStatus {
			t.Fatalf("%s %s: got %s: %s; want %d", method, path, resp.Status, raw, wantStatus)
		}
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				t.Fatalf("%s %s: %v: %s", method, path, err, raw)
			}
		}
	}

	call("POST", "/runs", `{"workflow": "nope"}`, http.StatusBadRequest, nil)
	call("POST", "/runs", `not json`, http.StatusBadRequest, nil)
	var created struct{ ID string }
	call("POST", "/runs", `{"workflow": "echo", "input": {"n": 1}}`, http.StatusCreated, &created)

	var list []struct {
		ID, Workflow, Status string
		Version              int
	}
	call("GET", "/runs", "", http.StatusOK, &list)
	if len(list) != 1 || list[0].ID != created.ID || list[0].Workflow != "echo" || list[0].Status != "running" {
		t.Errorf("got runs %+v, want the one created", list)
	}
	if len(list) == 1 && list[0].Version != 3 {
		t.Errorf("the run has version %d; want 3, the workflow's version", list[0].Version)
	}

	// The run waits for a signal, which the API sends.
	w := worker.Worker{ID: "worker", Store: st, Lease: 2 * time.Second, Versions: map[string]int{"echo": 3}, Workflows: map[string]workflow.Func{
		"echo": func(wctx *workflow.Context, input json.RawMessage) (any, error) {
			signal, err := workflow.WaitForSignal[json.RawMessage](wctx, "go")
			return map[string]json.RawMessage{"input": input, "signal": signal}, err
		},
	}}
	w.Run(context.Background(), true)
	type run struct {
		Status     string
		WaitingFor string `json:"waiting_for"`
		Output     json.RawMessage
		History    []struct {
			Kind   string
			StepID string `json:"step_id"`
		}
	}
	var waiting run
	call("GET", "/runs/"+created.ID, "", http.StatusOK, &waiting)
	if waiting.Status != "running" || waiting.WaitingFor != "signal:go" {
		t.Errorf("got %+v, want the run waiting for signal go", waiting)
	}

	call("POST", "/runs/"+created.ID+"/signals/go", `{bad`, http.StatusBadRequest, nil)
	call("POST", "/runs/00000000-0000-0000-0000-000000000000/signals/go", "", http.StatusNotFound, nil)
	call("POST", "/runs/"+created.ID+"/signals/go", `"hello"`, http.StatusAccepted, nil)
	w.Run(context.Background(), true)

	var done run
	call("GET", "/runs/"+created.ID, "", http.StatusOK, &done)
	if done.Status != "completed" || done.WaitingFor != "" || string(done.Output) != `{"input":{"n":1},"signal":"hello"}` {
		t.Errorf("got %+v, want the run completed with its input and the signal", done)
	}
	if n := len(done.History); n == 0 || done.History[n-1].Kind != "step.completed" || done.History[n-1].StepID != "wait_for_go#1" {
		t.Errorf("got history %+v, want it to end with the received signal", done.History)
	}
	call("POST", "/runs/"+created.ID+"/signals/go", "", http.StatusConflict, nil)
	call("GET", "/runs/not-a-uuid", "", http.StatusNotFound, nil)
}
