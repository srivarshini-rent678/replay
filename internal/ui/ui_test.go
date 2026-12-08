package ui

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/storetest"
	"github.com/srivarshini-rent678/replay/internal/worker"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

func procurementWorker(id string, st store.Store, mocksURL string) worker.Worker {
	return worker.Worker{
		ID: id, Store: st, Lease: 2 * time.Second,
		Workflows: map[string]workflow.Func{"procurement": procurement.New(mocksURL)},
		LLM:       workflow.LLMConfig{Backend: procurement.MockLLM, TokenBudget: 10_000},
	}
}

// The crash demo, as a test: worker-1 is killed after the LLM step, worker-2
// replays the run, it waits for approval, and then finishes. Both pages of the
// viewer show it, and the run's strip has the seam and the replayed steps.
func TestCrashDemoRun(t *testing.T) {
	ctx := context.Background()
	if url := os.Getenv("REPLAY_TEST_CHILD_DB"); url != "" {
		db, err := pgxpool.New(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		w := procurementWorker("worker-1", store.Store{DB: db}, os.Getenv("REPLAY_TEST_MOCKS"))
		w.CrashAfter = "llm_pick_vendor"
		w.Run(ctx, true)
		t.Fatal("worker-1 survived")
	}
	t.Setenv("OTEL_TRACES_EXPORTER", "none")

	st, url := storetest.New(t)
	mocks := httptest.NewServer(procurement.Mocks())
	defer mocks.Close()
	id, err := st.CreateRun(ctx, "procurement", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}

	child := exec.Command(os.Args[0], "-test.run=^TestCrashDemoRun$")
	child.Env = append(os.Environ(), "REPLAY_TEST_CHILD_DB="+url, "REPLAY_TEST_MOCKS="+mocks.URL)
	if out, err := child.CombinedOutput(); err == nil || strings.Contains(string(out), "survived") {
		t.Fatalf("worker-1 was not killed: %v: %s", err, out)
	}
	w := procurementWorker("worker-2", st, mocks.URL)
	w.Run(ctx, true) // until the run waits for approval
	if err := st.SendSignal(ctx, id, "approval", json.RawMessage("true")); err != nil {
		t.Fatal(err)
	}
	w.Run(ctx, true)
	if run, err := st.GetRun(ctx, id); err != nil || run.Status != store.Completed {
		t.Fatalf("got run %+v, %v; want it completed", run, err)
	}

	srv := httptest.NewServer(Handler(st))
	defer srv.Close()
	get := func(path string) string {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: %s: %s", path, resp.Status, body)
		}
		return string(body)
	}

	overview := get("/ui")
	for _, want := range []string{
		// worker-2 replays the LLM step twice: after the crash, and after the approval.
		`<span class="num">2</span><span class="label">LLM calls avoided by replay</span>`,
		"1 lost lease, recovered in",
		"of steps served from history",
		`data-href="/ui/runs/` + id + `"`, // in the recent recoveries
		`worker-1 <span class="muted">→</span> worker-2`,
		"<h2>Last 5 recoveries</h2>",
		`<p class="note">Approval waits: p50 `,
	} {
		if !strings.Contains(overview, want) {
			t.Errorf("the overview has no %q", want)
		}
	}
	if strings.Contains(overview, `>wait_for_approval</text>`) {
		t.Error("the step latency chart counts the approval wait as a step")
	}
	for _, r := range []string{"15m", "1h", "24h", "all"} {
		get("/ui?range=" + r)
	}

	runs := get("/ui/runs")
	if !strings.Contains(runs, `data-id="`+id+`"`) || !strings.Contains(runs, `class="seam"`) {
		t.Errorf("/ui/runs does not list run %s with a seam in its history", id)
	}
	get("/ui/runs?status=completed&before=" + id)
	// The sequence view is the default: a slot per step, the seam between the
	// lanes of worker-1 and worker-2, and the steps worker-2 took from history.
	page := get("/ui/runs/" + id)
	if page != get("/ui/runs/"+id+"?view=sequence") {
		t.Errorf("the default view is not the sequence view")
	}
	seq := page[strings.Index(page, `<div class="seq"`):strings.Index(page, `<table class="ledger journal">`)]
	for _, want := range []string{
		`<div class="divider lost"><i></i><span>lease lost · recovered in `,
		`<div class="divider"><i></i><span>resumed after approval</span></div>`,
		`<div class="slot executed" title="llm_pick_vendor#2 executed in`,
		`<div class="slot hollow" title="llm_pick_vendor#2 from history`,
		`<div class="slot wait" title="waited`,
		`<div class="box">create_po</div>`,
		"worker-1 · token 1",
		"worker-2 · token 2",
	} {
		if !strings.Contains(seq, want) {
			t.Errorf("the sequence view has no %q:\n%s", want, seq)
		}
	}
	// The LLM's answer is JSON in a string: the journal shows the JSON.
	if journal := page[strings.Index(page, `<table class="ledger journal">`):]; strings.Contains(journal, `\&#34;`) {
		t.Errorf("the journal shows escaped quotes:\n%s", journal)
	}
	if strings.Contains(page, `<div class="strip">`) {
		t.Errorf("the sequence view also draws the time view")
	}

	page = get("/ui/runs/" + id + "?view=time")
	strip := page[strings.Index(page, `<div class="strip">`):strings.Index(page, `<table class="ledger journal">`)]
	for _, want := range []string{
		`class="seam"`,
		"recovered in",
		`class="bar hollow"`,
		"llm_pick_vendor#2 from history",
		"worker-1 · token 1",
		"worker-2 · token 2",
	} {
		if !strings.Contains(strip, want) {
			t.Errorf("the strip has no %q:\n%s", want, strip)
		}
	}
	// It is drawn to the page's width, and no bar repeats "from history": the legend says it.
	if strings.Contains(strip, "· from history<") || !strings.Contains(strip, `width="100%"`) {
		t.Errorf("the strip is not drawn to the page's width:\n%s", strip)
	}
	if strings.Contains(page, `<div class="seq"`) {
		t.Errorf("the time view also draws the sequence view")
	}
	if resp, err := http.Get(srv.URL + "/ui/runs/" + id + "?view=bogus"); err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Errorf("an unknown view: got %v, %v; want 400", resp, err)
	}
	if want := "llm_pick_vendor: 1 call, served from history 2×"; !strings.Contains(page, want) {
		t.Errorf("the header does not say %q", want)
	}
}
