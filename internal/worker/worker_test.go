package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/migrations"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// newStore starts an empty PostgreSQL and returns a store and its URL.
func newStore(t *testing.T) (store.Store, string) {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:16-alpine",
			Env:          map[string]string{"POSTGRES_PASSWORD": "test"},
			ExposedPorts: []string{"5432/tcp"},
			// The server restarts once while the image initialises.
			WaitingFor: wait.ForAll(
				wait.ForLog("ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(2 * time.Minute),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := c.PortEndpoint(ctx, "5432/tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	url := fmt.Sprintf("postgres://postgres:test@%s/postgres", addr)
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := migrations.Run(ctx, db); err != nil {
		t.Fatal(err)
	}
	return store.Store{DB: db}, url
}

func TestReplay(t *testing.T) {
	st, _ := newStore(t)
	ctx, interrupt := context.WithCancel(context.Background())
	defer interrupt()

	calls := map[string]int{}
	var seen []string // what the workflow saw after two steps, per execution

	w := Worker{Store: st, Workflows: map[string]workflow.Func{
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
	if err := w.Run(ctx, id); err == nil {
		t.Fatal("first execution was not interrupted")
	}
	if err := w.RunAll(context.Background()); err != nil {
		t.Fatal(err)
	}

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

func TestFailedStepFailsRun(t *testing.T) {
	st, _ := newStore(t)
	ctx := context.Background()
	w := Worker{Store: st, Workflows: map[string]workflow.Func{
		"test": func(wctx *workflow.Context, _ json.RawMessage) (any, error) {
			return workflow.Step(wctx, "bad", func(context.Context) (int, error) {
				return 0, errors.New("boom")
			})
		},
	}}
	id, err := st.CreateRun(ctx, "test", json.RawMessage("null"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Run(ctx, id); err != nil {
		t.Fatal(err)
	}
	if run, err := st.GetRun(ctx, id); err != nil || run.Status != store.Failed {
		t.Errorf("got run %+v, %v; want it failed", run, err)
	}
}
