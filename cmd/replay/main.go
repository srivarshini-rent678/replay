// Command replay is the single binary for the Replay engine.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/internal/api"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/worker"
	"github.com/srivarshini-rent678/replay/migrations"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

const usage = `usage: replay <command>

  migrate        create or update the database schema
  start <type>   create a run of a workflow
  worker         execute runs until interrupted
                 -drain       exit once every run has finished or waits for a signal
                 -id name     worker name (default: host name and process ID)
                 -lease 10s   how long a dead worker keeps its run
  server         serve the HTTP API
                 -addr localhost:8080
  mocks          serve the quotes service and ERP used by the procurement example
                 -addr localhost:8090
  crash-m2       demo: kill one of two workers mid-run; the other finishes it
  crash-demo     demo: kill a procurement run after its LLM step, then finish it

DATABASE_URL selects the database (default: the one in docker-compose.yml).
MOCKS_URL is where procurement runs find the mocks (default: http://localhost:8090).
LLM selects the language model: mock (default; picks the cheapest quote) or
ollama (with OLLAMA_MODEL).
LLM_TOKEN_BUDGET is the most tokens a run may use (default: 10000).
REPLAY_CRASH_AFTER=<step> makes the worker kill itself once that step is saved.
REPLAY_PAUSE_BEFORE_WRITE=<duration> freezes the worker before its next history write.`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, args []string) error {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = "postgres://replay:replay@localhost:5432/replay"
	}
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer db.Close()
	st := store.Store{DB: db}

	switch cmd {
	case "migrate":
		return migrations.Run(ctx, db)
	case "start":
		if len(args) != 1 || workflows[args[0]] == nil {
			return fmt.Errorf("start needs a known workflow type\n%s", usage)
		}
		id, err := st.CreateRun(ctx, args[0], json.RawMessage("null"))
		if err != nil {
			return err
		}
		fmt.Println(id)
		return nil
	case "worker":
		host, _ := os.Hostname()
		fs := flag.NewFlagSet("worker", flag.ExitOnError)
		drain := fs.Bool("drain", false, "")
		id := fs.String("id", fmt.Sprintf("%s-%d", host, os.Getpid()), "")
		lease := fs.Duration("lease", 10*time.Second, "")
		fs.Parse(args)
		if *lease < 100*time.Millisecond {
			return fmt.Errorf("-lease must be at least 100ms")
		}

		var pause time.Duration
		if v := os.Getenv("REPLAY_PAUSE_BEFORE_WRITE"); v != "" {
			if pause, err = time.ParseDuration(v); err != nil {
				return fmt.Errorf("REPLAY_PAUSE_BEFORE_WRITE: %w", err)
			}
		}

		llm, err := llmConfig()
		if err != nil {
			return err
		}

		slog.SetDefault(slog.Default().With("worker", *id))
		w := worker.Worker{
			ID:         *id,
			Store:      st,
			Workflows:  workflows,
			Lease:      *lease,
			RetryBase:  time.Second,
			LLM:        llm,
			CrashAfter: os.Getenv("REPLAY_CRASH_AFTER"),

			PauseBeforeWrite: pause,
		}
		w.Run(ctx, *drain)
		return nil
	case "server":
		fs := flag.NewFlagSet("server", flag.ExitOnError)
		addr := fs.String("addr", "localhost:8080", "")
		fs.Parse(args)
		return serve(ctx, *addr, api.Handler(st, workflowTypes()))
	case "mocks":
		fs := flag.NewFlagSet("mocks", flag.ExitOnError)
		addr := fs.String("addr", "localhost:8090", "")
		fs.Parse(args)
		return serve(ctx, *addr, procurement.Mocks())
	case "crash-m2":
		return crashM2(ctx, st)
	case "crash-demo":
		return crashDemo(ctx, st)
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
}

// serve serves HTTP until ctx ends.
func serve(ctx context.Context, addr string, h http.Handler) error {
	srv := http.Server{Addr: addr, Handler: h}
	context.AfterFunc(ctx, func() { srv.Close() })
	slog.Info("serving", "addr", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func llmConfig() (workflow.LLMConfig, error) {
	cfg := workflow.LLMConfig{Backend: procurement.MockLLM, TokenBudget: 10_000}
	switch llm := os.Getenv("LLM"); llm {
	case "", "mock":
	case "ollama":
		model := os.Getenv("OLLAMA_MODEL")
		if model == "" {
			return cfg, errors.New("LLM=ollama needs OLLAMA_MODEL")
		}
		cfg.Backend = workflow.Ollama("http://localhost:11434", model)
	default:
		return cfg, fmt.Errorf("unknown LLM %q: want mock or ollama", llm)
	}
	if v := os.Getenv("LLM_TOKEN_BUDGET"); v != "" {
		var err error
		if cfg.TokenBudget, err = strconv.Atoi(v); err != nil {
			return cfg, fmt.Errorf("LLM_TOKEN_BUDGET: %w", err)
		}
	}
	return cfg, nil
}
