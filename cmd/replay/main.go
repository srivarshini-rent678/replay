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
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/srivarshini-rent678/replay/examples/procurement"
	"github.com/srivarshini-rent678/replay/internal/api"
	"github.com/srivarshini-rent678/replay/internal/outbox"
	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/internal/tracing"
	"github.com/srivarshini-rent678/replay/internal/ui"
	"github.com/srivarshini-rent678/replay/internal/worker"
	"github.com/srivarshini-rent678/replay/migrations"
	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

const usage = `usage: replay <command>

  migrate        create or update the database schema
  worker        execute runs until interrupted
                 -drain       exit once every run has finished or waits for a signal
                 -id name     worker name (default: host name and process ID)
                 -lease 10s   how long a dead worker keeps its run
  server         serve the HTTP API, and the run viewer at /ui
                 -addr localhost:8080
  mocks          serve the quotes service and ERP used by the procurement example
                 -addr localhost:8090
  events         print every event published to Kafka, from the first
  demo           demo: run procurement from start to end, approving it
  crash-m2       demo: kill one of two workers mid-run; the other finishes it
  crash-demo     demo: kill a procurement run after its LLM step, then finish it
  loadtest       start runs of the loadtest workflow through the API, wait for
                 them all to finish, and check their history
                 -runs 1000   -steps 10   -clients 16 (concurrent starts)

These commands call the HTTP API at REPLAY_API (default: http://localhost:8080):

  start <workflow> [-input file]   start a run; the file holds its JSON input
  list                             list the latest runs
  show <run>                       show a run and its history
  signal <run> <name>              send a signal to a run, such as approval

DATABASE_URL selects the database (default: the one in docker-compose.yml).
MOCKS_URL is where procurement runs find the mocks (default: http://localhost:8090).
LLM selects the language model: mock (default; picks the cheapest quote) or
ollama (with OLLAMA_MODEL).
LLM_TOKEN_BUDGET is the most tokens a run may use (default: 10000).
Workers publish events to Kafka (Redpanda) at KAFKA_BROKERS, a comma-separated
list (default: localhost:9092); KAFKA_BROKERS=none turns publishing off.
Workers send traces to Jaeger at localhost:4318, or to OTEL_EXPORTER_OTLP_ENDPOINT;
OTEL_TRACES_EXPORTER=none turns tracing off.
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
		// The flag may come before or after the workflow.
		fs := flag.NewFlagSet("start", flag.ExitOnError)
		inputFile := fs.String("input", "", "")
		fs.Parse(args)
		if fs.NArg() == 0 {
			return fmt.Errorf("start needs a workflow\n%s", usage)
		}
		name := fs.Arg(0)
		fs.Parse(fs.Args()[1:])
		if fs.NArg() > 0 {
			return fmt.Errorf("start takes one workflow\n%s", usage)
		}
		input := json.RawMessage("null")
		if *inputFile != "" {
			if input, err = os.ReadFile(*inputFile); err != nil {
				return err
			}
			if !json.Valid(input) {
				return fmt.Errorf("%s is not valid JSON", *inputFile)
			}
		}
		id, err := newClient().start(ctx, name, input)
		if err != nil {
			return err
		}
		fmt.Println(id)
		return nil
	case "list":
		runs, err := newClient().list(ctx)
		if err != nil {
			return err
		}
		printRuns(runs)
		return nil
	case "show":
		if len(args) != 1 {
			return fmt.Errorf("show needs a run ID\n%s", usage)
		}
		run, err := newClient().show(ctx, args[0])
		if err != nil {
			return err
		}
		printRun(run)
		return nil
	case "signal":
		if len(args) != 2 {
			return fmt.Errorf("signal needs a run ID and a signal name\n%s", usage)
		}
		return newClient().signal(ctx, args[0], args[1])
	case "demo":
		return demo(ctx, st)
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

		shutdown, err := tracing.Setup(ctx, "replay-worker")
		if err != nil {
			return err
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			shutdown(ctx) // send the spans that are left
		}()

		slog.SetDefault(slog.Default().With("worker", *id))
		w := worker.Worker{
			ID:         *id,
			Store:      st,
			Workflows:  withAttempts(db, *id),
			Versions:   workflowVersions(),
			Lease:      *lease,
			RetryBase:  time.Second,
			LLM:        llm,
			CrashAfter: os.Getenv("REPLAY_CRASH_AFTER"),

			PauseBeforeWrite: pause,
		}

		brokers := kafkaBrokers()
		if brokers == nil {
			w.Run(ctx, *drain)
			return nil
		}
		client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			return err
		}
		defer client.Close()
		relay := outbox.Relay{DB: db, Client: client}
		relayCtx, stopRelay := context.WithCancel(ctx)
		relayDone := make(chan struct{})
		go func() {
			relay.Run(relayCtx)
			close(relayDone)
		}()

		w.Run(ctx, *drain)
		stopRelay()
		<-relayDone
		if *drain {
			// Publish the events of the runs this worker finished.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := relay.Flush(ctx); err != nil {
				return fmt.Errorf("publish events: %w", err)
			}
		}
		return nil
	case "server":
		fs := flag.NewFlagSet("server", flag.ExitOnError)
		addr := fs.String("addr", "localhost:8080", "")
		fs.Parse(args)
		return serve(ctx, *addr, ui.Routes(api.Handler(st, workflowVersions()), ui.Handler(st)))
	case "mocks":
		fs := flag.NewFlagSet("mocks", flag.ExitOnError)
		addr := fs.String("addr", "localhost:8090", "")
		fs.Parse(args)
		return serve(ctx, *addr, procurement.Mocks())
	case "events":
		return events(ctx)
	case "crash-m2":
		return crashM2(ctx, st)
	case "crash-demo":
		return crashDemo(ctx, st)
	case "loadtest":
		fs := flag.NewFlagSet("loadtest", flag.ExitOnError)
		cfg := loadConfig{}
		fs.IntVar(&cfg.Runs, "runs", 1000, "")
		fs.IntVar(&cfg.Steps, "steps", 10, "")
		fs.IntVar(&cfg.Clients, "clients", 16, "")
		fs.DurationVar(&cfg.Timeout, "timeout", 10*time.Minute, "")
		fs.Parse(args)
		return loadTest(ctx, st, newClient(), cfg, os.Stdout)
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
}

// kafkaBrokers returns the brokers in KAFKA_BROKERS, or nil if it is "none".
func kafkaBrokers() []string {
	switch v := os.Getenv("KAFKA_BROKERS"); v {
	case "":
		return []string{"localhost:9092"}
	case "none":
		return nil
	default:
		return strings.Split(v, ",")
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
