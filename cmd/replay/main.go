// Command replay is the single binary for the Replay engine.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/srivarshini-rent678/replay/migrations"
)

const usage = `usage: replay <command>

  migrate   create or update the database schema

DATABASE_URL selects the database (default: the one in docker-compose.yml).`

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

	switch cmd {
	case "migrate":
		return migrations.Run(ctx, db)
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
}
