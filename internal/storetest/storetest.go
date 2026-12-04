// Package storetest gives tests a real database.
package storetest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/srivarshini-rent678/replay/internal/store"
	"github.com/srivarshini-rent678/replay/migrations"
)

// New starts an empty PostgreSQL and returns a store and its URL.
func New(t *testing.T) (store.Store, string) {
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
