package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

func TestEventIDRoundTripsThroughHeaders(t *testing.T) {
	id := newEventID()
	m := kafka.Message{Headers: []kafka.Header{{Key: "other", Value: []byte("x")}, {Key: eventIDHeader, Value: []byte(id)}}}
	if eventIDOf(m) != id || len(id) != 32 {
		t.Fatalf("event id %q", eventIDOf(m))
	}
	if newEventID() == id {
		t.Fatal("event ids repeat")
	}
}

// Integration test against a real Postgres with the lab schema. Run with e.g.
//
//	CJEPA_TEST_PG_DSN=postgres://postgres@localhost:5432/postgres go test ./...
func TestWorkerInsertIsIdempotent(t *testing.T) {
	dsn := os.Getenv("CJEPA_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("CJEPA_TEST_PG_DSN not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("cjepa_test_%d", time.Now().UnixNano())
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")

	cfg, _ := pgxpool.ParseConfig(dsn)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	initSQL, err := os.ReadFile("../common/postgres/init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(initSQL)); err != nil {
		t.Fatal(err)
	}

	app := &App{db: pool}
	registerMetricsOnce()
	count := func(where string, args ...any) int {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM orders WHERE "+where, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	// The same event replayed (retry after a lost ack, or redelivery) writes once.
	for i := 0; i < 3; i++ {
		if err := app.dbOp(ctx, "write", "42", "evt-a"); err != nil {
			t.Fatal(err)
		}
	}
	if n := count("event_id = $1", "evt-a"); n != 1 {
		t.Fatalf("replayed event wrote %d rows", n)
	}
	// Distinct events for the same item key are both kept.
	if err := app.dbOp(ctx, "write", "42", "evt-b"); err != nil {
		t.Fatal(err)
	}
	if n := count("item_id = 42"); n != 2 {
		t.Fatalf("distinct events with the same key: %d rows, want 2", n)
	}
	// HTTP writes have no event identity and are never deduplicated.
	for i := 0; i < 2; i++ {
		if err := app.dbOp(ctx, "write", "7", ""); err != nil {
			t.Fatal(err)
		}
	}
	if n := count("item_id = 7"); n != 2 {
		t.Fatalf("http writes: %d rows, want 2", n)
	}
}
