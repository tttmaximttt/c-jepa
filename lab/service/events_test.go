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

	// A permanently invalid event is quarantined durably, then valid traffic continues.
	bad := kafka.Message{Topic: "events", Partition: 0, Offset: 100, Key: []byte("2147483648"),
		Value: []byte("1"), Headers: []kafka.Header{{Key: eventIDHeader, Value: []byte("evt-bad")}}}
	good := kafka.Message{Topic: "events", Partition: 0, Offset: 101, Key: []byte("43"),
		Value: []byte("1"), Headers: []kafka.Header{{Key: eventIDHeader, Value: []byte("evt-good")}}}
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for _, m := range []kafka.Message{bad, bad, good} { // bad is redelivered once
		if !app.processWithRetry(tctx, m) {
			t.Fatalf("offset %d did not complete", m.Offset)
		}
	}
	var n int
	var key, cause string
	if err := pool.QueryRow(ctx, `SELECT count(*), min(convert_from(msg_key, 'UTF8')), min(error) FROM dead_letters
		WHERE event_id = 'evt-bad'::bytea AND kafka_partition = 0 AND kafka_offset = 100`).Scan(&n, &key, &cause); err != nil {
		t.Fatal(err)
	}
	if n != 1 || key != "2147483648" || cause == "" {
		t.Fatalf("dead letter: n=%d key=%q error=%q", n, key, cause)
	}
	if c := count("event_id = $1", "evt-good"); c != 1 {
		t.Fatalf("valid event after the bad one: %d rows", c)
	}

	// Bytes TEXT cannot store (NUL) in the key or the event id: the quarantine write
	// must still succeed, preserving the raw bytes, and traffic behind it continues.
	nulKey := kafka.Message{Topic: "events", Partition: 1, Offset: 5, Key: []byte("4\x002"),
		Value: []byte("v\x00"), Headers: []kafka.Header{{Key: eventIDHeader, Value: []byte("evt-nul-key")}}}
	nulID := kafka.Message{Topic: "events", Partition: 1, Offset: 6, Key: []byte("44"),
		Value: []byte("1"), Headers: []kafka.Header{{Key: eventIDHeader, Value: []byte("evt\x00id")}}}
	after := kafka.Message{Topic: "events", Partition: 1, Offset: 7, Key: []byte("45"),
		Value: []byte("1"), Headers: []kafka.Header{{Key: eventIDHeader, Value: []byte("evt-after-nul")}}}
	tr := newOffsetTracker(4)
	var committed int64 = -1
	for _, m := range []kafka.Message{nulKey, nulID, after} {
		if err := tr.Add(tctx, m); err != nil {
			t.Fatalf("partition blocked at offset %d", m.Offset)
		}
		if !app.processWithRetry(tctx, m) {
			t.Fatalf("offset %d never completed (quarantine retried forever?)", m.Offset)
		}
		if last, ok := tr.Complete(m); ok {
			committed = last.Offset
		}
	}
	if committed != 7 {
		t.Fatalf("committed through %d, want 7", committed)
	}
	var rawKey, rawValue []byte
	if err := pool.QueryRow(ctx, `SELECT msg_key, msg_value FROM dead_letters WHERE kafka_partition = 1 AND kafka_offset = 5`).
		Scan(&rawKey, &rawValue); err != nil {
		t.Fatal(err)
	}
	if string(rawKey) != "4\x002" || string(rawValue) != "v\x00" {
		t.Fatalf("raw bytes not preserved: key=%q value=%q", rawKey, rawValue)
	}
	var idRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dead_letters WHERE event_id = $1`, []byte("evt\x00id")).
		Scan(&idRows); err != nil {
		t.Fatal(err)
	}
	if idRows != 1 {
		t.Fatalf("NUL event id quarantined %d times, want 1", idRows)
	}
	if c := count("event_id = $1", "evt-after-nul"); c != 1 {
		t.Fatalf("valid event after NUL messages: %d rows", c)
	}
}
