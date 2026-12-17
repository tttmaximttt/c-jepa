package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/segmentio/kafka-go"
)

func TestHandleWorkRejectsOversizedKey(t *testing.T) {
	registerMetricsOnce()
	app := &App{cfg: Config{RequestTimeout: time.Second}}
	for key, want := range map[string]int{
		"2147483648":  http.StatusBadRequest, // > INT32 max
		"-2147483649": http.StatusBadRequest,
		"12abc":       http.StatusBadRequest,
		"2147483647":  http.StatusOK,
		"42":          http.StatusOK,
	} {
		rec := httptest.NewRecorder()
		app.handleWork(rec, httptest.NewRequest("GET", "/work?op=write&key="+key, nil))
		if rec.Code != want {
			t.Errorf("key %s: status %d, want %d", key, rec.Code, want)
		}
	}
}

func TestPermanentErrorClassification(t *testing.T) {
	_, keyErr := parseKey("2147483648")
	cases := []struct {
		err  error
		want bool
	}{
		{keyErr, true},
		{&pgconn.PgError{Code: "22003"}, true},  // numeric_value_out_of_range
		{&pgconn.PgError{Code: "23502"}, true},  // not_null_violation
		{&pgconn.PgError{Code: "08006"}, false}, // connection_failure: retry
		{&pgconn.PgError{Code: "57P01"}, false}, // admin_shutdown (Postgres restarting)
		{errors.New("dial tcp: connection refused"), false},
		{context.DeadlineExceeded, false},
	}
	for _, c := range cases {
		if got := isPermanent(c.err); got != c.want {
			t.Errorf("isPermanent(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

// An oversized key already in Kafka (e.g. produced by an older version) must not block
// its partition: it is quarantined and the valid traffic behind it is committed.
func TestOversizedKeyFollowedByValidTraffic(t *testing.T) {
	registerMetricsOnce()
	app := &App{cfg: Config{}}
	tr := newOffsetTracker(4) // small window: a stuck message would block Add quickly
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	keys := []string{"2147483648", "1", "2", "3", "4", "5", "6", "7", "8", "9"}
	var committed int64 = -1
	for off, k := range keys {
		m := kafka.Message{Partition: 0, Offset: int64(off), Key: []byte(k)}
		if err := tr.Add(ctx, m); err != nil {
			t.Fatalf("Add blocked at offset %d: partition stuck behind the bad key", off)
		}
		if !app.processWithRetry(ctx, m) {
			t.Fatalf("offset %d never completed", off)
		}
		if last, ok := tr.Complete(m); ok {
			committed = last.Offset
		}
	}
	if committed != int64(len(keys)-1) {
		t.Fatalf("committed up to %d, want %d", committed, len(keys)-1)
	}
}
