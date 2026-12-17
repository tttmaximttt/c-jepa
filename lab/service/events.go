package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/segmentio/kafka-go"
)

// Every produced event carries a random identity in a header. The worker stores it in
// orders.event_id (UNIQUE) with ON CONFLICT DO NOTHING, so a retried insert whose first
// attempt committed before the connection dropped, or a redelivered message after a
// restart, never writes twice. The identity comes from the producer rather than from
// (topic, partition, offset) because the lab recreates Kafka during interventions
// (e.g. NUM_PARTITIONS), which restarts offsets while Postgres keeps its rows.
const eventIDHeader = "cjepa-event-id"

const insertOrderSQL = `INSERT INTO orders (item_id, payload, event_id) VALUES ($1, $2, $3)
ON CONFLICT (event_id) DO NOTHING`

func newEventID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return hex.EncodeToString(b)
}

func eventIDOf(m kafka.Message) string {
	for _, h := range m.Headers {
		if h.Key == eventIDHeader {
			return string(h.Value)
		}
	}
	return ""
}

// nullIfEmpty maps "" (HTTP writes, which have no event identity) to SQL NULL; NULLs do
// not conflict under a UNIQUE constraint, so those inserts are never deduplicated.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// permanentError marks a failure that retrying cannot fix.
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// parseKey validates a request/event key: it is stored in orders.item_id (INTEGER), so
// it must fit a signed 32-bit integer.
func parseKey(key string) (int32, error) {
	v, err := strconv.ParseInt(key, 10, 32)
	if err != nil {
		return 0, permanentError{fmt.Errorf("invalid key %q: must be a 32-bit integer", key)}
	}
	return int32(v), nil
}

// isPermanent reports whether err cannot succeed on retry: invalid input, or Postgres
// data exceptions (SQLSTATE class 22) and integrity violations (class 23).
func isPermanent(err error) bool {
	var p permanentError
	if errors.As(err, &p) {
		return true
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && len(pg.Code) >= 2 {
		return pg.Code[:2] == "22" || pg.Code[:2] == "23"
	}
	return false
}

const insertDeadLetterSQL = `INSERT INTO dead_letters
  (event_id, topic, kafka_partition, kafka_offset, msg_key, msg_value, error)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (event_id) DO NOTHING`

// quarantine durably records a permanently failing message so it can be inspected and
// replayed, after which its offset may be committed. Without a database (no PG_DSN)
// the message is only logged and counted.
func (a *App) quarantine(ctx context.Context, m kafka.Message, cause error) error {
	if a.db == nil {
		return nil
	}
	// Key, value and event id are stored as raw bytes (BYTEA): a bad message may hold
	// bytes TEXT cannot store (e.g. NUL), and the quarantine write itself must not fail.
	var eventID []byte
	if id := eventIDOf(m); id != "" {
		eventID = []byte(id)
	}
	_, err := a.db.Exec(ctx, insertDeadLetterSQL, eventID, safeText(m.Topic), m.Partition,
		m.Offset, nonNil(m.Key), nonNil(m.Value), safeText(cause.Error()))
	return err
}

// safeText makes a string storable in a Postgres TEXT column: valid UTF-8, no NUL.
func safeText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\\0")
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
