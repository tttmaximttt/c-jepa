package main

import (
	"crypto/rand"
	"encoding/hex"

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
