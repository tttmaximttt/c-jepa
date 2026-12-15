package main

import (
	"sync"

	"github.com/segmentio/kafka-go"
)

// offsetTracker decides which offset is safe to commit when several goroutines
// process messages of the same partition concurrently. Committing a message commits
// everything before it, so we only ever commit the end of the *contiguous* prefix of
// completed messages: a slow or still-retrying message holds back later ones.
type offsetTracker struct {
	mu    sync.Mutex
	parts map[int]*partitionState
}

type partitionState struct {
	queue []int64                 // dispatched offsets, in fetch order
	done  map[int64]bool          // completed but not yet committed
	msgs  map[int64]kafka.Message // dispatched messages by offset
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{parts: map[int]*partitionState{}}
}

// Add records a fetched message before it is handed to a worker.
func (t *offsetTracker) Add(m kafka.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.parts[m.Partition]
	if p == nil {
		p = &partitionState{done: map[int64]bool{}, msgs: map[int64]kafka.Message{}}
		t.parts[m.Partition] = p
	}
	p.queue = append(p.queue, m.Offset)
	p.msgs[m.Offset] = m
}

// Complete marks m as successfully processed. It returns the last message of the
// contiguous completed prefix of m's partition, and true, if that prefix advanced.
func (t *offsetTracker) Complete(m kafka.Message) (kafka.Message, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.parts[m.Partition]
	if p == nil {
		return kafka.Message{}, false
	}
	p.done[m.Offset] = true
	var last kafka.Message
	advanced := false
	for len(p.queue) > 0 && p.done[p.queue[0]] {
		off := p.queue[0]
		last = p.msgs[off]
		delete(p.done, off)
		delete(p.msgs, off)
		p.queue = p.queue[1:]
		advanced = true
	}
	return last, advanced
}
