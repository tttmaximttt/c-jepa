package main

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// offsetTracker decides which offset is safe to commit when several goroutines
// process messages of the same partition concurrently. Committing a message commits
// everything before it, so we only ever commit the end of the *contiguous* prefix of
// completed messages: a slow or still-retrying message holds back later ones.
//
// The number of tracked (fetched but not yet committable) messages is bounded: Add
// blocks while the window is full, which pauses fetching until the prefix advances.
type offsetTracker struct {
	mu    sync.Mutex
	parts map[int]*partitionState
	slots chan struct{} // one token per outstanding message
}

type partitionState struct {
	queue []int64                 // dispatched offsets, in fetch order
	done  map[int64]bool          // completed but not yet committed
	msgs  map[int64]kafka.Message // dispatched messages by offset
}

func newOffsetTracker(maxOutstanding int) *offsetTracker {
	if maxOutstanding < 1 {
		maxOutstanding = 1
	}
	return &offsetTracker{parts: map[int]*partitionState{}, slots: make(chan struct{}, maxOutstanding)}
}

// Add records a fetched message before it is handed to a worker. It blocks while
// maxOutstanding messages are tracked and returns ctx.Err() if cancelled meanwhile.
func (t *offsetTracker) Add(ctx context.Context, m kafka.Message) error {
	select {
	case t.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.parts[m.Partition]
	if p == nil {
		p = &partitionState{done: map[int64]bool{}, msgs: map[int64]kafka.Message{}}
		t.parts[m.Partition] = p
	}
	p.queue = append(p.queue, m.Offset)
	p.msgs[m.Offset] = m
	return nil
}

// Outstanding is the number of tracked messages (for tests and metrics).
func (t *offsetTracker) Outstanding() int { return len(t.slots) }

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
		<-t.slots
		advanced = true
	}
	return last, advanced
}

// committer is the only goroutine that commits offsets. It keeps the highest pending
// offset per partition and retries failed commits with capped exponential backoff
// until they succeed or ctx is cancelled, so an idle partition's last commit is not
// lost to a transient error. Commits per partition are monotonic.
type committer struct {
	commit      func(context.Context, ...kafka.Message) error
	pending     map[int]kafka.Message
	committed   map[int]int64
	minBackoff  time.Duration
	maxBackoff  time.Duration
	mu          sync.Mutex // guards committed for Committed()
	onCommitted func(kafka.Message)
}

func newCommitter(commit func(context.Context, ...kafka.Message) error, minBackoff, maxBackoff time.Duration) *committer {
	return &committer{
		commit: commit, pending: map[int]kafka.Message{}, committed: map[int]int64{},
		minBackoff: minBackoff, maxBackoff: maxBackoff,
	}
}

// Committed returns the last committed offset for a partition.
func (c *committer) Committed(partition int) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	off, ok := c.committed[partition]
	return off, ok
}

func (c *committer) offer(m kafka.Message) {
	if off, ok := c.Committed(m.Partition); ok && m.Offset <= off {
		return
	}
	if p, ok := c.pending[m.Partition]; ok && m.Offset <= p.Offset {
		return
	}
	c.pending[m.Partition] = m
}

// flush tries to commit every pending partition; it reports whether all succeeded.
func (c *committer) flush(ctx context.Context) bool {
	ok := true
	for part, m := range c.pending {
		if err := c.commit(ctx, m); err != nil {
			if commitErrors != nil {
				commitErrors.Inc()
			}
			log.Printf("commit partition=%d offset=%d: %v (will retry)", part, m.Offset, err)
			ok = false
			continue
		}
		c.mu.Lock()
		c.committed[part] = m.Offset
		c.mu.Unlock()
		delete(c.pending, part)
		if c.onCommitted != nil {
			c.onCommitted(m)
		}
	}
	return ok
}

func (c *committer) run(ctx context.Context, in <-chan kafka.Message) {
	var retry <-chan time.Time
	backoff := c.minBackoff
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-in:
			c.offer(m)
		case <-retry:
			retry = nil
		}
		if len(c.pending) == 0 {
			continue
		}
		if c.flush(ctx) {
			backoff, retry = c.minBackoff, nil
		} else if retry == nil {
			retry = time.After(backoff)
			if backoff *= 2; backoff > c.maxBackoff {
				backoff = c.maxBackoff
			}
		}
	}
}
