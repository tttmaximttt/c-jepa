package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func msg(p int, off int64) kafka.Message { return kafka.Message{Partition: p, Offset: off} }

func mustAdd(t *testing.T, tr *offsetTracker, m kafka.Message) {
	t.Helper()
	if err := tr.Add(context.Background(), m); err != nil {
		t.Fatal(err)
	}
}

func TestCommitOnlyContiguousPrefix(t *testing.T) {
	tr := newOffsetTracker(100)
	for off := int64(10); off < 14; off++ {
		mustAdd(t, tr, msg(0, off))
	}
	// 11 and 12 finish before 10: nothing may be committed yet.
	if _, ok := tr.Complete(msg(0, 12)); ok {
		t.Fatal("committed past unfinished offset 10")
	}
	if _, ok := tr.Complete(msg(0, 11)); ok {
		t.Fatal("committed past unfinished offset 10")
	}
	// 10 finishes: prefix 10..12 is complete, commit 12.
	last, ok := tr.Complete(msg(0, 10))
	if !ok || last.Offset != 12 {
		t.Fatalf("want commit at 12, got %v %v", last.Offset, ok)
	}
	last, ok = tr.Complete(msg(0, 13))
	if !ok || last.Offset != 13 {
		t.Fatalf("want commit at 13, got %v %v", last.Offset, ok)
	}
	if tr.Outstanding() != 0 {
		t.Fatalf("outstanding = %d after full prefix", tr.Outstanding())
	}
}

func TestPartitionsAreIndependent(t *testing.T) {
	tr := newOffsetTracker(100)
	mustAdd(t, tr, msg(0, 1))
	mustAdd(t, tr, msg(1, 5))
	if last, ok := tr.Complete(msg(1, 5)); !ok || last.Partition != 1 || last.Offset != 5 {
		t.Fatal("partition 1 blocked by partition 0")
	}
}

func TestUnfinishedMessageIsNeverSkipped(t *testing.T) {
	tr := newOffsetTracker(100)
	mustAdd(t, tr, msg(0, 1))
	mustAdd(t, tr, msg(0, 2))
	if _, ok := tr.Complete(msg(0, 2)); ok {
		t.Fatal("skipped the failed message at offset 1")
	}
}

func TestBlockedOffsetBoundsOutstandingMessages(t *testing.T) {
	const limit = 8
	tr := newOffsetTracker(limit)
	mustAdd(t, tr, msg(0, 0)) // this one keeps failing
	for off := int64(1); off < limit; off++ {
		mustAdd(t, tr, msg(0, off))
		tr.Complete(msg(0, off)) // many later completions
	}
	if tr.Outstanding() != limit {
		t.Fatalf("outstanding = %d, want %d", tr.Outstanding(), limit)
	}
	// The window is full: fetching must block (backpressure), not grow memory.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := tr.Add(ctx, msg(0, limit)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Add did not block on a full window: %v", err)
	}
	// The blocked offset finally succeeds: the whole prefix is released at once.
	if last, ok := tr.Complete(msg(0, 0)); !ok || last.Offset != limit-1 {
		t.Fatalf("want commit at %d, got %v %v", limit-1, last.Offset, ok)
	}
	if tr.Outstanding() != 0 {
		t.Fatalf("outstanding = %d after release", tr.Outstanding())
	}
	mustAdd(t, tr, msg(0, limit))
}

func TestCommitRetriedForIdlePartition(t *testing.T) {
	var calls atomic.Int32
	commit := func(_ context.Context, _ ...kafka.Message) error {
		if calls.Add(1) <= 2 {
			return errors.New("transient: coordinator not available")
		}
		return nil
	}
	c := newCommitter(commit, time.Millisecond, 5*time.Millisecond)
	in := make(chan kafka.Message, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.run(ctx, in)

	in <- msg(3, 41) // the last message; nothing else is ever sent
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if off, ok := c.Committed(3); ok && off == 41 {
			if calls.Load() < 3 {
				t.Fatalf("committed without retrying (%d calls)", calls.Load())
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("offset 41 never committed after transient failures (%d calls)", calls.Load())
}

func TestCommitsAreMonotonic(t *testing.T) {
	var got []int64
	c := newCommitter(func(_ context.Context, ms ...kafka.Message) error {
		got = append(got, ms[0].Offset)
		return nil
	}, time.Millisecond, time.Millisecond)
	c.offer(msg(0, 10))
	c.flush(context.Background())
	c.offer(msg(0, 7)) // stale: lower than committed
	c.flush(context.Background())
	if len(got) != 1 || got[0] != 10 {
		t.Fatalf("commits = %v", got)
	}
}
