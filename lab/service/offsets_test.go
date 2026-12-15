package main

import (
	"testing"

	"github.com/segmentio/kafka-go"
)

func msg(p int, off int64) kafka.Message { return kafka.Message{Partition: p, Offset: off} }

func TestCommitOnlyContiguousPrefix(t *testing.T) {
	tr := newOffsetTracker()
	for off := int64(10); off < 14; off++ {
		tr.Add(msg(0, off))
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
}

func TestPartitionsAreIndependent(t *testing.T) {
	tr := newOffsetTracker()
	tr.Add(msg(0, 1))
	tr.Add(msg(1, 5))
	if last, ok := tr.Complete(msg(1, 5)); !ok || last.Partition != 1 || last.Offset != 5 {
		t.Fatal("partition 1 blocked by partition 0")
	}
}

func TestUnfinishedMessageBlocksForever(t *testing.T) {
	// A message whose write keeps failing is never completed, so it is never committed
	// and is redelivered after a restart instead of being skipped.
	tr := newOffsetTracker()
	tr.Add(msg(0, 1))
	tr.Add(msg(0, 2))
	if _, ok := tr.Complete(msg(0, 2)); ok {
		t.Fatal("skipped the failed message at offset 1")
	}
}
