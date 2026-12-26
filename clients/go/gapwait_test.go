package leader0

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// Why: a node answers a batch behind a gap only once the gap is filled. Once the batch before it
// is refused nothing fills it, so waiting for its answer, and counting it as unanswered, holds
// the writer's new epoch up until its deadline.
func TestARefusalDoesNotWaitForTheYoungerBatchesOfItsEpoch(t *testing.T) {
	var n atomic.Int32
	never := make(chan struct{})
	t.Cleanup(func() { close(never) })
	p, sent := faked(t, func([]byte) error {
		switch n.Add(1) {
		case 1:
			time.Sleep(50 * time.Millisecond)
			return ErrRefused
		case 2:
			<-never // (waits at the gap)
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// (two batches, each too big to join the other: both are sent)
	big := make([]byte, MaxBatchBytes/2+1)
	for range 2 {
		p.Put(1, nil, big)
		p.Put(1, nil, big)
		if err := p.Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	p.Put(1, nil, big)
	if err := p.Sync(ctx); !errors.Is(err, ErrRefused) {
		t.Fatalf("want the refusal, got %v", err)
	}
	// (the one sent and unanswered, and the one held)
	for range 2 {
		if err := p.Sync(ctx); !errors.Is(err, ErrRefused) {
			t.Fatalf("want a younger batch told refused without an answer, got %v", err)
		}
	}
	p.Put(2, nil, []byte("x"))
	if err := p.Sync(ctx); err != nil {
		t.Fatalf("held behind the refused epoch: %v", err)
	}
	last := sent()[len(sent())-1]
	if b, err := parseBatch(last); err != nil || b.log.Epoch != p.log.Epoch {
		t.Fatalf("the last sent is not of the new epoch: %v", err)
	}
}

// Why: a producer whose younger batches carry dedup ids keeps waiting after a refusal, as before.
func TestARefusalWaitsForTheYoungerBatchesThatCarryDedupIds(t *testing.T) {
	var n atomic.Int32
	stored := make(chan struct{})
	p, _ := faked(t, func([]byte) error {
		switch n.Add(1) {
		case 1:
			time.Sleep(50 * time.Millisecond)
			return ErrRefused
		case 2:
			<-stored
		}
		return nil
	})
	ctx := context.Background()
	big := make([]byte, MaxBatchBytes/2+1)
	for _, id := range []string{"x", "y"} {
		p.Send(1, []byte(id), big)
		if err := p.Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Sync(ctx); !errors.Is(err, ErrRefused) {
		t.Fatalf("want the refusal, got %v", err)
	}
	soon, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := p.Sync(soon); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("told before its answer: %v", err)
	}
	close(stored)
	if err := p.Sync(ctx); !errors.Is(err, ErrRefused) {
		t.Fatalf("want it refused, got %v", err)
	}
}
