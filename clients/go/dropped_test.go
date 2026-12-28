package leader0

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Why (rule `dropped`, crates/models/src/chunked_read.rs): a producer's batch may be stored with
// an event dropped as a duplicate of another writer's. A group that goes on from its commit, on
// another node, is still delivered that event once, from the copy that was kept.
func TestADroppedEventIsDeliveredFromTheCopyKept(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	s := "raw.trades.x"
	for _, w := range []string{"k", "d"} {
		p := cl.Producer(s, w)
		p.Send(1, []byte("x"), []byte("x"))
		if w == "d" {
			p.Send(2, []byte("y"), []byte("y"))
		}
		if err := p.Sync(ctx); err != nil {
			t.Fatal(w, err)
		}
	}
	r, err := cl.Consumer(ctx, s, "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	evs, err := r.Poll(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	got := payloads(evs)
	if err := r.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	c.kill(r.node)
	again, err := connect(t, c).Consumer(ctx, s, "g", Committed(Beginning()))
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, payloads(drain(t, ctx, again, 1<<20))...)
	if fmt.Sprint(got) != "[x y]" {
		t.Fatalf("got %v", got)
	}
}
