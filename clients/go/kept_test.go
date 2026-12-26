package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Why (ListChange rule asks_again, crates/models/src/lists.rs): a consumer keeps where a stream is
// for a while. Copies raised meanwhile, one "nothing more" of the nodes it kept, which was enough
// by them, ended a read that lacked a batch the new nodes had acknowledged.
func TestAReadIsNotCaughtUpByTheNodesItKept(t *testing.T) {
	var mu sync.Mutex
	var addrs []string
	raised := false
	batch := func(writer string) []byte {
		b, err := encodeBatch(logID{"s", writer, 1}, 0, []pending{{time: 1, key: nil, payload: []byte(writer)}}, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		return append(binary.LittleEndian.AppendUint32(nil, uint32(len(b))), b...)
	}
	for i := range 3 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			mu.Lock()
			defer mu.Unlock()
			var c struct {
				Op     string `json:"op"`
				Cursor []any  `json:"cursor"`
			}
			_ = json.Unmarshal(body, &c)
			on := 1
			if raised {
				on = 3
			}
			switch {
			case c.Op == "nodes":
				var its []string
				for id, a := range addrs[:on] {
					its = append(its, fmt.Sprintf(`{"id":%d,"domain":"","addr":%q}`, id, a))
				}
				return kindControlResp, []byte(`{"op":"nodes","nodes":[` + strings.Join(its, ",") + `]}`), true
			case i == 0 && len(c.Cursor) == 0:
				return kindBatches, batch("a"), true
			case i == 1:
				return kindError, []byte("down"), true
			case i == 2 && len(c.Cursor) == 1:
				return kindBatches, batch("b"), true
			}
			return kindBatches, nil, true
		})
		mu.Lock()
		addrs = append(addrs, addr)
		mu.Unlock()
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	r := cl.ConsumerAt("s", Cursor{})
	for _, want := range []string{"a", "b"} {
		evs, err := r.Poll(context.Background(), 1<<20)
		if err != nil || len(evs) != 1 || string(evs[0].Payload) != want {
			t.Fatalf("want %s: %+v, %v", want, evs, err)
		}
		mu.Lock()
		raised = true
		mu.Unlock()
	}
	if evs, err := r.Poll(context.Background(), 1<<20); err != nil || len(evs) != 0 {
		t.Fatalf("%+v, %v", evs, err)
	}
}

// Why: nodes that name each other as this client does not (inside a network, by a mapped port) say
// which is themselves and no address of the others: it asks every node it has, and is caught up.
func TestNodesKnownByOtherNamesAreAsked(t *testing.T) {
	var addrs []string
	for range 3 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			switch {
			case strings.Contains(string(body), `"nodes"`):
				return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""},{"id":1,"domain":"","addr":"tcp://in:1"},{"id":2,"domain":"","addr":"tcp://in:2"}]}`), true
			case strings.Contains(string(body), `"latest"`):
				return kindControlResp, []byte(`{"op":"latest","entries":[],"order":[],"floor":0}`), true
			}
			return kindBatches, nil, true
		})
		addrs = append(addrs, addr)
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if evs, err := cl.ConsumerAt("s", Cursor{}).Poll(context.Background(), 1<<20); err != nil || len(evs) != 0 {
		t.Fatalf("%+v, %v", evs, err)
	}
	if _, err := cl.Latest(context.Background(), "s"); err != nil {
		t.Fatal(err)
	}
}

// Why (rule R11 in clients/ARCHITECTURE.md): copies raised onto a node this client was not given,
// it counted its quorum of the nodes it knows: one "nothing more", or one node's newest values,
// was enough without a batch the other two hold.
func TestANodeTheClientWasNotGivenCountsInTheQuorum(t *testing.T) {
	var mu sync.Mutex
	var addrs []string
	for i := range 3 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case strings.Contains(string(body), `"nodes"`):
				var its []string
				for id, a := range addrs {
					its = append(its, fmt.Sprintf(`{"id":%d,"domain":"","addr":%q}`, id, a))
				}
				return kindControlResp, []byte(`{"op":"nodes","nodes":[` + strings.Join(its, ",") + `]}`), true
			case i == 0:
				return kindError, []byte("down"), true
			case strings.Contains(string(body), `"latest"`):
				return kindControlResp, []byte(`{"op":"latest","entries":[],"order":[],"floor":0}`), true
			}
			return kindBatches, nil, true
		})
		mu.Lock()
		addrs = append(addrs, addr)
		mu.Unlock()
	}
	const given = "the stream has 3 nodes, and this client was given the addresses of 2"
	cl, err := Connect(addrs[:2], "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if evs, err := cl.ConsumerAt("s", Cursor{}).Poll(context.Background(), 1<<20); err == nil || !strings.Contains(err.Error(), given) {
		t.Fatalf("caught up by one of three nodes: %+v, %v", evs, err)
	}
	if es, err := cl.Latest(context.Background(), "s"); err == nil || !strings.Contains(err.Error(), given) {
		t.Fatalf("the newest values of one of three nodes: %+v, %v", es, err)
	}
}

// quorumNodes is five nodes, the first three of the stream: each names it on `named`, those in
// `down` do not answer, and the last two hold nothing of it and say so. And how many reads and
// `latest` each was asked.
func quorumNodes(t *testing.T, named func(addrs []string) []string, down ...int) ([]string, func() []int) {
	var mu sync.Mutex
	var addrs []string
	asked := make([]int, 5)
	for i := range 5 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			mu.Lock()
			defer mu.Unlock()
			if strings.Contains(string(body), `"nodes"`) {
				var its []string
				for id, a := range named(addrs) {
					its = append(its, fmt.Sprintf(`{"id":%d,"domain":"","addr":%q}`, id, a))
				}
				return kindControlResp, []byte(`{"op":"nodes","nodes":[` + strings.Join(its, ",") + `]}`), true
			}
			asked[i]++
			switch {
			case i > 2 || slices.Contains(down, i):
				return kindError, []byte("not this one"), true
			case strings.Contains(string(body), `"latest"`):
				return kindControlResp, []byte(`{"op":"latest","entries":[],"order":[],"floor":0}`), true
			}
			return kindBatches, nil, true
		})
		mu.Lock()
		addrs = append(addrs, addr)
		mu.Unlock()
	}
	return addrs, func() []int {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(asked)
	}
}

// Why (R11): a client that knew none of a stream's nodes by the name they give took the number of
// addresses it was given for theirs. Of fewer, one "nothing more" was enough; of more, it waited
// for nodes that do not hold the stream, and was never caught up.
func TestAStreamsNodesAreAsManyAsTheySayUnderAnyName(t *testing.T) {
	in := func([]string) []string { return []string{"tcp://in:0", "tcp://in:1", "tcp://in:2"} }
	ctx := context.Background()
	addrs, _ := quorumNodes(t, in, 0)
	few, err := Connect(addrs[:2], "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer few.Close()
	if evs, err := few.ConsumerAt("s", Cursor{}).Poll(ctx, 1<<20); err == nil || !strings.Contains(err.Error(), "needs 2 nodes, 1 answered") {
		t.Fatalf("caught up by one of three nodes: %+v, %v", evs, err)
	}
	if es, err := few.Latest(ctx, "s"); err == nil {
		t.Fatalf("the newest values of one of three nodes: %+v", es)
	}
	addrs, asked := quorumNodes(t, in)
	all, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer all.Close()
	if evs, err := all.ConsumerAt("s", Cursor{}).Poll(ctx, 1<<20); err != nil || len(evs) != 0 {
		t.Fatalf("%+v, %v", evs, err)
	}
	// (and no more of them than must answer)
	if got := asked(); got[0]+got[1]+got[2] != 2 {
		t.Fatalf("asked %v", got)
	}
	if _, err := all.Latest(ctx, "s"); err != nil {
		t.Fatal(err)
	}
}

// Why: a client not given one of the stream's nodes asked every other node it had at each empty
// poll, one after another: of a node that is slow to say it does not hold the stream, its timeout
// each. They are asked only while too few of the stream's own answered.
func TestOtherNodesAreAskedOnlyWhileTooFewAnswered(t *testing.T) {
	addrs, asked := quorumNodes(t, func(addrs []string) []string { return []string{addrs[0], addrs[1], "tcp://in:2"} })
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if evs, err := cl.ConsumerAt("s", Cursor{}).Poll(context.Background(), 1<<20); err != nil || len(evs) != 0 {
		t.Fatalf("%+v, %v", evs, err)
	}
	if got := asked(); !slices.Equal(got, []int{1, 1, 0, 0, 0}) {
		t.Fatalf("asked %v", got)
	}
}

// Why (R11): a client given an address twice counted the node there as two of the stream's: with
// the others down, its "nothing more" and its newest values were enough alone.
func TestAnAddressGivenTwiceIsOneNode(t *testing.T) {
	addrs, _ := quorumNodes(t, func(addrs []string) []string { return addrs[:3] }, 1, 2)
	cl, err := Connect([]string{addrs[0], addrs[0], addrs[1], addrs[2]}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if evs, err := cl.ConsumerAt("s", Cursor{}).Poll(context.Background(), 1<<20); err == nil {
		t.Fatalf("caught up by one of three nodes: %+v", evs)
	}
	if es, err := cl.Latest(context.Background(), "s"); err == nil {
		t.Fatalf("the newest values of one of three nodes: %+v", es)
	}
}

// Why: a client that knew none of a stream's nodes by the name they give asked for as many copies
// as it had addresses: with one, a batch acknowledged on one node alone, which a reader caught up
// by the two others never got. And its consumer skipped no copy the nodes' dedup window covers.
func TestNodesOfOtherNamesSayTheCopiesAndTheWindow(t *testing.T) {
	copies := make(chan byte, 8)
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		switch {
		case kind == kindAppend:
			copies <- body[0]
			return 0, nil, false // (the copies asked are read; the append is never answered)
		case strings.Contains(string(body), `"nodes"`):
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":"tcp://in:0"},{"id":1,"domain":"","addr":"tcp://in:1"},{"id":2,"domain":"","addr":"tcp://in:2"}],"dedup":[1000,10]}`), true
		}
		return kindBatches, nil, true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	r := cl.ConsumerAt("s", Cursor{})
	_, _ = r.Poll(context.Background(), 1<<20)
	if r.seen == nil {
		t.Fatal("no window, of nodes that keep one")
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("x"))
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := <-copies; got != 2 {
		t.Fatalf("a batch of a stream on three nodes sent with %d copies", got)
	}
}

// Why: a producer whose first ask of where its stream is was refused (a node that just restarted
// says nothing till it heard a peer) kept the copies of its one address for good: each later batch
// was acknowledged on one node alone.
func TestAProducerAsksAgainTillANodeSaysWhereItsStreamIs(t *testing.T) {
	for _, on := range []bool{false, true} { // (each batch acknowledged first; or flushed on, one always unanswered)
		copies, asks := restartedNode(t, on)
		if copies[0] != 1 || copies[len(copies)-1] != 2 || asks != 2 || !on && len(copies) != 3 {
			t.Fatalf("flushed on: %v: copies %v, asked %d times", on, copies, asks)
		}
	}
}

// restartedNode is the copies a producer's batches asked for, and how often it asked where its
// stream is, of a node that refused the first ask.
func restartedNode(t *testing.T, on bool) ([]byte, int) {
	var mu sync.Mutex
	var copies []byte
	asks := 0
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		mu.Lock()
		defer mu.Unlock()
		if kind == kindAppend {
			time.Sleep(5 * time.Millisecond)
			copies = append(copies, body[0])
			return kindAck, []byte{0, 2, 0, 0, 0, 0, 0, 0, 0, 0}, true // (ok)
		}
		if asks++; asks == 1 {
			return kindError, []byte("it has heard no peer"), true
		}
		return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""},{"id":1,"domain":"","addr":"tcp://in:1"}]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	p := cl.Producer("s", "w")
	n := 3
	if on {
		n = 40
	}
	for range n {
		p.Send(1, nil, []byte("x"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		if on {
			time.Sleep(time.Millisecond)
		} else if err := p.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	return copies, asks
}

// Why: a batch held went out with the copies of the batch whose answer let it go: one sent before a
// node said the stream's nodes, and answered late, put those held after it back on one copy.
func TestABatchHeldKeepsItsProducersCopies(t *testing.T) {
	copies := make(chan byte, 1)
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		if kind == kindAppend {
			copies <- body[0]
		}
		return kindAck, []byte{0, 2, 0, 0, 0, 0, 0, 0, 0, 0}, true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	p := cl.Producer("s", "w")
	p.asked, p.copies, p.gate.busy = true, 2, CoalesceAt // (one unanswered, sent with one copy)
	p.Send(1, nil, []byte("x"))
	if err := p.Flush(context.Background()); err != nil || p.gate.held == nil {
		t.Fatalf("not held: %v", err)
	}
	p.gate.answered(cl, p.gate.epoch, nil, make(chan error, 1))
	if got := <-copies; got != 2 {
		t.Fatalf("a batch held sent with %d copies", got)
	}
}
