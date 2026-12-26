package leader0

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// Why: a node cut off from its cluster, which its clients still reach, takes each append and
// answers nothing, or that it does not know, only after its timeout. Appends that begin at it
// must not each wait that out: the node that took one last takes the next.
func TestAppendsGoOnAtTheNodeThatTookTheLastOne(t *testing.T) {
	for _, answers := range []bool{false, true} {
		silent, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
			if answers {
				time.Sleep(150 * time.Millisecond)
			}
			return kindAck, []byte{3, 0, 0, 0, 0, 0, 0, 0, 0, 0}, answers // Unknown
		})
		acks, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
			return kindAck, []byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0}, true
		})
		cl, err := Connect([]string{silent, acks}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		cl.RPCTimeout = 300 * time.Millisecond
		for i := range 4 {
			from := time.Now()
			if err := cl.append(context.Background(), 0, []byte("batch"), 1); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(from); i > 0 && took > 100*time.Millisecond {
				t.Fatalf("answers %v, append %d: %v", answers, i, took)
			}
		}
	}
}

// ackOK and ackUnknown are an Append's answers as a node sends them.
var ackOK = []byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0}
var ackUnknown = []byte{3, 0, 0, 0, 0, 0, 0, 0, 0, 0}

// Why: a batch in flight at a node that then answers that it does not know is sent again at the
// node that took the one before it, not the one after that, which is the first node again.
func TestBatchesInFlightAreNotSentBackToTheCutNode(t *testing.T) {
	var cut atomic.Bool
	var atCut, atWell atomic.Int32
	a, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindControl { // (whom it follows, asked once late: follow.go)
			return kindError, nil, true
		}
		if !cut.Load() {
			return kindAck, ackOK, true
		}
		atCut.Add(1)
		time.Sleep(100 * time.Millisecond)
		return kindAck, ackUnknown, true
	})
	b, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindControl { // (whom it follows, asked once late: follow.go)
			return kindError, nil, true
		}
		atWell.Add(1)
		return kindAck, ackOK, true
	})
	cl, err := Connect([]string{a, b}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.RPCTimeout = time.Second
	if err := cl.append(context.Background(), 0, []byte("warm"), 1); err != nil {
		t.Fatal(err)
	}
	cut.Store(true)
	var g gate
	ch := make(chan error, 2)
	g.mu.Lock()
	g.send(cl, 0, 1, []byte("one"), ch)
	g.send(cl, 0, 1, []byte("two"), ch)
	g.mu.Unlock()
	for range 2 {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}
	if atCut.Load() != 2 || atWell.Load() != 2 {
		t.Fatalf("%d attempts at the cut node, %d at the other", atCut.Load(), atWell.Load())
	}
}

// Why: a writer's batches leave in sequence: while one of its batches is unanswered at a node,
// the next goes there too, whatever another append has found since.
func TestAProducerChangesNodesOnlyWithNothingInFlight(t *testing.T) {
	release := make(chan struct{})
	var held atomic.Bool
	var atFirst, atSecond atomic.Int32
	a, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		atFirst.Add(1)
		if held.Load() {
			<-release
		}
		return kindAck, ackOK, true
	})
	b, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		atSecond.Add(1)
		return kindAck, ackOK, true
	})
	cl, err := Connect([]string{a, b}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.append(context.Background(), 0, []byte("warm"), 1); err != nil {
		t.Fatal(err)
	}
	held.Store(true)
	var g gate
	ch := make(chan error, 3)
	send := func(b string) {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.send(cl, 0, 1, []byte(b), ch)
	}
	send("one")
	cl.detours.Store(0, detour{1, time.Now().Add(time.Minute)})
	send("two")
	held.Store(false)
	close(release)
	for range 2 {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}
	if atSecond.Load() != 0 {
		t.Fatal("changed nodes with a batch in flight")
	}
	send("three")
	if err := <-ch; err != nil || atSecond.Load() != 1 {
		t.Fatalf("%v: %d batches at the node that took the last one", err, atSecond.Load())
	}
}

// Why: a producer whose node cannot be reached must not wait it out with every batch for as long
// as its sends overlap.
func TestABusyProducerLeavesAnUnreachableNode(t *testing.T) {
	mute, err := net.Listen("tcp", "127.0.0.1:0") // (accepted by the kernel, never answered)
	if err != nil {
		t.Fatal(err)
	}
	defer mute.Close()
	b, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return kindAck, ackOK, true })
	cl, err := Connect([]string{"tcp://" + mute.Addr().String(), b}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.RPCTimeout = 200 * time.Millisecond
	g := gate{busy: 1} // one batch of its stays unanswered throughout
	ch := make(chan error, 1)
	for _, batch := range []string{"one", "two"} {
		g.mu.Lock()
		g.send(cl, 0, 1, []byte(batch), ch)
		g.mu.Unlock()
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}
	if g.at != 1 {
		t.Fatalf("still sending at node %d", g.at)
	}
}
