package leader0

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fenceNode is a node over TCP that answers every append with ack `status` and, if `newest` is
// not nil, says it holds every stream alone with `also` (Control::Nodes) and answers
// Control::Ends with `newest` as its writers' newest epochs; with newest nil it answers every
// control request with an error.
func fenceNode(t *testing.T, status byte, newest map[string]uint64, also ...string) string {
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		switch {
		case kind == kindAppend:
			return kindAck, []byte{status, 0, 0, 0, 0, 0, 0, 0, 0, 0}, true
		case kind != kindControl:
			return kindError, []byte(fmt.Sprintf("kind %d", kind)), true
		case newest == nil:
			return kindError, []byte("no"), true
		case strings.Contains(string(body), `"nodes"`):
			nodes := []string{`{"id":0,"domain":"","addr":""}`}
			for i, a := range also {
				nodes = append(nodes, fmt.Sprintf(`{"id":%d,"domain":"","addr":%q}`, i+1, a))
			}
			return kindControlResp, []byte(`{"op":"nodes","nodes":[` + strings.Join(nodes, ",") + `]}`), true
		case strings.Contains(string(body), `"ends"`):
			var ws []string
			for w, e := range newest {
				ws = append(ws, fmt.Sprintf(`[%q,%d]`, w, e))
			}
			return kindControlResp, []byte(`{"op":"ends","ends":[],"newest":[` + strings.Join(ws, ",") + `]}`), true
		}
		return kindError, []byte("unexpected"), true
	})
	return addr
}

// refusedAt is the epoch a producer of `writer` on nodes `addrs` goes on in after its one
// batch is refused, and the epoch it had before.
func refusedAt(t *testing.T, writer string, addrs ...string) (before, after uint64) {
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	p := cl.Producer("s", writer)
	before = p.log.Epoch
	p.Send(0, nil, []byte("x"))
	if err := p.Sync(context.Background()); !errors.Is(err, ErrRefused) {
		t.Fatalf("%v; want refused", err)
	}
	if p.nextSeq != 0 {
		t.Fatalf("next %d; want a new epoch from 0", p.nextSeq)
	}
	return before, p.log.Epoch
}

// Why: a node refuses a batch of an epoch below its writer's newest there (`Rejected`). A
// producer that re-epoched to its own clock alone (`max(now, old + 1)`) was refused for as long
// as another producer of the writer name had a clock ahead of its own: hours, for a clock that
// ran ahead by hours. Refused, it asks the nodes that answer for the writer's newest epoch and
// goes past it (the CursorBound model in crates/models/src/cursor.rs, NewestPlusOne,
// `WriterResumes`; rule R18). A refusal of another kind, or no node answering, leaves it to its
// clock.
func TestAProducerRefusedGoesPastTheNewestEpochItsWriterHas(t *testing.T) {
	const ahead = math.MaxUint64 / 2
	newest := map[string]uint64{"w": ahead, "other": math.MaxUint64 - 1}
	if _, e := refusedAt(t, "w", fenceNode(t, 4, newest)); e != ahead+1 {
		t.Fatalf("epoch %d; want %d, past the newest of its writer", e, uint64(ahead+1))
	}
	// (a node that does not answer is passed over: the newest of those that do)
	down := fenceNode(t, 4, nil)
	for _, addrs := range [][]string{{down, fenceNode(t, 4, newest, down)}, {fenceNode(t, 4, newest, down), down}} {
		if _, e := refusedAt(t, "w", addrs...); e != ahead+1 {
			t.Fatalf("epoch %d; want %d with a node of two answering", e, uint64(ahead+1))
		}
	}
	// (one the node names below its clock, or none: the clock's)
	if old, e := refusedAt(t, "x", fenceNode(t, 4, map[string]uint64{"x": 5, "other": ahead})); e <= old || e >= ahead {
		t.Fatalf("epoch %d (was %d); want the clock's", e, old)
	}
	// (a conflict is no fence: the clock's)
	if old, e := refusedAt(t, "w", fenceNode(t, 2, newest)); e <= old || e >= ahead {
		t.Fatalf("epoch %d (was %d) after a conflict; want the clock's", e, old)
	}
	// (no node answers: the clock's)
	if old, e := refusedAt(t, "w", fenceNode(t, 4, nil)); e <= old || e >= ahead {
		t.Fatalf("epoch %d (was %d) with no node answering; want the clock's", e, old)
	}
}

// Why: a producer's epoch after a refusal is above its own and above the newest a node named,
// or the node refuses it again; and at least the clock, so a later producer of the writer still
// fences it; and no further than it must go (the CursorBound model, NewestPlusOne, Fence). An
// owner's claim past a fence is held to the same (OwnedClockAhead, past_fence).
// Values at the ends of the range: an epoch at MaxUint64 saturates, never wraps to 0.
func TestPropsAnEpochAfterARefusalIsPastItsOwnAndTheNewest(t *testing.T) {
	r := rand.New(rand.NewPCG(18, 21))
	edge := []uint64{0, 1, math.MaxUint64 / 2, math.MaxUint64 - 1, math.MaxUint64}
	pick := func() uint64 {
		if r.IntN(3) == 0 {
			return edge[r.IntN(len(edge))]
		}
		return r.Uint64()
	}
	for range 100000 {
		now, old, newest := pick(), pick(), pick()
		e := nextEpoch(now, old, newest)
		if e < now || (e <= old && old != math.MaxUint64) || (e <= newest && newest != math.MaxUint64) {
			t.Fatalf("nextEpoch(%d, %d, %d) = %d", now, old, newest, e)
		}
		if e != now && e != min(old, math.MaxUint64-1)+1 && e != min(newest, math.MaxUint64-1)+1 {
			t.Fatalf("nextEpoch(%d, %d, %d) = %d: further than it must go", now, old, newest, e)
		}
	}
}

// fenceNodeBy is fenceNode with its acks in turn from `acks` (the last one after) and its
// answer to Control::Ends `wait` late, or never if `wait` is negative.
func fenceNodeBy(t *testing.T, acks []byte, wait time.Duration, newest map[string]uint64) string {
	var n atomic.Int32
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		switch {
		case kind == kindAppend:
			s := acks[min(int(n.Add(1))-1, len(acks)-1)]
			return kindAck, []byte{s, 1, 0, 0, 0, 0, 0, 0, 0, 0}, true
		case kind == kindControl && strings.Contains(string(body), `"nodes"`):
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""}]}`), true
		case kind == kindControl && strings.Contains(string(body), `"ends"`):
			if wait < 0 {
				return 0, nil, false
			}
			time.Sleep(wait)
			var ws []string
			for w, e := range newest {
				ws = append(ws, fmt.Sprintf(`[%q,%d]`, w, e))
			}
			return kindControlResp, []byte(`{"op":"ends","ends":[],"newest":[` + strings.Join(ws, ",") + `]}`), true
		}
		return kindError, []byte("unexpected"), true
	})
	return addr
}

// Why: Reap and Reaped take outcomes without waiting, for a select loop that does other work.
// A refusal by a node's fence asks the stream's nodes for the writer's newest epoch (R18):
// asked there, a node slow to answer held the loop for up to the append deadline. It is asked
// when the producer next sends, under that Flush's or Sync's context; the epoch is only needed
// then.
func TestAProducerReapingARefusalWaitsForNoNodeAndAsksWhenItSendsNext(t *testing.T) {
	const ahead = math.MaxUint64 / 2
	cl, err := Connect([]string{fenceNodeBy(t, []byte{4}, time.Second, map[string]uint64{"w": ahead})}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.AppendDeadline, cl.RPCTimeout = 10*time.Second, 10*time.Second
	p := cl.Producer("s", "w")
	p.Send(0, nil, []byte("x"))
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := <-p.Oldest()
	start := time.Now()
	if err := p.Reaped(got); !errors.Is(err, ErrRefused) {
		t.Fatalf("%v; want refused", err)
	}
	if took := time.Since(start); took > 300*time.Millisecond {
		t.Fatalf("Reaped took %v: it waited for a node", took)
	}
	p.Send(1, nil, []byte("y"))
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e := p.inFlight[len(p.inFlight)-1].epoch; e != ahead+1 {
		t.Fatalf("next batch's epoch %d; want %d, past the newest", e, uint64(ahead+1))
	}
}

// Why: Sync waits as long as its context says. A refusal by a node's fence asked the nodes
// under the client's append deadline instead, past the caller's.
func TestASyncRefusedByAFenceReturnsByItsContext(t *testing.T) {
	cl, err := Connect([]string{fenceNodeBy(t, []byte{4}, -1, map[string]uint64{"w": 9})}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.AppendDeadline, cl.RPCTimeout = 10*time.Second, 10*time.Second
	p := cl.Producer("s", "w")
	p.Send(0, nil, []byte("x"))
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Sync(ctx); err == nil {
		t.Fatal("acknowledged")
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("Sync took %v past its context's 300ms", took)
	}
}

// Why: a batch answered Unknown (fewer copies), then Rejected when sent again, may be stored
// by the first attempt: its outcome is unknown to the caller (R3). The node fenced it all the
// same: going on at the clock alone, the producer was refused again for as long as another
// producer of the writer had a clock ahead (R18; CursorBound, NewestPlusOne). It goes on past
// the writer's newest epoch, as the Rust and C SDKs do.
func TestAProducerRejectedAfterAnUnknownAttemptGoesPastTheNewestEpoch(t *testing.T) {
	const ahead = math.MaxUint64 / 2
	cl, err := Connect([]string{fenceNodeBy(t, []byte{3, 4}, 0, map[string]uint64{"w": ahead})}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	p := cl.Producer("s", "w")
	p.Send(0, nil, []byte("x"))
	err = p.Sync(context.Background())
	if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrRefused) {
		t.Fatalf("%v; want the outcome unknown, not refused", err)
	}
	if !strings.Contains(err.Error(), "then refused (status 4)") {
		t.Fatalf("%v; want the status named", err)
	}
	if p.log.Epoch != ahead+1 {
		t.Fatalf("epoch %d; want %d, past the newest", p.log.Epoch, uint64(ahead+1))
	}
}

// Why: a door that is one node to its clients names a writer's fence twice, the highest of its
// nodes' first and the lowest last: a fold goes by the last, and a producer refused by the node
// with the highest must go past that one.
func TestAWriterNamedTwiceIsFoldedByTheLastAndPassedByTheHighest(t *testing.T) {
	var r controlResp
	if err := json.Unmarshal([]byte(`{"op":"ends","ends":[],"newest":[["w",9],["w",3]]}`), &r); err != nil {
		t.Fatal(err)
	}
	a, err := r.ends()
	if err != nil || a.fences["w"] != 3 || a.top["w"] != 9 {
		t.Fatalf("fence %d, top %d (%v)", a.fences["w"], a.top["w"], err)
	}
}
