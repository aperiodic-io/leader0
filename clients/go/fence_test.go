package leader0

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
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
// fences it; and no further than it must go (the CursorBound model, NewestPlusOne, Fence).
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
