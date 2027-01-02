package leader0

// The owner's tests against real nodes (needs leader0-node, as integration_test.go): the node
// runs the owner, so what is tested here is what the SDK says of it.

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Why: the node runs the owner, and the SDK only says what it answered: a claim's next number
// is the owner's length; an append sends its batch in binary at the number it expects (rule
// expect_seq) and takes the node's number; a fence is a *Refused (the owner can take no more),
// a lost claim a reclaim the caller claims again after, and a frame cut short an error.
func TestAnOwnersAnswersReadAsTheNodeSaysThem(t *testing.T) {
	var appended map[string]any
	var batch []byte
	answer := func(head string) []byte {
		return encodeOwner(json.RawMessage(head), nil)
	}
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		if kind != kindOwner {
			return kindError, []byte("not an owner's"), true
		}
		n := binary.LittleEndian.Uint32(body)
		var req map[string]any
		if err := json.Unmarshal(body[4:4+n], &req); err != nil {
			return kindError, []byte(err.Error()), true
		}
		switch req["op"] {
		case "claim":
			return kindOwner, answer(`{"is":"claimed","epoch":7,"len":3,"ckpt":1}`), true
		case "append":
			if appended != nil {
				return kindOwner, answer(`{"is":"refused","code":"fenced","at":9,"why":"newer"}`), true
			}
			appended, batch = req, body[4+n:]
			return kindOwner, answer(`{"is":"stored","seq":3}`), true
		case "read":
			return kindOwner, answer(`{"is":"refused","code":"reclaim","why":"restarted"}`), true
		}
		return kindOwner, []byte{1, 0}, true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	o, err := cl.Takeover(ctx, "acme/s", 7)
	if err != nil || o.Len() != 3 {
		t.Fatalf("claim: %+v %v", o, err)
	}
	if k, ok := o.CheckpointSeq(); !ok || k != 1 {
		t.Fatalf("checkpoint %d %v", k, ok)
	}
	if seq, err := o.Append(ctx, []OwnedEvent{{5, []byte("x")}, {6, []byte("y")}}); err != nil || seq != 3 || o.Len() != 5 {
		t.Fatalf("append: %d %v, len %d", seq, err, o.Len())
	}
	if appended["expect"] != float64(3) || appended["epoch"] != float64(7) {
		t.Fatalf("append asked %v", appended)
	}
	b, err := parseBatch(batch)
	if err != nil || b.first != 3 || b.log != (logID{"acme/s", ownerWriter, 7}) || len(b.events) != 2 {
		t.Fatalf("the batch sent: %+v %v", b, err)
	}
	var r *Refused
	if _, err := o.Append(ctx, []OwnedEvent{{7, []byte("z")}}); !errors.As(err, &r) || r.Kind != RefusedFenced || r.Epoch != 9 {
		t.Fatalf("a fenced append: %v", err)
	}
	var a *OwnerAnswer
	if _, err := o.Read(ctx, 0, 1); !errors.As(err, &a) || a.Code != "reclaim" {
		t.Fatalf("a read the node holds no owner for: %v", err)
	}
	if _, _, _, err := o.LastHandoff(ctx); err == nil {
		t.Fatal("a frame cut short read as an answer")
	}
}

// Why: an owned stream's control events are typed by their payload (F1-4), as the Rust SDK's
// ControlEvent: each reads as its type, a fork's as the fork event it always was, and one of
// another type or missing a field is no control event.
func TestAControlEventReadsAsItsTypeAndOtherEventsAsNone(t *testing.T) {
	for _, c := range []struct {
		payload string
		want    ControlEvent
		ok      bool
	}{
		{`{"state":{"n":[1]},"type":"checkpoint"}`, ControlEvent{Type: "checkpoint", State: json.RawMessage(`{"n":[1]}`)}, true},
		{`{"from":1733000000000000001,"note":"","to":"b","type":"handoff"}`, ControlEvent{Type: "handoff", FromEpoch: 1733000000000000001, To: "b"}, true},
		{`{"at":3,"from":"acme/a","type":"fork"}`, ControlEvent{Type: "fork", From: "acme/a", At: 3}, true},
		{`{"type":"checkpoints","state":1}`, ControlEvent{}, false},
		{`{"type":"handoff","to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"fork","from":1,"at":1}`, ControlEvent{}, false},
		{`[1]`, ControlEvent{}, false},
		{"text", ControlEvent{}, false},
		// (a JSON null unmarshals into a Go scalar and leaves its zero value: it is no value, a
		// zero is one, a field missing is none; a checkpoint's state may be null, audit
		// 2026-12-10, "The Go SDK interprets null control fields as real values")
		{`{"type":"handoff","from":null,"to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"handoff","from":0,"to":"b","note":""}`, ControlEvent{Type: "handoff", To: "b"}, true},
		{`{"type":"handoff","from":1,"to":null,"note":""}`, ControlEvent{}, false},
		{`{"type":"handoff","from":1,"to":"b","note":null}`, ControlEvent{}, false},
		{`{"type":"handoff","to":"b","note":""}`, ControlEvent{}, false},
		{`{"type":"fork","from":"acme/a","at":null}`, ControlEvent{}, false},
		{`{"type":"fork","from":"acme/a","at":0}`, ControlEvent{Type: "fork", From: "acme/a"}, true},
		{`{"type":"fork","from":null,"at":1}`, ControlEvent{}, false},
		{`{"type":"fork","from":"acme/a"}`, ControlEvent{}, false},
		{`{"type":null,"state":1}`, ControlEvent{}, false},
		{`{"type":"checkpoint","state":null}`, ControlEvent{Type: "checkpoint", State: json.RawMessage(`null`)}, true},
		{`{"type":"checkpoint"}`, ControlEvent{}, false},
	} {
		got, ok := ParseControlEvent([]byte(c.payload))
		if ok != c.ok || (ok && !reflect.DeepEqual(got, c.want)) {
			t.Errorf("%s: %+v %v", c.payload, got, ok)
		}
	}
}

// ownOnceElected owns the stream, asking again while the cell elects a leader: writes wait for
// one, and a claim not ruled on in the node's time is answered as unknown.
func ownOnceElected(t *testing.T, cl *Client, stream string) *Owner {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		o, err := cl.Own(context.Background(), stream)
		if err == nil {
			return o
		}
		if time.Now().After(end) {
			t.Fatal(err)
		}
	}
}

// Against real nodes (needs leader0-node, as integration_test.go): an owner numbers its events
// densely; one that takes over with a node down holds every acknowledged event at its number,
// and the owner it superseded, still running, is refused at its next batch as fenced; a third,
// with the node that was down back behind and another down, holds them all too.
func TestATakeoverHoldsEveryAcknowledgedEventAndFencesTheOwnerItSupersedes(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	events := func(from, n int) []OwnedEvent {
		var es []OwnedEvent
		for i := from; i < from+n; i++ {
			es = append(es, OwnedEvent{uint64(i), []byte(fmt.Sprint("e", i))})
		}
		return es
	}
	reads := func(o *Owner, n int) {
		t.Helper()
		got, err := o.Read(ctx, 0, 1<<20)
		if err != nil || len(got) != n {
			t.Fatalf("read %d of %d: %v", len(got), n, err)
		}
		for i, e := range got {
			if e.Seq != uint64(i) || string(e.Payload) != fmt.Sprint("e", i) {
				t.Fatalf("event %d: seq %d %q", i, e.Seq, e.Payload)
			}
		}
	}
	first, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, from := range []int{0, 5} {
		if seq, err := first.Append(ctx, events(from, 5)); err != nil || seq != uint64(from) {
			t.Fatalf("first's append at %d: %d %v", from, seq, err)
		}
	}
	c.kill(1)
	second, err := connect(t, c).Own(ctx, "session-1")
	if err != nil {
		t.Fatal(err)
	}
	if second.Len() != 10 || second.Epoch() <= first.Epoch() {
		t.Fatalf("second at %d, epoch %d after %d", second.Len(), second.Epoch(), first.Epoch())
	}
	var r *Refused
	if _, err := first.Append(ctx, events(10, 1)); !errors.As(err, &r) || r.Kind != RefusedFenced || r.Epoch != second.Epoch() {
		t.Fatalf("the superseded owner's append: %v", err)
	}
	if seq, err := second.Append(ctx, events(10, 5)); err != nil || seq != 10 {
		t.Fatalf("second's append: %d %v", seq, err)
	}
	reads(second, 15)
	c.start(t, 1, nil)
	c.kill(2)
	third := ownOnceElected(t, connect(t, c), "session-1")
	reads(third, 15)
	if seq, err := third.Append(ctx, events(15, 1)); err != nil || seq != 15 {
		t.Fatalf("third's append: %d %v", seq, err)
	}
	reads(third, 16)
	// (conformance C10: the next owner is handed the checkpoint and the handoff)
	if seq, err := third.Checkpoint(ctx, 16, json.RawMessage(`{"turn":1}`)); err != nil || seq != 16 {
		t.Fatalf("checkpoint: %d %v", seq, err)
	}
	if seq, err := third.Handoff(ctx, 17, "next", "done"); err != nil || seq != 17 {
		t.Fatalf("handoff: %d %v", seq, err)
	}
	if err := third.Told(ctx); err != nil {
		t.Fatal(err)
	}
	fourth := ownOnceElected(t, connect(t, c), "session-1")
	if at, ok := fourth.CheckpointSeq(); !ok || at != 16 || fourth.Len() != 18 {
		t.Fatalf("fourth at %d, checkpoint %d %v", fourth.Len(), at, ok)
	}
	if seq, state, ok, err := fourth.ReadCheckpoint(ctx); err != nil || !ok || seq != 16 || string(state) != `{"turn":1}` {
		t.Fatalf("read checkpoint: %d %s %v %v", seq, state, ok, err)
	}
	if seq, h, ok, err := fourth.LastHandoff(ctx); err != nil || !ok || seq != 17 || h.To != "next" || h.Note != "done" {
		t.Fatalf("last handoff: %d %+v %v %v", seq, h, ok, err)
	}
}

func TestAReadFromInsideABatchReadsFromThereAndLeavesOutASupersededOwnersBatch(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	ev := func(ps ...string) []OwnedEvent {
		var es []OwnedEvent
		for _, p := range ps {
			es = append(es, OwnedEvent{1, []byte(p)})
		}
		return es
	}
	a, err := connect(t, c).Own(ctx, "loser/s")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, ev("a0")); err != nil {
		t.Fatal(err)
	}
	// (only node 0 takes the old owner's next batch: refused, at a minority)
	c.kill(1)
	c.kill(2)
	if _, err := a.Append(ctx, ev("loser", "loser")); err == nil {
		t.Fatal("acknowledged on 1 of 3")
	}
	c.start(t, 1, nil)
	c.start(t, 2, nil)
	// (a new owner from the other two, which never saw it)
	c.kill(0)
	b := ownOnceElected(t, connect(t, c), "loser/s")
	if _, err := b.Append(ctx, ev("b1")); err != nil {
		t.Fatal(err)
	}
	c.start(t, 0, nil)
	// (node 0 brought up to the new owner's log: with node 2 down, it is needed)
	c.kill(2)
	if _, err := b.Append(ctx, ev("b2", "b3")); err != nil {
		// (the cell was electing a leader, or the claim was lost with it: claimed again, the
		// batch sent at the number after what is stored)
		b = ownOnceElected(t, connect(t, c), "loser/s")
		switch b.Len() {
		case 2:
			if _, err := b.Append(ctx, ev("b2", "b3")); err != nil {
				t.Fatal(err)
			}
		case 4: // (stored, its answer lost)
		default:
			t.Fatalf("claimed again at %d after %v", b.Len(), err)
		}
	}
	all := []string{"a0", "b1", "b2", "b3"}
	for from := range len(all) + 1 {
		got, err := b.Read(ctx, uint64(from), 1<<20)
		if err != nil {
			t.Fatalf("from %d: %v", from, err)
		}
		var read []string
		for i, e := range got {
			if e.Seq != uint64(from+i) {
				t.Fatalf("from %d: event %d at %d", from, i, e.Seq)
			}
			read = append(read, string(e.Payload))
		}
		if !slices.Equal(read, all[from:]) {
			t.Fatalf("from %d: %q", from, read)
		}
	}
}

// Why: a claim whose node went away before it answered (a restart, a connection closed) is
// claimed again, newer, through the node that answers; a node's refusal is the answer, never
// claimed past (Rust's owned::own).
func TestAClaimNoNodeAnsweredIsClaimedAgainNewer(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	claims := new(atomic.Int32)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serveFrames(c, func(_ byte, body []byte) (byte, []byte, bool) {
				n := binary.LittleEndian.Uint32(body)
				var req map[string]any
				json.Unmarshal(body[4:4+n], &req)
				switch k := claims.Add(1); {
				case k == 1: // the node goes away unanswering
					c.Close()
					return 0, nil, false
				case req["stream"] == "s":
					return kindOwner, encodeOwner(map[string]any{"is": "claimed", "epoch": req["epoch"], "len": 4}, nil), true
				}
				return kindOwner, encodeOwner(json.RawMessage(`{"is":"refused","code":"fenced","at":9,"why":"w"}`), nil), true
			})
		}
	}()
	addr := "tcp://" + l.Addr().String()
	cl, err := Connect([]string{addr, addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	o, err := cl.Own(ctx, "s")
	if err != nil || o.Len() != 4 || claims.Load() != 2 {
		t.Fatalf("claimed again after the lost claim: %+v %v, %d claims", o, err, claims.Load())
	}
	var r *Refused
	if _, err := cl.Own(ctx, "t"); !errors.As(err, &r) || r.Epoch != 9 || claims.Load() != 3 {
		t.Fatalf("a refusal is not claimed past: %v, %d claims", err, claims.Load())
	}
}

// Why: an append the owner's node took and did not answer (killed, or frozen past the
// deadline) may be stored: the caller is told ErrOutcomeUnknown, and so is the next append it
// tries (Rust's owned::props::an_append_its_node_closed_on_unanswered_is_an_outcome_unknown).
func TestAnAppendItsNodeDidNotAnswerIsAnOutcomeUnknown(t *testing.T) {
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		n := binary.LittleEndian.Uint32(body)
		var req map[string]any
		json.Unmarshal(body[4:4+n], &req)
		if req["op"] == "claim" {
			return kindOwner, encodeOwner(map[string]any{"is": "claimed", "epoch": req["epoch"], "len": 0}, nil), true
		}
		return 0, nil, false // the append: taken, and never answered
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	o, err := cl.Takeover(ctx, "s", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"x", "y"} {
		if _, err := o.Append(ctx, []OwnedEvent{{0, []byte(p)}}); !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("append %s: %v", p, err)
		}
	}
}

// Why (R8): an append no node could be dialled for was sent nothing. Told ErrOutcomeUnknown, its
// caller takes over again and reads for an event that is nowhere; and the owner, stopped, takes no
// other. Once a node takes the dial, the same owner's next append goes at the same number.
func TestAnAppendNoNodeCouldBeDialledForIsNotSentAndDoesNotStopTheOwner(t *testing.T) {
	var expects []float64
	live, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		var req map[string]any
		json.Unmarshal(body[4:4+binary.LittleEndian.Uint32(body)], &req)
		expects = append(expects, req["expect"].(float64))
		return kindOwner, encodeOwner(map[string]any{"is": "stored", "seq": req["expect"]}, nil), true
	})
	dead := "tcp://127.0.0.1:1"
	cl, err := Connect([]string{dead, dead}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	o := &Owner{cl: cl, stream: "s", epoch: 1, len: 7}
	ctx := context.Background()
	for range 2 {
		if _, err := o.Append(ctx, []OwnedEvent{{0, []byte("x")}}); !errors.As(err, new(NotSent)) || errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("%v; want not sent", err)
		}
	}
	cl.links[1].addr = live
	if seq, err := o.Append(ctx, []OwnedEvent{{0, []byte("x")}}); err != nil || seq != 7 || o.Len() != 8 || !slices.Equal(expects, []float64{7}) {
		t.Fatalf("a node is back: %d %v, length %d, expected %v", seq, err, o.Len(), expects)
	}
}

// Why (R7): an append that a node took is of an outcome unknown, though the owner's own node could
// not be dialled before it: told not sent, its caller would append the event twice.
func TestAnAppendTheNextNodeTookAndDidNotAnswerIsAnOutcomeUnknown(t *testing.T) {
	next, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return 0, nil, false })
	dead := "tcp://127.0.0.1:1"
	cl, err := Connect([]string{dead, next, dead}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	o := &Owner{cl: cl, stream: "s", epoch: 1}
	for range 2 {
		if _, err := o.Append(context.Background(), []OwnedEvent{{0, []byte("x")}}); !errors.Is(err, ErrOutcomeUnknown) || errors.As(err, new(NotSent)) {
			t.Fatalf("%v; want the outcome unknown", err)
		}
	}
}

// Why: an owner's append, or a delete, that is out as the client closes may be done by its node; so
// may one whose answer does not read. Told anything else, the caller would do it again.
func TestAnAppendOrADeleteOutAtCloseOrAnsweredByNoiseIsAnOutcomeUnknown(t *testing.T) {
	for _, noise := range []bool{false, true} {
		out := make(chan struct{}, 1)
		addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
			switch {
			case bytes.Contains(body, []byte(`"claim"`)):
				return kindOwner, encodeOwner(map[string]any{"is": "claimed", "epoch": 1, "len": 0}, nil), true
			case bytes.Contains(body, []byte(`"floor"`)):
				return kindControlResp, []byte(`{"op":"deleted","epoch":0}`), true
			}
			out <- struct{}{}
			if kind == kindOwner {
				return kind, encodeOwner(map[string]any{"is": "what"}, nil), noise
			}
			return kindControlResp, []byte(`{}`), noise
		})
		ctx := context.Background()
		for _, what := range []string{"append", "delete"} {
			cl, err := Connect([]string{addr}, "tok")
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			o, err := cl.Takeover(ctx, "s", 1)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				var err error
				if what == "append" {
					_, err = o.Append(ctx, []OwnedEvent{{0, []byte("x")}})
				} else {
					_, err = cl.Delete(ctx, "s")
				}
				done <- err
			}()
			if <-out; !noise {
				cl.Close()
			}
			if err := <-done; !errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("%s, noise %v: %v", what, noise, err)
			}
		}
	}
}

// fencingNode is a node over TCP that refuses (Fenced at ahead) every claim below ahead, or
// every claim when always, and takes the others; the epochs claimed, in order.
func fencingNode(t *testing.T, ahead uint64, always bool) (string, func() []uint64) {
	var mu sync.Mutex
	var epochs []uint64
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		n := binary.LittleEndian.Uint32(body)
		e := epochFromJSON(body[4 : 4+n])
		mu.Lock()
		epochs = append(epochs, e)
		mu.Unlock()
		if always || e < ahead {
			return kindOwner, encodeOwner(json.RawMessage(fmt.Sprintf(`{"is":"refused","code":"fenced","at":%d,"why":"w"}`, ahead)), nil), true
		}
		return kindOwner, encodeOwner(json.RawMessage(fmt.Sprintf(`{"is":"claimed","epoch":%d,"len":0}`, e)), nil), true
	})
	return addr, func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(epochs)
	}
}

// epochFromJSON reads the claim's epoch exactly (a float64 loses a nanosecond clock's low bits).
func epochFromJSON(b []byte) uint64 {
	var v struct {
		Epoch json.Number `json:"epoch"`
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	d.Decode(&v)
	n, _ := strconv.ParseUint(v.Epoch.String(), 10, 64)
	return n
}

// Why: an owner whose clock ran ahead fenced the nodes past what a later owner's clock reads
// (the OwnedClockAhead model, crates/models/src/owned.rs): every claim of the later owner is
// refused until its clock catches up. Claimed behind a fence, Own claims again once, past the
// fence (rule past_fence), and the answer of that claim is the answer. A second refusal, or a
// fence below the claim (a newer owner's), is the answer (Rust's an_owner_fenced_above_its_
// clock_claims_again_past_the_fence).
func TestAnOwnerFencedAboveItsClockClaimsAgainPastTheFence(t *testing.T) {
	ctx := context.Background()
	ahead := epochNow() + uint64(time.Hour)
	addr, claimed := fencingNode(t, ahead, false)
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	o, err := cl.Own(ctx, "s")
	if got := claimed(); err != nil || len(got) != 2 || got[0] >= ahead || o.Epoch() != ahead+1 {
		t.Fatalf("claims %v, owner %+v, %v; want a refused claim, then one at %d", got, o, err, ahead+1)
	}

	addr, claimed = fencingNode(t, ahead, true)
	if cl, err = Connect([]string{addr}, "tok"); err != nil {
		t.Fatal(err)
	}
	var r *Refused
	if _, err := cl.Own(ctx, "s"); !errors.As(err, &r) || r.Kind != RefusedFenced || r.Epoch != ahead || len(claimed()) != 2 {
		t.Fatalf("a second refusal is the answer: %v, claims %v", err, claimed())
	}

	addr, claimed = fencingNode(t, 9, true)
	if cl, err = Connect([]string{addr}, "tok"); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Own(ctx, "s"); !errors.As(err, &r) || r.Epoch != 9 || len(claimed()) != 1 {
		t.Fatalf("a fence below the claim is not claimed past: %v, claims %v", err, claimed())
	}
}

// Why: against real nodes, an owner that took the stream over at a clock an hour ahead fenced
// the nodes past the later owner's clock; Own claims again past the fence and takes the stream
// over (the OwnedClockAhead model, rule past_fence).
func TestOwnTakesOverFromAnOwnerWhoseClockRanAhead(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	ahead := epochNow() + uint64(time.Hour)
	first, err := connect(t, c).Takeover(ctx, "ahead/s", ahead)
	if err != nil {
		t.Fatal(err)
	}
	second, err := connect(t, c).Own(ctx, "ahead/s")
	if err != nil || second.Epoch() != ahead+1 {
		t.Fatalf("own: %+v %v; want epoch %d", second, err, ahead+1)
	}
	var r *Refused
	if _, err := first.Append(ctx, []OwnedEvent{{1, []byte("x")}}); !errors.As(err, &r) || r.Kind != RefusedFenced {
		t.Fatalf("the earlier owner's append: %v; want fenced", err)
	}
}

// Why: every claim of these tests waits `rpc_timeout_ms` for its peers' promises, and a busy
// runner stalls a node for hundreds of ms: at 300 ms such a claim was answered "unknown"
// ("1 of the 2 nodes needed answered"). Peers stopped for 0.35 s: a new stream's claim (every
// node) with one stopped, then a later one (a majority) with both.
func TestAClaimWaitsOutPeersThatStallForAMoment(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	cl := connect(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node := 0 // (the node a claim goes to first: the one that answered the client last)
	signal := func(after []int, sig syscall.Signal) {
		for _, k := range after {
			if err := c.procs[(node+k)%3].cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, after := range [][]int{{1}, {1, 2}} {
		node = cl.first()
		signal(after, syscall.SIGSTOP)
		type claim struct {
			o   *Owner
			err error
		}
		done := make(chan claim, 1)
		go func() {
			o, err := cl.Own(ctx, "stall")
			done <- claim{o, err}
		}()
		time.Sleep(350 * time.Millisecond)
		signal(after, syscall.SIGCONT)
		got := <-done
		if got.err != nil {
			t.Fatalf("claim past a stall of %v: %v", after, got.err)
		}
		if _, err := got.o.Append(ctx, []OwnedEvent{{TimeUs: 1, Payload: []byte("e")}}); err != nil {
			t.Fatal(err)
		}
	}
}
