package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"
)

// Why (crates/models/src/dedup_read.rs, rule window): a stream's log may hold a dedup id
// twice (two producers' copies, both stored), and a consumer delivers it once. One batch plain,
// the other compressed: both of the parser's paths keep the keys.
func TestAConsumerDeliversADedupIDOnceThoughTheLogHoldsItTwice(t *testing.T) {
	var body []byte
	for i, w := range []string{"a", "b"} {
		ev := []pending{{time: 1, key: []byte("x"), payload: []byte(w)}}
		b, err := encodeBatch(logID{"feed", w, 1}, 0, ev, BatchCodec(i*2))
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	c := &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	evs, batches, err := c.take(body, nil)
	if err != nil || batches != 2 || len(evs) != 1 || c.DuplicatesSkipped() != 1 {
		t.Fatalf("%d events of %d batches (%v), %d skipped", len(evs), batches, err, c.DuplicatesSkipped())
	}
	// (a consumer whose nodes keep no window delivers both)
	c = &Consumer{cursor: Cursor{}}
	if evs, _, _ := c.take(body, nil); len(evs) != 2 {
		t.Fatalf("%d events without a window", len(evs))
	}
}

// Why: the window a consumer skips copies by lets an id through once while it holds it, again
// once the window is past, and at its cap the oldest quarter goes first. Against a reference
// that keeps the ids in order, over random runs.
func TestTheWindowLetsAnIDThroughOnceWhileItHoldsIt(t *testing.T) {
	r := rand.New(rand.NewSource(526))
	for run := 0; run < 500; run++ {
		window, cap := uint64(1+r.Intn(2000)), uint64(1+r.Intn(8))
		s := newSeen(window, cap)
		type kept struct {
			k  byte
			at uint64
		}
		var ref []kept
		at := uint64(0)
		skipped, overflowed := uint64(0), uint64(0)
		for op := 0; op < 1+r.Intn(80); op++ {
			k := byte(r.Intn(6))
			at += uint64(r.Intn(1500))
			n := 0
			for n < len(ref) && at-ref[n].at >= window {
				n++
			}
			ref = ref[n:]
			fresh := true
			for _, e := range ref {
				fresh = fresh && e.k != k
			}
			if fresh {
				ref = append(ref, kept{k, at})
				if uint64(len(ref)) > cap {
					n := max(len(ref)/4, 1)
					ref = ref[n:]
					overflowed += uint64(n)
				}
			} else {
				skipped++
			}
			if got := s.admit([]byte{k}, at); got != fresh {
				t.Fatalf("run %d op %d: admit(%d) = %v, want %v", run, op, k, got, fresh)
			}
		}
		if s.skipped != skipped || s.overflowed != overflowed {
			t.Fatalf("run %d: skipped %d overflowed %d, want %d %d", run, s.skipped, s.overflowed, skipped, overflowed)
		}
	}
}

// Why (an earlier change's review): what a rebuild reads back is indexed, not delivered: an id met twice
// there is no copy skipped (index); one delivered twice is (admit).
func TestARebuildIndexesWithoutCountingACopy(t *testing.T) {
	s := newSeen(60_000, 100)
	now := uint64(1_000)
	if !s.index([]byte("x"), now) || s.index([]byte("x"), now) || s.skipped != 0 {
		t.Fatalf("index: skipped %d", s.skipped)
	}
	if s.admit([]byte("x"), now) || s.skipped != 1 {
		t.Fatalf("admit: skipped %d", s.skipped)
	}
}

// Why (an earlier change's review): a consumer's window holds no more ids than its own cap (1M by default,
// about 45 MB) or a lower one it is set to, whatever its nodes keep.
func TestAConsumersWindowIsCappedByItsOwnSettingToo(t *testing.T) {
	c := &Consumer{dedupCap: DedupMaxEntries}
	if s := c.newWindow(60_000, 8_000_000); s.cap != DedupMaxEntries {
		t.Fatalf("cap %d", s.cap)
	}
	c.SetDedupMaxEntries(7)
	if s := c.newWindow(60_000, 100); s.cap != 7 {
		t.Fatalf("cap %d", s.cap)
	}
	if s := c.newWindow(60_000, 3); s.cap != 3 {
		t.Fatalf("cap %d", s.cap)
	}
}

// Why (an earlier change's review, finding 1): the window goes by when the node took each batch (a read that
// asks for times): an id sent again an hour after its first copy, past the window, is new to the
// write path, and a consumer catching up that reads both at once delivers both. Untimed (a node
// before times), it goes by the consumer's clock: the later is skipped, both counted untimed.
func TestAnIDSentAgainAfterTheWindowByNodeTimeIsDelivered(t *testing.T) {
	var body []byte
	for seq := uint64(0); seq < 2; seq++ {
		ev := []pending{{time: 1, key: []byte("x"), payload: []byte("p")}}
		b, err := encodeBatch(logID{"s", "a", 1}, seq, ev, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	c := &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	if evs, _, _ := c.take(body, []uint64{1_000, 3_601_000}); len(evs) != 2 || c.DedupUntimed() != 0 {
		t.Fatalf("timed: %d events, %d untimed", len(evs), c.DedupUntimed())
	}
	c = &Consumer{cursor: Cursor{}, seen: newSeen(60_000, 100)}
	if evs, _, _ := c.take(body, nil); len(evs) != 1 || c.DedupUntimed() != 2 {
		t.Fatalf("untimed: %d events, %d untimed", len(evs), c.DedupUntimed())
	}
}

// Why (an earlier change's review): a node's answer with times has none for a batch it read from a pack (0).
// Taken by the consumer's clock, such a batch read before the node's older ones (a consumer
// catching up hours behind) held its id far past the window by node time, and a send of it
// after the window was dropped. It goes by the newest node time seen; read before any, by the
// first that comes.
func TestABatchWithNoTimeGoesByTheNodesTimeNotTheConsumers(t *testing.T) {
	s := newSeen(60_000, 100)
	hoursAgo := uint64(time.Now().UnixMilli()) - 7_200_000
	if !s.index([]byte("x"), s.at([]uint64{0}, 0)) || !s.index([]byte("y"), s.at([]uint64{hoursAgo}, 0)) {
		t.Fatal("new ids refused")
	}
	if !s.index([]byte("x"), s.at([]uint64{hoursAgo + 61_000}, 0)) {
		t.Fatal("x held by the consumer's clock")
	}
	if at := s.at([]uint64{0}, 0); at != hoursAgo+61_000 || s.untimed != 2 {
		t.Fatalf("at %d, %d untimed", at, s.untimed)
	}
}

// Why (a review of the change that has a rebuild try the next node): an id held by the consumer's
// clock takes the first node time that comes, where it is looked up too. Only the order it is let
// go in took it: an event with that id a window and more after its copy, by node time, was skipped.
func TestAnIDHeldByTheConsumersClockTakesTheFirstNodeTime(t *testing.T) {
	s := newSeen(60_000, 100)
	took := uint64(time.Now().UnixMilli()) - 30_000
	s.index([]byte("x"), s.at(nil, 0))
	s.at([]uint64{took}, 0)
	if !s.admit([]byte("x"), took+65_000) {
		t.Fatal("an event a window and more after, by node time, skipped")
	}
}

// timedNode is a node of stream "s" (a window of 60 s) whose list of its nodes has `also` after
// it, which answers a cursor_at with `cursor` and a read with `read`.
func timedNode(t *testing.T, also, cursor string, read []byte, kind byte) string {
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		var c struct {
			Op string `json:"op"`
		}
		_ = json.Unmarshal(body, &c)
		switch c.Op {
		case "nodes":
			nodes := `[{"id":0,"domain":"","addr":""}`
			if also != "" {
				nodes += `,{"id":1,"domain":"","addr":"` + also + `"}`
			}
			return kindControlResp, []byte(`{"op":"nodes","nodes":` + nodes + `],"dedup":[60000,100]}`), true
		case "cursor_at":
			return kindControlResp, []byte(`{"op":"cursor","cursor":` + cursor + `}`), true
		case "read_cursor":
			return kind, read, true
		}
		return kindError, []byte("unexpected " + c.Op), true
	})
	return addr
}

// Why (an earlier change's review): a node whose answer with times does not read (damaged, or times that are
// not one a batch) is passed over for the stream's next node, as one that does not answer is,
// rather than the poll failing on it: the next node's batch is delivered.
func TestAPollPassesOverANodeWhoseTimedAnswerDoesNotRead(t *testing.T) {
	b, err := encodeBatch(logID{"s", "a", 1}, 0, []pending{{time: 1, key: []byte("x"), payload: []byte("p")}}, Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	body := binary.LittleEndian.AppendUint32(nil, 1)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
	good := timedNode(t, "", "[]", append(body, b...), kindTimedBatches)
	torn := timedNode(t, good, "[]", []byte{5, 0, 0, 0}, kindTimedBatches)
	cl, err := Connect([]string{torn, good}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{})
	c.node = 0 // (the torn node first)
	evs, err := c.Poll(context.Background(), 1<<20)
	if err != nil || len(evs) != 1 {
		t.Fatalf("%d events: %v", len(evs), err)
	}
}

// Why: a node back from being down misses the batch sent just after (the others pass it over a
// moment longer) and takes the next: its log's end is past a batch it does not hold, till repair,
// and it reads nothing at the gap. A consumer that starts past events reads its window back from
// the next node, which holds it all: it took the first whose end was far enough, and waited for
// that one's repair.
func TestARebuildReadsBackPastANodeThatMissesABatch(t *testing.T) {
	b, err := encodeBatch(logID{"s", "a", 1}, 0, []pending{{time: 1, key: []byte("x"), payload: []byte("p")}}, Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	none := binary.LittleEndian.AppendUint32(nil, 0)
	body := binary.LittleEndian.AppendUint32(nil, 1)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
	body = append(body, b...)
	node := func(also string, holds bool, reads *int) string {
		addr, _ := frameServer(t, func(_ byte, req []byte) (byte, []byte, bool) {
			var c struct {
				Op     string  `json:"op"`
				TimeMs *uint64 `json:"time_ms"`
				Cursor [][]any `json:"cursor"`
			}
			_ = json.Unmarshal(req, &c)
			switch c.Op {
			case "nodes":
				return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""}` + also + `],"dedup":[60000,100]}`), true
			case "cursor_at":
				if *c.TimeMs == ^uint64(0) {
					return kindControlResp, []byte(`{"op":"cursor","cursor":[["a",1,1]]}`), true
				}
				return kindControlResp, []byte(`{"op":"cursor","cursor":[["a",1,0]]}`), true
			case "read_cursor":
				if len(c.Cursor) == 1 && c.Cursor[0][2].(float64) > 0 {
					if !holds { // (no time said: nothing goes by that node, nothing is counted)
						return kindBatches, nil, true
					}
					return kindTimedBatches, none, true
				}
				*reads++
				if holds {
					return kindTimedBatches, body, true
				}
				return kindTimedBatches, none, true
			}
			return kindError, []byte("unexpected " + c.Op), true
		})
		return addr
	}
	var gapReads, wholeReads int
	whole := node("", true, &wholeReads)
	gap := node(`,{"id":1,"domain":"","addr":"`+whole+`"}`, false, &gapReads)
	cl, err := Connect([]string{gap, whole}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{Log{"a", 1}: 1})
	c.node = 0 // (the node with the gap first)
	evs, err := c.Poll(context.Background(), 1<<20)
	if err != nil || len(evs) != 0 {
		t.Fatalf("%d events: %v", len(evs), err)
	}
	if gapReads != 1 || wholeReads != 1 {
		t.Fatalf("read back %d times from the node with the gap, %d from the whole one", gapReads, wholeReads)
	}
	if c.DedupUntimed() != 0 {
		t.Fatalf("%d untimed", c.DedupUntimed())
	}
	// (the window has the id it read back)
	if c.seen.admit([]byte("x"), 1_000) {
		t.Fatal("a copy of an event it is past")
	}
}

// Why (rule named of crates/models/src/dedup_read.rs): a node lacks the first batch of a window,
// holds the next, and names the gap before it. A rebuild takes one that names none, and the copy
// of the event the first lacks is skipped; it took the first, and delivered it. With no other
// that holds the window, or for a gap that is not of what it read, the first is read all the same.
func TestARebuildTakesANodeThatNamesAGapOnlyAfterTheOthers(t *testing.T) {
	batch := func(w string) []byte {
		b, err := encodeBatch(logID{"s", w, 1}, 0, []pending{{time: 1, key: []byte("x"), payload: []byte("p")}}, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		body := binary.LittleEndian.AppendUint32(nil, 1)
		body = binary.LittleEndian.AppendUint64(body, uint64(time.Now().UnixMilli()))
		return append(binary.LittleEndian.AppendUint32(body, uint32(len(b))), b...)
	}
	// ("a"'s x, which the consumer is past, and "b"'s copy of it, which it is not)
	node := func(start string, others ...string) string {
		also := ""
		for i, a := range others {
			also += fmt.Sprintf(`,{"id":%d,"domain":"","addr":%q}`, i+1, a)
		}
		addr, _ := frameServer(t, func(_ byte, req []byte) (byte, []byte, bool) {
			var c struct {
				Op     string  `json:"op"`
				TimeMs *uint64 `json:"time_ms"`
				Cursor [][]any `json:"cursor"`
			}
			_ = json.Unmarshal(req, &c)
			past := map[any]bool{}
			for _, e := range c.Cursor {
				past[e[0]] = e[2].(float64) > 0
			}
			switch {
			case c.Op == "nodes":
				return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""}` + also + `],"dedup":[60000,100]}`), true
			case c.Op == "cursor_at" && *c.TimeMs == ^uint64(0):
				return kindControlResp, []byte(`{"op":"cursor","cursor":[["a",1,2],["b",1,1]]}`), true
			case c.Op == "cursor_at":
				return kindControlResp, []byte(`{"op":"cursor",` + start + `}`), true
			case !past["a"]:
				return kindTimedBatches, batch("a"), true
			case !past["b"]:
				return kindTimedBatches, batch("b"), true
			}
			return kindTimedBatches, binary.LittleEndian.AppendUint32(nil, 0), true
		})
		return addr
	}
	whole := []string{node(`"cursor":[["a",1,0],["b",1,0]]`)}
	for _, c := range []struct {
		others []string
		gaps   string
		copies int
	}{
		{whole, `["a",1,0]`, 0},
		{nil, `["a",1,0]`, 1},
		{whole, `["a",1,1]`, 1},
		{whole, `["z",1,0]`, 1},
	} {
		addr := node(`"cursor":[["a",1,1],["b",1,0]],"gaps":[`+c.gaps+`]`, c.others...)
		cl, err := Connect(append([]string{addr}, c.others...), "tok")
		if err != nil {
			t.Fatal(err)
		}
		r := cl.ConsumerAt("s", Cursor{Log{"a", 1}: 1})
		r.node = 0 // (the node with the gap first)
		if evs, err := r.Poll(context.Background(), 1<<20); err != nil || len(evs) != c.copies {
			t.Errorf("%+v: %d events: %v", c, len(evs), err)
		}
		cl.Close()
	}
}

// Why (a review of the change that has a node name its gaps): a node that names one is read once
// the others were asked. With a frozen one among them, a caller's deadline under the client's
// timeout ran out there on every poll, and the consumer read nothing for as long. It is read
// first on the next poll.
func TestARebuildWithADeadlineDoesNotWaitForAFrozenNodeOnEveryPoll(t *testing.T) {
	frozen, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		time.Sleep(3 * time.Second)
		return kindError, nil, true
	})
	b, err := encodeBatch(logID{"s", "a", 1}, 1, []pending{{time: 1, key: []byte("y"), payload: []byte("p")}, {time: 1, key: []byte("z"), payload: []byte("p")}}, Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	body := binary.LittleEndian.AppendUint32(nil, 1)
	body = binary.LittleEndian.AppendUint64(body, uint64(time.Now().UnixMilli()))
	body = append(binary.LittleEndian.AppendUint32(body, uint32(len(b))), b...)
	gap, _ := frameServer(t, func(_ byte, req []byte) (byte, []byte, bool) {
		var c struct {
			Op     string  `json:"op"`
			TimeMs *uint64 `json:"time_ms"`
		}
		_ = json.Unmarshal(req, &c)
		switch {
		case c.Op == "nodes":
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""},{"id":1,"domain":"","addr":"` + frozen + `"}],"dedup":[60000,100]}`), true
		case c.Op == "cursor_at" && *c.TimeMs == ^uint64(0):
			return kindControlResp, []byte(`{"op":"cursor","cursor":[["a",1,3]]}`), true
		case c.Op == "cursor_at":
			return kindControlResp, []byte(`{"op":"cursor","cursor":[["a",1,1]],"gaps":[["a",1,0]]}`), true
		}
		return kindTimedBatches, body, true
	})
	cl, err := Connect([]string{gap, frozen}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{Log{"a", 1}: 2})
	c.node = 0
	for i := range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		evs, err := c.Poll(ctx, 1<<20)
		cancel()
		if i == 1 && (err != nil || len(evs) != 1) {
			t.Fatalf("%d events: %v", len(evs), err)
		}
	}
}

// Why (an earlier change's review): a rebuild whose probe of when the node took the batch at its cursor gets
// no time goes by the consumer's clock, counted as a batch without one is.
func TestARebuildThatGetsNoTimeAtItsCursorCountsItUntimed(t *testing.T) {
	n := timedNode(t, "", `[["a",1,1]]`, []byte{5, 0, 0, 0}, kindTimedBatches)
	cl, err := Connect([]string{n}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{Log{"a", 1}: 1})
	if _, err := c.Poll(context.Background(), 1<<20); err == nil {
		t.Fatal("a read whose answer does not read")
	}
	if c.DedupUntimed() != 1 {
		t.Fatalf("%d untimed", c.DedupUntimed())
	}
}

// Why (an earlier change's review; rule window gap): a node's batches past the cursor may be older than ones
// it read back before it, of other logs. A copy within the window of the one held is skipped,
// whichever came first; one a window or more before it is another event.
func TestAnIDAWindowBeforeTheOneHeldIsAnotherEvent(t *testing.T) {
	s := newSeen(60_000, 100)
	if !s.admit([]byte("x"), 200_000) || s.admit([]byte("x"), 150_000) {
		t.Fatal("a copy half a window before")
	}
	if !s.admit([]byte("x"), 100_000) {
		t.Fatal("an event a window and more before")
	}
}

// Why (an earlier change's review): a rebuild reads back, by sequence, what its cursor is past, which in
// another log may be far later than the batch past its cursor that a poll reads next. No id is
// let go by those later times while it reads back.
func TestARebuildLetsNoIDGoByATimePastTheCursors(t *testing.T) {
	s := newSeen(60_000, 100)
	s.hold = 1_000
	s.index([]byte("x"), 1_000)
	s.index([]byte("y"), 600_000)
	s.hold = ^uint64(0)
	if s.admit([]byte("x"), 1_500) {
		t.Fatal("x's copy")
	}
}

// Why (rule known, crates/models/src/dedup_read.rs; the Jepsen suite's dedup under a pause of
// every node): a consumer that no node told its stream's window yet waits for one. Read without
// it, it delivers both copies of an id the log holds twice. The node does not answer where the
// stream is at first (as a frozen one does not), and serves both copies.
func TestAConsumerNoNodeToldItsWindowWaitsRatherThanDeliverBothCopies(t *testing.T) {
	body := binary.LittleEndian.AppendUint32(nil, 2)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	body = binary.LittleEndian.AppendUint64(body, 1_000)
	for _, w := range []string{"a", "b"} {
		b, err := encodeBatch(logID{"s", w, 1}, 0, []pending{{time: 1, key: []byte("x"), payload: []byte(w)}}, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(b)))
		body = append(body, b...)
	}
	asked, served := 0, false
	addr, _ := frameServer(t, func(_ byte, req []byte) (byte, []byte, bool) {
		var c struct {
			Op string `json:"op"`
		}
		_ = json.Unmarshal(req, &c)
		switch c.Op {
		case "nodes":
			if asked++; asked == 1 {
				return kindError, []byte("not now"), true
			}
			return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""}],"dedup":[60000,100]}`), true
		case "read_cursor":
			if served {
				return kindTimedBatches, binary.LittleEndian.AppendUint32(nil, 0), true
			}
			served = true
			return kindTimedBatches, body, true
		}
		return kindError, []byte("unexpected " + c.Op), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	c := cl.ConsumerAt("s", Cursor{})
	n := 0
	for range 3 {
		evs, err := c.Poll(context.Background(), 1<<20)
		if err != nil && !strings.Contains(err.Error(), "waits") {
			t.Fatal(err)
		}
		n += len(evs)
	}
	if n != 1 {
		t.Fatalf("%d events delivered", n)
	}
}
