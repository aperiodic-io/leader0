package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"testing"
)

// missedNode is a node of stream "s" (a window of 60 s) that serves the reads of its logs, each
// one batch an event ([key, payload]), from where retention cut each, and keeps the join of the
// group's commits, as a node does.
type missedNode struct {
	mu   sync.Mutex
	logs map[string][][2]string // by writer, epoch 1
	cut  map[string]uint64
	kept *controlResp
}

func (n *missedNode) serve(t *testing.T, body []byte) (byte, []byte, bool) {
	var c struct {
		control
		TimeMs *uint64 `json:"time_ms"`
	}
	if err := json.Unmarshal(body, &c); err != nil {
		return kindError, []byte(err.Error()), true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	answer := func(v any) (byte, []byte, bool) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Error(err)
		}
		return kindControlResp, b, true
	}
	switch c.Op {
	case "nodes":
		return kindControlResp, []byte(`{"op":"nodes","nodes":[{"id":0,"domain":"","addr":""}],"dedup":[60000,100]}`), true
	case "cursor_at":
		at := wireCursor{}
		for w, evs := range n.logs {
			seq := uint64(len(evs))
			if *c.TimeMs != ^uint64(0) { // (every event is within the window)
				seq = 0
			}
			at = append(at, wireEntry{w, 1, seq})
		}
		return answer(map[string]any{"op": "cursor", "cursor": at})
	case "commit":
		n.kept = newestPosition(slices.DeleteFunc([]placed{{r: orNone(n.kept)}, {r: controlResp{Cursor: c.Cursor,
			Generation: c.Generation, Missed: c.Missed}}}, func(p placed) bool { return p.r.Cursor == nil }))
		return kindControlResp, []byte(`{"op":"committed"}`), true
	case "position":
		if n.kept == nil {
			return kindControlResp, []byte(`{"op":"cursor","cursor":null}`), true
		}
		return answer(map[string]any{"op": "cursor", "cursor": n.kept.Cursor, "generation": n.kept.Generation,
			"missed": n.kept.Missed})
	case "read_cursor":
		var times, batches []byte
		count := uint32(0)
		at := cursorFromWire(*c.Cursor)
		for _, w := range slices.Sorted(func(yield func(string) bool) {
			for w := range n.logs {
				if !yield(w) {
					return
				}
			}
		}) {
			for seq := max(at[Log{w, 1}], n.cut[w]); seq < uint64(len(n.logs[w])); seq++ {
				e := n.logs[w][seq]
				b, err := encodeBatch(logID{"s", w, 1}, seq, []pending{{time: 1, key: []byte(e[0]), payload: []byte(e[1])}}, Uncompressed)
				if err != nil {
					t.Error(err)
				}
				count++
				times = binary.LittleEndian.AppendUint64(times, 1_000)
				batches = append(binary.LittleEndian.AppendUint32(batches, uint32(len(b))), b...)
			}
		}
		return kindTimedBatches, slices.Concat(binary.LittleEndian.AppendUint32(nil, count), times, batches), true
	}
	return kindError, []byte("unexpected " + c.Op), true
}

func orNone(r *controlResp) controlResp {
	if r == nil {
		return controlResp{}
	}
	return *r
}

// Why (rule jumped, crates/models/src/chunked_read.rs, MC_chunked_read_one): a group's position
// says what its reader went on past unread, where retention cut the log, so a consumer that
// starts there takes the rest of what is before it for delivered, and not that. One cursor kept
// by the caller says it by Missed, kept beside it. The node a start reads back from has not cut
// the log, as one behind the others' retention.
func TestAnEventRetentionTookUnreadIsDeliveredFromItsOtherCopyAfterARestart(t *testing.T) {
	for _, kept := range []bool{false, true} {
		n := &missedNode{logs: map[string][][2]string{"a": {{"x", "x"}, {"y", "y"}}}, cut: map[string]uint64{"a": 1}}
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) { return n.serve(t, body) })
		cl, err := Connect([]string{addr}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx := context.Background()
		c, err := cl.Consumer(ctx, "s", "g", Committed(Beginning()))
		if err != nil {
			t.Fatal(err)
		}
		evs, err := c.Poll(ctx, 1<<20)
		if got := payloads(evs); err != nil || !slices.Equal(got, []string{"y"}) {
			t.Fatalf("%v %v", got, err)
		}
		if err := c.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		n.mu.Lock()
		n.logs["b"], n.cut = [][2]string{{"x", "x again"}, {"y", "y again"}}, map[string]uint64{}
		n.mu.Unlock()
		again := cl.ConsumerAt("s", c.Cursor())
		again.SetMissed(c.Missed())
		if !kept {
			if again, err = cl.Consumer(ctx, "s", "g", Committed(Beginning())); err != nil {
				t.Fatal(err)
			}
		}
		evs, err = again.Poll(ctx, 1<<20)
		if got := payloads(evs); err != nil || !slices.Equal(got, []string{"x again"}) {
			t.Fatalf("kept %v: %v %v", kept, got, err)
		}
	}
}

// Why: a position's missed events are read as the Rust SDK and the nodes write them.
func TestMissedGoesOnTheWireAsTheNodesKeepIt(t *testing.T) {
	var r controlResp
	said := `[["w",1,3,[5,7]]]`
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{"op":"cursor","cursor":[["w",1,9]],"missed":%s}`, said)), &r); err != nil {
		t.Fatal(err)
	}
	m := missedFromWire(r.Missed)
	for seq, want := range []bool{true, true, true, false, false, true, false, true, false} {
		if m.says(Log{"w", 1}, uint64(seq)) != want {
			t.Fatalf("event %d", seq)
		}
	}
	if b, err := json.Marshal(m.wire()); err != nil || string(b) != said {
		t.Fatalf("%s %v", b, err)
	}
}

// Why: positions are joined on every node and in every client, in any order: each keeps the
// same, and says at least what was missed (the reference, a set) and, short of missedMax events
// and with no floor, no more. The Rust SDK's cursor::props_missed.
func TestAJoinOfMissedKeepsWhatWasMissedInAnyOrder(t *testing.T) {
	l := Log{"w", 1}
	for run := range 2_000 {
		r := rand.New(rand.NewSource(int64(run)))
		to, few := uint64(r.Intn(40)), r.Intn(2) == 0
		at := Cursor{l: to}
		ref, parts := map[uint64]bool{}, []Missed{}
		for range 1 + r.Intn(3) {
			m := Missed{}
			for range r.Intn(2 + 10*r.Intn(2)) {
				seq := uint64(r.Intn(40))
				if !few && r.Intn(6) == 0 {
					m.add(l, seq)
					for s := range seq {
						ref[s] = true
					}
				} else if !few || len(ref) < missedMax {
					m.add(l, 0, seq)
					ref[seq] = true
				}
			}
			parts = append(parts, m.of(at)) // (as a commit says it)
		}
		joined := func(parts []Missed) Missed {
			var j Missed
			for _, m := range parts {
				j = j.join(m).of(at)
			}
			return j
		}
		got := joined(parts)
		for range 3 {
			r.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
			if again := joined(append(parts, parts[0])); fmt.Sprint(again) != fmt.Sprint(got) {
				t.Fatalf("run %d: %v and %v", run, got, again)
			}
		}
		for s := range uint64(40) {
			if want := ref[s] && s < to; want && !got.says(l, s) || few && !want && got.says(l, s) {
				t.Fatalf("run %d: event %d of %v before %d: %v", run, s, ref, to, got)
			}
		}
		// (none of a log read for good: no start reads it back)
		if len(got[l].Seqs) > missedMax || len(got.of(Cursor{l: folded})) > 0 {
			t.Fatalf("run %d: %v", run, got)
		}
	}
}

// Why: a rewind takes the group back to where it still has to have what it missed; a higher
// generation's position is taken whole, with what it says was missed and nothing of the other's.
func TestARewindKeepsWhatWasMissedBefore(t *testing.T) {
	n := &missedNode{}
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) { return n.serve(t, body) })
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, l := context.Background(), Log{"w", 1}
	if err := cl.commit(ctx, 0, "s", "g", Cursor{l: 9}, Missed{l: {Seqs: []uint64{2, 7}}}, 0); err != nil {
		t.Fatal(err)
	}
	if err := cl.Rewind(ctx, "s", "g", Cursor{l: 5}); err != nil {
		t.Fatal(err)
	}
	want := `[["w",1,0,[2]]]`
	g, missed, err := cl.generation(ctx, "s", "g")
	if b, _ := json.Marshal(missed.wire()); err != nil || g != 1 || string(b) != want {
		t.Fatalf("generation %d: %s %v", g, b, err)
	}
	late := wireMissed{{l, MissedLog{4, nil}}}
	old := placed{r: controlResp{Cursor: &wireCursor{{"w", 1, 9}}, Missed: late}}
	for _, answers := range [][]placed{{{r: *n.kept}, old}, {old, {r: *n.kept}}} {
		if b, _ := json.Marshal(newestPosition(answers).Missed); string(b) != want {
			t.Fatalf("beside a position of the generation before: %s", b)
		}
	}
}
