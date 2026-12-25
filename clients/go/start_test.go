package leader0

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

// Why (crates/models/src/start_time.rs, MC_start_one_node): a node that holds nothing of the
// stream, or not its last batches, answers a time with less than the others, and a reader that
// asked it alone read events logged before that time. Enough of the stream's nodes are asked and
// the furthest taken, wherever the node behind is, for the stream's end too; with too few that
// answer, opening fails rather than starting anywhere.
func TestAReaderStartsPastWhatANodeBehindMissed(t *testing.T) {
	const held = `{"op":"cursor","cursor":[["a",1,7],["b",1,3]]}`
	leave := 0 // (how many of the nodes the client is not given)
	unsaid := false
	var listed []string
	open := func(answers ...string) ([]Cursor, error) {
		var mu sync.Mutex // (the nodes list one another, and answer as they start)
		var addrs []string
		for i, a := range answers {
			addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
				var c control
				_ = json.Unmarshal(body, &c)
				switch {
				case c.Op == "nodes" && !unsaid:
					mu.Lock()
					defer mu.Unlock()
					var ms []string
					for id, m := range addrs {
						ms = append(ms, fmt.Sprintf(`{"id":%d,"domain":"d%d","addr":"%s"}`, id, id, m))
					}
					return kindControlResp, []byte(`{"op":"nodes","nodes":[` + strings.Join(ms, ",") + `]}`), true
				case c.Op == "cursor_at" && a != "":
					return kindControlResp, []byte(a), true
				}
				return kindError, fmt.Appendf(nil, "node %d: no", i), true
			})
			mu.Lock()
			addrs = append(addrs, addr)
			mu.Unlock()
		}
		listed = slices.Clone(addrs)
		cl, err := Connect(addrs[:len(addrs)-leave], "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		var got []Cursor
		for _, s := range []Start{AtTime(5), End()} {
			r, err := cl.Consumer(context.Background(), "s", "g", s)
			if err != nil {
				return nil, err
			}
			got = append(got, r.Cursor())
		}
		return got, nil
	}
	want := Cursor{Log{"a", 1}: 7, Log{"b", 1}: 3}
	for _, behind := range []string{
		`{"op":"cursor","cursor":[]}`, `{"op":"cursor","cursor":[["a",1,2]]}`, "",
		// (one that lacks what others logged since, and one whose retention took it)
		`{"op":"cursor","cursor":[["a",1,9],["b",1,3]],"gaps":[["a",1,7]]}`,
		`{"op":"cursor","cursor":[["a",1,9],["b",1,3]],"taken":[["a",1,9]]}`,
	} {
		for i := range 3 {
			answers := []string{held, held, held}
			answers[i] = behind
			got, err := open(answers...)
			if err != nil || !reflect.DeepEqual(got, []Cursor{want, want}) {
				t.Fatalf("node %d answers %q: %v, %v", i, behind, got, err)
			}
		}
	}
	if got, err := open(held, "", ""); err == nil {
		t.Fatalf("one node of three answered: %v", got)
	}
	// (a client given two of the stream's three nodes asks both)
	leave = 1
	for _, answers := range [][]string{{held, `{"op":"cursor","cursor":[]}`, held}, {`{"op":"cursor","cursor":[]}`, held, held}} {
		if got, err := open(answers...); err != nil || !reflect.DeepEqual(got, []Cursor{want, want}) {
			t.Fatalf("given two of three nodes: %v, %v", got, err)
		}
	}
	if got, err := open(held, "", held); err == nil {
		t.Fatalf("one of the two given answered: %v", got)
	}
	// (one address of three is not enough of them, however well it answers)
	leave = 2
	if got, err := open(held, held, held); err == nil || !strings.Contains(err.Error(), "given the addresses of 1") {
		t.Fatalf("given one of three nodes: %v, %v", got, err)
	}
	// (and it says how the others are named, to be spelled so)
	if _, err := open(held, held, held); !strings.Contains(err.Error(), "as the nodes name themselves: "+strings.Join(listed, ", ")) {
		t.Fatalf("the names are not told: %v (%v)", err, listed)
	}
	// (no node says where the stream is: an error, not a guess)
	leave, unsaid = 0, true
	if got, err := open(held, held, held); err == nil || !strings.Contains(err.Error(), "where a reader of s starts") {
		t.Fatalf("no node said: %v, %v", got, err)
	}
}

// Why (SkipsNone and StartsAtTime of crates/models/src/start_time.rs, at the code): whatever two
// of three nodes hold of a log, and whenever they logged it, a start skips no event on two nodes
// (acknowledged) that may have been sent since (no node logged it, or a later one of its writer's,
// before that time) and that retention did not take on one of the two, and reads none older that
// two logged before it, if both nodes asked took theirs in order and hold the last. And (rule held) a gap that every node names,
// which retention made and nothing fills, is not where a reader starts.
func TestAStartSkipsNothingLoggedSinceAndReadsNothingOlder(t *testing.T) {
	const lacks, before, after, gone, n = 0, 1, 2, 3, 5
	l := Log{"w", 1}
	answer := func(node [n]int) startAnswer {
		a := startAnswer{Cursor{}, Cursor{}, Cursor{}}
		at := 0
		for i, c := range node {
			if c != lacks {
				at = i + 1
			}
		}
		for i := n - 1; i >= 0; i-- {
			if node[i] == after {
				at = i
			}
		}
		if node == [n]int{} {
			return a
		}
		a.at[l] = uint64(at)
		// (the first it lacks, if it lacks the one just before its position)
		to := at
		for i := at - 1; i >= 0 && node[at-1] == lacks; i-- {
			if node[i] == lacks {
				a.gaps[l], to = uint64(i), i
			}
		}
		if to > 0 && node[to-1] == gone {
			a.taken[l] = uint64(to)
		}
		return a
	}
	rng := rand.New(rand.NewSource(1))
	for range 20_000 {
		var nodes [3][n]int
		for i := range nodes {
			for j := range nodes[i] {
				nodes[i][j] = rng.Intn(3)
			}
			// (retention took what it held of its first few)
			for j := range rng.Intn(n + 1) {
				if nodes[i][j] != lacks {
					nodes[i][j] = gone
				}
			}
		}
		x, y := answer(nodes[0]), answer(nodes[1])
		start := startAt([]startAnswer{x, y})
		if back := startAt([]startAnswer{y, x}); !reflect.DeepEqual(start, back) {
			t.Fatalf("%v: %v and %v by the order", nodes, start, back)
		}
		inOrder := true
		for _, node := range nodes[:2] {
			had, last := true, before
			for _, c := range node {
				held := c == before || c == gone
				inOrder = inOrder && (had || !held)
				if had = had && held; had {
					last = c
				}
			}
			inOrder = inOrder && last == before // (and it holds the last still)
		}
		sentBefore := 0 // (how many at least)
		for i := range n {
			for _, node := range nodes {
				if node[i] == before {
					sentBefore = i + 1
				}
			}
		}
		for i := range n {
			var on [4]int
			for _, node := range nodes {
				on[node[i]]++
			}
			switch skipped := uint64(i) < start[l]; {
			// (nor one that a node asked took, and the other does not hold)
			case skipped && 3-on[lacks] >= 2 && i >= sentBefore &&
				(nodes[0][i]%3 != 0 || nodes[1][i]%3 != 0 || nodes[0][i] != gone && nodes[1][i] != gone):
				t.Fatalf("%v: %d skipped, from %v", nodes, i, start)
			case !skipped && on[before] >= 2 && inOrder:
				t.Fatalf("%v: %d is older, from %v", nodes, i, start)
			}
		}
	}
	young := func(at uint64) startAnswer { return startAnswer{Cursor{l: at}, Cursor{l: 0}, nil} }
	if got := startAt([]startAnswer{young(50), young(60)}); got[l] != 50 {
		t.Fatalf("a reader waits at %v", got)
	}
}
