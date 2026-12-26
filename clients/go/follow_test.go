package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Why: which moves are safe is the Follow model's to say (crates/models/src/follow.rs), and every
// SDK takes the same steps: whom it asks and when, and when it moves, on the shared runs of
// clients/conformance/follow.json.
func TestModelAskingTakesTheStepsEverySDKTakes(t *testing.T) {
	b, err := os.ReadFile("../conformance/follow.json")
	if err != nil {
		t.Fatal(err)
	}
	var runs []struct {
		Name  string
		Nodes int
		Home  int
		Steps []struct {
			At         int64
			Late       *int64 // a round begins, the oldest append late since then
			Said       []any  // [node], [node, null], or [node, leader or null, term]
			Ask        []int
			To         *int
			Wake       *int64
			Leaderless bool
		}
	}
	if err := json.Unmarshal(b, &runs); err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		a := newAsking(r.Nodes, r.Home)
		for k, s := range r.Steps {
			at := fmt.Sprintf("%s, step %d", r.Name, k)
			if s.Late != nil {
				if ask := a.next(s.At, *s.Late); !slices.Equal(ask, s.Ask) {
					t.Fatalf("%s: asks %v, want %v", at, ask, s.Ask)
				}
			}
			if len(s.Said) > 0 {
				said := said{leader: saysNo}
				if len(s.Said) == 3 {
					said.leader, said.term = nobody, uint64(s.Said[2].(float64))
					if l, ok := s.Said[1].(float64); ok {
						said.leader = int(l)
					}
				}
				a.said(int(s.Said[0].(float64)), len(s.Said) > 1, said)
			}
			want := -1
			if s.To != nil {
				want = *s.To
			}
			if to := a.to(s.At); to != want {
				t.Fatalf("%s: moves to %d, want %d", at, to, want)
			}
			if s.Wake != nil && a.wake(s.At) != *s.Wake {
				t.Fatalf("%s: wakes at %d, want %d", at, a.wake(s.At), *s.Wake)
			}
			if a.leaderless() != s.Leaderless {
				t.Fatalf("%s: leaderless %v", at, a.leaderless())
			}
		}
	}
}

// Why: the model's rules, for any answers in any order: a home that answered in time that it
// follows a leader as new is never left (Once), a move is to a leader another node named in this
// round, not the home, and the rounds come no faster than againMs and no slower than seldomMs.
func TestPropsAskingKeepsTheModelsRules(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 21))
	for range 5000 {
		n := 2 + r.IntN(4)
		home := r.IntN(n)
		a := newAsking(n, home)
		now, late := int64(0), int64(0)
		others := map[int]bool{}
		for range 30 {
			ask := a.next(now, late)
			if gap := a.round - now; gap < againMs || gap > seldomMs || now-late < oftenMs && gap != againMs {
				t.Fatalf("a round of %d ms at %d", gap, now)
			}
			others[ask[len(ask)-1]] = true
			if ask[len(ask)-1] == home || len(ask) > 2 {
				t.Fatalf("asks %v, home %d", ask, home)
			}
			homeOut := a.out
			named := map[int]uint64{}
			for now < a.round {
				if r.IntN(2) == 0 {
					i, ok := ask[r.IntN(len(ask))], r.IntN(4) > 0
					s := said{leader: r.IntN(n+2) - 2, term: uint64(r.IntN(3))}
					if i != home || homeOut {
						a.said(i, ok, s)
						if i == home {
							homeOut = false
						} else if ok && s.leader >= 0 {
							named[s.leader] = max(named[s.leader], s.term)
						}
					}
				}
				if to := a.to(now); to >= 0 {
					term, ok := named[to]
					if to == home || !ok {
						t.Fatalf("moves to %d: named %v", to, named)
					}
					if a.asked < 0 && a.at.leader >= 0 && a.at.term >= term {
						t.Fatalf("leaves a home that follows %v for one of term %d", a.at, term)
					}
					if a.asked >= 0 && now < a.asked+answersMs {
						t.Fatal("leaves a home that has time to answer")
					}
				}
				w := a.wake(now)
				if w <= now || w > a.round {
					t.Fatalf("wakes at %d of a round to %d, at %d", w, a.round, now)
				}
				now = min(w, now+int64(1+r.IntN(20)))
			}
		}
		if len(others) != n-1 {
			t.Fatalf("asked %d of %d others", len(others), n-1)
		}
	}
}

// Why: an append on its way to two nodes has one outcome: stored if either says so, refused only
// if no attempt may have stored it, and told once (client/MC_hedge).
func TestPropsAnAppendOnItsWayToTwoNodesHasOneOutcome(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 8))
	ack := func(status byte) answer {
		return answer{f: frame{kindAck, []byte{status, 1, 0, 0, 0, 0, 0, 0, 0, 0}}}
	}
	for range 2000 {
		var told []answer
		o := &outgoing{answer: func(a answer) { told = append(told, a) }}
		o.sent(0)
		o.sent(1)
		if o.sent(1) {
			t.Fatal("sent twice to a node")
		}
		stored, unknown, refused := false, false, false
		for _, i := range r.Perm(2) {
			was := len(told)
			switch r.IntN(4) {
			case 0:
				o.take(i, ack(0))
				stored = stored || was == 0
			case 1:
				o.take(i, ack(2))
				refused = refused || was == 0
			case 2:
				o.take(i, ack(3))
				unknown = unknown || was == 0
			case 3:
				o.take(i, answer{err: errNoAnswer})
				unknown = unknown || was == 0
			}
		}
		if len(told) != 1 {
			t.Fatalf("told %d times", len(told))
		}
		tr := tries{attempt: 1}
		done, err := tr.settle(told[0])
		switch {
		case stored:
			if !done || err != nil {
				t.Fatalf("stored, told %v %v", done, err)
			}
		case refused && !unknown:
			if !done || tr.unknown {
				t.Fatalf("refused, told %v %v", done, err)
			}
		case !tr.unknown:
			t.Fatalf("an attempt may have stored it, told %v %v", done, err)
		}
	}
}

// Why: whatever a node answers, the client reads whom it follows as a node it has, nobody, or
// nothing.
func TestPropsWhomANodeFollowsIsReadAsANodeOfTheClients(t *testing.T) {
	cl := &Client{addrs: []string{"tcp://a:1", "tcp://b:1"}}
	for body, want := range map[string]said{
		`{"op":"nodes","nodes":[{"id":7,"addr":""},{"id":8,"addr":"tcp://b:1"}]}`:                                 {leader: saysNo},
		`{"op":"nodes","nodes":[{"id":7,"addr":""},{"id":8,"addr":"tcp://b:1"}],"follows":{"leader":8,"term":3}}`: {1, 3},
		`{"op":"nodes","nodes":[{"id":7,"addr":""},{"id":8,"addr":"tcp://b:1"}],"follows":{"leader":7,"term":4}}`: {0, 4},
		`{"op":"nodes","nodes":[{"id":7,"addr":""},{"id":8,"addr":"tcp://c:1"}],"follows":{"leader":8,"term":3}}`: {nobody, 3},
		`{"op":"nodes","nodes":[{"id":7,"addr":""}],"follows":{"leader":9,"term":3}}`:                             {nobody, 3},
		`{"op":"nodes","nodes":[{"id":7,"addr":""}],"follows":{"leader":null,"term":18446744073709551615}}`:       {nobody, 1<<64 - 1},
	} {
		var r controlResp
		if err := json.Unmarshal([]byte(body), &r); err != nil {
			t.Fatal(err)
		}
		if got := cl.follows(0, r); got != want {
			t.Fatalf("%s: %v, want %v", body, got, want)
		}
	}
	for _, body := range [][]byte{nil, {2}, encodeAppend(2, []byte("PCB4")), encodeAppend(2, []byte("PCB4\xff\xff"))} {
		if s := streamOf(body); s != "" {
			t.Fatalf("%x is of stream %q", body, s)
		}
	}
	b, err := encodeBatch(logID{"a/b", "w", 1}, 0, []pending{{payload: []byte("x")}}, Uncompressed)
	if err != nil || streamOf(encodeAppend(2, b)) != "a/b" {
		t.Fatalf("%v: stream %q", err, streamOf(encodeAppend(2, b)))
	}
}

// electing is nodes that say whom they follow: follows[i] is node i's answer (nil: it leaves the
// field out), frozen[i] whether it answers nothing, not even a question.
type electing struct {
	mu      sync.Mutex
	addrs   []string
	follows []*said
	frozen  []bool
	slow    []bool // answers its questions, and no append
	asked   []int
	appends [][]string
}

func newElecting(t *testing.T, n int) *electing {
	e := &electing{follows: make([]*said, n), frozen: make([]bool, n), slow: make([]bool, n), asked: make([]int, n), appends: make([][]string, n)}
	for i := range n {
		addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) { return e.answer(i, kind, body) })
		e.addrs = append(e.addrs, addr)
	}
	return e
}

func (e *electing) answer(i int, kind byte, body []byte) (byte, []byte, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if kind == kindControl {
		e.asked[i]++
		if e.frozen[i] {
			return 0, nil, false
		}
		r := map[string]any{"op": "nodes"}
		var nodes []map[string]any
		for k, a := range e.addrs {
			if k == i {
				a = ""
			}
			nodes = append(nodes, map[string]any{"id": 10 + k, "domain": "", "addr": a})
		}
		r["nodes"] = nodes
		if f := e.follows[i]; f != nil {
			r["follows"] = map[string]any{"leader": nil, "term": f.term}
			if f.leader >= 0 {
				r["follows"] = map[string]any{"leader": 10 + f.leader, "term": f.term}
			}
		}
		b, _ := json.Marshal(r)
		return kindControlResp, b, true
	}
	parts := [][]byte{body}
	if kind == kindAppendMany {
		parts = nil
		for len(body) > 0 {
			n := binary.LittleEndian.Uint32(body)
			parts, body = append(parts, body[4:4+n]), body[4+n:]
		}
	}
	var acks []byte
	for _, p := range parts {
		e.appends[i] = append(e.appends[i], string(p))
		acks = append(acks, ackOK...)
	}
	return kindAck, acks, !e.frozen[i] && !e.slow[i]
}

func (e *electing) set(f func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	f()
}

func (e *electing) client(t *testing.T, window int) *Client {
	cl, err := Connect(e.addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	cl.AppendWindow = window
	for i := range e.addrs { // (a connection to each, as a client that has run a while has)
		if err := cl.append(context.Background(), i, []byte("warm"), 1); err != nil {
			t.Fatal(err)
		}
	}
	e.set(func() { e.appends = make([][]string, len(e.addrs)) })
	return cl
}

// Why: a home that freezes used to hold every append of every writer for the client's timeout,
// though another node leads by then. They move together, in their order, the same bytes, with a
// question or two to each node, not one an append, and those after go to the new home at once.
func TestModelWhatAFrozenHomeLeftUnansweredMovesInItsOrder(t *testing.T) {
	for _, window := range []int{0, 1, 8} {
		e := newElecting(t, 3)
		for i := range e.follows {
			e.follows[i] = &said{0, 1}
		}
		cl := e.client(t, window)
		e.set(func() { e.frozen[0], e.follows[1], e.follows[2] = true, &said{1, 2}, &said{1, 2} })
		var g gate
		ch := make(chan error, 41)
		var want []string
		send := func(b string) {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.send(cl, 0, 1, []byte(b), ch)
		}
		began := time.Now()
		for k := range 40 {
			b := fmt.Sprintf("batch %02d", k)
			want = append(want, "\x01"+b)
			send(b)
		}
		for range 40 {
			if err := <-ch; err != nil {
				t.Fatal(err)
			}
		}
		if took := time.Since(began); took > time.Second {
			t.Fatalf("window %d: acknowledged after %v", window, took)
		}
		began = time.Now()
		send("after")
		if err := <-ch; err != nil || time.Since(began) > 45*time.Millisecond {
			t.Fatalf("the append after the move: %v in %v", err, time.Since(began))
		}
		e.set(func() {
			got := e.appends[1]
			if window == 0 { // (each on its own goroutine: sent in no order, as before)
				got = slices.Clone(got)
				slices.Sort(got)
				got = append(got[1:], got[0]) // ("after" sorts first)
			}
			if !slices.Equal(got, append(want, "\x01after")) {
				t.Errorf("window %d: the leader got %q", window, got)
			}
			if len(e.appends[2]) > 0 || e.asked[0] > 3 || e.asked[1]+e.asked[2] > 3 {
				t.Errorf("window %d: %d appends at the third node, asked %v", window, len(e.appends[2]), e.asked)
			}
		})
	}
}

// Why: a slow leader still answers whom it follows: its appends are not sent twice, or a cluster
// under load would be given more of it.
func TestModelASlowLeaderThatAnswersKeepsItsAppends(t *testing.T) {
	e := newElecting(t, 3)
	for i := range e.follows {
		e.follows[i] = &said{0, 1}
	}
	cl := e.client(t, 8)
	cl.RPCTimeout = 400 * time.Millisecond
	e.set(func() { e.slow[0] = true })
	done := make(chan error, 1)
	go func() { done <- cl.append(context.Background(), 0, []byte("one"), 1) }()
	time.Sleep(300 * time.Millisecond)
	e.set(func() {
		if len(e.appends[0]) != 1 || len(e.appends[1])+len(e.appends[2]) != 0 {
			t.Errorf("sent %q", e.appends)
		}
		if e.asked[0] < 2 || e.asked[1] == 0 || e.asked[2] == 0 {
			t.Errorf("asked %v", e.asked)
		}
	})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Why: a cluster whose nodes name no leader is used as before: no append moves, however long its
// node is silent, and it is asked once, not all along.
func TestModelAClusterThatNamesNoLeaderIsAskedOnceAndItsAppendsStay(t *testing.T) {
	e := newElecting(t, 3)
	cl := e.client(t, 8)
	cl.RPCTimeout = 400 * time.Millisecond
	e.set(func() { e.frozen[0] = true })
	began := time.Now()
	if err := cl.append(context.Background(), 0, []byte("one"), 1); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took < 400*time.Millisecond {
		t.Fatalf("moved after %v", took)
	}
	e.set(func() {
		if e.asked[0] != 1 || e.asked[1]+e.asked[2] != 1 {
			t.Errorf("asked %v", e.asked)
		}
	})
}

// Why: a node the client left is no home until it has said something since (rule heard): one
// behind names it still, and would send every append back to a frozen node.
func TestModelANodeLeftSilentIsNoHomeUntilItSpeaks(t *testing.T) {
	e := newElecting(t, 3)
	for i := range e.follows {
		e.follows[i] = &said{0, 1}
	}
	cl := e.client(t, 8)
	e.set(func() { e.frozen[0], e.follows[1], e.follows[2] = true, &said{1, 2}, &said{1, 2} })
	if err := cl.append(context.Background(), 0, []byte("one"), 1); err != nil || cl.from(0) != 1 {
		t.Fatalf("%v, home %d", err, cl.from(0))
	}
	c0, c1 := cl.links[0].open(), cl.links[1].open()
	hold := func() { // an append unanswered at node 1, for a move to be of
		c1.qmu.Lock()
		o := &outgoing{body: []byte("two"), answer: func(answer) {}}
		o.sent(1)
		c1.frames[1<<40] = []*outgoing{o}
		c1.qmu.Unlock()
	}
	hold()
	if c0 == nil || cl.moveTo(1, c1, 0) || cl.from(0) != 1 {
		t.Fatalf("moved back to the silent node (%v)", c0)
	}
	// (and an append sent it all the same goes where the others went)
	ch := make(chan answer, 1)
	cl.queue(0, c0, &outgoing{body: []byte("three"), answer: func(a answer) { ch <- a }})
	if a := <-ch; a.err != nil {
		t.Fatal(a.err)
	}
	c0.heard.Add(1)
	if !cl.moveTo(1, c1, 0) || cl.from(0) != 0 || cl.from(1) != 0 {
		t.Fatalf("not moved to the node that spoke: %d %d", cl.from(0), cl.from(1))
	}
}

// Why: under load and moves back and forth every append is told its outcome once, and nothing
// deadlocks or races (go test -race).
func TestModelAppendsAreToldOnceWhileTheLeaderMoves(t *testing.T) {
	e := newElecting(t, 3)
	for i := range e.follows {
		e.follows[i] = &said{0, 1}
	}
	cl := e.client(t, 2)
	cl.RPCTimeout = 300 * time.Millisecond
	stop := make(chan struct{})
	var wg, movers sync.WaitGroup
	movers.Go(func() {
		for term := uint64(2); ; term++ {
			select {
			case <-stop:
				return
			case <-time.After(150 * time.Millisecond):
			}
			e.set(func() {
				leader := int(term % 3)
				for i := range e.follows {
					e.frozen[i] = i == (leader+2)%3 // (the leader before)
					e.follows[i] = &said{leader, term}
				}
			})
		}
	})
	var told atomic.Int32
	for w := range 8 {
		wg.Go(func() {
			for k := range 200 {
				if err := cl.append(context.Background(), w, fmt.Appendf(nil, "%d %d", w, k), 1); err != nil {
					t.Error(err)
				}
				told.Add(1)
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	close(stop)
	movers.Wait()
	if told.Load() != 1600 {
		t.Fatalf("%d told", told.Load())
	}
}
