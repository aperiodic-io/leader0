package leader0

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Why: an append that another node took was not stored by the home, and every SDK counts so, on
// the shared runs: counted as the home's, appends that other nodes took never waited lateAfter,
// and a frozen home was never left.
func TestModelStoresCountTheHomesOwnAsEverySDKDoes(t *testing.T) {
	b, err := os.ReadFile("../conformance/follow.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Late []struct {
			Name  string
			Steps []struct {
				At     int64
				Stored []json.RawMessage
				Does   string
				Waits  *int64
				From   *int64
			}
		}
	}
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Late) == 0 {
		t.Fatal("no runs")
	}
	ms := func(t int64) time.Time { return time.UnixMilli(t) }
	for _, run := range file.Late {
		var s stores
		for _, step := range run.Steps {
			if step.Stored != nil {
				var since int64
				var by string
				if json.Unmarshal(step.Stored[0], &since) != nil || json.Unmarshal(step.Stored[1], &by) != nil {
					t.Fatalf("%s: %s", run.Name, step.Stored)
				}
				s.store(by == "home", ms(since), ms(step.At))
			}
			switch step.Does {
			case "begins":
				s.begins(ms(step.At))
			case "moves":
				s.moved()
			case "":
			default:
				t.Fatalf("%s: does %s", run.Name, step.Does)
			}
			if step.Waits == nil {
				continue // (null: none waits, which a gate does not ask of its stores)
			}
			if step.From == nil {
				t.Fatalf("%s, at %d: none from, though one waits", run.Name, step.At)
			}
			if got := s.from(ms(*step.Waits)); !got.Equal(ms(*step.From)) {
				t.Fatalf("%s, at %d: from %d, want %d", run.Name, step.At, got.UnixMilli(), *step.From)
			}
		}
	}
}

// storedNow is when g's home last stored an append, and since when those another node took waited.
func (g *gate) storedNow() stores {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stored
}

// Why: an append that another node took is not the home's, nor one that the home answered without
// an outcome and that went on alone, and one the home stores is: counted as the home's, appends at
// a home whose every append went elsewhere were never late, and it was never left.
func TestModelOnlyTheHomesOwnAttemptIsItsStore(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	k.say(0, 3)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil || len(k.nodes[1].got()) != 1 {
		t.Fatalf("%v, node 1 got %v", r.err, k.nodes[1].got())
	}
	if s := g.storedNow(); !s.home.IsZero() || s.elsewhere.IsZero() {
		t.Fatalf("stored %+v: by the home", s)
	}
	k.say(0, 0)
	if r := <-sends(t, cl, g, 0, 0, 1); r.err != nil {
		t.Fatal(r.err)
	}
	if s := g.storedNow(); s.home.IsZero() || !s.elsewhere.IsZero() {
		t.Fatalf("stored %+v: not by the home", s)
	}
	// (one that goes on alone, round the nodes and back to the home, is the home's)
	k = newFollowers(t, 3)
	cl, g = k.connect(), &gate{}
	k.nodes[0].set(func(f *follower) { f.says, f.saysOnce = 3, true })
	k.nodes[1].kill()
	k.nodes[2].kill()
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil || len(k.nodes[0].got()) != 2 {
		t.Fatalf("%v, node 0 got %v", r.err, k.nodes[0].got())
	}
	if s := g.storedNow(); s.home.IsZero() {
		t.Fatalf("stored %+v: not by the home", s)
	}
}

// Why: an ack of the home left, after the move, is not the new home's, and the new home's own
// ack of the same append, after it, is: counted the other way round, a new home that works would
// be late, and one that does not would not.
func TestModelTheHomeLeftAcksForAnotherNodeAndTheNewHomeAfterItForItself(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.slow(1, 300*time.Millisecond)
	k.elect(1, 2, 1, 2)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not moved", func() bool { return len(k.nodes[1].got()) == 1 })
	k.unfreeze(0)
	if r := <-one; r.err != nil {
		t.Fatal(r.err)
	}
	if s := g.storedNow(); !s.home.IsZero() {
		t.Fatalf("stored %+v: by the home", s)
	}
	eventually(t, "the new home's ack not counted", func() bool { return !g.storedNow().home.IsZero() })
}

// Why: an ack that the home left sends late, of an append the new home stored already, is not the
// new home's: counted as its own, a new home whose appends go elsewhere would never be late.
func TestModelALateAckOfTheHomeLeftIsNotTheNewHomesOwn(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	was := g.storedNow()
	if was.home.IsZero() || len(k.nodes[1].got()) != 1 {
		t.Fatalf("stored %+v: not by the new home", was)
	}
	k.unfreeze(0)
	eventually(t, "the home left stored nothing", func() bool { return len(k.nodes[0].got()) == 1 })
	for end := time.Now().Add(100 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if s := g.storedNow(); !s.home.Equal(was.home) {
			t.Fatalf("stored %+v, was %+v: the late ack counted as the new home's", s, was)
		}
	}
}

// Why: where no node names a leader, the node an append is sent to first is its home, and what
// that node stores is the home's: counted as another node's, its appends were late at once.
func TestModelAHomeWhereNoneLeadsStoresItsOwn(t *testing.T) {
	k := newFollowers(t, 2)
	for _, f := range k.nodes {
		f.set(func(f *follower) { f.follows = nil })
	}
	cl, g := k.connect(), &gate{}
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil || cl.leads() {
		t.Fatalf("%v, leads %v", r.err, cl.leads())
	}
	if s := g.storedNow(); s.home.IsZero() {
		t.Fatalf("stored %+v: not by the home", s)
	}
}

// Why: what another node took before the home moved says nothing of the new home, nor one long
// before an append that begins with none waiting: kept, those appends were late at once.
func TestModelAMoveOrAPauseForgetsWhatAnotherNodeTook(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	k.say(0, 3)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	k.say(0, 0)
	time.Sleep(lateAfter)
	k.slow(0, time.Minute)
	sends(t, cl, g, 0, 0, 1)
	if s := g.storedNow(); !s.elsewhere.IsZero() {
		t.Fatalf("stored %+v after a pause", s)
	}
	g.mu.Lock()
	g.stored.store(false, time.Now(), time.Now())
	g.move(1)
	s := g.stored
	g.mu.Unlock()
	if !s.elsewhere.IsZero() {
		t.Fatalf("stored %+v after a move", s)
	}
}

// Why (R21, rule 6): a home that stored one of its own appends since it became the home stays when
// an answer that names a leader lists another first; any other gives way. A home that fails is left
// all the same, and the next starts with none of its own stored. The runs every SDK takes (`first`).
func TestModelAListedNodeTakesAHomeThatStoredNoneOfItsOwnAsEverySDKDoes(t *testing.T) {
	b, err := os.ReadFile("../conformance/follow.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		First []struct {
			Name        string
			Nodes, Home int
			Steps       []struct {
				Stored string
				Fails  bool
				Listed *int
				To     *int
			}
		}
	}
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.First) == 0 {
		t.Fatal("no runs")
	}
	k := newFollowers(t, 3)
	cl := k.connect()
	cl.follow.heard(true)
	for _, run := range file.First {
		g := &gate{}
		g.mu.Lock()
		g.move(run.Home)
		g.turn = run.Home
		for _, s := range run.Steps {
			now := time.Now()
			if s.Stored != "" {
				g.took(s.Stored == "home", now, now)
			}
			if s.Fails {
				g.next(cl)
			}
			if s.Listed != nil {
				g.start(cl, *s.Listed)
			}
			if s.To != nil && g.at != *s.To {
				t.Errorf("%s: home %d, not %d", run.Name, g.at, *s.To)
			}
		}
		g.forget()
		g.mu.Unlock()
	}
}

// Why: which moves are safe is the Follow model's to say (crates/models/src/follow.rs), and every
// SDK takes the same steps: whom it asks and where its appends go, on the shared runs.
func TestModelAskingTakesTheStepsEverySDKTakes(t *testing.T) {
	b, err := os.ReadFile("../conformance/follow.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Runs []struct {
			Name        string
			Nodes, Home int
			Since       int64
			Steps       []struct {
				At   int64
				Ask  *int
				Said []*int64
				To   json.RawMessage
			}
		}
	}
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Runs) == 0 {
		t.Fatal("no runs")
	}
	for _, run := range file.Runs {
		a := newAsking(run.Home)
		for _, s := range run.Steps {
			if s.Ask != nil {
				if other := a.ask(s.At, run.Nodes); other != *s.Ask {
					t.Fatalf("%s, at %d: asks %d, want %d", run.Name, s.At, other, *s.Ask)
				}
			}
			if s.Said != nil {
				var its *said
				if len(s.Said) == 4 {
					its = &said{nobody, uint64(*s.Said[3])}
					if l := s.Said[2]; l != nil {
						its.leader = int(*l)
					}
				}
				a.said(int(*s.Said[0]), *s.Said[1], s.At, its)
			}
			// (absent: not looked at; null: they stay)
			if s.To == nil {
				continue
			}
			want := nobody
			if string(s.To) != "null" {
				if err := json.Unmarshal(s.To, &want); err != nil {
					t.Fatal(err)
				}
			}
			if to := a.to(s.At, run.Since); to != want {
				t.Fatalf("%s, at %d: goes to %d, want %d", run.Name, s.At, to, want)
			}
		}
	}
}

// Why: any answers in any order: asking decides as the rules read, over all that was said.
func TestPropsAskingDecidesAsTheRulesRead(t *testing.T) {
	type heard struct {
		i         int
		asked, at int64
		s         *said
	}
	r := rand.New(rand.NewPCG(3, 21))
	moves := 0
	for range 20_000 {
		n := 2 + r.IntN(3)
		home, since := r.IntN(n), r.Int64N(150)
		a := newAsking(home)
		now := int64(0)
		var asks []int64
		var all []heard
		for range 1 + r.IntN(40) {
			now += r.Int64N(30)
			if r.IntN(2) == 0 {
				var turn []int // (the others in turn, the home left out)
				for k := 1; k < n; k++ {
					turn = append(turn, (home+k)%n)
				}
				if other := a.ask(now, n); other != turn[len(asks)%(n-1)] {
					t.Fatalf("asks %d of %v, ask %d", other, turn, len(asks))
				}
				asks = append(asks, now)
			} else if back := r.IntN(3); len(asks) > back {
				h := heard{r.IntN(n), asks[len(asks)-1-back], now, nil}
				if r.IntN(3) > 0 {
					h.s = &said{r.IntN(n+1) - 1, r.Uint64N(4)}
				}
				a.said(h.i, h.asked, now, h.s)
				all = append(all, h)
			}
			var named, its *said
			inTime := false
			for _, h := range all {
				switch {
				case h.i == home:
					its = nil
					if h.at >= since {
						its = h.s
					}
					inTime = inTime || h.asked == asks[len(asks)-1] && h.at <= h.asked+25
				case h.at >= since && h.s != nil && h.s.leader != nobody:
					named = h.s
				}
			}
			silent := len(asks) > 0 && asks[len(asks)-1] >= since && now >= asks[len(asks)-1]+25 && !inTime
			want := nobody
			if named != nil && named.leader != home &&
				(silent || its != nil && (its.leader == nobody || its.term < named.term)) {
				want, moves = named.leader, moves+1
			}
			if to := a.to(now, since); to != want {
				t.Fatalf("goes to %d, want %d: home %d since %d at %d, asks %v, heard %v", to, want, home, since, now, asks, all)
			}
		}
	}
	if moves < 1000 {
		t.Fatalf("%d moves", moves)
	}
}

// follower is a node over TCP: what is wrong with it, and what it was sent.
type follower struct {
	k     *followers
	i     int
	addr  string
	mu    sync.Mutex
	l     net.Listener
	conns []net.Conn
	// it reads and answers nothing
	frozen bool
	// whom it follows (nil: it says nothing of a leader), or it refuses to say
	follows *said
	refuses bool
	// its hello says a protocol no client speaks any more
	old bool
	// it knows the others by a second address of theirs
	alias bool
	// it answers an append this much later, and with this
	slow time.Duration
	says byte
	// that only to the next append
	saysOnce bool
	// and a question this much later
	slowReads time.Duration
	// the (writer, first sequence) of each batch it was sent, and how often it was asked
	sent  [][2]uint64
	asked int
	// when it got each of `sent`, and answered it that it is stored (first)
	at   []time.Time
	told map[[2]uint64]time.Time
}

type followers struct {
	t     *testing.T
	nodes []*follower
}

// newFollowers is n nodes that all follow node 0 in term 1.
func newFollowers(t *testing.T, n int) *followers {
	k := &followers{t: t}
	for i := range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		k.nodes = append(k.nodes, &follower{k: k, i: i, l: l, addr: l.Addr().String(), follows: &said{0, 1}})
	}
	for _, f := range k.nodes { // (each names the others)
		go f.accept(f.l)
		t.Cleanup(f.kill)
	}
	return k
}

// listen has a node that was killed take connections again.
func (f *follower) listen() {
	l, err := net.Listen("tcp", f.addr)
	if err != nil {
		f.k.t.Fatal(err)
	}
	f.set(func(f *follower) { f.l = l })
	go f.accept(l)
}

func (f *follower) accept(l net.Listener) {
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		f.set(func(f *follower) { f.conns = append(f.conns, c) })
		go f.serve(c)
	}
}

// kill closes its connections, and it refuses new ones until it listens again.
func (f *follower) kill() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.l.Close()
	for _, c := range f.conns {
		c.Close()
	}
	f.conns = nil
}

func (f *follower) set(do func(*follower)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	do(f)
}

func (f *follower) got() [][2]uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent)
}

func (f *follower) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	var w sync.Mutex
	for {
		var hdr [13]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[:])-9)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		f.mu.Lock()
		for f.frozen {
			f.mu.Unlock()
			time.Sleep(time.Millisecond)
			f.mu.Lock()
		}
		had := len(f.sent)
		kind, out, slow := f.answer(hdr[4], body)
		its, stored := slices.Clone(f.sent[had:]), f.says == 0
		for range its {
			f.at = append(f.at, time.Now())
		}
		f.mu.Unlock()
		b := encodeFrame(kind, 0, out)
		copy(b[5:13], hdr[5:13])
		answer := func() {
			w.Lock()
			defer w.Unlock()
			f.set(func(f *follower) {
				for _, b := range its {
					if _, ok := f.told[b]; !ok && stored {
						if f.told == nil {
							f.told = map[[2]uint64]time.Time{}
						}
						f.told[b] = time.Now()
					}
				}
			})
			c.Write(b)
		}
		if slow > 0 {
			time.AfterFunc(slow, answer)
		} else {
			answer()
		}
	}
}

// answer is its answer to a frame, and how much later (f.mu held).
func (f *follower) answer(kind byte, body []byte) (byte, []byte, time.Duration) {
	switch kind {
	case kindHello:
		if f.old {
			return kindAck, nil, 0
		}
		return kindAck, binary.LittleEndian.AppendUint32(nil, peerProtocol), 0
	case kindControl:
		f.asked++
		var q control
		if f.refuses || json.Unmarshal(body, &q) != nil || q.Stream != "s" {
			return kindError, []byte("no"), 0
		}
		return kindControlResp, f.names(), f.slowReads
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
		b, err := parseBatch(p[1:])
		if err != nil {
			f.k.t.Error(err)
			return kindError, nil, 0
		}
		var w uint64
		fmt.Sscanf(b.log.Writer, "w%d", &w)
		f.sent = append(f.sent, [2]uint64{w, b.first})
		switch {
		case f.says&ackByID != 0: // (an id it claims is not there: no ack)
			acks = append(acks, f.says, 2, 0, 0, 0, 0, 1, 0)
		default:
			acks = append(acks, ackByID|f.says, 2, 0, 0, 0, 0, 0, 0)
		}
		if f.saysOnce {
			f.says, f.saysOnce = 0, false
		}
	}
	return kindAck, acks, f.slow
}

// names is its answer to where a stream is: every node, node k of id 10+k.
func (f *follower) names() []byte {
	r := map[string]any{"op": "nodes"}
	var nodes []member
	for k, n := range f.k.nodes {
		a := "tcp://" + n.addr
		switch {
		case k == f.i:
			a = ""
		case f.alias:
			a = strings.Replace(a, "127.0.0.1", "localhost", 1)
		}
		nodes = append(nodes, member{ID: uint32(10 + k), Addr: a})
	}
	r["nodes"] = nodes
	if s := f.follows; s != nil {
		r["follows"] = map[string]any{"leader": nil, "term": s.term}
		if s.leader != nobody {
			r["follows"] = map[string]any{"leader": 10 + s.leader, "term": s.term}
		}
	}
	b, _ := json.Marshal(r)
	return b
}

func (k *followers) freeze(i int)      { k.nodes[i].set(func(f *follower) { f.frozen = true }) }
func (k *followers) unfreeze(i int)    { k.nodes[i].set(func(f *follower) { f.frozen = false }) }
func (k *followers) say(i int, b byte) { k.nodes[i].set(func(f *follower) { f.says = b }) }
func (k *followers) slow(i int, d time.Duration) {
	k.nodes[i].set(func(f *follower) { f.slow = d })
}

// elect has the nodes `up` follow node `leader` in `term`.
func (k *followers) elect(leader int, term uint64, up ...int) {
	for _, i := range up {
		k.nodes[i].set(func(f *follower) { f.follows = &said{leader, term} })
	}
}

func (k *followers) asked() int {
	n := 0
	for _, f := range k.nodes {
		f.set(func(f *follower) { n += f.asked })
	}
	return n
}

// connect is a client of the nodes that has asked where the stream is, and is connected to each of
// `to` (nil: to all).
func (k *followers) connect(to ...int) *Client {
	k.t.Helper()
	var addrs []string
	for _, f := range k.nodes {
		addrs = append(addrs, "tcp://"+f.addr)
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		k.t.Fatal(err)
	}
	k.t.Cleanup(func() { cl.Close() })
	if to == nil {
		for i := range k.nodes {
			to = append(to, i)
		}
	}
	for _, i := range to {
		if _, err := cl.link(context.Background(), i, time.Now().Add(time.Second)); err != nil {
			k.t.Fatal(err)
		}
	}
	if s, ok := cl.ask(to[0], []byte(`{"op":"nodes","stream":"s"}`)); !ok || s == nil {
		if cl.unasked() == 0 {
			k.t.Fatal("not asked")
		}
	}
	return cl
}

// told is an append's outcome, and how long it took.
type told struct {
	err  error
	took time.Duration
}

// sends sends batch `seq` of `writer` at g now, whose home is `home` if it has none yet.
func sends(t *testing.T, cl *Client, g *gate, home int, writer, seq uint64, payload ...byte) chan told {
	t.Helper()
	b, err := encodeBatch(logID{"s", fmt.Sprintf("w%d", writer), 1}, seq, []pending{{payload: append([]byte("x"), payload...)}}, Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	ch, out := make(chan error, 1), make(chan told, 1)
	from := time.Now()
	g.mu.Lock()
	g.send(cl, home, 1, b, ch)
	g.mu.Unlock()
	go func() { err := <-ch; out <- told{err, time.Since(from)} }()
	return out
}

func (g *gate) homeNow() (int, uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.at, g.count
}

// stalls is how late this process's timers ran at worst since: what a bound on a wait allows for.
type stalls struct {
	worst atomic.Int64
	stop  chan struct{}
}

func watchStalls(t *testing.T) *stalls {
	s := &stalls{stop: make(chan struct{})}
	t.Cleanup(func() { close(s.stop) })
	go func() {
		for {
			from := time.Now()
			select {
			case <-time.After(2 * time.Millisecond):
			case <-s.stop:
				return
			}
			s.worst.Store(max(s.worst.Load(), int64(time.Since(from)-2*time.Millisecond)))
		}
	}()
	return s
}

// within fails unless an append was stored in `most`, and what this process stalled (a few
// timers and hops in turn).
func (s *stalls) within(t *testing.T, r told, most time.Duration) {
	t.Helper()
	if r.err != nil {
		t.Fatal(r.err)
	}
	if allowed := most + 6*time.Duration(s.worst.Load()); r.took > allowed {
		t.Fatalf("took %v, want at most %v", r.took, allowed)
	}
}

func seqs(writer uint64, n int) (want [][2]uint64) {
	for i := range n {
		want = append(want, [2]uint64{writer, uint64(i)})
	}
	return want
}

func eventually(t *testing.T, what string, is func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !is(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal(what)
		}
	}
}

// Why: a frozen home must cost a fraction of the timeout, and a move that sent a producer's batches
// out of order, or let a later one pass them, has the nodes refuse or buffer them.
func TestModelEverythingAFrozenHomeLeftMovesInItsOrderAndLaterAppendsFollow(t *testing.T) {
	for _, window := range []int{0, 1, 8} {
		k, st := newFollowers(t, 3), watchStalls(t)
		cl := k.connect()
		cl.AppendWindow = window
		g := &gate{}
		k.freeze(0)
		k.elect(2, 2, 1, 2)
		var out []chan told
		for seq := range uint64(20) {
			out = append(out, sends(t, cl, g, 0, 0, seq))
			time.Sleep(time.Millisecond)
		}
		first := <-out[0]
		st.within(t, first, 200*time.Millisecond)
		if first.took < 70*time.Millisecond {
			t.Fatalf("left after %v", first.took)
		}
		for _, o := range out[1:] {
			st.within(t, <-o, 200*time.Millisecond)
		}
		st.within(t, <-sends(t, cl, g, 0, 0, 20), 40*time.Millisecond)
		if got := k.nodes[2].got(); !slices.Equal(got, seqs(0, 21)) {
			t.Fatalf("window %d: the leader got %v", window, got)
		}
		if at, _ := g.homeNow(); at != 2 || len(k.nodes[1].got()) > 0 {
			t.Fatalf("home %d, node 1 got %v", at, k.nodes[1].got())
		}
	}
}

// Why: a killed node closes its connections, and the next in turn takes the appends at once,
// whoever leads; with every node down the client does not dial in a loop, and finds one that is
// back soon.
func TestModelAHomeThatClosesOrRefusesIsLeftAtOnceForTheNextInTurn(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, g := k.connect(), &gate{}
	k.slow(0, time.Minute)
	one := sends(t, cl, g, 0, 0, 0)
	time.Sleep(10 * time.Millisecond)
	k.nodes[0].kill()
	st.within(t, <-one, 40*time.Millisecond)
	if at, _ := g.homeNow(); at != 1 {
		t.Fatalf("home %d", at)
	}
	// (one that closes while nothing waits there is left too, though it is back by the next append)
	k.nodes[1].kill()
	k.nodes[1].listen()
	k.nodes[0].listen()
	time.Sleep(5 * time.Millisecond)
	st.within(t, <-sends(t, cl, g, 0, 0, 1), 40*time.Millisecond)
	if at, _ := g.homeNow(); at != 2 {
		t.Fatalf("home %d", at)
	}
	for _, f := range k.nodes {
		f.kill()
	}
	time.Sleep(5 * time.Millisecond)
	_, before := g.homeNow()
	one = sends(t, cl, g, 0, 0, 2)
	time.Sleep(time.Second)
	if _, n := g.homeNow(); n-before < 4 || n-before > 40 {
		t.Fatalf("%d homes in a second", n-before)
	}
	k.nodes[2].listen()
	if r := <-one; r.err != nil || !slices.Contains(k.nodes[2].got(), [2]uint64{0, 2}) {
		t.Fatalf("%v, node 2 got %v", r.err, k.nodes[2].got())
	}
}

// Why: this client alone does not reach the leader, and the node after it is frozen: each timeout
// must go on in turn, or the third node is never tried.
func TestModelATimeoutGoesOnInTurnToANodeNotTriedYet(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.RPCTimeout = 300 * time.Millisecond
	k.freeze(0) // (the others go on naming it)
	k.freeze(1)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil || r.took < 550*time.Millisecond {
		t.Fatalf("%v in %v", r.err, r.took)
	}
	if at, _ := g.homeNow(); at != 2 {
		t.Fatalf("home %d", at)
	}
}

// Why: after a move the turn may come to the node that has just failed: it is not its own next, or
// the appends would wait there once more.
func TestModelAHomeThatFailsIsNotTheNextInItsOwnTurn(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 200*time.Millisecond)
	if at, _ := g.homeNow(); at != 1 {
		t.Fatalf("home %d", at)
	}
	k.slow(1, time.Minute)
	one := sends(t, cl, g, 0, 0, 1)
	time.Sleep(5 * time.Millisecond)
	k.nodes[1].kill()
	st.within(t, <-one, 40*time.Millisecond)
	if at, n := g.homeNow(); at != 2 || n != 3 {
		t.Fatalf("home %d, the %dth", at, n)
	}
}

// Why: a leader named that is down must not be tried first by every later append: once it refused
// the dial, the home is another. And one it left that is back is a home again once it leads.
func TestModelADeadNewHomeIsLeftAndARecoveredNodeIsAHomeAgain(t *testing.T) {
	k, st := newFollowers(t, 4), watchStalls(t)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.elect(3, 2, 1, 2, 3)
	k.nodes[3].kill()
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 250*time.Millisecond)
	at, _ := g.homeNow()
	if at == 3 || at == 0 {
		t.Fatalf("home %d", at)
	}
	for seq := uint64(1); seq < 5; seq++ {
		st.within(t, <-sends(t, cl, g, 0, 0, seq), 40*time.Millisecond)
	}
	if now, _ := g.homeNow(); now != at {
		t.Fatalf("home %d, then %d", at, now)
	}
	k.unfreeze(0)
	k.elect(0, 3, 0, 1, 2)
	k.freeze(at)
	st.within(t, <-sends(t, cl, g, 0, 0, 5), 250*time.Millisecond)
	if now, _ := g.homeNow(); now != 0 {
		t.Fatalf("home %d, want the node that is back and leads", now)
	}
}

// Why: a home may be left while its dial is out: that dial's end is no word on the home the appends
// have now, which stays, and is sent them once.
func TestModelADialOfAHomeLeftMeanwhileMovesNothing(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, g := k.connect(1, 2), &gate{}
	cl.RPCTimeout = 300 * time.Millisecond
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 200*time.Millisecond)
	time.Sleep(600 * time.Millisecond) // (well past the end of node 0's dial)
	if at, n := g.homeNow(); at != 1 || n != 2 {
		t.Fatalf("home %d, the %dth", at, n)
	}
	if a, b := k.nodes[1].got(), k.nodes[2].got(); len(a) != 1 || len(b) != 0 {
		t.Fatalf("sent %v and %v", a, b)
	}
}

// Why: a node cut off from the others answers clients: what says that it no longer serves is whom
// it follows; a refusal to say follows nobody.
func TestModelAHomeCutOffIsLeftByWhatItNames(t *testing.T) {
	for _, its := range []*said{{0, 1}, {nobody, 7}, nil} {
		k, st := newFollowers(t, 3), watchStalls(t)
		cl, g := k.connect(), &gate{}
		k.slow(0, time.Minute)
		k.nodes[0].set(func(f *follower) { f.follows, f.refuses = its, its == nil })
		k.elect(1, 2, 1, 2)
		st.within(t, <-sends(t, cl, g, 0, 0, 0), 150*time.Millisecond)
		if at, _ := g.homeNow(); at != 1 {
			t.Fatalf("%v: home %d", its, at)
		}
		if cl.at(0).open() == nil {
			t.Fatal("a refusal closed the connection of those that wait there")
		}
	}
}

// Why: a leader that is slow is not failed: leaving it would double the load that slows it. And its
// producers ask together, not each.
func TestModelASlowLeaderKeepsItsAppendsAndItsProducersShareTheAsks(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect()
	before := k.asked()
	k.slow(0, 400*time.Millisecond)
	var out []chan told
	for w := range uint64(8) {
		out = append(out, sends(t, cl, &gate{}, 0, w, 0))
	}
	for _, o := range out {
		if r := <-o; r.err != nil {
			t.Fatal(r.err)
		}
	}
	if len(k.nodes[0].got()) != 8 || len(k.nodes[1].got())+len(k.nodes[2].got()) != 0 {
		t.Fatalf("sent %v, %v, %v", k.nodes[0].got(), k.nodes[1].got(), k.nodes[2].got())
	}
	// (a round each 50 ms from 50 to 350, or 400: the home and another; fewer on a slow machine)
	if n := k.asked() - before; n < 4 || n > 18 {
		t.Fatalf("asked %d times", n)
	}
}

// Why: another node that is down answers nothing at once, and that must not keep the home's own
// answer from being heard: a home that works would be left.
func TestModelANodeThatIsDownDoesNotHaveASlowHomeLeft(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{} // (node 1 follows node 0; node 2 is down)
	k.nodes[2].kill()
	k.slow(1, 600*time.Millisecond)
	if r := <-sends(t, cl, g, 1, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	if at, _ := g.homeNow(); at != 1 || len(k.nodes[0].got()) != 0 {
		t.Fatalf("home %d, node 0 got %v", at, k.nodes[0].got())
	}
}

// Why: a node that takes a dial and says nothing holds each home that is to go there: dialled by
// one after another, the last waited a timeout for each before it.
func TestModelHomesThatWaitForOneDialAreToldTogetherThatItFailed(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect(1)
	cl.RPCTimeout = 300 * time.Millisecond
	k.freeze(0) // (and the others go on naming it)
	gates := make([]*gate, 6)
	var out []chan told
	for w := range gates {
		gates[w] = &gate{}
		out = append(out, sends(t, cl, gates[w], 0, uint64(w), 0))
	}
	for w, o := range out {
		if r := <-o; r.err != nil || r.took > 450*time.Millisecond {
			t.Fatalf("producer %d: %v in %v", w, r.err, r.took)
		}
	}
	// (and so do batches that go on by themselves to such a node)
	k = newFollowers(t, 3)
	cl = k.connect(0, 2)
	cl.RPCTimeout = 300 * time.Millisecond
	k.say(0, 3)
	k.freeze(1)
	out = nil
	for w := range uint64(6) {
		out = append(out, sends(t, cl, &gate{}, 0, w, 0))
	}
	for w, o := range out {
		if r := <-o; r.err != nil || r.took > 450*time.Millisecond {
			t.Fatalf("batch %d: %v in %v", w, r.err, r.took)
		}
	}
}

// Why: a socket that a frozen node no longer reads fills up. A write into it must hold up neither
// the move of what waits there, nor another producer's appends.
func TestModelAFullSocketOfAFrozenHomeHoldsNothingUp(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl := k.connect()
	full, other := &gate{}, &gate{}
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	big := make([]byte, 1<<20)
	var out []chan told
	from := time.Now()
	for seq := range uint64(12) {
		out = append(out, sends(t, cl, full, 0, 0, seq, big...))
	}
	beside := sends(t, cl, other, 2, 1, 0)
	if took := time.Since(from); took > time.Second { // (a write that blocks does until its timeout)
		t.Fatalf("sending took %v", took)
	}
	st.within(t, <-beside, 100*time.Millisecond)
	for _, o := range out {
		st.within(t, <-o, time.Second) // (12 MB of them, made and sent)
	}
	if got := k.nodes[1].got(); !slices.Equal(got, seqs(0, 12)) {
		t.Fatalf("the leader got %v", got)
	}
}

// Why: in an election every node may say Unknown, and an append waits between two rounds: the new
// home may answer meanwhile.
func TestModelAnAppendThatWaitsBetweenRoundsHearsItsNewHome(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, g := k.connect(), &gate{}
	for i := range 3 {
		k.say(i, 3)
	}
	one := sends(t, cl, g, 0, 0, 0)
	time.Sleep(1500 * time.Millisecond) // (the waits are half a second and more by now)
	from := time.Now()
	k.say(1, 0)
	k.elect(1, 2, 1, 2)
	r := <-one
	r.took = time.Since(from)
	st.within(t, r, 200*time.Millisecond)
	if at, _ := g.homeNow(); at != 1 {
		t.Fatalf("home %d", at)
	}
}

// Why: a node that refuses the question names nobody, and one that never does otherwise has no
// leader to name: it is not asked for as long as an append is late.
func TestModelNodesThatRefuseToSayWhomTheyFollowAreNotAskedOnAndOn(t *testing.T) {
	k := newFollowers(t, 2)
	for _, f := range k.nodes {
		f.set(func(f *follower) { f.refuses, f.slow = true, 600*time.Millisecond })
	}
	cl, err := Connect([]string{"tcp://" + k.nodes[0].addr, "tcp://" + k.nodes[1].addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if r := <-sends(t, cl, &gate{}, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	if n := k.asked(); n == 0 || n > 4 {
		t.Fatalf("asked %d times", n)
	}
	if len(k.nodes[0].got()) != 1 || len(k.nodes[1].got()) != 0 {
		t.Fatalf("sent %v and %v", k.nodes[0].got(), k.nodes[1].got())
	}
}

// Why: nodes with no one leader say nothing of one: clients do as they did, and do not ask again
// and again. Once the nodes do name one (an upgrade), what waits there moves.
func TestModelNodesThatSayNothingOfALeaderAreNotAskedAndKeepTheirAppends(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	for _, f := range k.nodes {
		f.set(func(f *follower) { f.follows = nil })
	}
	cl, g := k.connect(), &gate{}
	asked := k.asked()
	k.slow(0, 600*time.Millisecond)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	if at, n := g.homeNow(); at != 0 || n != 0 || k.asked() != asked {
		t.Fatalf("home %d, the %dth, asked %d times", at, n, k.asked()-asked)
	}
	if len(k.nodes[1].got())+len(k.nodes[2].got()) != 0 {
		t.Fatal("sent elsewhere")
	}
	cl.follow.nothing.Store(clock() - int64(leaderless)) // (10 s later)
	k.elect(1, 2, 1, 2)
	k.freeze(0)
	g = &gate{} // (the one before is looked after when its 10 s are over)
	st.within(t, <-sends(t, cl, g, 0, 1, 0), 200*time.Millisecond)
	if at, _ := g.homeNow(); at != 1 {
		t.Fatalf("home %d", at)
	}
}

// Why: a refusal says that nothing of the batch is stored, which an attempt left behind at a silent
// home may belie: told so, a producer would store its events twice.
func TestModelARefusalWhereTheHomeWentSilentIsAnOutcomeUnknown(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.RPCTimeout = 500 * time.Millisecond
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	k.say(1, 4)
	one := sends(t, cl, g, 0, 0, 0)
	time.Sleep(200 * time.Millisecond)
	k.elect(2, 3, 2) // (a home come to later is not sent what was refused)
	r := <-one
	if !errors.Is(r.err, ErrOutcomeUnknown) || errors.Is(r.err, ErrRefused) || !fenced(r.err) {
		t.Fatal(r.err)
	}
	if r.took < 480*time.Millisecond {
		t.Fatalf("not waited for: %v", r.took)
	}
	if len(k.nodes[2].got()) != 0 {
		t.Fatal("sent again once refused")
	}
	// (and with no other attempt out it is a refusal)
	if at, _ := g.homeNow(); at != 2 {
		t.Fatalf("home %d", at)
	}
	k.say(2, 4)
	if r := <-sends(t, cl, g, 0, 0, 1); !errors.Is(r.err, ErrRefused) {
		t.Fatal(r.err)
	}
}

// Why: a home that refused the dial was sent nothing: a refusal after it is one, not an outcome
// unknown, or the producer would lose events it may send again.
func TestModelARefusalAfterADialRefusedIsARefusal(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(1), &gate{}
	k.nodes[0].kill()
	k.say(1, 2)
	if r := <-sends(t, cl, g, 0, 0, 0); !errors.Is(r.err, ErrRefused) {
		t.Fatal(r.err)
	}
}

// Why: an earlier attempt still counts: the home left answers late that it stored the batch, and
// the new one does not answer.
func TestModelAnAnswerThatComesLateFromTheHomeLeftCounts(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.slow(1, time.Minute)
	k.elect(1, 2, 1, 2)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not moved", func() bool { return len(k.nodes[1].got()) == 1 })
	from := time.Now()
	k.unfreeze(0)
	r := <-one
	r.took = time.Since(from)
	st.within(t, r, 40*time.Millisecond)
}

// Why: what a home answers without an outcome is that batch's to take elsewhere, and the node that
// then takes it is not the home.
func TestModelAnAnswerWithoutAnOutcomeTakesThatBatchOnAndLeavesTheHome(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	k.say(0, 3)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	if at, _ := g.homeNow(); at != 0 || len(k.nodes[0].got()) != 1 || len(k.nodes[1].got()) != 1 {
		t.Fatalf("home %d, sent %v and %v", at, k.nodes[0].got(), k.nodes[1].got())
	}
	k.say(0, 0)
	if r := <-sends(t, cl, g, 0, 0, 1); r.err != nil || len(k.nodes[0].got()) != 2 {
		t.Fatalf("%v: the next went elsewhere", r.err)
	}
}

// Why: a home that is heard while it takes longer than the timeout over a batch is at work: that
// batch goes on to another node, and the producer's others stay; its connection too, which a read
// given up on, or refused, must not close either.
func TestModelAHomeThatIsHeardIsNotLeftForABatchThatTimedOut(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.RPCTimeout = 300 * time.Millisecond
	c := cl.at(0).open()
	k.slow(0, time.Minute)
	one := sends(t, cl, g, 0, 0, 0)
	if _, err := cl.call(context.Background(), 0, kindControl, []byte(`{"op":"nodes","stream":"other"}`)); err == nil {
		t.Fatal("not refused")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := cl.call(ctx, 0, kindAppend, encodeAppend(1, mustBatch(t))); err == nil {
		t.Fatal("answered")
	}
	if r := <-one; r.err != nil || r.took < 290*time.Millisecond {
		t.Fatalf("%v in %v", r.err, r.took)
	}
	if at, _ := g.homeNow(); at != 0 || cl.at(0).open() != c {
		t.Fatalf("home %d, or its connection closed", at)
	}
}

func mustBatch(t *testing.T) []byte {
	b, err := encodeBatch(logID{"s", "w9", 1}, 0, []pending{{payload: []byte("x")}}, Uncompressed)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Why: a client of one node has nobody else to ask, and its appends nowhere to go: they are sent
// again there once it is back, and told unknown at their deadline.
func TestModelAClientOfOneNodeAsksNobody(t *testing.T) {
	k := newFollowers(t, 1)
	cl, g := k.connect(), &gate{}
	cl.AppendDeadline = 500 * time.Millisecond
	asked := k.asked()
	k.slow(0, 200*time.Millisecond)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil || k.asked() != asked {
		t.Fatalf("%v, asked %d times", r.err, k.asked()-asked)
	}
	k.nodes[0].kill()
	one := sends(t, cl, g, 0, 0, 1)
	time.Sleep(100 * time.Millisecond)
	k.nodes[0].listen()
	if r := <-one; r.err != nil {
		t.Fatal(r.err)
	}
	k.nodes[0].kill()
	if r := <-sends(t, cl, g, 0, 0, 2); r.err == nil || r.took < 450*time.Millisecond || r.took > 1200*time.Millisecond {
		t.Fatalf("%v after %v", r.err, r.took)
	}
}

// Why: a client that is closed tells every append, wherever it waits, and starts no more.
func TestModelAClientClosedTellsItsAppends(t *testing.T) {
	for _, dead := range []bool{false, true} {
		k := newFollowers(t, 2)
		cl, g := k.connect(), &gate{}
		for i, f := range k.nodes {
			k.freeze(i)
			if dead {
				f.kill()
			}
		}
		var out []chan told
		for seq := range uint64(4) {
			out = append(out, sends(t, cl, g, 0, 0, seq))
		}
		time.Sleep(120 * time.Millisecond)
		cl.Close()
		for _, o := range out {
			select {
			case r := <-o:
				if r.err == nil || errors.Is(r.err, ErrRefused) {
					t.Fatal(r.err)
				}
			case <-time.After(time.Second):
				t.Fatalf("dead %v: not told", dead)
			}
		}
	}
}

// Why: where nodes name their leader a producer starts at the node they list first, whatever its
// writer; asked by one node after 25 ms if another does not answer; and its batches go where its
// appends moved, a batch held meanwhile too.
func TestModelAProducerStartsAtTheNodeListedFirstAndGoesOnWhereItsAppendsMoved(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl := k.connect()
	ctx := context.Background()
	for w := range 8 {
		p := cl.Producer("s", fmt.Sprintf("w%d", w))
		p.Send(0, nil, []byte("x"))
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(k.nodes[0].got()) != 8 {
		t.Fatalf("node 0 got %v", k.nodes[0].got())
	}
	p := cl.Producer("s", "w8")
	k.freeze(cl.preferred("s"))
	from := time.Now()
	node, _, err := cl.whereIs(ctx, "s", cl.preferred("s"))
	st.within(t, told{err, time.Since(from)}, 60*time.Millisecond)
	if node == cl.preferred("s") || time.Since(from) < 25*time.Millisecond {
		t.Fatalf("node %d after %v", node, time.Since(from))
	}
	k.unfreeze(cl.preferred("s"))
	for i := range 3 {
		if i == 1 {
			k.freeze(0)
			k.elect(1, 2, 1, 2)
		}
		for range 5 {
			p.Send(0, nil, []byte("x"))
			if err := p.Flush(ctx); err != nil {
				t.Fatal(err)
			}
		}
		from := time.Now()
		err := p.Sync(ctx)
		st.within(t, told{err, time.Since(from)}, 200*time.Millisecond)
	}
	var its []uint64
	for _, b := range k.nodes[1].got() {
		if b[0] == 8 {
			its = append(its, b[1])
		}
	}
	if len(its) == 0 || its[0] != 5 || !slices.IsSorted(its) {
		t.Fatalf("the leader got batches from %v", its)
	}
}

// Why: a client is given some of the nodes, or knows one by another address than the others do:
// nodes are told apart by their ids, and a leader it was not given is learnt and followed.
func TestModelALeaderIsKnownByItsIdAndOneNeverHeardOfIsLearnt(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, err := Connect([]string{"tcp://" + k.nodes[0].addr, "tcp://" + k.nodes[1].addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for i := range 2 { // (each says its own id)
		if _, ok := cl.ask(i, []byte(`{"op":"nodes","stream":"s"}`)); !ok {
			t.Fatal("no answer")
		}
	}
	if cl.count() != 3 {
		t.Fatalf("%d nodes", cl.count())
	}
	if _, err := cl.link(context.Background(), 2, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	for _, f := range k.nodes {
		f.set(func(f *follower) { f.alias = true })
	}
	if s, _ := cl.ask(1, []byte(`{"op":"nodes","stream":"s"}`)); s == nil || s.leader != 0 {
		t.Fatalf("follows %v: a second address of node 0 is node 0", s)
	}
	g := &gate{}
	k.freeze(0)
	k.elect(2, 2, 1, 2)
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 200*time.Millisecond)
	if at, _ := g.homeNow(); at != 2 || len(k.nodes[2].got()) != 1 {
		t.Fatalf("home %d", at)
	}
	if len(cl.addrs) != 2 || cl.preferred("s") > 1 {
		t.Fatal("the nodes that reads go to changed")
	}
	id, gone := uint32(10), uint32(99)
	for _, c := range []struct {
		r    controlResp
		want *said
	}{
		{controlResp{Nodes: []member{{ID: 10}}}, nil},
		{controlResp{Nodes: []member{{ID: 10}}, Follows: &follows{&id, 4}}, &said{0, 4}},
		{controlResp{Nodes: []member{{ID: 10}}, Follows: &follows{nil, 5}}, &said{nobody, 5}},
		{controlResp{Nodes: []member{{ID: 10}}, Follows: &follows{&gone, 6}}, &said{nobody, 6}},
		{controlResp{Nodes: []member{{ID: 10}, {ID: 99, Addr: "no address"}}, Follows: &follows{&gone, 7}}, &said{nobody, 7}},
	} {
		if got := cl.whom(0, c.r); (got == nil) != (c.want == nil) || got != nil && *got != *c.want {
			t.Fatalf("%+v: %v, want %v", c.r, got, c.want)
		}
	}
}

// Why: in a rolling upgrade some nodes name a leader and some do not: as long as one does, homes
// move. With none, clients do as they did.
func TestModelNodesHaveNoLeaderOnlyWhileNoneOfThemNamesOne(t *testing.T) {
	cl := &Client{}
	is := func(leads, unasked bool) {
		t.Helper()
		if cl.leads() != leads || cl.unasked() > 0 != unasked {
			t.Fatalf("leads %v, not asked %v", cl.leads(), cl.unasked())
		}
	}
	ago := func(at *atomic.Int64, s int64) { at.Store(clock() - s*int64(time.Second)) }
	is(false, false) // (not asked yet)
	cl.follow.heard(false)
	is(false, true)
	cl.follow.heard(true)
	is(true, false)
	cl.follow.heard(false)
	is(true, false)
	ago(&cl.follow.names, 11)
	is(false, true)
	ago(&cl.follow.names, 40)
	ago(&cl.follow.nothing, 11)
	is(false, false)
	ago(&cl.follow.nothing, 41)
	is(true, false) // (it was the last to answer)
}

// Why: the question goes with the client's token, which may ask of the append's own stream alone.
func TestPropsTheStreamOfAnAppendIsItsBatchs(t *testing.T) {
	whole := encodeAppend(2, mustBatch(t))
	if s := streamOf(whole); s != "s" {
		t.Fatalf("stream %q", s)
	}
	for n := range len(whole) {
		if s := streamOf(whole[:n]); s != "" && s != "s" {
			t.Fatalf("cut at %d: %q", n, s)
		}
	}
}

// Why: one node fails while producers send, and the others elect a leader a while later. No batch
// waits long past that; every node was sent each producer's batches in their order; and a home that
// works is never left (the Follow model's Ends and Once, at the code).
func TestPropsNoAppendWaitsLongForAFailedNodeAndNoneLeavesOneThatWorks(t *testing.T) {
	seeds := uint64(12)
	if testing.Short() {
		seeds = 3
	}
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 5))
			n := 3 + r.IntN(3)
			k, st := newFollowers(t, n), watchStalls(t)
			cl := k.connect()
			fault, fails := seed%3, r.IntN(n)
			if seed%2 == 0 {
				fails = 0
			}
			slow := time.Duration(r.IntN(30)) * time.Millisecond
			elected := time.Duration(r.IntN(150)) * time.Millisecond
			at := time.Duration(5+r.IntN(200)) * time.Millisecond
			for i := range n {
				k.slow(i, slow)
			}
			held := func() bool { return 6*st.worst.Load() > int64(40*time.Millisecond) }
			var wg sync.WaitGroup
			wg.Go(func() {
				time.Sleep(at)
				switch fault {
				case 0:
					k.freeze(fails)
				case 1:
					k.nodes[fails].kill()
				case 2: // (cut off)
					k.slow(fails, time.Minute)
					if fails != 0 {
						k.elect(nobody, 1, fails)
					}
				}
				if fails == 0 {
					time.Sleep(elected)
					var up []int
					for i := 1; i < n; i++ {
						up = append(up, i)
					}
					k.elect(1, 2, up...)
				}
			})
			for w := range uint64(1 + r.IntN(5)) {
				first := r.IntN(n)
				wg.Go(func() {
					g := &gate{}
					var out []chan told
					for seq := range uint64(40) {
						out = append(out, sends(t, cl, g, first, w, seq))
						time.Sleep(10 * time.Millisecond)
					}
					for _, o := range out {
						// (50 to be late, 25 to be silent, a round more, and the election)
						got, most := <-o, 200*time.Millisecond+slow+elected
						if most += 6 * time.Duration(st.worst.Load()); got.err != nil || got.took > most {
							t.Errorf("%v in %v, want at most %v", got.err, got.took, most)
						}
					}
					// (one that this process held up is as one that does not answer)
					if home, _ := g.homeNow(); first != fails && home != first && !held() {
						t.Errorf("left node %d, which works, for %d", first, home)
					}
				})
			}
			wg.Wait()
			for i, f := range k.nodes {
				last := map[uint64]uint64{}
				for j, b := range f.got() {
					// (a home come to is sent all that waits, then what follows, with no gap but of what
					// was stored by then)
					was, ok := last[b[0]]
					if ok && b[1] <= was && !held() {
						t.Errorf("node %d, producer %d: %d after %d", i, b[0], b[1], was)
					}
					for m := was + 1; ok && m < b[1]; m++ {
						if !slices.ContainsFunc(k.nodes, func(o *follower) (told bool) {
							var at time.Time
							f.set(func(f *follower) { at = f.at[j] })
							o.set(func(o *follower) {
								when, ok := o.told[[2]uint64{b[0], m}]
								told = ok && when.Before(at)
							})
							return told
						}) {
							t.Errorf("node %d, producer %d: %d after %d, and %d not stored", i, b[0], b[1], was, m)
						}
					}
					last[b[0]] = b[1]
				}
			}
		})
	}
}

// Why: moves back and forth, many of them: every append is told once, stored, and nothing
// deadlocks or races (go test -race); no number of moves is the last.
func TestModelAppendsAreToldOnceWhileTheLeaderMoves(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect()
	cl.RPCTimeout = 300 * time.Millisecond
	stop := make(chan struct{})
	var mover, wg sync.WaitGroup
	mover.Go(func() {
		for term := uint64(2); ; term++ {
			select {
			case <-stop:
				for i := range 3 {
					k.unfreeze(i)
				}
				return
			case <-time.After(150 * time.Millisecond):
			}
			leader := int(term % 3)
			k.unfreeze(leader)
			k.elect(leader, term, 0, 1, 2)
			k.freeze((leader + 2) % 3) // (the leader before)
		}
	})
	var stored atomic.Int32
	for w := range uint64(6) {
		wg.Go(func() {
			g := &gate{}
			var out []chan told
			for seq := range uint64(300) {
				out = append(out, sends(t, cl, g, int(w%3), w, seq))
				time.Sleep(5 * time.Millisecond)
			}
			for _, o := range out {
				if r := <-o; r.err != nil {
					t.Error(r.err)
				}
				stored.Add(1)
			}
			g.mu.Lock()
			defer g.mu.Unlock()
			if g.busy != 0 || len(g.out) != 0 {
				t.Errorf("%d unanswered, %d waited for", g.busy, len(g.out))
			}
		})
	}
	wg.Wait()
	close(stop)
	mover.Wait()
	if stored.Load() != 6*300 {
		t.Fatalf("%d told", stored.Load())
	}
}

// Why: an attempt that ends without an outcome while an older one is out at a silent home must not
// wait that one out: the batch goes on at once, to a node it is not out at.
func TestModelABatchGoesOnWhileAnOlderAttemptIsOutAtASilentHome(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	k.say(1, 3)
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 200*time.Millisecond)
	if a, b := k.nodes[1].got(), k.nodes[2].got(); len(a) != 1 || len(b) != 1 {
		t.Fatalf("sent %v and %v", a, b)
	}
	// (going on by itself it is out at a silent node, 1, as its next home, 3, does not know either: it
	// goes on from there, past node 1)
	k = newFollowers(t, 4)
	cl, g = k.connect(), &gate{}
	k.say(0, 3)
	k.freeze(1)
	k.elect(3, 2, 2, 3)
	k.say(3, 3)
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 300*time.Millisecond)
	if len(k.nodes[2].got()) != 1 {
		t.Fatal("not sent to the node left")
	}
	// (and that at node 1, once it ends, sends nothing beside the later one)
	k = newFollowers(t, 4)
	cl, g = k.connect(), &gate{}
	k.say(0, 3)
	k.freeze(1)
	k.elect(2, 2, 2, 3)
	k.say(2, 3)
	k.slow(3, 400*time.Millisecond)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not gone on", func() bool { return len(k.nodes[3].got()) == 1 })
	k.nodes[1].kill()
	if r := <-one; r.err != nil || len(k.nodes[0].got()) != 1 || len(k.nodes[2].got()) != 1 {
		t.Fatalf("%v; sent %v and %v", r.err, k.nodes[0].got(), k.nodes[2].got())
	}
}

// Why: an older attempt that ends while a younger one is out sends nothing: the home left closing
// its connection would have every batch sent to one node more.
func TestModelAnOlderAttemptThatEndsSendsNothingBesideAYoungerOne(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	k.freeze(0)
	k.elect(1, 2, 1, 2)
	k.slow(1, 400*time.Millisecond)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not moved", func() bool { return len(k.nodes[1].got()) == 1 })
	k.nodes[0].kill()
	if r := <-one; r.err != nil || len(k.nodes[1].got()) != 1 || len(k.nodes[2].got()) != 0 {
		t.Fatalf("%v; sent %v and %v", r.err, k.nodes[1].got(), k.nodes[2].got())
	}
}

// Why: a node of an old protocol is one that fails, as a dead one is, while others work (a rolling
// upgrade): its error is told once every node is one, and nothing else may have stored the batch.
func TestModelAnOldNodeIsPassedOverUnlessAllAreOld(t *testing.T) {
	k, st := newFollowers(t, 3), watchStalls(t)
	old := func(i int) { k.nodes[i].set(func(f *follower) { f.old = true }) }
	cl, g := k.connect(2), &gate{}
	old(0)
	old(1)
	st.within(t, <-sends(t, cl, g, 0, 0, 0), 100*time.Millisecond)
	if at, _ := g.homeNow(); at != 2 {
		t.Fatalf("home %d", at)
	}
	old(2)
	k.nodes[2].kill()
	k.nodes[2].listen()
	time.Sleep(5 * time.Millisecond)
	r := <-sends(t, cl, g, 0, 0, 1)
	if !errors.Is(r.err, ErrOldProtocol) || errors.Is(r.err, ErrOutcomeUnknown) || r.took > time.Second {
		t.Fatalf("%v in %v", r.err, r.took)
	}
	k.nodes[1].set(func(f *follower) { f.old = false }) // (upgraded)
	if r := <-sends(t, cl, g, 0, 0, 2); r.err != nil {
		t.Fatal(r.err)
	}
	// (the home closed with the batch sent to it: it may be stored)
	k = newFollowers(t, 2)
	cl, g = k.connect(0), &gate{}
	k.slow(0, time.Minute)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not sent", func() bool { return len(k.nodes[0].got()) == 1 })
	old(0)
	old(1)
	k.nodes[0].kill()
	k.nodes[0].listen()
	if r := <-one; !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatal(r.err)
	}
}

// Why: a batch that goes on by itself passes over a node of an old protocol too.
func TestModelABatchThatGoesOnPassesOverAnOldNode(t *testing.T) {
	k := newFollowers(t, 3)
	k.say(0, 3)
	k.nodes[1].set(func(f *follower) { f.old = true })
	cl, g := k.connect(0, 2), &gate{}
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil || len(k.nodes[2].got()) != 1 {
		t.Fatalf("%v; sent %v", r.err, k.nodes[2].got())
	}
}

// Why (rule 4): once a node refused a batch, no attempt of it begins, that which goes on by itself
// included: its outcome is told as soon as those out ended.
func TestModelARefusedBatchGoesOnNowhere(t *testing.T) {
	k := newFollowers(t, 4)
	cl, g := k.connect(), &gate{}
	k.say(0, 3)
	k.say(1, 3)
	k.slow(1, 300*time.Millisecond)
	k.elect(3, 2, 2, 3)
	k.say(3, 2)
	r := <-sends(t, cl, g, 0, 0, 0)
	if !errors.Is(r.err, ErrOutcomeUnknown) || len(k.nodes[3].got()) != 1 || len(k.nodes[2].got()) != 0 {
		t.Fatalf("%v; sent %v and %v", r.err, k.nodes[3].got(), k.nodes[2].got())
	}
}

// Why: a batch told refused is sent again by its caller. It is not refused once an attempt that a
// node took ended without an outcome, though that attempt went on alone, and is given up as another
// is refused.
func TestModelARefusalDoesNotHideAnAttemptGivenUp(t *testing.T) {
	k := newFollowers(t, 4)
	cl, g := k.connect(), &gate{}
	k.say(0, ackByID) // (its id is not there)
	k.slow(1, time.Minute)
	k.elect(2, 2, 2, 3)
	k.say(2, 4)
	k.say(3, 4)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not refused", func() bool { return len(k.nodes[2].got()) == 1 })
	time.Sleep(20 * time.Millisecond)
	k.nodes[1].kill()
	if r := <-one; !errors.Is(r.err, ErrOutcomeUnknown) || errors.Is(r.err, ErrRefused) {
		t.Fatal(r.err)
	}
}

// Why: nor is it by a refusal that comes after its outcome was found unknown; nor where the ack
// that did not tell was damaged.
func TestModelARefusalDoesNotReplaceAnOutcomeUnknown(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(1, 2), &gate{}
	cl.follow.names.Store(0)
	k.slow(0, time.Minute)
	k.elect(2, 2, 1, 2)
	k.nodes[0].set(func(f *follower) { f.follows = &said{nobody, 1} })
	k.say(1, 4)
	k.say(2, 4)
	k.slow(2, 300*time.Millisecond)
	one := sends(t, cl, g, 0, 0, 0)
	eventually(t, "not moved", func() bool { return len(k.nodes[2].got()) == 1 })
	k.nodes[0].kill()
	if r := <-one; !errors.Is(r.err, ErrOutcomeUnknown) || errors.Is(r.err, ErrRefused) {
		t.Fatal(r.err)
	}
	k = newFollowers(t, 2)
	k.say(0, ackByID) // (its id is not there)
	k.say(1, 4)
	if r := <-sends(t, k.connect(), &gate{}, 0, 0, 0); !errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatal(r.err)
	}
}

// Why: an append past its deadline as it had passed over an old node is of an outcome unknown so
// far, not of the old node's error: that would settle it, though another node took it.
func TestModelADeadlineAfterAnOldNodeIsNotTheOldNodesError(t *testing.T) {
	k := newFollowers(t, 2)
	k.say(0, 3)
	k.nodes[1].set(func(f *follower) { f.old = true })
	cl := k.connect(0)
	cl.AppendDeadline = 300 * time.Millisecond
	// (it is out at node 0, which leaves it no other)
	free := func(node int) (bool, error) { return node == 1, nil }
	err := cl.appendQueued(context.Background(), time.Now(), 0, 0, mustBatch(t), 1, nil, free, &tries{})
	if err == nil || errors.Is(err, ErrOldProtocol) {
		t.Fatal(err)
	}
}

// Why: whatever the order in which a batch's attempts end, and however each does, once one that may
// have been sent ended without an outcome, or is out still, the batch is stored or its outcome is
// unknown: told refused, its caller would store it twice. Nor does an attempt say then that nothing
// was sent; and where nothing was, a dial that failed leaves no outcome unknown (R5). The test is the
// nodes, on connections it answers by hand, and moves the home at any time.
func TestPropsABatchThatMayBeStoredIsNeverToldRefused(t *testing.T) {
	old := newFollowers(t, 1).nodes[0]
	old.set(func(f *follower) { f.old = true })
	const seeds = 400
	var refused, unknown, stored, unsent atomic.Int64
	t.Run("runs", func(t *testing.T) {
		for seed := range uint64(seeds) {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				rnd := rand.New(rand.NewPCG(seed, 36))
				const nodes = 4
				var addrs []string
				for range nodes { // (dialled again, it refuses, or is of an old protocol)
					addrs = append(addrs, []string{"tcp://127.0.0.1:1", "tcp://" + old.addr}[rnd.IntN(2)])
				}
				cl, err := Connect(addrs, "tok")
				if err != nil {
					t.Fatal(err)
				}
				defer cl.Close()
				cl.RPCTimeout = time.Minute
				if rnd.IntN(4) == 0 {
					cl.AppendDeadline = 40 * time.Millisecond
				}
				var conns [nodes]*conn
				open := func(i int) {
					nc, far := net.Pipe()
					t.Cleanup(func() { nc.Close(); far.Close() })
					conns[i] = &conn{nc: nc, pending: map[uint64]request{}, nextID: 1,
						done: make(chan struct{}), wake: make(chan struct{}, 1)}
					cl.at(i).c.Store(conns[i])
				}
				for i := range nodes {
					if rnd.IntN(4) > 0 {
						open(i)
					}
				}
				if rnd.IntN(4) > 0 {
					cl.follow.heard(true)
				}
				// the appends sent to node i and not answered
				out := func(i int) (ids []uint64) {
					if c := conns[i]; c != nil {
						c.mu.Lock()
						defer c.mu.Unlock()
						for _, f := range c.wq {
							if _, ok := c.pending[f.id]; ok && f.kind == kindAppend {
								ids = append(ids, f.id)
							}
						}
					}
					return ids
				}
				p := cl.Producer("s", "w")
				p.asked = true
				p.home = rnd.IntN(nodes)
				p.Send(0, nil, []byte("x"))
				if err := p.Flush(context.Background()); err != nil {
					t.Fatal(err)
				}
				may, closed := false, false // an attempt that was sent ended otherwise than refused
				// the same since it was last sent again; and what was out then, of the sendings before
				lately, before := false, map[[2]uint64]bool{}
				ofBefore := func(i int, id uint64) bool { return before[[2]uint64{uint64(i), id}] }
				var did []string
				for step := 0; ; step++ {
					select {
					case err := <-p.Oldest():
						for i := range nodes {
							for _, id := range out(i) {
								if err != nil {
									may, did = true, append(did, fmt.Sprintf("%d is out", i))
									lately = lately || !ofBefore(i, id)
									before[[2]uint64{uint64(i), id}] = true
								}
							}
						}
						if errors.As(err, new(notSent)) {
							if unsent.Add(1); lately {
								t.Fatalf("told %v after %v", err, did)
							}
						}
						if err = p.Reaped(err); errors.Is(err, ErrStillInFlight) {
							lately = false
							if did = append(did, "sent again"); errors.As(err, new(notSent)) {
								t.Fatalf("sent again, and told %v", err)
							}
							continue
						}
						not := errors.Is(err, ErrRefused) || errors.Is(err, ErrOldProtocol)
						if not && may && !errors.Is(err, ErrOutcomeUnknown) {
							t.Fatalf("told %v after %v", err, did)
						}
						if errors.Is(err, ErrOutcomeUnknown) && !may && !closed {
							t.Fatalf("nothing sent is without an outcome, and told %v after %v", err, did)
						}
						switch {
						case err == nil:
							stored.Add(1)
						case errors.Is(err, ErrOutcomeUnknown):
							unknown.Add(1)
						default:
							refused.Add(1)
						}
						return
					case <-time.After(time.Duration(rnd.IntN(3)) * time.Millisecond):
					}
					i, what := rnd.IntN(nodes), rnd.IntN(12)
					if step > 60 && what > 1 { // (to an end)
						what = 2
						if step > 300 {
							did, closed = append(did, "closed"), true
							cl.Close()
						}
					}
					ids := out(i)
					switch {
					case what == 0: // the home moves
						p.gate.mu.Lock()
						if cl.leads() && p.gate.count > 0 {
							p.gate.move(i)
							p.gate.flush(cl)
							did = append(did, fmt.Sprintf("home %d", i))
						}
						p.gate.mu.Unlock()
					case what == 1 && conns[i] != nil: // its connection closes
						c := conns[i]
						conns[i] = nil
						for _, id := range ids {
							may, lately = true, lately || !ofBefore(i, id)
						}
						did = append(did, fmt.Sprintf("%d lost", i))
						c.fail(io.EOF)
					case len(ids) > 0:
						id := ids[rnd.IntN(len(ids))]
						body := []byte{ackByID | 4, 1}
						switch {
						case what < 7:
						case what < 9:
							body, may = []byte{ackByID | 3, 1}, true
						case what == 9:
							body, may = nil, true // (damaged)
						case what == 10:
							body, may = []byte{ackByID, 1}, true
						default:
							continue
						}
						if body == nil || body[0] != ackByID|4 {
							lately = lately || !ofBefore(i, id)
						}
						body = append(body, make([]byte, 6)[:min(6, 3*len(body))]...)
						did = append(did, fmt.Sprintf("%d answers %v", i, body))
						c := conns[i]
						c.heard.Add(1)
						c.mu.Lock()
						r := c.pending[id]
						delete(c.pending, id)
						c.mu.Unlock()
						if r.answer != nil {
							r.answer(frame{kindAck, body}, nil)
						}
					}
				}
			})
		}
	})
	t.Logf("%d refused, %d unknown, %d stored; %d not sent", refused.Load(), unknown.Load(), stored.Load(), unsent.Load())
	if min(refused.Load(), unknown.Load(), stored.Load(), unsent.Load()) < seeds/50 {
		t.Fatal("the runs reach too little")
	}
}

// Why: a producer far behind stays so if each append it begins, or has answered, costs a walk of all
// that wait: it costs as much behind 50,000 as behind few, and so does the timer's look at them.
func TestModelAnAppendCostsTheSameHoweverManyWait(t *testing.T) {
	const ops = 100
	rounds := func(leads bool, waiting int) (least [4]time.Duration) {
		cl, err := Connect([]string{"tcp://127.0.0.1:1", "tcp://127.0.0.1:2"}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		cl.AppendDeadline = time.Hour
		nc, far := net.Pipe()
		defer far.Close()
		cl.at(0).c.Store(&conn{nc: nc, pending: map[uint64]request{}, nextID: 1,
			done: make(chan struct{}), wake: make(chan struct{}, 1)})
		if leads {
			cl.follow.heard(true)
		}
		g, body := &gate{}, mustBatch(t)
		send := func() *outgoing {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.send(cl, 0, 1, body, make(chan error, 1))
			return g.out[len(g.out)-1]
		}
		stored := func(o *outgoing) {
			o.take(answer{f: frame{kindAck, []byte{ackByID, 0, 0, 0, 0, 0, 0, 0}}}, g.count)
		}
		var out []*outgoing
		for range waiting {
			out = append(out, send())
		}
		for round := range 20 {
			for k, op := range []func(){
				func() { out = append(out, send()) },
				func() { stored(out[0]); out = out[1:] }, // the oldest stored
				func() { g.watch(cl) },
				func() { stored(send()) }, // the youngest stored
			} {
				from := time.Now()
				for range ops {
					op()
				}
				if d := time.Since(from); round == 0 || d < least[k] {
					least[k] = d
				}
			}
		}
		g.mu.Lock()
		g.forget() // (or each would go on by itself at the client's end)
		g.mu.Unlock()
		return least
	}
	for _, leads := range []bool{true, false} {
		few, many := rounds(leads, 2*ops), rounds(leads, 50_000)
		t.Logf("leads %v: %v behind few, %v behind 50,000 (begun, stored, looked at, begun and stored)", leads, few, many)
		for k := range few {
			if many[k] > 5*few[k] {
				t.Errorf("leads %v, step %d: %v behind few, %v behind 50,000", leads, k, few[k], many[k])
			}
		}
	}
}

// Why (rule 6): so does a home that stored before any node named a leader.
func TestModelAHomeFromBeforeAnyLeaderStays(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.follow.names.Store(0)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	cl.follow.heard(true)
	g.mu.Lock()
	g.start(cl, 1)
	g.mu.Unlock()
	r := <-sends(t, cl, g, 1, 0, 1)
	if at, n := g.homeNow(); r.err != nil || at != 0 || n != 1 {
		t.Fatalf("%v; home %d, the %d-th", r.err, at, n)
	}
}

// Why (rule 6): a home stays because it stored an append itself. One whose appends another node
// stored did not, whether or not a pause has made the gate forget those since: the first node a
// leader's list names is the home.
func TestModelAHomeWhoseAppendsAnotherNodeStoredIsNotKept(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.follow.names.Store(0)
	k.freeze(0)
	_ = sends(t, cl, g, 0, 0, 0)
	g.mu.Lock()
	now := time.Now()
	g.stored.store(false, now, now) // (a hedge's ack, from node 2)
	cl.follow.heard(true)
	g.start(cl, 1)
	at := g.at
	g.mu.Unlock()
	if at != 1 {
		t.Fatalf("home %d", at)
	}
}

// Why: where no node names a leader, a producer's appends going to another node is a move too: what
// another node took at the one before says nothing of it (kept, once the nodes name a leader its
// appends were late at once).
func TestModelAnUnledMoveForgetsWhatAnotherNodeTook(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.follow.names.Store(0)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
	g.mu.Lock()
	now := time.Now()
	g.stored.store(false, now, now)
	g.mu.Unlock()
	k.freeze(1) // (what it is told when it answers says nothing of this)
	_ = sends(t, cl, g, 1, 0, 1)
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.stored.elsewhere.IsZero() || !g.stored.took.IsZero() {
		t.Fatalf("%+v", g.stored)
	}
}

// Why (rule 6): a producer that no node told where its stream is asks again once an append was
// stored. Its home, which works, stays, whatever the list says then.
func TestModelALaterNodeListDoesNotMoveAHomeThatStored(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect()
	k.elect(1, 2, 1, 2)
	k.freeze(0)
	given, stop := context.WithCancel(context.Background())
	stop()
	p, ctx := (*Producer)(nil), context.Background()
	for i := 0; p == nil || !p.unsaid; i++ {
		p = cl.Producer("s", fmt.Sprint("w", i))
		p.Send(0, nil, []byte("x"))
		if err := p.Flush(given); err != nil { // (it waits for no answer: one may be there at once)
			t.Fatal(err)
		}
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	was, homes := p.gate.homeNow()
	p.gate.mu.Lock()
	if was == 0 || !p.unsaid {
		t.Fatalf("home %d, told %v", was, !p.unsaid)
	}
	p.gate.mu.Unlock()
	p.Send(0, nil, []byte("y"))
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// (nor there and back)
	if at, n := p.gate.homeNow(); at != was || n != homes || p.unsaid {
		t.Fatalf("home %d, then %d, %d later (told %v)", was, at, n-homes, !p.unsaid)
	}
}

// Why: a request whose caller has no time left by when its frame is written ends alone: the producers'
// appends on that connection, which works, go on.
func TestModelARequestOutOfTimeClosesNoConnection(t *testing.T) {
	k := newFollowers(t, 1)
	cl := k.connect()
	c := cl.at(0).open()
	ctx, stop := context.WithDeadline(context.Background(), time.Now())
	defer stop()
	for range 20 {
		if _, err := cl.call(ctx, 0, kindControl, []byte(`{"op":"nodes","stream":"s"}`)); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if cl.at(0).open() != c {
		t.Fatal(c.err)
	}
}

// Why: a read that the node is slow to answer says nothing of the producers whose home it is: the
// connection takes no new request, but the appends on it are answered there, and the home stays.
func TestModelASlowReadDoesNotMoveAHome(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g, idle := k.connect(), &gate{}, &gate{}
	cl.RPCTimeout = 400 * time.Millisecond
	if r := <-sends(t, cl, idle, 0, 1, 0); r.err != nil {
		t.Fatal(r.err)
	}
	c := cl.at(0).open()
	k.nodes[0].set(func(f *follower) { f.slow, f.slowReads = 0, time.Minute })
	read := make(chan error, 1)
	go func() {
		_, err := cl.call(context.Background(), 0, kindControl, []byte(`{"op":"nodes","stream":"s"}`))
		read <- err
	}()
	time.Sleep(365 * time.Millisecond)
	k.slow(0, 60*time.Millisecond)
	one := sends(t, cl, g, 0, 0, 0)
	if err := <-read; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if cl.at(0).open() == c {
		t.Fatal("not let go")
	}
	r := <-one
	at, n := g.homeNow()
	if r.err != nil || at != 0 || n != 1 || len(k.nodes[1].got())+len(k.nodes[2].got()) != 0 || len(k.nodes[0].got()) != 2 {
		t.Fatalf("%v; home %d, the %d-th; sent %v", r.err, at, n, k.nodes[0].got())
	}
	eventually(t, "left open", c.closed)
	// (one that had nothing on its way dials the same node)
	r = <-sends(t, cl, idle, 0, 1, 1)
	if at, n := idle.homeNow(); r.err != nil || at != 0 || n != 1 {
		t.Fatalf("%v; idle home %d, the %d-th", r.err, at, n)
	}
}

// Why: a connection let go is closed once nothing waits on it, and by the client's Close at the
// latest: on no link, nothing else would.
func TestModelAConnectionLetGoIsClosedWithTheClient(t *testing.T) {
	k := newFollowers(t, 1)
	k.slow(0, time.Minute)
	cl, g := k.connect(), &gate{}
	cl.RPCTimeout = time.Minute
	one := sends(t, cl, g, 0, 0, 0)
	c := cl.at(0).open()
	cl.letGo(0, c, errNoAnswer)
	if c.closed() || cl.at(0).open() != nil {
		t.Fatal("closed under an append, or not let go")
	}
	cl.Close()
	eventually(t, "left open", c.closed)
	if r := <-one; r.err == nil {
		t.Fatal("stored")
	}
}

// Why: an operator's "for ever" is the longest duration there is: added to a time, it must not come
// out as one long past, or every append would end at once.
func TestModelADeadlineForEverIsNone(t *testing.T) {
	for _, leads := range []bool{true, false} {
		k, st := newFollowers(t, 3), watchStalls(t)
		cl, g := k.connect(), &gate{}
		cl.RPCTimeout, cl.AppendDeadline = math.MaxInt64, math.MaxInt64
		if leads {
			k.freeze(0)
			k.elect(1, 2, 1, 2)
		} else {
			cl.follow.names.Store(0)
			k.say(0, 3)
		}
		st.within(t, <-sends(t, cl, g, 0, 0, 0), 200*time.Millisecond)
	}
	k := newFollowers(t, 1)
	cl, g := k.connect(), &gate{}
	cl.RPCTimeout, cl.AppendDeadline = math.MaxInt64, math.MaxInt64
	k.slow(0, 100*time.Millisecond)
	if r := <-sends(t, cl, g, 0, 0, 0); r.err != nil {
		t.Fatal(r.err)
	}
}

// Why: a process held up past a timeout finds the timer and the answer both due as it goes on: what
// is in the socket is read first, or a node that answered would be left as silent.
func TestModelAnAnswerInTheSocketIsReadBeforeItsTimeout(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for range 50 {
		nc, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		far, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		c := &conn{nc: nc, pending: map[uint64]request{}, nextID: 1, done: make(chan struct{}), wake: make(chan struct{}, 1)}
		got := make(chan error, 1)
		c.begin(kindControl, nil, time.Now().Add(-time.Second), func(_ frame, err error) { got <- err })
		b := encodeFrame(kindControlResp, 1, nil)
		far.Write(b)
		go c.writeLoop() // (the process goes on)
		time.Sleep(100 * time.Microsecond)
		go c.readLoop()
		if err := <-got; err != nil || c.closed() {
			t.Fatalf("%v; closed %v", err, c.closed())
		}
		// (what has no answer is told so still)
		c.begin(kindControl, nil, time.Now().Add(-time.Second), func(_ frame, err error) { got <- err })
		if err := <-got; err != errNoAnswer {
			t.Fatal(err)
		}
		c.fail(net.ErrClosed)
		far.Close()
	}
}

// Why: no leader named, a batch whose deadline comes before its node's timeout is sent again by its
// producer: to that silent node each time, it would never be stored.
func TestModelABatchSentAgainAtItsDeadlineGoesRoundTheNodes(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect()
	cl.follow.names.Store(0)
	for i := range 3 {
		k.nodes[i].set(func(f *follower) { f.follows = nil })
	}
	cl.RPCTimeout, cl.AppendDeadline = 100*time.Millisecond, 60*time.Millisecond
	p := cl.Producer("s", "w0")
	p.asked = true
	k.slow(0, time.Minute)
	k.slow(1, time.Minute)
	flushes(t, p, 4)
	for end := time.Now().Add(3 * time.Second); len(p.inFlight) > 0; {
		if err := p.Reaped(<-p.Oldest()); err != nil && !errors.Is(err, ErrStillInFlight) || time.Now().After(end) {
			t.Fatalf("%v; %v, %v and %v", err, k.nodes[0].got(), k.nodes[1].got(), k.nodes[2].got())
		}
	}
}

// Why: nodes that name each other have a home go to and fro as fast as they answer, all that waits
// sent again each time: a home that has just moved waits before they are asked for it again. The
// first move does not wait.
func TestModelNodesThatNameEachOtherAreNotSentAnAppendWithoutEnd(t *testing.T) {
	k := newFollowers(t, 3)
	cl, g := k.connect(), &gate{}
	cl.AppendWindow = 0 // (or all but eight sends a node wait here, unseen, for as long as they do)
	k.elect(nobody, 2, 0)
	k.elect(1, 1, 1)
	k.elect(0, 2, 2)
	for i := range 3 {
		k.slow(i, time.Minute)
	}
	sends(t, cl, g, 0, 0, 0)
	time.Sleep(time.Second)
	n := 0
	for _, f := range k.nodes {
		n += len(f.got())
	}
	if _, homes := g.homeNow(); n > 22 || homes > 22 || homes < 3 {
		t.Fatalf("sent %d times in a second, to %d homes", n, homes)
	}
}

// Why: a connection that is dead alone, its node at work, is found so by requests that each wait
// less than the timeout too, or every read of a caller in a hurry fails there for good. Heard, it
// stays, however many of them it fails.
func TestModelADeadConnectionIsLetGoHoweverShortTheRequestsOnIt(t *testing.T) {
	for _, mute := range []bool{true, false} {
		k := newFollowers(t, 3)
		cl := k.connect()
		cl.RPCTimeout = 400 * time.Millisecond
		c := cl.at(0).open()
		if mute {
			l, err := net.Listen("tcp", "127.0.0.1:0") // (accepted by the kernel, never answered)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			nc, err := net.Dial("tcp", l.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			c = newConn(nc)
			defer c.fail(net.ErrClosed)
			cl.at(0).c.Store(c)
		} else {
			k.slow(0, time.Minute)
		}
		from := time.Now()
		for time.Since(from) < 700*time.Millisecond {
			ctx, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
			cl.call(ctx, 0, kindAppend, encodeAppend(1, mustBatch(t)))
			stop()
			if !mute {
				if _, err := cl.call(context.Background(), 0, kindControl, []byte(`{"op":"nodes","stream":"s"}`)); err != nil {
					t.Fatal(err)
				}
			}
			if gone := cl.at(0).c.Load() != c; gone && (!mute || time.Since(from) < 390*time.Millisecond) {
				t.Fatalf("mute %v: let go after %v", mute, time.Since(from))
			}
		}
		if mute == (cl.at(0).c.Load() == c) {
			t.Fatalf("mute %v: let go %v", mute, !mute)
		}
	}
	// (idle time is not time it was waited on)
	k := newFollowers(t, 1)
	cl := k.connect()
	cl.RPCTimeout = 200 * time.Millisecond
	k.slow(0, time.Minute)
	c := cl.at(0).open()
	waited := time.Duration(0) // (this process may stall)
	for range 2 {
		from := time.Now()
		ctx, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
		cl.call(ctx, 0, kindAppend, encodeAppend(1, mustBatch(t)))
		stop()
		waited += time.Since(from)
		time.Sleep(250 * time.Millisecond)
	}
	if cl.at(0).open() != c && waited < cl.RPCTimeout {
		t.Fatal("let go though hardly waited on")
	}
}

// flushes has p send `n` batches of one event, each on its way beside those before it: one of
// another codec does not join the batch held.
func flushes(t *testing.T, p *Producer, n int) {
	t.Helper()
	for range n {
		p.SetCompression(p.codec == Uncompressed)
		p.Send(0, nil, []byte("x"))
		if err := p.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// Why: a producer goes on in a new epoch after a refusal, and the batches of the old one are told
// refused already: a home that moves must not send them again.
func TestModelAProducersRefusedEpochDoesNotMove(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect()
	p := cl.Producer("s", "w0")
	k.say(0, 2)
	k.slow(0, 200*time.Millisecond)
	flushes(t, p, 1)
	eventually(t, "not sent", func() bool { return len(k.nodes[0].got()) == 1 })
	k.slow(0, time.Minute)
	flushes(t, p, 4)
	eventually(t, "the younger not sent", func() bool { return len(k.nodes[0].got()) >= 3 })
	if err := p.Reaped(<-p.Oldest()); !errors.Is(err, ErrRefused) {
		t.Fatal(err)
	}
	k.nodes[0].kill()
	eventually(t, "not moved", func() bool { at, _ := p.gate.homeNow(); return at == 1 })
	time.Sleep(50 * time.Millisecond)
	if got := k.nodes[1].got(); len(got) != 0 {
		t.Fatalf("sent %v again", got)
	}
	k.say(0, 0)
	flushes(t, p, 1)
	for len(p.inFlight) > 1 {
		p.Reaped(<-p.Oldest())
	}
	if err := p.Reaped(<-p.Oldest()); err != nil || !slices.Equal(k.nodes[1].got(), seqs(0, 1)) {
		t.Fatalf("%v; sent %v", err, k.nodes[1].got())
	}
}

// Why: a batch sent again at its deadline is its producer's oldest still: a move that sent it after
// the younger ones would have the node take them out of order.
func TestModelAProducersOldestBatchSentAgainMovesFirst(t *testing.T) {
	k := newFollowers(t, 3)
	cl := k.connect()
	cl.AppendDeadline = 500 * time.Millisecond
	p := cl.Producer("s", "w0")
	k.slow(0, time.Minute)
	flushes(t, p, 1)
	time.Sleep(300 * time.Millisecond)
	flushes(t, p, 4)
	if err := p.Reaped(<-p.Oldest()); !errors.Is(err, ErrStillInFlight) {
		t.Fatal(err)
	}
	k.nodes[0].kill()
	eventually(t, "not sent", func() bool { return len(k.nodes[1].got()) >= 4 })
	if got := k.nodes[1].got()[:4]; !slices.Equal(got, seqs(0, 4)) {
		t.Fatalf("sent %v", got)
	}
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// bare is a connection that goes nowhere: what is sent on it stays in its queue.
func bare() *conn {
	return &conn{pending: map[uint64]request{}, done: make(chan struct{}), wake: make(chan struct{}, 1), nextID: 1}
}

// Why: a gate looks at the appends from the first that may be due only. After every step, what it sent
// each node is what a plain list says is due there, in order and once, and the same appends wait.
func TestPropsAGateSendsWhatAPlainListWould(t *testing.T) {
	for seed := range uint64(3000) {
		r := rand.New(rand.NewPCG(seed, 9))
		cl := &Client{links: make([]link, 2), addrs: []string{"a", "b"}}
		cl.ctx, cl.stop = context.WithCancel(context.Background())
		cl.follow.heard(true)
		cs := []*conn{bare(), bare()}
		for i := range cs {
			cl.links[i].c.Store(cs[i])
		}
		g := &gate{}
		g.timer = time.AfterFunc(time.Hour, func() {})
		type ref struct {
			o   *outgoing
			due bool
		}
		var live []*ref
		var want [2][]uint32
		id := uint32(0)
		held := false
		flush := func() {
			if held {
				return
			}
			for _, x := range live {
				if x.due {
					x.due = false
					want[g.at] = append(want[g.at], binary.LittleEndian.Uint32(x.o.body))
				}
			}
		}
		for step := range 60 {
			g.mu.Lock()
			op := r.IntN(12)
			switch {
			case op < 5: // send, or send again as the oldest
				o := &outgoing{cl: cl, g: g, epoch: g.epoch, body: binary.LittleEndian.AppendUint32(nil, id), ch: make(chan error, 1), start: time.Now()}
				id++
				x := &ref{o, true}
				g.give(o)
				live = append(live, x)
				flush()
				if op == 0 {
					g.oldest()
					live = append([]*ref{x}, live[:len(live)-1]...)
				}
			case op < 9 && len(live) > 0:
				k := r.IntN(len(live))
				if r.IntN(2) == 0 {
					k = 0
				}
				g.finish(live[k].o, nil, true)
				live = slices.Delete(live, k, k+1)
			case op == 9:
				held = r.IntN(2) == 0
				g.move(1 - g.at)
				if g.count == 1 {
					g.turn = g.at
				}
				if held { // (dialled: nothing leaves yet)
					g.rest, g.dials = time.Hour, true
				}
				for _, x := range live {
					x.due = x.o.refused == nil
				}
				g.flush(cl)
				flush()
			case op == 10 && held:
				held, g.rest, g.dials = false, 0, false
				g.flush(cl)
				flush()
			case op == 11 && len(live) > 0:
				if r.IntN(4) == 0 {
					g.forget()
					live = nil
				} else {
					x := live[r.IntN(len(live))]
					x.o.flying = []attempt{{home: 1 << 40}}
					x.o.refuse(errors.New("no"))
					x.due = false
				}
			}
			if g.head < 0 || g.head > g.sent || g.sent > len(g.out) || len(g.out) > 0 && (g.head == len(g.out) || g.out[g.head].done) {
				t.Fatalf("seed %d step %d: head %d sent %d of %d", seed, step, g.head, g.sent, len(g.out))
			}
			var its []*outgoing
			for i, o := range g.out[g.head:] {
				if o.due && g.head+i < g.sent {
					t.Fatalf("seed %d step %d: a due append before sent", seed, step)
				}
				if !o.done {
					its = append(its, o)
				}
			}
			if !slices.EqualFunc(its, live, func(o *outgoing, x *ref) bool { return o == x.o && o.due == x.due }) {
				t.Fatalf("seed %d step %d: waits for other appends", seed, step)
			}
			for i, c := range cs {
				var got []uint32
				for _, f := range c.wq {
					got = append(got, binary.LittleEndian.Uint32(f.body))
				}
				if !slices.Equal(got, want[i]) {
					t.Fatalf("seed %d step %d: node %d sent %v, want %v", seed, step, i, got, want[i])
				}
			}
			g.mu.Unlock()
		}
		g.timer.Stop()
		cl.stop()
	}
}
