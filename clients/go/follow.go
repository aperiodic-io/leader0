package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// A producer's appends go to their home, and move off one that stops answering to the leader that
// another node names (controlResp.Follows): rule R21 of clients/ARCHITECTURE.md, the Follow model
// (crates/models/src/follow.rs), and what crates/wire/src/client/follow.rs does. Where no node says
// whom it follows, each append goes on by itself (Client.appendQueued).

const (
	// lateAfter is how long a home's appends wait, none of them stored, before it and another node
	// are asked whom they follow; and how long after each ask the next.
	lateAfter = 50 * time.Millisecond
	// answersMs is how long (ms) the home is given to answer an ask before it is taken for silent;
	// askedNext how long a node has to say where a stream is before the next is asked too.
	answersMs = 25
	askedNext = 25 * time.Millisecond
	// leaderless is how long nodes that say nothing of a leader are not asked again.
	leaderless = 10 * time.Second
	// nobody is the leader of a node that follows none.
	nobody = -1
)

// said is whom a node says it follows: the leader by its index here, or nobody; and the node's term.
type said struct {
	leader int
	term   uint64
}

// asking is what the asks of one home gave, with no clock and no connection of its own: whom to
// ask next, and where its appends go. Times are ms on any one clock. Every SDK has it, held to the
// runs of clients/conformance/follow.json.
type asking struct {
	home, other int
	// when the home was asked last, and whether it answered that in time
	asked    int64
	answered bool
	// what the home said last (nil: nothing of a leader), and when
	its   *said
	itsAt int64
	// the leader another node named last, and when
	named   *said
	namedAt int64
}

func newAsking(home int) *asking {
	return &asking{home: home, other: home, asked: math.MinInt64}
}

// ask asks the home at `now`, and one other of the n nodes, the next in turn: which.
func (a *asking) ask(now int64, n int) int {
	a.asked, a.answered = now, false
	a.other = nextOf(a.other, a.home, n)
	return a.other
}

// nextOf is the node after `last` in turn, of n, `but` passed over.
func nextOf(last, but, n int) int {
	to := (last + 1) % n
	if to == but {
		to = (to + 1) % n
	}
	return to
}

// said takes node i's answer at `now` to what it was asked at `asked` (nil: it says nothing of a
// leader).
func (a *asking) said(i int, asked, now int64, s *said) {
	if i == a.home {
		a.answered = a.answered || a.asked == asked && now <= asked+answersMs
		a.its, a.itsAt = s, now
	} else if s != nil && s.leader != nobody {
		a.named, a.namedAt = s, now
	}
}

// to is the leader that the appends whose home this is since `since` go to at `now`, or nobody if
// they stay. What was said before that is forgotten.
func (a *asking) to(now, since int64) int {
	if a.named == nil || a.namedAt < since || a.named.leader == a.home {
		return nobody
	}
	silent := a.asked >= since && !a.answered && now >= a.asked+answersMs
	worse := a.its != nil && a.itsAt >= since && (a.its.leader == nobody || a.its.term < a.named.term)
	if silent || worse {
		return a.named.leader
	}
	return nobody
}

// following is what the producers of a client share of whom its nodes follow.
type following struct {
	// when a node last said whom it follows, and when one last said nothing of it (clock; 0: never)
	names, nothing atomic.Int64
	mu             sync.Mutex
	// the nodes learnt from others' answers, after those the client was given (Client.at)
	learnt atomic.Pointer[[]*link]
	// the producers whose appends wait at a node, by the node: they share its asks
	asks map[int]*waiting
}

// waiting is the producers that wait at one node, and a bell for one more.
type waiting struct {
	gates []*gate
	more  chan struct{}
}

var started = time.Now()

// clock is the time since the process started, never 0.
func clock() int64 { return int64(time.Since(started)) + 1 }

// heard takes that a node answered where a stream is, with whom it follows or without.
func (f *following) heard(follows bool) {
	if follows {
		f.names.Store(clock())
	} else {
		f.nothing.Store(clock())
	}
}

// leads is whether the nodes say whom they follow: one did lately, or was the last to answer.
func (cl *Client) leads() bool {
	n := cl.follow.names.Load()
	return n != 0 && (n >= cl.follow.nothing.Load() || clock()-n < int64(leaderless))
}

// unasked is how long the nodes are not asked yet: they were lately, and none names a leader.
func (cl *Client) unasked() time.Duration {
	n := cl.follow.nothing.Load()
	if n == 0 || cl.leads() {
		return 0
	}
	return max(leaderless-time.Duration(clock()-n), 0)
}

// at is node i's link: one the client was given, or one learnt.
func (cl *Client) at(i int) *link {
	if i < len(cl.links) {
		return &cl.links[i]
	}
	return (*cl.follow.learnt.Load())[i-len(cl.links)]
}

// count is how many nodes the client has, those learnt included.
func (cl *Client) count() int {
	if l := cl.follow.learnt.Load(); l != nil {
		return len(cl.links) + len(*l)
	}
	return len(cl.links)
}

// members is where each of the nodes `ms` is here, as node i has them, learnt if it is new (-1:
// its address does not read). By its id: a node may be known here by another address than the
// others have. One that is not connected there may have moved, and is looked for at the address it
// has now.
func (cl *Client) members(i int, ms []member) []int {
	cl.follow.mu.Lock()
	defer cl.follow.mu.Unlock()
	var its []int
	for _, m := range ms {
		at, n := -1, cl.count()
		if m.Addr == "" {
			at = i // (the node itself)
		}
		for k := 0; k < n && at < 0; k++ {
			if l := cl.at(k); l.id != nil && *l.id == m.ID && (l.addr == m.Addr || l.open() != nil) {
				at = k
			}
		}
		for k := 0; k < n && at < 0; k++ {
			if cl.at(k).addr == m.Addr {
				at = k
			}
		}
		if at < 0 && isAddr(m.Addr) {
			var l []*link
			if had := cl.follow.learnt.Load(); had != nil {
				l = slices.Clone(*had)
			}
			l = append(l, &link{addr: m.Addr})
			cl.follow.learnt.Store(&l)
			at = n
		}
		its = append(its, at)
		if at < 0 {
			continue
		}
		for k := range cl.count() {
			if l := cl.at(k); l.id != nil && *l.id == m.ID {
				l.id = nil
			}
		}
		cl.at(at).id = &m.ID
	}
	return its
}

// whom is whom node i follows, as its answer r says (nil: nothing of a leader).
func (cl *Client) whom(i int, r controlResp) *said {
	if r.Follows == nil {
		return nil
	}
	s := &said{nobody, r.Follows.Term}
	for k, at := range cl.members(i, r.Nodes) {
		if l := r.Follows.Leader; l != nil && r.Nodes[k].ID == *l {
			s.leader = at
		}
	}
	return s
}

// dialling is one dial of a node that all who need its connection wait for.
type dialling struct {
	done chan struct{}
	c    *conn
	err  error
}

// linkShared is link, but one that comes while another dials goes by how that dial ends: those that
// wait for a silent node would each dial it again, one after another.
func (cl *Client) linkShared(ctx context.Context, i int) (*conn, error) {
	l := cl.at(i)
	if c := l.open(); c != nil {
		return c, nil
	}
	cl.follow.mu.Lock()
	f := l.flies
	if f == nil {
		f = &dialling{done: make(chan struct{})}
		l.flies = f
		go func() {
			f.c, f.err = cl.link(cl.ctx, i, time.Now().Add(cl.rpcTimeout()))
			cl.follow.mu.Lock()
			l.flies = nil
			cl.follow.mu.Unlock()
			close(f.done)
		}()
	}
	cl.follow.mu.Unlock()
	select {
	case <-f.done:
		return f.c, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// nodesAt asks node i where a stream is. An error with a frame is a refusal.
func (cl *Client) nodesAt(i int, question []byte) (controlResp, frame, error) {
	c, err := cl.linkShared(cl.ctx, i)
	if err != nil {
		return controlResp{}, frame{}, err
	}
	full := time.Now().Add(cl.rpcTimeout())
	heard := c.heard.Load()
	f, err := c.call(cl.ctx, full, kindControl, question)
	if err != nil {
		if c.silent(heard, full) {
			cl.letGo(i, c, err)
		}
		return controlResp{}, f, err
	}
	var r controlResp
	if f.kind != kindControlResp {
		return r, f, fmt.Errorf("leader0: unexpected frame kind %d", f.kind)
	}
	if err := json.Unmarshal(f.body, &r); err != nil {
		return r, f, err
	}
	if r.Op != "nodes" {
		return r, f, fmt.Errorf("leader0: unexpected %s response", r.Op)
	}
	cl.follow.heard(r.Follows != nil)
	return r, f, nil
}

// whereIs asks where `stream` is, the nodes in turn from `start`, the next once one failed or
// after askedNext without an answer: the node that answered first, and its answer.
func (cl *Client) whereIs(ctx context.Context, stream string, start int) (int, controlResp, error) {
	question, err := json.Marshal(control{Op: "nodes", Stream: stream})
	if err != nil {
		return 0, controlResp{}, err
	}
	type reply struct {
		node int
		r    controlResp
		err  error
	}
	n := len(cl.addrs)
	replies := make(chan reply, n)
	ask := func(node int) {
		r, _, err := cl.nodesAt(node, question)
		replies <- reply{node, r, err}
	}
	for asked, out := 0, 0; ; {
		var next <-chan time.Time
		if asked < n {
			go ask((start + asked) % n)
			asked, out = asked+1, out+1
			next = time.After(askedNext)
		}
		select {
		case a := <-replies:
			if out--; a.err == nil {
				return a.node, a.r, nil
			}
			if asked == n && out == 0 {
				return 0, controlResp{}, fmt.Errorf("leader0: no node answered: %w", a.err)
			}
		case <-next:
		case <-ctx.Done():
			return 0, controlResp{}, fmt.Errorf("leader0: no node answered: %w", ctx.Err())
		}
	}
}

// outgoing is a producer's append until its outcome is told: its attempts, each at a home, or one
// that goes on by itself from node to node (alone). All under its gate's mu.
type outgoing struct {
	cl    *Client
	g     *gate
	epoch int
	// its producer's node, and the one it was last sent to
	node, at int
	body     []byte
	ch       chan error
	start    time.Time
	tries
	// its attempts that are out (room: the first's); due: it is to be sent to the home, once that is
	// reached
	flying    []attempt
	room      [1]attempt
	due, done bool
	// one that went on alone was sent: what became of it is in that one's own tries till it ends
	sent bool
	// a refusal, told once no attempt is out that may have stored it
	refused error
	// of its attempts that go on by themselves (alone): how many began, and what ends them
	alones uint64
	// the node that the one alone was last sent to, and its count, if it was the home then
	homeAt attempt
	ctx    context.Context
	stop   context.CancelFunc
}

// attempt is one out at `node`: sent to the home counted `home`, or the home-th that goes on alone.
type attempt struct {
	home  uint64
	alone bool
	node  int
}

// flies notes an attempt out; ends, that it is no more.
func (o *outgoing) flies(a attempt) {
	if o.flying == nil {
		o.flying = o.room[:0]
	}
	o.flying = append(o.flying, a)
}

func (o *outgoing) ends(home uint64, alone bool) {
	o.flying = slices.DeleteFunc(o.flying, func(a attempt) bool { return a.home == home && a.alone == alone })
}

// moves is where a gate's appends go where nodes name their leader (gate.at), and those whose
// outcome is waited for, in their order. Its gate's mu guards it.
type moves struct {
	// (one that is told stays till those before it are: only a move goes through them all)
	out []*outgoing
	// how many at the front of `out` are told (one after them is not), and none of how many is due
	head, sent int
	// which home this is, counted (0: none yet), and since when
	count uint64
	since time.Time
	// until when it was not asked for, moved to a leader too soon after the move before (asks)
	calm time.Time
	// the connection they go out on (nil: not reached yet), whether it is dialled, and the wait
	// before that: every node has failed them in turn
	conn  *conn
	dials bool
	rest  time.Duration
	// how many homes in a row failed them (next), none answering an append, and the last of those
	// they then went to; how many in a row, up to this one, turned out to be of an old protocol
	failed, turn, old int
	// when the home last stored one, and since when those another node took waited
	stored stores
	// it stored one of its own appends since it became the home (listed)
	own bool
	// what looks after them (watch), and when it does so next (zero: not while none waits)
	timer *time.Timer
	looks time.Time
}

// wait adds o to those whose outcome is waited for, and has the gate watched.
func (g *gate) wait(o *outgoing) {
	if g.head == len(g.out) {
		g.stored.begins(o.start)
	}
	g.busy++
	g.out = append(g.out, o)
	// (looked after late where no node named a leader lately: sooner once one does)
	if g.looks.IsZero() || o.due && g.looks.Sub(o.start) > lateAfter {
		g.look(o.cl, o.start, lateAfter)
	}
}

// look has the gate looked after `wait` from now, or later where there is nothing to ask before: the
// nodes were asked lately and none names a leader, or there is one node (its appends' deadline is
// all there is to look for then).
func (g *gate) look(cl *Client, now time.Time, wait time.Duration) {
	if cl.count() < 2 {
		wait = max(wait, g.out[g.head].start.Add(cl.appendDeadline()).Sub(now))
	} else {
		wait = max(wait, cl.unasked())
	}
	g.looks = now.Add(wait)
	if g.timer == nil {
		g.timer = time.AfterFunc(wait, func() { g.watch(cl) })
	} else {
		g.timer.Reset(wait)
	}
}

// give sends o to the home, behind those before it.
func (g *gate) give(o *outgoing) {
	first := len(g.out) == 0
	o.due = true
	g.wait(o)
	switch {
	case g.count == 0:
		if first && !g.own {
			g.at = o.node
		}
		g.count, g.turn, g.since = 1, g.at, o.start
	case g.conn != nil && g.conn.closed() && !g.conn.left.Load(): // (let go here: dialled again)
		g.next(o.cl)
	}
	g.flush(o.cl)
}

// start makes `home` the first home: the node that a node's answer lists first. One that stored one
// of its own appends stays (R21, rule 6: listed).
func (g *gate) start(cl *Client, home int) {
	if to := g.listed(home); g.count == 0 || g.at != to {
		g.move(to)
		g.turn = to
		g.flush(cl)
	}
}

// move makes node `to` the home, to be sent all that is waited for.
func (g *gate) move(to int) {
	g.at, g.conn, g.dials, g.rest, g.old = to, nil, false, 0, 0
	g.count++
	g.since = time.Now()
	g.stored.moved()
	g.own = false
	g.sent = g.head
	for _, o := range g.out[g.head:] {
		o.due = o.refused == nil && !o.done
	}
}

// next leaves a home that failed its appends for the next node in turn, whoever leads: after the
// last that this chose, not after the home.
func (g *gate) next(cl *Client) {
	n := cl.count()
	g.move(nextOf(g.turn, g.at, n))
	g.turn = g.at
	if g.failed++; g.failed%n == 0 {
		g.rest = backoff(g.failed / n)
	}
}

// flush sends the home what is due, in its order; dials it first if it is not connected.
func (g *gate) flush(cl *Client) {
	for g.sent < len(g.out) && !g.out[g.sent].due {
		g.sent++
	}
	if g.sent == len(g.out) {
		return
	}
	g.conn = nil
	if g.rest == 0 {
		g.conn = cl.at(g.at).open()
	}
	if g.conn == nil {
		if !g.dials {
			g.dials = true
			go g.dial(cl, g.at, g.count, g.rest)
		}
		return
	}
	for _, o := range g.out[g.sent:] {
		if o.due {
			o.due, o.at = false, g.at
			o.flies(attempt{home: g.count, node: g.at})
			o.attempt++
			cl.enqueue(g.at, g.conn, waiter{o.body, o, g.count})
		}
	}
	g.sent = len(g.out)
}

// dial reaches node `at`, the home while it is the count-th, after `rest`, for what is due there.
func (g *gate) dial(cl *Client, at int, count uint64, rest time.Duration) {
	if rest > 0 {
		select {
		case <-time.After(rest):
		case <-cl.ctx.Done():
		}
	}
	_, err := cl.linkShared(cl.ctx, at)
	g.mu.Lock()
	if g.count != count { // (left meanwhile)
		g.mu.Unlock()
		return
	}
	g.dials, g.rest = false, 0
	old := 0
	if errors.Is(err, ErrOldProtocol) {
		old = g.old + 1
	}
	var back []*outgoing
	switch {
	case err == nil:
		g.flush(cl)
	case cl.leads() && cl.ctx.Err() == nil && old < cl.count():
		g.next(cl)
		g.old = old
		g.flush(cl)
	default: // (each goes on by itself, or is told: every node is of an old protocol)
		g.old = 0
		for _, o := range g.out[g.sent:] {
			if o.due {
				o.due = false
				o.flies(attempt{home: count, node: at})
				back = append(back, o)
			}
		}
	}
	g.mu.Unlock()
	for _, o := range back {
		o.take(answer{err: NotSent{err}}, count)
	}
}

// take takes the answer to an attempt at the home counted `home` (0: at none).
func (o *outgoing) take(a answer, home uint64) {
	g := o.g
	g.mu.Lock()
	defer g.mu.Unlock()
	o.ends(home, false)
	if a.err == nil && a.f.kind == kindAck {
		g.failed = 0
	}
	settled, err := o.settle(a.f, a.err)
	// (the home closed its connection, or said nothing to the end of the append's time)
	newest := home == g.count
	if a.gone && newest && home != 0 && o.cl.leads() {
		g.next(o.cl)
		defer g.flush(o.cl)
	}
	// (the home's own: sent to the node that was the home then, and is still; where none leads, the
	// node it was sent to)
	byHome := newest && (home != 0 || o.at == g.at)
	switch {
	case o.done && settled && err == nil && byHome: // (another node told it first)
		now := time.Now()
		g.took(true, now, now)
	case o.done:
	case settled && err == nil:
		g.finish(o, nil, byHome)
	case settled:
		o.refuse(err)
	// (whatever older one is still out, at a silent home; an older one's end sends nothing)
	case (newest || len(o.flying) == 0) && !o.due && o.refused == nil:
		first := a // (its own: `a` stays off the heap)
		o.alone(&first)
	default:
		o.refuse(o.refused)
	}
}

// refuse holds err, a refusal, and tells it if no attempt is out: as an outcome unknown if one that
// ended may have stored the append. Nil: nothing was refused.
func (o *outgoing) refuse(err error) {
	if o.refused = err; err == nil {
		return
	}
	o.due = false // (no attempt begins)
	if len(o.flying) > 0 {
		return
	}
	o.g.finish(o, o.told(err), false)
}

// sends has an attempt that goes on alone sent, its node reached: not once the append is told, which
// may have been told that nothing was sent of it.
func (o *outgoing) sends() bool {
	o.g.mu.Lock()
	defer o.g.mu.Unlock()
	o.sent = o.sent || !o.done
	return !o.done
}

// unsettled is the error of o past its deadline (its gate's mu held): that nothing was sent only if
// no attempt was, those still out included.
func (o *outgoing) unsettled(attempts int, last error) error {
	home := func(a attempt) bool { return !a.alone }
	return unsettled(attempts, last, o.unknown || o.sent || slices.ContainsFunc(o.flying, home))
}

// errGoneOn is the end of an attempt that went on alone, and is to go no further: a later one does,
// or the append is settled.
var errGoneOn = errors.New("leader0: the append went on")

// alone has the append go on by itself, the nodes in turn, `first` its answer at o.at (nil: none
// yet): one attempt of it, in place of an earlier one such, which ends where it is out.
func (o *outgoing) alone(first *answer) {
	if o.stop == nil {
		o.ctx, o.stop = context.WithCancel(o.cl.ctx)
	}
	o.alones++
	me, at := o.alones, o.at
	o.flies(attempt{me, true, at})
	o.homeAt = o.g.homeOf(at)
	go func() {
		// (its failures noted as they come: the gate's watch may tell o past its deadline before
		// this one ends)
		t := tries{sends: o.sends, failed: o.failed}
		err := o.cl.appendQueued(o.ctx, o.start, o.node, at, o.body[1:], o.body[0], first, func(node int) (bool, error) {
			return o.free(me, node)
		}, &t)
		o.g.mu.Lock()
		defer o.g.mu.Unlock()
		o.ends(me, true)
		o.also(&t) // (however it ends: it may be given up)
		switch {
		case o.done:
		case err == errGoneOn:
			o.refuse(o.refused)
		case errors.Is(err, ErrRefused), errors.Is(err, ErrOldProtocol):
			o.refuse(err)
		default: // (stored; or its deadline, or the client's end)
			if errors.As(err, new(NotSent)) { // (another attempt may have stored it)
				err = o.unsettled(t.attempt, err)
			}
			o.g.finish(o, err, err == nil && t.node == o.homeAt.node && o.homeAt.home == o.g.count)
		}
	}()
}

// failed notes why the attempt alone did not settle o, and its count.
func (o *outgoing) failed(attempt int, last error) {
	o.g.mu.Lock()
	defer o.g.mu.Unlock()
	o.attempt, o.last = max(o.attempt, attempt), last
}

// free has the me-th attempt alone go to `node`, unless another is out there: false.
func (o *outgoing) free(me uint64, node int) (bool, error) {
	o.g.mu.Lock()
	defer o.g.mu.Unlock()
	if o.done || o.refused != nil || o.alones != me {
		return false, errGoneOn
	}
	mine := 0
	for i, a := range o.flying {
		if a.alone && a.home == me {
			mine = i
		} else if a.node == node {
			return false, nil
		}
	}
	o.flying[mine].node = node
	o.homeAt = o.g.homeOf(node)
	return true, nil
}

// homeOf is node `node` as the home it is now (node -1: it is not the home).
func (g *gate) homeOf(node int) attempt {
	if node != g.at {
		node = -1
	}
	return attempt{home: g.count, node: node}
}

// finish tells o's outcome, and lets go of it; byHome: the home's attempt had it stored.
func (g *gate) finish(o *outgoing, err error, byHome bool) {
	o.done, o.due = true, false
	if o.stop != nil {
		o.stop()
	}
	for g.head < len(g.out) && g.out[g.head].done {
		g.out[g.head] = nil
		g.head++
	}
	g.sent = max(g.sent, g.head)
	if g.head*2 >= len(g.out) { // (no more are moved up than were let go since the last time)
		g.out = slices.Delete(g.out, 0, g.head)
		g.head, g.sent = 0, g.sent-g.head
	}
	if err == nil {
		g.took(byHome, o.start, time.Now())
	} else if home := o.node % len(o.cl.addrs); o.refused == nil && !o.cl.leads() && o.cl.from(home) == o.at {
		// (unsettled at its deadline: sent again, it goes to the next node)
		g.at = (o.at + 1) % len(o.cl.addrs)
		o.cl.detours.Store(home, detour{g.at, time.Now().Add(awayFor)})
	}
	o.ch <- err // (it has room for the one outcome)
	g.over(o.cl, o.epoch, err)
}

// oldest puts the append sent last before the others: it is the oldest batch, sent again.
func (g *gate) oldest() {
	if out := g.out[g.head:]; len(out) > 1 {
		o := out[len(out)-1]
		copy(out[1:], out)
		out[0] = o
		if o.due {
			g.sent = g.head
		}
	}
}

// forget lets go of every append: their outcomes are told already (Producer.leaveEpoch).
func (g *gate) forget() {
	for _, o := range g.out[g.head:] {
		o.done = true
		if o.stop != nil {
			o.stop()
		}
	}
	g.out, g.head, g.sent = nil, 0, 0
}

// stores is since when a home's appends have waited, none stored by the home (R21; the `late` runs
// of conformance/follow.json): from the oldest that waits, or the oldest that another node took
// since the home last stored one, whichever is older; and from no earlier than that store. One that
// another node took was not stored by the home: counted so, appends that other nodes took never
// waited lateAfter, and a frozen home was never left. Those another node took are forgotten when
// the home moves, and when an append begins with none waiting (begins). Zero: none.
type stores struct{ home, elsewhere, took time.Time }

// store notes an append that waited since `since`, stored at `now` by the home or another node.
func (s *stores) store(byHome bool, since, now time.Time) {
	switch {
	case byHome:
		s.home, s.elsewhere, s.took = now, time.Time{}, time.Time{}
	case s.elsewhere.IsZero() || since.Before(s.elsewhere):
		s.elsewhere, s.took = since, now
	default:
		s.took = now
	}
}

// from is since when the appends waited, the oldest that waits since `oldest`.
func (s *stores) from(oldest time.Time) time.Time {
	if !s.elsewhere.IsZero() && s.elsewhere.Before(oldest) {
		oldest = s.elsewhere
	}
	if s.home.After(oldest) {
		return s.home
	}
	return oldest
}

// begins notes an append that begins at `now`, none waiting: those another node took are forgotten
// once none was taken in the lateAfter before (kept, the first append after a pause was late at once).
func (s *stores) begins(now time.Time) {
	if !s.took.IsZero() && !now.Before(s.took.Add(lateAfter)) {
		s.moved()
	}
}

// moved notes that the home moved: those another node took are forgotten.
func (s *stores) moved() { s.elsewhere, s.took = time.Time{}, time.Time{} }

// took notes an append that waited since `since`, stored at `now` by the home or another node.
func (g *gate) took(byHome bool, since, now time.Time) {
	g.stored.store(byHome, since, now)
	g.own = g.own || byHome
}

// listed is the node the appends are to go to, now that an answer that names a leader lists `first`
// first: the home if it stored one of its own appends since it became the home, else `first` (R21,
// rule 6). A home that fails is left by the rules of failure all the same.
func (g *gate) listed(first int) int {
	if g.own {
		return g.at
	}
	return first
}

// late is when the appends have waited lateAfter, none stored by the home in that time (zero: none waits); one
// past its deadline is told so.
func (g *gate) late(cl *Client, now time.Time) time.Time {
	for len(g.out) > 0 && !now.Before(g.out[g.head].start.Add(cl.appendDeadline())) {
		o := g.out[g.head]
		g.finish(o, o.unsettled(o.attempt, o.last), false)
	}
	if len(g.out) == 0 {
		return time.Time{}
	}
	return g.stored.from(g.out[g.head].start).Add(lateAfter)
}

// watch has the nodes asked whom they follow once the gate's appends are late: a timer a gate, not
// one an append.
func (g *gate) watch(cl *Client) {
	g.mu.Lock()
	now, at := time.Now(), g.at
	late := g.late(cl, now)
	if late.IsZero() {
		g.looks = late // (the next append has it looked after)
		g.mu.Unlock()
		return
	}
	if late.After(now) || cl.count() < 2 || cl.unasked() > 0 {
		g.look(cl, now, late.Sub(now))
		g.mu.Unlock()
		return
	}
	g.looks = now
	g.mu.Unlock()
	f := &cl.follow
	f.mu.Lock()
	w := f.asks[at]
	if w == nil {
		w = &waiting{more: make(chan struct{}, 1)}
		if f.asks == nil {
			f.asks = map[int]*waiting{}
		}
		f.asks[at] = w
		go cl.askAround(at, w)
	}
	w.gates = append(w.gates, g)
	f.mu.Unlock()
	select {
	case w.more <- struct{}{}:
	default:
	}
}

// asks moves the gate, which waits at `node`, by what the asks gave so far, `now` on their clock:
// an append that still waits there, or nil if none does, and how long until the gate is looked after
// again: nodes that name each other would have a home that has just moved go to and fro without end.
func (g *gate) asks(cl *Client, node int, a *asking, ms func(time.Time) int64) ([]byte, time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	late := g.late(cl, now)
	if g.at != node || late.IsZero() || late.After(now) || cl.unasked() > 0 {
		return nil, 0
	}
	if to := a.to(ms(now), ms(g.since)); to != nobody {
		var again time.Duration
		if now.Sub(g.since) < lateAfter || now.Sub(g.calm) < lateAfter {
			again, g.calm = lateAfter, now.Add(lateAfter)
		}
		g.move(to)
		g.flush(cl)
		return nil, again
	}
	return g.out[g.head].body, 0
}

// askAround asks node `node` and another whom they follow, every lateAfter, and moves the gates
// that wait there by what they say; over once none waits.
func (cl *Client) askAround(node int, w *waiting) {
	type heard struct {
		node  int
		asked int64
		s     *said
	}
	began := time.Now()
	ms := func(t time.Time) int64 { return t.Sub(began).Milliseconds() }
	answers, over := make(chan heard), make(chan struct{})
	defer close(over)
	timer := time.NewTimer(0)
	defer timer.Stop()
	a := newAsking(node)
	round := int64(0)
	for {
		cl.follow.mu.Lock()
		gates := slices.Clone(w.gates)
		cl.follow.mu.Unlock()
		var body []byte
		var left []*gate
		var again []time.Duration
		for _, g := range gates {
			if b, wait := g.asks(cl, node, a, ms); b != nil {
				body = b
			} else {
				left, again = append(left, g), append(again, wait)
			}
		}
		cl.follow.mu.Lock()
		w.gates = slices.DeleteFunc(w.gates, func(g *gate) bool { return slices.Contains(left, g) })
		none := len(w.gates) == 0
		if none {
			delete(cl.follow.asks, node)
		}
		cl.follow.mu.Unlock()
		for i, g := range left { // (it looks again at once: the new home may be silent too)
			g.timer.Reset(again[i])
		}
		if none {
			return
		}
		now := ms(time.Now())
		if now >= round && body != nil {
			question, _ := json.Marshal(control{Op: "nodes", Stream: streamOf(body)})
			for _, i := range []int{node, a.ask(now, cl.count())} {
				go func() {
					if s, ok := cl.ask(i, question); ok {
						select {
						case answers <- heard{i, now, s}:
						case <-over:
						}
					}
				}()
			}
			round = now + lateAfter.Milliseconds()
		}
		until := round
		if silent := a.asked + answersMs; !a.answered && silent > now {
			until = min(until, silent)
		}
		timer.Reset(time.Until(began.Add(time.Duration(until) * time.Millisecond)))
		select {
		case h := <-answers:
			a.said(h.node, h.asked, ms(time.Now()), h.s)
		case <-w.more:
		case <-timer.C:
		case <-cl.ctx.Done():
			return
		}
	}
}

// ask asks node i whom it follows: false if it does not answer. A refusal names nobody; and it has
// nothing to say of a leader, unless some node ever had.
func (cl *Client) ask(i int, question []byte) (*said, bool) {
	r, f, err := cl.nodesAt(i, question)
	switch {
	case err == nil:
		return cl.whom(i, r), true
	case f.kind == 0:
		return nil, false
	}
	if cl.follow.names.Load() == 0 {
		cl.follow.heard(false)
	}
	return &said{leader: nobody}, true
}

// streamOf is the stream of an Append body's batch (u8 copies | 4 bytes of magic | u16 length |
// its name ...), which the append's token may ask of; empty if it is cut short.
func streamOf(body []byte) string {
	if len(body) < 7 {
		return ""
	}
	n := int(binary.LittleEndian.Uint16(body[5:7]))
	return string(body[7:min(7+n, len(body))])
}
