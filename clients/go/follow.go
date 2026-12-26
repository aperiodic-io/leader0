package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"slices"
	"sync"
	"time"
)

// A client moves its appends off a node that stops answering, to the leader that another node
// names (controlResp.Follows): the Follow model (crates/models/src/follow.rs), whose rules the
// comments name, as every SDK does (clients/ARCHITECTURE.md, R21).

// The times of it, in ms: an append unanswered for lateMs, and its bytes on top, sets off a round
// of asking; the home has answersMs to say whom it follows; the next round comes againMs after,
// and twice as long each time, to seldomMs, once the append is oftenMs late; a cluster whose
// nodes name no leader is asked nothing for leaderlessMs.
const (
	lateMs       = 50
	answersMs    = 25
	againMs      = 25
	oftenMs      = 200
	seldomMs     = 400
	leaderlessMs = 10_000
)

// Whom a node says it follows, besides a node's index here: nobody, or one this client was not
// given; and what one that leaves the field out says.
const (
	nobody = -1
	saysNo = -2
)

// said is a node's answer: whom it follows, and in which term.
type said struct {
	leader int
	term   uint64
}

// leaves is whether a client leaves its home, which said `home` (saysNo: nothing, or not in time),
// for a leader of `term` that another node names: the home is silent, follows nobody, or follows
// a leader of an older term (rules silent, nobody, newer). One that follows a leader as new keeps
// its appends, however slow (rule by_term).
func leaves(home said, term uint64) bool {
	return home.leader == saysNo || home.leader == nobody || home.term < term
}

// asking is the asking of one home, a round at a time, with no clock and no connection of its
// own: whom to ask, what they said, and where to move. Times are ms on any one clock.
type asking struct {
	n, home, other int
	// when the next round begins, and how long after the last one that was
	round, pause int64
	// the home's oldest question unanswered (-1: none), whether one is on its way, and its answer
	asked int64
	out   bool
	at    said
	// the newest leader another named in this round (nobody: none)
	named said
	// a node said that it follows a leader, or nobody; one left the field out
	led, none bool
}

func newAsking(n, home int) *asking {
	return &asking{n: n, home: home, other: home, pause: againMs, asked: -1, at: said{leader: saysNo}, named: said{leader: nobody}}
}

// leaderless is whether the round that ended found a cluster that names no leader.
func (a *asking) leaderless() bool { return a.none && !a.led }

// next begins a round at `now`, the oldest append late since `late`: the nodes to ask, the home
// unless a question to it is on its way, and one other, the next in turn.
func (a *asking) next(now, late int64) []int {
	var ask []int
	if !a.out {
		if a.asked < 0 {
			a.asked = now
		}
		a.out = true
		ask = append(ask, a.home)
	}
	a.named = said{leader: nobody} // (what one said in a round before is old by now)
	if a.other = (a.other + 1) % a.n; a.other == a.home {
		a.other = (a.other + 1) % a.n
	}
	if now-late < oftenMs {
		a.pause = againMs
	} else {
		a.pause = min(2*a.pause, seldomMs)
	}
	a.round = now + a.pause
	return append(ask, a.other)
}

// said takes node i's answer to its question (ok: it gave one).
func (a *asking) said(i int, ok bool, s said) {
	a.led = a.led || ok && s.leader != saysNo
	a.none = a.none || ok && s.leader == saysNo
	switch {
	case i == a.home && !ok:
		a.out = false // (asked again by the next round, silent since the first)
	case i == a.home:
		a.asked, a.out, a.at = -1, false, s
	case ok && s.leader >= 0 && (a.named.leader < 0 || s.term > a.named.term):
		a.named = s
	}
}

// to is the node to move to at `now`, or -1.
func (a *asking) to(now int64) int {
	home := a.at
	if a.asked >= 0 {
		if now < a.asked+answersMs {
			return -1 // (it has time yet)
		}
		if home.leader != saysNo && a.named.term < home.term {
			return -1 // (it said better than that before it fell silent: the other is behind)
		}
		home = said{leader: saysNo}
	}
	if a.named.leader < 0 || a.named.leader == a.home || !leaves(home, a.named.term) {
		return -1
	}
	return a.named.leader
}

// wake is when there is something to do though no node says a thing: the home's time to answer
// is over, or the round is.
func (a *asking) wake(now int64) int64 {
	if t := a.asked + answersMs; a.asked >= 0 && t > now {
		return min(t, a.round)
	}
	return a.round
}

// outgoing is an append on its way: its Append body, and what takes its answer, once. A move puts
// it on its way to a second node beside the first: the answer that settles it first counts, as
// with a hedge (client/MC_hedge).
type outgoing struct {
	body   []byte
	answer func(answer)

	mu sync.Mutex
	// its home, since when, and the nodes that have not answered it
	home  int
	since time.Time
	on    []int
	// told its answer, or given up on; an attempt that is over may have stored it; its refusal,
	// held while another attempt may yet say that it is stored
	done, doubt bool
	refused     *answer
}

// sent puts the append on its way to node i, its home from now on: false if it is there already
// (it is given time there anew), or needs no home any more.
func (o *outgoing) sent(i int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.done {
		return false
	}
	o.home, o.since = i, time.Now()
	if slices.Contains(o.on, i) {
		return false
	}
	o.on = append(o.on, i)
	return true
}

// take takes node i's answer to its attempt. One that settles the append is told at once; a
// refusal only when no other attempt may still say it is stored; and one that settles nothing
// when it is the home's, or the last: the append is then tried again (Client.appendQueued).
func (o *outgoing) take(i int, a answer) {
	o.mu.Lock()
	if at := slices.Index(o.on, i); at >= 0 {
		o.on = slices.Delete(o.on, at, at+1)
	}
	if o.done {
		o.mu.Unlock()
		return
	}
	t := tries{}
	settled, err := t.settle(a)
	last := len(o.on) == 0
	switch {
	case settled && err == nil:
		o.done = true
	case settled && !last:
		o.refused = &a
	case settled:
		o.done = true
	case o.refused != nil:
		o.doubt = o.doubt || t.unknown
		o.done = last
	default:
		o.doubt = o.doubt || t.unknown
		o.done = last || i == o.home
		// (tried again beside an attempt that may store it)
		o.doubt = o.doubt || o.done && !last
	}
	if o.refused != nil && (err != nil || !settled) {
		a = *o.refused
	}
	a.doubt = o.doubt
	done := o.done
	o.mu.Unlock()
	if done {
		o.answer(a)
	}
}

// abandon gives up on the append: its answer is told nobody, and it moves nowhere.
func (o *outgoing) abandon() {
	o.mu.Lock()
	o.done = true
	o.mu.Unlock()
}

// late is when the append is, or was, out late at node i: false if it is not that node's to
// answer any more.
func (o *outgoing) late(i int) (time.Time, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.since.Add(lateAfter(len(o.body))), !o.done && o.home == i
}

// lateAfter is how long an append of `bytes` is out before it is late: its bytes have their time
// at 4 MB/s on top, as leader0's rpc::deadline gives them.
func lateAfter(bytes int) time.Duration {
	return lateMs*time.Millisecond + time.Duration(bytes)*250*time.Nanosecond
}

// heir is the connection a client moved to off one that stopped answering, and how many frames
// that one had said by then.
type heir struct {
	node  int
	c     *conn
	heard uint64
}

// leftSilent is whether the client moved off c, and c has said nothing since: it is no home until
// then (rule heard; c.qmu held).
func (c *conn) leftSilent() bool {
	return c.heir != nil && c.heir.heard == c.heard.Load() && c.heir.c.isOpen()
}

func (c *conn) isOpen() bool {
	select {
	case <-c.done:
		return false
	default:
		return true
	}
}

// unanswered is the appends c's node has not answered, in the order they were queued (c.qmu held).
func (c *conn) unanswered() []*outgoing {
	ids := make([]uint64, 0, len(c.frames))
	for id := range c.frames {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var os []*outgoing
	for _, id := range ids {
		os = append(os, c.frames[id]...)
	}
	return append(os, c.waiting...)
}

// home is the node whose appends go first where node i was the first to try: i, or the leader
// they moved to.
func (cl *Client) home(i int) int {
	for range cl.links { // (a move makes its target its own home, so the way ends)
		to := cl.links[i].moved.Load()
		if to == 0 {
			break
		}
		i = int(to) - 1
	}
	return i
}

// watch has c's late appends looked for once `o`, just queued, may be one, unless they are watched
// already (c.qmu held): a timer a connection, not one an append.
func (cl *Client) watch(i int, c *conn, o *outgoing) {
	if c.watched || len(cl.links) < 2 {
		return
	}
	c.watched = true
	time.AfterFunc(lateAfter(len(o.body)), func() { cl.watching(i, c) })
}

// watching asks for c's appends if one is late, and looks again while any is unanswered.
func (cl *Client) watching(i int, c *conn) {
	late, body := cl.lateSince(i, c)
	if now := time.Now(); body == nil || !late.After(now) {
		if body != nil && now.UnixNano() >= cl.leaderless.Load() {
			cl.follow(i, c, body)
		}
		late = time.Now().Add(lateMs * time.Millisecond)
	}
	c.qmu.Lock()
	defer c.qmu.Unlock()
	c.watched = c.isOpen() && len(c.frames)+len(c.waiting) > 0
	if c.watched {
		time.AfterFunc(max(time.Until(late), time.Millisecond), func() { cl.watching(i, c) })
	}
}

// lateSince is when the oldest append unanswered on c, node i's, was late or will be, and its
// body: nil if there is none.
func (cl *Client) lateSince(i int, c *conn) (time.Time, []byte) {
	c.qmu.Lock()
	defer c.qmu.Unlock()
	var first time.Time
	var body []byte
	look := func(os []*outgoing) {
		for _, o := range os {
			if t, ok := o.late(i); ok && (body == nil || t.Before(first)) {
				first, body = t, o.body
			}
		}
	}
	for _, g := range c.frames {
		look(g)
	}
	look(c.waiting)
	return first, body
}

// follow asks node i, on c, and the others whom they follow, a round at a time (asking), once for
// all that waits on c, until it answers its appends or they moved to the leader another names.
// The nodes are asked of the stream of an append of theirs, which the token may write.
func (cl *Client) follow(i int, c *conn, body []byte) {
	question, err := json.Marshal(control{Op: "nodes", Stream: streamOf(body)})
	if err != nil {
		return
	}
	type heard struct {
		node int
		ok   bool
		said said
	}
	began := time.Now()
	ms := func(t time.Time) int64 { return t.Sub(began).Milliseconds() }
	answers := make(chan heard)
	ended := make(chan struct{})
	defer close(ended)
	ask := func(node int, c *conn) {
		ok, s := cl.whom(node, c, question)
		select {
		case answers <- heard{node, ok, s}:
		case <-ended:
		}
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	a, out := newAsking(len(cl.links), i), 0 // (out: the questions unanswered)
	for {
		now := time.Now()
		if a.leaderless() {
			cl.leaderless.Store(now.Add(leaderlessMs * time.Millisecond).UnixNano())
			return
		}
		late, waits := cl.lateSince(i, c)
		if !c.isOpen() {
			return
		}
		if waits == nil || late.After(now) { // (it answers its appends, or others have)
			if a.led || out == 0 {
				return
			}
			// (what was asked is heard all the same, or a cluster that names no leader, slower
			// than lateMs, would be asked with every append)
			timer.Reset(lateMs * time.Millisecond)
			select {
			case h := <-answers:
				out--
				a.said(h.node, h.ok, h.said)
			case <-timer.C:
			case <-cl.ctx.Done():
				return
			}
			continue
		}
		for _, node := range a.next(ms(now), ms(late)) {
			out++
			if node == i {
				go ask(node, c)
			} else {
				go ask(node, nil)
			}
		}
		for {
			if to := a.to(ms(time.Now())); to >= 0 && cl.moveTo(i, c, to) {
				return
			}
			now := ms(time.Now())
			if now >= a.round {
				break
			}
			timer.Reset(time.Duration(a.wake(now)-now) * time.Millisecond)
			select {
			case h := <-answers:
				out--
				a.said(h.node, h.ok, h.said)
			case <-timer.C:
			case <-cl.ctx.Done():
				return
			}
		}
	}
}

// whom asks node i, on c (nil: on the client's connection to it), whom it follows: false if it
// does not say in time. A connection that does not answer is left to its appends to drop.
func (cl *Client) whom(i int, c *conn, question []byte) (bool, said) {
	d := time.Now().Add(cl.rpcTimeout())
	if c == nil {
		var err error
		if c, err = cl.link(cl.ctx, i, d); err != nil {
			return false, said{}
		}
	}
	f, err := c.call(cl.ctx, d, kindControl, question)
	if err != nil && f.kind != kindError {
		return false, said{}
	}
	// (an answer that says nothing of a leader, a refusal too, leaves the field out)
	var r controlResp
	if f.kind != kindControlResp || json.Unmarshal(f.body, &r) != nil || r.Op != "nodes" {
		r = controlResp{}
	}
	return true, cl.follows(i, r)
}

// follows is whom node i's answer r names, by its index here. One this client was not given, or
// that is no node of the answer's, is nobody's to move to: read as nobody.
func (cl *Client) follows(i int, r controlResp) said {
	if r.Follows == nil {
		return said{leader: saysNo}
	}
	s := said{leader: nobody, term: r.Follows.Term}
	if r.Follows.Leader == nil {
		return s
	}
	for _, m := range r.Nodes {
		if m.ID != *r.Follows.Leader {
			continue
		}
		if m.Addr == "" { // (the node itself, under its config's list)
			s.leader = i
		} else {
			s.leader = slices.Index(cl.addrs, m.Addr)
		}
		break
	}
	return s
}

// moveTo makes node `to` the home of every writer whose home node i was, and sends it what i's
// connection c has not answered, in its order, the same bytes, beside the attempts c still has.
// Not to a node that was left itself and has said nothing since, nor to one that cannot be
// reached soon: false.
func (cl *Client) moveTo(i int, c *conn, to int) bool {
	left := func(c *conn) bool {
		c.qmu.Lock()
		defer c.qmu.Unlock()
		return c.leftSilent()
	}
	// (not a dial's whole timeout: the home may answer meanwhile, or another be named)
	ctx, cancel := context.WithTimeout(cl.ctx, seldomMs*time.Millisecond)
	defer cancel()
	d, _ := ctx.Deadline()
	c2, err := cl.link(ctx, to, d)
	if err != nil || left(c2) {
		return false
	}
	// (both connections held, so that nothing queued meanwhile goes ahead of what moves, or stays
	// behind: a writer's batches keep their order. One move at a time: no two hold one and wait
	// for the other)
	cl.moving.Lock()
	defer cl.moving.Unlock()
	c.qmu.Lock()
	defer c.qmu.Unlock()
	out := slices.DeleteFunc(c.unanswered(), func(o *outgoing) bool {
		_, its := o.late(i)
		return !its
	})
	if len(out) == 0 {
		return true // (settled meanwhile: nothing to move for)
	}
	c2.qmu.Lock()
	for _, o := range out {
		if o.sent(to) {
			c2.waiting = append(c2.waiting, o)
		}
	}
	for _, o := range c.waiting { // (never sent there: gone from it, not copied)
		o.gone(i)
	}
	c.waiting = nil
	c.heir, c2.heir = &heir{to, c2, c.heard.Load()}, nil
	cl.links[to].moved.Store(0)
	cl.links[i].moved.Store(int32(to) + 1)
	cl.watch(to, c2, out[0])
	failed, err := cl.pump(to, c2)
	c2.qmu.Unlock()
	if len(failed) > 0 { // (not under the locks)
		go tell(to, failed, err)
	}
	return true
}

// gone takes the append off node i, which it was never sent to.
func (o *outgoing) gone(i int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if at := slices.Index(o.on, i); at >= 0 {
		o.on = slices.Delete(o.on, at, at+1)
	}
}

// streamOf is the stream of an Append body's batch (u8 copies | 4 bytes of magic | u16 length |
// its name ...): empty if it is cut short.
func streamOf(body []byte) string {
	if len(body) < 7 {
		return ""
	}
	n := int(binary.LittleEndian.Uint16(body[5:7]))
	return string(body[7:min(7+n, len(body))])
}
