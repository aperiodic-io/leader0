// Package leader0 is a Go client for Leader0's native protocol, mirroring the Rust SDK
// (leader0's crates/client):
//
//   - Producer: batches events of one writer log, each with a dedup id, and appends them durably
//     on 2 nodes. A stream's producers all prefer the same node (xxh3(stream) % nodes), so two
//     producer replicas' copies of an event meet one dedup index. A failed append is retried
//     with the same bytes on the next node, which is idempotent.
//   - Consumer: reads a stream from a cursor that is valid on every node, from the stream's
//     nodes (an empty page is the end only when none of them has more); folds the epochs of a
//     writer that started again; starts at a committed position, the beginning, the end or a
//     time; commits.
//   - Client.Latest: a compacted stream's newest value of every key.
//   - Client.Own: an owned stream's owner, who numbers its events densely and fences the one it
//     takes over from (owned.go, a port of the Rust SDK's owner).
package leader0

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeebo/xxh3"
)

const (
	// MaxInFlight is how many batches a producer keeps waiting for their acks, within
	// MaxInFlightBytes: one writer log's throughput is its window over the round trip, so a log
	// of small batches keeps many (the Pipeline model in crates/models/src/client.rs takes any
	// window).
	MaxInFlight = 128
	// MaxInFlightBytes is how many bytes of batches a producer keeps waiting for their acks
	// (eight full batches); a batch alone goes whatever its size.
	MaxInFlightBytes = 8 * MaxBatchBytes
	// CoalesceAt is how many of a producer's appends may be unanswered before Flush stops
	// sending each batch at once: past it, what Flush is given joins one batch held until fewer
	// are (or until it is full), so a burst without linger goes as a few large batches, not
	// thousands of tiny ones that saturate the node. With none unanswered a Flush sends at once.
	// One, not 8: at 8 a burst's first 8 Flushes went as batches of one and steady state at
	// rate × ack time / 8 events a batch; 1 matched or beat 8 on every perf-gate row, low-load
	// latency included.
	CoalesceAt = 1
	// MaxBatchEvents is the events per batch before IsFull asks for a flush.
	MaxBatchEvents = 4096
	// MaxBatchBytes is the bytes per batch before IsFull asks for a flush.
	MaxBatchBytes = 1 << 20

	rpcTimeout     = 1500 * time.Millisecond
	appendDeadline = 30 * time.Second

	// maxCursorLogs is the most writer logs a node takes in a cursor (proto's MAX_CURSOR_LOGS).
	maxCursorLogs = 4096
	// folded is a cursor's mark: this epoch of the writer and every one below it are read.
	folded = ^uint64(0)
	// A cursor this long is folded before a read (Consumer.fold); a shorter one costs no
	// request. From foldNear, close to what a node takes, a fold is tried before every read,
	// at most once a foldRetry (crates/client's FOLD_AT, FOLD_NEAR, FOLD_RETRY).
	foldAt    = maxCursorLogs / 4
	foldNear  = maxCursorLogs - foldAt
	foldRetry = time.Second
	// nodesAge is how long a consumer reads from the stream's nodes it was told of.
	nodesAge = 10 * time.Second
)

// DedupKey is a dedup id as it travels: itself up to 1024 bytes (an empty id stays empty: never
// deduplicated), a longer one its 16-byte xxh3, as the Rust SDK's dedup_key. Each node hashes
// ids by a secret of its own, drawn at its start, so no producer crafts two ids of
// one digest; an id hashed here first, by a hash anyone computes, would collide before the
// nodes saw it.
func DedupKey(id []byte) []byte {
	switch {
	case len(id) == 0:
		return nil
	case len(id) <= maxKey:
		return bytes.Clone(id)
	}
	h := xxh3.Hash128(id)
	return binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, h.Lo), h.Hi)
}

// idSeed seeds idDigest: drawn when the process starts.
var idSeed = maphash.MakeSeed()

// idDigest is a dedup id's digest for an index in this process's memory alone (a consumer's
// window, the batches in flight): keyed by a secret of the process, so no producer crafts two
// ids of one digest against it.
func idDigest(key []byte) uint64 {
	return maphash.Bytes(idSeed, key)
}

// Event is one event read from a stream.
type Event struct {
	Stream, Writer string
	Epoch, Seq     uint64
	EventTimeUs    uint64
	Payload        []byte
}

// Entry is a compacted stream's newest value of a key.
type Entry struct{ Key, Value []byte }

// Log names one writer log within a stream.
type Log struct {
	Writer string
	Epoch  uint64
}

// Cursor is a position in a stream valid on every node: the next sequence per writer log.
type Cursor map[Log]uint64

func (c Cursor) wire() *wireCursor {
	w := wireCursor{}
	for l, s := range c {
		w = append(w, wireEntry{l.Writer, l.Epoch, s})
	}
	sort.Slice(w, func(i, j int) bool {
		return w[i].Writer < w[j].Writer || w[i].Writer == w[j].Writer && w[i].Epoch < w[j].Epoch
	})
	return &w
}

// position is where c is in log l: its entry, else folded if a later epoch of the writer is
// the cursor's mark (store's position).
func position(c Cursor, l Log) (uint64, bool) {
	if s, ok := c[l]; ok {
		return s, true
	}
	for m, s := range c {
		if m.Writer == l.Writer && m.Epoch > l.Epoch && s == folded {
			return folded, true
		}
	}
	return 0, false
}

func cursorFromWire(w wireCursor) Cursor {
	c := Cursor{}
	for _, e := range w {
		c[Log{e.Writer, e.Epoch}] = e.Seq
	}
	return c
}

// Start is where a new consumer starts.
type Start struct {
	kind   int
	timeMs uint64
	or     *Start
}

const (
	startBeginning = iota
	startEnd
	startTime
	startCommitted
)

func Beginning() Start { return Start{kind: startBeginning} }
func End() Start       { return Start{kind: startEnd} }

// AtTime starts at the first batch logged at or after timeMs (ms since the epoch).
func AtTime(timeMs uint64) Start { return Start{kind: startTime, timeMs: timeMs} }

// Committed starts at the group's committed position, or at `or` if it has none.
func Committed(or Start) Start { return Start{kind: startCommitted, or: &or} }

// conn is one multiplexed connection: many requests in flight, responses matched by req_id.
type conn struct {
	nc net.Conn
	mu sync.Mutex
	// the frames begun and not yet taken by the writer, in the order begun, and its wake-up
	wq   []outFrame
	wake chan struct{}
	// the requests unanswered, by req_id
	pending map[uint64]request
	// the earliest deadline the writer's timer is set for (zero: none), and whether a request
	// begun since wants it sooner
	armed time.Time
	rearm bool
	// a live feed's frames, by its req_id (its reader takes them: a full one holds this
	// connection's reads, and so the node's sends)
	feeds  map[uint64]chan frame
	nextID uint64
	err    error
	done   chan struct{}
	// appends waiting for its next AppendMany frame, and how many frames are unanswered
	qmu     sync.Mutex
	waiting []waiter
	out     int
	// the frames read of it so far
	heard atomic.Uint64
	// since when a request has waited on it, none before (zero: none waits), and how long some did
	// before that: since the last frame read (mu held)
	waits  time.Time
	waited time.Duration
	// it takes no new request, and closes once nothing waits on it (letGo), or as the client does
	// (unhook ends that; mu held)
	left   atomic.Bool
	unhook func() bool
	// its timer went off long after it was due, and what was in the socket by then was let be read
	// (its writer's)
	stalled bool
}

// request is a request unanswered: what takes its answer (the node's frame, or the error of its
// deadline or of the connection), and its deadline (zero: none).
type request struct {
	answer   func(frame, error)
	deadline time.Time
}

// heldUp is how late a timer is when this process was held up, and how long what came meanwhile then
// has to be read, or written: a deadline that passed so says nothing of the node.
const heldUp = 25 * time.Millisecond

// errNoAnswer is a request's answer at its deadline.
var errNoAnswer = fmt.Errorf("leader0: no answer in time: %w", context.DeadlineExceeded)

// waiter is an append waiting for its frame: its Append body, what takes its answer, and which
// home of its producer's it is sent to (gate.count; 0: none).
type waiter struct {
	body []byte
	to   taker
	home uint64
}

// taker takes an append's answer, once.
type taker interface{ take(a answer, home uint64) }

type takes func(answer)

func (f takes) take(a answer, _ uint64) { f(a) }

// outFrame is a frame begun, for the writer: its body is sent as it is, and the earliest
// deadline of those it takes at once bounds their write.
type outFrame struct {
	kind     byte
	id       uint64
	body     []byte
	deadline time.Time
}

// answer is what a request got. gone: its node closed the connection, or said nothing at all on it
// from when it was sent until its deadline.
type answer struct {
	f    frame
	err  error
	gone bool
}

type frame struct {
	kind byte
	body []byte
}

// dial opens addr (tcp://host:port, or tls://host:port with tlsCfg: crypto/tls checks the node's
// certificate against its RootCAs and the host) and says hello.
func dial(ctx context.Context, addr, token string, tlsCfg *tls.Config) (*conn, error) {
	var nc net.Conn
	var err error
	if at, ok := strings.CutPrefix(addr, "tls://"); ok {
		nc, err = (&tls.Dialer{Config: tlsCfg}).DialContext(ctx, "tcp", at)
	} else {
		nc, err = new(net.Dialer).DialContext(ctx, "tcp", strings.TrimPrefix(addr, "tcp://"))
	}
	if err != nil {
		return nil, err
	}
	c := newConn(nc)
	body, _ := json.Marshal(hello{Token: token, Protocol: peerProtocol})
	// the node answers an accepted hello with an Ack of its protocol (empty before AppendMany)
	// and closes the connection otherwise; one below this client's would close it on a frame of
	// appends, and no release kept is one
	d, _ := ctx.Deadline()
	f, err := c.call(ctx, d, kindHello, body)
	if err != nil {
		c.fail(err)
		// (else cut off: a slow node or a caller that gave up, not a refusal)
		if ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, os.ErrDeadlineExceeded) {
			err = fmt.Errorf("%w (a token the node does not take closes the connection)", err)
		}
		return nil, fmt.Errorf("leader0: hello to %s: %w", addr, err)
	}
	var proto uint32
	if len(f.body) >= 4 {
		proto = binary.LittleEndian.Uint32(f.body)
	}
	if proto < oldestPeerProtocol {
		err := fmt.Errorf("%w: %s: a node of peer protocol %d (0: its hello answer says none): this client speaks %d", ErrOldProtocol, addr, proto, peerProtocol)
		c.fail(err)
		return nil, err
	}
	return c, nil
}

// newConn runs a connection over nc: its reader, and its writer.
func newConn(nc net.Conn) *conn {
	c := &conn{nc: nc, pending: map[uint64]request{}, feeds: map[uint64]chan frame{}, nextID: 1,
		done: make(chan struct{}), wake: make(chan struct{}, 1)}
	go c.readLoop()
	go c.writeLoop()
	return c
}

// writeLoop writes the frames begun, in their order: all that queued while it wrote the last go
// in one writev, under one write deadline (a writev and a deadline per frame were a fifth
// of the client's CPU). Its timer answers the requests past their deadlines (expire).
func (c *conn) writeLoop() {
	var q []outFrame
	var hdrs []byte
	var bufs net.Buffers
	deadlined := false
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-c.wake:
		case <-timer.C:
			c.expire(timer)
			continue
		case <-c.done:
			return
		}
		c.mu.Lock()
		q, c.wq = c.wq, q[:0]
		if c.rearm {
			c.rearm = false
			timer.Reset(time.Until(c.armed))
		}
		c.mu.Unlock()
		if len(q) == 0 {
			continue
		}
		var d time.Time
		hdrs, bufs = hdrs[:0], bufs[:0]
		for _, f := range q {
			hdrs = appendHeader(hdrs, f.kind, f.id, len(f.body))
			if !f.deadline.IsZero() && (d.IsZero() || f.deadline.Before(d)) {
				d = f.deadline
			}
		}
		for i, f := range q {
			bufs = append(bufs, hdrs[13*i:13*i+13])
			if len(f.body) > 0 {
				bufs = append(bufs, f.body)
			}
		}
		// (a frame's deadline is its own, not the later frames': one without leaves it cleared)
		if soon := time.Now().Add(heldUp); !d.IsZero() && d.Before(soon) {
			d = soon
		}
		if !d.IsZero() || deadlined {
			_ = c.nc.SetWriteDeadline(d)
			deadlined = !d.IsZero()
		}
		w := bufs // (WriteTo consumes its slice: bufs keeps the room)
		_, err := w.WriteTo(c.nc)
		clear(q)
		clear(bufs)
		if err != nil {
			c.fail(err)
			return
		}
	}
}

// expire answers the requests past their deadlines, each once (no answer comes to one after),
// and sets the timer for the earliest left: one timer a connection, not one a request (a
// context with a timeout a request was 8% of the client's CPU).
func (c *conn) expire(timer *time.Timer) {
	now := time.Now()
	var late []func(frame, error)
	c.mu.Lock()
	if c.stalled = !c.stalled && now.Sub(c.armed) > heldUp; c.stalled {
		c.mu.Unlock()
		timer.Reset(heldUp)
		return
	}
	c.armed, c.rearm = time.Time{}, false
	for id, r := range c.pending {
		switch {
		case r.deadline.IsZero():
		case !r.deadline.After(now):
			late = append(late, r.answer)
			delete(c.pending, id)
		case c.armed.IsZero() || r.deadline.Before(c.armed):
			c.armed = r.deadline
		}
	}
	c.rests()
	if !c.armed.IsZero() {
		timer.Reset(c.armed.Sub(now))
	}
	c.mu.Unlock()
	for _, a := range late {
		a(frame{}, errNoAnswer)
	}
}

// checkFrameLen refuses a frame's length that cannot hold its kind and request id, or is past
// what a frame may be: checked before any of it is read or sized from it (rule R14).
func checkFrameLen(n uint32) error {
	if n < 9 || n > maxFrameBytes {
		return fmt.Errorf("leader0: bad frame length %d", n)
	}
	return nil
}

func (c *conn) readLoop() {
	r := bufio.NewReaderSize(c.nc, 64<<10)
	var hdr [13]byte
	for {
		if _, err := io.ReadFull(r, hdr[:4]); err != nil {
			c.fail(err)
			return
		}
		n := binary.LittleEndian.Uint32(hdr[:4])
		if err := checkFrameLen(n); err != nil {
			c.fail(err)
			return
		}
		if _, err := io.ReadFull(r, hdr[4:13]); err != nil {
			c.fail(err)
			return
		}
		body := make([]byte, n-9)
		if _, err := io.ReadFull(r, body); err != nil {
			c.fail(err)
			return
		}
		id := binary.LittleEndian.Uint64(hdr[5:13])
		c.heard.Add(1)
		c.mu.Lock()
		r, call := c.pending[id]
		delete(c.pending, id)
		c.waits, c.waited = time.Time{}, 0
		if len(c.pending) > 0 {
			c.waits = time.Now()
		}
		var feed chan frame
		if !call {
			feed = c.feeds[id]
		}
		c.mu.Unlock()
		if call {
			r.answer(frame{hdr[4], body}, nil)
		} else if feed != nil {
			select {
			case feed <- frame{hdr[4], body}:
			case <-c.done:
				return
			}
		}
	}
}

// fail closes the connection, once, and answers every request unanswered with its error (in a
// goroutine of its own: a caller may hold what an answer takes).
func (c *conn) fail(err error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.err = fmt.Errorf("leader0: connection closed: %w", err)
	close(c.done)
	c.nc.Close()
	pending := c.pending
	c.pending = map[uint64]request{}
	if c.unhook != nil {
		c.unhook()
	}
	c.mu.Unlock()
	go func() {
		for _, r := range pending {
			r.answer(frame{}, c.err)
		}
	}()
}

// call sends a request and waits for its answer, until deadline d (zero: none) or ctx's end.
func (c *conn) call(ctx context.Context, d time.Time, kind byte, body []byte) (frame, error) {
	defer c.closeLeft()
	ch := make(chan answer, 1)
	id, err := c.begin(kind, body, d, func(f frame, err error) { ch <- answer{f: f, err: err} })
	if err != nil {
		return frame{}, err
	}
	select {
	case a := <-ch:
		if a.err == nil && a.f.kind == kindError {
			a.err = fmt.Errorf("leader0: remote error: %s", a.f.body)
		}
		return a.f, a.err
	case <-ctx.Done():
		c.forget(id)
		return frame{}, ctx.Err()
	}
}

// begin queues a request for the writer, its answer to `answer` once (the node's; or, past
// deadline d, errNoAnswer; or the connection's error): requests begun one after another leave in
// that order.
func (c *conn) begin(kind byte, body []byte, d time.Time, answer func(frame, error)) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return 0, c.err
	}
	id := c.nextID
	c.nextID++
	if c.waits.IsZero() {
		c.waits = time.Now()
	}
	c.pending[id] = request{answer, d}
	if !d.IsZero() && (c.armed.IsZero() || d.Before(c.armed)) {
		c.armed, c.rearm = d, true
	}
	c.queue(kind, id, body, d)
	return id, nil
}

// queue puts a frame behind those begun (c.mu held), and wakes the writer.
func (c *conn) queue(kind byte, id uint64, body []byte, d time.Time) {
	c.wq = append(c.wq, outFrame{kind, id, body, d})
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *conn) forget(id uint64) {
	c.mu.Lock()
	delete(c.pending, id)
	c.rests()
	c.mu.Unlock()
}

// rests counts how long requests waited in vain, once none does (c.mu held).
func (c *conn) rests() {
	if len(c.pending) == 0 && !c.waits.IsZero() {
		c.waited += time.Since(c.waits)
		c.waits = time.Time{}
	}
}

// mute is whether c said nothing for `d` in which requests waited on it, however short each did.
func (c *conn) mute(d time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	waited := c.waited
	if !c.waits.IsZero() {
		waited += time.Since(c.waits)
	}
	return waited >= d
}

// send queues one frame on id, as a feed's change.
func (c *conn) send(kind byte, id uint64, body []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	c.queue(kind, id, body, time.Time{})
	return nil
}

// Client talks to every node of one cluster; connections are opened on first use.
type Client struct {
	addrs []string
	token string
	links []link
	// the client's lifetime: what runs in the background for it (an append in flight, an
	// owner's tell) ends at Close, and nothing dials after it
	ctx  context.Context
	stop context.CancelFunc
	// AppendWindow is how many AppendMany frames a node may have unanswered: the appends waiting
	// for it meanwhile go together in the next. 0: each append alone. Set it before the first
	// append.
	AppendWindow int
	// TLS is what a tls:// node is dialed with: its RootCAs the CAs the node's certificate is
	// checked against (nil: the system's), its ServerName the address's host when empty. Set
	// it before the first request.
	TLS *tls.Config
	// RPCTimeout is how long a request waits for its node's answer; AppendDeadline how long an
	// append is tried on the nodes in turn before it fails with its outcome unknown. Connect
	// sets them to 1.5 s and 30 s; 0 or less is that default too. Set them before the first
	// request.
	RPCTimeout, AppendDeadline time.Duration

	detours sync.Map // preferred node -> detour (Client.from)
	follow  following
}

// link is a node's connection: c, read without a lock (an append queued under a producer's lock
// never waits for a dial: an earlier change), and mu, held by the one dial at a time.
type link struct {
	mu   sync.Mutex
	c    atomic.Pointer[conn]
	addr string
	// the node's id, once a node said it, and the dial that others wait for (linkShared), both under
	// following.mu
	id    *uint32
	flies *dialling
}

// Connect makes a client for the nodes at `nodes` (tcp://host:port each, or tls://host:port of
// nodes that serve TLS: see TLS). It dials nothing yet.
func Connect(nodes []string, token string) (*Client, error) {
	if len(nodes) == 0 {
		return nil, errors.New("leader0: no nodes")
	}
	cl := &Client{token: token, links: make([]link, len(nodes)), AppendWindow: 8,
		RPCTimeout: rpcTimeout, AppendDeadline: appendDeadline}
	cl.ctx, cl.stop = context.WithCancel(context.Background())
	for i, n := range nodes {
		if !isAddr(n) {
			return nil, fmt.Errorf("leader0: bad address (want tcp://host:port or tls://host:port): %s", n)
		}
		cl.addrs = append(cl.addrs, n)
		cl.links[i].addr = n
	}
	return cl, nil
}

func isAddr(n string) bool {
	a, ok := strings.CutPrefix(n, "tcp://")
	if !ok {
		a, ok = strings.CutPrefix(n, "tls://")
	}
	_, _, err := net.SplitHostPort(a)
	return ok && err == nil
}

// Close closes every connection of the client's requests (in-flight ones fail) and ends what
// runs in the background for it; a Follow has a connection of its own, closed by its Close.
func (cl *Client) Close() error {
	cl.stop() // (first: a link dialing now holds its mu, and is failed below once it has it)
	for i := range cl.count() {
		l := cl.at(i)
		l.mu.Lock()
		if c := l.c.Swap(nil); c != nil {
			c.fail(errors.New("client closed"))
		}
		l.mu.Unlock()
	}
	return nil
}

// awayFor is how long appends that begin at a node go on at the one that took one in its place,
// before the node is tried again.
const awayFor = 10 * time.Second

type detour struct {
	node  int
	until time.Time
}

// from is the node an append that begins at `preferred` is sent to first: a node that did not
// settle one lately is left for the one that did (a node cut off from its cluster answers only
// after its timeout, if it does).
func (cl *Client) from(preferred int) int {
	if d, ok := cl.detours.Load(preferred); ok && time.Now().Before(d.(detour).until) {
		return d.(detour).node
	}
	return preferred
}

// preferred is the node a stream's clients try first.
func (cl *Client) preferred(stream string) int {
	return int(xxh3.HashString(stream) % uint64(len(cl.addrs)))
}

func (cl *Client) rpcTimeout() time.Duration {
	if cl.RPCTimeout > 0 {
		return cl.RPCTimeout
	}
	return rpcTimeout
}

func (cl *Client) appendDeadline() time.Duration {
	if cl.AppendDeadline > 0 {
		return cl.AppendDeadline
	}
	return appendDeadline
}

// dial opens a connection to node i, unless the client is closed; Close ends a dial (and its
// TLS handshake and hello) in flight.
func (cl *Client) dial(ctx context.Context, i int) (*conn, error) {
	if cl.ctx.Err() != nil {
		return nil, ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(cl.ctx, cancel)()
	c, err := dial(ctx, cl.at(i).addr, cl.token, cl.TLS)
	if err != nil && cl.ctx.Err() != nil {
		return nil, ErrClosed
	}
	return c, err
}

// link is node i's connection, dialled by deadline d if it has none open.
func (cl *Client) link(ctx context.Context, i int, d time.Time) (*conn, error) {
	l := cl.at(i)
	if c := l.open(); c != nil {
		return c, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if c := l.open(); c != nil { // (another's dial, while this one waited)
		return c, nil
	}
	ctx, cancel := context.WithDeadline(ctx, d)
	defer cancel()
	c, err := cl.dial(ctx, i)
	if err != nil {
		return nil, err
	}
	l.c.Store(c)
	return c, nil
}

// open is the link's connection if it is open, else nil.
func (l *link) open() *conn {
	if c := l.c.Load(); c != nil && !c.closed() {
		return c
	}
	return nil
}

// call sends one request to node i; on any failure it drops the link, so a hung connection
// is not reused.
// Its deadline is the connection's to keep: a context a request only when the caller's ctx has
// a deadline of its own.
func (cl *Client) call(ctx context.Context, i int, kind byte, body []byte) (frame, error) {
	full := time.Now().Add(cl.rpcTimeout())
	d := full
	if cd, ok := ctx.Deadline(); ok && cd.Before(d) {
		d = cd
	}
	c, err := cl.link(ctx, i, d)
	if err != nil {
		return frame{}, NotSent{err}
	}
	heard := c.heard.Load()
	// (ctx ends its own wait; the frame's write is not bound by it: one cut short closes c)
	f, err := c.call(ctx, full, kind, body)
	// (where nodes name their leader, producers' home may be here: one that is heard, or was not
	// waited on for a whole time, keeps its connection, and one let go is not closed under them)
	switch {
	case err == nil:
	case !cl.leads():
		cl.drop(i, c, err)
	case c.silent(heard, full) || c.mute(cl.rpcTimeout()):
		cl.letGo(i, c, err)
	}
	return f, err
}

// gone is whether c closed, or nothing was heard on it since `heard`.
func (c *conn) gone(heard uint64) bool {
	return c.closed() || c.heard.Load() == heard
}

// silent is whether c closed, or nothing was heard on it since `heard`, until `full` and past it.
func (c *conn) silent(heard uint64, full time.Time) bool {
	return c.closed() || c.heard.Load() == heard && !time.Now().Before(full)
}

func (c *conn) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// NotSent is a request's error when no node it was for could be dialled (or answered the hello): it
// was sent nothing, so nothing was applied and its caller may send it again (rule R5, Rust's
// leader0_wire NotSent). One sent and not answered may have been applied, and is not one:
//
//	if errors.As(err, new(leader0.NotSent)) { ... }
type NotSent struct{ error }

func (e NotSent) Unwrap() error { return e.error }

// cause is why err's request was not sent, without saying that it was not; err, if it was sent.
func cause(err error) error {
	for ns := (NotSent{}); errors.As(err, &ns); {
		err = ns.error
	}
	return err
}

// lastOf is err, of the last attempt so far of a request sent to one node after another, `before` that
// of those before it: NotSent only if none of them was sent.
func lastOf(before, err error) error {
	if before != nil && !errors.As(before, new(NotSent)) {
		return cause(err)
	}
	return err
}

// drop takes c off link i, if it is still there, and fails it.
func (cl *Client) drop(i int, c *conn, err error) {
	if cl.at(i).c.CompareAndSwap(c, nil) {
		c.fail(err)
	}
}

// letGo takes c off link i, if it is still there: the next request dials the node again. What waits
// on c is answered there still: a slow answer to one request says nothing of the others.
func (cl *Client) letGo(i int, c *conn, err error) {
	if !cl.at(i).c.CompareAndSwap(c, nil) {
		return
	}
	c.mu.Lock()
	c.left.Store(true)
	if c.err == nil { // (on no link, Close does not find it)
		c.unhook = context.AfterFunc(cl.ctx, func() { c.fail(errors.New("client closed")) })
	}
	c.mu.Unlock()
	c.closeLeft()
}

// closeLeft closes c if it is let go and nothing waits on it.
func (c *conn) closeLeft() {
	if !c.left.Load() {
		return
	}
	c.qmu.Lock()
	c.mu.Lock()
	idle := c.out == 0 && len(c.waiting) == 0 && len(c.pending) == 0
	c.mu.Unlock()
	if idle { // (none begins meanwhile but by one that had c before: it is told so)
		c.fail(errors.New("let go"))
	}
	c.qmu.Unlock()
}

// appendOnce sends one attempt of an append to node i, and its answer: in the next AppendMany
// frame to it, with every append waiting when that frame goes, at most AppendWindow frames
// unanswered (leader0's crates/models/src/append_many.rs); alone, as an Append, with a window
// of 0. Its node reached, it is sent only if `sends` (nil: any) lets it.
func (cl *Client) appendOnce(ctx context.Context, i int, body []byte, sends func() bool) (frame, error) {
	ctx, cancel := context.WithTimeout(ctx, cl.rpcTimeout())
	defer cancel()
	d, _ := ctx.Deadline()
	var c *conn
	var err error
	if cl.leads() {
		c, err = cl.linkShared(ctx, i)
	} else {
		c, err = cl.link(ctx, i, d)
	}
	if err != nil {
		return frame{}, NotSent{err}
	}
	if sends != nil && !sends() {
		return frame{}, NotSent{errGoneOn}
	}
	if cl.AppendWindow <= 0 {
		return cl.call(ctx, i, kindAppend, body)
	}
	ch := make(chan answer, 1)
	cl.queue(i, c, body, func(a answer) { ch <- a })
	return awaitAnswer(ctx, ch)
}

// queue puts an append in c's next frame to node i, behind what waits already, now: appends
// queued in an order leave in it. Its answer goes to `answer`, once, from the connection's reader
// (not a goroutine an append).
func (cl *Client) queue(i int, c *conn, body []byte, answer func(answer)) {
	cl.enqueue(i, c, waiter{body: body, to: takes(answer)})
}

func (cl *Client) enqueue(i int, c *conn, w waiter) {
	c.qmu.Lock()
	c.waiting = append(c.waiting, w)
	failed, err := cl.pump(i, c)
	c.qmu.Unlock()
	if len(failed) > 0 { // (the connection's end: not under what the caller holds)
		go tell(failed, err, !c.left.Load())
	}
}

// queueNow is appendOnce's queue on the connection node i has open, without waiting: false if
// it has none (or appends go alone). A batch sent where nothing may wait (gate.send, under its
// lock) is queued so, in its place among the producer's batches.
func (cl *Client) queueNow(i int, w waiter) bool {
	if cl.AppendWindow <= 0 {
		return false
	}
	c := cl.at(i).open()
	if c == nil {
		return false
	}
	cl.enqueue(i, c, w)
	return true
}

// tell answers each of `ws`, whose connection closed, with err: by its node (gone), or let go here.
func tell(ws []waiter, err error, gone bool) {
	for _, w := range ws {
		w.to.take(answer{err: err, gone: gone}, w.home)
	}
}

func awaitAnswer(ctx context.Context, ch chan answer) (frame, error) {
	select {
	case a := <-ch:
		return a.f, a.err
	case <-ctx.Done():
		return frame{}, ctx.Err()
	}
}

// pump sends node i what waits for it on c, a frame at a time, while fewer than AppendWindow
// frames are unanswered (c.qmu held; a window of 0: each append alone, at once): a frame of one as
// an Append. Ack k is append k's, and an
// answer that is not one ack each fails them all: each is then retried on its own (append). The
// appends of frames it could not send, the connection closed, are its result, to be told so.
func (cl *Client) pump(i int, c *conn) ([]waiter, error) {
	var failed []waiter
	var err error
	for len(c.waiting) > 0 && (cl.AppendWindow <= 0 || c.out < cl.AppendWindow) {
		n := 1
		if cl.AppendWindow > 0 {
			n = frameOf(c.waiting)
		}
		group := c.waiting[:n:n]
		c.waiting = c.waiting[n:]
		kind, body := byte(kindAppend), group[0].body
		if n > 1 {
			bodies := make([][]byte, n)
			for k, w := range group {
				bodies[k] = w.body
			}
			kind, body = kindAppendMany, encodeAppendMany(bodies)
		}
		heard := c.heard.Load()
		_, err = c.begin(kind, body, time.Now().Add(cl.rpcTimeout()), func(f frame, err error) {
			cl.answered(i, c, kind, group, heard, f, err)
		})
		if err != nil {
			failed = append(failed, group...)
			continue
		}
		c.out++
	}
	return failed, err
}

// frameOf is how many of the appends waiting go in the next frame: as many as a frame holds, of
// its bytes and its parts, and at least one.
func frameOf(waiting []waiter) int {
	n, size := 1, 4+len(waiting[0].body)
	for n < min(len(waiting), maxPartsPerFrame) && size+4+len(waiting[n].body) <= maxFrameBytes-1024 {
		size += 4 + len(waiting[n].body)
		n++
	}
	return n
}

// answered tells a frame's appends its answer, once its slot is free and the next frame sent.
// `heard`: what was read of c when the frame was sent.
func (cl *Client) answered(i int, c *conn, kind byte, group []waiter, heard uint64, f frame, err error) {
	gone := err != nil && c.gone(heard)
	if err == nil && f.kind == kindError {
		err = fmt.Errorf("leader0: remote error: %s", f.body)
	}
	if err != nil && (gone || !cl.leads()) {
		cl.drop(i, c, err)
	}
	acks := [][]byte{f.body}
	if err == nil && kind == kindAppendMany {
		if f.kind != kindAck {
			err = fmt.Errorf("leader0: unexpected frame kind %d", f.kind)
		} else {
			acks, err = decodeAcks(f.body, len(group))
		}
	}
	c.qmu.Lock()
	c.out--
	failed, ferr := cl.pump(i, c)
	c.qmu.Unlock()
	for k, w := range group {
		if err != nil {
			w.to.take(answer{err: err, gone: gone}, w.home)
		} else {
			w.to.take(answer{f: frame{f.kind, acks[k]}}, w.home)
		}
	}
	tell(failed, ferr, true)
	c.closeLeft()
}

// control sends a control request to the first node that answers, from `start` round-robin.
func (cl *Client) control(ctx context.Context, start int, req control) (int, controlResp, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return 0, controlResp{}, err
	}
	n := len(cl.addrs)
	for i := range n {
		node := (start + i) % n
		f, e := cl.call(ctx, node, kindControl, body)
		if err = lastOf(err, e); err == nil {
			var r controlResp
			if f.kind != kindControlResp {
				err = fmt.Errorf("leader0: unexpected frame kind %d", f.kind)
			} else if err = json.Unmarshal(f.body, &r); err == nil {
				if r.Op == "nodes" {
					cl.follow.heard(r.Follows != nil)
				}
				return node, r, nil
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	return 0, controlResp{}, fmt.Errorf("leader0: no node answered: %w", err)
}

// ErrOldProtocol is a node whose hello answer says a peer protocol below this client's: it would
// close the connection on a frame of appends, and no release kept is one.
var ErrOldProtocol = errors.New("leader0: an older node")

// ErrClosed is a request to a client after its Close.
var ErrClosed = errors.New("leader0: client closed")

// backoff is the wait after `round` rounds of an append's attempts over every node, none
// settling it: 25 ms, doubled each round to 1 s, each drawn between half of it and all of it
// (jitter: the batches in flight of every producer do not come back together), so a node that
// answers Unknown at once, a full one, is not sent it as fast (crates/wire's `backoff`).
func backoff(round int) time.Duration {
	d := min(25*time.Millisecond<<min(max(round-1, 0), 6), time.Second)
	return d/2 + rand.N(d/2+1)
}

// ErrRefused is an append a node refused (a conflict, a rejection): none of the batch is stored.
// A batch sent after a refused one in its epoch is told refused too: stored or not, it lies past
// the refused one's gap, and no reader reads it (send its events again under new dedup ids:
// its copy past the gap may hold the old ones).
var ErrRefused = errors.New("leader0: append refused")

// ackStatus is the ack status a node refused an append with, wrapped in its error (ErrRefused,
// or ErrOutcomeUnknown after an attempt whose outcome was unknown): 2 (Conflict) or 4
// (Rejected, below the newest epoch of its writer the node holds: its fence). The producer
// tells a Rejected one apart (rule R18, Producer.finish).
type ackStatus byte

func (s ackStatus) Error() string { return fmt.Sprintf("status %d", byte(s)) }

// ackRejected is the ack status of a batch below its writer's newest epoch on the node.
const ackRejected ackStatus = 4

// fenced is whether err is a node's refusal by its fence (ack Rejected), its outcome unknown
// or not.
func fenced(err error) bool {
	var s ackStatus
	return errors.As(err, &s) && s == ackRejected
}

// ErrOutcomeUnknown is a batch whose outcome cannot be known and that is not sent again: refused
// after an attempt whose outcome was unknown (that attempt may be stored), or sent after such a
// batch in its epoch. Its events may be read once already, or never: sending them again may store
// them twice, and under their old dedup ids a node may drop them for a copy no reader reads.
// An owner's append its node took and did not answer, or answered unknown, is one too, as every
// append of that owner after it (Owner.Append).
var ErrOutcomeUnknown = errors.New("leader0: append outcome unknown, not sent again")

// ErrStillInFlight is the oldest batch's outcome unknown at its append deadline: it is sent
// again in its place, the oldest still, and no ack of a batch after it is told before it settles
// (Reap does not count it, Flush and Sync say it). A cursor reads a writer log only as far as it
// goes on without a gap.
var ErrStillInFlight = errors.New("leader0: append outcome unknown so far, sent again")

// append sends batch bytes, starting at `preferred` and failing over round-robin on transport
// errors, timeouts or Unknown outcomes until AppendDeadline. Retrying the same bytes is safe.
// Refused after an attempt whose outcome was unknown, its error is ErrOutcomeUnknown: that
// attempt may have stored it (the Pipeline model's `unsure`). At the deadline it is NotSent if no
// node could be dialled (unsettled).
func (cl *Client) append(ctx context.Context, preferred int, batch []byte, copies byte) error {
	var t tries
	return t.told(cl.appendQueued(ctx, time.Now(), preferred, cl.from(preferred%len(cl.addrs)), batch, copies, nil, nil, &t))
}

// tries is an append's attempts so far: how many, whether one may have stored it (answered
// Unknown or in no ack that reads, or failed once it may have been sent), and why the last did not
// settle it. Once `unknown` it stays so, and what is told of the append goes by it (told).
type tries struct {
	attempt int
	// the node of the last attempt
	node    int
	unknown bool
	last    error
	// asked as an attempt is about to be sent, its node reached (nil: it is)
	sends func() bool
	// told of an attempt that did not settle it (nil: nobody asks)
	failed func(attempt int, last error)
}

// told is what is told of an append that `err` settles: a refusal, or an old node's answer, says
// that nothing is stored of the attempt it answers; where another may have stored the batch, the
// outcome is unknown (the Pipeline model's `unsure`).
func (t *tries) told(err error) error {
	var s ackStatus
	switch {
	case !t.unknown || !errors.Is(err, ErrRefused) && !errors.Is(err, ErrOldProtocol):
		return err
	case errors.As(err, &s):
		return fmt.Errorf("%w after %d attempts: %v, then refused (%w)", ErrOutcomeUnknown, t.attempt, t.last, s)
	}
	return fmt.Errorf("%w after %d attempts: %v, then %v", ErrOutcomeUnknown, t.attempt, t.last, err)
}

// also counts what the attempts `u`, of the same append, left unknown.
func (t *tries) also(u *tries) {
	if u.unknown {
		t.unknown, t.last = true, u.last
	}
}

// settle takes attempt t.attempt's answer: whether it settles the append, and how it ended itself
// (told: what that is for the append).
func (t *tries) settle(f frame, err error) (bool, error) {
	var status byte
	if len(f.body) > 0 {
		status = f.body[0] &^ ackByID
	}
	switch {
	case errors.Is(err, ErrOldProtocol):
		// a deployment to fix, not a node to fail over from (it was sent nothing)
		return true, err
	case err != nil: // (a node that could not be dialled was sent nothing: rule R5)
		// (an attempt cut off by the deadline says nothing of why the ones before it failed)
		if cut := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded); !cut || t.last == nil {
			t.last = err
		}
		t.unknown = t.unknown || !errors.As(err, new(NotSent))
	case f.kind != kindAck || ackLen(f.body) != len(f.body):
		t.unknown = true
		t.last = fmt.Errorf("leader0: bad ack (kind %d, %d bytes)", f.kind, len(f.body))
	case status <= 1: // Ok, Duplicate
		return true, nil
	case status == 2 || status == 4: // Conflict, Rejected: this attempt stored none of it
		return true, fmt.Errorf("%w (%w)", ErrRefused, ackStatus(status))
	default: // Unknown: fewer copies than asked; retry
		t.unknown = true
		t.last = fmt.Errorf("leader0: append outcome unknown (status %d, %d copies)", status, f.body[1])
	}
	return false, nil
}

// unsettled is the error of an append that none of its attempts settled by its deadline, `last` the
// last one's: a NotSent only if none of them may have stored it (`may`), whatever the last one was.
func unsettled(attempts int, last error, may bool) error {
	if last == nil {
		last = errNoAnswer
	}
	if may {
		return fmt.Errorf("leader0: append outcome unknown after %d attempts: %w", attempts, cause(last))
	}
	return NotSent{fmt.Errorf("leader0: append reached no node after %d attempts: %w", attempts, cause(last))}
}

// after is where the retries of a batch sent to `sentTo` begin: the node that has since taken one
// in `preferred`'s place, else the next one.
func (cl *Client) after(preferred, sentTo int) int {
	if node := cl.from(preferred); node != sentTo {
		return node
	}
	return (sentTo + 1) % len(cl.addrs)
}

// appendQueued is append, begun at `start`, its first attempt at node `at` (the preferred one, or
// the one in its place), answered already (queueNow) unless first is nil. Where nodes name their
// leader it goes on to the next node, among those learnt too, and takes no other append there: one
// that is `free` (nil: any), until that errs; and an old node is passed over, unless all are.
// Its attempts are counted in t, which its error is to be told by.
func (cl *Client) appendQueued(ctx context.Context, start time.Time, preferred, at int, batch []byte, copies byte, first *answer, free func(node int) (bool, error), t *tries) error {
	ctx, cancel := context.WithDeadline(ctx, start.Add(cl.appendDeadline()))
	defer cancel()
	body := encodeAppend(copies, batch)
	n := len(cl.addrs)
	node := at
	leads := cl.leads()
	if leads {
		n = cl.count()
	}
	old, turn := 0, 0 // (old nodes in a row; nodes gone to or passed over)
	for t.attempt = 1; ; t.attempt++ {
		var f frame
		var err error
		if t.node = node; t.attempt == 1 && first != nil {
			f, err = first.f, first.err
		} else {
			f, err = cl.appendOnce(ctx, node, body, t.sends)
		}
		if old++; !errors.Is(err, ErrOldProtocol) {
			old = 0
		}
		if leads && old > 0 && old < n {
			t.last = errors.New(err.Error()) // (it was sent nothing; its text alone: it settles nothing)
		} else if done, err := t.settle(f, err); done {
			if err == nil && t.attempt > 1 && !leads {
				if node == preferred%n {
					cl.detours.Delete(preferred % n)
				} else {
					if cl.from(preferred%n) != node { // (set for its time once, not renewed by each batch)
						cl.detours.Store(preferred%n, detour{node, time.Now().Add(awayFor)})
					}
				}
			}
			return err
		}
		if t.failed != nil {
			t.failed(t.attempt, t.last)
		}
		for next := false; !next; {
			if ctx.Err() != nil {
				return unsettled(t.attempt, t.last, t.unknown)
			}
			if turn++; turn == 1 && !leads {
				node = cl.after(preferred%n, node)
			} else {
				node = (node + 1) % n
			}
			if turn%n == 0 {
				select {
				case <-time.After(backoff(turn / n)):
				case <-ctx.Done():
				}
			}
			if next = !leads || free == nil; !next {
				var err error
				if next, err = free(node); err != nil {
					return err
				} else if !next {
					old = 0 // (one passed over may be of this protocol)
				}
			}
		}
	}
}

// lastEpoch is the last epoch this process took (epochNow).
var lastEpoch atomic.Uint64

// epochNow is a producer's or an owner's epoch: the wall clock in nanoseconds, above every one
// this process took before, whatever the clock read. Two taken at once, or on a clock that read
// the same twice or went back, are never the same (two producers never share a writer and an
// epoch; the Rust SDK's epoch_nanos).
func epochNow() uint64 {
	now := uint64(time.Now().UnixNano())
	for {
		last := lastEpoch.Load()
		e := max(now, last+1)
		if lastEpoch.CompareAndSwap(last, e) {
			return e
		}
	}
}

// Producer returns a writer log of `stream` named `writer`, with a new (time-based) epoch.
// A Producer is not safe for concurrent use.
func (cl *Client) Producer(stream, writer string) *Producer {
	return &Producer{
		cl:     cl,
		log:    logID{stream, writer, epochNow()},
		copies: byte(min(len(cl.addrs), 2)),
		codec:  Zstd,
	}
}

// Consumer returns a reader of `stream` for `group`, starting at `start`.
func (cl *Client) Consumer(ctx context.Context, stream, group string, start Start) (*Consumer, error) {
	cur, missed, err := cl.resolve(ctx, stream, group, start)
	if err != nil {
		return nil, err
	}
	c := cl.ConsumerAt(stream, cur)
	c.group, c.missed = group, missed
	return c, nil
}

// ConsumerAt returns a reader from a cursor the caller kept; it has no group to commit to. The
// Missed kept beside the cursor goes with it (Consumer.SetMissed).
func (cl *Client) ConsumerAt(stream string, cursor Cursor) *Consumer {
	c := &Consumer{cl: cl, stream: stream, cursor: Cursor{}, missed: Missed{}, node: cl.preferred(stream),
		foldAt: foldAt, foldAfter: time.Now(), dedupCap: DedupMaxEntries}
	for l, s := range cursor {
		c.cursor[l] = s
	}
	return c
}

func (cl *Client) resolve(ctx context.Context, stream, group string, s Start) (Cursor, Missed, error) {
	switch s.kind {
	case startBeginning:
		return Cursor{}, Missed{}, nil
	case startEnd:
		at, err := cl.cursorAt(ctx, stream, ^uint64(0))
		return at, Missed{}, err
	case startTime:
		at, err := cl.cursorAt(ctx, stream, s.timeMs)
		return at, Missed{}, err
	}
	switch w, err := cl.position(ctx, stream, group); {
	case err != nil:
		return nil, nil, err
	case w != nil:
		return cursorFromWire(*w.Cursor), missedFromWire(w.Missed), nil
	}
	return cl.resolve(ctx, stream, group, *s.or)
}

// cursorAt is where a reader of stream that starts at timeMs starts (^uint64(0): the end), from
// as many of the stream's nodes as meet every two that acknowledged a batch (a consumer's need):
// one node behind, or that holds nothing of the stream yet, answers a start before events logged
// long before that time (crates/models/src/start_time.rs, rule quorum; Rust's Client::cursor_at).
func (cl *Client) cursorAt(ctx context.Context, stream string, timeMs uint64) (Cursor, error) {
	start := cl.preferred(stream)
	its, n, err := cl.nodesOf(ctx, stream, start)
	if n == 0 { // (no node said where the stream is: an error, as Rust)
		return nil, fmt.Errorf("leader0: where a reader of %s starts: %w", stream, cmp.Or(err, errors.New("no node says where the stream is")))
	}
	nodes := readers(its, err, len(cl.addrs), start)
	n = max(n, len(nodes))    // (with none of its names this client's, any address may not be the stream's)
	need := n - min(n, 2) + 1 // the producers' copies: two at most
	if len(nodes) < need {
		asked, r, _ := cl.control(ctx, start, control{Op: "nodes", Stream: stream})
		names := make([]string, len(r.Nodes))
		for i, m := range r.Nodes {
			names[i] = cmp.Or(m.Addr, cl.addrs[asked]) // (the one asked names itself by none)
		}
		return nil, fmt.Errorf("leader0: where a reader of %s starts needs %d nodes, and this client was given the addresses of %d of the stream's: spell them as the nodes name themselves: %s", stream, need, len(nodes), strings.Join(names, ", "))
	}
	req := control{Op: "cursor_at", Stream: stream, TimeMs: &timeMs}
	answers, err := cl.askQuorum(ctx, nodes, need, req, "cursor")
	if err != nil {
		return nil, fmt.Errorf("leader0: where a reader of %s starts: %w", stream, err)
	}
	as := make([]startAnswer, len(answers))
	for i, a := range answers {
		if a.r.Cursor == nil {
			return nil, errors.New("leader0: an answer to cursor_at of no cursor")
		}
		as[i] = startAnswer{cursorFromWire(*a.r.Cursor), cursorFromWire(a.r.Gaps), cursorFromWire(a.r.Taken)}
	}
	return startAt(as), nil
}

// startAnswer is a node's answer to cursor_at: its position; the first sequence it lacks of each log
// it lacks the one just before that of; and the logs whose batch before either place its retention
// took.
type startAnswer struct{ at, gaps, taken Cursor }

// startAt is the start from several nodes' answers (Rust's start_at, the StartTime model in
// crates/models/src/start_time.rs). Per writer log the furthest a node vouches for: all up to its
// position was sent before that time, or up to the first of the gap that ends there (rules
// furthest, gaps); nothing, if retention took the batch before it, logged whenever (rule taken).
// But no less than the least position answered, which an acknowledged batch logged since is at or
// past, on the node asked that holds it (rule held: a gap retention made everywhere never fills).
func startAt(answers []startAnswer) Cursor {
	out, least := Cursor{}, Cursor{}
	for _, a := range answers {
		for l, at := range a.at {
			if x, ok := least[l]; !ok || at < x {
				least[l] = at
			}
			if gap, ok := a.gaps[l]; ok {
				at = min(at, gap)
			}
			if _, ok := a.taken[l]; ok {
				at = 0
			}
			out[l] = max(out[l], at)
		}
	}
	for l, at := range least {
		out[l] = max(out[l], at)
	}
	return out
}

// Latest is a compacted stream's newest value of every key.
// It is merged from as many of the stream's nodes as meet every two that acknowledged a put (a
// consumer's need), each key's newest by the order its node answers with it
// (crates/models/src/latest.rs, rules `quorum` and `ordered`): one node's answer missed a put
// the other two acknowledged.
func (cl *Client) Latest(ctx context.Context, stream string) ([]Entry, error) {
	start := cl.preferred(stream)
	its, total, err := cl.nodesOf(ctx, stream, start)
	nodes, need, short := cl.quorum(readers(its, err, len(cl.addrs), start), total)
	answers, err := cl.askQuorum(ctx, nodes, need, control{Op: "latest", Stream: stream}, "latest")
	if err != nil {
		return nil, fmt.Errorf("leader0: the newest values of %s%s: %w", stream, short, err)
	}
	as := make([]latestAnswer, len(answers))
	for i, a := range answers {
		as[i] = latestAnswer{a.r.entries(), a.r.Order, a.r.Floor}
	}
	return mergeLatest(as).entries, nil
}

// placed is a node's answer, with the node's place in the order asked.
type placed struct {
	at int
	r  controlResp
}

// askQuorum asks the first need of nodes at once, and the next for each that fails or answers
// other than op: the answers, once need have; with fewer, once every node was asked, those it
// has and an error (Rust's Client::ask_quorum).
func (cl *Client) askQuorum(ctx context.Context, nodes []int, need int, req control, op string) ([]placed, error) {
	body, _ := json.Marshal(req)
	type result struct {
		a   placed
		err error
	}
	results := make(chan result, len(nodes))
	ask := func(at int) {
		f, err := cl.call(ctx, nodes[at], kindControl, body)
		var r controlResp
		switch {
		case err != nil:
		case f.kind != kindControlResp:
			err = fmt.Errorf("leader0: unexpected frame kind %d", f.kind)
		case json.Unmarshal(f.body, &r) != nil || r.Op != op:
			err = fmt.Errorf("leader0: unexpected answer to %s: %.100s", req.Op, f.body)
		}
		results <- result{placed{at, r}, err}
	}
	next, asking := 0, 0
	for ; next < min(need, len(nodes)); next++ {
		asking++
		go ask(next)
	}
	var answers []placed
	var last error
	for asking > 0 {
		r := <-results
		asking--
		if r.err != nil {
			last = r.err
		} else {
			answers = append(answers, r.a)
		}
		if len(answers) == need {
			return answers, nil
		}
		if len(answers)+asking < need && next < len(nodes) {
			asking++
			go ask(next)
			next++
		}
	}
	// (and the answers it has: a reader that can settle for fewer takes them)
	return answers, fmt.Errorf("leader0: %d of the %d nodes needed answered: %w", len(answers), need, last)
}

// position is group's committed position on stream, read from as many of the client's nodes
// as meet every two copies of a commit (n - 1 of n), the newest by newestPosition (the Resume
// model in leader0's crates/models/src/consumers.rs, `quorum_read`; Rust's Client::position):
// one node, down while a commit was acknowledged and not yet repaired, answers an older one, or
// none. That holds when a commit is acknowledged on two nodes (target_copies 2 or more, in two
// failure domains), and when that many answer: with fewer up, the newest of those that answer,
// no worse than one node's (this client logs nothing: the SDK's doc and the spec say so).
// Limitation: the nodes the client was given, not the cluster's list; given fewer, it reads
// n - 1 of those.
func (cl *Client) position(ctx context.Context, stream, group string) (*controlResp, error) {
	n, start := len(cl.addrs), cl.preferred(stream)
	nodes := make([]int, n)
	for i := range nodes {
		nodes[i] = (start + i) % n
	}
	need := n - min(n, 2) + 1 // meets every two nodes a commit is acknowledged on (Node::majority)
	req := control{Op: "position", Group: group, Stream: stream}
	answers, err := cl.askQuorum(ctx, nodes, need, req, "cursor")
	if len(answers) == 0 {
		return nil, err
	}
	return newestPosition(answers), nil
}

// newestPosition is the group's position from nodes' answers (Rust's newest_position, the
// Resume model's `quorum_read` and rule A, ResumeLogs' LogFloor): the join of those of the
// highest generation (joinPositions), each its node's own join, so the join of every commit
// those nodes hold. An answer of no position says nothing of the others.
func newestPosition(answers []placed) *controlResp {
	var best *controlResp
	for _, a := range answers {
		if a.r.Cursor == nil {
			continue
		}
		r := a.r
		if best != nil {
			// (what either's readers missed, of one generation)
			missed := missedFromWire(r.Missed)
			if best.Generation == r.Generation {
				missed = missed.join(missedFromWire(best.Missed))
			} else if best.Generation > r.Generation {
				missed = missedFromWire(best.Missed)
			}
			r.Generation, r.Cursor = joinPositions(best.Generation, *best.Cursor, r.Generation, *r.Cursor)
			r.Missed = missed.of(cursorFromWire(*r.Cursor)).wire()
		}
		best = &r
	}
	return best
}

// joinPositions is two commits of a group's position as one (Rust's join_positions): the
// higher generation's whole; of one generation, per writer log the further of where each reads
// it from (position: a log it does not name is read for good below a later epoch's mark, else
// from its start), in its normal form. A pointwise max: the same whatever the order.
func joinPositions(ga uint64, a wireCursor, gb uint64, b wireCursor) (uint64, *wireCursor) {
	if ga != gb {
		g, c := ga, a
		if gb > ga {
			g, c = gb, b
		}
		return g, normalPosition(cursorFromWire(c)).wire()
	}
	ca, cb := cursorFromWire(a), cursorFromWire(b)
	reads := func(c Cursor, l Log) uint64 {
		s, _ := position(c, l)
		return s
	}
	out := Cursor{}
	for _, c := range []Cursor{ca, cb} {
		for l := range c {
			out[l] = max(reads(ca, l), reads(cb, l))
		}
	}
	return ga, normalPosition(out).wire()
}

// normalPosition is c in the fewest entries that read as it does (Rust's `normal`): per writer
// with a mark (its highest folded epoch), none below its floor (the lowest epoch below the
// mark it names short of its end, or else the mark), no other folded one below the mark, and
// none at its start above the mark.
func normalPosition(c Cursor) Cursor {
	marks, floors := map[string]uint64{}, map[string]uint64{}
	for l, s := range c {
		if m, ok := marks[l.Writer]; s == folded && (!ok || l.Epoch > m) {
			marks[l.Writer] = l.Epoch
		}
	}
	for w, m := range marks {
		floors[w] = m
	}
	for l, s := range c {
		if m, ok := marks[l.Writer]; ok && s != folded && l.Epoch < m && l.Epoch < floors[l.Writer] {
			floors[l.Writer] = l.Epoch
		}
	}
	out := Cursor{}
	for l, s := range c {
		f, hasFloor := floors[l.Writer]
		m, hasMark := marks[l.Writer]
		below := hasFloor && l.Epoch < f
		unread := s == 0 && (!hasMark || l.Epoch > m)
		marked := s == folded && hasMark && l.Epoch < m
		if !below && !unread && !marked {
			out[l] = s
		}
	}
	return out
}

// generation is group's generation on stream by rule A, as its nodes have it (position), and
// what its readers missed.
func (cl *Client) generation(ctx context.Context, stream, group string) (uint64, Missed, error) {
	r, err := cl.position(ctx, stream, group)
	if err != nil || r == nil {
		return 0, nil, err
	}
	return r.Generation, missedFromWire(r.Missed), nil
}

// Rewind takes group back on stream to cursor on purpose (the start: an empty Cursor): a
// commit of the group's next generation, which every node keeps over any commit of the one
// before (the Resume model's rule A), a late or retried one too; a Commit never moves a group
// back. A consumer opened before it still commits under the generation before, and is ignored
// until it is opened again.
func (cl *Client) Rewind(ctx context.Context, stream, group string, cursor Cursor) error {
	// (what the group missed before cursor stays said)
	g, missed, err := cl.generation(ctx, stream, group)
	if err != nil {
		return err
	}
	return cl.commit(ctx, cl.preferred(stream), stream, group, cursor, missed, g+1)
}

// commit stores cursor, and what of it its reader missed, as group's position on stream at
// generation g.
func (cl *Client) commit(ctx context.Context, node int, stream, group string, cursor Cursor, missed Missed, g uint64) error {
	_, resp, err := cl.control(ctx, node, control{Op: "commit", Group: group, Stream: stream, Cursor: cursor.wire(),
		Generation: g, Missed: missed.of(cursor).wire()})
	if err != nil {
		return err
	}
	if resp.Op != "committed" {
		return fmt.Errorf("leader0: unexpected %s response", resp.Op)
	}
	return nil
}

// nodesOf is the stream's nodes (Control::Nodes), as the first node that answers from `start`
// has them: their indexes here, and how many there are. A node this client was not given is
// left out of the indexes, not of the count.
func (cl *Client) nodesOf(ctx context.Context, stream string, start int) ([]int, int, error) {
	its, n, _, err := cl.nodesAndDedup(ctx, stream, start)
	return its, n, err
}

// nodesAndDedup is nodesOf, and the nodes' dedup window and cap (ms, ids), if they keep one.
func (cl *Client) nodesAndDedup(ctx context.Context, stream string, start int) ([]int, int, *[2]uint64, error) {
	asked, r, err := cl.control(ctx, start, control{Op: "nodes", Stream: stream})
	if err != nil {
		return nil, 0, nil, err
	}
	return cl.given(asked, r, stream)
}

// given is nodesAndDedup, as node `asked` answered.
func (cl *Client) given(asked int, r controlResp, stream string) ([]int, int, *[2]uint64, error) {
	if r.Op != "nodes" {
		return nil, 0, nil, fmt.Errorf("leader0: unexpected %s response", r.Op)
	}
	var its []int
	for _, m := range r.Nodes {
		if m.Addr == "" { // (the node itself, under its config's list)
			its = append(its, asked)
			continue
		}
		for i, a := range cl.addrs {
			if a == m.Addr { // (once: an address given twice is one node)
				its = append(its, i)
				break
			}
		}
	}
	if len(its) == 0 {
		// (known by other names: how many they are, and their window, hold all the same)
		return nil, len(r.Nodes), r.Dedup, fmt.Errorf("leader0: no node of stream %q is one this client has", stream)
	}
	return its, len(r.Nodes), r.Dedup, nil
}

// readers is the nodes a consumer reads from, the one it last read from first: the stream's
// nodes, or all `n` the client has if the cluster's nodes do not say which they are.
func readers(its []int, err error, n, last int) []int {
	if err != nil {
		its = make([]int, n)
		for i := range its {
			its[i] = i
		}
	}
	at := 0
	for i, x := range its {
		if x == last {
			at = i
			break
		}
	}
	return append(append([]int(nil), its[at:]...), its[:at]...)
}

// quorum is the nodes to ask for what every acknowledged batch is in, and how many must answer: of
// the stream's `total` nodes, all but one (0: no node said, and it is on as many as `its`). `its`
// first; the client's others too, if the stream has more nodes than those (one this client was not
// given, or knows by another name): one that does not hold the stream passes a read on, and gives no
// "nothing more" and no newest values. Then an error says so too (the last return).
func (cl *Client) quorum(its []int, total int) ([]int, int, string) {
	if total == 0 {
		total = len(its)
	}
	short := ""
	if len(its) < total {
		short = fmt.Sprintf(" (the stream has %d nodes, and this client was given the addresses of %d)", total, len(its))
		for i := range cl.addrs {
			if !slices.Contains(its, i) {
				its = append(its, i)
			}
		}
	}
	return its, total - min(total, 2) + 1, short // the producers' copies: two at most
}

// ends is what a fold of a cursor of `stream` goes by (Control::Ends): the answer of each of
// the stream's nodes. An error if one does not answer, or is of a version before it.
func (cl *Client) ends(ctx context.Context, stream string) ([]ends, error) {
	its, _, err := cl.nodesOf(ctx, stream, cl.preferred(stream))
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(control{Op: "ends", Stream: stream})
	if err != nil {
		return nil, err
	}
	var out []ends
	for _, node := range its {
		f, err := cl.call(ctx, node, kindControl, body)
		if err != nil {
			return nil, err
		}
		if f.kind != kindControlResp {
			return nil, fmt.Errorf("leader0: a node's answer to ends is of frame kind %d", f.kind)
		}
		var r controlResp
		if err := json.Unmarshal(f.body, &r); err != nil {
			return nil, err
		}
		a, err := r.ends()
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

// newest is the newest epoch of `writer` the nodes of `stream` that answer name
// (Control::Ends): the epoch below which they take no batch of it. A node that does not answer
// is passed over; 0 if none answers (Rust's Client::newest).
func (cl *Client) newest(ctx context.Context, stream, writer string) uint64 {
	its, _, err := cl.nodesOf(ctx, stream, cl.preferred(stream))
	if err != nil {
		return 0
	}
	body, err := json.Marshal(control{Op: "ends", Stream: stream})
	if err != nil {
		return 0
	}
	var top uint64
	for _, node := range its {
		f, err := cl.call(ctx, node, kindControl, body)
		if err != nil || f.kind != kindControlResp {
			continue
		}
		var r controlResp
		if json.Unmarshal(f.body, &r) != nil {
			continue
		}
		if a, err := r.ends(); err == nil {
			top = max(top, a.fences[writer])
		}
	}
	return top
}

// nextEpoch is a producer's epoch after a refusal: above its own (`old`), and above `newest`,
// the newest epoch of its writer a node fences below (0: none known), whatever the clock (`now`)
// reads, saturating at MaxUint64 (the CursorBound model in crates/models/src/cursor.rs,
// NewestPlusOne; Rust's next_epoch). An owner's claim after a refusal is one of no `old`, past the
// fence named (Own; the OwnedClockAhead model, past_fence).
func nextEpoch(now, old, newest uint64) uint64 {
	up := func(e uint64) uint64 { return e + min(1, ^uint64(0)-e) }
	return max(now, up(old), up(newest))
}

// nextFold is when a consumer whose cursor is `n` long after a fold (`asked`: it was asked of
// every node) folds next: at what length, and not before when.
func nextFold(n int, asked bool, now time.Time) (int, time.Time) {
	// (once it is longer: writers that each started once fold nothing)
	step := foldAt / 16
	if asked {
		step = foldAt
	}
	after := now
	if n >= foldNear {
		after = now.Add(foldRetry)
	}
	return min(n+step, foldNear), after
}

// fold folds `cursor` by what each of the stream's nodes says (crates/client's fold; the
// CursorBound model, crates/models/src/cursor.rs, Fold). Per writer, an epoch below the one every node fences below
// takes no new batch; one the cursor, or retention, is at the end of on every node is read for
// good. The newest of those it names becomes the writer's mark, and every epoch at or below it
// is dropped from the cursor, or named at its position if it is not at its end.
func fold(cursor Cursor, answers []ends) {
	if len(answers) == 0 {
		return
	}
	fence := map[string]uint64{}
	for w, f := range answers[0].fences {
		fence[w] = f
	}
	for _, a := range answers[1:] {
		for w, f := range fence {
			if x, ok := a.fences[w]; ok {
				fence[w] = min(f, x)
			} else {
				delete(fence, w)
			}
		}
	}
	for writer, f := range fence {
		done := func(l Log) bool {
			at, _ := position(cursor, l)
			if at == folded {
				return true
			}
			for _, a := range answers {
				if te, ok := a.logs[l]; ok && max(at, te[0]) < te[1] {
					return false
				}
			}
			return true
		}
		var below []Log
		for l := range cursor {
			if l.Writer == writer && l.Epoch < f {
				below = append(below, l)
			}
		}
		sort.Slice(below, func(i, j int) bool { return below[i].Epoch < below[j].Epoch })
		// (the newest it names at its end, its old mark too: a fold only if it drops a log)
		var mark uint64
		have, drops := false, false
		for _, l := range below {
			if done(l) {
				mark, have = l.Epoch, true
				drops = drops || cursor[l] != folded
			}
		}
		if !have || !drops {
			continue
		}
		logs := map[Log]bool{}
		for l := range cursor {
			if l.Writer == writer && l.Epoch <= mark {
				logs[l] = true
			}
		}
		for _, a := range answers {
			for l := range a.logs {
				if l.Writer == writer && l.Epoch <= mark {
					logs[l] = true
				}
			}
		}
		at := map[Log]*uint64{}
		for l := range logs {
			if !done(l) {
				p, _ := position(cursor, l)
				at[l] = &p
			} else {
				at[l] = nil
			}
		}
		for l, p := range at {
			if p != nil {
				cursor[l] = *p
			} else {
				delete(cursor, l)
			}
		}
		// (a later mark of a fold when more nodes fenced more says it already)
		m := Log{writer, mark}
		if p, ok := position(cursor, m); !ok || p != folded {
			cursor[m] = folded
		}
	}
}

// Producer appends events of one writer log in batches. A writer log is dense from sequence 0
// within an epoch: a cursor reads it only as far as it goes on without a gap, and stops at a gap
// until it fills. A producer never leaves one: a batch whose outcome is unknown is sent
// again as it was, and after one refused the producer goes on in a new epoch of its writer from 0.
type Producer struct {
	cl      *Client
	log     logID
	nextSeq uint64
	events  []pending
	bytes   int
	copies  byte
	// the stream's first node, once asked (`home`)
	home  int
	asked bool
	// no node said: asked again once an append was acknowledged since (gate.acked)
	unsaid   bool
	codec    BatchCodec
	inFlight []flight // oldest first
	// the bytes of the batches in flight (MaxInFlightBytes)
	flyingBytes int
	// the dedup ids of the batches in flight, and whether this producer sent any (Send with an id)
	flying map[uint64]bool
	// the epoch before this one ended at a batch whose outcome is unknown, not at a refused one:
	// its younger batches are told the same (the Pipeline model's `unsure`)
	unsure bool
	dedups bool
	gate   gate
	// the riders in flight, which MaxInFlight does not count: the batches do (Producer.hold)
	riders int
	// the epoch began at a refusal by a node's fence; it goes past the writer's newest epoch
	// its nodes name before a batch of it is sent (pastFence)
	fenced bool
}

// gate counts a producer's appends unanswered (CoalesceAt), shared with their goroutines, and
// holds the batch Flush fills meanwhile, sent once fewer are unanswered (Producer.hold).
type gate struct {
	mu   sync.Mutex
	busy int
	// refusals so far: an answer to a send of before one counts for nothing (leaveEpoch)
	epoch int
	held  *held
	acked bool // an append was, since the producer last asked where its stream is
	// the node its batches go to first (`at`, for preferred node `home`), kept while any is
	// unanswered on an open link to it, so that they leave in sequence
	home, at int
	// where nodes name their leader, `at` is the home that its appends move from (follow.go)
	moves
	// tests: the node's answer to an attempt of b (nil: the client's append)
	appendFn func(b []byte) error
}

// held is a batch not sent yet: the events of contiguous sequences from first, their bytes as
// Put counts them, and, once sent, its bytes (never changed after: a retry sends them again).
type held struct {
	log    logID
	first  uint64
	events []pending
	bytes  int
	codec  BatchCodec
	ack    chan error
	batch  []byte
	// where it goes first and the copies it asks for, as its producer had them
	node   int
	copies byte
}

// send sends b in the background, its outcome on ch, counted unanswered meanwhile (g.mu held).
// Its answer sends the batch held once fewer than CoalesceAt are unanswered.
// Its first attempt is queued now, under the lock, on its node's open connection: a writer's
// batches leave in sequence (the Rust SDK's model_send_order;
// TestAWritersBatchesReachTheNodeInSequenceOrder). The connection's reader takes its answer: a
// goroutine only for the attempts after one that did not settle it.
func (g *gate) send(cl *Client, node int, copies byte, b []byte, ch chan error) {
	if g.appendFn != nil {
		epoch := g.epoch
		g.busy++
		go func() { g.answered(cl, epoch, g.appendFn(b), ch) }()
		return
	}
	o := &outgoing{cl: cl, g: g, epoch: g.epoch, node: node, body: encodeAppend(copies, b), ch: ch, start: time.Now()}
	if cl.leads() {
		g.give(o)
		return
	}
	if home := node % len(cl.addrs); g.busy == 0 || g.home != home {
		if at := cl.from(home); at != g.at {
			// (a move, as gate.move's: what another node took at the one before is forgotten, and none
			// of the new one's own is stored yet)
			g.stored.moved()
			g.own = false
		}
		g.home, g.at, g.since, g.conn = home, cl.from(home), o.start, nil
	}
	g.wait(o)
	o.at, o.attempt = g.at, 1
	if cl.queueNow(o.at, waiter{body: o.body, to: o}) {
		o.flies(attempt{node: o.at})
	} else {
		// (no open link: each goes by its own goroutine, in no order: to the node that has taken one
		// in the preferred one's place, if one has, so a busy producer leaves a node it cannot reach)
		g.at = cl.from(g.home)
		o.at = g.at
		o.alone(nil)
	}
}

// answered takes an append's outcome: one fewer unanswered, the batch held sent if that leaves
// fewer than CoalesceAt, and the outcome told.
func (g *gate) answered(cl *Client, epoch int, err error, ch chan error) {
	g.mu.Lock()
	g.over(cl, epoch, err)
	g.mu.Unlock()
	ch <- err
}

// over is answered, g.mu held, and the outcome not told.
func (g *gate) over(cl *Client, epoch int, err error) {
	g.acked = g.acked || err == nil
	if epoch == g.epoch {
		if g.busy--; g.busy < CoalesceAt {
			g.launch(cl)
		}
	}
}

// launch sends the batch held, if one is (g.mu held): its events encoded once, the bytes every
// attempt sends.
func (g *gate) launch(cl *Client) {
	h := g.held
	if h == nil {
		return
	}
	g.held = nil
	b, err := encodeBatch(h.log, h.first, h.events, h.codec)
	if err != nil { // (not reached: hold kept it within the batch limits; nothing sent)
		h.ack <- fmt.Errorf("%w: %w", ErrRefused, err)
		return
	}
	h.batch = b
	g.send(cl, h.node, h.copies, b, h.ack)
}

// flight is a batch sent: its outcome, the dedup ids it carried, its epoch, and whether its
// outcome was unknown at a deadline it was sent again after (not if no node could be dialled).
type flight struct {
	ack     chan error
	ids     []uint64
	batch   []byte
	epoch   uint64
	retried bool
	// what it adds to flyingBytes; held: the first of a batch not sent yet, its bytes there once
	// sent; rider: a Flush that joined it, with no bytes and its outcome at once (Producer.hold)
	size  int
	held  *held
	rider bool
}

// given is a rider's outcome (closed: nil to every receive).
var given = func() chan error { c := make(chan error); close(c); return c }()

// SetCompression turns payload compression (one zstd block per batch, the default) on or off.
func (p *Producer) SetCompression(on bool) {
	p.codec = Uncompressed
	if on {
		p.codec = Zstd
	}
}

// SetBatchCodec sets how each batch's payloads are compressed: Zstd (the default) stores about
// 1.5 times fewer bytes than LZ4, which takes about half its CPU.
func (p *Producer) SetBatchCodec(c BatchCodec) { p.codec = c }

// Send buffers an event with its dedup id (a Redpanda dedup fork's redpanda-dedup-key; empty: never
// deduplicated), sent as DedupKey says. Flush sends it; flush when IsFull.
func (p *Producer) Send(timeUs uint64, dedupID, payload []byte) {
	p.dedups = p.dedups || len(dedupID) > 0
	p.Put(timeUs, DedupKey(dedupID), payload)
}

// Put buffers an event of a compacted stream: key is its compaction key, kept as is.
func (p *Producer) Put(timeUs uint64, key, payload []byte) {
	p.bytes += 14 + len(key) + len(payload)
	p.events = append(p.events, pending{timeUs, append([]byte(nil), key...), append([]byte(nil), payload...)})
}

// IsFull reports whether the buffered events should be flushed.
func (p *Producer) IsFull() bool {
	return len(p.events) >= MaxBatchEvents || p.bytes >= MaxBatchBytes
}

// InFlight is the number of Flushes whose batches are sent and not yet acknowledged, those that
// joined the batch held while CoalesceAt appends were unanswered included.
func (p *Producer) InFlight() int { return len(p.inFlight) }

// Flush sends the buffered events as one batch, keeping up to MaxInFlight batches of up to
// MaxInFlightBytes waiting for their acks (it waits for the oldest beyond that); Sync waits for
// all of them. An append keeps retrying the same bytes for up to AppendDeadline whatever ctx
// does, and the oldest is sent again in its place past it (ErrStillInFlight), until the client's
// Close; ctx bounds only the wait.
func (p *Producer) Flush(ctx context.Context) error {
	if p.flying == nil {
		p.flying = map[uint64]bool{}
	}
	if len(p.events) == 0 {
		return nil
	}
	// A node drops the copy of an id that reaches it second, and batches in flight reach it in
	// any order: a batch that repeats an id of one in flight (the application's retry of an
	// event) waits for it, so the first one sent is the one kept and the events stay in the
	// order they were sent (the Retry model in crates/models/src/client.rs).
	var ids []uint64
	if p.dedups {
		for _, e := range p.events {
			if len(e.key) > 0 {
				ids = append(ids, idDigest(e.key))
			}
		}
	}
	most := MaxInFlight
	for _, id := range ids {
		if p.flying[id] {
			most = 1
		}
	}
	// (room for it first; an id in flight empties the window, so none is unanswered and nothing
	// is held)
	for len(p.inFlight)-p.riders >= most || (len(p.inFlight) > 0 && p.flyingBytes+p.bytes > MaxInFlightBytes) {
		if err := p.waitOldest(ctx); err != nil {
			return err
		}
	}
	p.pastFence(ctx)
	if p.hold(ids) {
		return nil
	}
	// (encoded before the wait, which changes nothing it holds: an outcome that moves the
	// epoch or the sequence returns here)
	b, err := encodeBatch(p.log, p.nextSeq, p.events, p.codec)
	if err != nil {
		return err
	}
	for len(p.inFlight)-p.riders >= most || (len(p.inFlight) > 0 && p.flyingBytes+len(b) > MaxInFlightBytes) {
		if err := p.waitOldest(ctx); err != nil {
			return err
		}
	}
	if p.flying == nil {
		p.flying = map[uint64]bool{}
	}
	for _, id := range ids {
		p.flying[id] = true
	}
	// once (again if no node said, once one took a batch: it may say now): the stream's nodes, and
	// as many copies as they say, two at most (not the one of a cluster of one, for a client given one node of many; nor more than a stream on one node
	// takes). Without a dedup window, independent writer logs spread across all holders so one
	// node does not take every origin append; with dedup, all writers stay on its[0].
	p.gate.mu.Lock()
	ask := !p.asked || p.unsaid && p.gate.acked
	p.gate.acked = p.gate.acked && !ask
	p.gate.mu.Unlock()
	if ask {
		p.home = p.cl.preferred(p.log.Stream)
		asked, r, err := p.cl.whereIs(ctx, p.log.Stream, p.home)
		var its []int
		var n int
		var dedup *[2]uint64
		if err == nil {
			its, n, dedup, err = p.cl.given(asked, r, p.log.Stream)
		}
		if n > 0 { // (by whatever names)
			p.copies = byte(min(n, 2))
		}
		if err == nil {
			home := its[0]
			if dedup == nil && len(its) > 1 {
				home = its[xxh3.HashString(p.log.Stream+"\x00"+p.log.Writer)%uint64(len(its))]
			}
			p.home = home
		}
		// (where nodes name their leader, the first they list, whatever the writer: R21, rule 1)
		if n > 0 && p.cl.leads() {
			if first := p.cl.members(asked, r.Nodes)[0]; first >= 0 {
				p.home = first
				p.gate.mu.Lock()
				p.gate.start(p.cl, first)
				p.gate.mu.Unlock()
			}
		}
		p.asked, p.unsaid = true, n == 0
	}
	p.put(ctx, ids, b, p.log.Epoch)
	p.nextSeq += uint64(len(p.events))
	p.events, p.bytes = p.events[:0], 0 // (its room kept for the next batch)
	return nil
}

// hold puts the buffered events in the batch held while CoalesceAt appends are unanswered, and
// whether it did: they join it while their sequences follow its own, their codec is its own and
// it stays within the batch limits; otherwise they start a new one, and the one held before,
// full, of an older epoch or of another codec, goes now. Joined or not, a batch sent is never changed, so a retry is its very bytes.
// Each Flush keeps its own place in flight, told oldest first: the first of a batch held waits
// for its outcome, and each that joined it (a rider, its outcome given at once) is told only
// past that one: acked with it, or past its refusal as the younger of its epoch are (finish).
func (p *Producer) hold(ids []uint64) bool {
	g := &p.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.busy < CoalesceAt {
		return false // (none is held below CoalesceAt: the answer that drops below sends it)
	}
	// (one the encoder may refuse goes as a batch alone, after the one held: its error its own,
	// and the batch held within the limits, its launch never refused; and so one before which the
	// producer asks again where its stream is, however steadily it flushes)
	tooLong := func(e pending) bool { return len(e.key) > maxKey }
	if p.unsaid && g.acked || len(p.events) > MaxBatchEvents || p.bytes > MaxBatchBytes || slices.ContainsFunc(p.events, tooLong) {
		g.launch(p.cl)
		return false
	}
	f := flight{ids: ids, epoch: p.log.Epoch, size: p.bytes}
	if h := g.held; h != nil && h.log == p.log && h.codec == p.codec && h.first+uint64(len(h.events)) == p.nextSeq &&
		len(h.events)+len(p.events) <= MaxBatchEvents && h.bytes+p.bytes <= MaxBatchBytes {
		h.events = append(h.events, p.events...)
		h.bytes += p.bytes
		f.ack, f.rider = given, true
		p.riders++
	} else {
		g.launch(p.cl)
		f.ack = make(chan error, 1)
		g.held = &held{log: p.log, first: p.nextSeq, events: append([]pending(nil), p.events...), bytes: p.bytes, codec: p.codec, ack: f.ack, node: p.home, copies: p.copies}
		f.held = g.held
	}
	p.inFlight = append(p.inFlight, f)
	for _, id := range ids {
		p.flying[id] = true
	}
	p.flyingBytes += p.bytes
	p.nextSeq += uint64(len(p.events))
	p.events, p.bytes = p.events[:0], 0
	return true
}

// put sends batch b of `epoch`, carrying dedup ids `ids`, as one more in flight.
func (p *Producer) put(ctx context.Context, ids []uint64, b []byte, epoch uint64) {
	ch := make(chan error, 1)
	p.gate.mu.Lock()
	p.gate.send(p.cl, p.home, p.copies, b, ch)
	p.gate.mu.Unlock()
	p.inFlight = append(p.inFlight, flight{ack: ch, ids: ids, batch: b, epoch: epoch, size: len(b)})
	p.flyingBytes += len(b)
}

// Sync flushes and waits until every batch sent so far is acknowledged (durable on 2 nodes).
func (p *Producer) Sync(ctx context.Context) error {
	if err := p.Flush(ctx); err != nil {
		return err
	}
	for len(p.inFlight) > 0 {
		if err := p.waitOldest(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (p *Producer) waitOldest(ctx context.Context) error {
	select {
	case err := <-p.inFlight[0].ack:
		_, err = p.finish(err)
		p.pastFence(ctx)
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Reap takes the outcomes of the batches in flight that have arrived, oldest first, without
// waiting: the number of batches finished, and the first error among them (a batch refused
// starts a new epoch; one whose outcome is unknown at its deadline is sent again in its place,
// ErrStillInFlight, and not counted: Reap stops there, as Flush and Sync do). Flush reports a batch only when it needs its slot and Sync waits for all
// of them; Reap lets a caller learn of each ack as soon as it is there.
// It asks no node: after a refusal by a node's fence (ack Rejected), the writer's newest epoch
// the producer goes past is asked by the next Flush, under its context; Sync and Flush ask it
// as they take the refusal, under theirs (R18).
func (p *Producer) Reap() (int, error) {
	n := 0
	var first error
	for len(p.inFlight) > 0 {
		select {
		case err := <-p.inFlight[0].ack:
			done, err := p.finish(err)
			if err != nil && first == nil {
				first = err
			}
			if !done {
				return n, first
			}
			n++
		default:
			return n, first
		}
	}
	return n, first
}

// Oldest is the channel the oldest batch in flight reports its outcome on, or nil when none
// is: wait on it with other channels, then hand what it gave to Reaped.
func (p *Producer) Oldest() <-chan error {
	if len(p.inFlight) == 0 {
		return nil
	}
	return p.inFlight[0].ack
}

// Reaped finishes the oldest batch in flight with the outcome received from Oldest; but for
// ErrStillInFlight, which leaves it the oldest, sent again.
// Like Reap, it waits for no node: after a refusal by a node's fence, the next Flush asks the
// stream's nodes for the writer's newest epoch, under its context, before it sends (R18).
func (p *Producer) Reaped(err error) error {
	_, err = p.finish(err)
	return err
}

// finish takes the oldest batch's outcome, and whether it is done. One unknown at its deadline is
// sent again in its place (ErrStillInFlight): the oldest still, so no ack after it is told
// before it settles. A refused batch leaves its epoch a gap no batch fills: the producer
// goes on in a new epoch from sequence 0, and the younger batches of the old one, stored or not
// past it and never read, are told refused. A refusal after an attempt of the batch whose
// outcome was unknown is no refusal (that attempt may be stored): ErrOutcomeUnknown, for the
// younger too (the Pipeline model in crates/models/src/client.rs, `oldest_first`,
// `fails_younger`, `unsure`).
func (p *Producer) finish(err error) (bool, error) {
	f := &p.inFlight[0]
	if f.held != nil {
		f.batch, f.held = f.held.batch, nil // (sent: its outcome came)
	}
	dead := f.epoch != p.log.Epoch
	// (what settles a batch: a refusal; a node of an older protocol, which was sent nothing and
	// says so to every attempt; the client's Close; nothing else does, and it is sent again)
	nothing := errors.Is(err, ErrRefused) || errors.Is(err, ErrOldProtocol)
	closed := p.cl != nil && p.cl.ctx.Err() != nil
	if !dead && err != nil && !nothing && !errors.Is(err, ErrOutcomeUnknown) && !closed {
		ch := make(chan error, 1)
		p.gate.mu.Lock()
		p.gate.send(p.cl, p.home, p.copies, f.batch, ch)
		p.gate.oldest()
		p.gate.mu.Unlock()
		f.ack, f.retried = ch, f.retried || !errors.As(err, new(NotSent))
		// (its cause alone: it is sent again now, so it is not one that was not sent)
		return false, fmt.Errorf("%w: %w", ErrStillInFlight, cause(err))
	}
	// (its ids are in flight no longer, whatever became of it)
	for _, id := range f.ids {
		delete(p.flying, id)
	}
	p.flyingBytes -= f.size
	if f.rider {
		p.riders--
	}
	retried := f.retried
	p.inFlight = p.inFlight[1:]
	switch {
	case dead && p.unsure:
		return true, fmt.Errorf("%w: past a batch of its epoch whose outcome is unknown", ErrOutcomeUnknown)
	case dead:
		return true, fmt.Errorf("%w: past a refused batch of its epoch", ErrRefused)
	case err == nil:
		return true, nil
	}
	// (refused by a node's fence: past the newest epoch of the writer its nodes name, which a
	// producer whose clock is ahead of this one's may hold, asked before it sends next:
	// p.pastFence; rule R18, CursorBound, NewestPlusOne)
	p.fenced = fenced(err)
	// (nothing of it stored, unless an attempt before was of an outcome unknown; past it the
	// epoch may hold a gap)
	if !errors.Is(err, ErrOutcomeUnknown) && (retried || !nothing) {
		err = fmt.Errorf("%w (an attempt before was of an outcome unknown, or the client closed): %v", ErrOutcomeUnknown, err)
	}
	p.log.Epoch = nextEpoch(epochNow(), p.log.Epoch, 0)
	p.nextSeq = 0
	p.unsure = errors.Is(err, ErrOutcomeUnknown)
	p.leaveEpoch()
	return true, err
}

// leaveEpoch, after a refusal: the younger batches of its epoch are told refused without their
// answers (a node answers a batch behind a gap only once the gap is filled), the one held is
// never sent, and what is unanswered holds no batch of the next epoch back. Not while one
// carries dedup ids: the producer waits for their answers, as before.
func (p *Producer) leaveEpoch() {
	if slices.ContainsFunc(p.inFlight, func(f flight) bool { return len(f.ids) > 0 }) {
		return
	}
	p.gate.mu.Lock()
	p.gate.epoch++
	p.gate.busy, p.gate.held = 0, nil
	p.gate.forget()
	p.gate.mu.Unlock()
	for i := range p.inFlight {
		p.inFlight[i].ack, p.inFlight[i].held = given, nil
	}
}

// pastFence moves an epoch begun at a refusal by a node's fence (p.fenced) past the newest
// epoch of its writer the stream's nodes that answer name, asked under ctx (none answering by
// then: its clock's stays). Only while no batch of it is sent: Flush asks before it sends one,
// Sync and Flush as they take the refusal; Reap and Reaped, which wait for nothing, leave it to
// the next Flush (rule R18).
func (p *Producer) pastFence(ctx context.Context) {
	if !p.fenced || p.cl == nil {
		return
	}
	p.fenced = false
	newest := p.cl.newest(ctx, p.log.Stream, p.log.Writer)
	p.log.Epoch = max(p.log.Epoch, nextEpoch(0, 0, newest))
}

// Consumer reads one stream. It is not safe for concurrent use. Where its nodes keep a dedup
// window, it delivers a dedup id once within it, by when each batch was accepted.
type Consumer struct {
	cl     *Client
	stream string
	group  string
	cursor Cursor
	node   int
	// the length of cursor that is folded next (fold), and not before when (nextFold)
	foldAt    int
	foldAfter time.Time
	// the nodes it reads from (readers), and until when they are good for (nodesAge)
	nodes      []int
	need       int    // how many of them must answer (quorum)
	known      int    // how many of them, the first, the stream's nodes name
	short      string // what an error says of nodes the client was not given (quorum)
	nodesUntil time.Time
	// the ids it delivered within the stream's dedup window, once a node said the window
	//: a later copy of one is skipped; rebuilt: it indexed what its cursor is past
	seen    *seen
	rebuilt bool
	// the nodes a rebuild put aside, for a gap they name (readBack)
	gapped []int
	// dedupCap: the most ids its window holds, below its nodes' cap (SetDedupMaxEntries)
	dedupCap uint64
	// what it is past and did not have
	missed Missed
	// its group's generation by rule A, read from its nodes before its first Commit
	generation *uint64
}

// seen is the ids a consumer delivered within its stream's dedup window (// crates/models/src/dedup_read.rs, rule window). A stream's log may hold an id twice (dedup at
// the write path is each node's, and best effort): its consumer skips a later copy. At its cap
// the oldest quarter goes, and the window shortens past them (overflowed: not exact there).
// The window goes by when a node took each batch (ms, a read's times), never the consumer's
// clock or event time (an earlier change's review): a node before times says none, and the consumer's wall
// clock stands in, counted in untimed.
type seen struct {
	window     time.Duration
	cap        int
	ids        map[uint64]uint64 // each id it holds, by the time of the copy it kept
	order      []seenAt
	skipped    uint64
	overflowed uint64
	// stopped: its rebuild stopped at its read bound; what it did not read back is not indexed
	stopped bool
	// untimed: batches a node said no time of, held by the newest node time seen, before any by
	// the consumer's clock
	untimed uint64
	// last: the newest time a node said (ms; 0: none yet)
	last uint64
	// hold: while a rebuild reads back, the time of the batch past its cursor, the first a poll
	// reads next; no id is let go by a later time meanwhile (max: none)
	hold uint64
}

// at is when a batch came, as its node said (times, the batch's place). One it said no time of
// (a pack's, a node's before times), counted, goes by the newest node time seen, before any by
// the consumer's clock; and those take the first node time that comes (an earlier change's review: the
// consumer's clock held them past the window by node time).
func (s *seen) at(times []uint64, i int) uint64 {
	if i < len(times) && times[i] > 0 {
		t := times[i]
		if s.last == 0 {
			for j := range s.order {
				s.order[j].at = t
				s.ids[s.order[j].id] = t
			}
		}
		s.last = max(s.last, t)
		return t
	}
	s.untimed++
	if s.last > 0 {
		return s.last
	}
	return uint64(time.Now().UnixMilli())
}

// DedupUntimed is the batches whose node said no time of them (a node before times): its window
// went by its own clock for those, which is not exact for a reader behind or catching up.
func (c *Consumer) DedupUntimed() uint64 {
	if c.seen == nil {
		return 0
	}
	return c.seen.untimed
}

// DedupMaxEntries is the most ids a consumer's dedup window holds by default (about 45 B
// each, about 45 MB), or its nodes' cap if lower (Consumer.SetDedupMaxEntries).
const DedupMaxEntries = 1_000_000

// newWindow is the consumer's window, capped by its nodes' cap and its own.
func (c *Consumer) newWindow(windowMs, cap uint64) *seen {
	return newSeen(windowMs, min(cap, c.dedupCap))
}

// SetDedupMaxEntries sets the most ids its dedup window holds, if fewer than its nodes keep:
// set it before the first Poll. DedupMaxEntries by default; past it DedupOverflowed counts.
func (c *Consumer) SetDedupMaxEntries(n uint64) {
	c.dedupCap = n
}

type seenAt struct {
	id uint64
	at uint64
}

func newSeen(windowMs, cap uint64) *seen {
	return &seen{window: time.Duration(windowMs) * time.Millisecond, cap: max(int(cap), 1),
		ids: map[uint64]uint64{}, hold: ^uint64(0)}
}

// admit says whether key is new within the window: then it is kept. A copy skipped is counted.
func (s *seen) admit(key []byte, now uint64) bool {
	fresh := s.index(key, now)
	if !fresh {
		s.skipped++
	}
	return fresh
}

// holds says whether it holds the id by a copy within the window of now.
func (s *seen) holds(id, now uint64) bool {
	at, ok := s.ids[id]
	return ok && max(now, at)-min(now, at) < uint64(s.window.Milliseconds())
}

// index is admit that counts no copy: a rebuild's, which indexes what it reads back. Rule window
// gap (crates/models/src/dedup_read.rs): a copy is one within the window of the one held,
// whichever came first (a node's batches past the cursor may be older than ones read back before
// it, of other logs). Ids are let go by the time read now, never by one past the cursor's while a
// rebuild reads back (hold).
func (s *seen) index(key []byte, now uint64) bool {
	w := uint64(s.window.Milliseconds())
	by := min(now, s.hold)
	n := 0
	for n < len(s.order) && by >= s.order[n].at && by-s.order[n].at >= w {
		s.forget(s.order[n])
		n++
	}
	s.order = s.order[n:]
	id := idDigest(key)
	if s.holds(id, now) {
		return false
	}
	s.ids[id] = now
	s.order = append(s.order, seenAt{id, now})
	if len(s.ids) > s.cap {
		n := max(len(s.ids)/4, 1)
		for _, e := range s.order[:n] {
			s.forget(e)
		}
		s.order = s.order[n:]
		s.overflowed += uint64(n)
	}
	return true
}

// indexBack indexes the ids of b's events before to, a batch a rebuild reads back, but for those
// the position says were missed (rules missed and jumped, crates/models/src/chunked_read.rs). One
// this node had dropped is indexed too (rule indexed): the consumer is past it, and was delivered
// it elsewhere if its position says nothing.
func (s *seen) indexBack(b *batch, to, now uint64, missed Missed) {
	l := Log{b.log.Writer, b.log.Epoch}
	for i, e := range b.events {
		if k := b.keys[i]; len(k) > 0 && e.Seq < to && !missed.says(l, e.Seq) {
			s.index(k, now)
		}
	}
	for _, g := range b.gone {
		if len(g.key) > 0 && g.seq < to && !missed.says(l, g.seq) {
			s.index(g.key, now)
		}
	}
}

// forget lets the id go if it holds it by that entry still (not by a later copy it kept).
func (s *seen) forget(e seenAt) {
	if at, ok := s.ids[e.id]; ok && at == e.at {
		delete(s.ids, e.id)
	}
}

// DuplicatesSkipped is the copies of an id already delivered that the consumer skipped.
func (c *Consumer) DuplicatesSkipped() uint64 {
	if c.seen == nil {
		return 0
	}
	return c.seen.skipped
}

// DedupOverflowed is the ids its window let go before their time, at its cap (the lower of its
// nodes' dedup_max_entries and its own): a later copy of one is not skipped.
func (c *Consumer) DedupOverflowed() uint64 {
	if c.seen == nil {
		return 0
	}
	return c.seen.overflowed
}

// DedupRebuildStopped says whether its rebuild stopped at its bound (a cap's worth of events
// read past its cursor) before it read back the window: a later copy of an id it did not
// reach is not skipped.
func (c *Consumer) DedupRebuildStopped() bool {
	return c.seen != nil && c.seen.stopped
}

// Poll returns the next events (about maxBytes of batches), per writer in sequence order;
// none when caught up. Fails over to the next node on an error. A consumer with a dedup window
// that starts past events (a committed or kept cursor) first reads back its window from a node
// that holds everything its cursor is past; while none does (one is down, or behind, till
// repair), it returns an error saying it "waits", delivering nothing: transient, poll again
// after a moment.
func (c *Consumer) Poll(ctx context.Context, maxBytes uint32) ([]Event, error) {
	// a batch can hold no event for this reader (dedup dropped them all, or the cursor is past
	// them): read on, so an empty poll still means caught up
	for {
		evs, batches, err := c.poll(ctx, maxBytes)
		if err != nil || len(evs) > 0 || batches == 0 {
			return evs, err
		}
	}
}

// poll is one read: the events and the number of batches that came back (none: no node had a
// batch past the cursor; one: read on).
func (c *Consumer) poll(ctx context.Context, maxBytes uint32) ([]Event, int, error) {
	// a cursor that names a log per writer start is folded before a node refuses it, and one
	// that was kept that long (a group's, a checkpoint's) before it is read from
	if now := time.Now(); len(c.cursor) >= c.foldAt && !now.Before(c.foldAfter) {
		err := c.fold(ctx)
		c.foldAt, c.foldAfter = nextFold(len(c.cursor), err == nil, now)
	}
	// a cursor still over what a node reads from is not sent, as every node would refuse it:
	// the poll gets nothing, and the next folds again, foldRetry on, till retention took
	// enough of it on every node (the CursorBound model in crates/models/src/cursor.rs, Hold). While more writer logs
	// than that are live, or a node down holds the fold up, the reader reads nothing
	if len(c.cursor) > maxCursorLogs {
		return nil, 0, nil
	}
	nodes, need := c.nodes, c.need
	asked := nodes == nil || !time.Now().Before(c.nodesUntil)
	if asked {
		its, on, dedup, err := c.cl.nodesAndDedup(ctx, c.stream, c.node)
		if dedup != nil && c.seen == nil {
			c.seen = c.newWindow(dedup[0], dedup[1])
		}
		// rule known (crates/models/src/dedup_read.rs): no node said whether the stream keeps a
		// window; read without it, a copy it would skip is delivered
		if on == 0 && c.seen == nil && c.dedupCap > 0 {
			return nil, 0, fmt.Errorf("leader0: a read of %s waits for a node that says its dedup window: %w", c.stream, err)
		}
		nodes, need, c.short = c.cl.quorum(readers(its, err, len(c.cl.addrs), c.node), on)
		c.known, c.need, c.nodesUntil = len(its), need, time.Now().Add(nodesAge)
	}
	// (before its first delivery: what its cursor is past, indexed, rule rebuild; with no node
	// up that holds it, it waits, rule whole: an error, as an empty poll says caught up)
	if c.seen != nil && !c.rebuilt {
		if !c.rebuild(ctx, nodes, maxBytes) {
			c.nodes = nodes
			return nil, 0, fmt.Errorf("leader0: a read of %s waits for a node that holds what its cursor is past, to read back its dedup window", c.stream)
		}
		c.rebuilt = true
	}
	// (a consumer with a window asks when the nodes took each batch: its window's time)
	body, err := json.Marshal(control{Op: "read_cursor", Stream: c.stream, Cursor: c.cursor.wire(), MaxBytes: &maxBytes, Times: c.seen != nil})
	if err != nil {
		return nil, 0, err
	}
	// a node with nothing past the cursor may be behind (an acked batch is on 2 of 3): caught
	// up only when none of the stream's nodes has more, and enough of them said so that one
	// holds a copy of every acked batch, as Client.end counts them (EndCoversAcked: any
	// n - copies + 1; the producers' copies are min(n, 2))
	var last error
	answered := 0
	for i, node := range nodes {
		if i >= c.known && answered >= need {
			break // (the client's others: asked only for want of the stream's own)
		}
		f, err := c.cl.call(ctx, node, kindControl, body)
		switch {
		case err != nil:
			last = err
		case f.kind != kindBatches && f.kind != kindTimedBatches:
			last = fmt.Errorf("leader0: unexpected frame kind %d", f.kind)
		default:
			var times []uint64
			body := f.body
			if f.kind == kindTimedBatches {
				// (an answer whose times do not read: the next node, as one that does not
				// answer, an earlier change's review)
				if times, body, err = decodeTimedBatches(f.body); err != nil {
					last = err
					continue
				}
			}
			answered++
			evs, batches, err := c.take(body, times)
			if err != nil || batches > 0 {
				c.node, c.nodes = node, nodes
				return evs, batches, err
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	// (the next read asks where the stream is. Caught up by nodes it was told of before this read,
	// it reads on (Poll, by one batch): the stream may be on more by now, and one of these be
	// enough without an acknowledged batch, ListChange rule asks_again in
	// crates/models/src/lists.rs)
	c.nodes = nil
	if answered >= need {
		if !asked {
			return nil, 1, nil
		}
		return nil, 0, nil
	}
	return nil, 0, fmt.Errorf("leader0: a read of %s needs %d nodes, %d answered%s: %w", c.stream, need, answered, c.short, last)
}

// fold folds the cursor by what each of the stream's nodes says (fold): an error, and nothing
// folded, if one of them does not answer. If retention took a log it names (gone), it asks
// again, one round after the other with no read between, and forgets what every round says
// (forget).
func (c *Consumer) fold(ctx context.Context) error {
	answers, err := c.cl.ends(ctx, c.stream)
	if err != nil {
		return err
	}
	fold(c.cursor, answers)
	rounds := rounds(c.cursor, answers, func() ([]ends, error) { return c.cl.ends(ctx, c.stream) })
	forget(c.cursor, rounds)
	return nil
}

// rounds is the rounds of Ends a forget of `cursor` goes by (crates/client's Client::rounds):
// `first`, then more asked of `ask`, one after the other, while they still say something of it
// is gone, up to one more than nodes. None if a round is not answered: nothing is forgotten.
func rounds(cursor Cursor, first []ends, ask func() ([]ends, error)) [][]ends {
	out := [][]ends{first}
	left := gone(cursor, first)
	for len(left) > 0 && len(out) <= len(first) {
		r, err := ask()
		if err != nil {
			return nil
		}
		g := gone(cursor, r)
		for l := range left {
			if !g[l] {
				delete(left, l)
			}
		}
		out = append(out, r)
	}
	return out
}

// gone is the logs `cursor` names above their writer's mark that retention took all of on
// every node, up to its end (crates/client's gone; the CursorBound model in crates/models/src/cursor.rs, Forget). A
// node that does not know one holds nothing of it; no answer says nothing is gone.
func gone(cursor Cursor, answers []ends) map[Log]bool {
	out := map[Log]bool{}
	if len(answers) == 0 {
		return out
	}
	// each writer's mark: its latest epoch at folded (a log under it is the fold's)
	mark := map[string]uint64{}
	for m, s := range cursor {
		if e, ok := mark[m.Writer]; s == folded && (!ok || m.Epoch > e) {
			mark[m.Writer] = m.Epoch
		}
	}
	for l, at := range cursor {
		if at == folded {
			continue
		}
		e, marked := mark[l.Writer]
		took := !marked || e < l.Epoch
		for _, a := range answers {
			if te, ok := a.logs[l]; ok && te[0] < te[1] {
				took = false
			}
		}
		if took {
			out[l] = true
		}
	}
	return out
}

// forget drops from `cursor` the logs of writers that are not fenced (a writer that never
// comes back) that every one of `rounds`, asked one after the other with no read
// between, says are gone, if there are more rounds than nodes: a node takes a batch once, but
// after it starts with nothing, so a copy can hide from a round by hopping to a node already
// asked at most once a node, and once more for a wipe. Rounds of one set of nodes only.
// Unnamed, a log is read from each node's trim on.
func forget(cursor Cursor, rounds [][]ends) {
	if len(rounds) == 0 || len(rounds) <= len(rounds[0]) {
		return
	}
	left := gone(cursor, rounds[0])
	for _, r := range rounds[1:] {
		if len(r) != len(rounds[0]) {
			return
		}
		g := gone(cursor, r)
		for l := range left {
			if !g[l] {
				delete(left, l)
			}
		}
	}
	for l := range left {
		delete(cursor, l)
	}
}

// take is the events of a read's batches; times: when the node took each (kindTimedBatches).
func (c *Consumer) take(body []byte, times []uint64) ([]Event, int, error) {
	var out []Event
	batches := 0
	for len(body) >= 4 {
		n := int(binary.LittleEndian.Uint32(body))
		if len(body)-4 < n {
			return nil, 0, errors.New("leader0: truncated batches")
		}
		b, err := parseBatch(body[4 : 4+n])
		if err != nil {
			return nil, 0, err
		}
		batches++
		body = body[4+n:]
		l := Log{b.log.Writer, b.log.Epoch}
		from := c.cursor[l]
		var now uint64
		if c.seen != nil {
			now = c.seen.at(times, batches-1)
		}
		// (retention took what is between: rule jumped, crates/models/src/chunked_read.rs)
		if b.first > from {
			c.miss(l, b.first)
		}
		for i, e := range b.events {
			key := b.keys[i]
			if e.Seq >= from && (c.seen == nil || len(key) == 0 || c.seen.admit(key, now)) {
				out = append(out, e)
			}
		}
		// (rule dropped: its node held it as a duplicate, and another may hold this batch whole;
		// an event it had from another copy is not missed)
		for _, g := range b.gone {
			if g.seq >= from && c.seen != nil && !c.seen.holds(idDigest(g.key), now) {
				c.miss(l, 0, g.seq)
			}
		}
		c.cursor[l] = b.end
	}
	if len(body) != 0 { // (fewer than a length's 4 bytes after the last batch: damage, not an end)
		return nil, 0, errors.New("leader0: bytes after the batches")
	}
	return out, batches, nil
}

// rebuild is rule rebuild (crates/models/src/dedup_read.rs): a consumer that starts past events
// of the window (a committed cursor, a kept one) first indexes their ids without delivering
// them, so that a later copy of one is skipped. It reads back the logs it is past, from where
// each stood a window ago to its cursor; every other log is left out (its position past its
// end). Rule whole: it reads a node that holds every log up to the cursor's position, and is
// false with none up (it waits: one lacking a copy it delivered would let the other through).
// Past a cap's worth of events read beyond the cursor it stops (stopped); at the window's
// cap the oldest ids go, counted in overflowed.
func (c *Consumer) rebuild(ctx context.Context, nodes []int, maxBytes uint32) bool {
	whole := c.readBack(ctx, nodes, maxBytes)
	c.seen.hold = ^uint64(0)
	return whole
}

// readBack is rebuild's read back, ids let go by no time past the cursor's meanwhile (hold).
func (c *Consumer) readBack(ctx context.Context, nodes []int, maxBytes uint32) bool {
	if len(c.cursor) == 0 {
		return true
	}
	at := func(node int, timeMs uint64) (cur, gaps Cursor, ok bool) {
		body, err := json.Marshal(control{Op: "cursor_at", Stream: c.stream, TimeMs: &timeMs})
		if err != nil {
			return nil, nil, false
		}
		f, err := c.cl.call(ctx, node, kindControl, body)
		var r controlResp
		if err != nil || json.Unmarshal(f.body, &r) != nil || r.Op != "cursor" || r.Cursor == nil {
			return nil, nil, false
		}
		return cursorFromWire(*r.Cursor), cursorFromWire(r.Gaps), true
	}
	// (one put aside at an earlier poll is taken as it is: the others were asked, and may have used
	// up that poll's deadline)
	before := c.gapped
	for _, n := range nodes {
		e, _, ok := at(n, ^uint64(0))
		if !ok {
			continue
		}
		whole := true
		for l, to := range c.cursor {
			// (a folded entry is a writer's older epochs read to their end: not read back)
			if to != folded && e[l] < to {
				whole = false
			}
		}
		// (one whose end is that far may miss a batch before it, till repair: the next)
		if !whole {
			continue
		}
		gap, ok := c.readBackFrom(ctx, n, at, maxBytes, slices.Contains(before, n))
		if ok {
			return true
		}
		if gap {
			c.gapped = append(c.gapped, n)
		}
	}
	// (no other holds it all: one that names a gap, which may never fill)
	for _, n := range c.gapped[len(before):] {
		if _, ok := c.readBackFrom(ctx, n, at, maxBytes, true); ok {
			return true
		}
	}
	return false
}

// readBackFrom is readBack from node, whose cursor at a time (and the gaps it names before it) at
// gives: ok if it read the window back. gap: it did not, for a gap the node names before the
// window's start, unless gaps takes one (rule named of crates/models/src/dedup_read.rs).
func (c *Consumer) readBackFrom(ctx context.Context, node int, at func(int, uint64) (Cursor, Cursor, bool), maxBytes uint32, gaps bool) (gap, ok bool) {
	// (nothing is delivered yet: what a node passed over left in the window, by times it may not
	// have said, and in its counts goes)
	c.seen = newSeen(uint64(c.seen.window.Milliseconds()), uint64(c.seen.cap))
	// (from the window before where it stands, in the node's time: when the node took the first
	// batch past its cursor; none past it, or a node that says no time, now by the consumer's
	// clock, an earlier change's review)
	stands, said := uint64(0), false
	one := uint32(1)
	if body, err := json.Marshal(control{Op: "read_cursor", Stream: c.stream, Cursor: c.cursor.wire(), MaxBytes: &one, Times: true}); err == nil {
		if f, err := c.cl.call(ctx, node, kindControl, body); err == nil && f.kind == kindTimedBatches {
			if t, _, err := decodeTimedBatches(f.body); err == nil {
				said = true
				if len(t) > 0 {
					stands = t[0]
				}
			}
		}
	}
	// (no time said, as a batch without one: counted, an earlier change's review)
	if !said {
		c.seen.untimed++
	}
	if stands == 0 {
		stands = c.seen.last
	}
	if stands == 0 {
		stands = uint64(time.Now().UnixMilli())
	}
	c.seen.hold = stands
	back, named, ok := at(node, stands-min(stands, uint64(c.seen.window.Milliseconds())))
	if !ok {
		return false, false
	}
	for l, g := range named {
		// (one at or past the cursor is of nothing it delivered, and a folded entry's log is not
		// read back)
		if to := c.cursor[l]; !gaps && to != folded && g < to {
			return true, false
		}
	}
	// (the consumer's own cursor, a valid one, with the logs it is past in the window set back:
	// the rest it reads past its position, nothing it indexes, and it stops once the logs it
	// reads back reach the cursor or it read a cap's worth past it, counted)
	req, backTo := Cursor{}, map[Log]uint64{}
	for l, to := range c.cursor {
		req[l] = to
		if a, ok := back[l]; ok && a < to && to != folded {
			req[l], backTo[l] = a, to
		}
	}
	past := 0
	for len(backTo) > 0 {
		body, err := json.Marshal(control{Op: "read_cursor", Stream: c.stream, Cursor: req.wire(), MaxBytes: &maxBytes, Times: true})
		if err != nil {
			return false, false
		}
		f, err := c.cl.call(ctx, node, kindControl, body)
		if err != nil || f.kind != kindBatches && f.kind != kindTimedBatches {
			return false, false
		}
		var times []uint64
		rest := f.body
		if f.kind == kindTimedBatches {
			if times, rest, err = decodeTimedBatches(f.body); err != nil {
				return false, false
			}
		}
		// (nothing before the logs it reads back reach the cursor: the node does not hold what
		// it said, and the rebuild is not whole, as in the Rust SDK)
		if len(rest) < 4 {
			return false, false
		}
		nth := 0
		for len(rest) >= 4 {
			nth++
			n := int(binary.LittleEndian.Uint32(rest))
			if len(rest)-4 < n {
				return false, false
			}
			b, err := parseBatch(rest[4 : 4+n])
			if err != nil {
				return false, false
			}
			rest = rest[4+n:]
			l := Log{b.log.Writer, b.log.Epoch}
			req[l] = b.end
			if to, ok := backTo[l]; !ok {
				past += len(b.events)
			} else {
				now := c.seen.at(times, nth-1)
				c.seen.indexBack(b, to, now, c.missed)
				if b.end >= to {
					delete(backTo, l)
				}
			}
			// (after any batch: the read's bound; at the window's cap the oldest ids go)
			if past >= c.seen.cap {
				c.seen.stopped = true
				return false, true
			}
		}
	}
	return false, true
}

// Cursor is where the consumer is: a position valid on every node (a copy).
func (c *Consumer) Cursor() Cursor {
	cur := Cursor{}
	for l, s := range c.cursor {
		cur[l] = s
	}
	return cur
}

// miss adds to what the consumer missed.
func (c *Consumer) miss(l Log, floor uint64, seqs ...uint64) {
	if c.missed == nil {
		c.missed = Missed{}
	}
	c.missed.add(l, floor, seqs...)
}

// Missed is what the consumer's position is past and it did not have (a copy): keep it beside a
// Cursor you keep yourself, for SetMissed.
func (c *Consumer) Missed() Missed { return c.missed.of(c.cursor) }

// SetMissed is the Missed kept beside the cursor a ConsumerAt starts from: set it before the
// first Poll.
func (c *Consumer) SetMissed(m Missed) { c.missed = m.of(c.cursor) }

// Commit stores the position as the group's (after the caller has made what it read durable).
func (c *Consumer) Commit(ctx context.Context) error {
	if c.group == "" {
		return errors.New("leader0: a ConsumerAt has no group to commit to")
	}
	if c.generation == nil {
		g, _, err := c.cl.generation(ctx, c.stream, c.group)
		if err != nil {
			return err
		}
		c.generation = &g
	}
	return c.cl.commit(ctx, c.node, c.stream, c.group, c.cursor, c.missed, *c.generation)
}

// Follow is a live feed of a set of streams: a feed of each stream on its preferred node, one
// connection a node, merged here; a node carries the streams it does not hold. One
// feed on one node for the whole set put every subscriber of the same list on one node.
type Follow struct {
	cl    *Client
	ch    chan frame    // every part's frames, each part's in its order
	ended chan struct{} // closed when a part ends, or by Close
	once  sync.Once
	err   error

	mu      sync.Mutex // members, parts, routes: Next and Change write them, Members reads
	members map[string]bool
	parts   map[int]*followPart // by the preferred node of its streams
	routes  map[string]int      // each stream added, to its part: its changes go there
}

// followPart is one node's feed of a Follow's streams.
type followPart struct {
	c  *conn
	id uint64
}

// Follow opens a feed of streams, each on its preferred node (or the next that takes it). When
// it ends (Next's error), open it again with Members. A feed is live and has no position: one
// opened again starts from its new nodes' now, so it can miss what was written while none was
// open, and can give again an event the last one gave, one that landed on its new node after it
// opened (repair bringing a copy there late). Tell such an event by its (Stream, Writer, Epoch,
// Seq); read with a Consumer for every event once. Events of one stream come in order; of two,
// in no order.
func (cl *Client) Follow(ctx context.Context, streams []string) (*Follow, error) {
	f := &Follow{cl: cl, ch: make(chan frame, 64), ended: make(chan struct{}),
		members: map[string]bool{}, parts: map[int]*followPart{}, routes: map[string]int{}}
	by, order := map[int][]string{}, []int{}
	for _, s := range streams {
		n := cl.preferred(s)
		if _, ok := by[n]; !ok {
			order = append(order, n)
		}
		by[n] = append(by[n], s)
	}
	if len(order) == 0 {
		order = []int{0} // (an empty set: one feed, which a change fills)
	}
	for _, n := range order {
		if err := f.open(ctx, n, by[n]); err != nil {
			f.end(err)
			return nil, fmt.Errorf("leader0: no node took the feed: %w", err)
		}
	}
	return f, nil
}

// open opens the part of node `node`'s streams `add` there, or on the next node that takes it.
func (f *Follow) open(ctx context.Context, node int, add []string) error {
	body, _ := json.Marshal(subscribeMany{Add: add})
	var last error
	for i := range f.cl.links {
		c, err := f.cl.dial(ctx, (node+i)%len(f.cl.links))
		if err != nil {
			last = err
			continue
		}
		sub := make(chan frame, 64)
		c.mu.Lock()
		id := c.nextID
		c.nextID++
		c.feeds[id] = sub
		c.mu.Unlock()
		if err := c.send(kindSubscribeMany, id, body); err != nil {
			c.fail(err)
			last = err
			continue
		}
		f.parts[node] = &followPart{c, id}
		for _, s := range add {
			f.routes[s] = node
		}
		go f.forward(c, sub)
		return nil
	}
	return last
}

// forward passes a part's frames on, in its order; the part's connection gone ends the Follow.
func (f *Follow) forward(c *conn, sub chan frame) {
	for {
		select {
		case fr := <-sub:
			select {
			case f.ch <- fr:
			case <-f.ended:
				return
			}
		case <-c.done:
			f.end(c.err)
			return
		case <-f.ended:
			return
		}
	}
}

// end ends the Follow with err (the first one), and closes every part's connection.
func (f *Follow) end(err error) {
	f.once.Do(func() {
		f.err = err
		close(f.ended)
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, p := range f.parts {
			p.c.fail(errors.New("closed"))
		}
	})
}

// Change adds and removes streams (removes first, per node); Next gives its answer's parts. A
// stream goes to the part it was first added to, an added one new to the Follow to its
// preferred node's (opened if there is none).
func (f *Follow) Change(add, remove []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	select {
	case <-f.ended: // (a part opened now would outlive it)
		return f.err
	default:
	}
	by := map[int]*subscribeMany{}
	part := func(n int) *subscribeMany {
		if by[n] == nil {
			by[n] = &subscribeMany{}
		}
		return by[n]
	}
	for _, s := range remove {
		n, ok := f.routes[s]
		if !ok { // (not a member: any part answers so)
			for n = range f.parts {
				break
			}
		}
		part(n).Remove = append(part(n).Remove, s)
	}
	for _, s := range add {
		n, ok := f.routes[s]
		if !ok {
			n = f.cl.preferred(s)
		}
		part(n).Add = append(part(n).Add, s)
	}
	for n, c := range by {
		if p := f.parts[n]; p != nil {
			body, _ := json.Marshal(c)
			if err := p.c.send(kindSubscribeMany, p.id, body); err != nil {
				return err
			}
			for _, s := range c.Add {
				f.routes[s] = n
			}
			continue
		}
		ctx, cancel := context.WithTimeout(f.cl.ctx, f.cl.rpcTimeout())
		err := f.open(ctx, n, c.Add)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// Next gives the feed's next batch of events of one stream, or a part of a change's answer:
// one of the two. An error: the feed ended (open it again with Members).
func (f *Follow) Next(ctx context.Context) ([]Event, *Changed, error) {
	var fr frame
	select {
	case fr = <-f.ch:
	case <-f.ended:
		return nil, nil, f.err
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	switch fr.kind {
	case kindPush:
		b, err := parseBatch(fr.body)
		if err != nil {
			return nil, nil, err
		}
		return b.events, nil, nil
	case kindControlResp:
		var ch Changed
		if err := json.Unmarshal(fr.body, &ch); err != nil {
			return nil, nil, err
		}
		f.mu.Lock()
		for _, s := range ch.Removed {
			delete(f.members, s)
		}
		for _, s := range ch.Added {
			f.members[s] = true
		}
		f.mu.Unlock()
		return nil, &ch, nil
	}
	err := fmt.Errorf("leader0: feed ended: %s", fr.body)
	f.end(err)
	return nil, nil, err
}

// Members is the feed's set, as its answers so far say.
func (f *Follow) Members() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.members))
	for s := range f.members {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// Close ends the feed and its connections.
func (f *Follow) Close() error {
	f.end(errors.New("leader0: connection closed: closed"))
	return nil
}

// Tail is a live feed of one stream from a position: every event from its cursor on, then
// each new one as the node stores it, pushed (the node's cursor feed). It keeps its position
// (Cursor), so a tail that ends (Next's error: its connection or its node went) is opened again
// from there, on any node, and gives the rest: nothing missed and nothing twice. A Follow gives
// many streams with no position; a Consumer's Poll answers at once, and a Tail waits.
type Tail struct {
	c      *conn
	sub    chan frame
	stream string
	cursor Cursor
}

// Tail opens a live feed of `stream` from `cursor` (an empty one: from its start), on its
// preferred node or the next that takes it. A cursor naming many writer logs is folded first,
// as a Consumer's is, by what the stream's nodes say.
func (cl *Client) Tail(ctx context.Context, stream string, cursor Cursor) (*Tail, error) {
	at := Cursor{}
	for l, s := range cursor {
		at[l] = s
	}
	if len(at) >= foldAt {
		if answers, err := cl.ends(ctx, stream); err == nil {
			fold(at, answers)
			forget(at, rounds(at, answers, func() ([]ends, error) { return cl.ends(ctx, stream) }))
		}
	}
	body, _ := json.Marshal(subscribe{Stream: stream, Cursor: at.wire()})
	first, n := cl.preferred(stream), len(cl.links)
	var last error
	for i := range n {
		t, err := cl.tailOn(ctx, (first+i)%n, stream, at, body)
		if err == nil {
			return t, nil
		}
		last = err
	}
	return nil, fmt.Errorf("leader0: no node took the tail of %s: %w", stream, last)
}

// tailOn opens the feed on node i, on a connection of its own, and waits for the node's
// confirmation (an empty push) or its refusal.
func (cl *Client) tailOn(ctx context.Context, i int, stream string, at Cursor, body []byte) (*Tail, error) {
	c, err := cl.dial(ctx, i)
	if err != nil {
		return nil, err
	}
	sub := make(chan frame, 64)
	c.mu.Lock()
	id := c.nextID
	c.nextID++
	c.feeds[id] = sub
	c.mu.Unlock()
	if err := c.send(kindSubscribe, id, body); err != nil {
		c.fail(err)
		return nil, err
	}
	select {
	case fr := <-sub:
		if fr.kind == kindPush && len(fr.body) == 0 {
			return &Tail{c: c, sub: sub, stream: stream, cursor: at}, nil
		}
		c.fail(errors.New("refused"))
		return nil, fmt.Errorf("leader0: %s", fr.body)
	case <-c.done:
		return nil, c.err
	case <-ctx.Done():
		c.fail(ctx.Err())
		return nil, ctx.Err()
	}
}

// Next waits for the tail's next events past its position, per writer in sequence order, and
// moves its position past them. An error: the tail ended (open another from Cursor), or ctx.
func (t *Tail) Next(ctx context.Context) ([]Event, error) {
	for {
		var fr frame
		select {
		case fr = <-t.sub:
		case <-t.c.done:
			return nil, t.c.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if fr.kind != kindPush {
			err := fmt.Errorf("leader0: tail of %s ended: %s", t.stream, fr.body)
			t.c.fail(err)
			return nil, err
		}
		b, err := parseBatch(fr.body)
		if err != nil {
			t.c.fail(err)
			return nil, err
		}
		l := Log{b.log.Writer, b.log.Epoch}
		var out []Event
		for _, e := range b.events {
			if e.Seq >= t.cursor[l] {
				out = append(out, e)
			}
		}
		t.cursor[l] = max(t.cursor[l], b.end)
		if len(out) > 0 {
			return out, nil
		}
	}
}

// Cursor is the tail's position: past the last event Next gave, per writer log.
func (t *Tail) Cursor() Cursor {
	c := Cursor{}
	for l, s := range t.cursor {
		c[l] = s
	}
	return c
}

// Close ends the tail and its connection.
func (t *Tail) Close() error {
	t.c.fail(errors.New("closed"))
	return nil
}
