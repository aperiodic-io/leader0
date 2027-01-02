package leader0

// The Go client end to end against a real 3-node cluster of leader0-node processes, as
// What a market-data deployment moving off Redpanda needs: two producer replicas send
// the same events with a dedup id; a reader resumes from a committed position on another
// node, or starts at a time. Needs
// target/release/leader0-node (or $LEADER0_NODE); skipped without it.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

type cluster struct {
	addrs    []string
	token    string
	procs    map[int]*node
	bin, dir string
}

// node is a running leader0-node, and closed once it exited (its one Wait).
type node struct {
	cmd    *exec.Cmd
	exited chan struct{}
}

func (c *cluster) kill(i int) {
	if p := c.procs[i]; p != nil {
		_ = p.cmd.Process.Kill()
		<-p.exited
		delete(c.procs, i)
	}
}

func nodeBinary(t *testing.T) string {
	bin := os.Getenv("LEADER0_NODE")
	if _, err := os.Stat(bin); bin != "" && err != nil {
		t.Fatalf("LEADER0_NODE=%s: %v", bin, err) // CI sets it: never skip there
	}
	if bin == "" {
		bin = "../../target/release/leader0-node" // leader0's own build, from clients/go
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("no leader0-node at %s (in leader0: cargo build --release --bin leader0-node; else set LEADER0_NODE: the binary is in ghcr.io/aperiodic-io/leader0 at /usr/local/bin/leader0-node)", bin)
	}
	abs, _ := filepath.Abs(bin)
	return abs
}

// nextBase is where freeBase looks next: below the kernel's ephemeral ports (32768 on), which
// any connection on the host may be given between a probe and the node's bind (CI's "node 1
// exited before it listened: bind 127.0.0.1:33710", a probe of port 0 released), and clear of
// the acceptance shards' bases (12100 and up, `LEADER0_ACCEPTANCE_PORT_BASE`); a run starts at
// a place of its own in 7100..10100, so two runs on one runner seldom probe the same ports.
var nextBase = 7100 + 3*(os.Getpid()%1000)

// freeBase is a port p with p, p+1 and p+2 free (leader0-node init numbers ports from a base).
func freeBase(t *testing.T) int {
	for range 200 {
		base := nextBase
		nextBase += 3
		ok := true
		for i := 0; ok && i < 3; i++ {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if ok = err == nil; ok {
				l.Close()
			}
		}
		if ok {
			return base
		}
	}
	t.Fatal("no three free ports")
	return 0
}

// startCluster writes configs for 3 nodes and starts nodes `up`;
// the others' addresses stay dead. A test of what several nodes do: on the Community node,
// which runs alone, it is skipped, saying so (`go test -v` lists each).
func startCluster(t *testing.T, up ...int) *cluster {
	c, err := initCluster(t, 3)
	if errors.Is(err, errCommunity) {
		t.Skipf("runs one node: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range up {
		c.start(t, i, nil)
	}
	return c
}

// startAny starts a cluster for a test of what holds on any cluster, one node or three: all 3
// nodes of one, and on the Community node, which runs alone, that one (the public SDK against
// the public node, OPEN-CORE-PLAN H2).
func startAny(t *testing.T) *cluster {
	c, err := initCluster(t, 3)
	if errors.Is(err, errCommunity) {
		c, err = initCluster(t, 1)
	}
	if err != nil {
		t.Fatal(err)
	}
	for i := range c.addrs {
		c.start(t, i, nil)
	}
	return c
}

// errCommunity: the node refused a cluster of more than one, as the Community binary does.
var errCommunity = errors.New("the Community node runs alone")

// communityRefusal: the Community node's refusal of a cluster (`--nodes 3: this binary runs
// one node`) in init's output, as errCommunity, when the run asks for the Community node
// (community: LEADER0_EDITION=community, which only CI's sdk-community sets). Elsewhere, or for
// its other refusals, nil: the init error is the test's failure.
func communityRefusal(out string, community bool) error {
	if !community {
		return nil
	}
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimPrefix(strings.TrimSpace(l), "Error: ")
		if strings.HasPrefix(l, "--nodes ") && strings.Contains(l, ": this binary runs one node") {
			return fmt.Errorf("%w: %s", errCommunity, l)
		}
	}
	return nil
}

// initCluster writes configs for n nodes and starts none.
func initCluster(t *testing.T, n int) (*cluster, error) {
	bin := nodeBinary(t)
	dir := t.TempDir()
	base := freeBase(t)
	// (`rpc_timeout_ms` is set at start: the Community node's init has no peers to time out)
	out, err := exec.Command(bin, "init", "--nodes", fmt.Sprint(n), "--dir", dir, "--base-port", fmt.Sprint(base),
		"--segment-mb", "1").CombinedOutput()
	if err != nil {
		if refused := communityRefusal(string(out), os.Getenv("LEADER0_EDITION") == "community"); refused != nil {
			return nil, refused
		}
		return nil, fmt.Errorf("init: %v %s", err, out)
	}
	var cf struct {
		Token string   `json:"token"`
		Nodes []string `json:"nodes"`
	}
	b, _ := os.ReadFile(filepath.Join(dir, "cluster.json"))
	if err := json.Unmarshal(b, &cf); err != nil {
		t.Fatal(err)
	}
	c := &cluster{addrs: cf.Nodes, token: cf.Token, procs: map[int]*node{}, bin: bin, dir: dir}
	t.Cleanup(func() {
		for i := range c.procs {
			c.kill(i)
		}
	})
	return c, nil
}

// start starts node i (its config edited by `edit`, if given) and waits until it listens, or
// fails at once if it exits first. No fixed bound: a loaded runner has taken over 10 s to open
// a node (CI's "node 1 not listening"), and a node that cannot start exits with why.
func (c *cluster) start(t *testing.T, i int, edit func(map[string]any)) {
	path := filepath.Join(c.dir, fmt.Sprintf("node-%d.json", i))
	var cfg map[string]any
	b, _ := os.ReadFile(path)
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	cfg["dedup_window_ms"] = 300000 // (off unless configured: replicas' copies are dropped)
	// (every SDK's test cluster: a claim waits this long for its peers' promises,
	// and at 300 ms a busy runner failed claims)
	cfg["rpc_timeout_ms"] = 1000
	if edit != nil {
		edit(cfg)
	}
	b, _ = json.Marshal(cfg)
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	log, _ := os.Create(filepath.Join(c.dir, fmt.Sprintf("n%d.log", i)))
	cmd := exec.Command(c.bin, "serve", "--config", path)
	cmd.Env = append(os.Environ(), "RUST_LOG=warn")
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	n := &node{cmd: cmd, exited: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(n.exited) }()
	c.procs[i] = n
	addr := strings.TrimPrefix(c.addrs[i], "tcp://")
	for {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
			return
		}
		select {
		case <-n.exited:
			out, _ := os.ReadFile(log.Name())
			t.Fatalf("node %d exited before it listened (%v): %s", i, cmd.ProcessState, out)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// formed returns once the cell takes writes: one node is killed only after, as a node of a cell
// that has not formed yet may be the one it forms by.
func formed(t *testing.T, cl *Client) {
	t.Helper()
	p := cl.Producer("formed", "test")
	p.Send(1, []byte("formed"), []byte("formed"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
}

// A producer given one node of a cluster is acknowledged only on two of the stream's nodes, as
// one given them all is: it asks the stream's nodes how many keep it. It asked for one copy, as
// for a cluster of one, and took a batch on that node alone as acknowledged.
func TestAProducerGivenOneNodeIsAckedOnlyOnTwoCopies(t *testing.T) {
	c := startCluster(t)
	for i := range 3 {
		c.start(t, i, nil)
	}
	all := connect(t, c)
	its, _, err := all.nodesOf(context.Background(), "raw.one")
	if err != nil {
		t.Fatal(err)
	}
	cl, err := Connect([]string{c.addrs[its[0]]}, c.token)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	for i := range 3 {
		if i != its[0] {
			c.kill(i)
		}
	}
	p := cl.Producer("raw.one", "w")
	p.Send(0, []byte("e0"), []byte("e0"))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := p.Sync(ctx); err == nil {
		t.Fatal("a batch on one node was acknowledged")
	}
}

// A cursor reads a writer log only as far as it goes on without a gap. A batch that failed
// with its outcome unknown (every node down) left its log a gap no batch filled: the producer went
// on, and what it sent after was acknowledged and read by no consumer. It sends the failed batch
// again, as it was, before the next: both are read, in order.
func TestAProducersBatchesAfterOneThatFailedAreRead(t *testing.T) {
	c := startCluster(t)
	cl := connect(t, c)
	p := cl.Producer("raw.gap", "w")
	p.Send(0, []byte("lost"), []byte("x"))
	// (its outcome unknown at its deadline, 30 s: a context bounds only the wait)
	if err := p.Sync(context.Background()); err == nil {
		t.Fatal("no node is up")
	}
	for i := range 3 {
		c.start(t, i, nil)
	}
	p.Send(1, []byte("after"), []byte("y"))
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Consumer(context.Background(), "raw.gap", "reader", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, context.Background(), r, 4096)); len(got) != 2 {
		t.Fatalf("want x then y: %v", got)
	}
}

func connect(t *testing.T, c *cluster) *Client {
	cl, err := Connect(c.addrs, c.token)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	return cl
}

func drain(t *testing.T, ctx context.Context, r *Consumer, maxBytes uint32) []Event {
	var got []Event
	for {
		evs, err := r.Poll(ctx, maxBytes)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) == 0 {
			return got
		}
		got = append(got, evs...)
	}
}

func payloads(evs []Event) []string {
	var s []string
	for _, e := range evs {
		s = append(s, string(e.Payload))
	}
	return s
}

func numbered(n int) []string {
	var s []string
	for i := range n {
		s = append(s, fmt.Sprintf("t%d", i))
	}
	return s
}

func TestReplicasPublishTheSameEventsAndAReaderSeesEachOnceInWriterOrder(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	a := cl.Producer("raw.trades.x", "producer-a")
	b := cl.Producer("raw.trades.x", "producer-b")
	b.SetCompression(false) // the broker takes both batch formats
	for i := range 50 {
		id := fmt.Sprintf("trade-%d", i)
		a.Send(uint64(i), []byte(id), []byte(fmt.Sprintf("t%d", i)))
		b.Send(uint64(i), []byte(id), []byte(fmt.Sprintf("t%d", i)))
		if i%10 == 9 {
			if err := a.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := b.Sync(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	r, err := cl.Consumer(ctx, "raw.trades.x", "archiver", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, r, 4096)
	seen := map[string]bool{}
	for _, p := range payloads(got) {
		seen[p] = true
	}
	if len(seen) != 50 || len(got) != 50 {
		t.Fatalf("want every event once: %d distinct of %d: %v", len(seen), len(got), payloads(got))
	}
	for _, w := range []string{"producer-a", "producer-b"} {
		last := int64(-1)
		for _, e := range got {
			if e.Writer == w {
				if int64(e.Seq) <= last {
					t.Fatalf("%s out of order at seq %d", w, e.Seq)
				}
				last = int64(e.Seq)
			}
		}
	}
}

// Replica b's copy of a's event is a batch dedup emptied; a reader in small steps reaches it,
// and an empty poll there would read as caught up before b's next event.
func TestAPollIsEmptyOnlyWhenCaughtUpEvenPastABatchDedupEmptied(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	a, b := cl.Producer("s", "a"), cl.Producer("s", "b")
	for _, s := range []struct {
		p       *Producer
		id, val string
	}{{a, "id0", "t0"}, {b, "id0", "t0"}, {b, "id1", "t1"}} {
		s.p.Send(1, []byte(s.id), []byte(s.val))
		if err := s.p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r, err := cl.Consumer(ctx, "s", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 1)); fmt.Sprint(got) != "[t0 t1]" {
		t.Fatalf("got %v", got)
	}
}

func TestACommittedPositionResumesOnAnotherNode(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx := context.Background()
	cl := connect(t, c)
	formed(t, cl)
	c.kill(0) // node 0 is down: every client fails over
	p := cl.Producer("raw.trades.x", "producer-a")
	for i := range 40 {
		p.Send(uint64(i), []byte(fmt.Sprintf("id%d", i)), []byte(fmt.Sprintf("t%d", i)))
		if i%5 == 4 {
			if err := p.Sync(ctx); err != nil { // batches of 5: the read unit
				t.Fatal(err)
			}
		}
	}
	r, err := cl.Consumer(ctx, "raw.trades.x", "archiver", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	first, err := r.Poll(ctx, 300)
	if err != nil || len(first) == 0 || len(first) >= 40 {
		t.Fatalf("first poll: %d events, %v", len(first), err)
	}
	if err := r.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// the node that took the commit dies and node 0 is back: a new archiver resumes through the
	// two that are up
	c.kill(r.node)
	c.start(t, 0, nil)
	cl2 := connect(t, c)
	// (asked again while the two elect a leader, if it was the one that died)
	var r2 *Consumer
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if r2, err = cl2.Consumer(ctx, "raw.trades.x", "archiver", Committed(Beginning())); err == nil {
			break
		}
		if time.Now().After(end) {
			t.Fatal(err)
		}
	}
	rest := drain(t, ctx, r2, 1<<20)
	all := append(payloads(first), payloads(rest)...)
	if fmt.Sprint(all) != fmt.Sprint(numbered(40)) {
		t.Fatalf("lost or repeated events: %v", all)
	}
	// an archiver keeps its own cursor in its checkpoint and resumes from it
	r3 := cl2.ConsumerAt("raw.trades.x", r.Cursor())
	if got := payloads(drain(t, ctx, r3, 1<<20)); fmt.Sprint(got) != fmt.Sprint(payloads(rest)) {
		t.Fatalf("from a kept cursor: %v", got)
	}
}

func TestANewGroupStartsAtATime(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	p := cl.Producer("raw.trades.x", "producer-a")
	p.Send(1, []byte("old"), []byte("old"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// (a margin either side of `since`: a start at a time reads what the cell stamped at or after
	// it, and the cell's time, the middle of its nodes' clocks, may trail this one's by a little:
	// R20 in clients/ARCHITECTURE.md, issue 347)
	time.Sleep(30 * time.Millisecond)
	since := uint64(time.Now().UnixMilli())
	time.Sleep(30 * time.Millisecond)
	p.Send(2, []byte("new"), []byte("new"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Consumer(ctx, "raw.trades.x", "seeded", Committed(AtTime(since)))
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 1<<20)); fmt.Sprint(got) != "[new]" {
		t.Fatalf("from %d: %v", since, got)
	}
}

// Why: a node just back, behind the others, answered a read with nothing (the codebase audit of
// 2026-11-27, finding 3). The reader took that for the end, and a drain stopped short of an event
// the other nodes held, acknowledged. An empty page is the end only when no node has more: as
// the Rust reader does.
func TestAnEmptyPageFromANodeThatIsBehindIsNotTheEnd(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	stream := "behind.empty"
	formed(t, cl)
	c.kill(0)
	p := cl.Producer(stream, "w")
	p.Send(1, []byte("id"), []byte("acknowledged"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	c.start(t, 0, nil) // back, without the event yet
	// (a new client, whose requests go to node 0 first)
	r, err := connect(t, c).Consumer(ctx, stream, "", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, r, 1<<20)
	if len(got) != 1 || string(got[0].Payload) != "acknowledged" {
		t.Fatalf("read %d events: %+v", len(got), got)
	}
}

// Why: an acknowledged batch is on 2 of 3 nodes. A poll that took the one empty answer of a node
// that lacks it, with the two that hold it gone, for the end would leave an acked event read by no
// reader. It is not caught up: the poll fails.
func TestAPollIsNotCaughtUpWhenTheNodesThatHoldTheEventAreGone(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	stream := "behind.gone"
	formed(t, cl)
	c.kill(0)
	p := cl.Producer(stream, "w")
	p.Send(1, []byte("id"), []byte("acknowledged"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	c.kill(1)
	c.kill(2)
	c.start(t, 0, nil)
	r := cl.ConsumerAt(stream, Cursor{})
	evs, err := r.Poll(ctx, 1<<20)
	if err == nil {
		t.Fatalf("caught up with an acked event unread: %d events", len(evs))
	}
}

// Why: a writer that starts again begins a log of a new epoch, and a reader's cursor names
// every log it read: past a node's cap of them (MAX_CURSOR_LOGS) every read was refused
// . A reader folds the epochs every node fences, as the Rust reader does: the
// cursor keeps a mark and the logs not read to their end, and reads on from it.
func TestAReaderFoldsTheEpochsOfAWriterThatStartedAgain(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	stream := "restarts"
	// (on every node before Sync returns: a node fences an epoch once it holds a later one, and
	// one that has not yet taken the newest start's batch, an ack's 2 copies of 3 aside, keeps
	// the start before it open, unfolded; the fold is right to leave it)
	// (asked here, as its first flush would: that ask takes a producer's copies back to two,
	// min(nodes, 2), and a start acknowledged on two of three nodes left the third's fence of
	// it behind the fold: CI's "a cursor of 3 logs after a poll", an earlier change's run 48594080145)
	start := func() *Producer {
		p := cl.Producer(stream, "w")
		p.home, p.copies, p.asked = cl.first(), 3, true
		return p
	}
	for i := range 20 {
		p := start()
		p.Send(uint64(i), []byte(fmt.Sprint(i)), []byte(fmt.Sprint(i)))
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if p.copies != 3 {
			t.Fatalf("a start sent with %d copies, not 3: one node may not fence it yet", p.copies)
		}
		time.Sleep(3 * time.Millisecond) // (a new epoch: the clock's)
	}
	r := cl.ConsumerAt(stream, Cursor{})
	if got := drain(t, ctx, r, 1<<20); len(got) != 20 {
		t.Fatalf("read %d of 20", len(got))
	}
	if n := len(r.Cursor()); n != 20 {
		t.Fatalf("a cursor of %d logs before the fold", n)
	}
	if err := r.fold(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(r.Cursor()); n > 2 {
		t.Fatalf("a cursor of %d logs after the fold: %v", n, r.Cursor())
	}
	// it reads on: nothing of the folded epochs again, and the writer's next start
	p := start()
	p.Send(20, []byte("20"), []byte("20"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	again := cl.ConsumerAt(stream, r.Cursor())
	got := drain(t, ctx, again, 1<<20)
	if len(got) != 1 || string(got[0].Payload) != "20" {
		t.Fatalf("read on from the fold: %+v", got)
	}
	// a cursor kept that long (a group's, a checkpoint's) is folded before it is read from
	long := r.Cursor()
	for e := range uint64(foldAt) {
		long[Log{"w", 1 + e}] = 0 // (epochs no node holds: at their end)
	}
	late := cl.ConsumerAt(stream, long)
	if got := drain(t, ctx, late, 1<<20); len(got) != 1 || string(got[0].Payload) != "20" {
		t.Fatalf("read from a long cursor: %+v", got)
	}
	if n := len(late.Cursor()); n > 2 {
		t.Fatalf("a cursor of %d logs after a poll", n)
	}
}

// One feed follows a set of streams: its answers say its set, it gets each member's
// events, and when the node it is on is killed it ends, and opened again with its set on
// another node it goes on.
func TestAFollowOfSeveralStreamsGoesOnWhenItsNodeIsKilled(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	streams := []string{"follow.a", "follow.b"}
	next := func(f *Follow) ([]Event, *Changed) {
		evs, ch, err := f.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return evs, ch
	}
	open := func(set []string) *Follow {
		f, err := cl.Follow(ctx, set)
		if err != nil {
			t.Fatal(err)
		}
		for strings.Join(f.Members(), ",") != strings.Join(set, ",") {
			if evs, _ := next(f); evs != nil {
				t.Fatalf("a batch before its member's answer: %v", evs)
			}
		}
		return f
	}
	f := open(streams)
	on := cl.first() // (the node the feed opened on)
	send := func(stream, payload string) {
		p := cl.Producer(stream, "w")
		p.Send(1, nil, []byte(payload))
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	got := func(f *Follow, n int) map[string]string {
		seen := map[string]string{}
		for len(seen) < n {
			evs, _ := next(f)
			for _, e := range evs {
				seen[e.Stream] = string(e.Payload)
			}
		}
		return seen
	}
	send("follow.a", "a0")
	send("follow.b", "b0")
	if g := got(f, 2); g["follow.a"] != "a0" || g["follow.b"] != "b0" {
		t.Fatalf("got %v", g)
	}
	if err := f.Change(nil, []string{"follow.a"}); err != nil {
		t.Fatal(err)
	}
	for strings.Join(f.Members(), ",") != "follow.b" {
		next(f)
	}
	// its node killed: the feed ends; opened again with its set, it goes on
	c.kill(on)
	if _, _, err := f.Next(ctx); err == nil {
		t.Fatal("the feed went on past its node")
	}
	f = open(f.Members())
	defer f.Close()
	send("follow.b", "b1")
	// a feed opened again is live from its new node's now: it gives what lands there after it
	// opened, b0 too if repair brings it there late (1 run in 10, a node of the two copies
	// killed), and nothing it did not take
	for g := got(f, 1); g["follow.b"] != "b1"; g = got(f, 1) {
		if g["follow.b"] != "b0" {
			t.Fatalf("got %v", g)
		}
	}
}

// Why: a test skips only for the Community node's refusal of a cluster, and only on the run that
// asks for the Community node (LEADER0_EDITION=community): elsewhere that refusal is an Enterprise
// binary that lost its edition, a failure. Its other refusals (write caching, an archive,
// --tenant) are a failure on any run.
func TestOnlyTheClusterRefusalSkipsAndOnlyOnTheCommunityRun(t *testing.T) {
	nodes := "Error: --nodes 3: this binary runs one node; for a cluster run leader0-node (Core), see /editions/ in the docs\n"
	if err := communityRefusal(nodes, true); !errors.Is(err, errCommunity) {
		t.Fatalf("the cluster refusal on the Community run: %v", err)
	}
	if err := communityRefusal(nodes, false); err != nil {
		t.Fatalf("the cluster refusal elsewhere is a failure, not a skip: %v", err)
	}
	for _, other := range []string{
		"Error: --tenant needs the Enterprise edition (tenants)",
		"Error: archive needs the Enterprise edition: a Community node keeps no off-site archive yet",
		"Error: bind: address in use",
	} {
		if err := communityRefusal(other, true); err != nil {
			t.Fatalf("%q read as the cluster refusal: %v", other, err)
		}
	}
}

// A cluster whose nodes serve TLS is written to and read at its tls:// addresses, the nodes'
// certificate checked against the CA the client is given.
func TestAClusterOverTLSIsWrittenAndRead(t *testing.T) {
	c := startCluster(t)
	ca, cert, key, pool := testCerts(t)
	at := func(name string, b []byte) string {
		p := filepath.Join(c.dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	tlsCfg := map[string]any{"cert": at("node.pem", cert), "key": at("node.key", key), "ca": at("ca.pem", ca)}
	for i := range c.addrs {
		c.start(t, i, func(cfg map[string]any) {
			cfg["tls"] = tlsCfg
			for _, p := range cfg["peers"].([]any) {
				peer := p.(map[string]any)
				peer["addr"] = strings.Replace(peer["addr"].(string), "tcp://", "tls://", 1)
			}
		})
	}
	for i := range c.addrs {
		c.addrs[i] = strings.Replace(c.addrs[i], "tcp://", "tls://", 1)
	}
	cl := connect(t, c)
	cl.TLS = &tls.Config{RootCAs: pool}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := cl.Producer("tls-s", "w")
	for _, e := range numbered(10) {
		p.Send(1, nil, []byte(e))
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Consumer(ctx, "tls-s", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 1<<20)); strings.Join(got, ",") != strings.Join(numbered(10), ",") {
		t.Fatalf("%v", got)
	}
	// (conformance C20: without the CA, not sent, and the error names TLS)
	none := connect(t, c)
	if _, err := none.Delete(ctx, "tls-s"); !errors.As(err, new(NotSent)) || !strings.Contains(err.Error(), "tls") {
		t.Fatalf("a client without the CA: %v; want not sent", err)
	}
}

// Why: a reader of every event from a position had only Consumer.Poll, which answers at
// once when caught up, so a reader polled with a backoff, costing CPU and up to the backoff in
// latency. A Tail waits on the node for the next event: one appended to an empty stream comes
// within a bound, and with none, Next waits till its context ends.
func TestATailWaitsForTheNextEventAndGetsItWithinABound(t *testing.T) {
	c := startAny(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	tl, err := cl.Tail(ctx, "tail.empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tl.Close()
	quiet, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	if evs, err := tl.Next(quiet); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("an empty stream's tail gave %v, %v", evs, err)
	}
	p := cl.Producer("tail.empty", "w")
	sent := time.Now()
	p.Send(1, nil, []byte("e0"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	evs, err := tl.Next(ctx)
	if err != nil || len(evs) != 1 || string(evs[0].Payload) != "e0" {
		t.Fatalf("got %v, %v", evs, err)
	}
	if took := time.Since(sent); took > 2*time.Second {
		t.Fatalf("the event came %v after its append", took)
	}
}

// Why: a tail keeps its position, so one whose node is killed opens again from there through
// another node and gives the rest: nothing missed and nothing twice.
func TestATailResumesFromItsPositionThroughAnotherNode(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := connect(t, c)
	p := cl.Producer("tail.resume", "w")
	send := func(from, to int) {
		for i := from; i < to; i++ {
			p.Send(1, nil, []byte(fmt.Sprintf("e%d", i)))
			if err := p.Sync(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	var got []string
	take := func(tl *Tail, n int) {
		for len(got) < n {
			evs, err := tl.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range evs {
				got = append(got, string(e.Payload))
			}
		}
	}
	send(0, 3)
	tl, err := cl.Tail(ctx, "tail.resume", nil)
	if err != nil {
		t.Fatal(err)
	}
	on := cl.first() // (the node the tail opened on)
	take(tl, 3)
	c.kill(on)
	if _, err := tl.Next(ctx); err == nil {
		t.Fatal("the tail went on past its node")
	}
	send(3, 5)
	tl, err = cl.Tail(ctx, "tail.resume", tl.Cursor())
	if err != nil {
		t.Fatal(err)
	}
	defer tl.Close()
	take(tl, 5)
	if want := "e0 e1 e2 e3 e4"; strings.Join(got, " ") != want {
		t.Fatalf("got %v, want %s", got, want)
	}
}

// The streams that hold something are listed by prefix; one deleted reads nothing, and its floor
// is the epoch its delete answered (the Rust SDK's streams, delete and deleted_below).
func TestStreamsAreListedAndADeletedOneReadsNothing(t *testing.T) {
	c := startAny(t)
	cl := connect(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{"ls.b", "ls.a", "other"} {
		p := cl.Producer(s, "w")
		p.Send(1, nil, []byte("x"))
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if names, err := cl.Streams(ctx, "ls."); err != nil || strings.Join(names, ",") != "ls.a,ls.b" {
		t.Fatalf("%v %v", names, err)
	}
	below, err := cl.Delete(ctx, "ls.a")
	if err != nil || below == 0 {
		t.Fatalf("%d %v", below, err)
	}
	if floor, err := cl.DeletedBelow(ctx, "ls.a"); err != nil || floor != below {
		t.Fatalf("%d %v, deleted below %d", floor, err, below)
	}
	r, err := cl.Consumer(ctx, "ls.a", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, ctx, r, 1<<20); len(got) != 0 {
		t.Fatalf("a deleted stream read %d events", len(got))
	}
}

// Why (R5): a batch that reached no node by its deadline, the way to them down, is sent again; if it
// is refused once the way is back (the stream is an owner's) it is refused: none of it is stored, and
// its caller may send its events elsewhere. Told the outcome unknown, it would read for them first.
func TestABatchThatReachedNoNodeAndIsRefusedOnceItDoesIsRefused(t *testing.T) {
	c := startAny(t)
	cl := connect(t, c)
	formed(t, cl)
	ctx := context.Background()
	o, err := cl.Own(ctx, "owned")
	if err == nil {
		_, err = o.Append(ctx, []OwnedEvent{{1, []byte("a")}})
	}
	if err != nil {
		t.Fatal(err)
	}
	way := fmt.Sprintf("127.0.0.1:%d", freeBase(t)) // (to node 0, once it is there)
	if cl, err = Connect([]string{"tcp://" + way}, c.token); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	cl.AppendDeadline = 300 * time.Millisecond
	p := cl.Producer("owned", "w")
	p.Send(1, nil, []byte("b"))
	if err := p.Sync(ctx); !errors.Is(err, ErrStillInFlight) || errors.As(err, new(NotSent)) {
		t.Fatalf("no way to a node: %v; want still in flight", err)
	}
	l, err := net.Listen("tcp", way)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", strings.TrimPrefix(c.addrs[0], "tcp://"))
			if err != nil {
				in.Close()
				continue
			}
			go func() { io.Copy(out, in); out.Close() }()
			go func() { io.Copy(in, out); in.Close() }()
		}
	}()
	for err = p.Sync(ctx); errors.Is(err, ErrStillInFlight); err = p.Sync(ctx) {
	}
	if !errors.Is(err, ErrRefused) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("the way is back: %v; want refused", err)
	}
}

// A token the nodes do not take is refused at once (the node closes the connection at the hello),
// and nothing is stored; an event of 900 KiB is read back byte for byte.
func TestATokenRefusedStoresNothingAndALargeEventReadsBack(t *testing.T) {
	c := startAny(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bad, err := Connect(c.addrs, "not-the-token")
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	bad.AppendDeadline = 2 * time.Second
	p := bad.Producer("auth.s", "w")
	p.Send(1, nil, []byte("x"))
	if err := p.Sync(ctx); err == nil {
		t.Fatal("a refused token's append was acknowledged")
	}
	cl := connect(t, c)
	r, err := cl.Consumer(ctx, "auth.s", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, ctx, r, 1<<20); len(got) != 0 {
		t.Fatalf("read %d events of a refused token's", len(got))
	}
	big := make([]byte, 900<<10)
	for i := range big {
		big[i] = byte(i*7 + i/251)
	}
	lp := cl.Producer("large.s", "w")
	lp.Send(1, []byte("big-1"), big)
	if err := lp.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = cl.Consumer(ctx, "large.s", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, r, 1<<20)
	if len(got) != 1 || !bytes.Equal(got[0].Payload, big) {
		t.Fatalf("%d events", len(got))
	}
	// (conformance C06: one past 8 MiB, of bytes that do not compress, is refused here)
	over := make([]byte, 9<<20)
	_, _ = rand.Read(over)
	op := cl.Producer("over.s", "w")
	op.Send(1, nil, over)
	if err := op.Sync(ctx); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("an event of 9 MiB: %v", err)
	}
}

// Conformance C22 (rules R5, R9): a producer with a token the nodes refuse is StillInFlight at
// its deadline, as any producer's batch no node took: the batch is kept and sent again, and the
// resend could be stored, so it is not NotSent. Its message names the refusal, and nothing of it
// is read.
func TestAProducerWithARefusedTokenIsStillInFlightNamingTheRefusal(t *testing.T) {
	c := startAny(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bad, err := Connect(c.addrs, "not-the-token")
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	bad.RPCTimeout, bad.AppendDeadline = 500*time.Millisecond, 1500*time.Millisecond
	p := bad.Producer("auth.p", "w")
	p.Send(1, nil, []byte("x"))
	err = p.Sync(ctx)
	if !errors.Is(err, ErrStillInFlight) || errors.Is(err, ErrOutcomeUnknown) || !regexp.MustCompile(`token|refused`).MatchString(err.Error()) {
		t.Fatalf("a refused token's producer: %v; want StillInFlight naming the token or the refusal", err)
	}
	r, err := connect(t, c).Consumer(ctx, "auth.p", "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, ctx, r, 1<<20); len(got) != 0 {
		t.Fatalf("read %d events of a refused token's", len(got))
	}
}

// Conformance C21 (rule R18): a producer of a writer whose epoch is far ahead of the clock, as
// one on a clock that ran ahead takes, fences the writer below it on the node. A producer of
// that writer at the clock's epoch is refused (Rejected); it went on at its own clock again and
// was refused for as long as the other's clock was ahead (an hour here). It goes on past the
// newest epoch its node names: its next batch is acknowledged, and read after the other's.
func TestAProducerBehindAClockAheadIsRefusedOnceThenGoesOnPastIt(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	first := cl.Producer("raw.ahead", "w")
	ahead := epochNow() + uint64(time.Hour)
	first.log.Epoch = ahead
	first.Send(1, nil, []byte("ahead"))
	if err := first.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	p := cl.Producer("raw.ahead", "w")
	p.Send(2, nil, []byte("refused"))
	if err := p.Sync(ctx); !errors.Is(err, ErrRefused) {
		t.Fatalf("%v; want refused by the node's fence", err)
	}
	if p.log.Epoch <= ahead {
		t.Fatalf("epoch %d after the refusal; want above %d", p.log.Epoch, ahead)
	}
	p.Send(3, nil, []byte("after"))
	if err := p.Sync(ctx); err != nil {
		t.Fatalf("%v; want acknowledged past the newest epoch", err)
	}
	r, err := cl.Consumer(ctx, "raw.ahead", "reader", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	if got := payloads(drain(t, ctx, r, 4096)); strings.Join(got, ",") != "ahead,after" {
		t.Fatalf("read %v; want ahead, then after", got)
	}
}

// Why (R8): with every node down an owner's append is sent nothing, so its outcome is known, and the
// owner goes on: once the nodes are started again its next append is asked of them, and stored in the
// place of the one not sent, or told to claim again by a node that holds its claim no more. An
// owner stopped would say the outcome unknown for an event that is nowhere.
func TestAnOwnersAppendWithEveryNodeDownIsNotSentAndTheOwnerGoesOn(t *testing.T) {
	c := startAny(t)
	cl := connect(t, c)
	formed(t, cl)
	ctx := context.Background()
	o, err := cl.Own(ctx, "owned")
	if err != nil {
		t.Fatal(err)
	}
	event := func(s string) []OwnedEvent { return []OwnedEvent{{1, []byte(s)}} }
	if _, err := o.Append(ctx, event("a")); err != nil {
		t.Fatal(err)
	}
	for i := range c.addrs {
		c.kill(i)
	}
	for i := range c.addrs { // (its end seen: one written to a connection just killed may have reached it)
		for cl.at(i).open() != nil {
			time.Sleep(time.Millisecond)
		}
	}
	if _, err := o.Append(ctx, event("b")); !errors.As(err, new(NotSent)) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("every node down: %v; want not sent", err)
	}
	for i := range c.addrs {
		c.start(t, i, nil)
	}
	formed(t, cl)
	var a *OwnerAnswer
	seq, err := o.Append(ctx, event("b"))
	if errors.As(err, &a) && a.Code == "reclaim" {
		if o, err = cl.Own(ctx, "owned"); err != nil {
			t.Fatal(err)
		}
		seq, err = o.Append(ctx, event("b"))
	}
	if err != nil || seq != 1 || o.Len() != 2 {
		t.Fatalf("the nodes started again: stored at %d, %v; want 1", seq, err)
	}
}

// Why: any node of a cell takes any request and holds every stream, so a client that writes
// through one node (events, a commit, a delete) and one that reads through another agree: the
// reader, its requests going to node r first, reads every event (polled until empty), the end, the
// committed position and the delete's floor of what a client given node w alone wrote.
func TestAWriteThroughEachNodeIsReadThroughEveryNode(t *testing.T) {
	c := startCluster(t, 0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	formed(t, connect(t, c))
	only := func(addrs ...string) *Client {
		cl, err := Connect(addrs, c.token)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		return cl
	}
	for w := range 3 {
		wc := only(c.addrs[w])
		stream, gone := fmt.Sprintf("cell.rw.%d", w), fmt.Sprintf("cell.gone.%d", w)
		p := wc.Producer(stream, "w")
		want := []string{}
		for i := range 3 {
			want = append(want, fmt.Sprintf("w%d-%d", w, i))
			p.Send(uint64(i), []byte(want[i]), []byte(want[i]))
		}
		if err := p.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		l := Log{"w", p.log.Epoch}
		if err := wc.Rewind(ctx, stream, "g", Cursor{l: 1}); err != nil {
			t.Fatal(err)
		}
		d := wc.Producer(gone, "w")
		d.Send(0, nil, []byte("x"))
		if err := d.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		below, err := wc.Delete(ctx, gone)
		if err != nil {
			t.Fatal(err)
		}
		for r := range 3 {
			rc := only(c.addrs[r], c.addrs[(r+1)%3], c.addrs[(r+2)%3])
			at := fmt.Sprintf("written through %d, read through %d", w, r)
			all, err := rc.Consumer(ctx, stream, "", Beginning())
			if err != nil {
				t.Fatal(err)
			}
			if got := payloads(drain(t, ctx, all, 1<<20)); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%s: read %v", at, got)
			}
			end, err := rc.Consumer(ctx, stream, "", End())
			if err != nil || fmt.Sprint(end.Cursor()) != fmt.Sprint(Cursor{l: 3}) {
				t.Fatalf("%s: the end %v %v", at, end, err)
			}
			g, err := rc.Consumer(ctx, stream, "g", Committed(End()))
			if err != nil || fmt.Sprint(g.Cursor()) != fmt.Sprint(Cursor{l: 1}) {
				t.Fatalf("%s: the committed position %v %v", at, g, err)
			}
			if got := payloads(drain(t, ctx, g, 1<<20)); fmt.Sprint(got) != fmt.Sprint(want[1:]) {
				t.Fatalf("%s: read from the position %v", at, got)
			}
			if f, err := rc.DeletedBelow(ctx, gone); err != nil || f != below {
				t.Fatalf("%s: the floor %d %v, want %d", at, f, err, below)
			}
			left, err := rc.Consumer(ctx, gone, "", Beginning())
			if err != nil {
				t.Fatal(err)
			}
			if got := drain(t, ctx, left, 1<<20); len(got) != 0 {
				t.Fatalf("%s: read %d events of a deleted stream", at, len(got))
			}
		}
	}
}
