package leader0

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// frameServer is a node over TCP that answers a hello with this client's protocol and every
// other frame as `answer` says (no answer when ok is false); dials counts its connections.
func frameServer(t *testing.T, answer func(kind byte, body []byte) (k byte, out []byte, ok bool)) (string, *atomic.Int32) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	dials := new(atomic.Int32)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			dials.Add(1)
			go serveFrames(c, answer)
		}
	}()
	return "tcp://" + l.Addr().String(), dials
}

func serveFrames(c net.Conn, answer func(byte, []byte) (byte, []byte, bool)) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		var hdr [13]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[:])-9)
		if _, err := io.ReadFull(r, body); err != nil {
			return
		}
		kind, out, ok := byte(kindAck), binary.LittleEndian.AppendUint32(nil, peerProtocol), true
		if hdr[4] != kindHello {
			kind, out, ok = answer(hdr[4], body)
		}
		if ok {
			f := encodeFrame(kind, 0, out)
			copy(f[5:13], hdr[5:13])
			if _, err := c.Write(f); err != nil {
				return
			}
		}
	}
}

// Why: a feed's connection is its own and lives past the ctx it was opened with: the deadline
// of that ctx, put on the connection's writes for the hello, must not fail every later change.
func TestAFeedChangedAfterItsOpeningDeadlineIsStillSent(t *testing.T) {
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return 0, nil, false })
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	f, err := cl.Follow(ctx, []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	time.Sleep(200 * time.Millisecond)
	if err := f.Change([]string{"b"}, nil); err != nil {
		t.Fatalf("a change after the opening ctx's deadline: %v", err)
	}
}

// Why: a feed is read in one goroutine (Next) while another asks what it holds (Members, to
// open it again elsewhere): the set they share must not be a data race (go test -race).
func TestAFeedsMembersAreReadWhileItIsRead(t *testing.T) {
	addr, _ := frameServer(t, func(kind byte, body []byte) (byte, []byte, bool) {
		return kindControlResp, []byte(`{"added":["a"],"removed":["b"]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	f, err := cl.Follow(context.Background(), []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			_ = f.Members()
		}
	}()
	for range 20 {
		if _, _, err := f.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
		_ = f.Change([]string{"a"}, []string{"b"})
	}
	<-done
	if m := f.Members(); len(m) != 1 || m[0] != "a" {
		t.Fatalf("%v", m)
	}
}

// Why: Close ends the client: a request after it fails, and dials no node again.
func TestAClosedClientDialsNoNode(t *testing.T) {
	addr, dials := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		return kindControlResp, []byte(`{"op":"latest","entries":[]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Latest(context.Background(), "s"); err != nil {
		t.Fatal(err)
	}
	cl.Close()
	if _, err := cl.Latest(context.Background(), "s"); !errors.Is(err, ErrClosed) {
		t.Fatalf("a request after Close: %v", err)
	}
	if _, err := cl.Follow(context.Background(), []string{"s"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("a feed after Close: %v", err)
	}
	if n := dials.Load(); n != 1 {
		t.Fatalf("%d dials", n)
	}
}

// Why: an append in flight is retried in the background for up to 30s whatever its caller's
// ctx does, but not past its client's Close: it ends then, its outcome unknown, and redials
// nothing.
func TestAnAppendInFlightEndsWithItsClient(t *testing.T) {
	addr, dials := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindControl {
			return kindError, []byte("no"), true
		}
		return 0, nil, false // (an append is never answered)
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("e"))
	if err := p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	cl.Close()
	before := dials.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = p.Sync(ctx)
	if err == nil || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("an append in flight at Close: %v", err)
	}
	if n := dials.Load(); n != before {
		t.Fatalf("%d dials after Close", n-before)
	}
}

// Why: a key or value byte the node sends as a number over 255 is damage, never a byte cut
// to its low bits.
func TestAnEntryByteOver255IsRefused(t *testing.T) {
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		return kindControlResp, []byte(`{"op":"latest","entries":[[[300],[1]]]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if es, err := cl.Latest(context.Background(), "s"); err == nil {
		t.Fatalf("entries %v", es)
	}
}

// testCerts is a CA and a certificate it issued for 127.0.0.1 (PEM), and a pool trusting the CA.
func testCerts(t *testing.T) (ca, cert, key []byte, pool *x509.CertPool) {
	pemOf := func(kind string, der []byte) []byte {
		return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
	}
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "node"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalPKCS8PrivateKey(leafKey)
	pool = x509.NewCertPool()
	pool.AddCert(caCert)
	return pemOf("CERTIFICATE", caDER), pemOf("CERTIFICATE", leafDER), pemOf("PRIVATE KEY", keyDER), pool
}

// Why: a node that serves TLS is reached at tls://host:port, its certificate checked against
// the client's CAs and the address's host; a client that does not trust its CA gets no answer.
func TestATLSNodeIsReachedAtItsTLSAddressAndChecked(t *testing.T) {
	_, cert, key, pool := testCerts(t)
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serveFrames(c, func(byte, []byte) (byte, []byte, bool) {
				return kindControlResp, []byte(`{"op":"latest","entries":[[[1],[2]]],"order":[[1,"w",1,0]]}`), true
			})
		}
	}()
	addr := "tls://" + l.Addr().String()
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	cl.TLS = &tls.Config{RootCAs: pool}
	defer cl.Close()
	es, err := cl.Latest(context.Background(), "s")
	if err != nil || len(es) != 1 || es[0].Value[0] != 2 {
		t.Fatalf("%v %v", es, err)
	}
	stranger, _ := Connect([]string{addr}, "tok") // (the system's CAs: not this one)
	defer stranger.Close()
	if _, err := stranger.Latest(context.Background(), "s"); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("a client that does not trust the node's CA: %v", err)
	}
}

// Why: how long a request waits for its node, and an append is retried, are the deployment's
// to set (a node far away, an application that would rather fail fast); unset, 1.5 s and 30 s.
func TestTimeoutsAreTheClientsToSet(t *testing.T) {
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return 0, nil, false })
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if cl.RPCTimeout != 1500*time.Millisecond || cl.AppendDeadline != 30*time.Second {
		t.Fatalf("defaults %v %v", cl.RPCTimeout, cl.AppendDeadline)
	}
	cl.RPCTimeout, cl.AppendDeadline = 50*time.Millisecond, 300*time.Millisecond
	start := time.Now()
	if _, err := cl.Latest(context.Background(), "s"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("a request took %v", took)
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("e"))
	start = time.Now()
	if err := p.Sync(context.Background()); err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("%v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("an append took %v", took)
	}
}

// Why: a timeout left 0 (a Client made with its fields unset) is the default, not a deadline
// already past that fails every request.
func TestATimeoutOfZeroIsTheDefault(t *testing.T) {
	addr, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if kind == kindAppend {
			return kindAck, []byte{ackByID, 2, 0, 0, 0, 0, 0, 0}, true
		}
		return kindControlResp, []byte(`{"op":"latest","entries":[]}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.RPCTimeout, cl.AppendDeadline, cl.AppendWindow = 0, 0, 0
	if _, err := cl.Latest(context.Background(), "s"); err != nil {
		t.Fatal(err)
	}
	p := cl.Producer("s", "w")
	p.Send(1, nil, []byte("e"))
	if err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Why: Close ends what is dialing too: a feed whose node takes the connection and never
// answers its hello returns at Close, not never (its ctx has no deadline).
func TestCloseEndsADialInFlight(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close() // (held open, never answered)
		}
	}()
	cl, err := Connect([]string{"tcp://" + l.Addr().String()}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := cl.Follow(context.Background(), []string{"s"})
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cl.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a feed opened across Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Follow still dialing 2s after Close")
	}
}

// Why: a put is acknowledged on two of three nodes, and a node behind answers without it: the
// newest values are merged from enough nodes, each key's newest by the order its node answers
// with it (crates/models/src/latest.rs, `NewestAcked`). One node's answer, the preferred one's,
// missed the put (CI run 47244843651, an earlier change, in the Rust SDK; the Go one read alike).
func TestTheNewestValuesHoldAPutOneNodeMissed(t *testing.T) {
	node := func(answer string) string {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			if strings.Contains(string(body), `"nodes"`) {
				return kindError, []byte("no"), true // (every node is the stream's)
			}
			return kindControlResp, []byte(answer), true
		})
		return addr
	}
	behind := node(`{"op":"latest","entries":[[[1],[1]]],"order":[[1,"w",1,0]]}`)
	held := []string{
		node(`{"op":"latest","entries":[[[1],[2]],[[2],[9]]],"order":[[2,"w",1,1],[0,"w",1,2]]}`),
		node(`{"op":"latest","entries":[[[1],[2]],[[2],[9]]],"order":[[2,"w",1,1],[0,"w",1,2]]}`),
	}
	for _, addrs := range [][]string{{behind, held[0], held[1]}, {held[0], behind, held[1]}, {held[0], held[1], behind}} {
		cl, err := Connect(addrs, "tok")
		if err != nil {
			t.Fatal(err)
		}
		es, err := cl.Latest(context.Background(), "state")
		cl.Close()
		if err != nil || len(es) != 2 || es[0].Value[0] != 2 || es[1].Value[0] != 9 {
			t.Fatalf("the node behind at %d: %v %v", slices.Index(addrs, behind), es, err)
		}
	}
}

// Why: a node that has not heard of a delete yet gives what it took; the merge drops what is
// below the highest floor among the answers (crates/models/src/latest.rs, `NotResurrected`), and
// of two values of one order (a conflicting retry) keeps the smaller, whichever node answered
// first (Rust's merge_latest).
func TestTheNewestValuesDropWhatADeleteTookAndBreakTiesBySize(t *testing.T) {
	o := func(time, epoch, seq uint64) latestOrder { return latestOrder{time, "w", epoch, seq} }
	behind := latestAnswer{
		entries: []Entry{{Key: []byte{1}, Value: []byte("deleted")}, {Key: []byte{2}, Value: []byte("b")}},
		order:   []latestOrder{o(9, 3, 0), o(5, 8, 1)},
	}
	held := latestAnswer{
		entries: []Entry{{Key: []byte{2}, Value: []byte("a")}},
		order:   []latestOrder{o(5, 8, 1)},
		floor:   7,
	}
	for _, as := range [][]latestAnswer{{behind, held}, {held, behind}} {
		got := mergeLatest(as)
		if len(got.entries) != 1 || string(got.entries[0].Value) != "a" || got.floor != 7 {
			t.Fatalf("%+v", got)
		}
	}
}

// Why: the nodes a read needs are asked at once: one after another, each answer's time adds to
// the read's.
func TestTheNodesAReadOfTheNewestValuesNeedsAreAskedAtOnce(t *testing.T) {
	var addrs []string
	for range 3 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			if strings.Contains(string(body), `"nodes"`) {
				return kindError, []byte("no"), true
			}
			time.Sleep(150 * time.Millisecond)
			return kindControlResp, []byte(`{"op":"latest","entries":[],"order":[],"floor":0}`), true
		})
		addrs = append(addrs, addr)
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if _, err := cl.Latest(context.Background(), "state"); err != nil { // (the connections, dialled)
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := cl.Latest(context.Background(), "state"); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took >= 300*time.Millisecond {
		t.Fatalf("took %v", took)
	}
}

// Why: a node of a cell answers a position once it has applied all that the leader had committed
// when it was asked (a barrier), so one answer holds every commit acknowledged before it, whichever
// node took it. A reopen (Committed) reads one node, the first that answers, where the mesh's read
// n - 1 of n and joined them. A node down is passed over; with none answering a position, the
// reopen fails.
func TestAReopenReadsThePositionOfOneNodeTheFirstThatAnswers(t *testing.T) {
	var asked atomic.Int32
	node := func(answer string) string {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			if !strings.Contains(string(body), `"position"`) {
				return kindError, []byte("no"), true
			}
			asked.Add(1)
			return kindControlResp, []byte(answer), true
		})
		return addr
	}
	down := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		l.Close()
		return "tcp://" + l.Addr().String()
	}
	at18 := `{"op":"cursor","cursor":[["w",1,18]],"order":[[2,"w",1,0]]}`
	nodes := []string{down(), node(at18), node(at18)}
	for range 3 {
		asked.Store(0)
		cl, err := Connect(nodes, "tok")
		if err != nil {
			t.Fatal(err)
		}
		c, err := cl.Consumer(context.Background(), "s", "g", Committed(Beginning()))
		cl.Close()
		if err != nil || c.cursor[Log{"w", 1}] != 18 {
			t.Fatalf("%v: %v %v", nodes, c, err)
		}
		if n := asked.Load(); n != 1 {
			t.Fatalf("%v: %d nodes asked the position, want one", nodes, n)
		}
		nodes = append(nodes[1:], nodes[0])
	}
	other := node(`{"op":"committed"}`)
	cl, err := Connect([]string{other, down()}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if _, err := cl.Consumer(context.Background(), "s", "g", Committed(Beginning())); err == nil || !strings.Contains(err.Error(), "0 of the 1 nodes needed answered") {
		t.Fatalf("none answers a position: %v", err)
	}
}

// Why (the Resume model's rule A, leader0's crates/models/src/consumers.rs MC_resume_max_merge):
// a commit says its group's generation; a rewind is the next generation, which a commit of the
// generation before, from a consumer opened before it, does not undo. A scripted node of one copy
// that keeps the join of its commits, as leader0's apply_compacted does.
func TestARewindIsTheNextGenerationAndALateCommitDoesNotUndoIt(t *testing.T) {
	var mu sync.Mutex
	var kept *controlResp
	var sent []uint64
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		var c control
		if err := json.Unmarshal(body, &c); err != nil {
			return kindError, []byte(err.Error()), true
		}
		mu.Lock()
		defer mu.Unlock()
		switch c.Op {
		case "commit":
			sent = append(sent, c.Generation)
			r := controlResp{Op: "cursor", Cursor: c.Cursor, Generation: c.Generation}
			if kept != nil {
				r.Generation, r.Cursor = joinOf(kept.Generation, *kept.Cursor, c.Generation, *c.Cursor)
			}
			kept = &r
			return kindControlResp, []byte(`{"op":"committed"}`), true
		case "position":
			if kept == nil {
				return kindControlResp, []byte(`{"op":"cursor","cursor":null}`), true
			}
			b, _ := json.Marshal(map[string]any{"op": "cursor", "cursor": kept.Cursor, "generation": kept.Generation})
			return kindControlResp, b, true
		}
		return kindError, []byte("no"), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	at := func(c *Consumer, seq uint64) error {
		c.cursor = Cursor{Log{"w", 1}: seq}
		return c.Commit(ctx)
	}
	reader, _ := cl.Consumer(ctx, "s", "g", Beginning())
	late, _ := cl.Consumer(ctx, "s", "g", Beginning())
	if err := errors.Join(at(reader, 5), at(late, 6), at(reader, 9)); err != nil {
		t.Fatal(err)
	}
	if err := cl.Rewind(ctx, "s", "g", Cursor{}); err != nil {
		t.Fatal(err)
	}
	if err := at(late, 7); err != nil {
		t.Fatal(err)
	}
	if want := []uint64{0, 0, 0, 1, 0}; !slices.Equal(sent, want) {
		t.Fatalf("sent %v, want %v", sent, want)
	}
	again, err := cl.Consumer(ctx, "s", "g", Committed(Beginning()))
	if err != nil || len(again.cursor) != 0 {
		t.Fatalf("reopened after the rewind and a late commit at %v %v", again.cursor, err)
	}
}

// joinOf is a scripted node's join of two commits of a group's position: the higher generation's
// whole; of one generation, per writer log the further.
func joinOf(ga uint64, a wireCursor, gb uint64, b wireCursor) (uint64, *wireCursor) {
	if ga != gb {
		if gb > ga {
			return gb, &b
		}
		return ga, &a
	}
	out := cursorFromWire(a)
	for l, s := range cursorFromWire(b) {
		out[l] = max(out[l], s)
	}
	return ga, out.wire()
}

// Why (R5): NotSent says that no node has the request, so that its caller may send it again. A commit,
// or an owner's claim, that a node took and did not answer may be applied, though the attempts after
// it reached none: the last one's error alone would say that it was not sent.
func TestARequestIsNotSentOnlyIfNoNodeTookIt(t *testing.T) {
	ctx, dead := context.Background(), "tcp://127.0.0.1:1"
	for what, ask := range map[string]func(*Client) error{
		"commit":  func(cl *Client) error { return cl.commit(ctx, "s", "g", Cursor{}, 1) },
		"claim":   func(cl *Client) error { _, err := cl.Own(ctx, "s"); return err },
		"streams": func(cl *Client) error { _, err := cl.Streams(ctx, ""); return err },
	} {
		for _, took := range []bool{false, true} {
			addrs := []string{dead, dead}
			if took { // (a node that takes one request, and is gone)
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				addrs[0] = "tcp://" + l.Addr().String()
				go func() {
					c, err := l.Accept()
					if l.Close(); err == nil {
						serveFrames(c, func(byte, []byte) (byte, []byte, bool) { c.Close(); return 0, nil, false })
					}
				}()
			}
			cl, err := Connect(addrs, "tok")
			if err != nil {
				t.Fatal(err)
			}
			if err := ask(cl); err == nil || errors.As(err, new(NotSent)) == took {
				t.Errorf("%s, a node took it %v: %v", what, took, err)
			}
			cl.Close()
		}
	}
}

// Why (conformance C22): only a node that closes the hello is said to refuse the token; one that
// answers nothing in time, or whose dial the caller cancels, is not. The token is in no error.
func TestOnlyAClosedHelloNamesTheToken(t *testing.T) {
	for _, how := range []string{"closes", "silent", "cancelled"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if how == "silent" {
			ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
		}
		defer cancel()
		go func() {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			defer nc.Close()
			if how == "cancelled" {
				nc.Read(make([]byte, 1)) // (the hello is under way)
				cancel()
			}
			if how != "closes" {
				io.Copy(io.Discard, nc) // (until the client gives up)
			}
		}()
		_, err = dial(ctx, "tcp://"+l.Addr().String(), "s3cret", nil)
		if err == nil || strings.Contains(err.Error(), "a token the node does not take") != (how == "closes") || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("a node that %s: %v", how, err)
		}
	}
}
