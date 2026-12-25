package leader0

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeebo/xxh3"
)

// wayTo is a way to a node that a test cuts and joins again.
type wayTo struct {
	mu   sync.Mutex
	cut  bool
	open []net.Conn
	addr string
}

func newWayTo(t *testing.T, to string) *wayTo {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	k := &wayTo{addr: "tcp://" + l.Addr().String()}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", strings.TrimPrefix(to, "tcp://"))
			k.mu.Lock()
			if err != nil || k.cut {
				in.Close()
				if out != nil {
					out.Close()
				}
			} else {
				k.open = append(k.open, in, out)
				go func() { _, _ = io.Copy(out, in); out.Close() }()
				go func() { _, _ = io.Copy(in, out); in.Close() }()
			}
			k.mu.Unlock()
		}
	}()
	return k
}

func (k *wayTo) set(cut bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.cut = cut; cut {
		for _, c := range k.open {
			c.Close()
		}
		k.open = nil
	}
}

// Why (rule `dropped`, crates/models/src/chunked_read.rs): a producer's batch may be whole on one
// node and with a duplicate dropped on the others (its outcome was unknown, and it was sent again
// to a node that held the event's other copy). A group that read it without the event, and goes
// on where it is whole, is still delivered the event, from the copy that was kept, and once.
func TestADroppedEventIsDeliveredFromTheCopyKept(t *testing.T) {
	c := startCluster(t)
	peers, producer := newWayTo(t, c.addrs[1]), newWayTo(t, c.addrs[1])
	slow := func(cfg map[string]any) {
		cfg["repair_interval_ms"] = 3_600_000
		for _, p := range cfg["peers"].([]any) {
			if p := p.(map[string]any); p["id"].(float64) == 1 {
				p["addr"] = peers.addr
			}
		}
	}
	c.start(t, 0, slow)
	c.start(t, 1, slow)
	s := "raw.trades.x"
	for i := 0; xxh3.HashString(s)%2 != 0; i++ { // (d's client: node 0 first, then 1)
		s = fmt.Sprintf("raw.trades.x%d", i)
	}
	to := func(addrs ...string) *Client {
		cl, err := Connect(addrs, c.token)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cl.Close() })
		return cl
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// k's copy of x, through node 1, on nodes 0 and 1
	k := to(c.addrs[1]).Producer(s, "k")
	k.Send(1, []byte("x"), []byte("x of k"))
	if err := k.Sync(ctx); err != nil {
		t.Fatal("k", err)
	}
	// node 1 cut off: d's copy at node 0 alone, its outcome unknown
	peers.set(true)
	producer.set(true)
	d := to(c.addrs[0], producer.addr).Producer(s, "d")
	d.Send(1, []byte("x"), []byte("x of d"))
	d.Send(2, []byte("y"), []byte("y"))
	short, stop := context.WithTimeout(ctx, 2*time.Second)
	if err := d.Sync(short); err == nil {
		t.Fatal("d acknowledged with node 1 cut off")
	}
	stop()
	// node 0 dies, node 1 is back and node 2 up: d's batch again, through node 1
	c.kill(0)
	peers.set(false)
	c.start(t, 2, slow)
	time.Sleep(3 * time.Second)
	producer.set(false)
	if err := d.Sync(ctx); err != nil {
		t.Fatal("d", err)
	}
	// a group reads node 2, where x was dropped and which repair has yet to give k's copy
	r, err := connect(t, c).Consumer(ctx, s, "g", Beginning())
	if err != nil {
		t.Fatal(err)
	}
	r.node = 2
	evs, err := r.Poll(ctx, 1)
	if err != nil || len(evs) != 1 || string(evs[0].Payload) != "y" {
		t.Fatalf("first poll: %v %v", payloads(evs), err)
	}
	got := payloads(evs)
	if err := r.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// node 0 back, and the group reads on from there
	c.start(t, 0, slow)
	again, err := connect(t, c).Consumer(ctx, s, "g", Committed(Beginning()))
	if err != nil {
		t.Fatal(err)
	}
	again.node = 0
	for {
		evs, err := again.Poll(ctx, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(evs) == 0 {
			break
		}
		got = append(got, payloads(evs)...)
	}
	if want := []string{"y", "x of k"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("delivered in all %v, want %v", got, want)
	}
}
