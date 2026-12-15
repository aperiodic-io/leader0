package leader0

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Why: a listing past one page (Control::Streams answers `more`) is asked again after its last
// name, so a caller gets every stream, in order, as the Rust SDK's Client::streams does.
func TestStreamsListsEveryPageInOrder(t *testing.T) {
	var asked []string
	addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		var c struct {
			Op, Prefix, After string
			Limit             uint32
		}
		if json.Unmarshal(body, &c) != nil || c.Op != "streams" || c.Limit == 0 {
			return kindError, []byte("bad request"), true
		}
		asked = append(asked, c.After)
		if c.After == "" {
			return kindControlResp, []byte(`{"op":"streams","names":["p.a","p.b"],"more":true}`), true
		}
		return kindControlResp, []byte(`{"op":"streams","names":["p.c"],"more":false}`), true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	names, err := cl.Streams(context.Background(), "p.")
	if err != nil || strings.Join(names, ",") != "p.a,p.b,p.c" || strings.Join(asked, ",") != ",p.b" {
		t.Fatalf("%v %v, asked after %q", names, err, asked)
	}
}

// Why: a delete applied twice would also delete a writer that started in between,
// so it goes to one node only; when that node does not answer, the stream's floor, asked of
// another, tells whether it took effect: risen since, it did; else its outcome is unknown.
func TestADeleteGoesToOneNodeAndItsFloorSaysWhetherItTookEffect(t *testing.T) {
	// mode: 0 answers, 1 takes no delete and does not answer, 2 takes it and does not answer
	var deleted, deletes, mode atomic.Int32
	var addrs []string
	for range 2 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			switch {
			case strings.Contains(string(body), `"op":"delete"`):
				deletes.Add(1)
				if mode.Load() != 1 {
					deleted.Store(1)
				}
				if mode.Load() != 0 {
					return 0, nil, false
				}
				return kindControlResp, []byte(`{"op":"deleted","epoch":77}`), true
			case strings.Contains(string(body), `"op":"floor"`):
				if deleted.Load() == 1 {
					return kindControlResp, []byte(`{"op":"deleted","epoch":77}`), true
				}
				return kindControlResp, []byte(`{"op":"deleted","epoch":5}`), true
			}
			return kindError, []byte("unexpected"), true
		})
		addrs = append(addrs, addr)
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	cl.RPCTimeout = 200 * time.Millisecond
	defer cl.Close()
	ctx := context.Background()
	if below, err := cl.DeletedBelow(ctx, "s"); err != nil || below != 5 {
		t.Fatalf("%d %v", below, err)
	}
	if below, err := cl.Delete(ctx, "s"); err != nil || below != 77 || deletes.Load() != 1 {
		t.Fatalf("%d %v, %d deletes", below, err, deletes.Load())
	}
	// unanswered, and the floor did not rise: unknown, sent once, and said how to tell later
	deleted.Store(0)
	mode.Store(1)
	_, err = cl.Delete(ctx, "s")
	if !errors.Is(err, ErrOutcomeUnknown) || !strings.Contains(err.Error(), "deleted below 5") || deletes.Load() != 2 {
		t.Fatalf("%v, %d deletes", err, deletes.Load())
	}
	// unanswered, and the floor rose: it took effect
	mode.Store(2)
	if below, err := cl.Delete(ctx, "s"); err != nil || below != 77 {
		t.Fatalf("%d %v", below, err)
	}
}

// Why: an answer that is not one (another frame kind, another op, a node's error) is an error
// naming it, never a listing or a floor read as empty or 0.
func TestAStreamsOrFloorAnswerThatIsNotOneIsAnError(t *testing.T) {
	for _, answer := range []struct {
		kind byte
		body string
	}{{kindBatches, ""}, {kindControlResp, `{"op":"committed"}`}, {kindError, "refused"}, {kindControlResp, `{"op":"deleted"}`}} {
		addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { return answer.kind, []byte(answer.body), true })
		cl, err := Connect([]string{addr}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		if names, err := cl.Streams(context.Background(), ""); err == nil {
			t.Errorf("%d %q: listed %v", answer.kind, answer.body, names)
		}
		if f, err := cl.DeletedBelow(context.Background(), "s"); err == nil {
			t.Errorf("%d %q: floor %d", answer.kind, answer.body, f)
		}
		if b, err := cl.Delete(context.Background(), "s"); err == nil {
			t.Errorf("%d %q: deleted below %d", answer.kind, answer.body, b)
		}
		cl.Close()
	}
	// no node there: never sent, so not an unknown outcome
	cl, _ := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	defer cl.Close()
	if _, err := cl.Delete(context.Background(), "s"); err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("%v", err)
	}
}

// Why: a node that could not be dialled was sent nothing, so a delete goes on to the next node,
// as the Rust SDK's does (MeshClient::once): one node applies it, and none is left out for
// a node that is down; with no node there at all it is never sent, so not unknown.
func TestADeleteWhoseNodeCannotBeDialledGoesToTheNext(t *testing.T) {
	var deletes atomic.Int32
	live, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
		if strings.Contains(string(body), `"op":"delete"`) {
			deletes.Add(1)
		}
		return kindControlResp, []byte(`{"op":"deleted","epoch":9}`), true
	})
	dead := "tcp://127.0.0.1:1"
	cl, err := Connect([]string{dead, live}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s := "s0"
	for i := 0; cl.preferred(s) != 0; i++ {
		s = "s" + string(rune('a'+i))
	}
	if below, err := cl.Delete(context.Background(), s); err != nil || below != 9 || deletes.Load() != 1 {
		t.Fatalf("%d %v, %d deletes", below, err, deletes.Load())
	}
}
