package leader0

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

// Why: a fork (Rust's owned::fork) reads as the stream's first
// `at` events, times and bytes alike, then its fork event naming the stream and `at`, then the
// fork's own events. A fork cut short (its stream holds a prefix of the copy and no fork event)
// goes on from where it got to when asked again, and one asked again once it finished finds its
// stream whole and takes nothing over. A fork at another point, past the stream's end, of a
// plain stream or to one, is refused before anything is taken over.
func TestAForkReadsAsTheStreamsFirstEventsAndACutShortForkGoesOn(t *testing.T) {
	c := startAny(t)
	ctx := context.Background()
	cl := connect(t, c)
	events := func(from, n int) []OwnedEvent {
		var es []OwnedEvent
		for i := from; i < from+n; i++ {
			es = append(es, OwnedEvent{uint64(100 + i), []byte(fmt.Sprint("e", i))})
		}
		return es
	}
	a, err := cl.Own(ctx, "acme/a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Append(ctx, events(0, 5)); err != nil {
		t.Fatal(err)
	}
	// cut short: B holds A's first two events and no fork event
	cut, err := cl.Own(ctx, "acme/b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cut.Append(ctx, events(0, 2)); err != nil {
		t.Fatal(err)
	}
	b, err := cl.Fork(ctx, "acme/a", 3, "acme/b")
	// (live: a node whose build serves no fork refuses it by name, and there is nothing to test)
	if err != nil && strings.Contains(err.Error(), "a fork is not in this build") {
		t.Skip("this node serves no forks")
	}
	if err != nil || b == nil || b.Len() != 4 || b.Epoch() <= cut.Epoch() {
		t.Fatalf("the fork: %+v %v", b, err)
	}
	if _, err := b.Append(ctx, []OwnedEvent{{200, []byte("mine")}}); err != nil {
		t.Fatal(err)
	}
	if again, err := cl.Fork(ctx, "acme/a", 3, "acme/b"); err != nil || again != nil {
		t.Fatalf("asked again once whole: %+v %v", again, err)
	}
	want := []string{"e0", "e1", "e2", `{"at":3,"from":"acme/a","type":"fork"}`, "mine"}
	// (a reader reads as far as the owner told the nodes it is acknowledged, a tell an append
	// sends in the background: Told waits for it)
	if err := b.Told(ctx); err != nil {
		t.Fatal(err)
	}
	got := drain(t, ctx, cl.ConsumerAt("acme/b", Cursor{}), 1<<20)
	if !slices.Equal(payloads(got), want) {
		t.Fatalf("read %q", payloads(got))
	}
	for i := range 3 {
		if got[i].Seq != uint64(i) || got[i].EventTimeUs != uint64(100+i) {
			t.Fatalf("event %d: seq %d time %d", i, got[i].Seq, got[i].EventTimeUs)
		}
	}
	p := cl.Producer("acme/plain", "w")
	p.Send(1, nil, []byte("x"))
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for _, r := range []struct {
		from     string
		at       uint64
		to, kind string
		len      uint64
	}{
		{"acme/a", 2, "acme/b", ForkConflict, 0},
		{"acme/a", 9, "acme/c", ForkBeyondEnd, 5},
		{"acme/plain", 1, "acme/d", ForkNotOwned, 0},
		{"acme/a", 1, "acme/plain", ForkExists, 0},
	} {
		var f *ForkRefused
		if _, err := cl.Fork(ctx, r.from, r.at, r.to); !errors.As(err, &f) || f.Kind != r.kind || f.Len != r.len {
			t.Fatalf("fork %s at %d to %s: %v", r.from, r.at, r.to, err)
		}
	}
}

// Why: a node built to serve forks refuses one by a code of its own, which the caller tells
// apart as a *ForkRefused; the node the tests run here serves none, so the decoding is checked
// without one.
func TestAForkRefusalIsReadByItsCode(t *testing.T) {
	for _, code := range []string{ForkNotOwned, ForkBeyondEnd, ForkConflict, ForkExists} {
		var f *ForkRefused
		err := ownerResp{Is: "refused", Code: code, At: 7}.refusal()
		if !errors.As(err, &f) || f.Kind != code || f.Len != 7 {
			t.Fatalf("%s read as %v", code, err)
		}
	}
}

// Why: a fork one SDK cut short another goes on with only if both write its fork event alike
// (Rust's owned::fork_event, serde_json's bytes), whatever the stream's name holds.
func TestAForkEventIsTheRustSDKsBytes(t *testing.T) {
	var g struct {
		ForkEvents []struct {
			From  string `json:"from"`
			At    uint64 `json:"at"`
			Event string `json:"event"`
		} `json:"fork_events"`
	}
	b, err := os.ReadFile("../fixtures/fork.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	if len(g.ForkEvents) == 0 {
		t.Fatal("no fork events in the fixture")
	}
	for _, f := range g.ForkEvents {
		if got := hex.EncodeToString(forkEvent(f.From, f.At)); got != f.Event {
			t.Fatalf("%q: %s, Rust's %s", f.From, got, f.Event)
		}
	}
}
