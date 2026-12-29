package leader0

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
)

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
