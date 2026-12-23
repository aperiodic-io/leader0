package leader0

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
)

// Why (ListChange rule asks_again, crates/models/src/lists.rs): a consumer keeps where a stream is
// for a while. Copies raised meanwhile, one "nothing more" of the nodes it kept, which was enough
// by them, ended a read that lacked a batch the new nodes had acknowledged.
func TestAReadIsNotCaughtUpByTheNodesItKept(t *testing.T) {
	var mu sync.Mutex
	var addrs []string
	raised := false
	batch := func(writer string) []byte {
		b, err := encodeBatch(logID{"s", writer, 1}, 0, []pending{{time: 1, key: nil, payload: []byte(writer)}}, Uncompressed)
		if err != nil {
			t.Fatal(err)
		}
		return append(binary.LittleEndian.AppendUint32(nil, uint32(len(b))), b...)
	}
	for i := range 3 {
		addr, _ := frameServer(t, func(_ byte, body []byte) (byte, []byte, bool) {
			mu.Lock()
			defer mu.Unlock()
			var c struct {
				Op     string `json:"op"`
				Cursor []any  `json:"cursor"`
			}
			_ = json.Unmarshal(body, &c)
			on := 1
			if raised {
				on = 3
			}
			switch {
			case c.Op == "nodes":
				var its []string
				for id, a := range addrs[:on] {
					its = append(its, fmt.Sprintf(`{"id":%d,"domain":"","addr":%q}`, id, a))
				}
				return kindControlResp, []byte(`{"op":"nodes","nodes":[` + strings.Join(its, ",") + `]}`), true
			case i == 0 && len(c.Cursor) == 0:
				return kindBatches, batch("a"), true
			case i == 1:
				return kindError, []byte("down"), true
			case i == 2 && len(c.Cursor) == 1:
				return kindBatches, batch("b"), true
			}
			return kindBatches, nil, true
		})
		mu.Lock()
		addrs = append(addrs, addr)
		mu.Unlock()
	}
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	r := cl.ConsumerAt("s", Cursor{})
	for _, want := range []string{"a", "b"} {
		evs, err := r.Poll(context.Background(), 1<<20)
		if err != nil || len(evs) != 1 || string(evs[0].Payload) != want {
			t.Fatalf("want %s: %+v, %v", want, evs, err)
		}
		mu.Lock()
		raised = true
		mu.Unlock()
	}
	if evs, err := r.Poll(context.Background(), 1<<20); err != nil || len(evs) != 0 {
		t.Fatalf("%+v, %v", evs, err)
	}
}
