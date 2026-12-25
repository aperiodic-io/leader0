package leader0

import (
	"context"
	"testing"
	"time"
)

// Why: a node cut off from its cluster, which its clients still reach, takes each append and
// answers nothing, or that it does not know, only after its timeout. Appends that begin at it
// must not each wait that out: the node that took one last takes the next.
func TestAppendsGoOnAtTheNodeThatTookTheLastOne(t *testing.T) {
	for _, answers := range []bool{false, true} {
		silent, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
			if answers {
				time.Sleep(150 * time.Millisecond)
			}
			return kindAck, []byte{3, 0, 0, 0, 0, 0, 0, 0, 0, 0}, answers // Unknown
		})
		acks, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
			return kindAck, []byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0}, true
		})
		cl, err := Connect([]string{silent, acks}, "tok")
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		cl.RPCTimeout = 300 * time.Millisecond
		for i := range 4 {
			from := time.Now()
			if err := cl.append(context.Background(), 0, []byte("batch"), 1); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(from); i > 0 && took > 100*time.Millisecond {
				t.Fatalf("answers %v, append %d: %v", answers, i, took)
			}
		}
	}
}
