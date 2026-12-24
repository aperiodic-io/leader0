package leader0

// Fuzz targets of every decoder of bytes from a node (go test runs their seeds, the golden
// corpus's batches and answers, as tests; `go test -fuzz=FuzzX` fuzzes one, as CI's go-client
// does for a few seconds each): refused or read within its bounds, never a panic.

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"regexp"
	"testing"
)

// corpusBytes is every hex string of the golden corpus's batch and wire files, as bytes.
func corpusBytes(f *testing.F) [][]byte {
	var out [][]byte
	hexes := regexp.MustCompile(`"((?:[0-9a-f]{2})+)"`)
	for _, name := range []string{"../fixtures/batch.json", "../fixtures/wire.json", "../fixtures/go_zstd.json"} {
		b, err := os.ReadFile(name)
		if err != nil {
			f.Fatal(err)
		}
		for _, m := range hexes.FindAllSubmatch(b, -1) {
			if raw, err := hex.DecodeString(string(m[1])); err == nil {
				out = append(out, raw)
			}
		}
	}
	return out
}

func FuzzParseBatch(f *testing.F) {
	for _, b := range corpusBytes(f) {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := parseBatch(b)
		if err != nil {
			return
		}
		// (a batch that reads holds no more events than it says, each numbered within it)
		if uint64(len(p.events)) > p.end-p.first || len(p.keys) != len(p.events) {
			t.Fatalf("%d events of %d..%d", len(p.events), p.first, p.end)
		}
		for _, e := range p.events {
			if e.Seq < p.first || e.Seq >= p.end {
				t.Fatalf("seq %d outside %d..%d", e.Seq, p.first, p.end)
			}
		}
	})
}

// A read's answer (Batches, TimedBatches) as a consumer takes it, and an AppendMany's acks.
func FuzzReadAnswer(f *testing.F) {
	for _, b := range corpusBytes(f) {
		f.Add(b, false)
		f.Add(b, true)
	}
	f.Fuzz(func(t *testing.T, b []byte, timed bool) {
		body, times := b, []uint64(nil)
		if timed {
			var err error
			if times, body, err = decodeTimedBatches(b); err != nil {
				return
			}
		}
		c := &Consumer{cursor: Cursor{}}
		_, _, _ = c.take(body, times)
		_, _ = decodeAcks(b, len(b)/10)
	})
}

// An owner's answer (Kind::Owner): its head and tail, refused if cut short.
func FuzzDecodeOwner(f *testing.F) {
	f.Add([]byte("\x10\x00\x00\x00{\"is\":\"events\"}"))
	f.Add([]byte("\x2e\x00\x00\x00{\"is\":\"refused\",\"code\":\"fenced\",\"at\":9,\"why\":\"x\"}"))
	f.Fuzz(func(t *testing.T, b []byte) {
		r, tail, err := decodeOwner(b)
		if err != nil {
			return
		}
		if len(tail) > len(b) {
			t.Fatal("a tail past the frame")
		}
		_ = r.refusal()
	})
}

// A control answer: what a client reads of it never panics.
func FuzzControlAnswer(f *testing.F) {
	for _, s := range []string{`{"op":"cursor","cursor":[["w",1,2]],"order":[[9,"w",1,2]],"generation":3}`,
		`{"op":"latest","entries":[[[107,49],[118,255]]],"order":[[1,"w",7,3]],"floor":9}`,
		`{"op":"ends","ends":[["w",1,0,5]],"newest":[["w",1]]}`, `{"op":"ends_of","of":2,"ends":[["w",1,0,5]],"fences":[["w",1]],"newest":[["w",1]]}`,
		`{"op":"nodes","nodes":[{"id":0,"domain":"a","addr":""}],"dedup":[1,2]}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		var r controlResp
		if json.Unmarshal(b, &r) != nil {
			return
		}
		_ = r.entries()
		_, _ = r.ends()
		_, _ = r.eachEnds()
		if r.Cursor != nil {
			_ = cursorFromWire(*r.Cursor)
		}
	})
}
