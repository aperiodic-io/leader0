package leader0

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Missed is what a position is past and its reader did not have (Rust's cursor::Missed; rules
// missed and jumped of crates/models/src/chunked_read.rs): per writer log a floor, below which
// any event may be one missed, and the events at or above it, by their sequences. A consumer
// that starts at the position takes every other event before it, within the dedup window, for
// one delivered. Keep it beside a Cursor you keep yourself (Consumer.Missed, SetMissed).
type Missed map[Log]MissedLog

// MissedLog is what a reader missed of one writer log: Seqs in order, none below Floor.
type MissedLog struct {
	Floor uint64
	Seqs  []uint64
}

// missedMax is the most events a position says of one writer log by their sequences: past it the
// floor rises over the lowest, and one below it that was had may be read twice (Rust's MISSED_MAX).
const missedMax = 8

// add is that everything of l below floor, and the events seqs, may be missed, with what m says
// already. A new list, as another Missed may share the one it had.
func (m Missed) add(l Log, floor uint64, seqs ...uint64) {
	of := m[l]
	floor = max(floor, of.Floor)
	all := slices.Concat(of.Seqs, seqs)
	slices.Sort(all)
	all = slices.Compact(all)
	for len(all) > missedMax || len(all) > 0 && all[0] < floor {
		floor = max(floor, all[0]+1)
		all = all[1:]
	}
	m[l] = MissedLog{floor, all}
}

// says is whether the event of l at seq may be one missed.
func (m Missed) says(l Log, seq uint64) bool {
	of, ok := m[l]
	return ok && (seq < of.Floor || slices.Contains(of.Seqs, seq))
}

// join is what either says.
func (m Missed) join(o Missed) Missed {
	out := maps.Clone(m)
	if out == nil {
		out = Missed{}
	}
	for l, of := range o {
		out.add(l, of.Floor, of.Seqs...)
	}
	return out
}

// of is what m says before c, of the logs c names short of their end: a start at c reads back no
// other, and a join in any order keeps the same.
func (m Missed) of(c Cursor) Missed {
	out := Missed{}
	for l, of := range m {
		to := c[l]
		if to == folded {
			continue
		}
		at, _ := slices.BinarySearch(of.Seqs, to)
		if floor := min(of.Floor, to); floor > 0 || at > 0 {
			out[l] = MissedLog{floor, slices.Clone(of.Seqs[:at])}
		}
	}
	return out
}

// wireMissed is Missed as JSON: [[writer, epoch, floor, [seq, ...]], ...], in the logs' order.
type wireMissed []wireMissedLog

type wireMissedLog struct {
	log Log
	of  MissedLog
}

func (e wireMissedLog) MarshalJSON() ([]byte, error) {
	seqs := e.of.Seqs
	if seqs == nil {
		seqs = []uint64{} // (Rust wants [], not null)
	}
	return json.Marshal([]any{e.log.Writer, e.log.Epoch, e.of.Floor, seqs})
}

func (e *wireMissedLog) UnmarshalJSON(b []byte) error {
	var a []json.RawMessage
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	if len(a) != 4 {
		return fmt.Errorf("leader0: bad missed entry %s", b)
	}
	return errors.Join(json.Unmarshal(a[0], &e.log.Writer), json.Unmarshal(a[1], &e.log.Epoch),
		json.Unmarshal(a[2], &e.of.Floor), json.Unmarshal(a[3], &e.of.Seqs))
}

func (m Missed) wire() wireMissed {
	w := wireMissed{}
	for l, of := range m {
		w = append(w, wireMissedLog{l, of})
	}
	slices.SortFunc(w, func(a, b wireMissedLog) int {
		if a.log.Writer != b.log.Writer {
			return strings.Compare(a.log.Writer, b.log.Writer)
		}
		if a.log.Epoch < b.log.Epoch {
			return -1
		}
		return 1
	})
	return w
}

func missedFromWire(w wireMissed) Missed {
	m := Missed{}
	for _, e := range w {
		m.add(e.log, e.of.Floor, e.of.Seqs...)
	}
	return m
}
