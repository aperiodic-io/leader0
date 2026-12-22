package leader0

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"
)

// A ForkRefused's kinds (Rust's owned::ForkRefused; the gateway's 409 codes).
const (
	ForkNotOwned  = "not_owned"  // the stream forked is not owned
	ForkBeyondEnd = "beyond_end" // past the stream's end: it has Len events
	ForkConflict  = "conflict"   // the stream forked to is a fork of it at another point
	ForkExists    = "exists"     // the stream forked to is no fork of it
)

// ForkRefused is a fork refused before anything was taken over: errors.As finds it in Fork's
// error.
type ForkRefused struct {
	Kind string
	Len  uint64 // ForkBeyondEnd: how many events the stream forked has
}

func (r *ForkRefused) Error() string {
	if r.Kind == ForkBeyondEnd {
		return fmt.Sprintf("leader0: fork refused: %s (the stream has %d events)", r.Kind, r.Len)
	}
	return "leader0: fork refused: " + r.Kind
}

// forkEvent is the event a fork of from at at writes at at: serde_json's bytes of Rust's
// owned::fork_event (keys in order; in a string, only `"`, `\` and control characters escaped,
// \b \t \n \f \r short and the rest \u00xx), so that a fork one SDK cut short another goes on
// with.
func forkEvent(from string, at uint64) []byte {
	b := fmt.Appendf(nil, `{"at":%d,"from":"`, at)
	for _, r := range from {
		switch {
		case r == '"' || r == '\\':
			b = append(b, '\\', byte(r))
		case r < 0x20:
			if c := strings.IndexRune("\b\t\n\f\r", r); c >= 0 {
				b = append(b, '\\', "btnfr"[c])
			} else {
				b = fmt.Appendf(b, `\u%04x`, r)
			}
		default:
			b = utf8.AppendRune(b, r)
		}
	}
	return append(b, `","type":"fork"}`...)
}

// Fork forks owned stream from at sequence number at to owned stream to (Rust's Client::fork): a node copies from's first at
// events into to, times and bytes alike, then the fork event at at. It returns to's owner, at
// the wall clock's epoch, whose events go on at at+1; nil and no error if to already is this
// fork whole (a retry after it finished), whose owner keeps it. Asked again after a fork cut
// short, it goes on from where the copy got to. Refused (a *ForkRefused) before anything is
// taken over.
func (cl *Client) Fork(ctx context.Context, from string, at uint64, to string) (*Owner, error) {
	epoch := epochNow()
	req := map[string]any{"op": "fork", "from": from, "at": at, "to": to, "epoch": epoch}
	node, r, err := cl.ownerOnce(ctx, to, req)
	switch {
	case err != nil:
		return nil, err
	case r.Is != "forked":
		return nil, fmt.Errorf("leader0: unexpected %s answer", r.Is)
	case r.Whole:
		return nil, nil
	}
	return &Owner{cl: cl, node: node, stream: to, epoch: epoch, len: r.Len}, nil
}
