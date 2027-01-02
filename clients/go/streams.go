package leader0

// Streams by name: listed by prefix, and deleted (the Rust SDK's Client::streams, delete and
// deleted_below).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// streamsPage is how many names a listing asks for at once.
const streamsPage = 1000

// Streams is the names of the streams with prefix that hold something, in order. Not a
// snapshot: a stream created or deleted meanwhile may or may not be named.
func (cl *Client) Streams(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	after := ""
	for {
		body, _ := json.Marshal(struct {
			Op     string `json:"op"`
			Prefix string `json:"prefix"`
			After  string `json:"after"`
			Limit  uint32 `json:"limit"`
		}{"streams", prefix, after, streamsPage})
		r, err := cl.controlRaw(ctx, cl.first(), body)
		if err != nil {
			return nil, err
		}
		var page struct {
			Op    string   `json:"op"`
			Names []string `json:"names"`
			More  bool     `json:"more"`
		}
		if err := json.Unmarshal(r, &page); err != nil || page.Op != "streams" {
			return nil, fmt.Errorf("leader0: unexpected answer to streams: %.100s", r)
		}
		names = append(names, page.Names...)
		if !page.More || len(page.Names) == 0 {
			return names, nil
		}
		after = page.Names[len(page.Names)-1]
	}
}

// DeletedBelow is the epoch the stream is deleted below as its nodes have it (0: never deleted):
// above what it was before a delete whose outcome was unknown, that delete took effect.
func (cl *Client) DeletedBelow(ctx context.Context, stream string) (uint64, error) {
	return cl.floorAt(ctx, cl.first(), stream)
}

// Delete deletes the stream, every writer log of it on every node, for good: the epoch it is
// deleted below, which a writer of a new stream of the name needs (at or above it).
//
// Sent to one node at most, the first from the one that answered the client last that takes the
// dial: a delete applied
// again would also delete a writer that started in between. When it does not answer, the stream's floor is asked of another:
// risen since before the delete was sent, the delete took effect. Otherwise the outcome is
// unknown (ErrOutcomeUnknown): the node may still apply it, and DeletedBelow tells when it has.
func (cl *Client) Delete(ctx context.Context, stream string) (uint64, error) {
	node := cl.first()
	// (asked of the next node: the delete's own may be the one that fails it)
	before, berr := cl.floorAt(ctx, node+1, stream)
	body, _ := json.Marshal(control{Op: "delete", Stream: stream})
	// (a node that cannot be dialled was sent nothing: the next is, as the Rust SDK's
	// MeshClient::once; one sent it and not answering may have applied it, and no other is)
	var f frame
	var err error
	for i := range len(cl.addrs) {
		var ns NotSent
		if f, err = cl.call(ctx, (node+i)%len(cl.addrs), kindControl, body); !errors.As(err, &ns) {
			break
		}
	}
	if err != nil {
		var ns NotSent
		if berr == nil {
			if now, err := cl.floorAt(ctx, node+1, stream); err == nil && now > before {
				return now, nil
			}
		}
		if errors.As(err, &ns) {
			return 0, err
		}
		return 0, fmt.Errorf("%w: the delete of %s: %v; the stream was deleted below %d before: once DeletedBelow is above that, the delete took effect",
			ErrOutcomeUnknown, stream, err, before)
	}
	below, err := deletedEpoch(f)
	if err != nil {
		return 0, fmt.Errorf("%w: the delete of %s: %w", ErrOutcomeUnknown, stream, err)
	}
	return below, nil
}

// floorAt is DeletedBelow asked of node `start` first.
func (cl *Client) floorAt(ctx context.Context, start int, stream string) (uint64, error) {
	body, _ := json.Marshal(control{Op: "floor", Stream: stream})
	r, err := cl.controlRaw(ctx, start%len(cl.addrs), body)
	if err != nil {
		return 0, err
	}
	return deletedEpoch(frame{kindControlResp, r})
}

// deletedEpoch is the epoch a `deleted` answer names.
func deletedEpoch(f frame) (uint64, error) {
	var d struct {
		Op    string  `json:"op"`
		Epoch *uint64 `json:"epoch"`
	}
	if f.kind != kindControlResp || json.Unmarshal(f.body, &d) != nil || d.Op != "deleted" || d.Epoch == nil {
		return 0, fmt.Errorf("leader0: unexpected answer: %.100s", f.body)
	}
	return *d.Epoch, nil
}

// controlRaw is control's request already encoded, its answer's body unread: to the first node
// that answers, from `start` round-robin.
func (cl *Client) controlRaw(ctx context.Context, start int, body []byte) ([]byte, error) {
	n := len(cl.addrs)
	var err error
	for i := range n {
		f, e := cl.call(ctx, (start+i)%n, kindControl, body)
		if err = lastOf(err, e); err == nil {
			if f.kind != kindControlResp {
				err = fmt.Errorf("leader0: unexpected frame kind %d", f.kind)
				continue
			}
			return f.body, nil
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("leader0: no node answered: %w", err)
}
