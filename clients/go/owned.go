package leader0

// Owned streams: one owner per stream gives its events dense sequence numbers, and an owner
// that takes over fences the one it supersedes, which stops at its next batch.
//
// The owner runs on a node (leader0's complexity audit S5): an Owner asks one node of the
// cluster for each operation (frame kind 19, Kind::Owner), and that node runs the owned
// protocol with the stream's nodes for it (the model is
// crates/models/src/owner_rpc.rs). The node holds the owner under its claim's epoch: one that
// restarted, or another node, holds none, and answers reclaim: the caller takes over again
// (Own), which fences the old claim. As the Rust SDK's owner (clients/rust/src/owned.rs).

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ownerWriter is the writer of an owned stream's logs (proto's OWNER): one log an owner epoch.
const ownerWriter = "__owner"

// kindOwner is an owned stream's request to the node that runs its owner, and its answer: a
// JSON head after its length (uint32, little endian), then raw bytes (proto's encode_owner).
const kindOwner = 19

// A Refused's kinds (proto's Refused).
const (
	RefusedFenced    = "fenced"    // an owner of Epoch took over
	RefusedDeleted   = "deleted"   // the stream is deleted below Epoch
	RefusedMalformed = "malformed" // not a log of the owner's
)

// Refused is the nodes' refusal of an owner, at a majority: errors.As finds it in Takeover's
// and Append's errors.
type Refused struct {
	Kind  string
	Epoch uint64
}

func (r *Refused) Error() string {
	switch r.Kind {
	case RefusedFenced:
		return fmt.Sprintf("leader0: fenced: an owner of epoch %d took over", r.Epoch)
	case RefusedDeleted:
		return fmt.Sprintf("leader0: the stream is deleted below epoch %d", r.Epoch)
	}
	return "leader0: not a log of the owner's"
}

// OwnerAnswer is the node's answer that is neither a refusal at a majority nor a fork's:
// Code "reclaim" (the node holds no owner of the claim: take over again), "seq_mismatch" (the
// owner's next sequence number is At), "unknown" (the outcome is not known: take over again,
// and read).
type OwnerAnswer struct {
	Code string
	At   uint64
	Why  string
}

func (a *OwnerAnswer) Error() string { return "leader0: " + a.Code + ": " + a.Why }

// OwnedEvent is an event an owner appends: its time in µs and its payload.
type OwnedEvent struct {
	TimeUs  uint64
	Payload []byte
}

// Owner is a stream's owner, at one epoch, on the node that runs it. Not for concurrent use.
type Owner struct {
	cl     *Client
	node   int
	stream string
	epoch  uint64
	len    uint64
	ckpt   *uint64
	// an append's outcome is unknown: the owner takes no other until it takes over again
	poisoned bool
}

// ownerResp is proto's OwnerResp.
type ownerResp struct {
	Is    string `json:"is"`
	Epoch uint64 `json:"epoch"`
	Len   uint64 `json:"len"`
	// (claimed: a number; control: a number and its state, controlAnswer)
	Ckpt  json.RawMessage `json:"ckpt"`
	Seq   uint64          `json:"seq"`
	Owns  bool            `json:"owns"`
	Whole bool            `json:"whole"`
	Code  string          `json:"code"`
	At    uint64          `json:"at"`
	Why   string          `json:"why"`
	raw   json.RawMessage
}

// encodeOwner is proto's encode_owner: head's JSON after its length, then tail.
func encodeOwner(head any, tail []byte) []byte {
	j, _ := json.Marshal(head)
	b := binary.LittleEndian.AppendUint32(nil, uint32(len(j)))
	return append(append(b, j...), tail...)
}

// decodeOwner is proto's decode_owner: the head and the tail, refused if cut short.
func decodeOwner(b []byte) (ownerResp, []byte, error) {
	var r ownerResp
	if len(b) < 4 {
		return r, nil, errors.New("leader0: an owner's frame cut short")
	}
	n := uint64(binary.LittleEndian.Uint32(b))
	if 4+n > uint64(len(b)) {
		return r, nil, errors.New("leader0: an owner's frame cut short")
	}
	if err := json.Unmarshal(b[4:4+n], &r); err != nil {
		return r, nil, err
	}
	r.raw = b[4 : 4+n]
	return r, b[4+n:], nil
}

// refusals are a fork's owner answer codes, each read as a *ForkRefused (its code, and the
// answer's at).
var refusals = map[string]func(code string, at uint64) error{
	ForkNotOwned:  forkRefused,
	ForkBeyondEnd: forkRefused,
	ForkConflict:  forkRefused,
	ForkExists:    forkRefused,
}

func forkRefused(code string, at uint64) error { return &ForkRefused{Kind: code, Len: at} }

// refusal is r's refusal as an error (nil: none): a *Refused for a node's refusal at a
// majority, the error a build's own code says (`refusals`), an *OwnerAnswer for any other.
func (r ownerResp) refusal() error {
	if r.Is != "refused" {
		return nil
	}
	switch r.Code {
	case RefusedFenced, RefusedDeleted:
		return fmt.Errorf("leader0: %s: %w", r.Why, &Refused{Kind: r.Code, Epoch: r.At})
	case RefusedMalformed:
		return fmt.Errorf("leader0: %s: %w", r.Why, &Refused{Kind: r.Code})
	}
	if f := refusals[r.Code]; f != nil {
		return fmt.Errorf("leader0: %s: %w", r.Why, f(r.Code, r.At))
	}
	return &OwnerAnswer{Code: r.Code, At: r.At, Why: r.Why}
}

// owner sends node req (with tail) and reads its answer: its head and tail, or its refusal.
func (cl *Client) owner(ctx context.Context, node int, req any, tail []byte) (ownerResp, []byte, error) {
	body := encodeOwner(req, tail)
	f, err := cl.call(ctx, node, kindOwner, body)
	// (its node down: the next that takes the dial holds no owner of the claim, and says
	// whether a newer claim fenced it, or to claim again; nothing is stored)
	for i := 1; i < len(cl.addrs) && errors.As(err, new(NotSent)); i++ {
		f, err = cl.call(ctx, (node+i)%len(cl.addrs), kindOwner, body)
	}
	if err != nil {
		return ownerResp{}, nil, err
	}
	if f.kind != kindOwner {
		return ownerResp{}, nil, fmt.Errorf("leader0: unexpected frame kind %d: %s", f.kind, f.body)
	}
	r, t, err := decodeOwner(f.body)
	if err == nil {
		err = r.refusal()
	}
	return r, t, err
}

// ownerOnce sends req to the first node from the one that answered the client last (Client.first)
// that takes the dial (one that cannot be dialled was sent nothing), and reads its answer, with the
// node: one that answers is the next request's first.
func (cl *Client) ownerOnce(ctx context.Context, stream string, req any) (int, ownerResp, error) {
	start, n := cl.first(), len(cl.addrs)
	var err error
	for i := range n {
		node := (start + i) % n
		var r ownerResp
		r, _, err = cl.owner(ctx, node, req, nil)
		if err == nil {
			cl.answeredBy(node)
		}
		if !errors.As(err, new(NotSent)) {
			return node, r, err
		}
	}
	return 0, ownerResp{}, err
}

// Own takes stream over at a new epoch, the wall clock in nanoseconds (Rust's Client::own).
// A claim no node answered (its node gone mid-claim) is claimed again, newer: a newer claim
// fences whatever the lost one did (crates/models/src/owner_rpc.rs, Claim). A claim refused
// Fenced (a node refuses a claim at or below its fence) is claimed again once, past the fence:
// an owner whose clock ran ahead fenced the nodes past what this clock reads, or one claimed at
// about the same moment, and the later claim takes the stream over as any takeover does (the
// OwnedClockAhead model, crates/models/src/owned.rs, rule past_fence). A second refusal is the
// answer, and so is one naming a fence below the claim (a node does not say it).
func (cl *Client) Own(ctx context.Context, stream string) (*Owner, error) {
	fenced := false
	epoch := epochNow()
	var err error
	for tries := len(cl.addrs); ; {
		o, e := cl.Takeover(ctx, stream, epoch)
		err = lastOf(err, e)
		var r *Refused
		switch {
		case err == nil || ctx.Err() != nil || errors.As(err, new(*OwnerAnswer)):
			return o, err
		case errors.As(err, &r):
			if fenced || r.Kind != RefusedFenced || r.Epoch < epoch {
				return o, err
			}
			fenced = true
			epoch = nextEpoch(epochNow(), 0, r.Epoch)
		default:
			if tries--; tries < 1 {
				return o, err
			}
			epoch = nextEpoch(epochNow(), epoch, 0)
		}
	}
}

// Takeover takes stream over at epoch, above every owner before it, on the node that runs it:
// a majority of the stream's nodes must promise, and hold the owner's log before it returns.
// Refused (a *Refused of kind fenced) if a majority promised a newer owner, of kind deleted if
// the stream is deleted below epoch; a door's refusal of the request is said as it is.
func (cl *Client) Takeover(ctx context.Context, stream string, epoch uint64) (*Owner, error) {
	req := map[string]any{"op": "claim", "stream": stream, "epoch": epoch}
	node, r, err := cl.ownerOnce(ctx, stream, req)
	if err != nil {
		return nil, err
	}
	if r.Is != "claimed" {
		return nil, fmt.Errorf("leader0: unexpected %s answer", r.Is)
	}
	o := &Owner{cl: cl, node: node, stream: stream, epoch: epoch, len: r.Len}
	if len(r.Ckpt) > 0 {
		if err := json.Unmarshal(r.Ckpt, &o.ckpt); err != nil {
			return nil, fmt.Errorf("leader0: a claim's checkpoint: %w", err)
		}
	}
	return o, nil
}

func (o *Owner) Epoch() uint64 { return o.epoch }

// Len is the sequence number the next event takes: every one below it is acknowledged.
func (o *Owner) Len() uint64 { return o.len }

// Append appends events at the next sequence numbers: the first of them, once a majority of
// the stream's nodes hold the log through it. A refused append (a *Refused: a newer owner, a
// delete) stores nothing a reader will read. One no node could be dialled for was sent nothing,
// and the owner takes another (rule R8). Any other failure (the node lost, an outcome it does not
// know) is an outcome not known (ErrOutcomeUnknown, as every append of the owner after it), which
// leaves the owner to take over again (a new Owner), and read.
func (o *Owner) Append(ctx context.Context, events []OwnedEvent) (uint64, error) {
	return o.append(ctx, events, false)
}

// ControlEvent is an owned stream's control event (leader0's the design notes, "Control
// events"; Rust's owned::ControlEvent): an event whose payload is JSON with a "type". Type
// "checkpoint": State, the owner's state; "handoff": the owner of epoch FromEpoch hands the
// stream to To, with Note (advisory: it fences no one); "fork": a fork of From at At.
type ControlEvent struct {
	Type      string
	State     json.RawMessage
	FromEpoch uint64
	To, Note  string
	From      string
	At        uint64
}

// ParseControlEvent is the control event payload is, or false: another event.
func ParseControlEvent(payload []byte) (ControlEvent, bool) {
	var v map[string]json.RawMessage
	if json.Unmarshal(payload, &v) != nil {
		return ControlEvent{}, false
	}
	var e ControlEvent
	// (a JSON null unmarshals into a scalar and leaves its zero value: it is no value)
	field := func(k string, to any) bool {
		raw, ok := v[k]
		return ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) && json.Unmarshal(raw, to) == nil
	}
	if !field("type", &e.Type) {
		return ControlEvent{}, false
	}
	var ok bool
	switch e.Type {
	case "checkpoint":
		e.State, ok = v["state"]
	case "handoff":
		ok = field("from", &e.FromEpoch) && field("to", &e.To) && field("note", &e.Note)
	case "fork":
		ok = field("from", &e.From) && field("at", &e.At)
	}
	return e, ok
}

// Checkpoint appends a checkpoint of state (JSON) at time timeUs, as Append does: once
// acknowledged it is the stream's latest, which a takeover is handed (ReadCheckpoint), and
// retention keeps the stream from it. Its sequence number.
func (o *Owner) Checkpoint(ctx context.Context, timeUs uint64, state json.RawMessage) (uint64, error) {
	p, err := json.Marshal(map[string]any{"type": "checkpoint", "state": state})
	if err != nil {
		return 0, err
	}
	return o.append(ctx, []OwnedEvent{{timeUs, p}}, true)
}

// Handoff appends a handoff from this owner to to, with note, at time timeUs, as Append does:
// advisory, it fences no one; the next owner reads it (LastHandoff) while it is the stream's
// last event. Its sequence number.
func (o *Owner) Handoff(ctx context.Context, timeUs uint64, to, note string) (uint64, error) {
	p, _ := json.Marshal(map[string]any{"type": "handoff", "from": o.epoch, "to": to, "note": note})
	return o.append(ctx, []OwnedEvent{{timeUs, p}}, false)
}

// CheckpointSeq is the stream's latest checkpoint the owner knows, and whether there is one.
func (o *Owner) CheckpointSeq() (uint64, bool) {
	if o.ckpt == nil {
		return 0, false
	}
	return *o.ckpt, true
}

// controlAnswer is proto's OwnerResp::Control: the latest checkpoint (its number and state)
// and the last event if a handoff (its number, from, to, note).
type controlAnswer struct {
	Ckpt    *[2]json.RawMessage `json:"ckpt"`
	Handoff *[4]json.RawMessage `json:"handoff"`
}

func (o *Owner) control(ctx context.Context) (controlAnswer, error) {
	var c controlAnswer
	req := map[string]any{"op": "control", "stream": o.stream, "epoch": o.epoch}
	r, _, err := o.cl.owner(ctx, o.node, req, nil)
	if err == nil {
		err = json.Unmarshal(r.raw, &c)
	}
	return c, err
}

// ReadCheckpoint is the stream's latest checkpoint the owner knows, read (ok false: none).
func (o *Owner) ReadCheckpoint(ctx context.Context) (seq uint64, state json.RawMessage, ok bool, err error) {
	c, err := o.control(ctx)
	if err != nil || c.Ckpt == nil {
		return 0, nil, false, err
	}
	if err := json.Unmarshal(c.Ckpt[0], &seq); err != nil {
		return 0, nil, false, err
	}
	return seq, c.Ckpt[1], true, nil
}

// LastHandoff is the stream's last event if it is a handoff and retention left it (ok false:
// none). A handoff followed by any event is no longer the last word.
func (o *Owner) LastHandoff(ctx context.Context) (seq uint64, h ControlEvent, ok bool, err error) {
	c, err := o.control(ctx)
	if err != nil || c.Handoff == nil {
		return 0, ControlEvent{}, false, err
	}
	h.Type = "handoff"
	for i, to := range []any{&seq, &h.FromEpoch, &h.To, &h.Note} {
		if err := json.Unmarshal(c.Handoff[i], to); err != nil {
			return 0, ControlEvent{}, false, err
		}
	}
	return seq, h, true, nil
}

func (o *Owner) append(ctx context.Context, events []OwnedEvent, ckpt bool) (uint64, error) {
	if o.poisoned {
		return 0, fmt.Errorf("%w: an earlier append's outcome is unknown: take over again", ErrOutcomeUnknown)
	}
	ps := make([]pending, len(events))
	for i, e := range events {
		ps[i] = pending{time: e.TimeUs, payload: e.Payload}
	}
	b, err := encodeBatch(logID{o.stream, ownerWriter, o.epoch}, o.len, ps, Uncompressed)
	if err != nil {
		return 0, err
	}
	// (the number it expects: a batch sent again after a lost answer is stored there or not
	// at all, leader0's crates/models/src/owner_rpc.rs rule expect_seq)
	req := map[string]any{"op": "append", "stream": o.stream, "epoch": o.epoch, "expect": o.len, "ckpt": ckpt}
	o.poisoned = true
	r, _, err := o.cl.owner(ctx, o.node, req, b)
	var answer *OwnerAnswer
	switch {
	case errors.As(err, &answer) && answer.Code != "unknown", errors.As(err, new(*Refused)),
		errors.As(err, new(NotSent)): // (Client.owner's last: one that took the dial ends it there)
		// (refused, the claim over, or no node dialled: nothing stored)
		o.poisoned = false
		return 0, err
	case err != nil:
		// (taken and not answered, or answered unknown: Rust's Error::outcome_unknown)
		return 0, fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
	case r.Is != "stored":
		return 0, fmt.Errorf("%w: unexpected %s answer", ErrOutcomeUnknown, r.Is)
	}
	o.len, o.poisoned = r.Seq+uint64(len(events)), false
	if ckpt {
		seq := r.Seq
		o.ckpt = &seq
	}
	return r.Seq, nil
}

// Read is the log's events from sequence number from, at most about maxBytes of them.
func (o *Owner) Read(ctx context.Context, from uint64, maxBytes uint32) ([]Event, error) {
	req := map[string]any{"op": "read", "stream": o.stream, "epoch": o.epoch, "from": from, "max_bytes": maxBytes}
	_, tail, err := o.cl.owner(ctx, o.node, req, nil)
	if err != nil || len(tail) == 0 {
		return nil, err
	}
	b, err := parseBatch(tail)
	if err != nil {
		return nil, err
	}
	return b.events, nil
}

// toldWait is the longest Told waits for the nodes to answer (the node waits it).
const toldWait = 500 * time.Millisecond

// Told tells every node what the owner knows acknowledged, and waits for them to answer: once
// it returns, a reader of each node that answered reads through the owner's last append. Best
// effort: it waits toldWait at most. Its error is ctx's (Rust's Owner::told).
func (o *Owner) Told(ctx context.Context) error {
	req := map[string]any{"op": "current", "stream": o.stream, "epoch": o.epoch, "told": true}
	_, _, _ = o.cl.owner(ctx, o.node, req, nil)
	return ctx.Err()
}
