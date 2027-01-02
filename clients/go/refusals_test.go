package leader0

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// a producer of a client whose node answers nothing, with batches in flight whose outcomes the
// test gives (the Pipeline model in crates/models/src/client.rs)
func inFlight(t *testing.T, n int) (*Producer, []chan error) {
	cl, err := Connect([]string{"tcp://127.0.0.1:1"}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	cl.AppendDeadline = 10 * time.Minute
	t.Cleanup(func() { cl.Close() })
	p := cl.Producer("s", "w")
	p.flying = map[uint64]bool{}
	var chs []chan error
	for i := 0; i < n; i++ {
		ch := make(chan error, 1)
		chs = append(chs, ch)
		p.inFlight = append(p.inFlight, flight{ack: ch, batch: []byte{byte(i)}, epoch: p.log.Epoch})
	}
	return p, chs
}

var refusal = fmt.Errorf("%w (status 2)", ErrRefused)

// Why (oldest_first): a batch whose outcome is unknown at its append deadline may not be stored.
// Sent again behind the younger ones, a younger ack was told before its refusal left that ack
// past a gap no batch fills: acked, never read (MC_pipeline_refusals_any_order). It is sent
// again in its place, the oldest still, and no ack after it is told before it settles.
func TestAnUnknownOutcomeIsSentAgainInItsPlaceAndNoAckAfterItIsTold(t *testing.T) {
	p, _ := inFlight(t, 0)
	p.cl.links[0].addr, _ = frameServer(t, func(byte, []byte) (byte, []byte, bool) { return 0, nil, false })
	p.cl.AppendDeadline = 50 * time.Millisecond
	p.put(context.Background(), nil, []byte{0}, p.log.Epoch)
	younger := make(chan error, 1)
	younger <- nil
	p.inFlight = append(p.inFlight, flight{ack: younger, batch: []byte{1}, epoch: p.log.Epoch})
	if err := p.Reaped(<-p.Oldest()); !errors.Is(err, ErrStillInFlight) {
		t.Fatalf("%v; want the oldest still in flight", err)
	}
	if n, err := p.Reap(); n != 0 || err != nil {
		t.Fatalf("Reap = %d, %v; want 0, nil: nothing told past the unknown", n, err)
	}
	if len(p.inFlight) != 2 || p.inFlight[0].batch[0] != 0 || !p.inFlight[0].retried {
		t.Fatalf("%d in flight; want the oldest sent again in its place", len(p.inFlight))
	}
}

// Why: a node answers `Duplicate` for a batch it held already (one sent again after its answer was
// lost): it is stored, as durably as `Ok` says. Taken for anything else, the batch would be sent
// for ever, or told refused.
func TestADuplicateIsAStoredBatch(t *testing.T) {
	for _, before := range []bool{false, true} {
		tr := &tries{attempt: 2, unknown: before}
		done, err := tr.settle(frame{kind: kindAck, body: []byte{ackByID | 1, 2, 0, 0, 0, 0, 0, 0}}, nil)
		if !done || err != nil {
			t.Fatalf("settled %v, %v (an attempt before unknown: %v); want stored", done, err, before)
		}
	}
}

// Why (unsure): a refusal after an attempt whose outcome was unknown is no refusal of the batch:
// that attempt may be stored, and told refused, the batch's events sent again were a second copy
// (MC_pipeline_refused_after_unknown).
func TestARefusalAfterAnAttemptOfUnknownOutcomeIsTheOutcomeUnknown(t *testing.T) {
	var n atomic.Int32
	addr, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		if n.Add(1) == 1 {
			return kindAck, []byte{ackByID | 3, 1, 0, 0, 0, 0, 0, 0}, true // Unknown: 1 copy of 2
		}
		return kindAck, []byte{ackByID | 4, 0, 0, 0, 0, 0, 0, 0}, true // Rejected
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	err = cl.append(context.Background(), 0, []byte("batch"), 2)
	if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrRefused) {
		t.Fatalf("%v; want the outcome unknown, not refused", err)
	}
	n.Store(1)
	if err := cl.append(context.Background(), 0, []byte("batch"), 2); !errors.Is(err, ErrRefused) {
		t.Fatalf("%v; want refused: no attempt before it", err)
	}
}

// Why (R5): a node that could not be dialled was sent nothing. Were an append's outcome unknown for
// it, a refusal after it would be told so too, and the caller would not send again what is nowhere.
func TestANodeThatCannotBeDialledWasSentNothing(t *testing.T) {
	refuses, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		return kindAck, []byte{ackByID | 4, 0, 0, 0, 0, 0, 0, 0}, true
	})
	for _, leads := range []bool{false, true} {
		cl := deadlined(t, leads, "tcp://127.0.0.1:1", refuses)
		if err := cl.append(context.Background(), 0, []byte("batch"), 2); !errors.Is(err, ErrRefused) || errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("leads %v: %v; want refused", leads, err)
		}
	}
}

// deadlined is a client whose appends have 200 ms; leads: its nodes say whom they follow.
func deadlined(t *testing.T, leads bool, addrs ...string) *Client {
	cl, err := Connect(addrs, "tok")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	cl.RPCTimeout, cl.AppendDeadline = 50*time.Millisecond, 200*time.Millisecond
	if leads {
		cl.follow.heard(true)
	}
	return cl
}

// Why (R5): an append is told not sent at its deadline only if no node took it. A node that took it
// and did not answer may have stored it, though every attempt after that reached none: told not
// sent, its caller would store it twice.
func TestAnAppendIsNotSentAtItsDeadlineOnlyIfNoNodeTookIt(t *testing.T) {
	dead := "tcp://127.0.0.1:1"
	for _, leads := range []bool{false, true} {
		cl := deadlined(t, leads, dead, dead)
		if err := cl.append(context.Background(), 0, []byte("batch"), 2); !errors.As(err, new(NotSent)) || strings.Contains(err.Error(), "unknown") {
			t.Fatalf("leads %v, no node: %v; want not sent", leads, err)
		}
		took := make(chan struct{}, 100)
		mute, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { took <- struct{}{}; return 0, nil, false })
		cl = deadlined(t, leads, mute, dead)
		cl.AppendDeadline = 70 * time.Millisecond // (its last attempt is at the dead node)
		err := cl.append(context.Background(), 0, []byte("batch"), 2)
		if <-took; errors.As(err, new(NotSent)) || !strings.Contains(err.Error(), "unknown") {
			t.Fatalf("leads %v, a node took it: %v; want its outcome unknown", leads, err)
		}
	}
}

// Why (R5): the same where the batch waits for its home to be dialled. The dial that fails sent
// nothing: refused by the next node, the batch is refused. One not even dialled for by its deadline
// was not sent. And one that goes on alone and reaches no node may be stored by the attempt that is
// out at another still.
func TestABatchThatWaitedForItsHomesDialWasNotSentByIt(t *testing.T) {
	refuses, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) {
		return kindAck, []byte{ackByID | 4, 0, 0, 0, 0, 0, 0, 0}, true
	})
	dead := "tcp://127.0.0.1:1"
	cl, g := deadlined(t, true, dead, refuses), &gate{}
	cl.AppendDeadline = 10 * time.Second
	g.rest = 50 * time.Millisecond // (before it dials)
	one := sends(t, cl, g, 0, 0, 0)
	cl.follow.names.Store(0) // (no node leads by then: each goes on alone)
	if r := <-one; !errors.Is(r.err, ErrRefused) || errors.Is(r.err, ErrOutcomeUnknown) {
		t.Fatalf("%v; want refused", r.err)
	}

	cl, g = deadlined(t, true, dead, dead), &gate{}
	g.rest = time.Minute
	if r := <-sends(t, cl, g, 0, 0, 0); !errors.As(r.err, new(NotSent)) || !errors.Is(r.err, context.DeadlineExceeded) {
		t.Fatalf("%v; want not sent", r.err)
	}

	o := &outgoing{cl: cl, g: &gate{}, body: encodeAppend(1, mustBatch(t)), ch: make(chan error, 1), start: time.Now()}
	o.g.mu.Lock()
	o.flies(attempt{home: 1, node: 2})
	o.alone(nil)
	o.g.mu.Unlock()
	if err := <-o.ch; errors.As(err, new(NotSent)) || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("%v; want the outcome unknown", err)
	}
}

// Why (R5): a batch's deadline may pass as an attempt that went on alone dials its node. It is told not
// sent, so that attempt sends nothing once the node takes the dial; and once one was sent, the
// deadline says so, though its answer is not in yet.
func TestABatchToldNotSentIsNotSentByTheDialThatEndsAfter(t *testing.T) {
	var got atomic.Int32
	addr, _ := frameServer(t, func(byte, []byte) (byte, []byte, bool) { got.Add(1); return 0, nil, false })
	cl := deadlined(t, false, addr)
	for _, told := range []bool{true, false} {
		o := &outgoing{cl: cl, g: &gate{}, body: encodeAppend(1, mustBatch(t)), done: told}
		o.flies(attempt{alone: true})
		if err := o.unsettled(1, nil); !errors.As(err, new(NotSent)) {
			t.Fatalf("%v; want not sent: it dials still", err)
		}
		_, err := cl.appendOnce(context.Background(), 0, o.body, o.sends)
		if errors.As(err, new(NotSent)) != told || (got.Load() == 0) != told {
			t.Fatalf("told %v: %v, %d sent", told, err, got.Load())
		}
		if err := o.unsettled(1, nil); errors.As(err, new(NotSent)) != told {
			t.Fatalf("told %v: %v", told, err)
		}
	}
}

// Why (R5): a producer's batch that reached no node by its deadline is sent again, the oldest still.
// It is not told not sent then (its caller would send it too), and refused later it is refused: none
// of it is stored. One that a node took before is not, whatever its attempts since.
func TestABatchThatReachedNoNodeAndIsThenRefusedIsRefused(t *testing.T) {
	for _, took := range []bool{false, true} {
		p, chs := inFlight(t, 1)
		outcomes := []error{NotSent{errors.New("dial")}}
		if took {
			outcomes = []error{errors.New("no answer"), NotSent{errors.New("dial")}}
		}
		for _, err := range outcomes {
			chs[0] <- err
			if err := p.Reaped(<-chs[0]); !errors.Is(err, ErrStillInFlight) || errors.As(err, new(NotSent)) {
				t.Fatalf("took %v: %v; want still in flight", took, err)
			}
		}
		if err := p.Reaped(refusal); errors.Is(err, ErrRefused) == took || errors.Is(err, ErrOutcomeUnknown) != took {
			t.Fatalf("took %v: %v", took, err)
		}
	}
}

// Why (fails_younger): batches of the epoch younger than a refused one lie past its gap, stored
// or not: told acked, they would never be read (MC_pipeline_refused). They are told refused.
func TestPastARefusedBatchTheYoungerOfItsEpochAreToldRefused(t *testing.T) {
	p, chs := inFlight(t, 3)
	epoch := p.log.Epoch
	chs[0] <- refusal
	chs[1] <- nil
	chs[2] <- errors.New("leader0: append outcome unknown")
	for i := range chs {
		if err := p.Reaped(<-p.Oldest()); !errors.Is(err, ErrRefused) {
			t.Fatalf("batch %d: %v; want refused", i, err)
		}
	}
	if p.log.Epoch == epoch || p.nextSeq != 0 || len(p.inFlight) != 0 {
		t.Fatalf("epoch %d (was %d), next %d: want a new epoch from 0", p.log.Epoch, epoch, p.nextSeq)
	}
}

// Why (unsure): a batch sent again after its outcome was unknown, then refused, may be stored
// by an attempt before: told refused, its events sent again were a second copy
// (MC_pipeline_refused_after_unknown). It is told the outcome unknown, and past it its epoch may
// hold a gap: the producer goes on in a new epoch, and the younger of the old one are told the
// outcome unknown too.
func TestARefusedBatchSentAgainAndTheYoungerAreToldTheOutcomeUnknown(t *testing.T) {
	p, chs := inFlight(t, 2)
	epoch := p.log.Epoch
	p.inFlight[0].retried = true
	chs[0] <- refusal
	chs[1] <- nil
	for i := range chs {
		err := p.Reaped(<-p.Oldest())
		if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrRefused) {
			t.Fatalf("batch %d: %v; want the outcome unknown, not refused", i, err)
		}
	}
	if p.log.Epoch == epoch {
		t.Fatalf("epoch %d (was %d): want a new epoch", p.log.Epoch, epoch)
	}
}

// Why: a node that answers every append Unknown at once (its disk or memory reserve reached,
// an earlier change) was sent the batch again every 50 ms, by every batch in flight of every producer (a
// window of 128 each). Each round over the nodes waits longer than the one before, to a cap,
// with jitter: here 1 s holds a handful of rounds.
func TestAnAppendEveryNodeAnswersUnknownBacksOffBetweenRounds(t *testing.T) {
	var n atomic.Int32
	addr, _ := frameServer(t, func(kind byte, _ []byte) (byte, []byte, bool) {
		n.Add(1)
		return kindAck, []byte{ackByID | 3, 1, 0, 0, 0, 0, 0, 0}, true
	})
	cl, err := Connect([]string{addr}, "tok")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.AppendDeadline = time.Second
	if err := cl.append(context.Background(), 0, []byte("batch"), 2); err == nil {
		t.Fatal("acked")
	}
	if got := n.Load(); got < 3 || got > 10 {
		t.Fatalf("%d attempts in 1 s", got)
	}
}

// Why: the wait between rounds doubles from 25 ms to its cap of 1 s, drawn between half of it
// and all of it, never more.
func TestTheWaitBetweenRoundsDoublesToItsCapWithJitter(t *testing.T) {
	spread := false
	for round := 0; round < 12; round++ {
		d := min(25*time.Millisecond<<min(max(round-1, 0), 6), time.Second)
		first := backoff(round)
		for i := 0; i < 64; i++ {
			w := backoff(round)
			if w < d/2 || w > d {
				t.Fatalf("round %d: %v outside %v..%v", round, w, d/2, d)
			}
			spread = spread || w != first
		}
	}
	if !spread {
		t.Fatal("no jitter")
	}
}

// Why: outcomes that never settle by being sent again end the batch. A node of a peer protocol
// no release kept was sent nothing and says so to every attempt; a client closed sends nothing
// more. Sent again in place, each was sent again at every wait for good, its caller told to wait
// again at once. An old node ends the epoch as a refusal does (nothing stored), or as an outcome
// unknown after an attempt that was; a closed client's batch is of an outcome unknown.
func TestOutcomesThatNeverSettleEndTheBatch(t *testing.T) {
	for _, retried := range []bool{false, true} {
		p, chs := inFlight(t, 2)
		epoch := p.log.Epoch
		p.inFlight[0].retried = retried
		chs[0] <- fmt.Errorf("leader0: hello: %w", ErrOldProtocol)
		chs[1] <- nil
		err := p.Reaped(<-p.Oldest())
		if errors.Is(err, ErrStillInFlight) || errors.Is(err, ErrOutcomeUnknown) != retried {
			t.Fatalf("retried %v: %v", retried, err)
		}
		younger := p.Reaped(<-p.Oldest())
		if retried != errors.Is(younger, ErrOutcomeUnknown) || retried == errors.Is(younger, ErrRefused) {
			t.Fatalf("retried %v: the younger told %v", retried, younger)
		}
		if p.log.Epoch == epoch || len(p.inFlight) != 0 {
			t.Fatalf("retried %v: epoch %d (was %d), %d in flight", retried, p.log.Epoch, epoch, len(p.inFlight))
		}
	}
	p, chs := inFlight(t, 1)
	p.cl.Close()
	cause := errors.New("leader0: append outcome unknown after 3 attempts: context canceled")
	chs[0] <- cause
	if err := p.Reaped(<-p.Oldest()); !errors.Is(err, ErrOutcomeUnknown) || len(p.inFlight) != 0 {
		t.Fatalf("closed: %v, %d in flight", err, len(p.inFlight))
	}
}

// Why: what an attempt failed with is the caller's to look at (a node down, a TLS error): told
// still in flight, the cause stays in the chain.
func TestStillInFlightKeepsItsCause(t *testing.T) {
	p, chs := inFlight(t, 1)
	cause := errors.New("leader0: append outcome unknown after 3 attempts")
	chs[0] <- cause
	if err := p.Reaped(<-p.Oldest()); !errors.Is(err, ErrStillInFlight) || !errors.Is(err, cause) {
		t.Fatalf("%v", err)
	}
}

// Why (R5, R9; conformance C22): the gate's watch tells a batch past its deadline, and may do so
// before the attempt that goes on alone ends: it names what that one's attempts failed on too (a
// refused token), not only that nothing answered in time.
func TestABatchTheWatchTellsNamesWhyItsAttemptsFailed(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var hellos atomic.Int32
	go func() {
		for {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			nc.Read(make([]byte, 1)) // (the hello, not taken)
			hellos.Add(1)
			nc.Close()
		}
	}()
	cl, err := Connect([]string{"tcp://" + l.Addr().String()}, "not-the-token")
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	cl.AppendDeadline = time.Hour
	g, ch := &gate{}, make(chan error, 1)
	g.mu.Lock()
	g.send(cl, 0, 1, mustBatch(t), ch)
	g.mu.Unlock()
	// (the second begins once the first's end is noted)
	eventually(t, "not tried again", func() bool { return hellos.Load() >= 2 })
	g.mu.Lock()
	g.late(cl, time.Now().Add(2*time.Hour)) // (the watch, before the attempt's own deadline)
	g.mu.Unlock()
	if err := <-ch; !errors.As(err, new(NotSent)) || !strings.Contains(err.Error(), "a token the node does not take") {
		t.Fatalf("%v; want not sent, naming the refused token", err)
	}
}
