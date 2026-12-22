//! Durable Streams' idempotent producers and expiry on an owned stream,
//! modelled before the code (`crates/durable/src/lib.rs`).
//!
//! A Durable Streams stream is an owned stream whose owner a gateway holds. A producer names
//! each batch `(Producer-Id, Producer-Epoch, Producer-Seq)`, which is Leader0's batch identity
//! `(writer, epoch, first_seq)`. The gateway decides each request from the table it holds of
//! what the log says (`Producers::decide`): a lower epoch is fenced (403), a batch the log
//! holds is a duplicate (204) if its bytes are the same and a conflict (409) if not, the next
//! one is appended (200), and one past it is a gap (409). Any gateway may serve the stream: a
//! takeover fences the gateway that held it, whose next append is refused. A stream whose TTL
//! has passed since its last write is deleted (`Ds::expired`), by any gateway, which also
//! puts out every owner (their next append is refused).
//!
//! The invariants:
//! - `NoDuplicate`: the log holds each batch identity at most once.
//! - `AckedStored`: a batch answered 200 or 204 since the last delete is in the log with the
//!   bytes it was sent with (a retry with other bytes is never told it is stored: the
//!   batch-identity rule; nor one the delete took).
//! - `Dense`: a producer's batches are in the log in epoch order, each epoch's from 0 with no
//!   gap (a zombie of an older epoch appends nothing once a newer one has).
//! - `NoLiveDelete`: a stream is deleted only once its TTL has passed since its last write
//!   (whichever gateway wrote it) and its last read through the deleting gateway, in real
//!   time: never because one gateway's clock runs ahead of the writing gateway's, nor
//!   because that gateway loaded the stream again and forgot the reads. (Reads through
//!   another gateway do not count: the limitation noted in `Ds::expired`.)
//! - `FreshTail`: a read marked up to date (`Stream-Up-To-Date`) holds every write
//!   acknowledged before the read began, through whichever gateway.
//!
//! Its rules, a switch each (each off must fail):
//! - `rescan`: a gateway that takes the stream over builds its table from the whole log
//!   (`load`); off, it starts with an empty table, as a gateway that kept its table in memory
//!   only would after a restart.
//! - `redecide`: an append refused because another gateway took over takes the stream over
//!   again and decides again from the new table (`store`); off, it appends the same request at
//!   once after the takeover.
//! - `stamp_in_batch`: a batch's identity is stored in the same owner append as its events
//!   (`store`'s first, control, event); off, it goes in an append of its own after them, and a
//!   gateway that crashes between the two leaves events no table knows.
//! - `compare_bytes`: a duplicate's bytes are compared with the stored batch's (a hash of
//!   them, `Producer::hashes`); off, any request of a stored identity is a duplicate.
//! - `in_order`: an older epoch is fenced (403) and a seq past the next is a gap (409, and a
//!   new epoch starts at 0: 400); off, any batch not stored is appended.
//! - `fresh_answers`: an answer that appends nothing (a duplicate, a refusal) is made from
//!   the log as it is, taken over again for it (`store`'s `fresh`); off, from the table the
//!   gateway holds, which another gateway's appends or a delete may have left behind.
//! - `fenced_delete`: a gateway that takes an expired stream over and reads it again (`ready`)
//!   deletes it as that owner (`Control::DeleteOwned`), refused once another gateway took the
//!   stream over since; off, its delete names no owner (`Control::Delete`), and a write
//!   another gateway was acknowledged between the two steps is deleted with the stream.
//! - `own_clock`: a gateway judges the TTL by its own clock alone, against when it last saw
//!   the log's end stand still (`Ds::expired` against `Ds::idle_since`, which `load` starts
//!   and `Ds::touch` sets at each append and read); off, as the code before it did, it
//!   compares its clock with the writing gateway's stamp (`written`, from `at_ms`) or its
//!   own last touch, and a gateway whose clock runs ahead deletes a stream the writer's
//!   clock says is within its TTL: `MC_durable_skewed_clock`.
//! - `timer_at_load`: a load that carries no timer across starts it at load time (`load`'s
//!   `idle_since`), so a load never shortens a stream's life; off, at the log's last stamp,
//!   and a gateway that restarted (or let the stream's state go) forgets the reads that kept
//!   it alive and deletes it: `MC_durable_load_forgets_reads`.
//! - `same_end`: a reload carries the timer across only where the name is the same
//!   incarnation and the log's end has not moved (`ready`'s `(owner.len(), Config::id)`
//!   check); off, it always carries it, and another gateway's appends, or a stream created
//!   again, are judged by the timer of what this gateway saw before:
//!   `MC_durable_carried_timer`.
//! - `prove_tail`: a read marks its answer up to date only if this gateway's owner is proven to
//!   have held the stream since the read began (`proven`: its claim, or a look at the nodes);
//!   off, from the log's length as the gateway last knew it, which another gateway's takeover
//!   left behind: `MC_durable_cached_tail`. (One that lost the stream takes it over again and
//!   reads: here, an `expire` and another read.)
//! - `look_after`: the look began after the read did (`Held::looked`, which one read leaves for
//!   the others); off, any look that said this owner holds the stream will do, and a takeover
//!   between it and the read is missed: `MC_durable_old_look`.

use crate::checker::{Case, CheckResult, Model, check_safety};

const GATEWAYS: usize = 2;
/// Producer epochs, sequence numbers and byte strings the producer sends with.
const EPOCHS: u8 = 2;
const SEQS: u8 = 3;
const BYTES: u8 = 2;
/// Log entries at most, and real clock ticks (the bound).
const MAX_LOG: usize = 3;
const MAX_CLOCK: u8 = 4;
/// A stream unwritten for this many ticks has expired.
const TTL: u8 = 2;

/// A batch: (epoch, seq, bytes).
type Batch = (u8, u8, u8);

/// One log entry: a batch's events with its identity (`Stamped`), its events alone
/// (`Bare`, the stamp to follow when `stamp_in_batch` is off), or the stamp alone.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Entry {
    Stamped(Batch),
    Bare(Batch),
    Stamp(Batch),
}

/// A read that read, and has yet to look at the nodes and answer, with no lock held: this
/// gateway appends and takes the stream over meanwhile, as others do.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Reading {
    /// The log's generation and length when it began: every entry was acknowledged.
    began: (u8, u8),
    /// The same as the gateway knew them: what it answers with.
    knows: (u8, u8),
    /// The owner it read as holds the stream still.
    holds: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
struct Gateway {
    /// It has loaded the stream (`Ds` is held).
    loaded: bool,
    /// It holds the stream's owner, and no takeover or delete since.
    holds: bool,
    /// The table it holds: the batches it knows stored, in order.
    table: Vec<Batch>,
    /// When the stream was last written, as the log says (the writer's clock stamp).
    written: u8,
    /// The log's length as this gateway last saw it: two writes at one clock tick share a
    /// `written` stamp, so the length is what says the end moved.
    log_len: u8,
    /// The log's generation as this gateway last saw it (incremented at each delete, so a
    /// delete and a re-create to the same length is seen as the end moved).
    generation: u8,
    /// When this gateway last saw the log's end stand still, by its own clock
    /// (`Ds::idle_since`: started at `load`, set by `Ds::touch` at each append and read, read
    /// by `Ds::expired`); with `own_clock` off, the code before's `touched` (0 at a load).
    idle_since: u8,
    /// A stamp it has yet to append (with `stamp_in_batch` off).
    pending: Option<Batch>,
    /// It took the stream over, read it again, found it expired, and has yet to delete it.
    expiring: bool,
    /// A read under way (with `tails`).
    reading: Option<Reading>,
    /// A look said its owner holds the stream (kept with `look_after` off).
    looked: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct State {
    log: Vec<Entry>,
    /// When the log was last written, as stamped by the writing gateway's clock (the `at_ms`
    /// in the log's `Control::Batch`).
    written: u8,
    /// When the log was last written, in real time (for `NoLiveDelete`).
    written_real: u8,
    /// Real time (ticks); a gateway's own clock is `clock + skew[g]`.
    clock: u8,
    /// Each gateway's clock offset from real time, fixed at init (the `skew` dimension:
    /// gateway clocks may run ahead of one another, as wall clocks do across hosts).
    skew: [u8; GATEWAYS],
    /// The log's generation, incremented at each delete (a delete and a re-create make
    /// another incarnation of the name, as `Config::id` does in the code).
    generation: u8,
    /// When the stream was last read through each gateway, in real time, since the last
    /// delete (for `NoLiveDelete`).
    read_real: [Option<u8>; GATEWAYS],
    gw: [Gateway; GATEWAYS],
    /// Batches answered 200 or 204 since the last delete.
    acked: Vec<Batch>,
    /// A delete before the TTL passed (`NoLiveDelete`).
    live_deleted: bool,
    /// A read was marked up to date without a write acknowledged before it began
    /// (`FreshTail`).
    stale_tail: bool,
}

struct Durable {
    rescan: bool,
    redecide: bool,
    stamp_in_batch: bool,
    compare_bytes: bool,
    in_order: bool,
    fresh_answers: bool,
    fenced_delete: bool,
    own_clock: bool,
    timer_at_load: bool,
    same_end: bool,
    prove_tail: bool,
    look_after: bool,
    /// Whether to explore a read's beginning and its answer as two steps, which other
    /// gateways' come between (`FreshTail`).
    tails: bool,
    /// Whether to explore skewed gateway clocks (the `skew` dimension).
    skewed: bool,
}

/// Acknowledges `batch` (200 or 204): the batches acknowledged, in order, once each.
fn ack(acked: &mut Vec<Batch>, batch: Batch) {
    if let Err(at) = acked.binary_search(&batch) {
        acked.insert(at, batch);
    }
}

/// What a gateway decides (`Producers::decide`).
#[derive(Debug, PartialEq)]
enum Decision {
    Append,
    Duplicate,
    Conflict,
    /// 403, 409 gap, 400: nothing is stored or acknowledged.
    Refuse,
}

/// Gateway `g`'s own clock: real time plus its skew.
fn gw_clock(st: &State, g: usize) -> u8 {
    st.clock.saturating_add(st.skew[g])
}

impl Durable {
    /// The table the stamps of `log` name (`load`).
    fn table(log: &[Entry]) -> Vec<Batch> {
        (log.iter())
            .filter_map(|e| match *e {
                Entry::Stamped(b) | Entry::Stamp(b) => Some(b),
                Entry::Bare(_) => None,
            })
            .collect()
    }

    /// `Producers::decide`: the Durable Streams table, with the batch-identity rule.
    fn decide(&self, table: &[Batch], (e, s, b): Batch) -> Decision {
        let now = table.iter().map(|t| t.0).max();
        if self.in_order && now.is_some_and(|now| e < now) {
            return Decision::Refuse;
        }
        // (a producer's newer epoch has nothing stored: its next is 0)
        let next = table.iter().filter(|t| t.0 == e).count() as u8;
        if s < next {
            let same = table.contains(&(e, s, b));
            return match same || !self.compare_bytes {
                true => Decision::Duplicate,
                false => Decision::Conflict,
            };
        }
        match s == next || !self.in_order {
            true => Decision::Append,
            false => Decision::Refuse,
        }
    }

    /// Whether gateway `g` judges the stream expired (`Ds::expired`), by the rule `own_clock`.
    fn judges_expired(&self, st: &State, g: usize) -> bool {
        let now = gw_clock(st, g);
        let gw = &st.gw[g];
        match self.own_clock {
            // (rule `own_clock`: this gateway's own clock against when it last saw the log's
            // end stand still; never compared with another gateway's stamp)
            true => now.saturating_sub(gw.idle_since) >= TTL,
            // (off: this gateway's clock against the writing gateway's stamp or its own last
            // touch, the code before's `written.max(touched)`)
            false => now.saturating_sub(gw.written.max(gw.idle_since)) >= TTL,
        }
    }

    /// Gateway `g` takes the stream over and loads it (`load`): every other is fenced.
    fn take_over(&self, st: &mut State, g: usize) {
        for x in st.gw.iter_mut() {
            x.holds = false;
            if let Some(r) = &mut x.reading {
                r.holds = false;
            }
        }
        let (table, written) = match self.rescan {
            true => (Self::table(&st.log), st.written),
            false => (vec![], 0),
        };
        let now = gw_clock(st, g);
        let log_len = st.log.len() as u8;
        let gw = &mut st.gw[g];
        gw.looked = false;
        // (rule `same_end`: a reload that finds the name the same incarnation and the log's
        // end where this gateway last saw it carries `idle_since` across, as `ready` carries
        // it across its reload of the same `Config::id` and `owner.len()`; the code before,
        // `own_clock` off, carried its `touched` across that reload whatever it found)
        let same = gw.generation == st.generation && gw.log_len == log_len;
        let carry = gw.loaded && (same || !self.same_end || !self.own_clock);
        let idle_since = match () {
            _ if carry => gw.idle_since,
            // (the code before: a load's `touched` of 0)
            _ if !self.own_clock => 0,
            // (rule `timer_at_load`: any other load starts it at load time, `load`'s
            // `idle_since`, so a load never shortens a stream's life; off, at the log's last
            // stamp, forgetting the reads)
            _ if self.timer_at_load => now,
            _ => written,
        };
        (
            gw.loaded,
            gw.holds,
            gw.table,
            gw.written,
            gw.log_len,
            gw.generation,
            gw.idle_since,
        ) = (
            true,
            true,
            table,
            written,
            log_len,
            st.generation,
            idle_since,
        );
    }

    fn append(&self, st: &mut State, g: usize, batch: Batch) {
        let now = gw_clock(st, g);
        (st.written, st.written_real) = (now, st.clock);
        let log_len = st.log.len() as u8 + 1;
        let gw = &mut st.gw[g];
        (
            gw.written,
            gw.log_len,
            gw.generation,
            gw.idle_since,
            gw.pending,
        ) = (now, log_len, st.generation, now, None);
        gw.table.push(batch);
        if self.stamp_in_batch {
            st.log.push(Entry::Stamped(batch));
            ack(&mut st.acked, batch);
        } else {
            st.log.push(Entry::Bare(batch));
            st.gw[g].pending = Some(batch);
        }
    }

    /// A request of `batch` at gateway `g` (`post` and `store`), when the log has room.
    fn request(&self, st: &State, g: usize, batch: Batch, out: &mut Vec<State>) {
        let mut st = st.clone();
        let fresh = !st.gw[g].loaded;
        if fresh {
            self.take_over(&mut st, g);
        }
        let mut d = self.decide(&st.gw[g].table, batch);
        if d != Decision::Append && self.fresh_answers && !fresh {
            self.take_over(&mut st, g);
            d = self.decide(&st.gw[g].table, batch);
        }
        if d == Decision::Append && !st.gw[g].holds {
            // refused by the nodes: another gateway took over, or a delete put it out
            self.take_over(&mut st, g);
            if self.redecide {
                d = self.decide(&st.gw[g].table, batch);
            }
        }
        match d {
            Decision::Append => self.append(&mut st, g, batch),
            Decision::Duplicate => ack(&mut st.acked, batch),
            Decision::Conflict | Decision::Refuse => {}
        }
        out.push(st);
    }

    /// A read of the stream gateway `g` holds and judges not expired (`found`'s, under the
    /// shared lock): `read_from` touches it (`Ds::touch`). (One it judges expired, or holds
    /// not, is `ready`'s: `expire`, then a read.)
    fn read(&self, st: &State, g: usize, out: &mut Vec<State>) {
        if !st.gw[g].loaded || st.gw[g].reading.is_some() || self.judges_expired(st, g) {
            return;
        }
        let mut st = st.clone();
        st.gw[g].idle_since = gw_clock(&st, g);
        st.read_real[g] = Some(st.clock);
        if self.tails {
            let gw = &mut st.gw[g];
            gw.reading = Some(Reading {
                began: (st.generation, st.log.len() as u8),
                knows: (gw.generation, gw.log_len),
                holds: gw.holds,
            });
        }
        out.push(st);
    }

    /// Gateway `g` answers the read it began (`read_from`): up to date if the nodes say it
    /// holds the stream still (`prove_tail`), with the log as it knows it.
    fn answer(&self, st: &State, g: usize, read: &Reading, out: &mut Vec<State>) {
        let mut st = st.clone();
        let gw = &mut st.gw[g];
        gw.reading = None;
        gw.looked |= !self.look_after && read.holds;
        let marked = read.holds || gw.looked || !self.prove_tail;
        // (of the generation the read began in, or a later one: a delete that came since
        // leaves nothing of the old one to miss)
        st.stale_tail |= marked && read.knows < read.began;
        out.push(st);
    }

    /// Gateway `g` looks at whether the stream expired (`ready`): it takes the stream over and
    /// reads when it was last written; expired, it goes on to delete it (`delete`).
    fn expire(&self, st: &State, g: usize, out: &mut Vec<State>) {
        let mut st = st.clone();
        self.take_over(&mut st, g);
        st.gw[g].expiring = self.judges_expired(&st, g);
        out.push(st);
    }

    /// Gateway `g` deletes the stream it found expired: as its owner (`fenced_delete`),
    /// refused if another gateway took the stream over since.
    fn delete(&self, st: &State, g: usize, out: &mut Vec<State>) {
        let mut st = st.clone();
        st.gw[g].expiring = false;
        if self.fenced_delete && !st.gw[g].holds {
            out.push(st);
            return;
        }
        // (`NoLiveDelete`: in real time, the TTL has not passed since the last write, or the
        // last read through this gateway)
        let read = st.read_real[g].is_some_and(|r| st.clock - r < TTL);
        st.live_deleted |= st.clock - st.written_real < TTL || read;
        st.log.clear();
        st.acked.clear();
        st.read_real = [None; GATEWAYS];
        st.generation = st.generation.wrapping_add(1);
        for x in st.gw.iter_mut() {
            x.holds = false;
            if let Some(r) = &mut x.reading {
                r.holds = false;
            }
        }
        // (the deleting gateway loads the stream again: empty)
        self.take_over(&mut st, g);
        out.push(st);
    }
}

impl Model for Durable {
    type State = State;

    fn init(&self) -> Vec<State> {
        // (the `skew` dimension: a gateway's clock may run ahead of real time, as wall clocks
        // across hosts do; the gateways are symmetric, so [0,1] stands for [1,0] too, and
        // [0,0] is the config without skew)
        let skews: Vec<[u8; GATEWAYS]> = match self.skewed {
            true => vec![[0, 1]],
            false => vec![[0, 0]],
        };
        skews
            .into_iter()
            .map(|skew| State {
                log: vec![],
                written: 0,
                written_real: 0,
                clock: 0,
                skew,
                generation: 0,
                read_real: [None; GATEWAYS],
                gw: Default::default(),
                acked: vec![],
                live_deleted: false,
                stale_tail: false,
            })
            .collect()
    }

    fn next(&self, st: &State, out: &mut Vec<State>) {
        if st.clock < MAX_CLOCK {
            let mut s = st.clone();
            s.clock += 1;
            out.push(s);
        }
        for g in 0..GATEWAYS {
            // a crash: the gateway forgets its table, its owner and a stamp it has yet to send
            if st.gw[g] != Gateway::default() {
                let mut s = st.clone();
                s.gw[g] = Gateway::default();
                out.push(s);
            }
            // the stamp that follows a batch's events
            if let Some(b) = st.gw[g].pending {
                let mut s = st.clone();
                s.gw[g].pending = None;
                if s.gw[g].holds {
                    s.log.push(Entry::Stamp(b));
                    s.gw[g].log_len = s.log.len() as u8;
                    ack(&mut s.acked, b);
                }
                out.push(s);
                continue;
            }
            if let Some(read) = &st.gw[g].reading {
                self.answer(st, g, read, out);
            }
            // (a gateway's expiry and its delete are one request's, under the stream's lock:
            // only other gateways, and a crash, come between them)
            if st.gw[g].expiring {
                self.delete(st, g, out);
                continue;
            }
            if !st.log.is_empty() {
                self.expire(st, g, out);
                self.read(st, g, out);
            }
            if st.log.len() >= MAX_LOG {
                continue;
            }
            // (what a read misses does not depend on what a batch holds: `tails` sends one kind)
            let (epochs, bytes) = match self.tails {
                true => (1, 1),
                false => (EPOCHS, BYTES),
            };
            for e in 0..epochs {
                for s in 0..SEQS {
                    for b in 0..bytes {
                        self.request(st, g, (e, s, b), out);
                    }
                }
            }
        }
    }

    fn check_inv(&self, st: &State, _has_next: bool) -> Result<(), &'static str> {
        if st.live_deleted {
            return Err("NoLiveDelete");
        }
        if st.stale_tail {
            return Err("FreshTail");
        }
        // the batches' events in the log, in order
        let events: Vec<Batch> = (st.log.iter())
            .filter_map(|e| match *e {
                Entry::Stamped(b) | Entry::Bare(b) => Some(b),
                Entry::Stamp(_) => None,
            })
            .collect();
        for (i, a) in events.iter().enumerate() {
            if events[..i].iter().any(|b| (b.0, b.1) == (a.0, a.1)) {
                return Err("NoDuplicate");
            }
        }
        if st.acked.iter().any(|b| !events.contains(b)) {
            return Err("AckedStored");
        }
        let mut at: Option<(u8, u8)> = None;
        for &(e, s, _) in &events {
            let ok = match at {
                None => s == 0,
                Some((le, ls)) => (e == le && s == ls + 1) || (e > le && s == 0),
            };
            if !ok {
                return Err("Dense");
            }
            at = Some((e, s));
        }
        Ok(())
    }
}

/// Every rule on, no clock skew.
const BASE: Durable = Durable {
    rescan: true,
    redecide: true,
    stamp_in_batch: true,
    compare_bytes: true,
    in_order: true,
    fresh_answers: true,
    fenced_delete: true,
    own_clock: true,
    timer_at_load: true,
    same_end: true,
    prove_tail: true,
    look_after: true,
    tails: false,
    skewed: false,
};

/// Every rule on, with skewed gateway clocks: the fixed config must hold.
const FIXED_SKEWED: Durable = Durable {
    skewed: true,
    ..BASE
};

fn run(m: Durable) -> CheckResult {
    check_safety(&m)
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "DurableProducers",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("durable/MC_durable", None, || run(BASE)),
        case("durable/MC_durable_own_clock_skewed", None, || {
            run(FIXED_SKEWED)
        }),
        case("durable/MC_durable_no_rescan", Some("NoDuplicate"), || {
            run(Durable {
                rescan: false,
                ..BASE
            })
        }),
        case(
            "durable/MC_durable_no_redecide",
            Some("NoDuplicate"),
            || {
                run(Durable {
                    redecide: false,
                    ..BASE
                })
            },
        ),
        case(
            "durable/MC_durable_stamp_apart",
            Some("NoDuplicate"),
            || {
                run(Durable {
                    stamp_in_batch: false,
                    ..BASE
                })
            },
        ),
        case("durable/MC_durable_any_bytes", Some("AckedStored"), || {
            run(Durable {
                compare_bytes: false,
                ..BASE
            })
        }),
        case("durable/MC_durable_out_of_order", Some("Dense"), || {
            run(Durable {
                in_order: false,
                ..BASE
            })
        }),
        case(
            "durable/MC_durable_cached_answers",
            Some("AckedStored"),
            || {
                run(Durable {
                    fresh_answers: false,
                    ..BASE
                })
            },
        ),
        case(
            "durable/MC_durable_unfenced_delete",
            Some("NoLiveDelete"),
            || {
                run(Durable {
                    fenced_delete: false,
                    ..BASE
                })
            },
        ),
        // (with `own_clock` off, as the code before it, a gateway whose clock runs
        // ahead of the writing gateway's compares the two and deletes a stream within its
        // TTL; the fixed config holds with the skew, `MC_durable_own_clock_skewed`)
        case(
            "durable/MC_durable_skewed_clock",
            Some("NoLiveDelete"),
            || {
                run(Durable {
                    own_clock: false,
                    skewed: true,
                    ..BASE
                })
            },
        ),
        // (a load that starts the timer at the log's last stamp forgets the reads that
        // kept the stream alive; the `crash` action, then `expire`, is a gateway's restart)
        case(
            "durable/MC_durable_load_forgets_reads",
            Some("NoLiveDelete"),
            || {
                run(Durable {
                    timer_at_load: false,
                    ..BASE
                })
            },
        ),
        // (a reload that carries the timer across though the end moved: another gateway's
        // append, or the name created again, judged by the timer of what came before)
        case(
            "durable/MC_durable_carried_timer",
            Some("NoLiveDelete"),
            || {
                run(Durable {
                    same_end: false,
                    ..BASE
                })
            },
        ),
        case("durable/MC_durable_tails", None, || {
            run(Durable {
                tails: true,
                ..BASE
            })
        }),
        // (the code before: a gateway another one took the stream over from answers a read
        // from its old tail and says it is up to date)
        case("durable/MC_durable_cached_tail", Some("FreshTail"), || {
            run(Durable {
                tails: true,
                prove_tail: false,
                ..BASE
            })
        }),
        case("durable/MC_durable_old_look", Some("FreshTail"), || {
            run(Durable {
                tails: true,
                look_after: false,
                ..BASE
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        // (each with the states it explored: a change to a step or an invariant that leaves
        // the verdicts as they were still moves these)
        let got: Vec<_> = (cases().iter())
            .map(|c| (c.name, c.expect, (c.run)()))
            .map(|(n, e, r)| (n, e == r.violated, r.violated, r.distinct))
            .collect();
        let want = [
            ("durable/MC_durable", true, None, 3946648),
            ("durable/MC_durable_own_clock_skewed", true, None, 6831585),
            (
                "durable/MC_durable_no_rescan",
                true,
                Some("NoDuplicate"),
                322,
            ),
            (
                "durable/MC_durable_no_redecide",
                true,
                Some("NoDuplicate"),
                1871,
            ),
            (
                "durable/MC_durable_stamp_apart",
                true,
                Some("NoDuplicate"),
                211,
            ),
            (
                "durable/MC_durable_any_bytes",
                true,
                Some("AckedStored"),
                265,
            ),
            ("durable/MC_durable_out_of_order", true, Some("Dense"), 99),
            (
                "durable/MC_durable_cached_answers",
                true,
                Some("AckedStored"),
                148085,
            ),
            (
                "durable/MC_durable_unfenced_delete",
                true,
                Some("NoLiveDelete"),
                61083,
            ),
            (
                "durable/MC_durable_skewed_clock",
                true,
                Some("NoLiveDelete"),
                7399,
            ),
            (
                "durable/MC_durable_load_forgets_reads",
                true,
                Some("NoLiveDelete"),
                119850,
            ),
            (
                "durable/MC_durable_carried_timer",
                true,
                Some("NoLiveDelete"),
                66739,
            ),
            ("durable/MC_durable_tails", true, None, 781102),
            (
                "durable/MC_durable_cached_tail",
                true,
                Some("FreshTail"),
                1124,
            ),
            (
                "durable/MC_durable_old_look",
                true,
                Some("FreshTail"),
                10314,
            ),
        ];
        assert_eq!(got, want);
    }

    /// Why: `Dense` is what the rule `in_order` keeps, and only one config breaks it: each
    /// way a log can leave a producer's order is refused on its own.
    #[test]
    fn dense_refuses_a_gap_and_a_new_epoch_not_at_zero() {
        let inv = |log: &[Batch]| {
            let st = State {
                log: log.iter().map(|&b| Entry::Stamped(b)).collect(),
                written: 0,
                written_real: 0,
                clock: 0,
                skew: [0; GATEWAYS],
                generation: 0,
                read_real: [None; GATEWAYS],
                gw: Default::default(),
                acked: vec![],
                live_deleted: false,
                stale_tail: false,
            };
            BASE.check_inv(&st, true)
        };
        assert_eq!(inv(&[(0, 0, 0), (0, 1, 0), (1, 0, 1)]), Ok(()));
        assert_eq!(inv(&[(0, 1, 0)]), Err("Dense"));
        assert_eq!(inv(&[(0, 0, 0), (0, 2, 0)]), Err("Dense"));
        assert_eq!(inv(&[(0, 0, 0), (1, 1, 0)]), Err("Dense"));
        assert_eq!(inv(&[(1, 0, 0), (0, 1, 0)]), Err("Dense"));
        assert_eq!(inv(&[(0, 0, 0), (0, 0, 1)]), Err("NoDuplicate"));
    }

    /// The table of `decide`, case by case (the code's is `durable::props`' reference).
    #[test]
    fn a_gateway_decides_as_the_protocol_s_table_says() {
        let m = BASE;
        assert_eq!(m.decide(&[], (1, 0, 0)), Decision::Append);
        assert_eq!(m.decide(&[], (0, 1, 0)), Decision::Refuse);
        let t = [(0, 0, 0), (0, 1, 1), (1, 0, 0)];
        assert_eq!(m.decide(&t, (0, 2, 0)), Decision::Refuse);
        assert_eq!(m.decide(&t, (0, 0, 0)), Decision::Refuse);
        assert_eq!(m.decide(&t, (1, 0, 0)), Decision::Duplicate);
        assert_eq!(m.decide(&t, (1, 0, 1)), Decision::Conflict);
        assert_eq!(m.decide(&t, (1, 1, 0)), Decision::Append);
        assert_eq!(m.decide(&t, (1, 2, 0)), Decision::Refuse);
        assert_eq!(m.decide(&t, (2, 0, 1)), Decision::Append);
        assert_eq!(m.decide(&t, (2, 1, 1)), Decision::Refuse);
        let any = Durable {
            compare_bytes: false,
            ..BASE
        };
        assert_eq!(any.decide(&t, (1, 0, 1)), Decision::Duplicate);
        let unordered = Durable {
            in_order: false,
            ..BASE
        };
        assert_eq!(unordered.decide(&t, (0, 2, 0)), Decision::Append);
        assert_eq!(unordered.decide(&t, (1, 2, 0)), Decision::Append);
        let log = [
            Entry::Bare((0, 0, 0)),
            Entry::Stamp((0, 0, 0)),
            Entry::Stamped((0, 1, 0)),
        ];
        assert_eq!(Durable::table(&log), vec![(0, 0, 0), (0, 1, 0)]);
    }

    /// Why: with the rule `own_clock` on, a gateway whose clock runs ahead of the writing
    /// gateway's does not delete a stream within its TTL, and a fresh load starts the
    /// idle timer at load time, not at 0, so it never shortens a stream's life. With
    /// the rule off, the skewed clock deletes a live stream.
    #[test]
    fn own_clock_judges_the_ttl_by_this_gateways_clock_alone() {
        let rule_off = Durable {
            own_clock: false,
            skewed: true,
            ..BASE
        };

        // (G1 wrote at its clock 0; G2's clock runs one tick ahead, so its clock is 2
        // at real time 1. With the rule off, G2 compares its clock 2 with the writer's stamp
        // 0 and judges the stream expired; the delete at real time 1 is a live delete, the
        // TTL of 2 having not passed since the write)
        let st = State {
            log: vec![Entry::Stamped((0, 0, 0))],
            written: 0,
            written_real: 0,
            clock: 1,
            skew: [0, 1],
            generation: 0,
            read_real: [None; GATEWAYS],
            gw: Default::default(),
            acked: vec![(0, 0, 0)],
            live_deleted: false,
            stale_tail: false,
        };
        let mut out = vec![];
        rule_off.expire(&st, 1, &mut out);
        assert!(
            out.iter().any(|s| s.gw[1].expiring),
            "rule off: G2 should judge the stream expired (its clock 2 vs the writer's stamp 0)"
        );
        let expired = out.last().unwrap().clone();
        let mut out = vec![];
        rule_off.delete(&expired, 1, &mut out);
        assert!(
            out.iter().any(|s| s.live_deleted),
            "rule off: the delete should be a live delete (real time 1, TTL 2)"
        );

        // (with the rule on, the same state: G2's idle timer starts at its load, its own
        // clock 2, and 2-2 < TTL: not expired)
        let mut out = vec![];
        FIXED_SKEWED.expire(&st, 1, &mut out);
        assert!(
            out.iter().all(|s| !s.gw[1].expiring),
            "rule on: G2 should not judge the stream expired (its idle timer just started)"
        );

        // (a fresh load with the rule off starts the idle timer at 0; with the rule on,
        // at load time, so the load never shortens the stream's life)
        let st = State {
            log: vec![Entry::Stamped((0, 0, 0))],
            written: 0,
            written_real: 0,
            clock: 2,
            skew: [0, 0],
            generation: 0,
            read_real: [None; GATEWAYS],
            gw: Default::default(),
            acked: vec![(0, 0, 0)],
            live_deleted: false,
            stale_tail: false,
        };
        let mut out = vec![];
        rule_off.expire(&st, 0, &mut out);
        let off = out.last().unwrap();
        assert_eq!(off.gw[0].idle_since, 0, "rule off: load should start at 0");

        let mut out = vec![];
        FIXED_SKEWED.expire(&st, 0, &mut out);
        let on = out.last().unwrap();
        assert_eq!(
            on.gw[0].idle_since, 2,
            "rule on: load should start at load time (clock 2)"
        );
        assert!(
            !on.gw[0].expiring,
            "rule on: the fresh load should not expire the stream"
        );
    }

    /// Why: reads through a gateway keep the stream alive, and a gateway that restarts
    /// (the `crash` action, then a load) must not forget them. Written at 0, read through G1
    /// at 1, G1 restarts and loads at 2: with `timer_at_load` off it starts its timer at the
    /// log's stamp 0, judges the stream expired and deletes it a tick after the read; on, it
    /// starts it at the load, and the stream lives on.
    #[test]
    fn a_load_never_forgets_the_reads_that_kept_a_stream_alive() {
        let written = State {
            log: vec![Entry::Stamped((0, 0, 0))],
            written: 0,
            written_real: 0,
            clock: 0,
            skew: [0; GATEWAYS],
            generation: 0,
            read_real: [None; GATEWAYS],
            gw: Default::default(),
            acked: vec![(0, 0, 0)],
            live_deleted: false,
            stale_tail: false,
        };
        let restarted = |m: &Durable| {
            let mut st = written.clone();
            m.take_over(&mut st, 0);
            st.clock = 1;
            let mut out = vec![];
            m.read(&st, 0, &mut out);
            let mut st = out.pop().expect("a read");
            assert_eq!(st.read_real[0], Some(1));
            (st.clock, st.gw[0]) = (2, Gateway::default());
            let mut out = vec![];
            m.expire(&st, 0, &mut out);
            out.pop().expect("a look")
        };
        let off = Durable {
            timer_at_load: false,
            ..BASE
        };
        let st = restarted(&off);
        assert!(st.gw[0].expiring, "rule off: the load forgets the read");
        let mut out = vec![];
        off.delete(&st, 0, &mut out);
        assert!(out.iter().all(|s| s.live_deleted), "a tick after the read");
        let st = restarted(&BASE);
        assert_eq!(
            st.gw[0].idle_since, 2,
            "rule on: the timer starts at the load"
        );
        assert!(!st.gw[0].expiring);
    }

    /// Why: `NoLiveDelete` is judged in real time since the last write. A delete a tick after
    /// a write at 2 is live; one two ticks after it is not.
    #[test]
    fn a_delete_within_the_ttl_of_the_last_write_is_live() {
        let at = |clock| {
            let mut st = State {
                log: vec![Entry::Stamped((0, 0, 0))],
                written: 2,
                written_real: 2,
                clock,
                skew: [0; GATEWAYS],
                generation: 0,
                read_real: [None; GATEWAYS],
                gw: Default::default(),
                acked: vec![(0, 0, 0)],
                live_deleted: false,
                stale_tail: false,
            };
            BASE.take_over(&mut st, 0);
            let mut out = vec![];
            BASE.delete(&st, 0, &mut out);
            out.pop().expect("a delete").live_deleted
        };
        assert!(at(3), "a tick after the write");
        assert!(!at(4), "the TTL passed");
    }
}
