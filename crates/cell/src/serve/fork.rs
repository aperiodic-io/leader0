//! `OwnerReq::Fork { from: A, at, to: B, epoch }` on a cell: A's first `at` events copied into B,
//! each at its number and time, then the fork event at `at`, as the old engine does it
//! (crates/node-agents/src/fork.rs; `resume_step`, crates/wire/src/fork.rs). The model is
//! crates/models/src/cell_fork.rs (`CellFork`); each check names the rule of it that it keeps.
//! A and B are read from the table (what is committed and applied), B claimed with `Op::Claim` and
//! written with `Op::Own`, each answered as this node applies it (`said_of`).
use super::*;
use leader0_wire::fork::{ForkRefused, fork_event, resume_step};

/// A's events' bytes an append of the copy takes at most (the old engine's `FORK_BATCH_BYTES`).
const BATCH: usize = 256 << 10;
/// What a look at B reads of it at once, and of A.
const LOOK: usize = 1 << 20;
/// What a read is told that saw something deleted (as a client's: `got`).
const DELETED: &str = "something was deleted while this was read: ask again";

/// What a fork waits for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    /// A read of B and A: `Start(c)`.
    Look,
    /// Its claim of B: `Claimed(c)`.
    Claim,
    /// An append of so many events, of so many bytes: `Copy(c)`.
    Copy(u64, u64),
    /// The fork event: `Finish(c)`.
    Finish,
}

/// A fork this node runs.
pub struct Fork {
    to: To,
    from: String,
    at: u64,
    into: String,
    epoch: u64,
    /// B's length as the table held it when the fork began, and its delete floor and owners' runs.
    len: u64,
    seen: (u64, Vec<(u64, u64)>),
    /// A's delete floor as the fork read it.
    from_floor: u64,
    /// B's next number: compared so far, then copied.
    k: u64,
    /// Of A's events copied.
    bytes: u64,
    step: Step,
    /// Who pays for its writes, as its connection had it as it began (it may go meanwhile).
    pays: Pays,
}

#[derive(Default)]
pub struct Forks {
    on: HashMap<u64, Fork>,
}

/// A stream's owners' runs that hold an event (a claim that wrote nothing leaves none).
fn runs(s: Option<&Stream>) -> Vec<(u64, u64)> {
    let own = s.and_then(|s| s.own.as_deref());
    own.map_or(vec![], |o| {
        o.runs.iter().copied().filter(|r| r.1 < o.len).collect()
    })
}

impl Forks {
    /// Whether a fork into `into` runs: another waits for it, parked (the old engine's lock of
    /// `to`, `Copying`).
    pub fn busy(&self, into: &str) -> bool {
        self.on.values().any(|f| f.into == into)
    }

    /// How many forks run.
    #[cfg(test)]
    pub fn running(&self) -> usize {
        self.on.len()
    }
}

/// A fork asked: from, at, to, epoch.
pub type Asked = (String, u64, String, u64);

/// What a fork's read found.
pub enum Seen {
    /// B's next so many events are A's; Some: B is this fork whole (Ok), or it is refused.
    Looked(u64, Option<std::result::Result<(), ForkRefused>>),
    /// A's next events from B's length (time, payload): an append's.
    Read(Vec<(u64, Bytes)>),
}

fn no(r: ForkRefused) -> Got {
    let at = match r {
        ForkRefused::BeyondEnd(n) => n,
        _ => 0,
    };
    let code = match r {
        ForkRefused::NotOwned => OwnerCode::NotOwned,
        ForkRefused::BeyondEnd(_) => OwnerCode::BeyondEnd,
        ForkRefused::Conflict => OwnerCode::Conflict,
        ForkRefused::Exists => OwnerCode::Exists,
    };
    refused(code, at, r)
}

/// `fork_resume` of B's events from `k` (`b`) against A's (`a`), for a fork at `at`: how many of
/// them are A's, and Some: B is this fork whole (Ok), or refused; None: the rest at the next look.
fn compare((k, at): (u64, u64), a: &[(u64, Bytes)], b: &[(u64, Bytes)], fork: &[u8]) -> Seen {
    let mut n = 0;
    for e in b {
        let s = k + n;
        let x = match (s < at, a.get(n as usize)) {
            (false, _) => None,
            (true, Some(x)) => Some(x),
            // (A's readers read no further: rule `committed_only`)
            (true, None) if n == 0 => return Seen::Looked(0, Some(Err(ForkRefused::BeyondEnd(s)))),
            // (the rest at the next look)
            (true, None) => break,
        };
        // rule `check_prefix`: on over A's own first events alone, done on this fork whole
        match resume_step(s, x, e, fork) {
            Ok(true) => return Seen::Looked(n, Some(Ok(()))),
            Ok(false) => n += 1,
            Err(r) => return Seen::Looked(n, Some(Err(r))),
        }
    }
    Seen::Looked(n, None)
}

/// Of each of a stream's logs, numbers `from..end`.
fn range(from: u64, end: u64) -> impl Fn(&Log) -> (u64, u64) {
    move |l| (from.clamp(l.start, l.next.max(l.start)), end.min(l.next))
}

/// The events of `v` from `k` on, below `end`, one after another (time, payload).
fn events(
    v: Option<&View>,
    (segs, store): (&Segs, &Store),
    (k, end): (u64, u64),
    most: usize,
) -> Result<Vec<(u64, Bytes)>> {
    let Some(v) = v else { return Ok(vec![]) };
    let (recs, _) = v.clone().records(segs)?;
    let mut got = BTreeMap::new();
    for (b, _) in batches(place(v, segs, store), &recs, most)? {
        for e in Batch::parse(b)?.try_events()? {
            if (k..end).contains(&e.seq) {
                got.insert(e.seq, (e.event_time_us, e.payload));
            }
        }
    }
    let next = got.into_iter().zip(k..).take_while(|((s, _), n)| s == n);
    Ok(next.map(|((_, e), _)| e).collect())
}

impl Node {
    /// `OwnerReq::Fork`, once this node applied what was committed when it was asked.
    pub(crate) fn fork(&mut self, to: To, (from, at, into, epoch): Asked) {
        // (a stream is a whole prefix of itself: its live owner would be fenced for it)
        if from == into {
            return self.reply(to, no(ForkRefused::Exists));
        }
        // (asked again once it waited: its client may read `from` no more, the log have no room)
        if !self.may(to.0, Need::Read(&from)) {
            return self.error(to, "forbidden");
        }
        if let Err(e) = self.room_for() {
            return self.reply(to, refused(OwnerCode::Unknown, 0, e.to_string()));
        }
        for s in [&from, &into] {
            match self.hidden(s) {
                Some(MOVING) => return self.reply(to, refused(OwnerCode::Unknown, 0, MOVING)),
                Some(why) => return self.error(to, why),
                None => {}
            }
        }
        let t = &self.core.table;
        let from_floor = t.get(&from).map_or(0, |s| s.floor);
        let Some(a) = t.get(&from).and_then(|s| s.own.as_deref()) else {
            return self.reply(to, no(ForkRefused::NotOwned));
        };
        // rule `committed_only`: `at` against A's committed end, as the table has it
        if at > a.len {
            return self.reply(to, no(ForkRefused::BeyondEnd(a.len)));
        }
        let b = t.get(&into);
        // (a writer's stream is no fork of A)
        if b.is_some_and(|s| s.logs.iter().any(|l| *l.writer != *OWNER)) {
            return self.reply(to, no(ForkRefused::Exists));
        }
        // rule `read_committed`: B as the table holds it, not with what a leader proposed
        let len = b.and_then(|s| s.own.as_ref()).map_or(0, |o| o.len);
        let seen = (b.map_or(0, |s| s.floor), runs(b));
        let id = self.next_id;
        self.next_id += 1;
        let f = Fork {
            to,
            from,
            at,
            into,
            epoch,
            len,
            seen,
            from_floor,
            k: 0,
            bytes: 0,
            step: Step::Look,
            pays: self.pays(to.0),
        };
        self.forks.on.insert(id, f);
        self.fork_look(id);
    }

    /// `Start(c)`: B's next events, from `k`, compared with A's (`fork_resume`).
    fn fork_look(&mut self, id: u64) {
        let f = &self.forks.on[&id];
        if f.k >= f.len {
            return self.fork_claim(id);
        }
        let (k, at, end) = (f.k, f.at, f.len.min(f.at + 1));
        let t = &self.core.table;
        let b = View::paged(t, &f.into, range(k, end), LOOK);
        let a = View::paged(t, &f.from, range(k, end.min(at)), LOOK);
        let fork = fork_event(&f.from, at);
        let held = [&a, &b].into_iter().flatten().map(View::held).sum();
        let run = move |segs: &Segs, store: &Store| {
            let b = events(b.as_ref(), (segs, store), (k, end), LOOK)?;
            let a = events(a.as_ref(), (segs, store), (k, end.min(at)), LOOK)?;
            Ok(Got::Fork(compare((k, at), &a, &b, &fork)))
        };
        let t = f.to.0;
        self.job(Who::Fork(id, t), held, Box::new(run));
    }

    /// What a fork's read found, of what this node showed by `late`.
    pub(super) fn fork_read(&mut self, id: u64, late: bool, got: Result<Got>) {
        // (a fork waits for one read or op at a time, and ends on its answer)
        let f = self.forks.on.get(&id).expect("a fork");
        let (to, at) = (f.to, f.at);
        let streams = [f.from.clone(), f.into.clone()];
        // (as a client's read: `got`)
        let fork = |g| match g {
            Got::Fork(s) => Ok(s),
            _ => Err(anyhow::anyhow!("no fork's read")),
        };
        let seen = match got.and_then(fork) {
            Ok(_) if !self.still(to.0) => Err(Got::Frame(Kind::Error, vec!["forbidden".into()])),
            // (a key that may write `into` no more, as a client's next append would be refused;
            // a fork whose client went is served whole, as `still` has it)
            Ok(_)
                if self.conns.contains_key(&to.0) && !self.may(to.0, Need::Write(&streams[1])) =>
            {
                Err(Got::Frame(Kind::Error, vec!["forbidden".into()]))
            }
            Ok(_) if let Some(why) = self.hides(&streams) => Err(match why {
                MOVING => refused(OwnerCode::Unknown, 0, MOVING),
                why => Got::Frame(Kind::Error, vec![why.into()]),
            }),
            Ok(_) if late => {
                let why = [CUT, DELETED][self.core.fresh() as usize];
                Err(Got::Frame(Kind::Error, vec![why.into()]))
            }
            Ok(s) => Ok(s),
            Err(e) => Err(Got::Frame(Kind::Error, vec![format!("{e:#}").into()])),
        };
        let whole = OwnerResp::Forked {
            whole: true,
            epoch: 0,
            len: at + 1,
            bytes: 0,
        };
        if let Ok(Seen::Read(_)) = seen
            && let Some(g) = self.fork_moved(id)
        {
            return self.fork_ended(id, g);
        }
        let f = self.forks.on.get_mut(&id).expect("just seen");
        match seen {
            Err(g) => self.fork_ended(id, g),
            Ok(Seen::Looked(n, r)) => {
                f.k += n;
                match r {
                    // (and nothing taken over)
                    Some(Ok(())) => self.fork_ended(id, owner(&whole, &[])),
                    Some(Err(r)) => self.fork_ended(id, no(r)),
                    None if n > 0 => self.fork_look(id),
                    // (B's readers read no further: its claim says what it holds)
                    None => self.fork_claim(id),
                }
            }
            // (A's readers read no further: rule `committed_only`)
            Ok(Seen::Read(e)) if e.is_empty() => {
                let k = f.k;
                self.fork_ended(id, no(ForkRefused::BeyondEnd(k)))
            }
            Ok(Seen::Read(e)) => {
                let bytes = e.iter().map(|e| e.1.len() as u64).sum();
                f.step = Step::Copy(e.len() as u64, bytes);
                let refs: Vec<(u64, &[u8])> = e.iter().map(|e| (e.0, &e.1[..])).collect();
                let k = f.k;
                self.fork_write(id, k, &refs)
            }
        }
    }

    /// `Claim(c)`: B claimed at the ask's epoch (rule `claim_new`), which `Table::claim` takes only
    /// above B's owner's (rule `claim_above`: a stale or repeated ask's is refused fenced).
    fn fork_claim(&mut self, id: u64) {
        let f = self.forks.on.get_mut(&id).expect("a fork");
        // (as a claim's: `own`)
        if f.epoch == 0 || f.epoch == u64::MAX {
            return self.fork_ended(id, Got::Frame(Kind::Error, vec!["no owner's epoch".into()]));
        }
        f.step = Step::Claim;
        let head = f.epoch.to_le_bytes().to_vec();
        let (t, body) = (f.to.0, Bytes::from(f.into.clone().into_bytes()));
        let req = Req::Fork(id, logged(&head, &body));
        let pays = f.pays;
        self.put_as(t, pays, Op::Claim, head, body, req);
    }

    /// An `Op::Own` of the fork's epoch at `first`, which `Table::own` refuses below B's owner's
    /// epoch (rule `fence`) and anywhere but at B's length, the number it expects (rule `at_len`).
    fn fork_write(&mut self, id: u64, first: u64, events: &[(u64, &[u8])]) {
        let f = &self.forks.on[&id];
        // (A's event under B's name, which may be longer: past what the log takes, as an append's)
        let b = Batch::encode(&log_id(&f.into, OWNER, f.epoch), first, events);
        let most = self.core.batch_most();
        let b = b.and_then(|b| {
            ensure!(b.len() <= most, "a batch of the fork is too large");
            Ok(b)
        });
        let batch = match b {
            Ok(b) => b,
            Err(e) => {
                return self.fork_ended(id, Got::Frame(Kind::Error, vec![e.to_string().into()]));
            }
        };
        let mut head = first.to_le_bytes().to_vec();
        head.push(0);
        let (t, req) = (f.to.0, Req::Fork(id, logged(&head, &batch)));
        self.put_as(t, f.pays, Op::Own, head, batch, req);
    }

    /// `Copy(c)` of A's next events from B's length (rule `resume_len`), up to `at` (rule
    /// `stop_at`); `Finish(c)` there.
    fn fork_copy(&mut self, id: u64) {
        if let Some(g) = self.fork_moved(id) {
            return self.fork_ended(id, g);
        }
        let f = self.forks.on.get_mut(&id).expect("a fork");
        if f.k < f.at {
            let (k, at) = (f.k, f.at);
            let v = View::paged(&self.core.table, &f.from, range(k, at), BATCH);
            let held = v.as_ref().map_or(0, View::held);
            let run = move |segs: &Segs, store: &Store| {
                let mut e = events(v.as_ref(), (segs, store), (k, at), BATCH)?;
                let (mut n, mut bytes) = (0, 0);
                while n < e.len().min(MAX_EVENTS_PER_BATCH as usize)
                    && (n == 0 || bytes + e[n].1.len() <= BATCH)
                {
                    bytes += e[n].1.len();
                    n += 1;
                }
                e.truncate(n);
                Ok(Got::Fork(Seen::Read(e)))
            };
            let t = f.to.0;
            return self.job(Who::Fork(id, t), held, Box::new(run));
        }
        f.step = Step::Finish;
        let fe = fork_event(&f.from, f.at);
        let at = f.at;
        self.fork_write(id, at, &[(self.now_ms * 1000, &fe[..])]);
    }

    /// Rule `same_from`: the copy reads only the A it compared; A deleted since (its floor moved)
    /// is another, and the fork is told to ask again.
    fn fork_moved(&self, id: u64) -> Option<Got> {
        let f = &self.forks.on[&id];
        let floor = self.core.table.get(&f.from).map_or(0, |s| s.floor);
        let why = format!("{} changed as it was compared: ask again", f.into);
        (floor != f.from_floor).then(|| refused(OwnerCode::Unknown, 0, why))
    }

    /// A fork's op applied (`done`), or not known to be (`unknown`, why).
    pub(super) fn fork_done(&mut self, id: u64, done: Option<Done>, unknown: &str) {
        let f = self.forks.on.get_mut(&id).expect("a fork");
        match (f.step, done) {
            // rule `same_len`: B's owner holds what was compared, no more and no less
            (Step::Claim, Some(Done::Claimed { len, .. })) if len != f.k => {
                let why = format!("{} changed as it was compared: ask again", f.into);
                self.fork_ended(id, refused(OwnerCode::Unknown, 0, why));
            }
            // rule `unchanged`: and it is the B that was compared, not one deleted and written
            // again to that length: its floor, and its owners' runs before the claim's own
            (Step::Claim, Some(Done::Claimed { .. })) => {
                let b = self.core.table.get(&f.into);
                let all = b
                    .and_then(|s| s.own.as_deref())
                    .map_or(&[][..], |o| &o.runs[..]);
                let claimed = all.iter().position(|r| *r == (f.epoch, f.k));
                let before = all[..claimed.unwrap_or(0)].iter().filter(|r| r.1 < f.k);
                let now = (b.map_or(0, |s| s.floor), before.copied().collect());
                if claimed.is_none() || now != f.seen {
                    let why = format!("{} changed as it was compared: ask again", f.into);
                    return self.fork_ended(id, refused(OwnerCode::Unknown, 0, why));
                }
                self.fork_copy(id)
            }
            (Step::Copy(n, bytes), Some(Done::Stored(seq))) if seq == f.k => {
                (f.k, f.bytes) = (f.k + n, f.bytes + bytes);
                self.fork_copy(id);
            }
            // rule `ack_committed`: done once the fork event is applied
            (Step::Finish, Some(Done::Stored(_))) => {
                let fe = fork_event(&f.from, f.at).len() as u64;
                let r = OwnerResp::Forked {
                    whole: false,
                    epoch: f.epoch,
                    len: f.at + 1,
                    bytes: f.bytes + fe,
                };
                self.fork_ended(id, owner(&r, &[]));
            }
            (_, Some(Done::Refused(r))) => self.fork_ended(id, ruled(r)),
            _ => self.fork_ended(id, refused(OwnerCode::Unknown, 0, unknown)),
        }
    }

    /// Fork `id` is answered `g`: the next asked of its stream begins.
    fn fork_ended(&mut self, id: u64, g: Got) {
        let f = self.forks.on.remove(&id).expect("a fork");
        self.told(f.to, g);
    }
}

#[cfg(test)]
mod props {
    use super::*;

    fn evs(p: &[&str]) -> Vec<(u64, Bytes)> {
        p.iter().map(|p| (1, Bytes::from(p.to_string()))).collect()
    }

    fn looked(s: Seen) -> (u64, Option<std::result::Result<(), ForkRefused>>) {
        match s {
            Seen::Looked(n, r) => (n, r),
            Seen::Read(_) => panic!("a read"),
        }
    }

    /// Why: a look goes on over B's events only as far as they are A's (rule `check_prefix`), says
    /// B is the fork whole on its own fork event, refuses another's, says `BeyondEnd` where A's
    /// readers read no further, and leaves to the next look what A's page did not reach.
    #[test]
    fn a_look_compares_as_far_as_both_pages_go() {
        let fe = fork_event("a", 2);
        let fork = Bytes::from(fe.clone());
        let a = evs(&["x", "y"]);
        let at = |k, a: &[(u64, Bytes)], b: &[(u64, Bytes)]| looked(compare((k, 2), a, b, &fe));
        assert_eq!(at(0, &a, &a), (2, None));
        let mut whole = a.clone();
        whole.push((9, fork.clone()));
        assert_eq!(at(0, &a, &whole), (2, Some(Ok(()))));
        assert_eq!(at(0, &a, &evs(&["z"])), (0, Some(Err(ForkRefused::Exists))));
        assert_eq!(
            at(0, &a, &evs(&["x", "z"])),
            (1, Some(Err(ForkRefused::Conflict)))
        );
        assert_eq!(
            at(1, &[], &evs(&["y"])),
            (0, Some(Err(ForkRefused::BeyondEnd(1))))
        );
        assert_eq!(at(0, &a[..1], &a), (1, None));
    }
}
