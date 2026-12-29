//! What `leader0-node copy` brings into a cell from another cluster or cell (`Kind::Import`,
//! `crate::copier::copy`), each request an op of the log, `Kind::Copy`:
//! `u8 what | u64 token (MAX: none) | what's own`. The rules are those of
//! `CellCopy` (crates/models/src/cell_copy.rs). Today's copier sends a stream's batches to
//! every node of the cell before what is gone below them: each node's request is logged, and the
//! cell keeps one of each batch; the batches wait at the gap till the Settle comes.
use crate::node::{End, Node};
use crate::op::{Head, Kind as OpKind, Op, u64_at};
use crate::read::View;
use crate::serve::{Ask, Got, Req, To, Who, few};
use crate::table::{Done, Rec, Stream, Table};
use anyhow::{Result, ensure};
use bytes::Bytes;
use leader0_wire::import::{HeldLog, Import, Imported, Position, Settle};
use leader0_wire::proto::{Batch, Control, Kind, LogId, OWNER, decode_owner, decode_timed_batches};

/// A batch: `u64 accept_ms (0: not known) | u64 keep (MAX: none) | batch`. `keep`: an owned
/// stream's checkpoint, from which retention keeps it.
pub const TAKE: u8 = 1;
/// What a stream's batches do not say: `(stream, Settle)` in JSON.
pub const SETTLE: u8 = 2;
/// An owned stream's copy: `Control::Own` in JSON.
pub const OWN: u8 = 3;
/// A reader group's position: `Position` in JSON.
pub const COMMIT: u8 = 4;
/// How long a batch that waits at a gap in a stream under no copy's suspension holds the leader's
/// retention back, on the leader's clock: a copy's Settle that comes later than this may find
/// what it would show gone, and the copy is run again (rule `patience` of `CellCopy`).
/// ponytail: a constant; make it a setting when an operator needs to tune it.
pub const PATIENCE_MS: u64 = 10 * 60 * 1000;
/// Where a `TAKE`'s batch begins.
const BATCH: usize = 1 + 8 + 16;

/// An op's head.
pub fn head(what: u8, token: Option<u64>) -> Vec<u8> {
    let mut o = vec![what];
    o.extend(token.unwrap_or(u64::MAX).to_le_bytes());
    o
}

/// A `TAKE`'s body but for the batch after it.
pub fn take_head(token: Option<u64>, accept_ms: u64, keep: Option<u64>) -> Vec<u8> {
    let mut o = head(TAKE, token);
    o.extend(accept_ms.to_le_bytes());
    o.extend(keep.unwrap_or(u64::MAX).to_le_bytes());
    o
}

/// Where in the op `b` its batch is, if it has one.
pub fn batch_at(b: &[u8]) -> Option<usize> {
    (b.first() == Some(&TAKE) && b.len() >= BATCH).then_some(BATCH)
}

/// An op's kind, token and own part.
fn parse(b: &[u8]) -> Option<(u8, Option<u64>, &[u8])> {
    let token = Some(u64_at(b, 1)?).filter(|&t| t != u64::MAX);
    Some((*b.first()?, token, b.get(9..)?))
}

/// The stream whose row the op is about.
pub fn stream_of(b: &[u8]) -> Option<String> {
    let (what, _, rest) = parse(b)?;
    match what {
        TAKE => Head::of(b.get(BATCH..)?).map(|h| h.stream.to_string()),
        SETTLE => serde_json::from_slice::<(String, Settle)>(rest)
            .ok()
            .map(|x| x.0),
        OWN => match serde_json::from_slice(rest) {
            Ok(Control::Own { stream, .. }) => Some(stream),
            _ => None,
        },
        _ => None,
    }
}

fn no(why: impl Into<String>) -> Done {
    Done::Ruled(Err(why.into()))
}

impl Table {
    /// Why a copy's request about `stream` is not taken (rule `token`): with a token the stream is
    /// under that run's suspension, without one under none.
    fn gated(&self, stream: &str, token: Option<u64>) -> Option<Done> {
        if !self.marks.writes(stream) || stream.starts_with("__") {
            return Some(no(format!("stream {stream:?} takes no copy here now")));
        }
        let held = self.edition.suspended_by(stream);
        (held != token || token == Some(0)).then(|| {
            no(format!(
                "stream {stream:?} is not under the copy's token {token:?}: {held:?}"
            ))
        })
    }

    /// The oldest entry with a batch that waits at a gap, which retention leaves, for a copy's
    /// Settle may be still to come and show it: a copy's (`by_copy`) that came within patience,
    /// from entry `young` on (rule `patience`), and each of its stream's while one of them did,
    /// or the stream is under a copy's run (`waits`). Then it is forgotten at the next drop
    /// (`lets_go`). A client's holds nothing back: it goes when retention comes to it, as the
    /// age and size an operator set say, and its writer sends it again.
    pub fn copied_from(&self, young: u64, by_copy: &dyn Fn(&Rec) -> bool) -> Option<u64> {
        self.copied_from_by(young, by_copy, &|_| false)
    }

    /// `copied_from`; and a copy's batches go on in a stream while entry `copied_at` of one of
    /// its logs' last shown batch (from `young` on) is of a copy's.
    pub fn copied_from_by(
        &self,
        young: u64,
        by_copy: &dyn Fn(&Rec) -> bool,
        copied_at: &dyn Fn(u64) -> bool,
    ) -> Option<u64> {
        let mut least = None::<u64>;
        let mut logs = self.gapped().peekable();
        while let Some((at, l)) = logs.next() {
            // (a stream's logs that wait, which `gapped` has one after another)
            let mut of = vec![l];
            while let Some((_, l)) = logs.next_if(|n| n.0 == at) {
                of.push(l);
            }
            let held = || of.iter().flat_map(|l| l.held.values());
            let name = &self.streams[at as usize].name;
            let run = (self.edition.suspended_by(name)).is_some_and(|t| t != 0);
            let s = &self.streams[at as usize];
            let shown = |l: &crate::table::Log| l.last.2 >= young && copied_at(l.last.2);
            let fresh =
                run || held().any(|r| r.idx >= young && by_copy(r)) || s.logs.iter().any(shown);
            let kept = held().filter(|r| by_copy(r) && (r.idx >= young || fresh));
            least = least.into_iter().chain(kept.map(|r| r.idx)).min();
        }
        least
    }

    /// Whether entry `entry` has a copy's batch.
    pub fn has_copy(entry: &[u8]) -> bool {
        let ops = crate::op::ops(entry, crate::op::GROUP_HEAD).unwrap_or_default();
        (ops.iter())
            .any(|o| o.kind == OpKind::Copy && batch_at(&entry[o.at..o.at + o.len]).is_some())
    }

    /// Whether entry `entry` is of a copy's batch at `r`.
    pub fn by_copy(entry: &[u8], r: &Rec) -> bool {
        let ops = crate::op::ops(entry, crate::op::GROUP_HEAD).unwrap_or_default();
        (ops.iter()).any(|o| o.kind == OpKind::Copy && o.at + BATCH == r.off as usize)
    }

    /// Applies a `Kind::Copy` op at entry `idx`, stamped `now`; a batch of one has `ident`.
    pub(crate) fn carry(
        &mut self,
        b: &[u8],
        op: &Op,
        (idx, now): (u64, u64),
        ident: u64,
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let body = &b[op.at..op.at + op.len];
        let bad = || no("a copy's request that does not read");
        let Some((what, token, rest)) = parse(body) else {
            return bad();
        };
        match what {
            TAKE => {
                let (Some(h), Some(at), Some(keep)) = (
                    body.get(BATCH..).and_then(Head::of),
                    u64_at(rest, 0),
                    u64_at(rest, 8),
                ) else {
                    return bad();
                };
                if let Some(no) = self.gated(h.stream, token) {
                    return no;
                }
                let rec = Rec {
                    lid: 0,
                    count: h.count,
                    first: h.first,
                    idx,
                    seen: idx,
                    off: (op.at + BATCH) as u32,
                    len: (op.len - BATCH) as u32,
                    ident,
                    accept_ms: if at == 0 { now } else { at },
                    upto: 0,
                    prev: (0, 0),
                };
                self.take_copied(h, rec, (keep != u64::MAX).then_some(keep), show)
            }
            SETTLE => match serde_json::from_slice::<(String, Settle)>(rest) {
                Ok((stream, with)) => match self.gated(&stream, token) {
                    Some(no) => no,
                    None => self.settle(&stream, with, idx, show),
                },
                Err(_) => bad(),
            },
            OWN => match serde_json::from_slice(rest) {
                Ok(Control::Own {
                    stream,
                    epoch,
                    log,
                    acked,
                    ckpt,
                    ..
                }) => match self.gated(&stream, token) {
                    Some(no) => no,
                    None => self.own_copied(&stream, (epoch, log, acked, ckpt), show),
                },
                _ => bad(),
            },
            COMMIT => match serde_json::from_slice::<Position>(rest) {
                Ok(p) => match self.gated(&p.stream, token) {
                    Some(no) => no,
                    None => {
                        let key = (p.group, p.stream);
                        self.commit(key, (p.generation, p.cursor), (idx, now))
                    }
                },
                Err(_) => bad(),
            },
            _ => bad(),
        }
    }

    /// A batch of a copy: stored as it is, whatever its writer's newest epoch is, and seen once
    /// what is before it is here. One that is here is left (rule `once`).
    fn take_copied(
        &mut self,
        h: Head,
        rec: Rec,
        keep: Option<u64>,
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let at = self.row(h.stream);
        let now = self.left.ms;
        let s = &self.streams[at as usize];
        if h.epoch < s.floor {
            return no(format!("{:?} is deleted below epoch {}", h.stream, s.floor));
        }
        // (no older than what came before it, and no younger than what is written after)
        let shown = s.logs.iter().map(|l| l.newest);
        let last = shown.map(|b| self.counted(b.idx, b.accept_ms)).max();
        let accept_ms = rec.accept_ms.max(last.unwrap_or(0)).min(now);
        let rec = Rec { accept_ms, ..rec };
        let s = &mut self.streams[at as usize];
        let l = log_of(s, h.writer, h.epoch);
        let log = &s.logs[l];
        if h.first < log.next {
            return match (log.last.0, log.last.1) == (h.first, rec.ident) {
                true => Done::Duplicate,
                false => Done::Taken,
            };
        }
        if let Some((_, r)) = log.held.range(..h.end()).next_back()
            && r.end() > h.first
        {
            return match (r.first, r.ident) == (h.first, rec.ident) {
                true => Done::Duplicate,
                false => no(format!("{:?}: another batch waits there", h.stream)),
            };
        }
        // (an owned stream's checkpoint, of a batch that is taken)
        if let Some(k) = keep.filter(|_| h.writer == OWNER) {
            let own = self.streams[at as usize].own.get_or_insert_default();
            own.ckpt = Some(own.ckpt.map_or(k, |c| c.min(k)));
        }
        self.take(at, l, rec, show);
        match h.first < self.streams[at as usize].logs[l].next {
            true => Done::Stored(h.first),
            false => Done::Waits,
        }
    }

    /// The delete floor, and what each log lacks for good (rule `begins`).
    fn settle(
        &mut self,
        stream: &str,
        with: Settle,
        idx: u64,
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let at = self.row(stream);
        let s = &mut self.streams[at as usize];
        if with.floor > s.floor {
            s.floor = with.floor;
            let below = |l: &crate::table::Log| l.epoch < with.floor;
            if s.logs.iter().any(below) && s.logs.iter().all(below) {
                self.clear(at);
            } else {
                s.logs.retain(|l| !below(l));
            }
        }
        let mut gone = with.gone;
        gone.sort_unstable();
        for (writer, epoch, lo, hi) in gone {
            if epoch < self.streams[at as usize].floor {
                continue;
            }
            let l = log_of(&mut self.streams[at as usize], &writer, epoch);
            if (lo..hi).contains(&self.streams[at as usize].logs[l].next) {
                self.go_on(at, l, hi, idx, show);
            }
        }
        Done::Committed
    }

    /// Log `l` of stream `at` lacks what is before `to` for good: what waited past it shows.
    fn go_on(&mut self, at: u32, l: usize, to: u64, idx: u64, show: &mut dyn FnMut(u32, &Rec)) {
        // (each shows no older than the stream's newest, as what waited for a client's does)
        let shown = self.streams[at as usize].logs.iter().map(|l| l.newest);
        let last = shown.map(|b| self.counted(b.idx, b.accept_ms)).max();
        let (mut last, now) = (last.unwrap_or(0), self.left.ms);
        let log = &mut self.streams[at as usize].logs[l];
        log.next = to;
        log.held.retain(|&first, _| first >= to);
        while let Some(r) = {
            let log = &mut self.streams[at as usize].logs[l];
            log.held.remove(&log.next)
        } {
            let accept_ms = r.accept_ms.max(last).min(now);
            last = accept_ms;
            let r = self.record(
                at,
                l,
                Rec {
                    seen: idx,
                    accept_ms,
                    ..r
                },
            );
            show(at, &r);
            let log = &mut self.streams[at as usize].logs[l];
            (log.last, log.next) = ((r.first, r.ident, idx), r.end());
        }
        let log = &self.streams[at as usize].logs[l];
        if log.held.is_empty() {
            self.gapped.remove(&(at, log.lid));
        }
    }

    /// An owned stream's copy: its owner's epoch, the epochs' runs, how far it is acknowledged
    /// and its checkpoint. One that is claimed for a newer owner here keeps its own.
    fn own_copied(
        &mut self,
        stream: &str,
        (epoch, runs, acked, ckpt): (u64, Vec<(u64, u64)>, u64, Option<u64>),
        show: &mut dyn FnMut(u32, &Rec),
    ) -> Done {
        let at = self.row(stream);
        let s = &mut self.streams[at as usize];
        let newer = s.own.as_ref().is_some_and(|o| o.epoch > epoch);
        if epoch < s.floor || newer {
            return Done::Committed;
        }
        let ours: Vec<(usize, u64)> = (s.logs.iter().enumerate())
            .filter(|(_, log)| *log.writer == *OWNER)
            .filter_map(|(l, log)| {
                let run = runs.iter().find(|r| r.0 == log.epoch)?;
                (log.next < run.1).then_some((l, run.1))
            })
            .collect();
        for (l, start) in ours {
            let idx = self.left.written;
            self.streams[at as usize].logs[l].start = start;
            self.go_on(at, l, start, idx, show);
        }
        let s = &mut self.streams[at as usize];
        let held = (s.logs.iter()).filter(|l| *l.writer == *OWNER);
        let len = held.map(|l| l.next).max().unwrap_or(0).max(acked);
        let own = s.own.get_or_insert_default();
        (own.epoch, own.runs) = (epoch, runs);
        (own.len, own.ckpt) = (own.len.max(len), ckpt);
        Done::Committed
    }
}

/// The place in `s.logs` of the log of `writer` and `epoch`, made if there is none. (No other goes
/// for it, as `Stream::takes` has them go: a copy brings a writer's epochs in any order.)
fn log_of(s: &mut crate::table::Stream, writer: &str, epoch: u64) -> usize {
    let same = |l: &crate::table::Log| l.epoch == epoch && *l.writer == *writer;
    s.logs.iter().position(same).unwrap_or_else(|| {
        let l = s.fresh(writer, epoch, 0);
        s.logs.push(l);
        s.logs.len() - 1
    })
}

// ---- a node's part of `leader0-node copy`: the Import requests it answers ----

/// A copy's request whose ops are in the log, not all applied yet.
pub struct Copying {
    pub(crate) to: To,
    left: usize,
    refused: Option<String>,
    /// It was of batches.
    take: bool,
}

/// Streams, or positions, an answer names at most.
const PAGE: usize = if cfg!(test) { 2 } else { 1000 };

fn answer(r: &Imported) -> Got {
    let b = serde_json::to_vec(r).expect("names and numbers");
    Got::Frame(Kind::ControlResp, vec![b.into()])
}

/// A read of a copy's (`Import`'s), which waits for the leader's word.
pub enum Read {
    /// The streams named from a prefix on, after a name.
    Streams(String, String),
    /// The reader groups' positions in the streams of a prefix, after a group's of a stream.
    Positions(String, Option<(String, String)>),
    /// A log's batches from a sequence number on.
    Fetch(LogId, u64),
    /// What a stream holds.
    Held(String),
}

/// Why an op of a copy's is not done, by what the log made of it (`None`: not known to be done,
/// for `unknown`).
pub(crate) fn not_done(done: Option<&Done>, unknown: &str) -> Option<String> {
    match done {
        None => Some(unknown.into()),
        Some(Done::Ruled(Err(why))) => Some(why.clone()),
        Some(Done::Refused(r)) => Some(format!("refused: {r:?}")),
        Some(_) => None,
    }
}

/// Why a copied batch the log had already is not taken: another batch has its place.
pub(crate) fn not_same(got: &Result<Got>) -> Option<String> {
    match got {
        Ok(Got::Same(Some(false))) => Some("a copied batch is refused: conflict".into()),
        Ok(_) => None,
        Err(e) => Some(format!("{e:#}")),
    }
}

impl Node {
    /// A request of `leader0-node copy`'s, which only the cluster's token may make: what it
    /// writes is logged, and answered once all of it is applied; what it reads waits for the
    /// leader's word, as a mover's does.
    pub fn copy_asks(&mut self, to: To, body: Bytes) -> Result<()> {
        let end = self.conns.get(&to.0).map(|c| &c.end);
        ensure!(matches!(end, Some(End::Client)), "forbidden");
        let (req, tail): (Import, Bytes) = decode_owner(&body)?;
        let json =
            |what, token, of: &[u8]| Ok::<_, anyhow::Error>([&head(what, token), of].concat());
        let mut take = false;
        let settles = matches!(req, Import::Settle { .. } | Import::Own { .. });
        let ops: Vec<(Vec<u8>, Option<Bytes>)> = match req {
            Import::Take { token, keep } => {
                take = true;
                let (times, mut rest) = decode_timed_batches(tail)?;
                let most = self.core.batch_most();
                let one = |at| {
                    ensure!(rest.len() >= 4, "batches cut short");
                    let len = rest.split_to(4);
                    let len = u32::from_le_bytes([len[0], len[1], len[2], len[3]]) as usize;
                    ensure!(len <= rest.len().min(most), "a batch of {len} bytes");
                    let b = rest.split_to(len);
                    Batch::parse(b.clone())?.readable()?;
                    let op = [&take_head(token, at, keep)[..], &b].concat();
                    Ok((op, Some(b)))
                };
                times.into_iter().map(one).collect::<Result<_>>()?
            }
            Import::Settle {
                token,
                stream,
                with,
            } => {
                let of = serde_json::to_vec(&(stream, with))?;
                vec![(json(SETTLE, token, &of)?, None)]
            }
            Import::Own { token, own } => {
                vec![(json(OWN, token, &serde_json::to_vec(&own)?)?, None)]
            }
            Import::Commit { token, at } => {
                few(&at.cursor)?;
                vec![(json(COMMIT, token, &serde_json::to_vec(&at)?)?, None)]
            }
            Import::Streams { prefix, after } => {
                return self.later(to, Read::Streams(prefix, after));
            }
            Import::Positions { prefix, after } => {
                return self.later(to, Read::Positions(prefix, after));
            }
            Import::Fetch { log, from } => return self.later(to, Read::Fetch(log, from)),
            Import::Held { stream, .. } => return self.later(to, Read::Held(stream)),
        };
        // (a full log, or one of nearly full disks, takes none of it but the Settle and an owner's
        // copy, which let what waits show and go)
        if !settles {
            self.shut()?;
        }
        let most = self.core.most();
        ensure!(
            ops.iter().all(|o| o.0.len() <= most),
            "larger than an entry of the log"
        );
        let id = self.next_id;
        self.next_id += 1;
        let copying = Copying {
            to,
            left: ops.len().max(1),
            refused: None,
            take,
        };
        self.copies.insert(id, copying);
        if ops.is_empty() {
            self.copied(id, None);
        }
        for (op, batch) in ops {
            self.inflight += op.len();
            let req = Req::Copy(id, op.len(), batch);
            (self.core).submit(OpKind::Copy, vec![], op.into(), req, self.mono);
        }
        Ok(())
    }

    /// A copy's read waits for the leader's word.
    fn later(&mut self, to: To, r: Read) -> Result<()> {
        self.park(None, Ask::Copy(r), to);
        Ok(())
    }

    /// An op of copy `id` came to an end; `why` it was not done, if it was not.
    pub fn copied(&mut self, id: u64, why: Option<String>) {
        let last = self.copies.get_mut(&id).is_some_and(|c| {
            c.refused = c.refused.take().or(why);
            c.left -= 1;
            c.left == 0
        });
        let Some(c) = last.then(|| self.copies.remove(&id)).flatten() else {
            return;
        };
        match c.refused {
            Some(why) => self.error(c.to, why),
            None => {
                let done = match c.take {
                    true => Imported::Took { expired: vec![] },
                    false => Imported::Done,
                };
                self.told(c.to, answer(&done));
            }
        }
    }

    /// A read of a copy's, once this node has all that was committed when it was asked.
    pub fn copy_read(&mut self, to: To, r: Read) -> Result<()> {
        let t = &self.core.table;
        let said = match r {
            Read::Streams(prefix, after) => {
                // ponytail: a scan of every stream a page, as `Control::Streams`
                let known = |s: &&Stream| !s.logs.is_empty() || s.own.is_some() || s.floor > 0;
                let of = |s: &&Stream| {
                    s.name.starts_with(&*prefix) && *s.name > *after && t.marks.reads(&s.name)
                };
                let mut names: Vec<&str> = (t.streams.iter())
                    .filter(known)
                    .filter(of)
                    .map(|s| &*s.name)
                    .collect();
                names.sort_unstable();
                Imported::Streams {
                    node: self.cfg.id,
                    more: names.len() > PAGE,
                    names: names.into_iter().take(PAGE).map(String::from).collect(),
                }
            }
            Read::Positions(prefix, after) => {
                let past = |g: &str, s: &str| {
                    after.as_ref().is_none_or(|a| (g, s) > (&*a.0, &*a.1))
                        && s.starts_with(&*prefix)
                        && t.marks.reads(s)
                };
                let mut of: Vec<_> = (t.positions(None))
                    .filter(|x| past(&x.0.0, &x.0.1))
                    .collect();
                of.sort_unstable_by(|a, b| a.0.cmp(b.0));
                let more = of.len() > PAGE;
                let at = |(k, x): (&(String, String), &crate::table::At)| Position {
                    group: k.0.clone(),
                    stream: k.1.clone(),
                    generation: x.0.0,
                    cursor: x.0.1.wire(),
                    missed: vec![],
                };
                let of = of.into_iter().take(PAGE).map(at).collect();
                Imported::Positions { of, more }
            }
            Read::Fetch(log, from) => {
                self.fetch_for_copy(to, &log, from);
                return Ok(());
            }
            Read::Held(stream) => {
                let s = t.get(&stream);
                let floor = s.map_or(0, |s| s.floor);
                let own = s.and_then(|s| s.own.as_deref());
                let own = own.map(|o| {
                    Box::new(Control::Own {
                        stream: stream.clone(),
                        epoch: o.epoch,
                        log: o.runs.clone(),
                        batch: None,
                        gone: 0,
                        acked: o.len,
                        ckpt: o.ckpt,
                        handed: true,
                    })
                });
                let v = View::of(t, &stream, |l| (l.start, l.next));
                let held = v.as_ref().map_or(0, View::held);
                // ponytail: every log in one answer; page them as the mesh does (`after`) if a
                // stream has more writer logs than a frame names
                let run = move |segs: &_, _: &_| {
                    let mut logs = vec![];
                    if let Some(v) = &v {
                        let (recs, wants) = v.clone().records(segs)?;
                        for l in &wants {
                            let of = recs.iter().filter(|r| r.lid == l.lid);
                            // (where it begins: what is before is gone)
                            let begins = of.map(|r| r.first).min().unwrap_or(l.to);
                            logs.push(HeldLog {
                                writer: l.writer.to_string(),
                                epoch: l.epoch,
                                gone: if begins > 0 {
                                    vec![(0, begins)]
                                } else {
                                    vec![]
                                },
                                whole: l.to,
                                end: l.to,
                            });
                        }
                    }
                    Ok(answer(&Imported::Held {
                        floor,
                        logs,
                        more: false,
                        own: own.clone(),
                    }))
                };
                self.job(Who::Client(to, vec![]), held, Box::new(run));
                return Ok(());
            }
        };
        self.reply(to, answer(&said));
        Ok(())
    }
}

#[cfg(test)]
mod model {
    //! The table against `CellCopy`'s rules, step by step: a copy's batches in any order and more
    //! than once, its Settle, runs that begin and end, and retention as the leader has it drop.
    use super::*;
    use crate::op::{self, GROUP_HEAD};
    use crate::table::Limits;
    use leader0_wire::control::{Command, Level};
    use leader0_wire::proto::LogId;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    const LONG: u64 = 6;

    #[derive(Clone, Debug)]
    enum Step {
        /// A batch, of the run before the newest if `old`.
        Take(u64, bool),
        /// What is gone below `trim`.
        Settle(u64, bool),
        /// A run begins: the prefix is suspended under its token.
        Run,
        /// The operator resumes the prefix.
        Resume,
        /// Retention drops all before this entry, but what the leader leaves (`copied_from`).
        Drop,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            6 => (0..LONG, prop::bool::weighted(0.2)).prop_map(|(b, old)| Step::Take(b, old)),
            2 => (0..3u64, prop::bool::weighted(0.2)).prop_map(|(t, old)| Step::Settle(t, old)),
            1 => Just(Step::Run),
            1 => Just(Step::Resume),
            2 => Just(Step::Drop),
        ]
    }

    fn batch(first: u64) -> Bytes {
        let l = LogId {
            stream: "acme/s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&l, first, &[(first, b"e")]).unwrap()
    }

    /// The table and the reference: where the log goes on, what waits, and what readers see.
    struct Both {
        t: Table,
        idx: u64,
        run: u64,
        resumed: bool,
        next: u64,
        held: BTreeSet<u64>,
    }

    impl Both {
        /// An op of `kind`, and the batches it shows.
        fn shown(&mut self, kind: op::Kind, body: &[u8], out: &mut Vec<Rec>) -> Done {
            self.idx += 1;
            let b = entry(self.idx, kind, body);
            let o = op::op_at(&b, GROUP_HEAD).unwrap();
            let idx = self.idx;
            self.t
                .apply((idx, idx), &b, &o, 0, &mut |_, r| out.push(*r))
        }

        /// An op of `kind`; a batch of one has `ident`, as the node has it of the batch's bytes.
        fn op(&mut self, kind: op::Kind, body: &[u8], ident: u64) -> Done {
            self.idx += 1;
            let b = entry(self.idx, kind, body);
            let o = op::op_at(&b, GROUP_HEAD).unwrap();
            let idx = self.idx;
            self.t.apply((idx, idx), &b, &o, ident, &mut |_, _| {})
        }

        fn command(&mut self, c: &Command) {
            self.idx += 1;
            let c = serde_json::to_vec(c).unwrap();
            self.t
                .edition
                .apply(&c, (self.idx, self.idx))
                .unwrap()
                .unwrap();
        }

        fn suspend(&mut self, level: Option<Level>) {
            let c = Command::Suspend {
                prefixes: vec!["acme/".into()],
                level,
                token: self.run,
                take: false,
            };
            self.command(&c);
        }

        /// The reference's: what waits from `next` on shows.
        fn go_on(&mut self) {
            self.held.retain(|&b| b >= self.next);
            while self.held.remove(&self.next) {
                self.next += 1;
            }
        }

        fn take(&mut self, s: Step) {
            let (run, resumed) = (self.run, self.resumed);
            let token = |old: bool| Some(run - old as u64);
            let current = |old: bool| !old && !resumed;
            match s {
                Step::Take(first, old) => {
                    let body = [&take_head(token(old), 0, None)[..], &batch(first)].concat();
                    let got = self.op(OpKind::Copy, &body, first + 1);
                    // (rule `token`)
                    if !current(old) {
                        assert!(matches!(got, Done::Ruled(Err(_))), "{got:?}");
                        return;
                    }
                    // (rule `once`: one that is there is a duplicate)
                    let there = first < self.next || self.held.contains(&first);
                    match got {
                        Done::Duplicate => assert!(there),
                        Done::Stored(_) => assert_eq!(first, self.next),
                        Done::Waits => assert!(first > self.next && !there),
                        Done::Taken => assert!(first < self.next),
                        got => panic!("{got:?}"),
                    }
                    if first == self.next {
                        self.next += 1;
                        self.go_on();
                    } else if first > self.next {
                        self.held.insert(first);
                    }
                }
                Step::Settle(trim, old) => {
                    let with = Settle {
                        floor: 0,
                        gone: vec![("w".into(), 1, 0, trim)],
                    };
                    let of = serde_json::to_vec(&("acme/s", with)).unwrap();
                    let got = self.op(
                        OpKind::Copy,
                        &[&head(SETTLE, token(old))[..], &of].concat(),
                        0,
                    );
                    if !current(old) {
                        assert!(matches!(got, Done::Ruled(Err(_))), "{got:?}");
                        return;
                    }
                    assert!(matches!(got, Done::Committed), "{got:?}");
                    // (rule `settles`)
                    self.next = self.next.max(trim);
                    self.go_on();
                }
                Step::Run => {
                    self.run += 1;
                    self.resumed = false;
                    self.suspend(Some(Level::Reads));
                }
                Step::Resume => {
                    self.resumed = true;
                    self.suspend(None);
                }
                Step::Drop => {
                    // (as the leader has it: rule `waits`)
                    let to = (self.idx + 1)
                        .min(self.t.copied_from(u64::MAX, &|_| true).unwrap_or(u64::MAX));
                    let b = serde_json::to_vec(&(to, Limits::default())).unwrap();
                    assert!(matches!(self.op(OpKind::Drop, &b, 0), Done::Committed));
                    // (rule `lets_go`: all that waited is older)
                    if self.resumed {
                        self.held.clear();
                    }
                }
            }
        }

        /// The table has what the reference has.
        fn same(&self) {
            let s = self.t.get("acme/s");
            let l = s.and_then(|s| s.logs.iter().find(|l| *l.writer == *"w"));
            let next = l.map_or(0, |l| l.next);
            let held: BTreeSet<u64> =
                l.map_or(BTreeSet::new(), |l| l.held.keys().copied().collect());
            assert_eq!((next, &held), (self.next, &self.held));
        }
    }

    /// Entry `idx` of one op.
    fn entry(idx: u64, kind: op::Kind, body: &[u8]) -> Vec<u8> {
        let mut b = idx.to_le_bytes().to_vec();
        op::put(&mut b, kind, 0, 0, &[body]);
        b
    }

    fn table() -> Both {
        let mut t = Table::new(0);
        t.edition = Box::default();
        let mut both = Both {
            t,
            idx: 0,
            run: 1,
            resumed: false,
            next: 0,
            held: BTreeSet::new(),
        };
        both.suspend(Some(Level::Reads));
        both
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]
        /// Why: the table is what `CellCopy` says after every step: a request of a run that is
        /// over changes nothing, what waits stays while the run lasts though retention runs, and
        /// goes once it was resumed; a batch is stored once.
        #[test]
        fn a_copy_s_requests_do_to_the_table_what_the_model_says(steps in prop::collection::vec(step(), 1..60)) {
            let mut both = table();
            for s in steps {
                both.take(s);
                both.same();
            }
        }
    }

    fn junk() -> impl Strategy<Value = (u8, Vec<u8>)> {
        // (shorter than a batch's head after a TAKE's: no request of this length reads)
        (0..6u8, prop::collection::vec(any::<u8>(), 0..40))
    }

    proptest! {
        /// Why: a request the cell cannot read is refused whatever its bytes, and changes nothing.
        #[test]
        fn a_copy_s_request_that_does_not_read_is_refused((what, rest) in junk()) {
            let mut both = table();
            let body = [&head(what, Some(both.run))[..], &rest].concat();
            prop_assert!(stream_of(&body).is_none() || what == TAKE);
            let got = both.op(OpKind::Copy, &body, 0);
            prop_assert!(matches!(got, Done::Ruled(Err(_))), "{:?}", got);
            prop_assert!(both.t.get("acme/s").is_none());
            // (nor one shorter than its own head)
            let got = both.op(OpKind::Copy, &body[..what as usize], 0);
            prop_assert!(matches!(got, Done::Ruled(Err(_))), "{:?}", got);
        }
    }

    /// An owned stream's copy of `acme/s`: its owner at `epoch`, whose log of that epoch begins
    /// at `start`.
    fn own(epoch: u64, start: u64) -> Vec<u8> {
        let c = Control::Own {
            stream: "acme/s".into(),
            epoch,
            log: vec![(epoch, start)],
            batch: None,
            gone: 0,
            acked: start,
            ckpt: None,
            handed: false,
        };
        serde_json::to_vec(&c).unwrap()
    }

    /// Why: each request says which stream's row it changes, as the log's segments keep it.
    #[test]
    fn a_copy_s_request_names_its_stream() {
        let with = Settle::default();
        let settle = serde_json::to_vec(&("acme/s", with)).unwrap();
        let take = [&take_head(None, 0, None)[..], &batch(3)].concat();
        let p = Position {
            group: "g".into(),
            stream: "acme/s".into(),
            generation: 1,
            cursor: vec![],
            missed: vec![],
        };
        for (what, of) in [
            (TAKE, &take[9..]),
            (SETTLE, &settle[..]),
            (OWN, &own(1, 0)[..]),
        ] {
            let b = [&head(what, None)[..], of].concat();
            assert_eq!(stream_of(&b).as_deref(), Some("acme/s"), "{what}");
        }
        let commit = [&head(COMMIT, None)[..], &serde_json::to_vec(&p).unwrap()].concat();
        assert_eq!(stream_of(&commit), None);
        assert_eq!(stream_of(&head(OWN, None)), None);
    }

    /// Why: an owned stream's copy shows what waited below its owner's run, takes no older owner
    /// over a newer one, and a request of a run that is over changes nothing.
    #[test]
    fn an_owned_stream_s_copy_shows_what_waited_below_its_owner_s_run() {
        let mut both = table();
        let token = Some(both.run);
        let l = LogId {
            stream: "acme/s".into(),
            writer: OWNER.into(),
            epoch: 2,
        };
        let b = Batch::encode(&l, 5, &[(5, b"e")]).unwrap();
        let take = [&take_head(token, 0, None)[..], &b].concat();
        assert!(matches!(both.op(OpKind::Copy, &take, 6), Done::Waits));
        let stale = [&head(OWN, Some(both.run + 1))[..], &own(2, 5)].concat();
        assert!(matches!(
            both.op(OpKind::Copy, &stale, 0),
            Done::Ruled(Err(_))
        ));
        let ok = [&head(OWN, token)[..], &own(2, 5)].concat();
        assert!(matches!(both.op(OpKind::Copy, &ok, 0), Done::Committed));
        let next = |t: &Table| t.get("acme/s").unwrap().logs[0].next;
        assert_eq!(next(&both.t), 6);
        // (an older owner's: nothing of it is taken)
        let older = [&head(OWN, token)[..], &own(1, 9)].concat();
        assert!(matches!(both.op(OpKind::Copy, &older, 0), Done::Committed));
        assert_eq!(both.t.get("acme/s").unwrap().own.as_ref().unwrap().epoch, 2);
        let at = Position {
            group: "g".into(),
            stream: "acme/s".into(),
            generation: 1,
            cursor: vec![],
            missed: vec![],
        };
        let commit = serde_json::to_vec(&at).unwrap();
        let stale = [&head(COMMIT, Some(both.run + 1))[..], &commit].concat();
        assert!(matches!(
            both.op(OpKind::Copy, &stale, 0),
            Done::Ruled(Err(_))
        ));
    }

    /// Why: a Settle's floor drops the logs of older epochs and keeps the newer ones'.
    #[test]
    fn a_settle_s_floor_drops_the_older_epochs_logs_only() {
        let mut both = table();
        let token = Some(both.run);
        for epoch in [1, 3] {
            let l = LogId {
                stream: "acme/s".into(),
                writer: "w".into(),
                epoch,
            };
            let b = Batch::encode(&l, 0, &[(0, b"e")]).unwrap();
            let take = [&take_head(token, 0, None)[..], &b].concat();
            assert!(matches!(
                both.op(OpKind::Copy, &take, epoch),
                Done::Stored(_)
            ));
        }
        let with = Settle {
            floor: 2,
            gone: vec![("w".into(), 1, 0, 9)],
        };
        let of = serde_json::to_vec(&("acme/s", with)).unwrap();
        let settle = [&head(SETTLE, token)[..], &of].concat();
        assert!(matches!(both.op(OpKind::Copy, &settle, 0), Done::Committed));
        let s = both.t.get("acme/s").unwrap();
        let epochs: Vec<u64> = s.logs.iter().map(|l| l.epoch).collect();
        assert_eq!((s.floor, epochs), (2, vec![3]));
    }

    /// Why: a delete's floor is an epoch that is kept: its batches are taken and shown, and what
    /// a Settle says is gone of it goes on; an older epoch's are refused. An owner's copy of that
    /// epoch is taken, a later copy of the same owner's too.
    #[test]
    fn a_copy_s_floor_epoch_is_kept_and_the_older_refused() {
        let mut both = table();
        let token = Some(both.run);
        let b = |w: &str, epoch, first| {
            let l = LogId {
                stream: "acme/s".into(),
                writer: w.into(),
                epoch,
            };
            let b = Batch::encode(&l, first, &[(first, b"e")]).unwrap();
            [&take_head(token, 0, None)[..], &b].concat()
        };
        assert!(matches!(
            both.op(OpKind::Copy, &b("w", 2, 0), 1),
            Done::Stored(0)
        ));
        assert!(matches!(
            both.op(OpKind::Copy, &b("w", 2, 2), 3),
            Done::Waits
        ));
        let with = Settle {
            floor: 2,
            gone: vec![("w".into(), 2, 1, 2)],
        };
        let of = serde_json::to_vec(&("acme/s", with)).unwrap();
        let settle = [&head(SETTLE, token)[..], &of].concat();
        assert!(!Table::has_copy(&entry(1, OpKind::Copy, &settle)));
        let mut out = vec![];
        assert!(matches!(
            both.shown(OpKind::Copy, &settle, &mut out),
            Done::Committed
        ));
        // (shown at the Settle's entry)
        assert_eq!((out.len(), out[0].first, out[0].seen), (1, 2, both.idx));
        let s = both.t.get("acme/s").unwrap();
        assert_eq!((s.floor, s.logs.len(), s.logs[0].next), (2, 1, 3));
        assert!(matches!(
            both.op(OpKind::Copy, &b("w", 2, 3), 4),
            Done::Stored(3)
        ));
        assert!(matches!(
            both.op(OpKind::Copy, &b("w", 1, 0), 5),
            Done::Ruled(Err(_))
        ));
        // (an owner's at the floor's epoch, its length its own log's, not another writer's)
        assert!(matches!(
            both.op(OpKind::Copy, &b(OWNER, 2, 0), 6),
            Done::Stored(0)
        ));
        let mine = |t: &Table| t.get("acme/s").unwrap().own.clone().unwrap();
        let owns = |ckpt| {
            let c = Control::Own {
                stream: "acme/s".into(),
                epoch: 2,
                log: vec![(2, 0)],
                batch: None,
                gone: 0,
                acked: 0,
                ckpt,
                handed: false,
            };
            [&head(OWN, token)[..], &serde_json::to_vec(&c).unwrap()].concat()
        };
        assert!(matches!(
            both.op(OpKind::Copy, &owns(Some(1)), 0),
            Done::Committed
        ));
        assert_eq!((mine(&both.t).epoch, mine(&both.t).len), (2, 1));
        assert!(matches!(
            both.op(OpKind::Copy, &owns(Some(5)), 0),
            Done::Committed
        ));
        assert_eq!(mine(&both.t).ckpt, Some(5));
    }

    /// Why: a copied batch keeps the time it was written at, which readers by time and retention
    /// by age go by: no later than the node's now, and one of no known time is of now.
    #[test]
    fn a_copied_batch_keeps_its_time_no_later_than_now() {
        let mut both = table();
        let token = Some(both.run);
        both.idx = 1000;
        let take = |ms, first| [&take_head(token, ms, None)[..], &of("w", first)].concat();
        let mut out = vec![];
        both.shown(OpKind::Copy, &take(0, 0), &mut out);
        // (the table's now is its entry's)
        assert_eq!(out[0].accept_ms, both.idx);
        both.shown(OpKind::Copy, &take(1 << 40, 1), &mut out);
        assert_eq!(out[1].accept_ms, both.idx);
        // (and a writer's keep is an owner's only)
        let keep = [&take_head(token, 0, Some(1))[..], &of("w", 2)].concat();
        both.op(OpKind::Copy, &keep, 3);
        assert!(both.t.get("acme/s").unwrap().own.is_none());
    }

    /// Why: an op of a copy's that is not known to be done, or not done, says why to the copier,
    /// and one that is done says nothing; so does a copied batch the log had already.
    #[test]
    fn a_copy_s_op_that_is_not_done_says_why() {
        let ruled = Done::Ruled(Err("no".into()));
        let refused = Done::Refused(crate::table::Refusal::Malformed);
        assert_eq!(not_done(None, "lost").as_deref(), Some("lost"));
        assert_eq!(not_done(Some(&ruled), "lost").as_deref(), Some("no"));
        assert!(
            not_done(Some(&refused), "")
                .unwrap()
                .starts_with("refused: ")
        );
        assert_eq!(not_done(Some(&Done::Committed), "lost"), None);
        let conflict = not_same(&Ok(Got::Same(Some(false))));
        assert!(conflict.unwrap().ends_with("conflict"));
        assert_eq!(not_same(&Ok(Got::Same(Some(true)))), None);
        assert_eq!(
            not_same(&Err(anyhow::anyhow!("gone"))).as_deref(),
            Some("gone")
        );
    }

    /// A batch of writer `w` of `acme/s`.
    fn of(w: &str, first: u64) -> Bytes {
        let l = LogId {
            stream: "acme/s".into(),
            writer: w.into(),
            epoch: 1,
        };
        Batch::encode(&l, first, &[(first, b"e")]).unwrap()
    }

    /// Why: under a suspension, only a copy's batch that waits holds retention back till the
    /// prefix is resumed; a client's from before the suspension goes when retention comes to it,
    /// as it would in any stream, so a writer that died at a gap does not keep the log for ever.
    #[test]
    fn under_a_suspension_only_a_copy_s_waiting_batches_hold_retention_back() {
        let mut both = table();
        both.suspend(None);
        // (a batch of a writer's from before the suspension, which `by_copy` says is no copy's)
        let early = [&take_head(None, 0, None)[..], &of("c", 2)].concat();
        assert!(matches!(both.op(OpKind::Copy, &early, 3), Done::Waits));
        let client = both.idx;
        both.run += 1;
        both.suspend(Some(Level::Reads));
        let take = [&take_head(Some(both.run), 0, None)[..], &of("w", 4)].concat();
        assert!(matches!(both.op(OpKind::Copy, &take, 5), Done::Waits));
        let copy = both.idx;
        let by_copy = |r: &Rec| r.idx == copy;
        // (what the leader reads: the op its entry has there)
        let held = |w: &str| {
            let s = both.t.get("acme/s").unwrap();
            let l = s.logs.iter().find(|l| *l.writer == *w).unwrap();
            *l.held.values().next().unwrap()
        };
        let (r, c) = (held("w"), held("c"));
        assert!(Table::by_copy(&entry(copy, OpKind::Copy, &take), &r));
        assert!(!Table::by_copy(
            &entry(copy, OpKind::Append, &of("w", 4)),
            &r
        ));
        let elsewhere = Rec {
            off: c.off + 1,
            ..c
        };
        assert!(!Table::by_copy(
            &entry(copy, OpKind::Copy, &take),
            &elsewhere
        ));
        assert!(!Table::by_copy(b"no entry", &r));
        assert!(Table::has_copy(&entry(copy, OpKind::Copy, &take)));
        assert!(!Table::has_copy(&entry(copy, OpKind::Append, &of("w", 4))));
        let settle = [&head(SETTLE, None)[..], b"{}"].concat();
        assert!(!Table::has_copy(&entry(copy, OpKind::Copy, &settle)));
        // (patience passed for both: only the copy's is kept)
        assert_eq!(both.t.copied_from(u64::MAX, &by_copy), Some(copy));
        // (in patience too, the client's is not kept)
        assert_eq!(both.t.copied_from(client, &by_copy), Some(copy));
        both.suspend(None);
        assert_eq!(both.t.copied_from(u64::MAX, &by_copy), None);
    }

    /// Why: a stream's batches of a copy's that wait are kept together while the newest of them
    /// came within patience: a copy that goes on sending a stream's batches, of any of its
    /// writers, keeps those it sent first till its Settle, however long the stream takes to send.
    /// A client's are kept by none of it: they go at retention, as the operator's age and size say.
    #[test]
    fn a_stream_s_waiting_batches_of_a_copy_are_kept_while_its_newest_came_in_patience() {
        let mut both = table();
        both.suspend(None);
        let take = |w, first| [&take_head(None, 0, None)[..], &of(w, first)].concat();
        assert!(matches!(
            both.op(OpKind::Copy, &take("a", 2), 3),
            Done::Waits
        ));
        let first = both.idx;
        // (an entry of another's between them)
        both.command(&Command::Suspend {
            prefixes: vec!["other/".into()],
            level: Some(Level::Writes),
            token: 9,
            take: false,
        });
        assert!(matches!(
            both.op(OpKind::Copy, &take("b", 4), 5),
            Done::Waits
        ));
        let newest = both.idx;
        let (copy, client) = (|_: &Rec| true, |_: &Rec| false);
        assert_eq!(both.t.copied_from(newest, &copy), Some(first));
        assert_eq!(both.t.copied_from(newest + 1, &copy), None);
        assert_eq!(both.t.copied_from(newest, &client), None);
        // (nor only what waits: a copy that goes on with a writer's log that has no gap)
        assert!(matches!(
            both.op(OpKind::Copy, &take("c", 0), 1),
            Done::Stored(0)
        ));
        let shown = both.idx;
        let at = |idx| move |i: u64| i == idx;
        let fresh = both.t.copied_from_by(shown, &copy, &at(shown));
        assert_eq!(fresh, Some(first));
        assert_eq!(both.t.copied_from_by(shown, &copy, &at(0)), None);
        // (a suspension of no copy's run, of two runs' at once, keeps nothing longer)
        both.run += 1;
        both.suspend(Some(Level::Reads));
        assert_eq!(both.t.copied_from(u64::MAX, &copy), Some(first));
        let c = Command::Suspend {
            prefixes: vec!["acme/s".into()],
            level: Some(Level::Reads),
            token: both.run + 1,
            take: false,
        };
        both.command(&c);
        assert_eq!(both.t.copied_from(u64::MAX, &copy), None);
    }

    /// Why: the batches that a Settle shows are each no older than the one before them, though
    /// they came out of their order.
    #[test]
    fn what_a_settle_shows_is_in_the_order_of_time() {
        let mut both = table();
        let token = Some(both.run);
        for first in [3, 2] {
            let take = [&take_head(token, 0, None)[..], &of("a", first)].concat();
            assert!(matches!(
                both.op(OpKind::Copy, &take, first + 1),
                Done::Waits
            ));
        }
        let with = Settle {
            floor: 0,
            gone: vec![("a".into(), 1, 0, 2)],
        };
        let of = serde_json::to_vec(&("acme/s", with)).unwrap();
        let settle = [&head(SETTLE, token)[..], &of].concat();
        let mut shown = vec![];
        let got = both.shown(OpKind::Copy, &settle, &mut shown);
        assert!(matches!(got, Done::Committed));
        let times: Vec<u64> = shown.iter().map(|r| r.accept_ms).collect();
        assert!(times.len() == 2 && times[0] <= times[1], "{times:?}");
    }

    /// Why: a batch that a Settle shows is no older than what readers see before it in the
    /// stream, as a client's that waited is: readers that walk back from the stream's newest by
    /// time stop at none that is younger than one after it.
    #[test]
    fn a_batch_a_settle_shows_is_no_older_than_the_stream_s_newest() {
        let mut both = table();
        let token = Some(both.run);
        let take = [&take_head(token, 0, None)[..], &of("a", 2)].concat();
        assert!(matches!(both.op(OpKind::Copy, &take, 3), Done::Waits));
        let take = [&take_head(token, 0, None)[..], &of("b", 0)].concat();
        assert!(matches!(both.op(OpKind::Copy, &take, 1), Done::Stored(0)));
        let with = Settle {
            floor: 0,
            gone: vec![("a".into(), 1, 0, 2)],
        };
        let of = serde_json::to_vec(&("acme/s", with)).unwrap();
        let settle = [&head(SETTLE, token)[..], &of].concat();
        assert!(matches!(both.op(OpKind::Copy, &settle, 0), Done::Committed));
        let s = both.t.get("acme/s").unwrap();
        let at = |w: &str| {
            let l = s.logs.iter().find(|l| *l.writer == *w).unwrap();
            both.t.counted(l.newest.idx, l.newest.accept_ms)
        };
        assert!(at("a") >= at("b"), "{} {}", at("a"), at("b"));
    }

    /// Why: a copy's batch that is refused changes nothing, an owned stream's checkpoint neither.
    #[test]
    fn a_refused_batch_of_a_copy_keeps_no_checkpoint() {
        let mut both = table();
        let token = Some(both.run);
        let l = LogId {
            stream: "acme/s".into(),
            writer: OWNER.into(),
            epoch: 2,
        };
        let one = Batch::encode(&l, 5, &[(5, b"e")]).unwrap();
        let take = [&take_head(token, 0, None)[..], &one].concat();
        assert!(matches!(both.op(OpKind::Copy, &take, 6), Done::Waits));
        let other = Batch::encode(&l, 5, &[(5, b"f")]).unwrap();
        let take = [&take_head(token, 0, Some(1))[..], &other].concat();
        assert!(matches!(
            both.op(OpKind::Copy, &take, 7),
            Done::Ruled(Err(_))
        ));
        assert_eq!(both.t.get("acme/s").unwrap().own, None);
    }

    /// Why: the last run of a copy, all of whose requests are applied, leaves readers every batch
    /// it sent, though retention ran between its batches and its Settle (`Lost` of `CellCopy`).
    #[test]
    fn a_copy_s_last_run_leaves_every_batch_it_sent_though_retention_ran() {
        let mut both = table();
        for b in [5, 3, 4, 2] {
            both.take(Step::Take(b, false));
            both.take(Step::Drop);
        }
        assert!(both.t.copied_from(u64::MAX, &|_| true).is_some());
        both.take(Step::Settle(2, false));
        both.same();
        assert_eq!((both.next, both.held.len()), (6, 0));
        assert_eq!(both.t.copied_from(u64::MAX, &|_| true), None);
    }
}
