//! What each tenant may have in the cell's log (`log_shares`): the log is one, and `retention_bytes` drops the
//! oldest of it, whoever wrote that. So each has a share, all of them fit in it together, and who is at
//! its own is refused by name. (`crates/models/src/cell_share.rs`; the rules' names are its.)
//!
//! What is counted is what a write takes of the disk, not its events alone, and till its segment is
//! dropped, not till it is past its age: its room is free for nobody before.
use crate::op::{self, Head, Kind, Op};
use crate::seg;
use anyhow::{Context, Result, ensure};
use leader0_export::config::NodeConfig;
use leader0_wire::proto::MAX_BATCH_BYTES;
use leader0_wire::serve::reaches;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

/// What an entry takes past its ops: its record's head and key in the log, and the group's.
pub const ENTRY: u64 = 104;
/// What a batch takes past its bytes: its op's head, or its record and its place where streams keep it, which
/// is more. (So none counts for more once the log's segment is gone.)
const BATCH: u64 = (seg::REC + seg::DIR) as u64;
/// What a refusal takes: its op's head, a share's number, and the kind of what is refused.
const FULL: u64 = op::OP_HEAD as u64 + 9;

/// What the command and the record of a delete take past the names in them.
const TOLD: u64 = 512;

/// Bytes, by prefix. What no share's prefix reaches is under "", the rest.
pub type Bytes = BTreeMap<String, u64>;

/// The bytes that each prefix of streams may have, and all others together.
#[derive(Debug, PartialEq, Eq)]
pub struct Shares {
    of: Bytes,
    lens: BTreeSet<usize>,
    rest: u64,
    /// What is counted together, and is free once all of it is dropped.
    piece: u64,
}

impl Default for Shares {
    fn default() -> Shares {
        Shares::new(Bytes::new(), u64::MAX, u64::MAX)
    }
}

impl Shares {
    pub fn new(of: Bytes, rest: u64, piece: u64) -> Shares {
        let lens = of.keys().map(String::len).collect();
        Shares {
            of,
            lens,
            rest,
            piece,
        }
    }

    /// `log_shares`, refused where it would not hold what it promises (rules `sum`, `rest`).
    pub fn of(cfg: &NodeConfig, of: Bytes) -> Result<Shares> {
        let segment = cfg.segment_size;
        if of.is_empty() {
            let writers = cfg.tokens.iter().filter(|t| t.write).count();
            if writers > 1 && cfg.retention_bytes.is_some() {
                eprintln!(
                    "{writers} tokens write to one log and it has no log_shares: retention_bytes \
                     drops the oldest of it, so one that writes much has what the others wrote dropped"
                );
            }
            return Ok(Shares::new(of, u64::MAX, segment / 4));
        }
        let cap = cfg.retention_bytes;
        let cap = cap.context("log_shares are parts of retention_bytes, which is not set")?;
        ensure!(
            cfg.retention_ms.is_some(),
            "log_shares with no retention_ms: who came to its share would never have room again, for nothing \
             drops what is within the shares but its age"
        );
        // (the open segment, one that another node of the cell cut elsewhere; and what is no tenant's:
        // the cell's own entries, and records of a log that another leader's took the place of)
        let most = (cap - cap / 8).saturating_sub(2 * segment);
        // (the open segment is dropped by no age, and ends once it has a segment of what is counted, and
        // an entry: who had all of its share in it would write no more)
        let least = 3 * segment;
        for (p, n) in &of {
            ensure!(!p.is_empty(), "log_shares: a prefix is empty");
            ensure!(
                *n >= least,
                "log_shares.{p} is {n} bytes: a share is three segments at least ({least} bytes)"
            );
        }
        // (a stream is of the longest that reaches it: who may write to the shorter would fill the other's)
        let mut within = of.keys().flat_map(|p| of.keys().map(move |q| (p, q)));
        if let Some((p, q)) = within.find(|(p, q)| p != q && q.starts_with(p.as_str())) {
            anyhow::bail!(
                "log_shares.{q} is within log_shares.{p}: a share's prefix is in none other"
            );
        }
        let sum = of.values().fold(0u64, |a, n| a.saturating_add(*n));
        ensure!(
            sum.saturating_add(least) <= most,
            "log_shares come to {sum} bytes, and {} is the most: retention_bytes ({cap}) less an \
             eighth and two segments for the log itself, and three for streams of no share",
            most.saturating_sub(least)
        );
        let shares = Shares::new(of, most - sum, segment / 4);
        // (one that only reads too: it commits positions)
        for p in cfg.tokens.iter().flat_map(|t| &t.prefixes) {
            ensure!(
                shares.covers(p),
                "a token is of {p} and log_shares has no share for it: each tenant has one once any has"
            );
        }
        Ok(shares)
    }

    /// Whether all that a prefix reaches is of a share.
    pub fn covers(&self, p: &str) -> bool {
        let of = |p: &str| {
            let within =
                |s: &String| p == s || reaches(s, p, true) || p.starts_with(&format!("{s}/"));
            self.of.keys().any(within)
        };
        self.none() || of(p) || routed(p).is_some_and(of)
    }

    /// Whose the stream is: the longest prefix that reaches it, or the tenant's whose the router's is.
    fn who(&self, stream: &str) -> &str {
        let of = |s: &str| {
            let mine = ends(&self.lens, s).filter_map(|i| self.of.get_key_value(&s[..i]));
            mine.last().map(|(p, _)| &**p)
        };
        of(stream).or_else(|| of(routed(stream)?)).unwrap_or("")
    }

    /// Whether `who` has room for `n` more, of an op of `kind` that begins with `b`; `has` is what there is under
    /// a name. The last sixteenth is for all but batches that clients write: a reader's position is not refused because its
    /// tenant wrote much, nor what is moved here, nor an owner's checkpoint, with which what the one before it kept goes. And a
    /// delete, which makes room, and a claim, which comes before a checkpoint, have a sixteenth past the
    /// share (rule `apart`): neither is ever kept, so that one empties with age whatever is.
    fn fits(&self, who: &str, kind: Kind, b: &[u8], has: impl Fn(&str) -> u64, n: u64) -> bool {
        let all = self.of.get(who).copied().unwrap_or(self.rest);
        let most = match kind {
            Kind::Own if b.get(8).is_some_and(|&c| c != 0) => all,
            Kind::Append | Kind::Own => all - all / 16,
            Kind::Delete | Kind::Recorded | Kind::Claim if has(&apart(who)) + n <= all / 16 => {
                return true;
            }
            // (whoever only reads writes these, and must not take the writers' room)
            Kind::Commit if has(&places(who)) + n > all / 4 => return false,
            _ => all,
        };
        has(who) + n <= most
    }

    /// Whether there are none, and nobody is refused.
    pub fn none(&self) -> bool {
        self.of.is_empty()
    }

    /// Each prefix and what it may have, by their numbers, and the rest last. Nothing if there are none.
    pub fn all(&self) -> impl Iterator<Item = (&str, u64)> {
        let rest = (!self.none()).then_some(("", self.rest));
        self.of.iter().map(|(p, n)| (&**p, *n)).chain(rest)
    }

    /// The number of a share in the log, for whoever is refused by it. (Of its name, not its place among them:
    /// a node may be given another tenant's before the rest are.)
    pub fn number(who: &str) -> u64 {
        xxhash_rust::xxh3::xxh3_64(who.as_bytes())
    }

    fn numbered(&self, number: u64) -> Option<(&str, u64)> {
        let mut all = self.of.iter().map(|(p, n)| (&**p, *n));
        let rest = ("", self.rest);
        all.find(|(p, _)| Shares::number(p) == number)
            .or_else(|| (number == Shares::number("")).then_some(rest))
    }

    /// Why a write is refused, by the name of its tenant.
    pub fn refused(&self, number: u64) -> String {
        let (who, most) = match self.numbered(number) {
            Some(("", n)) => ("what is no tenant's".into(), n.to_string()),
            Some((p, n)) => (format!("tenant {p}"), n.to_string()),
            None => (
                "the stream's tenant, which has none here,".into(),
                "some".into(),
            ),
        };
        format!(
            "{who} is at its share of {most} bytes of the log, or its readers' positions at a quarter of it: there is \
             room again once its oldest \
             segments are past their age and dropped, and for what its streams keep past that once \
             they are deleted or have a newer checkpoint"
        )
    }
}

/// What a stream of the router's, or a prefix of them, has after its `_route/`: a tenant's name first.
fn routed(name: &str) -> Option<&str> {
    name.strip_prefix("_route/").filter(|n| !n.is_empty())
}

/// How long a prefix that reaches `stream` may be, of those with these lengths, the shortest first.
fn ends(lens: &BTreeSet<usize>, stream: &str) -> impl Iterator<Item = usize> {
    let b = stream.as_bytes();
    let part = |i: usize| b.get(i).is_some_and(|c| b"/.".contains(c));
    let ends = move |&i: &usize| i == 0 || i == b.len() || part(i) || part(i - 1);
    lens.range(..=b.len()).copied().filter(ends)
}

/// The stream that an op of a client's writes to: none for the cell's own.
fn stream(kind: Kind, body: &[u8]) -> Option<Cow<'_, str>> {
    let head = |at| Some(Head::of(body.get(at..)?)?.stream);
    let name = match kind {
        Kind::Append => head(0)?,
        Kind::Own => head(9)?,
        Kind::Delete | Kind::Claim => std::str::from_utf8(body.get(8..)?).ok()?,
        Kind::Recorded => {
            let (kind, len) = (Kind::Recorded, body.len());
            let o = Op {
                kind,
                origin: 0,
                tag: 0,
                at: 0,
                len,
                whole: false,
                tier: false,
            };
            return stream(Kind::Delete, &body[op::recorded(body, &o)?.1.at..])
                .map(|s| s.into_owned().into());
        }
        // (a move is one tenant's)
        Kind::Import => crate::mv::import(body)?.2.first()?.stream,
        Kind::Commit => {
            type Position = (IgnoredAny, String, IgnoredAny, IgnoredAny);
            return Some(serde_json::from_slice::<Position>(body).ok()?.1.into());
        }
        _ => return None,
    };
    Some(name.into())
}

/// What an op of `kind`, or a write that is to be one, takes: `body`, whose stream it names, after `head`.
fn takes(kind: Kind, head: usize, body: &[u8]) -> u64 {
    let len = (head + body.len()) as u64;
    let more = match kind {
        // (each batch of it is kept as one)
        Kind::Import => {
            let of = crate::mv::import(body).unwrap_or_default().2;
            let recs = of.iter().map(|c| c.recs.len()).sum::<usize>();
            (recs * seg::REC + of.len() * seg::DIR) as u64
        }
        _ => 0,
    };
    past(kind, len) + len + more
}

/// What an op of `kind` takes past its `len` bytes, and past what an import's batches do.
pub fn past(kind: Kind, len: u64) -> u64 {
    match kind {
        Kind::Append | Kind::Own | Kind::Import => BATCH,
        // (and what is logged before it, `edition::State::before`, and the record of it, that the cell writes
        // for it: an entry each, which name the stream too, in JSON)
        Kind::Delete | Kind::Recorded => op::OP_HEAD as u64 + 2 * (ENTRY + 6 * len) + BATCH + TOLD,
        _ => op::OP_HEAD as u64,
    }
}

/// The ops of an entry, or of a group that is to be one, each with whose share it is of (none: the
/// cell's own, for which `Shares::of` leaves room), what it takes, and the kind that it is counted as.
fn costs<'a>(shares: &'a Shares, b: &[u8]) -> Vec<(Op, Option<&'a str>, u64, Kind)> {
    let ops = op::ops(b, op::GROUP_HEAD).unwrap_or_default();
    let entry = ENTRY.div_ceil(ops.len().max(1) as u64);
    let of = |o: Op| {
        let b = &b[o.at..o.at + o.len];
        let who = match o.kind {
            // (a refusal is of who is refused, and counted as what is, or the log would fill with them)
            Kind::Full => op::u64_at(b, 0).map(|n| shares.numbered(n).map_or("", |s| s.0)),
            k => stream(k, b).map(|s| shares.who(&s)),
        };
        let n = takes(o.kind, 0, b) + entry;
        let kind = match o.kind {
            Kind::Full => b.get(8).and_then(|&k| Kind::of(k)).unwrap_or(o.kind),
            k => k,
        };
        (o, who, n, kind)
    };
    ops.into_iter().map(of).collect()
}

/// The name that what `who` may have past its share is counted by, besides.
fn apart(who: &str) -> String {
    format!("\0{who}")
}

/// And the one that the positions of its readers are counted by.
fn places(who: &str) -> String {
    format!("\u{1}{who}")
}

/// An op of `who`'s.
fn charge(to: &mut Bytes, kind: Kind, who: &str, n: u64) {
    add(to, who, n);
    if kind == Kind::Commit {
        add(to, &places(who), n);
    }
    if matches!(kind, Kind::Delete | Kind::Recorded | Kind::Claim) {
        add(to, &apart(who), n);
    }
}

fn add(to: &mut Bytes, who: &str, n: u64) {
    match to.get_mut(who) {
        Some(had) => *had += n,
        None => _ = to.insert(who.into(), n),
    }
}

/// The bytes of all: without what is counted by a second name.
fn all_of(of: &Bytes) -> u64 {
    let own = |w: &&String| !w.starts_with(['\0', '\u{1}']);
    of.keys().filter(own).filter_map(|w| of.get(w)).sum()
}

/// What the log has of each tenant's, by the entries applied here.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Count {
    #[serde(skip)]
    pub shares: Arc<Shares>,
    /// Pieces of the log, each with its last entry.
    // ponytail: some hundred bytes a tenant and piece in a snapshot, and a piece is a quarter of a segment;
    // larger pieces if many tenants share many segments
    pieces: VecDeque<(u64, Arc<Bytes>)>,
    /// What streams keep of what was dropped, on this disk (rule `counts_kept`).
    pub kept: Bytes,
    /// The pieces' sum.
    #[serde(skip)]
    sum: Bytes,
    /// The last piece's bytes.
    #[serde(skip)]
    last: u64,
}

impl Count {
    /// As a snapshot had it, by the shares of now. (What a tenant wrote before it had one counts as it
    /// did, till it is dropped. A log that had no shares counted nothing, so the first time shares
    /// come on only what the log takes after this node's snapshot is counted.)
    pub fn read(self, shares: Arc<Shares>) -> Count {
        let mut sum = Bytes::new();
        let all = self.pieces.iter().flat_map(|p| &*p.1);
        all.for_each(|(who, n)| add(&mut sum, who, *n));
        let last = self.pieces.back().map_or(0, |p| all_of(&p.1));
        Count {
            shares,
            sum,
            last,
            ..self
        }
    }

    /// With this kept, and no more.
    pub fn keeping(self, kept: Bytes) -> Count {
        Count { kept, ..self }
    }

    /// Entry `idx` is applied: what it takes of its tenants' shares. Nothing when there are no
    /// shares: nobody is refused, and the snapshot holds no pieces.
    pub fn add(&mut self, idx: u64, b: &[u8]) -> u64 {
        if self.shares.none() {
            return 0;
        }
        if self.pieces.is_empty() || self.last >= self.shares.piece {
            self.pieces.push_back((idx, Arc::default()));
            self.last = 0;
        }
        let (shares, mut takes) = (self.shares.clone(), 0);
        if let Some((to, of)) = self.pieces.back_mut() {
            (*to, takes) = (idx, 0);
            let of = Arc::make_mut(of);
            for (_, who, n, kind) in costs(&shares, b) {
                let Some(who) = who else { continue };
                charge(of, kind, who, n);
                charge(&mut self.sum, kind, who, n);
                takes += n;
            }
        }
        self.last += takes;
        takes
    }

    /// The log's segments before entry `oldest` are gone from this disk (rule `till_dropped`).
    pub fn dropped(&mut self, oldest: u64) {
        while let Some((_, of)) = self.pieces.pop_front_if(|p| p.0 < oldest) {
            for (who, n) in &*of {
                if let Some(had) = self.sum.get_mut(who) {
                    *had -= n;
                }
            }
        }
        self.sum.retain(|_, n| *n > 0);
    }

    /// A stream's `n` bytes are kept.
    pub fn keep(kept: &mut Bytes, shares: &Shares, stream: &str, n: u64) {
        add(kept, shares.who(stream), n);
    }

    /// The bytes of `who`'s.
    pub fn of(&self, who: &str) -> u64 {
        let of = [&self.sum, &self.kept];
        of.iter().filter_map(|of| of.get(who)).sum()
    }

    /// Whose a write is, of a `body` after its head: nobody's if there are no shares or it is the cell's own, and
    /// "" if none is its stream's.
    pub fn whose(&self, kind: Kind, body: &[u8]) -> Option<&str> {
        if self.shares.none() {
            return None;
        }
        let s = match kind {
            Kind::Own | Kind::Append => Head::of(body).map(|h| h.stream.into()),
            Kind::Delete | Kind::Recorded | Kind::Claim => {
                std::str::from_utf8(body).ok().map(Cow::from)
            }
            _ => stream(kind, body),
        }?;
        Some(self.shares.who(&s))
    }

    /// Whether a write is over its tenant's share by what is applied here: the number to refuse it by.
    /// (The leader decides, `admit`. This spares the log what it would refuse.)
    pub fn over(&self, kind: Kind, head: &[u8], body: &[u8]) -> Option<u64> {
        let n = takes(kind, head.len(), body) + ENTRY;
        let who = self.whose(kind, body)?;
        let fits = self.shares.fits(who, kind, head, |w| self.of(w), n);
        (!fits).then(|| Shares::number(who))
    }

    /// Whether `who` is refused batches, and has some that is kept: it may go by what it wrote since, and by no
    /// age (`Core::frees`).
    pub fn waits(&self) -> bool {
        let full = |(who, all): (&str, u64)| {
            // (as `fits` has it for the largest batch)
            self.kept.contains_key(who) && self.of(who) + MAX_BATCH_BYTES as u64 > all - all / 16
        };
        self.shares.all().any(full)
    }
}

/// What the leader has past what it applied (rules `leader_counts`, `counts_tail`).
#[derive(Default)]
pub struct Tail {
    /// It is counted since the leader of this term began.
    term: u64,
    entries: VecDeque<(u64, Bytes)>,
}

impl Tail {
    /// It leads, in `term`: `log` is what its log has past `applied`, or none if not all of that reads. Whether
    /// it is counted.
    pub fn begin(
        &mut self,
        term: u64,
        shares: &Shares,
        log: impl FnOnce() -> Option<Vec<(u64, bytes::Bytes)>>,
    ) -> bool {
        if self.term == term || shares.none() {
            return true;
        }
        let of = |(idx, b): (u64, bytes::Bytes)| {
            let mut all = Bytes::new();
            for (_, who, n, kind) in costs(shares, &b) {
                who.into_iter().for_each(|w| charge(&mut all, kind, w, n));
            }
            (idx, all)
        };
        let Some(log) = log() else { return false };
        self.entries = log.into_iter().map(of).collect();
        self.term = term;
        true
    }

    /// Through `idx` is applied, and in the count.
    pub fn applied(&mut self, idx: u64) {
        while self.entries.pop_front_if(|e| e.0 <= idx).is_some() {}
    }

    /// The ops of group `g` that are over their tenant's share are refused in it: whoever asked is
    /// answered as the entry is applied, for the first place of a request in the log decides. Returns
    /// what the others take, and the refusals, for `logged`. The buffer is left unchanged when
    /// nothing is refused.
    pub fn admit(&self, count: &Count, g: &mut Vec<u8>) -> Bytes {
        let (shares, mut new) = (&count.shares, Bytes::new());
        if shares.none() {
            return new;
        }
        let ops = costs(shares, g);
        let entry = ENTRY.div_ceil(ops.len().max(1) as u64);
        // (first pass: what each op takes, and whether it is refused)
        let mut had = Bytes::new();
        let mut refused = Vec::with_capacity(ops.len());
        for (o, who, n, _) in &ops {
            let Some(who) = who else {
                refused.push(false);
                continue;
            };
            let who = *who;
            if !had.contains_key(who) {
                for w in [who.into(), apart(who), places(who)] {
                    let tail = self.entries.iter().filter_map(|e| e.1.get(&w));
                    let has = count.of(&w) + tail.sum::<u64>();
                    had.insert(w, has);
                }
            }
            let has = |w: &str| had[w] + new.get(w).unwrap_or(&0);
            // (the cell's own batch is a record that is owed, and counted: were it refused, it would be
            // written again for ever, and a delete that waits for it would make no room)
            let full = !o.is_cell_s() && !shares.fits(who, o.kind, &g[o.at..o.at + o.len], has, *n);
            refused.push(full);
            charge(&mut new, o.kind, who, if full { FULL + entry } else { *n });
        }
        if !refused.iter().any(|&r| r) {
            return new;
        }
        // (second pass: rebuild the buffer, for an op is dropped)
        let mut out = g[..op::GROUP_HEAD].to_vec();
        for ((o, who, _, _), full) in ops.iter().zip(refused.iter()) {
            if *full {
                let who = who.as_ref().unwrap();
                let number = Shares::number(who).to_le_bytes();
                let of = &[&number[..], &[o.kind as u8]];
                op::put(&mut out, Kind::Full, o.origin, o.tag, of);
            } else {
                out.extend_from_slice(&g[o.at - op::OP_HEAD..o.at + o.len]);
            }
        }
        *g = out;
        new
    }

    /// And the group is entry `idx`.
    pub fn logged(&mut self, idx: u64, of: Bytes) {
        if !of.is_empty() {
            self.entries.push_back((idx, of));
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use leader0_wire::proto::{Batch, LogId};
    use proptest::prelude::*;

    fn shares(of: &[(&str, u64)], rest: u64, piece: u64) -> Arc<Shares> {
        let of = of.iter().map(|(p, n)| (p.to_string(), *n)).collect();
        Arc::new(Shares::new(of, rest, piece))
    }

    fn batch(stream: &str, len: usize) -> Vec<u8> {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        Batch::encode(&log, 0, &[(1, &vec![7; len][..])])
            .unwrap()
            .to_vec()
    }

    /// A body of `kind` on `stream`, its head apart as a request has it.
    fn body(kind: Kind, stream: &str, len: usize) -> (Vec<u8>, Vec<u8>) {
        match kind {
            Kind::Append => (vec![], batch(stream, len)),
            Kind::Own => (vec![0; 9], batch(stream, len)),
            Kind::Commit => {
                let at = ("g", stream, 1, [("w", 1, vec![7; len])]);
                (vec![], serde_json::to_vec(&at).unwrap())
            }
            // (its record first)
            Kind::Recorded => (
                vec![2, 0, 0, 0, 7, 7, 0, 0, 0, 0, 0, 0, 0, 0],
                stream.into(),
            ),
            _ => (vec![0; 8], stream.into()),
        }
    }

    const OF: [Kind; 6] = [
        Kind::Append,
        Kind::Own,
        Kind::Delete,
        Kind::Recorded,
        Kind::Claim,
        Kind::Commit,
    ];
    const NAMES: [&str; 5] = ["a/x", "a/b/x", "ab", "c", "c/x"];

    proptest! {
        /// Why: a stream that is charged to nobody is a way past a share, and one charged to a stranger
        /// keeps the stranger out.
        #[test]
        fn a_stream_is_of_the_longest_prefix_that_reaches_it(
            of in prop::collection::btree_set("[ab/.]{1,4}", 0..6),
            stream in "(_route/)?[ab/.]{1,6}",
        ) {
            let all: Vec<(&str, u64)> = of.iter().map(|p| (&**p, 1)).collect();
            let s = shares(&all, 1, 1);
            let stream = &*stream;
            let name = stream.strip_prefix("_route/").unwrap_or(stream);
            let want = of.iter().filter(|p| reaches(p, name, false)).max_by_key(|p| p.len());
            prop_assert_eq!(s.who(stream), want.map_or("", |p| p));
        }

        /// Why: the leader decides by this alone. An op that slips past uncounted, or one refused in
        /// another's place, takes what is stored from a tenant within its share. (Rules
        /// `leader_counts`, `counts_tail`, `till_dropped`, `rest`; the reference has every entry.)
        #[test]
        fn no_tenant_has_more_than_its_share_in_the_log(
            groups in prop::collection::vec(
                (prop::collection::vec((0..6usize, 0..5usize, 0..900usize), 1..6), 0..4u8), 1..60),
            piece in 1..4000u64,
        ) {
            let of = [("a/", 4000), ("a/b/", 3000), ("c", 2000)];
            let s = shares(&of, 2500, piece);
            let mut count = Count::default().read(s.clone());
            let mut tail = Tail::default();
            // each entry's bytes; how many are applied; where the log begins
            let (mut log, mut applied, mut oldest) = (Vec::<Vec<u8>>::new(), 0, 0);
            let mut term = 0;
            let held = |log: &[Vec<u8>], who: &str| {
                let all = log.iter().flat_map(|b| costs(&s, b));
                all.filter(|c| c.1 == Some(who)).map(|c| c.2).sum::<u64>()
            };
            for (n, (ops, then)) in groups.into_iter().enumerate() {
                term += (n % 7 == 0) as u64;
                let past: Vec<_> = (applied..log.len()).map(|i| (i as u64 + 1, log[i].clone().into())).collect();
                assert!(tail.begin(term, &s, || Some(past)));
                let mut g = vec![0; op::GROUP_HEAD];
                for (i, (k, name, len)) in ops.iter().enumerate() {
                    let (head, body) = body(OF[*k], NAMES[*name], *len);
                    op::put(&mut g, OF[*k], 3, i as u64, &[&head, &body]);
                }
                let asked = costs(&s, &g);
                let was = g.clone();
                let new = tail.admit(&count, &mut g);
                let got = op::ops(&g, op::GROUP_HEAD).unwrap();
                prop_assert_eq!(got.len(), asked.len());
                let mut more = Bytes::new();
                for (o, (a, who, n, _)) in got.iter().zip(&asked) {
                    let who = who.unwrap();
                    prop_assert_eq!((o.origin, o.tag), (a.origin, a.tag));
                    // (what a piece has that is dropped in part counts still: never less than there is)
                    let has = held(&log[applied..], who) + count.of(who);
                    prop_assert!(count.of(who) >= held(&log[oldest..applied], who));
                    // (deletes and claims are counted by another name too, and so are positions)
                    let kinds = |w: &str| match w == places(who) {
                        true => vec![Kind::Commit],
                        false => vec![Kind::Delete, Kind::Recorded, Kind::Claim],
                    };
                    let of = |w: &str, log: &[Vec<u8>]| {
                        let all = log.iter().flat_map(|b| costs(&s, b));
                        let all = all.filter(|c| c.1 == Some(who) && kinds(w).contains(&c.3));
                        all.map(|c| c.2).sum::<u64>()
                    };
                    let has = |w: &str| {
                        let more = more.get(w).unwrap_or(&0);
                        if w == who { has + more } else { of(w, &log[applied..]) + count.of(w) + more }
                    };
                    let fits = s.fits(who, a.kind, &was[a.at..a.at + a.len], has, *n);
                    prop_assert_eq!(o.kind == Kind::Full, !fits);
                    match fits {
                        true => {
                            charge(&mut more, a.kind, who, *n);
                            prop_assert_eq!(&g[o.at..o.at + o.len], &was[a.at..a.at + a.len]);
                        }
                        false => {
                            charge(&mut more, a.kind, who, FULL + ENTRY.div_ceil(ops.len() as u64));
                            let number = op::u64_at(&g, o.at).unwrap();
                            let of = s.numbered(number).unwrap();
                            prop_assert_eq!(of.0, who);
                            prop_assert!(s.refused(number).contains(&of.1.to_string()));
                        }
                    }
                }
                prop_assert_eq!(&new, &more);
                log.push(g);
                tail.logged(log.len() as u64, new);
                for (who, most) in s.all() {
                    // (a refusal is of who asked, and past the share: it is what is left to say)
                    let all = log[oldest..].iter().flat_map(|b| costs(&s, b));
                    let all = all.filter(|c| c.1 == Some(who) && c.0.kind != Kind::Full);
                    prop_assert!(all.map(|c| c.2).sum::<u64>() <= most + most / 16);
                }
                if then > 0 {
                    applied += 1;
                    count.add(applied as u64, &log[applied - 1]);
                    tail.applied(applied as u64);
                }
                if then == 2 {
                    oldest = applied / 2;
                    count.dropped(oldest as u64 + 1);
                }
                if then == 3 {
                    // (a restart)
                    let b = serde_json::to_vec(&count).unwrap();
                    let read: Count = serde_json::from_slice(&b).unwrap();
                    prop_assert_eq!(&read.read(s.clone()), &count);
                }
            }
            count.dropped(u64::MAX);
            prop_assert!(s.all().all(|(who, _)| count.of(who) == 0));
        }

        /// Why: the node that is asked refuses what the leader would, and no more: who has room is not
        /// sent away, and who has none writes no refusals into the log for ever.
        #[test]
        fn who_is_asked_refuses_what_the_leader_would(
            k in 0..6usize, name in 0..5usize, len in 0..3000usize, had in 0..3000usize,
        ) {
            let s = shares(&[("a/", 4000), ("c", 2000)], 2500, 1);
            let mut count = Count::default().read(s);
            let mut g = vec![0; op::GROUP_HEAD];
            op::put(&mut g, Kind::Append, 0, 0, &[&batch(NAMES[name], had)]);
            count.add(1, &g);
            g.truncate(op::GROUP_HEAD);
            let (head, body) = body(OF[k], NAMES[name], len);
            op::put(&mut g, OF[k], 1, 0, &[&head, &body]);
            Tail::default().admit(&count, &mut g);
            let full = op::ops(&g, op::GROUP_HEAD).unwrap()[0].kind == Kind::Full;
            prop_assert_eq!(count.over(OF[k], &head, &body).is_some(), full);
        }

        /// Why: what streams keep leaves the count only as the tenant writes a checkpoint, or deletes. Were it
        /// to count for more there than it did in the log, a tenant within its share would come past it with
        /// no write, and those two be refused for good.
        #[test]
        fn what_is_kept_counts_for_no_more_than_it_did_in_the_log(
            lens in prop::collection::vec(0..300usize, 1..60),
        ) {
            let s = shares(&[("s", u64::MAX)], 0, 1);
            let mut g = vec![0; op::GROUP_HEAD];
            let mut dir = seg::DIR as u64;
            for len in lens {
                let (head, body) = body(Kind::Own, "s", len);
                dir += (seg::REC + body.len()) as u64;
                op::put(&mut g, Kind::Own, 0, 0, &[&head, &body]);
            }
            let mut count = Count::default().read(s.clone());
            count.add(1, &g);
            let mut kept = Bytes::new();
            Count::keep(&mut kept, &s, "s", dir);
            prop_assert!(kept["s"] <= count.of("s"), "{} kept, {} logged", kept["s"], count.of("s"));
        }

        /// Why: a move's import has many batches in one op. Counted as one, small ones took a third more once they were
        /// kept, and the tenant was past its share with no write.
        #[test]
        fn what_is_kept_of_an_import_counts_for_no_more_than_the_import(
            lens in prop::collection::vec(prop::collection::vec(0..300usize, 1..40), 1..5),
        ) {
            let s = shares(&[("s", u64::MAX)], 0, 1);
            let (mut b, mut kept) = (crate::mv::import_head(1, "t"), 0);
            for lens in lens {
                let all: Vec<_> = lens.into_iter().map(|n| batch("s", n)).collect();
                kept += seg::DIR + all.iter().map(|b| seg::REC + b.len()).sum::<usize>();
                let recs: Vec<_> = all.iter().map(|b| (false, 1, 1, &b[..])).collect();
                crate::mv::put_chunk(&mut b, ("s", (0, 0), (1, 0), true), recs.into_iter());
            }
            let mut g = vec![0; op::GROUP_HEAD];
            op::put(&mut g, Kind::Import, 0, 0, &[&b]);
            let mut count = Count::default().read(s);
            count.add(1, &g);
            prop_assert!(kept as u64 <= count.of("s"), "{kept} kept, {} logged", count.of("s"));
        }

        /// Why: `retention_bytes` goes by the log's size on the disk. Were it to grow by more than is counted,
        /// tenants within their shares would have it past the cap, and lose what they have.
        #[test]
        fn what_is_counted_is_what_the_disk_has(
            groups in prop::collection::vec(prop::collection::vec((0..6usize, 0..300usize), 1..4), 1..40),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config {
                segment_size: 32 << 10,
                spares: 0,
                ..leader0_storage::Config::new(dir.path())
            };
            let mut wal = crate::wal::Wal::open(cfg, Default::default(), (0, 0)).unwrap();
            let before = wal.stats().log_bytes;
            let mut count = Count::default().read(shares(&[("s", u64::MAX)], u64::MAX, 1));
            for (i, ops) in (1..).zip(&groups) {
                let mut g = vec![0; op::GROUP_HEAD];
                for (k, len) in ops {
                    let (head, body) = body(OF[*k], "s", *len);
                    op::put(&mut g, OF[*k], 0, 0, &[&head, &body]);
                }
                count.add(i, &g);
                let e = raft::eraftpb::Entry {
                    index: i,
                    term: 1,
                    data: g.into(),
                    ..Default::default()
                };
                wal.write(&[e], None, 0, false).unwrap();
            }
            let s = wal.stats();
            let heads = s.segments as u64 * leader0_storage::SEG_HEADER;
            let on_disk = s.log_bytes - before.min(heads);
            let has = count.of("s");
            prop_assert!(on_disk <= has + heads, "{on_disk} bytes on disk, {has} counted");
            let ops = groups.iter().flatten().count() as u64;
            let more = 40 * groups.len() as u64 + (BATCH - op::OP_HEAD as u64) * ops;
            // (and a delete for the command and the record of it, which are not here)
            let deletes = groups.iter().flatten()
                .filter(|o| matches!(OF[o.0], Kind::Delete | Kind::Recorded));
            let told = past(Kind::Delete, 9) - op::OP_HEAD as u64;
            let more = more + told * deletes.count() as u64;
            prop_assert!(has <= on_disk + more, "{has} counted, {on_disk} on disk");
        }
    }

    fn cfg(tokens: serde_json::Value) -> NodeConfig {
        let mut c = NodeConfig::single(0, "d", "/none".into(), "own".into());
        (c.segment_size, c.retention_bytes) = (1 << 20, Some(24 << 20));
        c.retention_ms = Some(1000);
        c.tokens = serde_json::from_value(tokens).unwrap();
        c
    }

    /// Why: shares that do not fit in the log together, a tenant that has none, or one share within
    /// another, are a promise that is not kept, and found out as data is lost (rules `sum`, `rest`).
    #[test]
    fn shares_that_would_not_hold_are_refused_at_the_start() {
        let two = serde_json::json!([
            { "token": "a", "prefixes": ["a/"], "write": true },
            { "token": "b", "prefixes": ["b/x/", "b/y"], "write": true },
            { "token": "r", "prefixes": ["c/"], "write": false },
        ]);
        let c = cfg(two);
        let only = |of: &[(&str, u64)]| {
            Shares::of(
                &c,
                of.iter().map(|(p, n)| (p.to_string(), *n << 20)).collect(),
            )
        };
        let of = |of: &[(&str, u64)]| only(&[of, &[("c/", 3)]].concat());
        let no = |all: &[(&str, u64)], why: &str| {
            let e = of(all).unwrap_err().to_string();
            assert!(e.contains(why), "{e}");
        };
        // 24 MiB: less three, and two segments, and three for the rest
        let s = of(&[("a", 6), ("b/", 7)]).unwrap();
        assert_eq!(s.rest, 3 << 20);
        assert_eq!(of(&[("a", 3), ("b/", 3)]).unwrap().rest, 10 << 20);
        no(&[("a", 6), ("b/", 8)], &format!("{} is the most", 16 << 20));
        no(
            &[("a", u64::MAX >> 20), ("b/", u64::MAX >> 20)],
            "is the most",
        );
        no(&[("a", 2), ("b/", 5)], "three segments at least");
        no(&[("", 5)], "a prefix is empty");
        no(&[("a", 5)], "a token is of b/x/");
        no(&[("a", 5), ("b/x/", 3)], "a token is of b/y");
        no(&[("a/z/", 5), ("b/", 3)], "a token is of a/");
        assert!(of(&[("a/", 5), ("b/x/", 3), ("b/y", 3)]).is_ok());
        // (a stream is of the longest that reaches it: who may write to the shorter would fill the other's)
        no(
            &[("a", 3), ("a/z/", 3), ("b/", 3)],
            "log_shares.a/z/ is within log_shares.a",
        );
        // (one that only reads writes positions)
        let e = only(&[("a/", 5), ("b/", 3)]).unwrap_err().to_string();
        assert!(e.contains("a token is of c/"), "{e}");
        assert!(only(&[]).unwrap().none());
        let mut c = cfg(serde_json::json!([]));
        c.retention_bytes = None;
        assert!(Shares::of(&c, [("a".into(), 4 << 20)].into()).is_err());
        assert!(Shares::of(&c, Bytes::new()).unwrap().none());
        // (with no age, nothing that is within the shares ever goes)
        let mut c = cfg(serde_json::json!([]));
        c.retention_ms = None;
        let e = Shares::of(&c, [("a".into(), 4 << 20)].into()).unwrap_err();
        assert!(e.to_string().contains("retention_ms"), "{e}");
    }

    /// What is refused of `kind` on "a/x", with so much logged and so much kept of a share of 160,000.
    fn refused(kind: Kind, ckpt: bool, logged: usize, kept: u64) -> bool {
        let s = shares(&[("a/", 160_000)], 0, 1);
        let mut count = Count::default().read(s.clone());
        let mut g = vec![0; op::GROUP_HEAD];
        op::put(&mut g, Kind::Append, 0, 0, &[&batch("a/x", logged)]);
        count.add(1, &g);
        count.kept = [("a/".to_string(), kept)].into();
        let (mut head, body) = body(kind, "a/x", 10);
        if kind == Kind::Own {
            head[8] = ckpt as u8;
        }
        count.over(kind, &head, &body).is_some()
    }

    /// Why: what a stream keeps of its last checkpoint goes with a newer one, or a delete, and by no age. A
    /// tenant that is refused those has no room ever again.
    #[test]
    fn who_is_full_may_write_what_makes_room() {
        // (batches have fifteen parts of sixteen)
        assert!(refused(Kind::Append, false, 150_000, 0));
        assert!(refused(Kind::Own, false, 10_000, 140_000));
        assert!(!refused(Kind::Own, true, 10_000, 140_000));
        assert!(!refused(Kind::Commit, false, 150_000, 0));
        assert!(refused(Kind::Commit, false, 10_000, 150_000));
        assert!(refused(Kind::Own, true, 10_000, 150_000));
        for kind in [Kind::Delete, Kind::Claim] {
            assert!(!refused(kind, false, 10_000, 150_000));
            assert!(!refused(kind, false, 10_000, 900_000));
        }
    }

    /// Why: only what was kept being written again shows what a checkpoint made room for. A tenant whose larger
    /// batches are refused some way below its share was never looked at.
    #[test]
    fn who_is_refused_a_batch_is_looked_at_once_it_makes_room() {
        let s = shares(&[("a/", 40 << 20)], 0, 1);
        let mut count = Count::default().read(s.clone());
        for (mib, waits) in [(20, false), (30, true)] {
            count.kept = [("a/".to_string(), mib << 20)].into();
            let (head, body) = body(Kind::Own, "a/x", (8 << 20) - 1024);
            assert_eq!(count.over(Kind::Own, &head, &body).is_some(), waits);
            assert_eq!(count.waits(), waits);
        }
    }

    /// Why: a token that may only read commits positions, which are its tenant's. They took the whole share, and
    /// the tenant's writers were refused for its readers.
    #[test]
    fn positions_take_a_quarter_of_a_share_and_no_more() {
        let s = shares(&[("a/", 160_000)], 0, 1);
        let mut count = Count::default().read(s.clone());
        let of = |kind| body(kind, "a/x", 1000);
        let mut idx = 0;
        while count.over(Kind::Commit, &[], &of(Kind::Commit).1).is_none() {
            idx += 1;
            let mut g = vec![0; op::GROUP_HEAD];
            op::put(&mut g, Kind::Commit, 0, 1, &[&of(Kind::Commit).1]);
            Tail::default().admit(&count, &mut g);
            assert_eq!(op::ops(&g, op::GROUP_HEAD).unwrap()[0].kind, Kind::Commit);
            count.add(idx, &g);
        }
        let has = count.of("a/");
        assert!((30_000..=40_000).contains(&has), "{has}");
        assert_eq!(count.over(Kind::Append, &[], &of(Kind::Append).1), None);
        // (and as they go there is room for more)
        count.dropped(idx / 2);
        assert_eq!(count.over(Kind::Commit, &[], &of(Kind::Commit).1), None);
    }

    /// Why: the nodes are given a new tenant's share in turn. By its place among the names, one told a client the
    /// name and the share of another tenant.
    #[test]
    fn a_refusal_is_of_the_same_share_on_a_node_that_has_others() {
        let old = shares(&[("a/", 1000), ("c/", 1000)], 0, 1);
        let new = shares(&[("a/", 1000), ("b/", 2000), ("c/", 3000)], 0, 1);
        let mut g = vec![0; op::GROUP_HEAD];
        op::put(&mut g, Kind::Append, 3, 1, &[&batch("c/x", 2000)]);
        Tail::default().admit(&Count::default().read(old.clone()), &mut g);
        let o = &op::ops(&g, op::GROUP_HEAD).unwrap()[0];
        assert_eq!(o.kind, Kind::Full);
        let number = op::u64_at(&g, o.at).unwrap();
        assert!(
            old.refused(number)
                .contains("tenant c/ is at its share of 1000")
        );
        assert!(
            new.refused(number)
                .contains("tenant c/ is at its share of 3000")
        );
        assert_eq!(costs(&new, &g)[0].1, Some("c/"));
        let said = shares(&[("b/", 2000)], 0, 1).refused(number);
        assert!(
            !said.contains("b/") && !said.contains("no tenant"),
            "{said}"
        );
    }

    /// Why: a delete goes past the share. Weighed with what the log has alone, a tenant whose share is all kept had
    /// a second one of deletes, of streams that never were, and others' data went for it.
    #[test]
    fn deletes_past_a_share_have_an_end() {
        let s = shares(&[("a/", 160_000)], 0, 1);
        let mut count = Count::default().read(s.clone());
        count.kept = [("a/".to_string(), 159_000)].into();
        let mut tail = Tail::default();
        for (idx, kind) in (1..=1000).zip([Kind::Delete, Kind::Claim].into_iter().cycle()) {
            let (head, body) = body(kind, "a/x", 0);
            let mut g = vec![0; op::GROUP_HEAD];
            let full = count.over(kind, &head, &body).is_some();
            op::put(&mut g, kind, 0, idx, &[&head, &body]);
            let of = tail.admit(&count, &mut g);
            assert_eq!(
                op::ops(&g, op::GROUP_HEAD).unwrap()[0].kind == Kind::Full,
                full
            );
            if full {
                assert!((14..20).contains(&idx), "{idx}");
                assert!(count.of("a/") < 160_000 + 160_000 / 16);
                // (and once those are dropped there is room for more, though all is kept still)
                count.dropped(u64::MAX);
                assert_eq!(count.over(kind, &head, &body), None);
                return;
            }
            tail.logged(idx, of);
            count.add(idx, &g);
            tail.applied(idx);
        }
        panic!("they have no end");
    }

    /// Why: a node that let go of more of its log than the leader sees less of a tenant, and sends the leader all
    /// that it asks. Were each refusal nobody's, they would fill the log, and the oldest go: others' data. So
    /// they did too where a kind has a bound of its own and its refusals did not count for that.
    #[test]
    fn refusals_are_of_who_is_refused_and_so_have_an_end() {
        const ALL: u64 = 160_000;
        let s = shares(&[("a/", ALL)], 0, 1);
        for kind in OF {
            let [mut leader, mut asked] = [(); 2].map(|_| Count::default().read(s.clone()));
            // (deletes and claims come to their bound once the share is full: here of what is kept)
            if matches!(kind, Kind::Delete | Kind::Recorded | Kind::Claim) {
                leader.kept = [("a/".to_string(), ALL)].into();
                asked.kept = leader.kept.clone();
            }
            let mut tail = Tail::default();
            let (head, body) = body(kind, "a/x", 900);
            let (mut log, mut refused) = (0, 0);
            for idx in 1.. {
                // (the leader has yet to let go of the first twenty)
                asked.dropped(idx.min(21));
                if idx > 21 && asked.over(kind, &head, &body).is_some() {
                    break;
                }
                assert!(idx < 2000, "{kind:?}: it has no end");
                let mut g = vec![0; op::GROUP_HEAD];
                op::put(&mut g, kind, 1, 0, &[&head, &body]);
                let of = tail.admit(&leader, &mut g);
                tail.logged(idx, of);
                tail.applied(idx);
                leader.add(idx, &g);
                asked.add(idx, &g);
                log += g.len() as u64;
                refused += (op::ops(&g, op::GROUP_HEAD).unwrap()[0].kind == Kind::Full) as u32;
            }
            assert!(refused > 10, "{kind:?}: {refused}");
            let has = leader.of("a/") - leader.kept.get("a/").unwrap_or(&0);
            assert!(has >= log && has < 2 * ALL, "{kind:?}: {has}");
        }
    }

    /// Why: the router's streams of a tenant are the tenant's. Of no share, one tenant's filled the room of all, and
    /// a tenant could not be moved here: a mover asks for both of its prefixes.
    #[test]
    fn a_tenant_s_routes_are_of_its_share() {
        let s = shares(&[("a/", 1), ("_route/b/", 1)], 1, 1);
        for (stream, who) in [
            ("_route/a/x", "a/"),
            ("_route/b/x", "_route/b/"),
            ("_route/c/x", ""),
            ("_route/", ""),
            ("x_route/a/x", ""),
        ] {
            assert_eq!(s.who(stream), who, "{stream}");
        }
        let has =
            ["a/", "_route/a/", "_route/b/", "b/", "_route/", "_route/c/"].map(|p| s.covers(p));
        assert_eq!(has, [true, true, true, false, false, false]);
    }

    /// Why: with no share set nobody is refused, however much there is, and no accounting work is
    /// done: the count stays empty, and the snapshot holds no pieces.
    #[test]
    fn with_no_shares_nobody_is_refused() {
        let mut count = Count::default();
        let mut g = vec![0; op::GROUP_HEAD];
        op::put(&mut g, Kind::Append, 0, 0, &[&batch("s", 9000)]);
        let was = g.clone();
        count.add(1, &g);
        assert_eq!(count.of(""), 0, "no accounting work when shares are off");
        assert_eq!(count.pieces.len(), 0, "no pieces grown when shares are off");
        assert_eq!(Tail::default().admit(&count, &mut g), Bytes::new());
        assert_eq!(
            (g, count.over(Kind::Append, &[], &batch("s", 9))),
            (was, None)
        );
        assert_eq!(count.shares.all().count(), 0);
    }

    /// Why: `Tail::admit` with nothing refused returns the buffer unchanged: no allocation, no copy.
    #[test]
    fn admit_with_nothing_refused_returns_the_same_bytes() {
        let s = shares(&[("a/", 1 << 20)], 1 << 20, 1 << 16);
        let count = Count::default().read(s);
        let tail = Tail::default();
        let mut g = vec![0; op::GROUP_HEAD];
        op::put(&mut g, Kind::Append, 1, 0, &[&batch("a/x", 100)]);
        op::put(&mut g, Kind::Append, 1, 1, &[&batch("a/y", 200)]);
        let was = g.clone();
        let cap = g.capacity();
        let new = tail.admit(&count, &mut g);
        assert_eq!(g, was, "the buffer is unchanged when nothing is refused");
        assert_eq!(g.capacity(), cap, "no allocation when nothing is refused");
        assert!(!new.is_empty(), "the ops are counted");
        // (and the same bytes come out the other side)
        let got = op::ops(&g, op::GROUP_HEAD).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].kind, Kind::Append);
        assert_eq!(got[1].kind, Kind::Append);
    }

    /// Why: `Tail::admit` rebuilds the buffer only when an op is dropped.
    #[test]
    fn admit_rebuilds_the_buffer_only_when_an_op_is_dropped() {
        let s = shares(&[("a/", 4000)], 0, 1);
        let mut count = Count::default().read(s);
        // (fill the share so the next write is refused)
        let mut full = vec![0; op::GROUP_HEAD];
        op::put(&mut full, Kind::Append, 1, 0, &[&batch("a/x", 3900)]);
        count.add(1, &full);
        let (head, body) = body(Kind::Append, "a/x", 100);
        assert!(count.over(Kind::Append, &head, &body).is_some());
        let mut g = vec![0; op::GROUP_HEAD];
        op::put(&mut g, Kind::Append, 1, 0, &[&head, &body]);
        let was = g.clone();
        let new = Tail::default().admit(&count, &mut g);
        assert_ne!(g, was, "the buffer is rebuilt when an op is refused");
        let got = op::ops(&g, op::GROUP_HEAD).unwrap();
        assert_eq!(got[0].kind, Kind::Full);
        assert!(!new.is_empty());
    }

    /// Why: the batches of a tenant that is moved here fill the same log. And what the cell logs itself is
    /// nobody's, and never refused: a drop that is would leave the log full for good.
    #[test]
    fn an_import_is_its_tenant_s_and_a_drop_nobody_s() {
        let s = shares(&[("a/", 1000)], 0, 1);
        let mut b = crate::mv::import_head(1, "t");
        let one = batch("a/x", 2000);
        let recs = [(false, 1, 1, &one[..])];
        crate::mv::put_chunk(&mut b, ("a/x", (0, 0), (1, 0), true), recs.into_iter());
        let mut g = vec![0; op::GROUP_HEAD];
        op::put(&mut g, Kind::Import, 0, 1, &[&b]);
        for k in [
            Kind::Drop,
            Kind::Stored,
            Kind::Again,
            Kind::Move,
            Kind::Command,
        ] {
            op::put(&mut g, k, 0, 1, &[&vec![0; 500]]);
        }
        let of = Tail::default().admit(&Count::default().read(s), &mut g);
        let kinds: Vec<Kind> = op::ops(&g, op::GROUP_HEAD)
            .unwrap()
            .iter()
            .map(|o| o.kind)
            .collect();
        assert_eq!(kinds[0], Kind::Full);
        assert_eq!(kinds[1..].iter().filter(|&&k| k == Kind::Full).count(), 0);
        assert_eq!(of, [("a/".to_string(), FULL + ENTRY.div_ceil(6))].into());
    }

    /// Why: a move that is refused at its last pass leaves its tenant closed in the old cell. There it may have the
    /// whole of a share, positions and checkpoints too, so here batches that are moved may take as much.
    #[test]
    fn what_is_moved_here_may_take_the_whole_share() {
        let s = shares(&[("a/", 40_000)], 0, 1);
        let mut count = Count::default().read(s);
        count.kept = [("a/".to_string(), 37_000)].into();
        let one = batch("a/x", 1000);
        let import = |n: usize| {
            let mut b = crate::mv::import_head(1, "t");
            let recs = vec![(false, 1, 1, &one[..]); n];
            crate::mv::put_chunk(&mut b, ("a/x", (0, 0), (1, 0), true), recs.into_iter());
            b
        };
        assert!(count.over(Kind::Append, &[], &one).is_some());
        assert_eq!(count.over(Kind::Import, &[], &import(1)), None);
        assert!(count.over(Kind::Import, &[], &import(3)).is_some());
    }

    /// Why: the cell writes a record that it owes until it is stored. Refused at its tenant's share it would
    /// be written for ever, and a delete that waits for it would make no room. A client's is refused.
    #[test]
    fn a_record_of_the_cell_s_own_is_counted_and_never_refused() {
        let s = shares(&[("a/", 1000)], 0, 1);
        let one = batch("a/_audit", 2000);
        // (node 0's clients are none of it)
        for (origin, tag, taken) in [(0, 0, true), (0, 1, false), (1, 0, false)] {
            let mut g = vec![0; op::GROUP_HEAD];
            op::put(&mut g, Kind::Append, origin, tag, &[&one]);
            let of = Tail::default().admit(&Count::default().read(s.clone()), &mut g);
            let kind = op::ops(&g, op::GROUP_HEAD).unwrap()[0].kind;
            assert_eq!(kind == Kind::Append, taken);
            assert_eq!(of["a/"] > one.len() as u64, taken);
        }
    }

    /// Why: a write whose stream cannot be read off it is nobody's: it is refused by its own checks,
    /// and counts for no share.
    #[test]
    fn a_write_that_names_no_stream_is_nobody_s() {
        let count = Count::default().read(shares(&[("a/", 1 << 20)], 1 << 20, 1 << 16));
        assert_eq!(count.whose(Kind::Append, &batch("a/x", 1)), Some("a/"));
        assert_eq!(count.whose(Kind::Append, b"no batch"), None);
        assert_eq!(count.whose(Kind::Delete, &[0xff, 0xfe]), None);
    }
}
