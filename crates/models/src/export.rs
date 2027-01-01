//! Export (M0): the derived Parquet + Delta Log export sink (`crates/export/src/export.rs`).
//! A node reads its own log behind what is durable, writes the events of an export class as
//! Parquet files and commits them, with its watermark, in a Delta log of its own. It never
//! gates local trim and never serves a cursor read: `PCAP` (`tier.rs`, the Tiered model) is
//! untouched, and the export reads it (`Uploader::read_cold`) only where the node's disk no
//! longer holds what it has not exported. Modelled before it is built, as AGENTS.md asks: each
//! rule of the design has a switch, and a config that turns it off must fail.
//!
//! One log of one stream, `N` batches (an event each), whose third carries the first's dedup id
//! within the window (the log may hold an id twice) and whose second has none (the window
//! hides nothing of it). The Delta table is its versions, each
//! one commit of one file (its events, as a set) and the watermark its `txn` says; a version is
//! removed by a later one. Accept time is `now` when the batch is appended.
//!
//! The rules, and the code each is (`crates/export/src/export.rs`):
//! - `durable`: a pass reads only below what the node has fsynced (`Exporter::read_log`, below
//!   `Wal::sync`'s LSN). Off: a crash takes back a tail the table's watermark is past.
//! - `window`: a pass skips an event whose dedup id it exported within the window, by accept
//!   time (`Seen::admit`). Off: the log's two copies are two rows.
//! - `rebuild`: a restarted exporter indexes the ids it exported first, from the node's own disk
//!   and never from the table's files: the list it keeps there (`ids`, complete to `idw`), and
//!   from its log what the table's watermark is past `idw` (a list lost with its disk, or
//!   another node's commits). Off: the copy past the watermark is exported though the first is
//!   in the table.
//! - `ids_first`: a pass writes the ids of what it commits to the list, fsynced, before it sends
//!   the commit. Off (after the commit lands, the log not read for them): a crash between them
//!   forgets the ids.
//! - `ids_below`: of the list, only what is below the table's watermark is held. Off: the ids of
//!   a commit that never landed hide its own events, which are read again and skipped.
//! - `ids_whole`: what is written to the list is every id held, those read from the log too,
//!   before `idw` moves. Off (the commit's own ids alone): the list says it is complete to `idw`
//!   without the ids the log gave, and the next replay does not read them there.
//! - `log_window`: local retention keeps the log at least a window long. Off, and the list lost
//!   (`lose`, a wiped disk): the log no longer holds the first copy, and the second is exported.
//! - `gap_first`: a log is read on only once the ids up to the table's watermark are held
//!   (`Exporter::fill`, each pass: another node's commits move the watermark of a table already
//!   loaded too), the watermark past the list read from the log a step at a time, a crash or a
//!   read that fails between two. Off: a log is read past ids not held yet.
//! - `wait_fill`: what the log does not hold yet (a wiped disk, its peers filling it again) is
//!   waited for. Off: it is given up.
//! - `deletes`: a pass removes the files of a stream's logs below its delete floor, and those of
//!   a deleted tenant's streams, a tenant delete being its every stream's floor
//!   (`Exporter::follow`). Off: a deleted stream stays in the table.
//! - `drop_deleted`: a pass writes no event of a log its stream is deleted below, read before
//!   the delete or not (`Exporter::flush`). Off: a file added after the delete holds it again.
//! - `expire`: a pass removes a file once remote retention is past its newest event's accept
//!   time (`Exporter::follow`, `max_accept_ms`), and writes no event already past it. Off:
//!   expired files stay.
//! - `file_level`: a file goes whole once its newest event expires, never earlier: no partial
//!   rewrite. By its oldest instead: unexpired events go with it.
//! - `atomic`: a commit's `add`s and its `txn` (the watermark) are one Delta version
//!   (`Exporter::commit`). Apart: a crash between them reads the events again into a second file.
//! - `create`: a commit is `PutMode::Create` of the next version: an earlier incarnation's commit
//!   still in flight lands only on a version nobody took, and this one is refused if it did, then
//!   reads the log again. Overwrite instead: one commit replaces the other's version, and what
//!   that version removed (a deleted stream's files) is live again.
//! - `read_cold`: of a `tier: true` class, what the node trimmed before the export read it is read
//!   from `PCAP` (`Uploader::read_cold`; the tier gate keeps it there). Off: it is skipped.
//! - `count_skipped`: of a `tier: false` class, what retention trimmed before the export read it is
//!   counted (`export_skipped_total`) and the watermark goes past it. Off: it goes silently.
//! - `unique_names`: a commit's Parquet file has a name of its own (`Exporter::commit`, a random
//!   part, `PutMode::Create`). Off (the name the version's, overwritten): an earlier commit that
//!   lands late names the file a later attempt at its version rewrote, whose rows are not those
//!   its watermark covers: some it covers are lost (and others are read again).
//!
//! A Parquet PUT that lands with no commit (a crash between `Put` and `Send`) is an orphan: no
//! version names it, and the restart reads its events again from the table's watermark.
//!
//! Invariants. `WatermarkDurable`: the table's watermark is at or below what the log holds
//! durable. `Once`: no event is in two live files. `DedupOnce`: no dedup id is in two live
//! files' events. `NoResurrect`: no version added after a delete holds an event it deleted.
//! `DeletesPropagate`: once a commit after the delete lands, no live file holds a deleted event.
//! `Expired`: once a commit lands, no live file is past remote retention whole. `NoLoss`: every
//! event below the watermark, not deleted, not expired and not counted as skipped, has its id
//! in a live file. `TierNoSkip`: a `tier: true` class skips nothing.
//!
//! Abstracted: one partition (the code's files per partition share one commit), the window
//! longer than the time bound (every copy is within it; the window's edge is the consumers'
//! `dedup_read` model's), and the store's `PCAP` holding all the tier gate keeps.

use crate::checker::{Case, CheckResult, Model, check_safety};

const N: usize = 3;
const V: usize = 3;
const NONE: u8 = u8::MAX;
/// Each batch's dedup id: the third is a copy of the first, the second has none.
const ID: [u8; N] = [0, KEYLESS, 0];
const KEYLESS: u8 = 7;
/// Remote retention: an event accepted at `t` is expired once `now > t + RETAIN`.
const RETAIN: u8 = 1;
const T: u8 = 2;

fn bit(i: u8) -> u8 {
    1 << i
}
fn below(n: u8) -> u8 {
    if n == NONE { 0 } else { (1u16 << n) as u8 - 1 }
}

/// A commit sent, its landing to come: it lands even after its sender crashed.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Fly {
    v: u8,
    adds: u8,
    removes: u8,
    wm: u8,
    /// Sent by the exporter now running (not an earlier incarnation's).
    mine: bool,
    /// No tick and no delete since it was sent: its removes are up to date.
    fresh: bool,
    /// The `txn` alone, after its `add`s (`atomic` off).
    txn_only: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    /// Batches `0..end` written, `0..dur` fsynced.
    end: u8,
    dur: u8,
    /// Local retention dropped `0..low`; `PCAP` holds `0..up` (tier).
    low: u8,
    up: u8,
    /// Events `0..del` deleted (`NONE`: none), and the versions the table had then (with one in
    /// flight then).
    del: u8,
    del_v: u8,
    now: u8,
    acc: [u8; N],
    // the table
    nv: u8,
    files: [u8; V],
    wms: [u8; V],
    gone: u8,
    // the exporter, in memory
    ver: u8,
    wm: u8,
    rd: u8,
    buf: u8,
    /// The events whose ids the window holds.
    seen: u8,
    /// On the node's disk: the events whose ids the list holds, and how far it is complete;
    /// `idq`: those of a commit that landed, not yet written (`ids_first` off).
    ids: u8,
    idw: u8,
    idq: u8,
    /// How far the ids up to the table's watermark are held.
    kn: u8,
    /// How far the peers have filled a wiped node's log again (`NONE`: it is whole).
    fill: u8,
    staged: bool,
    txn_due: u8,
    skipped: u8,
    fly: Option<Fly>,
    /// What each version's file name holds now (`unique_names` off: a name a version's).
    put: [u8; V],
    /// An earlier incarnation's commit in flight.
    zombie: Option<Fly>,
    followed: bool,
    crashes: u8,
}

#[allow(clippy::struct_excessive_bools)]
struct Export {
    /// Not a rule: the check of the full design's progress, `Reached` once the table's
    /// watermark covers every batch (a config that must fail it).
    goal: bool,
    tier: bool,
    crashes: u8,
    durable: bool,
    window: bool,
    rebuild: bool,
    /// Not a rule, a fault: a crash may take the list with it (the log comes back from peers).
    lose: bool,
    ids_first: bool,
    ids_below: bool,
    ids_whole: bool,
    log_window: bool,
    gap_first: bool,
    wait_fill: bool,
    deletes: bool,
    drop_deleted: bool,
    expire: bool,
    file_level: bool,
    atomic: bool,
    create: bool,
    read_cold: bool,
    count_skipped: bool,
    unique_names: bool,
}

impl Export {
    const ALL: Self = Self {
        goal: false,
        tier: true,
        crashes: 1,
        durable: true,
        window: true,
        rebuild: true,
        lose: false,
        ids_first: true,
        ids_below: true,
        ids_whole: true,
        log_window: false,
        gap_first: true,
        wait_fill: true,
        deletes: true,
        drop_deleted: true,
        expire: true,
        file_level: true,
        atomic: true,
        create: true,
        read_cold: true,
        count_skipped: true,
        unique_names: true,
    };

    fn live(s: &St) -> impl Iterator<Item = u8> + '_ {
        (0..s.nv as usize)
            .filter(|&v| s.gone & bit(v as u8) == 0)
            .map(|v| s.files[v])
    }

    fn tw(s: &St) -> u8 {
        if s.nv == 0 {
            0
        } else {
            s.wms[s.nv as usize - 1]
        }
    }

    fn ids(mask: u8) -> u8 {
        (0..N as u8)
            .filter(|&k| mask & bit(k) != 0 && ID[k as usize] != KEYLESS)
            .fold(0, |m, k| m | bit(ID[k as usize]))
    }

    fn expired(s: &St, k: u8) -> bool {
        s.now > s.acc[k as usize] + RETAIN
    }

    /// The exporter's state after it reads the table (`Exporter::open`, `Exporter::rebuild`).
    fn replay(&self, s: &mut St) {
        s.ver = s.nv;
        s.wm = Self::tw(s);
        s.rd = s.wm;
        s.buf = 0;
        s.staged = false;
        s.txn_due = NONE;
        let list = if self.ids_below {
            s.ids & below(s.wm)
        } else {
            s.ids
        };
        (s.seen, s.kn) = match self.rebuild {
            true => (list, s.idw.min(s.wm)),
            false => (0, s.wm),
        };
    }

    /// Of the events `mask`, those not deleted: an id held from a deleted log is no copy's (a
    /// delete forgets the stream's ids, `LocalNode::forget_deleted`; `Seen` holds each id's epoch).
    fn held(s: &St, mask: u8) -> u8 {
        mask & !below(s.del)
    }

    fn busy(s: &St) -> bool {
        s.fly.is_some() || s.txn_due != NONE
    }

    /// The versions a commit sent now removes (`Exporter::follow`).
    fn removes(&self, s: &St) -> u8 {
        let mut out = 0;
        for v in 0..s.ver.min(s.nv) {
            let f = s.files[v as usize];
            if s.gone & bit(v) != 0 || f == 0 {
                continue;
            }
            let deleted = self.deletes && s.del != NONE && f & below(s.del) != 0;
            let mut exp = (0..N as u8)
                .filter(|&k| f & bit(k) != 0)
                .map(|k| Self::expired(s, k));
            let expired = self.expire
                && match self.file_level {
                    true => exp.all(|e| e),
                    false => exp.any(|e| e),
                };
            if deleted || expired {
                out |= bit(v);
            }
        }
        out
    }

    fn land(&self, s: &St, f: Fly, out: &mut Vec<St>) {
        let mut ns = *s;
        if f.mine {
            ns.fly = None;
        }
        let applied = !self.create || s.nv == f.v;
        if applied {
            let v = f.v as usize;
            ns.files[v] = if self.unique_names { f.adds } else { s.put[v] };
            ns.wms[v] = f.wm;
            ns.gone &= !bit(f.v);
            ns.gone |= f.removes;
            ns.nv = s.nv.max(f.v + 1);
        }
        if f.mine {
            if applied {
                if !self.ids_first {
                    ns.idq |= f.adds;
                }
                ns.ver = f.v + 1;
                ns.buf = 0;
                ns.staged = false;
                if f.txn_only || self.atomic {
                    ns.wm = f.wm;
                } else {
                    ns.txn_due = s.rd;
                }
                ns.followed = f.fresh;
            } else if s.rd == s.wm && s.buf == 0 {
                // (refused, with nothing read of the log: the version missed is applied and the
                // table stays loaded, `Exporter::catch_up`)
                (ns.ver, ns.wm, ns.rd) = (s.nv, Self::tw(s), Self::tw(s));
                ns.staged = false;
            } else {
                // (refused: another took the version; the exporter reads the table again)
                self.replay(&mut ns);
            }
        }
        out.push(ns);
    }
}

impl Model for Export {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            end: 0,
            dur: 0,
            low: 0,
            up: 0,
            del: NONE,
            del_v: 0,
            now: 0,
            acc: [0; N],
            nv: 0,
            files: [0; V],
            wms: [0; V],
            gone: 0,
            ver: 0,
            wm: 0,
            rd: 0,
            buf: 0,
            seen: 0,
            ids: 0,
            idw: 0,
            idq: 0,
            kn: 0,
            fill: NONE,
            staged: false,
            txn_due: NONE,
            skipped: 0,
            fly: None,
            put: [0; V],
            zombie: None,
            followed: false,
            crashes: 0,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        // Append, Sync, Upload (tier pass), Trim (local retention), Tick
        if (s.end as usize) < N {
            let mut ns = *s;
            ns.acc[s.end as usize] = s.now;
            ns.end += 1;
            out.push(ns);
        }
        if s.dur < s.end {
            let mut ns = *s;
            ns.dur += 1;
            out.push(ns);
        }
        // Repair: the peers fill a wiped node's log
        if s.fill != NONE {
            let mut ns = *s;
            ns.fill = if s.fill + 1 >= s.dur {
                NONE
            } else {
                s.fill + 1
            };
            out.push(ns);
        }
        if self.tier && s.up < s.dur {
            let mut ns = *s;
            ns.up += 1;
            out.push(ns);
        }
        if !self.log_window && s.low < if self.tier { s.up } else { s.dur } {
            let mut ns = *s;
            ns.low += 1;
            out.push(ns);
        }
        let stale = |ns: &mut St| {
            ns.followed = false;
            for f in ns.fly.iter_mut().chain(ns.zombie.iter_mut()) {
                f.fresh = false;
            }
        };
        if s.now < T {
            let mut ns = *s;
            ns.now += 1;
            stale(&mut ns);
            out.push(ns);
        }
        // Delete: the stream (or its tenant) deleted below every log it holds
        if s.del == NONE && s.end == s.dur && s.end > 0 {
            let mut ns = *s;
            ns.del = s.end;
            // (a commit sent before the delete may land after it: the next pass removes it)
            let fly = s.fly.into_iter().chain(s.zombie).map(|f| f.v + 1);
            ns.del_v = fly.fold(s.nv, u8::max);
            stale(&mut ns);
            out.push(ns);
        }
        // Crash: the log's unsynced tail and the exporter's memory go; its commit in flight may
        // still land, and its staged Parquet file is an orphan
        if s.crashes < self.crashes {
            let mut ns = *s;
            ns.crashes += 1;
            ns.end = s.dur;
            if let Some(f) = ns.fly.take() {
                ns.zombie = Some(Fly { mine: false, ..f });
            }
            ns.followed = false;
            ns.idq = 0;
            if self.lose {
                let mut wiped = ns;
                (wiped.ids, wiped.idw, wiped.fill) = (0, 0, 0);
                self.replay(&mut wiped);
                out.push(wiped);
            }
            self.replay(&mut ns);
            out.push(ns);
        }
        if let Some(f) = s.fly {
            self.land(s, f, out);
        }
        if let Some(f) = s.zombie {
            let mut ns = *s;
            ns.zombie = None;
            self.land(&ns, f, out);
        }
        // Record (`ids_first` off): the ids of the commit that landed
        if s.idq != 0 {
            let mut ns = *s;
            (ns.ids, ns.idw, ns.idq) = (s.ids | s.idq, s.wm, 0);
            out.push(ns);
        }
        if Self::busy(s) {
            // SendTxn (`atomic` off): the watermark, a version of its own
            if s.txn_due != NONE && s.fly.is_none() && s.ver < V as u8 {
                let mut ns = *s;
                ns.fly = Some(Fly {
                    v: s.ver,
                    adds: 0,
                    removes: self.removes(s),
                    wm: s.txn_due,
                    mine: true,
                    fresh: true,
                    txn_only: true,
                });
                ns.txn_due = NONE;
                out.push(ns);
            }
            return;
        }
        // Fill: the next id the watermark is past the list, from the log; gone with retention,
        // or not there yet
        let here = |k: u8| s.fill == NONE || k < s.fill;
        if s.kn < s.wm && (s.kn < s.low || here(s.kn) || !self.wait_fill) {
            let mut ns = *s;
            if s.kn >= s.low && here(s.kn) {
                ns.seen |= bit(s.kn);
            }
            ns.kn += 1;
            out.push(ns);
        }
        // Read: the next event, from the node's disk, or `PCAP`, or skipped
        let limit = if self.durable { s.dur } else { s.end };
        let held = s.kn >= s.wm || !self.gap_first;
        if held && !s.staged && s.rd < limit && (here(s.rd) || s.rd < s.low) {
            let k = s.rd;
            let mut ns = *s;
            ns.rd += 1;
            let readable = k >= s.low || (self.tier && self.read_cold);
            if !readable {
                if self.count_skipped {
                    ns.skipped |= bit(k);
                }
            } else if !(self.window && Self::ids(Self::held(s, s.seen)) & bit(ID[k as usize]) != 0)
            {
                ns.buf |= bit(k);
                ns.seen |= bit(k);
            }
            out.push(ns);
        }
        // Put: the ids of what is buffered to the node's disk, then its Parquet file
        if !s.staged && s.buf != 0 {
            let mut ns = *s;
            ns.staged = true;
            if self.ids_first {
                (ns.ids, ns.idw) = (
                    s.ids | if self.ids_whole { s.seen } else { s.buf },
                    s.idw.max(s.rd),
                );
            }
            out.push(ns);
        }
        // Send: the commit of the file, the removes and the watermark
        if (s.staged || s.buf == 0) && s.ver < V as u8 {
            let mut adds = s.buf;
            if self.drop_deleted && s.del != NONE {
                adds &= !below(s.del);
            }
            if self.expire {
                adds &= !(0..N as u8)
                    .filter(|&k| Self::expired(s, k))
                    .fold(0, |m, k| m | bit(k));
            }
            let removes = self.removes(s);
            if adds != 0 || removes != 0 || s.rd != s.wm {
                let mut ns = *s;
                if !self.unique_names {
                    ns.put[s.ver as usize] = adds;
                }
                ns.fly = Some(Fly {
                    v: s.ver,
                    adds,
                    removes,
                    wm: if self.atomic { s.rd } else { s.wm },
                    mine: true,
                    fresh: true,
                    txn_only: false,
                });
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        // (the log's and the tier pass's own: what the export is given)
        if s.up > s.dur || s.low > s.dur || s.dur > s.end || (self.tier && s.low > s.up) {
            return Err("Env");
        }
        let tw = Self::tw(s);
        if tw > s.dur {
            return Err("WatermarkDurable");
        }
        let mut held = 0u8;
        for f in Self::live(s) {
            if held & f != 0 {
                return Err("Once");
            }
            held |= f;
        }
        let mut ids = 0u8;
        for k in (0..N as u8).filter(|&k| held & bit(k) != 0 && ID[k as usize] != KEYLESS) {
            if ids & bit(ID[k as usize]) != 0 {
                return Err("DedupOnce");
            }
            ids |= bit(ID[k as usize]);
        }
        if s.del != NONE {
            let added = &s.files[s.del_v as usize..s.nv.max(s.del_v) as usize];
            if added.iter().any(|f| f & below(s.del) != 0) {
                return Err("NoResurrect");
            }
            if s.followed && held & below(s.del) != 0 {
                return Err("DeletesPropagate");
            }
        }
        let gone = |f: u8| {
            f != 0
                && (0..N as u8)
                    .filter(|&k| f & bit(k) != 0)
                    .all(|k| Self::expired(s, k))
        };
        if s.followed && Self::live(s).any(gone) {
            return Err("Expired");
        }
        // (skipped: only what retention took)
        if s.skipped & !below(s.low) != 0 {
            return Err("NoLoss");
        }
        let deleted = |k: u8| s.del != NONE && k < s.del;
        for k in 0..tw {
            // (a copy is its event: one whose first copy expired or was skipped is gone too)
            let gone = deleted(k)
                || (0..=k).any(|t| {
                    (t == k || ID[t as usize] != KEYLESS)
                        && ID[t as usize] == ID[k as usize]
                        && deleted(t) == deleted(k)
                        && (s.skipped & bit(t) != 0 || Self::expired(s, t))
                });
            let there = match ID[k as usize] {
                KEYLESS => held & bit(k) != 0,
                id => ids & bit(id) != 0,
            };
            if !gone && !there {
                return Err("NoLoss");
            }
        }
        if self.tier && s.skipped != 0 {
            return Err("TierNoSkip");
        }
        if self.goal && tw as usize == N {
            return Err("Reached");
        }
        Ok(())
    }
}

fn off(f: fn(&mut Export)) -> CheckResult {
    let mut m = Export::ALL;
    f(&mut m);
    check_safety(&m)
}

macro_rules! case {
    ($name:literal, $expect:expr, $f:expr) => {
        Case {
            name: concat!("export/", $name),
            spec: "Export",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || off($f),
        }
    };
}

pub fn cases() -> Vec<Case> {
    vec![
        case!("MC_export", None, |_| {}),
        case!("MC_export_tier_false", None, |m| m.tier = false),
        // (the full design gets somewhere: a table whose watermark covers every batch)
        case!("MC_export_reaches_the_end", Some("Reached"), |m| m.goal =
            true),
        case!("MC_export_not_durable", Some("WatermarkDurable"), |m| m
            .durable =
            false),
        case!("MC_export_no_window", Some("DedupOnce"), |m| m.window =
            false),
        case!("MC_export_no_rebuild", Some("DedupOnce"), |m| m.rebuild =
            false),
        case!("MC_export_ids_after_commit", Some("DedupOnce"), |m| m
            .ids_first =
            false),
        case!("MC_export_ids_above_watermark", Some("NoLoss"), |m| m
            .ids_below =
            false),
        // (a disk wiped, its log filled from the peers: the ids are the log's)
        case!("MC_export_ids_lost", None, |m| {
            (m.lose, m.log_window) = (true, true);
        }),
        // (the first design: found by this model)
        case!("MC_export_ids_lost_not_whole", Some("DedupOnce"), |m| {
            (m.lose, m.log_window, m.ids_whole) = (true, true, false);
        }),
        // the tolerance: a log kept for less than the window
        case!("MC_export_ids_lost_short_log", Some("DedupOnce"), |m| {
            (m.tier, m.lose) = (false, true);
        }),
        // (review of this change: a node that says its log is whole before it is)
        case!("MC_export_ids_gap_not_read", Some("DedupOnce"), |m| {
            (m.lose, m.log_window, m.gap_first) = (true, true, false);
        }),
        case!("MC_export_ids_lost_not_filled", Some("DedupOnce"), |m| {
            (m.lose, m.log_window, m.wait_fill) = (true, true, false);
        }),
        case!("MC_export_deletes_kept", Some("DeletesPropagate"), |m| m
            .deletes =
            false),
        case!("MC_export_resurrect", Some("NoResurrect"), |m| m
            .drop_deleted =
            false),
        case!("MC_export_never_expires", Some("Expired"), |m| m.expire =
            false),
        case!("MC_export_partial_expiry", Some("NoLoss"), |m| m
            .file_level =
            false),
        case!("MC_export_txn_apart", Some("Once"), |m| m.atomic = false),
        case!("MC_export_overwrite", Some("DeletesPropagate"), |m| m
            .create =
            false),
        case!("MC_export_tier_skips", Some("TierNoSkip"), |m| m
            .read_cold =
            false),
        case!("MC_export_skip_uncounted", Some("NoLoss"), |m| {
            (m.tier, m.count_skipped) = (false, false);
        }),
        // (review of an earlier change: a commit's file named by its version, `PutMode::Overwrite`)
        case!("MC_export_names_reused", Some("NoLoss"), |m| m
            .unique_names =
            false),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the PR configs as a test, so a mutant of the model fails under `cargo test` as it
    /// does under `leader0-models pr`.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in parts_cases()
            .into_iter()
            .chain(window_cases())
            .chain(takeover_cases())
            .chain(shared_cases())
        {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }

    /// Why: as below for the base cases, with the states each reaches: a lost list, a log its
    /// peers fill again and an earlier incarnation's commit change what the model explores, and
    /// a step of theirs that goes wrong without an invariant broken changes a count.
    #[test]
    fn the_base_cases_reach_the_states_they_did() {
        let got: Vec<_> = (cases().into_iter())
            .map(|c| {
                let r = (c.run)();
                assert_eq!(r.violated, c.expect, "{}", c.name);
                (c.name, r.distinct)
            })
            .collect();
        let want = vec![
            ("export/MC_export", 1418942),
            ("export/MC_export_tier_false", 2169688),
            ("export/MC_export_reaches_the_end", 22338),
            ("export/MC_export_not_durable", 468),
            ("export/MC_export_no_window", 22277),
            ("export/MC_export_no_rebuild", 133298),
            ("export/MC_export_ids_after_commit", 426214),
            ("export/MC_export_ids_above_watermark", 3179),
            ("export/MC_export_ids_lost", 1198446),
            ("export/MC_export_ids_lost_not_whole", 1192687),
            ("export/MC_export_ids_lost_short_log", 1140779),
            ("export/MC_export_ids_gap_not_read", 307024),
            ("export/MC_export_ids_lost_not_filled", 385034),
            ("export/MC_export_deletes_kept", 60059),
            ("export/MC_export_resurrect", 1550),
            ("export/MC_export_never_expires", 2912),
            ("export/MC_export_partial_expiry", 48236),
            ("export/MC_export_txn_apart", 20440),
            ("export/MC_export_overwrite", 31419),
            ("export/MC_export_tier_skips", 249),
            ("export/MC_export_skip_uncounted", 615),
            ("export/MC_export_names_reused", 41065),
        ];
        assert_eq!(got, want);
    }

    /// Why (E5): compaction and the messages table keep each span and each message once, and
    /// each of their rules is needed; the states each reaches, so a step that changes what the
    /// model explores changes a count.
    #[test]
    fn the_compaction_cases_reach_the_states_they_did() {
        let got: Vec<_> = compact_cases()
            .into_iter()
            .filter(|c| c.name != "export/MC_export_compact_no_lease")
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let want = vec![
            ("export/MC_export_compact", None, 4068504),
            (
                "export/MC_export_compact_reaches_the_end",
                Some("Reached"),
                11471,
            ),
            (
                "export/MC_export_compact_spans_first",
                Some("NoDangling"),
                78,
            ),
            (
                "export/MC_export_compact_no_carry",
                Some("NoDangling"),
                2170,
            ),
            (
                "export/MC_export_compact_no_recheck",
                Some("NoDangling"),
                6352,
            ),
            (
                "export/MC_export_compact_no_topic_check",
                Some("MsgOnce"),
                1189,
            ),
            (
                "export/MC_export_compact_stale_set",
                Some("NoDangling"),
                2164,
            ),
            (
                "export/MC_export_compact_no_live_check",
                Some("MsgOnce"),
                49948,
            ),
            (
                "export/MC_export_compact_resurrect",
                Some("NoResurrect"),
                118,
            ),
            ("export/MC_export_compact_own_messages", None, 1572430),
            (
                "export/MC_export_compact_no_msg_repair",
                Some("MsgGone"),
                445,
            ),
            ("export/MC_export_compact_overwrite", Some("NoLoss"), 2510),
        ];
        assert_eq!(got, want);
    }

    /// Each shared-table case's verdict and the states it reaches, as the takeover's.
    #[test]
    fn the_shared_cases_reach_the_states_they_did() {
        let got: Vec<_> = shared_cases()
            .into_iter()
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let want = vec![
            ("export/MC_export_shared", None, 520006),
            (
                "export/MC_export_shared_reaches_the_end",
                Some("Reached"),
                26922,
            ),
            ("export/MC_export_shared_replay_all", None, 495006),
            ("export/MC_export_shared_no_txn_check", Some("Once"), 25593),
            ("export/MC_export_shared_settle_all", Some("NoStall"), 277),
            ("export/MC_export_shared_forget_held", Some("NoStall"), 56),
            (
                "export/MC_export_shared_look_at_the_last",
                Some("NoStall"),
                94949,
            ),
            ("export/MC_export_shared_no_look", Some("NoStall"), 24295),
        ];
        assert_eq!(got, want);
    }

    /// Why (mutants of an earlier change's review): `NoLoss` is each log's, at its own bits; a table whose
    /// watermark of the second log passed an event no file holds breaks it, as the first's does.
    #[test]
    fn a_shared_table_missing_an_event_of_either_log_breaks_no_loss() {
        let m = SHARED;
        for l in 0..2 {
            let mut s = m.init()[0];
            s.end[l] = 1;
            (s.nv, s.txn[0][l]) = (1, 1);
            assert_eq!(m.check_inv(&s, true), Err("NoLoss"), "log {l}");
            s.files[0] = bit(l as u8 * SN);
            assert_eq!(m.check_inv(&s, true), Ok(()), "log {l}");
        }
        // (and the goal is a whole table after a move, not before one)
        let goal = ExportShared { goal: true, ..m };
        let mut s = m.init()[0];
        (s.end, s.nv, s.txn[0], s.files[0]) = ([SN; 2], 1, [SN; 2], u8::MAX >> (8 - 2 * SN));
        assert_eq!(goal.check_inv(&s, true), Ok(()), "no move yet");
        s.moves = 1;
        assert_eq!(goal.check_inv(&s, true), Err("Reached"));
    }

    /// Each takeover case's verdict and the states it reaches: a step of `ExportTakeover::next`
    /// that changes what the model explores, though no verdict, changes a count (mutants of an earlier change).
    #[test]
    fn the_takeover_cases_reach_the_states_they_did() {
        let got: Vec<_> = takeover_cases()
            .into_iter()
            .map(|c| {
                let r = (c.run)();
                (c.name, r.violated, r.distinct)
            })
            .collect();
        let want = vec![
            ("export/MC_export_takeover", None, 17832),
            (
                "export/MC_export_takeover_reaches_the_end",
                Some("Reached"),
                1209,
            ),
            ("export/MC_export_takeover_no_lease", None, 26208),
            ("export/MC_export_takeover_overwrite", Some("NoLoss"), 1166),
            ("export/MC_export_takeover_blind_retry", Some("Once"), 2227),
            (
                "export/MC_export_takeover_resurrect",
                Some("NoResurrect"),
                155,
            ),
        ];
        assert_eq!(got, want);
    }
}

/// E2's partition keys (`export.key`, `export.max_open_partitions`; `Exporter::hold`): what a
/// commit opens of a key's partitions. Four events of three key values, a cap of one keyed
/// partition a commit, one key value literally `_other` (the overflow's name). A pass reads
/// events into partitions, and a commit puts a file a partition opened. A partition's day and
/// hour (a client's event time) count as its key value does: one model value stands for a
/// (key, day, hour), and the overflow's is the day and hour of acceptance, which a commit's
/// events share (review of an earlier change: days did not count, and many days were as many PUTs).
///
/// The rules (`crates/export/src/export.rs`):
/// - `cap`: a commit opens at most `max_open_partitions` keyed partitions (`Exporter::hold`).
///   Off: a file a key value, and a key of a million values is a million PUTs a commit.
/// - `overflow`: an event whose key would open one more goes to its topic's `_other`
///   (`Exporter::hold`). Off: it is dropped.
/// - `reserve`: a key value that starts with `_` is written with one more (`key_value`), so no
///   value names the overflow's partition (nor Hive's null). Off: the value `_other` shares it.
///
/// Invariants. `BoundedPuts`: no commit puts more than `CAP + 1` files. `NoLoss`: every event
/// read and committed is in a file. `Distinct`: a partition holds one key value's events, or
/// the overflow's (a reader's `WHERE key = v` reads only v's).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Parts {
    rd: u8,
    /// This commit's partitions: key values opened (bits), and the overflow's events (bits).
    open: u8,
    over: u8,
    /// Each event's partition once committed: its key value's (0..), `OTHER`, or `NONE`.
    at: [u8; PN],
    /// The events in their key value's own partition (not the overflow's).
    own: u8,
    puts_max: u8,
}

const PN: usize = 4;
/// Each event's key value: the third value is the string `_other`.
const KEY: [u8; PN] = [0, 1, 2, 1];
const LITERAL_OTHER: u8 = 2;
const OTHER: u8 = 9;
const CAP: u8 = 1;

struct ExportParts {
    /// `Reached` once every event is committed (progress, as the Export model's `goal`).
    goal: bool,
    cap: bool,
    overflow: bool,
    reserve: bool,
}

impl ExportParts {
    /// The directory a key value's partition is (`Part::dir`): the overflow's, for `_other`
    /// with `reserve` off.
    fn dir(&self, k: u8) -> u8 {
        if k == LITERAL_OTHER && !self.reserve {
            OTHER
        } else {
            k
        }
    }
}

impl Model for ExportParts {
    type State = Parts;

    fn init(&self) -> Vec<Parts> {
        vec![Parts {
            rd: 0,
            open: 0,
            over: 0,
            at: [NONE; PN],
            own: 0,
            puts_max: 0,
        }]
    }

    fn next(&self, s: &Parts, out: &mut Vec<Parts>) {
        // Read: the next event into its key's partition, or the overflow
        if (s.rd as usize) < PN {
            let (k, mut ns) = (KEY[s.rd as usize], *s);
            ns.rd += 1;
            let full = s.open.count_ones() as u8 >= CAP && s.open & bit(k) == 0;
            match (full && self.cap, self.overflow) {
                (false, _) => ns.open |= bit(k),
                (true, true) => ns.over |= bit(s.rd),
                (true, false) => {}
            }
            out.push(ns);
        }
        // Commit: a file a partition opened (`Exporter::commit`)
        if s.open != 0 || s.over != 0 {
            let mut ns = *s;
            let mut dirs = 0u16;
            for (e, &k) in KEY.iter().enumerate().take(s.rd as usize) {
                if s.at[e] != NONE {
                    continue;
                }
                if s.over & bit(e as u8) != 0 {
                    ns.at[e] = OTHER;
                } else if s.open & bit(k) != 0 {
                    ns.at[e] = self.dir(k);
                    ns.own |= bit(e as u8);
                }
                if ns.at[e] != NONE {
                    dirs |= 1 << ns.at[e];
                }
            }
            ns.puts_max = s.puts_max.max(dirs.count_ones() as u8);
            (ns.open, ns.over) = (0, 0);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &Parts, _has_next: bool) -> Result<(), &'static str> {
        if s.puts_max > CAP + 1 {
            return Err("BoundedPuts");
        }
        if self.goal && s.at.iter().all(|&a| a != NONE) {
            return Err("Reached");
        }
        // (an event read, its commit made: no partition open and none waiting)
        if s.open == 0 && s.over == 0 && (0..s.rd as usize).any(|e| s.at[e] == NONE) {
            return Err("NoLoss");
        }
        // (a key value's own partition holds only its events)
        for e in (0..PN).filter(|&e| s.own & bit(e as u8) != 0) {
            if (0..PN).any(|f| s.at[f] == s.at[e] && KEY[f] != KEY[e]) {
                return Err("Distinct");
            }
        }
        Ok(())
    }
}

fn parts(cap: bool, overflow: bool, reserve: bool) -> CheckResult {
    check_safety(&ExportParts {
        goal: false,
        cap,
        overflow,
        reserve,
    })
}

pub fn parts_cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ExportParts",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("export/MC_export_parts", None, || parts(true, true, true)),
        case(
            "export/MC_export_parts_reaches_the_end",
            Some("Reached"),
            || {
                let m = ExportParts {
                    goal: true,
                    cap: true,
                    overflow: true,
                    reserve: true,
                };
                check_safety(&m)
            },
        ),
        case(
            "export/MC_export_parts_uncapped",
            Some("BoundedPuts"),
            || parts(false, true, true),
        ),
        case("export/MC_export_parts_dropped", Some("NoLoss"), || {
            parts(true, false, true)
        }),
        case(
            "export/MC_export_parts_unreserved",
            Some("Distinct"),
            || parts(true, true, false),
        ),
    ]
}

/// The window over a pass of many logs (review of an earlier change): a pass reads a stream's writer logs
/// one after another (`LogId` order), each to what is durable, so it reads one log's events
/// accepted after another's it reads later. Two logs, three events of two ids, each accepted
/// at `now`; a window of `WW`. Events appended once a pass began are the next pass's (the
/// pass reads below `Wal::sync` at its start).
///
/// The rules (`crates/export/src/export.rs`):
/// - `at_end`: the window lets go of ids only once the pass has read every log (`Seen::sweep`
///   at the end of `Exporter::pass_inner`), never as it reads (`Seen::admit`). Off (as it was):
///   each admit let go of the ids a window before the newest accept time read, from any log,
///   so a later log's copy of an id an earlier log's newer event let go of was exported twice.
/// - `from_start`: what it lets go of is a window before the pass's start (its `now`, before
///   `Wal::sync`): whatever a later pass reads was accepted after it. Off (a window before its
///   end): an event accepted during the pass, a copy, is read after its id went.
///
/// - `all_times`: the window holds every accept time of an id within it (`Seen::admit`), as
///   reads come out of accept order. Off (one time an id, the newest exported): a copy of an
///   older time is matched against the newer only, and exported.
///
/// Invariants. `DedupOnce`: no two exported events of an id within the window of each other.
/// `NoLoss`: an event read and not exported has an exported copy within the window.
/// `Reached` (`goal`): every event read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Win {
    now: u8,
    n: u8,
    log: [u8; WE],
    id: [u8; WE],
    acc: [u8; WE],
    pass: bool,
    start: u8,
    /// The events the pass reads: those appended before it began.
    cut: u8,
    /// The log the pass reads.
    cur: u8,
    rd: u8,
    /// The accept times the window holds of each id (bits).
    seen: [u8; 2],
    newest: u8,
    out: u8,
}

const WE: usize = 3;
const WW: u8 = 2;
const WT: u8 = 3;

struct ExportWindow {
    goal: bool,
    at_end: bool,
    from_start: bool,
    all_times: bool,
}

impl ExportWindow {
    fn evict(s: &mut Win, bound: u8) {
        let gone = (0..=WT)
            .filter(|&t| t + WW <= bound)
            .fold(0, |m, t| m | bit(t));
        for m in s.seen.iter_mut() {
            *m &= !gone;
        }
    }
}

impl Model for ExportWindow {
    type State = Win;

    fn init(&self) -> Vec<Win> {
        vec![Win {
            now: 0,
            n: 0,
            log: [0; WE],
            id: [0; WE],
            acc: [0; WE],
            pass: false,
            start: 0,
            cut: 0,
            cur: 0,
            rd: 0,
            seen: [0; 2],
            newest: 0,
            out: 0,
        }]
    }

    fn next(&self, s: &Win, out: &mut Vec<Win>) {
        // Append: an event of either log, of either id, accepted now
        if (s.n as usize) < WE {
            for (l, i) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
                let (mut ns, e) = (*s, s.n as usize);
                (ns.log[e], ns.id[e], ns.acc[e]) = (l, i, s.now);
                ns.n += 1;
                out.push(ns);
            }
        }
        if s.now < WT {
            let mut ns = *s;
            ns.now += 1;
            out.push(ns);
        }
        if !s.pass {
            // Start (`Exporter::pass`): what is durable now is this pass's
            let mut ns = *s;
            (ns.pass, ns.start, ns.cut, ns.cur) = (true, s.now, s.n, 0);
            out.push(ns);
            return;
        }
        // Read (`Exporter::read_log`): the current log's next event, or the next log
        let mut ns = *s;
        let next = (0..s.cut).find(|&e| s.rd & bit(e) == 0 && s.log[e as usize] == s.cur);
        match next {
            Some(e) => {
                let (i, t) = (s.id[e as usize] as usize, s.acc[e as usize]);
                if !self.at_end {
                    ns.newest = s.newest.max(t);
                    let newest = ns.newest;
                    Self::evict(&mut ns, newest);
                }
                ns.rd |= bit(e);
                let copy = (0..=WT).any(|h| ns.seen[i] & bit(h) != 0 && h.abs_diff(t) < WW);
                if !copy {
                    if !self.all_times {
                        ns.seen[i] = 0;
                    }
                    ns.seen[i] |= bit(t);
                    ns.out |= bit(e);
                }
            }
            None if s.cur + 1 < 2 => ns.cur += 1,
            None => {
                // End: every log read to what was durable at the start (`Seen::sweep`)
                if self.at_end {
                    Self::evict(&mut ns, if self.from_start { s.start } else { s.now });
                }
                ns.pass = false;
            }
        }
        out.push(ns);
    }

    fn check_inv(&self, s: &Win, _has_next: bool) -> Result<(), &'static str> {
        for a in (0..WE).filter(|&a| s.out & bit(a as u8) != 0) {
            for b in (a + 1..WE).filter(|&b| s.out & bit(b as u8) != 0) {
                if s.id[a] == s.id[b] && s.acc[a].abs_diff(s.acc[b]) < WW {
                    return Err("DedupOnce");
                }
            }
        }
        for e in (0..WE).filter(|&e| s.rd & bit(e as u8) != 0 && s.out & bit(e as u8) == 0) {
            let copy = |f: usize| s.out & bit(f as u8) != 0 && s.id[f] == s.id[e];
            if !(0..WE).any(|f| copy(f) && s.acc[f].abs_diff(s.acc[e]) < WW) {
                return Err("NoLoss");
            }
        }
        if self.goal && s.rd.count_ones() as usize == WE {
            return Err("Reached");
        }
        Ok(())
    }
}

fn window(goal: bool, at_end: bool, from_start: bool, all_times: bool) -> CheckResult {
    check_safety(&ExportWindow {
        goal,
        at_end,
        from_start,
        all_times,
    })
}

pub fn window_cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ExportWindow",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("export/MC_export_window", None, || {
            window(false, true, true, true)
        }),
        case(
            "export/MC_export_window_reaches_the_end",
            Some("Reached"),
            || window(true, true, true, true),
        ),
        case(
            "export/MC_export_window_by_newest",
            Some("DedupOnce"),
            || window(false, false, true, true),
        ),
        case(
            "export/MC_export_window_from_end",
            Some("DedupOnce"),
            || window(false, true, false, true),
        ),
        case(
            "export/MC_export_window_newest_time",
            Some("DedupOnce"),
            || window(false, true, true, false),
        ),
    ]
}

/// E3's takeover (Enterprise; `crates/cluster`, the export following the archive's owner): a
/// stream's export moves between nodes as the archive's heartbeats say who is first fresh,
/// and an old owner may still be in a pass, reading and committing, after it lost the lease
/// (its look outlived its heartbeat, or it was cut off from the store's heartbeats alone).
/// Two nodes, one log of `TN` events, a Delta table of `TV` versions, a delete; each node
/// begins a pass only while it owns the stream (`lease`), and either may end a pass before it
/// commits: a crash is such an end, its memory gone as an ended pass's (Begin reads the table).
///
/// The rules (`crates/export/src/export.rs`):
/// - `create`: a commit is `PutMode::Create` of the version after the one its pass read
///   (`Exporter::commit`). Off (overwrite): one node's version replaces the other's, and what
///   that version held or removed is lost or live again.
/// - `replay`: a refused commit drops what the pass read and reads the table again
///   (`Exporter::pass`, a failed pass's state reset). Off (a blind retry at the next free
///   version with what it read): the events the other node committed meanwhile are added twice.
/// - `drop_deleted`: a commit writes no event of a log deleted below (`Exporter::commit`, the
///   node's floor), whatever its pass read before the delete. Off: an old owner's commit after
///   the delete adds deleted events again.
/// - `lease`: a node begins a pass only while it owns the stream. Not a safety rule: with it off
///   (any node, any time) the design still holds; the lease only keeps two nodes from doing the
///   same work.
///
/// Invariants. `Once`: no event in two live files. `NoLoss`: every event below the table's
/// watermark and not deleted is in a live file. `NoResurrect`: no version made after the
/// delete holds a deleted event. `Reached` (`goal`): the table covers every event after the
/// lease moved (a model where nothing commits holds the others).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Take {
    end: u8,
    /// Events `0..del` deleted (`NONE`: none), and the versions the table had then.
    del: u8,
    del_v: u8,
    nv: u8,
    files: [u8; TV],
    wms: [u8; TV],
    gone: u8,
    owner: u8,
    /// Each node's pass: in one, the version it read, where it reads, what it read.
    active: [bool; 2],
    ver: [u8; 2],
    rd: [u8; 2],
    buf: [u8; 2],
    moves: u8,
}

const TN: u8 = 3;
const TV: usize = 4;

struct ExportTakeover {
    /// Not a rule: `Reached` once the table covers every event after the lease moved.
    goal: bool,
    create: bool,
    replay: bool,
    drop_deleted: bool,
    lease: bool,
}

impl ExportTakeover {
    fn tw(s: &Take) -> u8 {
        if s.nv == 0 {
            0
        } else {
            s.wms[s.nv as usize - 1]
        }
    }

    fn live(s: &Take) -> impl Iterator<Item = u8> + '_ {
        (0..s.nv as usize)
            .filter(|&v| s.gone & bit(v as u8) == 0)
            .map(|v| s.files[v])
    }

    /// The pass reads the table (`Exporter::replay`): its version, from its watermark.
    fn read_table(s: &mut Take, i: usize) {
        (s.ver[i], s.rd[i], s.buf[i]) = (s.nv, Self::tw(s), 0);
    }
}

impl Model for ExportTakeover {
    type State = Take;

    fn init(&self) -> Vec<Take> {
        vec![Take {
            end: 0,
            del: NONE,
            del_v: 0,
            nv: 0,
            files: [0; TV],
            wms: [0; TV],
            gone: 0,
            owner: 0,
            active: [false; 2],
            ver: [0; 2],
            rd: [0; 2],
            buf: [0; 2],
            moves: 0,
        }]
    }

    fn next(&self, s: &Take, out: &mut Vec<Take>) {
        // Append (durable), Delete (the stream below every event it holds), Move (the lease:
        // another node is first fresh)
        if s.end < TN {
            let mut ns = *s;
            ns.end += 1;
            out.push(ns);
        }
        if s.del == NONE && s.end > 0 {
            let mut ns = *s;
            (ns.del, ns.del_v) = (s.end, s.nv);
            out.push(ns);
        }
        if s.moves < 2 {
            let mut ns = *s;
            (ns.owner, ns.moves) = (1 - s.owner, s.moves + 1);
            out.push(ns);
        }
        let deleted = if s.del == NONE { 0 } else { bit(s.del) - 1 };
        for i in 0..2 {
            if !s.active[i] {
                // Begin: a pass, by the owner (`lease`), reading the table
                if !self.lease || s.owner as usize == i {
                    let mut ns = *s;
                    ns.active[i] = true;
                    Self::read_table(&mut ns, i);
                    out.push(ns);
                }
                continue;
            }
            // Read: the next event, owner still or not
            if s.rd[i] < s.end {
                let mut ns = *s;
                ns.buf[i] |= bit(s.rd[i]);
                ns.rd[i] += 1;
                out.push(ns);
            }
            // Commit: its events, the removes of deleted files, and its watermark
            let mut adds = s.buf[i];
            if self.drop_deleted {
                adds &= !deleted;
            }
            let removes = (0..s.nv)
                .filter(|&v| s.files[v as usize] & deleted != 0)
                .fold(0, |m, v| m | bit(v));
            let moved = s.rd[i] != Self::tw(s) || adds != 0 || removes & !s.gone != 0;
            if moved {
                let mut ns = *s;
                let v = s.ver[i];
                if !self.create || s.nv == v {
                    ns.files[v as usize] = adds;
                    ns.wms[v as usize] = s.rd[i];
                    ns.gone = (s.gone & !bit(v)) | removes;
                    ns.nv = s.nv.max(v + 1);
                    (ns.ver[i], ns.buf[i]) = (v + 1, 0);
                } else if self.replay {
                    Self::read_table(&mut ns, i);
                } else {
                    ns.ver[i] = s.nv;
                }
                out.push(ns);
            }
            // End: the pass is over, or the node crashed
            let mut ns = *s;
            ns.active[i] = false;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &Take, _has_next: bool) -> Result<(), &'static str> {
        let mut held = 0u8;
        for f in Self::live(s) {
            if held & f != 0 {
                return Err("Once");
            }
            held |= f;
        }
        let deleted = if s.del == NONE { 0 } else { bit(s.del) - 1 };
        let want = (bit(Self::tw(s)) - 1) & !deleted;
        if held & want != want {
            return Err("NoLoss");
        }
        if s.del != NONE && (s.del_v..s.nv).any(|v| s.files[v as usize] & deleted != 0) {
            return Err("NoResurrect");
        }
        if self.goal && s.moves > 0 && Self::tw(s) == TN {
            return Err("Reached");
        }
        Ok(())
    }
}

fn takeover(create: bool, replay: bool, drop_deleted: bool, lease: bool) -> CheckResult {
    check_safety(&ExportTakeover {
        goal: false,
        create,
        replay,
        drop_deleted,
        lease,
    })
}

pub fn takeover_cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ExportTakeover",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("export/MC_export_takeover", None, || {
            takeover(true, true, true, true)
        }),
        case(
            "export/MC_export_takeover_reaches_the_end",
            Some("Reached"),
            || {
                check_safety(&ExportTakeover {
                    goal: true,
                    create: true,
                    replay: true,
                    drop_deleted: true,
                    lease: true,
                })
            },
        ),
        case("export/MC_export_takeover_no_lease", None, || {
            takeover(true, true, true, false)
        }),
        case(
            "export/MC_export_takeover_overwrite",
            Some("NoLoss"),
            || takeover(false, true, true, true),
        ),
        case(
            "export/MC_export_takeover_blind_retry",
            Some("Once"),
            || takeover(true, false, true, true),
        ),
        case(
            "export/MC_export_takeover_resurrect",
            Some("NoResurrect"),
            || takeover(true, true, false, true),
        ),
    ]
}

/// E3's shared table (review of an earlier change): a tenant's table has a writer a stream, as each of its
/// streams' archivers is its own node, so two nodes commit to one table by design, each its own
/// log, and the lease of a log may move while the other node has the table loaded. Two nodes,
/// two logs of `SN` events (log 0 on node 0, log 1 on node 1, one of them moving once), a
/// Delta table of `SV` versions, a restart of either node. A node keeps the table it read and
/// what it read of its logs across passes (`State`), as the code does.
///
/// The rules (`crates/export/src/export.rs`):
/// - `rebase`: a commit refused (another node took the version) reads the versions it missed and
///   commits again at the next free one with what it read (`Exporter::catch_up`). Off: it
///   forgets the table and what it read and replays the whole log (`Exporter::pass`, a failed
///   pass's reset), every time the other writer commits first: it holds, at a cost (an earlier change's
///   review: two writers each refusing the other, the whole log replayed each time).
/// - `txn_check`: the rebase drops what it read, and reads the table again, if a version it
///   missed moved the watermark of a log it read (`Exporter::catch_up`). Off: an old owner
///   commits its events of a log the new owner committed meanwhile, twice in the table.
/// - `keep_noted`: a pass leaves a log of a stream another node exports noted
///   (`Exporter::pass`, the `continue`). Off: settled, its tail is never read once its stream
///   is this node's, until it is appended to again.
/// - `note_held`: a node with no table loaded (a restart, a failed pass) notes every log it holds
///   (`Exporter::pass`). Off: a restarted node knows only what is appended after, and the tail
///   of a log it takes over waits.
/// - `look`: the log's commits up to the newest may be deleted once a checkpoint covers them
///   (Delta's log cleanup), and their version numbers are free again. A node commits only where
///   the log says no version past the one it read (`Exporter::past`); else it is refused, and
///   reads the table from the checkpoint (`Exporter::missed`). Off: its commit takes a number
///   under the checkpoint, which no reader reads, and what it held is lost.
/// - `past`: it looks for any later version, not for the last it read: a cleanup may leave a
///   commit (its delete failed, or is yet to come), and the one after it is free all the same.
///   Off: as `look`'s, for the node that read up to the one left.
///   Assumed: no cleanup between the look and the commit (a log's retention is days).
///
/// Invariants: `Once` and `NoLoss` (each event below a log's watermark in the table once) and
/// `NoStall`: a log the table lacks events of is noted, or being read, at its owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Share {
    end: [u8; 2],
    owner: [u8; 2],
    moves: u8,
    restarts: u8,
    nv: u8,
    /// The versions below it are cleaned up: a checkpoint holds the table there.
    clean: u8,
    /// The one of them the cleanup left (0: none), counted from 1.
    kept: u8,
    files: [u8; SV],
    txn: [[u8; 2]; SV],
    loaded: [bool; 2],
    ver: [u8; 2],
    tx: [[u8; 2]; 2],
    rd: [[u8; 2]; 2],
    buf: [u8; 2],
    set: [u8; 2],
    noted: [u8; 2],
}

const SN: u8 = 2;
const SV: usize = 4;

struct ExportShared {
    /// Not a rule: `Reached` once the table holds every event after a lease moved.
    goal: bool,
    rebase: bool,
    txn_check: bool,
    keep_noted: bool,
    note_held: bool,
    look: bool,
    past: bool,
}

impl ExportShared {
    fn tw(s: &Share) -> [u8; 2] {
        if s.nv == 0 {
            [0; 2]
        } else {
            s.txn[s.nv as usize - 1]
        }
    }

    fn held(s: &Share) -> u8 {
        (0..2)
            .filter(|&l| s.end[l] > 0)
            .fold(0, |m, l| m | bit(l as u8))
    }

    /// The table read (`Exporter::replay`): its version and watermarks, nothing read past them.
    fn load(s: &mut Share, i: usize) {
        (s.loaded[i], s.ver[i], s.tx[i], s.rd[i]) = (true, s.nv, Self::tw(s), Self::tw(s));
        (s.buf[i], s.set[i]) = (0, 0);
    }

    /// What a node read goes, and its table (`Exporter::pass`, a failed pass's state reset).
    fn forget(&self, s: &mut Share, i: usize) {
        (s.loaded[i], s.buf[i], s.set[i]) = (false, 0, 0);
        if self.note_held {
            s.noted[i] |= Self::held(s);
        }
    }
}

impl Model for ExportShared {
    type State = Share;

    fn init(&self) -> Vec<Share> {
        vec![Share {
            end: [0; 2],
            owner: [0, 1],
            moves: 0,
            restarts: 0,
            nv: 0,
            clean: 0,
            kept: 0,
            files: [0; SV],
            txn: [[0; 2]; SV],
            loaded: [false; 2],
            ver: [0; 2],
            tx: [[0; 2]; 2],
            rd: [[0; 2]; 2],
            buf: [0; 2],
            set: [0; 2],
            noted: [0; 2],
        }]
    }

    fn next(&self, s: &Share, out: &mut Vec<Share>) {
        for l in 0..2 {
            // Append: durable on both nodes, which note it (`Dirty::note`)
            if s.end[l] < SN {
                let mut ns = *s;
                ns.end[l] += 1;
                ns.noted = [s.noted[0] | bit(l as u8), s.noted[1] | bit(l as u8)];
                out.push(ns);
            }
            // Move: the log's lease (the archive's first fresh node)
            if s.moves < 1 {
                let mut ns = *s;
                (ns.owner[l], ns.moves) = (1 - s.owner[l], 1);
                out.push(ns);
            }
        }
        // Cleanup: a checkpoint of the newest version, and the commits up to it deleted, but one
        if s.clean == 0 && s.nv > 0 {
            out.extend((0..=s.nv).map(|kept| Share {
                clean: s.nv,
                kept,
                ..*s
            }));
        }
        for i in 0..2 {
            // Restart: the node's memory goes
            if s.restarts < 1 {
                let mut ns = *s;
                ns.noted[i] = 0;
                ns.restarts = 1;
                self.forget(&mut ns, i);
                out.push(ns);
            }
            if !s.loaded[i] {
                let mut ns = *s;
                Self::load(&mut ns, i);
                out.push(ns);
                continue;
            }
            // Pass: the logs noted it exports join what it reads, and are settled; the others
            // stay noted (`keep_noted`)
            let owned = (0..2)
                .filter(|&l| s.owner[l] as usize == i)
                .fold(0, |m, l| m | bit(l as u8));
            if s.noted[i] != 0 {
                let mut ns = *s;
                ns.set[i] |= s.noted[i] & owned;
                ns.noted[i] &= if self.keep_noted { !owned } else { 0 };
                out.push(ns);
            }
            // Read: the next event of a log it reads, owner still or not
            for l in 0..2 {
                if s.set[i] & bit(l as u8) != 0 && s.rd[i][l] < s.end[l] {
                    let mut ns = *s;
                    ns.buf[i] |= bit(l as u8 * SN + s.rd[i][l]);
                    ns.rd[i][l] += 1;
                    out.push(ns);
                }
            }
            // Commit: its events and the watermarks of the logs it reads, `PutMode::Create` of
            // the version after its table's
            let reads = |l: usize| s.set[i] & bit(l as u8) != 0;
            let moved = s.buf[i] != 0;
            let free = s.ver[i] < s.clean && s.kept != s.ver[i] + 1;
            let last_there = s.ver[i] > 0 && s.kept == s.ver[i];
            let looks = self.look && (self.past || !last_there);
            if moved && (s.nv as usize) < SV {
                let mut ns = *s;
                if s.ver[i] == s.nv {
                    let v = s.nv as usize;
                    let mut txn = Self::tw(s);
                    for l in (0..2).filter(|&l| reads(l)) {
                        txn[l] = s.rd[i][l];
                        ns.tx[i][l] = s.rd[i][l];
                    }
                    (ns.files[v], ns.txn[v], ns.nv) = (s.buf[i], txn, s.nv + 1);
                    (ns.ver[i], ns.buf[i]) = (s.nv + 1, 0);
                    // (a log read to its end is done with until it is noted again)
                    for l in 0..2 {
                        if s.rd[i][l] == s.end[l] {
                            ns.set[i] &= !bit(l as u8);
                        }
                    }
                } else if free && !looks {
                    // (the number is free: the commit lands where no reader looks)
                    for l in (0..2).filter(|&l| reads(l)) {
                        ns.tx[i][l] = s.rd[i][l];
                        if s.rd[i][l] == s.end[l] {
                            ns.set[i] &= !bit(l as u8);
                        }
                    }
                    (ns.ver[i], ns.buf[i]) = (s.ver[i] + 1, 0);
                } else {
                    let tw = Self::tw(s);
                    let conflict = (0..2).any(|l| reads(l) && tw[l] != s.tx[i][l]);
                    if !self.rebase || (conflict && self.txn_check) {
                        self.forget(&mut ns, i);
                    } else {
                        ns.ver[i] = s.nv;
                        for l in (0..2).filter(|&l| !reads(l)) {
                            (ns.tx[i][l], ns.rd[i][l]) = (tw[l], tw[l]);
                        }
                    }
                }
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &Share, _has_next: bool) -> Result<(), &'static str> {
        let mut held = 0u8;
        for &f in &s.files[..s.nv as usize] {
            if held & f != 0 {
                return Err("Once");
            }
            held |= f;
        }
        let tw = Self::tw(s);
        for (l, &w) in tw.iter().enumerate() {
            let want = ((1u8 << w) - 1) << (l as u8 * SN);
            if held & want != want {
                return Err("NoLoss");
            }
            let o = s.owner[l] as usize;
            if w < s.end[l] && (s.noted[o] | s.set[o]) & bit(l as u8) == 0 {
                return Err("NoStall");
            }
        }
        if self.goal && s.moves > 0 && tw == [SN; 2] {
            return Err("Reached");
        }
        Ok(())
    }
}

/// Every rule on.
const SHARED: ExportShared = ExportShared {
    goal: false,
    rebase: true,
    txn_check: true,
    keep_noted: true,
    note_held: true,
    look: true,
    past: true,
};

pub fn shared_cases() -> Vec<Case> {
    let case = |name, expect, run| Case {
        name,
        spec: "ExportShared",
        source_file: file!(),
        expect,
        nightly: false,
        run,
    };
    vec![
        case("export/MC_export_shared", None, || check_safety(&SHARED)),
        case(
            "export/MC_export_shared_reaches_the_end",
            Some("Reached"),
            || {
                check_safety(&ExportShared {
                    goal: true,
                    ..SHARED
                })
            },
        ),
        case("export/MC_export_shared_replay_all", None, || {
            check_safety(&ExportShared {
                rebase: false,
                ..SHARED
            })
        }),
        case("export/MC_export_shared_no_txn_check", Some("Once"), || {
            check_safety(&ExportShared {
                txn_check: false,
                ..SHARED
            })
        }),
        case(
            "export/MC_export_shared_settle_all",
            Some("NoStall"),
            || {
                check_safety(&ExportShared {
                    keep_noted: false,
                    ..SHARED
                })
            },
        ),
        case(
            "export/MC_export_shared_forget_held",
            Some("NoStall"),
            || {
                check_safety(&ExportShared {
                    note_held: false,
                    ..SHARED
                })
            },
        ),
        case(
            "export/MC_export_shared_look_at_the_last",
            Some("NoStall"),
            || {
                check_safety(&ExportShared {
                    past: false,
                    ..SHARED
                })
            },
        ),
        case("export/MC_export_shared_no_look", Some("NoStall"), || {
            check_safety(&ExportShared {
                look: false,
                ..SHARED
            })
        }),
    ]
}

/// E5 (section 4): an `otel_traces` scope is two tables, `spans` and `messages`, and
/// compaction merges a partition's small files. One stream (one partition of each table) of
/// `CN` spans, each naming some of two messages (`MSG`); a delete of the stream below every
/// span it holds, after which later spans name the same messages again; two nodes, the lease
/// moving once, either one's pass ending (a crash: what it read and staged goes) at any step,
/// and an old owner's pass going on after the lease moved (what a crashed node's commit in
/// flight is). Each table a Delta log of `CV` versions, each version a file (or none), the
/// versions it removes, and (spans) the watermark.
///
/// The rules, and the code each is (`crates/export/src/export.rs`):
/// - `msg_first`: a pass commits a span's messages before the span (`Exporter::commit`, the
///   messages table's commit first). Off: a span's file lands, its messages not yet, and a
///   crash leaves it naming messages no table holds.
/// - `carry` (review of an earlier change): a delete may be below some spans of a stream only (a writer's
///   log of a later epoch in flight survives it), so a messages file of the deleted spans may
///   hold a message a surviving span names (deduplicated against it). The commit that removes
///   messages files writes again those the live spans that survive still name, as the spans
///   table is just before it (`Exporter::carried`); compaction merges no file of deleted spans
///   alone (`Exporter::merge` drops a merge that holds one: no compaction at all is always a
///   step here). Off: the surviving span names a message no table holds.
/// - `recheck` (review of an earlier change): a spans commit goes only if no other writer committed to the
///   messages table since the pass chose its messages against it (`Exporter::commit`); else the
///   pass is read again. Off: another writer's removal leaves the span naming nothing.
/// - `topic_check`: a messages commit refused (another writer took the version) goes on only if
///   no version it missed touched a partition of its topics (`Exporter::catch_up_messages`);
///   else the pass is read again. Off: the messages it chose against the version it read are
///   written though another writer wrote them meanwhile: twice in the partition.
/// - `live_set`: the messages a partition holds are its live files' at the version committed
///   on, without those the same commit removes (`Exporter::known`). Off (every file ever
///   read, a cache that keeps a removed file's): a message of a deleted file is not written
///   again for a later span that names it.
/// - `live_check`: a compaction commits only if every file it merges is live in the version it
///   commits on (`Exporter::compact`). Off: two compactions of the same files (the old owner's
///   and the new one's) both land, and their rows are twice in the table.
/// - `drop_deleted`: what is written (a span's file, its messages, a merged file) holds nothing
///   of a log deleted below, and a compaction a delete overtook is dropped (`Exporter::compact`,
///   the floor read again before its commit). Off: a merged file brings deleted rows back.
/// - `msg_repair`: the messages files that spans of both sides of the delete named are removed as
///   those of deleted spans alone are, `carry` writing again what surviving spans name
///   (`mixed`). Off: what deleted spans alone named stays beside the others' messages.
/// - `create`: every commit is `PutMode::Create` of the next version. Off: one writer's commit
///   replaces another's version.
/// - `lease`: a pass begins only at the stream's owner. Not a safety rule.
///
/// A spans file goes once every span in it is deleted (its newest epoch below the floor, as
/// `Exporter::follow` removes it).
///
/// Invariants. `Once`: no span in two live files. `NoLoss`: every span below the watermark, not
/// deleted, in a live file. `NoResurrect`: no version (of either table) made after the delete
/// holds a deleted span or a message only deleted spans named. `MsgOnce`: no message in two
/// live files of the partition. `NoDangling`: every message a live, undeleted span names is
/// in a live messages file. `MsgGone`: with no messages file left to remove, every message in a
/// live one is named by a span that is not deleted. `Reached` (`goal`): the watermark covers every span and a
/// compaction landed (the model gets there).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Cmp {
    end: u8,
    del: u8,
    del_v: u8,
    mdel_v: u8,
    // the spans table: each version's file (spans), watermark, and the versions it removes
    nv: u8,
    files: [u8; CV],
    wms: [u8; CV],
    rem: [u8; CV],
    // the messages table: each version's file (messages), the spans that named them, removes
    mnv: u8,
    mfiles: [u8; CV],
    mev: [u8; CV],
    mrem: [u8; CV],
    owner: u8,
    moves: u8,
    staged: u8,
    merged: u8,
    // each node's pass: the versions of its tables, the watermark it read, where it reads,
    // what it read, whether that read's messages are committed
    active: [bool; 2],
    ver: [u8; 2],
    mver: [u8; 2],
    tx: [u8; 2],
    rd: [u8; 2],
    buf: [u8; 2],
    msg_ok: [bool; 2],
    // its compaction: the table (0 none, 1 spans, 2 messages), the versions it merges, the
    // merged file and (messages) the spans that named it, the version it commits at, and
    // whether the stream was deleted when it read
    ctab: [u8; 2],
    cfrom: [u8; 2],
    cfile: [u8; 2],
    cprov: [u8; 2],
    cver: [u8; 2],
    cdel: [bool; 2],
}

const CN: u8 = 3;
const CV: usize = 6;
/// The messages each span names: the second names the first's again, as a model call
/// repeats the conversation so far.
const MSG: [u8; CN as usize] = [0b01, 0b11, 0b10];
/// As `MSG`, but one of the first's messages is its own alone till the third names it.
const MSG_OWN: [u8; CN as usize] = [0b11, 0b10, 0b01];

#[allow(clippy::struct_excessive_bools)]
struct ExportCompact {
    goal: bool,
    msgs: [u8; CN as usize],
    msg_first: bool,
    carry: bool,
    recheck: bool,
    topic_check: bool,
    live_set: bool,
    live_check: bool,
    drop_deleted: bool,
    msg_repair: bool,
    create: bool,
    lease: bool,
}

impl ExportCompact {
    const ALL: Self = Self {
        goal: false,
        msgs: MSG,
        msg_first: true,
        carry: true,
        recheck: true,
        topic_check: true,
        live_set: true,
        live_check: true,
        drop_deleted: true,
        msg_repair: true,
        create: true,
        lease: true,
    };

    /// The versions below `at` that no version below `at` removes.
    fn live(rem: &[u8; CV], at: u8) -> u8 {
        let gone = (0..at as usize).fold(0, |m, w| m | rem[w]);
        below(at) & !gone
    }

    fn of(files: &[u8; CV], versions: u8) -> u8 {
        (0..CV)
            .filter(|&v| versions & bit(v as u8) != 0)
            .fold(0, |m, v| m | files[v])
    }

    fn tw(s: &Cmp) -> u8 {
        if s.nv == 0 {
            0
        } else {
            s.wms[s.nv as usize - 1]
        }
    }

    fn deleted(s: &Cmp) -> u8 {
        if s.del == NONE { 0 } else { below(s.del) }
    }

    /// What is written of spans `ev`: none deleted (`drop_deleted`).
    fn kept(&self, s: &Cmp, ev: u8) -> u8 {
        if self.drop_deleted {
            ev & !Self::deleted(s)
        } else {
            ev
        }
    }

    fn named(&self, ev: u8) -> u8 {
        (0..CN)
            .filter(|&k| ev & bit(k) != 0)
            .fold(0, |m, k| m | self.msgs[k as usize])
    }

    /// The pass reads both tables again (`Exporter::replay`), from the watermark.
    fn load(s: &mut Cmp, i: usize) {
        let tw = Self::tw(s);
        (s.ver[i], s.mver[i], s.tx[i], s.rd[i], s.buf[i]) = (s.nv, s.mnv, tw, tw, 0);
        (s.msg_ok[i], s.ctab[i]) = (true, 0);
    }

    /// The messages files a commit at `view` removes (`Exporter::follow`): live, of spans all
    /// deleted, or of some that are (`msg_repair`).
    fn msg_removes(&self, s: &Cmp, view: u8) -> u8 {
        let d = Self::deleted(s);
        (0..view)
            .filter(|&u| Self::live(&s.mrem, view) & bit(u) != 0)
            .filter(|&u| {
                let named = s.mev[u as usize];
                named & d != 0 && (named & !d == 0 || self.msg_repair)
            })
            .fold(0, |m, u| m | bit(u))
    }

    fn commit_messages(&self, s: &Cmp, i: usize, out: &mut Vec<Cmp>) {
        let view = s.mver[i];
        let rm = self.msg_removes(s, view);
        let known = match self.live_set {
            true => Self::of(&s.mfiles, Self::live(&s.mrem, view) & !rm),
            false => Self::of(&s.mfiles, below(view)),
        };
        let prov = self.kept(s, s.buf[i]);
        // (`carry`: a commit that removes messages files writes again those its view's live
        // spans that survive the delete still name)
        // (against the spans table as it is: the code reads the spans versions it missed just
        // before this commit, `Exporter::commit_messages`; the window between that read and the
        // commit landing, two exporters' overlap at a takeover, is not modelled)
        let surviving = Self::of(&s.files, Self::live(&s.rem, s.nv)) & !Self::deleted(s);
        let carry = match self.carry && rm != 0 {
            true => self.named(surviving) & !known,
            false => 0,
        };
        let write = (self.named(prov) | carry) & !known;
        let prov = if carry != 0 { prov | surviving } else { prov };
        let mut ns = *s;
        if write == 0 && rm == 0 {
            ns.msg_ok[i] = true;
            out.push(ns);
            return;
        }
        let at = if s.mnv == view || !self.create {
            view
        } else if !self.topic_check {
            s.mnv
        } else {
            Self::load(&mut ns, i);
            out.push(ns);
            return;
        };
        if at as usize >= CV {
            return;
        }
        let v = at as usize;
        ns.mfiles[v] = write;
        ns.mev[v] = if write == 0 { 0 } else { prov };
        ns.mrem[v] = rm & Self::live(&s.mrem, at);
        ns.mnv = s.mnv.max(at + 1);
        (ns.mver[i], ns.msg_ok[i]) = (ns.mnv, true);
        out.push(ns);
    }

    fn commit_spans(&self, s: &Cmp, i: usize, out: &mut Vec<Cmp>) {
        if self.msg_first && !s.msg_ok[i] {
            return;
        }
        // (`recheck`: the messages its spans name were chosen against a version of the messages
        // table; one another writer made since may have removed them: the pass is read again)
        if self.recheck && s.mnv != s.mver[i] {
            let mut ns = *s;
            Self::load(&mut ns, i);
            out.push(ns);
            return;
        }
        let view = s.ver[i];
        let d = Self::deleted(s);
        let adds = self.kept(s, s.buf[i]);
        let rm = (0..view)
            .filter(|&u| Self::live(&s.rem, view) & bit(u) != 0)
            .filter(|&u| s.files[u as usize] != 0 && s.files[u as usize] & !d == 0)
            .fold(0, |m, u| m | bit(u));
        if s.rd[i] == Self::tw(s) && adds == 0 && rm == 0 {
            return;
        }
        let mut ns = *s;
        if s.nv != view && self.create {
            // (`Exporter::catch_up`: rebased while the watermark is its own, else read again)
            if Self::tw(s) == s.tx[i] {
                ns.ver[i] = s.nv;
            } else {
                Self::load(&mut ns, i);
            }
            out.push(ns);
            return;
        }
        if view as usize >= CV {
            return;
        }
        let v = view as usize;
        (ns.files[v], ns.wms[v], ns.rem[v]) = (adds, s.rd[i], rm);
        ns.nv = s.nv.max(view + 1);
        (ns.ver[i], ns.tx[i], ns.buf[i]) = (ns.nv, s.rd[i], 0);
        out.push(ns);
    }

    fn stage(&self, s: &Cmp, i: usize, out: &mut Vec<Cmp>) {
        let d = Self::deleted(s);
        // spans: every live file of its view
        let l = (0..s.ver[i])
            .filter(|&u| Self::live(&s.rem, s.ver[i]) & bit(u) != 0 && s.files[u as usize] != 0)
            .fold(0, |m, u| m | bit(u));
        if l.count_ones() >= 2 {
            let mut ns = *s;
            (ns.ctab[i], ns.cfrom[i], ns.cver[i]) = (1, l, s.ver[i]);
            (ns.cfile[i], ns.cprov[i]) = (self.kept(s, Self::of(&s.files, l)), 0);
            (ns.cdel[i], ns.staged) = (s.del != NONE, s.staged + 1);
            out.push(ns);
        }
        // messages: every live file of its view but those of deleted spans alone (the
        // commit that removes them writes again what surviving spans name: `carry`)
        let l = (0..s.mver[i])
            .filter(|&u| Self::live(&s.mrem, s.mver[i]) & bit(u) != 0 && s.mfiles[u as usize] != 0)
            .filter(|&u| !self.drop_deleted || s.mev[u as usize] & !d != 0)
            .fold(0, |m, u| m | bit(u));
        if l.count_ones() >= 2 {
            let keep = l;
            let mut ns = *s;
            (ns.ctab[i], ns.cfrom[i], ns.cver[i]) = (2, l, s.mver[i]);
            (ns.cfile[i], ns.cprov[i]) = (Self::of(&s.mfiles, keep), Self::of(&s.mev, keep));
            (ns.cdel[i], ns.staged) = (s.del != NONE, s.staged + 1);
            out.push(ns);
        }
    }

    fn compact(&self, s: &Cmp, i: usize, out: &mut Vec<Cmp>) {
        let mut ns = *s;
        let spans = s.ctab[i] == 1;
        // (a delete since the files were read: the merge is dropped, read again next pass)
        if self.drop_deleted && s.cdel[i] != (s.del != NONE) {
            ns.ctab[i] = 0;
            out.push(ns);
            return;
        }
        let (n, rem) = if spans {
            (s.nv, &s.rem)
        } else {
            (s.mnv, &s.mrem)
        };
        let at = s.cver[i];
        if n != at && self.create {
            if spans && Self::tw(s) != s.tx[i] {
                Self::load(&mut ns, i);
            } else if !self.live_check || s.cfrom[i] & !Self::live(rem, n) == 0 {
                ns.cver[i] = n;
            } else {
                ns.ctab[i] = 0;
            }
            out.push(ns);
            return;
        }
        if at as usize >= CV {
            return;
        }
        let v = at as usize;
        if spans {
            (ns.files[v], ns.wms[v], ns.rem[v]) = (s.cfile[i], Self::tw(s), s.cfrom[i]);
            ns.nv = s.nv.max(at + 1);
            ns.ver[i] = ns.nv;
        } else {
            (ns.mfiles[v], ns.mev[v], ns.mrem[v]) = (s.cfile[i], s.cprov[i], s.cfrom[i]);
            ns.mnv = s.mnv.max(at + 1);
            ns.mver[i] = ns.mnv;
        }
        (ns.ctab[i], ns.merged) = (0, s.merged + 1);
        out.push(ns);
    }
}

impl Model for ExportCompact {
    type State = Cmp;

    fn init(&self) -> Vec<Cmp> {
        vec![Cmp {
            end: 0,
            del: NONE,
            del_v: 0,
            mdel_v: 0,
            nv: 0,
            files: [0; CV],
            wms: [0; CV],
            rem: [0; CV],
            mnv: 0,
            mfiles: [0; CV],
            mev: [0; CV],
            mrem: [0; CV],
            owner: 0,
            moves: 0,
            staged: 0,
            merged: 0,
            active: [false; 2],
            ver: [0; 2],
            mver: [0; 2],
            tx: [0; 2],
            rd: [0; 2],
            buf: [0; 2],
            msg_ok: [true; 2],
            ctab: [0; 2],
            cfrom: [0; 2],
            cfile: [0; 2],
            cprov: [0; 2],
            cver: [0; 2],
            cdel: [false; 2],
        }]
    }

    fn next(&self, s: &Cmp, out: &mut Vec<Cmp>) {
        // Append (durable), Delete (the stream below every span it holds), Move (the lease)
        if s.end < CN {
            let mut ns = *s;
            ns.end += 1;
            out.push(ns);
        }
        // (a delete below the epochs of some spans only: a writer's log of a later epoch in
        // flight survives it, `LocalNode::delete_stream`)
        if s.del == NONE && s.end > 0 && s.end < CN {
            for del in 1..=s.end {
                let mut ns = *s;
                (ns.del, ns.del_v, ns.mdel_v) = (del, s.nv, s.mnv);
                out.push(ns);
            }
        }
        if s.moves < 1 {
            let mut ns = *s;
            (ns.owner, ns.moves) = (1 - s.owner, 1);
            out.push(ns);
        }
        for i in 0..2 {
            if !s.active[i] {
                if !self.lease || s.owner as usize == i {
                    let mut ns = *s;
                    ns.active[i] = true;
                    Self::load(&mut ns, i);
                    out.push(ns);
                }
                continue;
            }
            // Read the next span, owner still or not
            if s.rd[i] < s.end {
                let mut ns = *s;
                ns.buf[i] |= bit(s.rd[i]);
                (ns.rd[i], ns.msg_ok[i]) = (s.rd[i] + 1, false);
                out.push(ns);
            }
            self.commit_messages(s, i, out);
            self.commit_spans(s, i, out);
            if s.ctab[i] == 0 && s.staged < 2 {
                self.stage(s, i, out);
            }
            if s.ctab[i] != 0 {
                self.compact(s, i, out);
            }
            // End: the pass is over, or the node crashed
            let mut ns = *s;
            ns.active[i] = false;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &Cmp, _has_next: bool) -> Result<(), &'static str> {
        let d = Self::deleted(s);
        let (mut held, mut msgs) = (0u8, 0u8);
        for v in 0..s.nv {
            if Self::live(&s.rem, s.nv) & bit(v) != 0 {
                if held & s.files[v as usize] != 0 {
                    return Err("Once");
                }
                held |= s.files[v as usize];
            }
        }
        for v in 0..s.mnv {
            if Self::live(&s.mrem, s.mnv) & bit(v) != 0 {
                if msgs & s.mfiles[v as usize] != 0 {
                    return Err("MsgOnce");
                }
                msgs |= s.mfiles[v as usize];
            }
        }
        let want = below(Self::tw(s)) & !d;
        if held & want != want {
            return Err("NoLoss");
        }
        let gone = (s.del_v..s.nv).any(|v| s.files[v as usize] & d != 0)
            || (s.mdel_v..s.mnv).any(|v| s.mev[v as usize] != 0 && s.mev[v as usize] & !d == 0);
        if s.del != NONE && gone {
            return Err("NoResurrect");
        }
        if self.named(held & !d) & !msgs != 0 {
            return Err("NoDangling");
        }
        if self.msg_removes(s, s.mnv) == 0 && msgs & !self.named(below(s.end) & !d) != 0 {
            return Err("MsgGone");
        }
        if self.goal && Self::tw(s) == CN && s.merged > 0 {
            return Err("Reached");
        }
        Ok(())
    }
}

fn compact_off(f: fn(&mut ExportCompact)) -> CheckResult {
    let mut m = ExportCompact::ALL;
    f(&mut m);
    check_safety(&m)
}

macro_rules! compact_case {
    ($name:literal, $expect:expr, $f:expr) => {
        Case {
            name: concat!("export/", $name),
            spec: "ExportCompact",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || compact_off($f),
        }
    };
}

pub fn compact_cases() -> Vec<Case> {
    vec![
        compact_case!("MC_export_compact", None, |_| {}),
        compact_case!("MC_export_compact_reaches_the_end", Some("Reached"), |m| {
            m.goal = true
        }),
        compact_case!("MC_export_compact_no_lease", None, |m| m.lease = false),
        compact_case!("MC_export_compact_spans_first", Some("NoDangling"), |m| m
            .msg_first =
            false),
        // (review of an earlier change: a delete below some spans removed the file of a message a
        // surviving span named)
        compact_case!("MC_export_compact_no_carry", Some("NoDangling"), |m| m
            .carry =
            false),
        compact_case!("MC_export_compact_no_recheck", Some("NoDangling"), |m| m
            .recheck =
            false),
        compact_case!("MC_export_compact_no_topic_check", Some("MsgOnce"), |m| m
            .topic_check =
            false),
        compact_case!("MC_export_compact_stale_set", Some("NoDangling"), |m| m
            .live_set =
            false),
        compact_case!("MC_export_compact_no_live_check", Some("MsgOnce"), |m| m
            .live_check =
            false),
        compact_case!("MC_export_compact_resurrect", Some("NoResurrect"), |m| m
            .drop_deleted =
            false),
        compact_case!("MC_export_compact_own_messages", None, |m| m.msgs = MSG_OWN),
        compact_case!("MC_export_compact_no_msg_repair", Some("MsgGone"), |m| {
            (m.msgs, m.msg_repair) = (MSG_OWN, false)
        }),
        compact_case!("MC_export_compact_overwrite", Some("NoLoss"), |m| m
            .create =
            false),
    ]
}
