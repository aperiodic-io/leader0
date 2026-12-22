//! SyncLoop (the design notes §6.2): the one object-store sync loop that a node
//! alone (`tier::Uploader`, Core) and a cluster's destinations (`archive::Dest`, Enterprise)
//! both run, `tier::Sync` in crates/node/src/tier.rs. Modelled before the two loops were merged,
//! as AGENTS.md asks, and each loop as it was checked against it: `MC_sync_core_before` is the
//! node alone's loop before the merge and fails (`Idempotent`, below); the destination's kept
//! every rule, and `MC_sync` is it as much as the merged loop.
//!
//! One log of up to two nodes over one destination: node 0 its first archiver, node 1 the next
//! of its list, which takes over when node 0's heartbeat lapses. Packs are `Tiered`'s (one chunk
//! and the marks of its put), in a few slots. A pass of a node puts the log's bytes past what
//! its `REMOTE` table says the store holds, with the marks it decided; a look (the sweep:
//! `Uploader::adopt`, `Dest::sweep`, both through `Uploader::view`) lists the store, removes
//! packs cut short and takes what the packs hold into `REMOTE`; compaction rewrites a pack below
//! the remote floor or a tomb. Faults: a crash
//! mid-pass (the PUT lands, its record does not), a torn PUT, a PUT whose answer is lost, a
//! heartbeat that lapses, a delete while a pass is under way, retention.
//!
//! The rules, a switch each, and the code each is:
//! - `confirm`: a chunk is recorded in `REMOTE`, and trimmed below, only once its pack reads
//!   back whole (`Packer::put_pack`, `Sync::flush`). Off: a torn pack is counted, retention
//!   trims past it (`NoLoss`).
//! - `look_first`: a node puts nothing until a look since it last forgot the store (its start,
//!   a takeover: `Uploader::pass` adopts first, `Dest::pass` runs no log before `Dest::sweep`).
//!   Off: the node that takes over puts again what the one before put (`Idempotent`).
//! - `look_after_fail`: a PUT not known put (torn, its answer lost) sends the node to look
//!   again before it puts more (`Sync::flush`: `Owner::forget`; so does a pack put and not
//!   recorded). Off, as the node alone's loop
//!   was: a PUT whose answer was lost is put again, the log's bytes twice (`Idempotent`).
//! - `deadline`: a call that puts or removes ends while the node's look holds, and the look
//!   ends before its heartbeat can lapse (`Dest::within`, asked in `Packer::put_pack` once the
//!   upload limit gives the PUT its turn). Off: a node's PUT outlives its look, and the next
//!   node takes over meanwhile (`OneWriter`).
//! - `handover`: a node back from a lapse writes nothing until each other fresh node has beaten
//!   again (`Dest::beat`, `Pass::wait`). Off: both write (`OneWriter`).
//! - `settle_by_count`: a delete noted while a pass is under way is not settled by that pass
//!   (`Dirty::settle`: by the count of times noted). Off: its tomb is never put (`Deleted`).
//! - `moved_first`: compaction moves `REMOTE` to the rewrite before the old pack is removed
//!   (`Uploader::moved`, in `Sync::compact`, then `Packer::reap`). Off: the node's own index
//!   names a pack gone (`NoEarlyDelete`).
//! - `look_on_miss`: a cold read whose pack is gone (another node's compaction removed it) looks
//!   at the store again and reads the copy it finds (`Uploader::read_cold`). Off: `Readable`.
//!
//! Invariants. `NoLoss`: every live acknowledged sequence off the node's disk is in a whole
//! pack. `NoEarlyDelete`: no pack is removed while the remover's `REMOTE` still names it for a
//! live sequence. `Idempotent`: no pass puts a chunk of a sequence a whole live pack holds
//! already (a pass after a crash or a failed PUT puts nothing twice). `OneWriter`: no two nodes
//! may write the destination at once. `Deleted`: a delete is not settled while the store still
//! holds the log's bytes and no tomb. `Readable`: a cold read of a live sequence returns it.

use crate::checker::{Case, CheckResult, Model, check_safety};

const B: usize = 2;
const SLOTS: usize = 4;
const NONE: u8 = u8::MAX;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Pack {
    used: bool,
    whole: bool,
    from: u8,
    to: u8,
    rfloor: u8,
    tomb: bool,
}

impl Pack {
    fn holds(&self, k: u8) -> bool {
        self.used && self.whole && self.from <= k && k < self.to
    }
}

/// A PUT in flight: its slot, whether its answer is lost, whether it is a compaction's (of
/// `old`), and whether the delete was noted when its pass began.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Put {
    slot: u8,
    lost: bool,
    old: u8,
    saw_del: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    /// May write the destination (its look holds).
    look: bool,
    /// Its heartbeat is fresh.
    fresh: bool,
    /// Looked at the store since it last forgot it.
    known: bool,
    /// `REMOTE`: the slot of each sequence.
    idx: [u8; B],
    conf: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct St {
    end: u8,
    low: u8,
    rfloor: u8,
    del: bool,
    /// The delete waits in the dirty set for a pass.
    del_pending: bool,
    nodes: [Node; 2],
    put: [Option<Put>; 2],
    /// A cold read: node, sequence, slot.
    read: Option<(u8, u8, u8)>,
    packs: [Pack; SLOTS],
    tears: u8,
    losses: u8,
    crashes: u8,
    lapses: u8,
    stale_put: bool,
    early: bool,
    failed: bool,
}

#[allow(clippy::struct_excessive_bools)]
struct SyncLoop {
    nodes: usize,
    /// The faults' budgets: torn PUTs, answers lost, crashes.
    faults: (u8, u8, u8),
    confirm: bool,
    look_first: bool,
    look_after_fail: bool,
    deadline: bool,
    handover: bool,
    settle_by_count: bool,
    moved_first: bool,
    look_on_miss: bool,
}

impl SyncLoop {
    const ALL: Self = Self {
        nodes: 2,
        faults: (1, 1, 1),
        confirm: true,
        look_first: true,
        look_after_fail: true,
        deadline: true,
        handover: true,
        settle_by_count: true,
        moved_first: true,
        look_on_miss: true,
    };

    fn whole(s: &St) -> impl Iterator<Item = &Pack> {
        s.packs.iter().filter(|p| p.used && p.whole)
    }

    fn tombed(s: &St) -> bool {
        Self::whole(s).any(|p| p.tomb)
    }

    /// Where compaction cuts: the store's remote floor, everything below a tomb.
    fn cut(s: &St) -> u8 {
        let rf = Self::whole(s).map(|p| p.rfloor).max().unwrap_or(0);
        if Self::tombed(s) { B as u8 } else { rf }
    }

    fn live(s: &St, k: u8) -> bool {
        k < s.end && k >= s.rfloor && !s.del
    }

    fn free(s: &St) -> Option<usize> {
        s.packs.iter().position(|p| !p.used)
    }

    /// `p` put in a free slot: whole, torn (a fault), or whole with its answer lost (a fault).
    fn puts(s: &St, p: Pack) -> Vec<(St, u8, bool)> {
        let Some(i) = Self::free(s) else {
            return vec![];
        };
        let mut out = vec![];
        let mut ns = *s;
        ns.packs[i] = Pack {
            used: true,
            whole: true,
            ..p
        };
        out.push((ns, i as u8, false));
        if s.tears > 0 {
            let mut ns = *s;
            ns.packs[i] = Pack { used: true, ..p };
            ns.tears -= 1;
            out.push((ns, i as u8, false));
        }
        if s.losses > 0 {
            let mut ns = *s;
            ns.packs[i] = Pack {
                used: true,
                whole: true,
                ..p
            };
            ns.losses -= 1;
            out.push((ns, i as u8, true));
        }
        out
    }

    /// Node `n`'s look (`Uploader::adopt`, `Dest::sweep`): packs cut short removed (by a
    /// writer), what the whole
    /// packs hold above the cut taken into `REMOTE`.
    fn look(&self, s: &mut St, n: usize) {
        let cut = Self::cut(s);
        if s.nodes[n].look {
            for p in &mut s.packs {
                if p.used && !p.whole {
                    *p = Pack::default();
                }
            }
        }
        let mut idx = [NONE; B];
        for k in 0..B as u8 {
            if k >= cut
                && let Some(i) = (0..SLOTS).rev().find(|&i| s.packs[i].holds(k))
            {
                idx[k as usize] = i as u8;
            }
        }
        // (contiguous from the cut: what lies below it is dead in the store)
        let from = cut.min(B as u8);
        let held = (from as usize..B).take_while(|&k| idx[k] != NONE).count() as u8;
        let node = &mut s.nodes[n];
        (node.idx, node.conf, node.known) = (idx, from + held, true);
        if s.del && !Self::tombed(s) && Self::whole(s).any(|p| p.from < p.to) {
            s.del_pending = true;
        }
    }

    /// A pack removed by node `n`: `early` if its own `REMOTE` still names it for a live
    /// sequence off the disk.
    fn remove(s: &mut St, n: usize, i: usize) {
        for k in 0..B as u8 {
            if s.nodes[n].idx[k as usize] == i as u8 && Self::live(s, k) && k < s.low {
                s.early = true;
            }
        }
        s.packs[i] = Pack::default();
    }
}

impl Model for SyncLoop {
    type State = St;

    fn init(&self) -> Vec<St> {
        let node = Node {
            idx: [NONE; B],
            ..Node::default()
        };
        let mut nodes = [node; 2];
        nodes[0].fresh = true;
        vec![St {
            end: 0,
            low: 0,
            rfloor: 0,
            del: false,
            del_pending: false,
            nodes,
            put: [None; 2],
            read: None,
            packs: [Pack::default(); SLOTS],
            tears: self.faults.0,
            losses: self.faults.1,
            crashes: self.faults.2,
            lapses: u8::from(self.nodes > 1),
            stale_put: false,
            early: false,
            failed: false,
        }]
    }

    #[allow(clippy::too_many_lines)]
    fn next(&self, s: &St, out: &mut Vec<St>) {
        // Append.
        if !s.del && (s.end as usize) < B {
            let mut ns = *s;
            ns.end += 1;
            out.push(ns);
        }
        // Delete (`LocalNode::delete_writers`, noted for the next pass: `note_deleted`).
        if !s.del {
            let mut ns = *s;
            ns.del = true;
            ns.del_pending = true;
            out.push(ns);
        }
        // Trim (`tier::trim_tiered`): below what some node's `REMOTE` confirms.
        let top = s.nodes[..self.nodes]
            .iter()
            .map(|n| n.conf)
            .max()
            .unwrap_or(0);
        for low in s.low + 1..=top.min(s.end) {
            let mut ns = *s;
            ns.low = low;
            out.push(ns);
        }
        // Expire: remote retention, never past the disk's floor.
        for rf in s.rfloor + 1..=s.low {
            let mut ns = *s;
            ns.rfloor = rf;
            out.push(ns);
        }
        for n in 0..self.nodes {
            let me = s.nodes[n];
            // Beat (`Dest::beat`): node 0 is first of the list; node 1 writes while node 0's
            // heartbeat is stale. One new to the heartbeats forgets the store (a takeover). A
            // pass beats at its start, never under its own PUT.
            if s.put[n].is_none() {
                let mut ns = *s;
                let look = if n == 0 {
                    ns.nodes[0].fresh = true;
                    !self.handover || !s.nodes[1].look || self.nodes == 1
                } else {
                    !s.nodes[0].fresh
                };
                if look && !me.look {
                    ns.nodes[n].known = false;
                }
                ns.nodes[n].look = look;
                if ns != *s {
                    out.push(ns);
                }
            }
            // The look ends (time passes): never under a call in flight (`deadline`).
            if me.look && (!self.deadline || s.put[n].is_none()) {
                let mut ns = *s;
                ns.nodes[n].look = false;
                out.push(ns);
            }
            // Crash: the PUT in flight lands as it is, its record never comes; nothing in memory
            // is left but `REMOTE` (`streams.redb`).
            if s.crashes > 0 {
                let mut ns = *s;
                ns.crashes -= 1;
                (ns.nodes[n].look, ns.nodes[n].known) = (false, false);
                ns.put[n] = None;
                if ns.read.is_some_and(|r| r.0 as usize == n) {
                    ns.read = None;
                }
                out.push(ns);
            }
            // Look (`Uploader::adopt`, `Dest::sweep`; a reader's, `Uploader::read_cold`): any
            // node that is up, a reader too.
            if s.put[n].is_none() {
                let mut ns = *s;
                self.look(&mut ns, n);
                if ns != *s {
                    out.push(ns);
                }
            }
            // Pass (`Sync::log`, `Sync::flush`): the log past `REMOTE`, with its marks.
            let may = me.look && s.put[n].is_none() && (me.known || !self.look_first);
            if may {
                let from = me.conf.max(s.low);
                let to = if s.del { from } else { s.end };
                let marks = s.del && !Self::tombed(s) || s.rfloor > Self::cut(s) && !s.del;
                if from < to || marks {
                    let p = Pack {
                        from,
                        to,
                        rfloor: s.rfloor,
                        tomb: s.del,
                        ..Pack::default()
                    };
                    let stale = from < to
                        && Self::whole(s).any(|q| q.from < q.to && q.from < to && from < q.to);
                    for (mut ns, slot, lost) in Self::puts(s, p) {
                        ns.stale_put |= stale;
                        ns.put[n] = Some(Put {
                            slot,
                            lost,
                            old: NONE,
                            saw_del: s.del_pending,
                        });
                        out.push(ns);
                    }
                }
            }
            // Compaction (`Packer::compact`): a pack with a chunk below the cut rewritten.
            if me.look && me.known && s.put[n].is_none() {
                let cut = Self::cut(s);
                for i in 0..SLOTS {
                    let p = s.packs[i];
                    if !(p.used && p.whole && p.from < p.to && p.from < cut) {
                        continue;
                    }
                    let from = p.from.max(cut);
                    let keep = Pack {
                        from: if from < p.to { from } else { 0 },
                        to: if from < p.to { p.to } else { 0 },
                        ..p
                    };
                    for (mut ns, slot, lost) in Self::puts(s, keep) {
                        ns.put[n] = Some(Put {
                            slot,
                            lost,
                            old: i as u8,
                            saw_del: false,
                        });
                        out.push(ns);
                    }
                }
            }
            // Confirm: the read-back of the PUT in flight.
            if let Some(put) = s.put[n] {
                let mut ns = *s;
                ns.put[n] = None;
                let p = s.packs[put.slot as usize];
                let ok = (p.whole || !self.confirm) && !put.lost;
                if !ok {
                    // (torn: it stays cut short, for a look to remove)
                    if self.look_after_fail {
                        ns.nodes[n].known = false;
                    }
                } else if put.old == NONE {
                    for k in p.from..p.to {
                        ns.nodes[n].idx[k as usize] = put.slot;
                    }
                    ns.nodes[n].conf = ns.nodes[n].conf.max(p.to);
                    if put.saw_del || !self.settle_by_count {
                        ns.del_pending = false;
                    }
                } else {
                    // compaction: `REMOTE` moved, then the old pack removed (`moved_first`), or
                    // the old pack removed first and `REMOTE` moved at the next look
                    let old = put.old as usize;
                    let moved = |ns: &mut St| {
                        for e in &mut ns.nodes[n].idx {
                            if *e == put.old {
                                *e = if p.from < p.to { put.slot } else { NONE };
                            }
                        }
                    };
                    if self.moved_first {
                        moved(&mut ns);
                        Self::remove(&mut ns, n, old);
                    } else {
                        Self::remove(&mut ns, n, old);
                        moved(&mut ns);
                    }
                    if p.from >= p.to && !p.tomb && p.rfloor == 0 {
                        ns.packs[put.slot as usize] = Pack::default();
                    }
                }
                out.push(ns);
            }
            // Cold read (`Uploader::read_cold`): a live sequence off the disk, by `REMOTE`.
            if s.read.is_none() && me.known {
                for k in s.rfloor..s.low {
                    if Self::live(s, k) {
                        let mut ns = *s;
                        ns.read = Some((n as u8, k, me.idx[k as usize]));
                        out.push(ns);
                    }
                }
            }
        }
        // The read's GET; a pack gone sends the reader to look again (`look_on_miss`).
        if let Some((n, k, slot)) = s.read {
            let mut ns = *s;
            ns.read = None;
            let there = slot != NONE && s.packs[slot as usize].holds(k);
            let found = (0..SLOTS).any(|i| s.packs[i].holds(k));
            if !there && !(self.look_on_miss && found) && Self::live(s, k) {
                ns.failed = true;
            }
            if !there && self.look_on_miss {
                self.look(&mut ns, n as usize);
            }
            out.push(ns);
        }
        // A heartbeat lapses (node 0's): only once its look ended (`deadline`).
        if s.lapses > 0 && s.nodes[0].fresh && (!self.deadline || !s.nodes[0].look) {
            let mut ns = *s;
            ns.lapses -= 1;
            ns.nodes[0].fresh = false;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        for k in 0..s.end {
            if Self::live(s, k) && k < s.low && !Self::whole(s).any(|p| p.holds(k)) {
                return Err("NoLoss");
            }
        }
        if s.early {
            return Err("NoEarlyDelete");
        }
        if s.stale_put {
            return Err("Idempotent");
        }
        if s.nodes[0].look && s.nodes[1].look {
            return Err("OneWriter");
        }
        let chunks = Self::whole(s).any(|p| p.from < p.to);
        if s.del && !s.del_pending && chunks && !Self::tombed(s) {
            return Err("Deleted");
        }
        if s.failed {
            return Err("Readable");
        }
        Ok(())
    }
}

fn off(f: fn(&mut SyncLoop)) -> CheckResult {
    let mut m = SyncLoop::ALL;
    f(&mut m);
    check_safety(&m)
}

macro_rules! case {
    ($name:literal, $expect:expr, $f:expr) => {
        Case {
            name: concat!("sync/", $name),
            spec: "SyncLoop",
            source_file: file!(),
            expect: $expect,
            nightly: false,
            run: || off($f),
        }
    };
}

pub fn cases() -> Vec<Case> {
    vec![
        // (the destination's loop before the merge kept every rule: `MC_sync` is it too)
        case!("MC_sync", None, |_| {}),
        case!("MC_sync_alone", None, |m| m.nodes = 1),
        // (the design whole, with a torn PUT alone for its faults: what the debug test, and
        // so each mutant of the model, checks holds; `MC_sync` is the PR job's)
        case!("MC_sync_small", None, |m| m.faults = (1, 0, 0)),
        // the node alone's loop before the merge: no look after a PUT not known put
        case!("MC_sync_core_before", Some("Idempotent"), |m| {
            (m.nodes, m.look_after_fail) = (1, false);
        }),
        case!("MC_sync_no_confirm", Some("NoLoss"), |m| m.confirm = false),
        case!("MC_sync_no_look_first", Some("Idempotent"), |m| m
            .look_first =
            false),
        case!("MC_sync_no_look_after_fail", Some("Idempotent"), |m| m
            .look_after_fail =
            false),
        case!("MC_sync_no_deadline", Some("OneWriter"), |m| m.deadline =
            false),
        case!("MC_sync_no_handover", Some("OneWriter"), |m| m.handover =
            false),
        case!("MC_sync_no_settle_by_count", Some("Deleted"), |m| m
            .settle_by_count =
            false),
        case!("MC_sync_no_moved_first", Some("NoEarlyDelete"), |m| m
            .moved_first =
            false),
        case!("MC_sync_no_look_on_miss", Some("Readable"), |m| m
            .look_on_miss =
            false),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: the PR configs as a test, so a mutant of the model fails under `cargo test` as it
    /// does under `leader0-models pr`; but `MC_sync`'s ten million states, which the PR job
    /// checks (a minute in release, far longer in a debug test).
    #[test]
    fn the_merged_loop_holds_each_rule_is_needed_and_the_core_loop_was_not_idempotent() {
        for c in cases().into_iter().filter(|c| c.name != "sync/MC_sync") {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }

    /// Why (the diff's model mutants, as an earlier change's: a model that cannot do what it is for is
    /// vacuously safe): the small whole design reaches a takeover's upload (node 1 recording
    /// a chunk), a compaction's rewrite read back (a whole pack of a chunk past the start), a
    /// delete's tomb in the store, and a cold read that returns its sequence.
    #[test]
    fn the_small_design_takes_over_compacts_deletes_and_reads() {
        let mut m = SyncLoop::ALL;
        m.faults = (1, 0, 0);
        let (mut seen, mut queue) = (std::collections::HashSet::new(), Vec::new());
        let mut found = [false; 4];
        for s in m.init() {
            seen.insert(s);
            queue.push(s);
        }
        while let Some(s) = queue.pop() {
            found[0] |= s.nodes[1].conf > 0 && s.nodes[1].look;
            found[1] |= s
                .packs
                .iter()
                .any(|p| p.whole && p.from > 0 && p.from < p.to);
            found[2] |= s.del && SyncLoop::tombed(&s);
            let mut out = Vec::new();
            m.next(&s, &mut out);
            for n in out {
                if let Some((_, k, slot)) = s.read
                    && n.read.is_none()
                    && slot != NONE
                    && s.packs[slot as usize].holds(k)
                {
                    found[3] = true;
                }
                if seen.insert(n) {
                    queue.push(n);
                }
            }
            if found.iter().all(|f| *f) {
                return;
            }
        }
        panic!("takeover, rewrite, tomb, read: {found:?}");
    }
}
