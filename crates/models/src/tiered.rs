//! Tiered (the design notes): one `PCAP` store for cold tiering and the off-site
//! archive. A log of a `tier: true` class keeps its bytes in the store past local retention and
//! serves them online by a ranged GET of the pack its node's `REMOTE` table names. Modelled
//! before it is built, as AGENTS.md asks: each rule of the design has a switch, and a config that
//! turns it off must fail. What it adds to `ArchivePack` (and to `Packs`, the model of the PCPK
//! packs store it replaced, gone in U6) is the live reader: a cold read in flight while
//! compaction rewrites the pack it reads, local and remote retention as two floors, and a node
//! that holds nothing of a log but what its table says.
//!
//! One log of one node (its peers' copies of the unconfirmed tail are where its local bytes come
//! back from after a replacement), packs as `ArchivePack`'s objects of a single log, each with
//! one chunk and the marks of its put: the local floor (`Floor`), the remote floor
//! (`RemoteFloor`) and a tomb.
//!
//! The rules, and what each is for (the code each is, `crates/node/src/tier.rs`; those of U5
//! name the functions they plan):
//! - `confirm`: the node records a chunk in its `REMOTE` table, and counts the log uploaded to
//!   it, only once the pack reads back whole (`Uploader::flush`, after `Packer::put_pack`'s
//!   read-back).
//!   Otherwise a torn PUT is counted, local retention trims past it, and the bytes are gone.
//! - `reads`: a node new to the log (a replacement, `REMOTE` empty) adopts what the store holds
//!   from the packs that read whole (`Uploader::adopt`, `Uploader::take`). Otherwise a torn
//!   pack's index is counted.
//! - `adopt_first` (an earlier change's rule): a node new to the log, or restarted behind what its peers put
//!   (`fresh`), adopts before it puts anything (`Uploader::pass` looks at everything at its
//!   first pass; leader0-cluster's `Dest::pass` puts nothing until its look at everything,
//!   `Dest::sweep`). Otherwise it puts a pack of what the store holds already: stale the moment
//!   it lands, the log's bytes twice in the store for good.
//! - `tier_gate`: for `tier: true`, local retention trims only below what the store confirms
//!   (`tier::trim_tiered`). Otherwise retention drops bytes no pack holds.
//! - `remote_floor`: compaction drops a `tier: true` chunk only below a `RemoteFloor` or a
//!   tomb, never below the local `Floor` (`tier::remote_floor`: a tier log's floor mark is its
//!   remote floor, never above the node's own). Otherwise a cold read's bytes go when
//!   they leave the node's disk, the moment they are first needed from the store.
//! - `read_retry`: a cold read whose pack is gone (a 404: compaction deleted it after the read
//!   took it from `REMOTE`) looks the sequence up again and reads the new pack
//!   (`Uploader::read_cold`), and again while the look-up names another pack. Otherwise every read
//!   racing a compaction fails. Once is not enough (`retry_once`, the model's first find): two
//!   compactions of the pack within one read delete the rewrite the retry took. (`compact_grace_ms`
//!   only makes the race rare; the retry makes it safe, so the grace window is not modelled.)
//! - `ask_on_delete`: for `tier: true`, a delete reads the store before it picks the floor
//!   (`Uploader::epochs`, from `LocalNode::delete_writers`: the default store's and every
//!   tenant destination's packs of the stream's scope; the one store here stands for them all),
//!   and is refused while the store is unreachable. Otherwise a node that holds nothing
//!   of the log locally deletes below nothing, and its packed bytes come back.
//! - `compact_confirms`: compaction deletes an old pack only once its rewrite reads back whole
//!   (`Packer::compact`, `REMOTE` moved by `Uploader::moved`, the old pack removed by
//!   `Packer::reap`, as `ArchivePack`). Otherwise a torn rewrite loses the live chunk.
//!
//! Carried from `ArchivePack` and not again here (one log, one compactor: they need two):
//! `by_record`, `owners`, `marks_kept`, `dedupe`. `tier: false` is the archive's mirror,
//! `Archive` and `ArchivePack` as they are: no cold reads, a fail-open trim and delete.
//!
//! Invariants. `NoDataLoss`: every sequence of the log not deleted, at or above the remote
//! floor and acknowledged is on the node's disk or in a pack that reads whole. `Readable`: a cold
//! read of such a sequence returns it. `NoResurrect`: no read returns a sequence deleted.
//! `NoStalePack`: a pass never puts a chunk of a sequence a whole pack holds already.

use crate::checker::{Case, CheckResult, Model, check_safety};

const SLOTS: usize = 3;
const NONE: u8 = u8::MAX;

/// A pack: the log's chunk `from..to` (none when equal) and the marks of its put.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Pack {
    used: bool,
    whole: bool,
    from: u8,
    to: u8,
    floor: u8,
    rfloor: u8,
    /// The tomb's floor; `NONE`: no tomb.
    tomb: u8,
}

impl Pack {
    fn holds(&self, k: u8) -> bool {
        self.used && self.whole && self.from <= k && k < self.to
    }
}

/// A compaction: the pack read and its rewrite's slot (`NONE`: dropped whole).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct Comp {
    old: u8,
    new: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
struct St {
    /// Batches `0..end` acknowledged.
    end: u8,
    /// Local retention dropped `0..low` from the node's disk; remote retention `0..rfloor`.
    low: u8,
    rfloor: u8,
    /// The delete's floor (`NONE`: not deleted) and the log's end when it was deleted.
    del: u8,
    del_end: u8,
    /// The node's `REMOTE` table: the slot holding each sequence (`NONE`: none), and how far it
    /// counts the log uploaded.
    idx: [u8; 4],
    conf: u8,
    /// Replaced with nothing of the log on disk, and not adopted yet: it knows nothing of it.
    forgot: bool,
    /// Replaced and not adopted (its `REMOTE` table is empty).
    fresh: bool,
    /// An upload put, its read-back to come.
    put: u8,
    comp: Option<Comp>,
    /// A cold read: the sequence and the slot it took from `REMOTE`, and whether it retried.
    read: Option<(u8, u8, bool)>,
    failed: bool,
    served_dead: bool,
    /// A pass put a chunk of a sequence a whole pack held already (`NoStalePack`).
    stale_put: bool,
    packs: [Pack; SLOTS],
    tears: u8,
    replaces: u8,
}

#[allow(clippy::struct_excessive_bools)]
struct Tiered {
    batches: u8,
    tears: u8,
    replaces: u8,
    confirm: bool,
    reads: bool,
    tier_gate: bool,
    remote_floor: bool,
    read_retry: bool,
    ask_on_delete: bool,
    compact_confirms: bool,
    adopt_first: bool,
    /// A cold read looks the sequence up again once, not while the look-up names another pack.
    retry_once: bool,
}

impl Tiered {
    const ALL: Self = Self {
        batches: 3,
        tears: 1,
        replaces: 1,
        confirm: true,
        reads: true,
        tier_gate: true,
        remote_floor: true,
        read_retry: true,
        ask_on_delete: true,
        compact_confirms: true,
        adopt_first: true,
        retry_once: false,
    };

    fn whole(s: &St) -> impl Iterator<Item = &Pack> {
        s.packs.iter().filter(|p| p.used && p.whole)
    }

    /// The marks the store holds: the highest of each.
    fn marks(s: &St) -> (u8, u8, u8) {
        let floor = Self::whole(s).map(|p| p.floor).max().unwrap_or(0);
        let rfloor = Self::whole(s).map(|p| p.rfloor).max().unwrap_or(0);
        let tomb = Self::whole(s).map(|p| p.tomb).filter(|&t| t != NONE).max();
        (floor, rfloor, tomb.unwrap_or(NONE))
    }

    /// The marks the node would put now.
    fn mine(s: &St) -> (u8, u8, u8) {
        (s.low, s.rfloor, s.del)
    }

    /// A whole pack holding `k`, the newest slot's first (`Uploader::read_cold`'s look-up again).
    fn find(s: &St, k: u8) -> u8 {
        (0..SLOTS)
            .rev()
            .find(|&i| s.packs[i].holds(k))
            .map_or(NONE, |i| i as u8)
    }

    /// Whether `k` is to be served: acknowledged, not deleted, not expired.
    fn live(s: &St, k: u8) -> bool {
        k < s.end && k >= s.rfloor && (s.del == NONE || k >= s.del_end)
    }

    /// Where compaction cuts a chunk: below the store's tomb, its remote floor, and
    /// (`remote_floor` off) its local floor.
    fn cut(&self, s: &St) -> u8 {
        let (floor, rfloor, tomb) = Self::marks(s);
        let mut cut = rfloor;
        if tomb != NONE {
            cut = cut.max(tomb);
        }
        if !self.remote_floor {
            cut = cut.max(floor);
        }
        cut
    }

    /// Puts `p` in a free slot, whole and (a fault) torn.
    fn put(s: &St, p: Pack, out: &mut Vec<(St, u8)>) {
        let Some(i) = s.packs.iter().position(|p| !p.used) else {
            return;
        };
        let mut ns = *s;
        ns.packs[i] = Pack {
            used: true,
            whole: true,
            ..p
        };
        out.push((ns, i as u8));
        if s.tears > 0 {
            let mut ns = *s;
            ns.packs[i] = Pack {
                used: true,
                whole: false,
                ..p
            };
            ns.tears -= 1;
            out.push((ns, i as u8));
        }
    }
}

impl Model for Tiered {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            end: 0,
            low: 0,
            rfloor: 0,
            del: NONE,
            del_end: 0,
            idx: [NONE; 4],
            conf: 0,
            forgot: false,
            fresh: false,
            put: NONE,
            comp: None,
            read: None,
            failed: false,
            served_dead: false,
            stale_put: false,
            packs: [Pack::default(); SLOTS],
            tears: self.tears,
            replaces: self.replaces,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        let deleted = s.del != NONE;
        // Append: a batch acknowledged (on the node and its peers).
        if !deleted && s.end < self.batches && !s.forgot {
            let mut ns = *s;
            ns.end += 1;
            out.push(ns);
        }

        // Pass (`Uploader::pass`, `Uploader::upload_log`): the log's new bytes and its marks, in
        // a pack.
        let stale = Self::marks(s) != Self::mine(s);
        let adopted = !s.fresh || !self.adopt_first;
        if s.put == NONE && adopted && (s.conf < s.end || stale) {
            let mut puts = Vec::new();
            // (its disk holds the bytes from `low` on: a hole below is `NoDataLoss`'s)
            let from = s.conf.max(s.low);
            let pack = Pack {
                from,
                to: if deleted { from } else { s.end },
                floor: s.low,
                rfloor: s.rfloor,
                tomb: s.del,
                ..Pack::default()
            };
            // (what the store holds whole of the log already: a chunk below its end is stale)
            let held = Self::whole(s).filter(|p| p.from < p.to).map(|p| p.to).max();
            let stale_put = pack.from < pack.to && held.is_some_and(|h| pack.from < h);
            Self::put(s, pack, &mut puts);
            for (mut ns, i) in puts {
                ns.put = i;
                ns.stale_put |= stale_put;
                out.push(ns);
            }
        }

        // Confirm: the read-back of the pack put.
        if s.put != NONE {
            let i = s.put as usize;
            let p = s.packs[i];
            let mut ns = *s;
            ns.put = NONE;
            if p.whole || !self.confirm {
                for k in p.from..p.to {
                    ns.idx[k as usize] = s.put;
                }
                ns.conf = ns.conf.max(p.to);
            } else {
                // the torn pack is deleted, the pass to come puts it again
                ns.packs[i] = Pack::default();
            }
            out.push(ns);
        }

        // Trim (`tier::trim_tiered`): local retention.
        if !s.fresh {
            let top = if self.tier_gate { s.conf } else { s.end };
            for low in s.low + 1..=top {
                let mut ns = *s;
                ns.low = low;
                out.push(ns);
            }
        }

        // Expire: remote retention.
        for rf in s.rfloor + 1..=s.low {
            let mut ns = *s;
            ns.rfloor = rf;
            out.push(ns);
        }

        // Replace: a new node in its place; its disk holds the log's bytes from `low` on (from
        // its peers), its `REMOTE` table nothing. An upload or compaction in flight is lost.
        if s.replaces > 0 {
            let mut ns = *s;
            ns.replaces -= 1;
            ns.idx = [NONE; 4];
            ns.conf = 0;
            ns.fresh = true;
            ns.forgot = s.low == s.end;
            ns.put = NONE;
            ns.comp = None;
            ns.read = None;
            out.push(ns);
        }

        // Adopt (`Uploader::adopt`): the store's packs into `REMOTE`, the read ones (`reads`)
        // or every one.
        if s.fresh {
            let mut ns = *s;
            ns.fresh = false;
            ns.forgot = false;
            for i in 0..SLOTS {
                let p = s.packs[i];
                if p.used && (p.whole || !self.reads) {
                    for k in p.from..p.to {
                        ns.idx[k as usize] = i as u8;
                    }
                    ns.conf = ns.conf.max(p.to);
                }
            }
            out.push(ns);
        }

        // Delete: `tier: true` asks the store first (`ask_on_delete`); the store up or not. (Not
        // while a read is in flight: a read racing a delete may return what it started on.)
        if !deleted && s.read.is_none() {
            for up in [true, false] {
                if !up && self.ask_on_delete {
                    continue;
                }
                let known = if s.forgot { 0 } else { s.end };
                let store = Self::whole(s).map(|p| p.to).max().unwrap_or(0);
                let mut ns = *s;
                ns.del = if up { known.max(store) } else { known };
                ns.del_end = s.end;
                out.push(ns);
            }
        }

        // Compact start (`Packer::compact`): a pack rewritten with its live chunk.
        if s.comp.is_none() && s.put == NONE {
            let cut = self.cut(s);
            for i in 0..SLOTS {
                let p = s.packs[i];
                if !p.used {
                    continue;
                }
                let from = p.from.max(cut);
                let (from, to) = if from < p.to { (from, p.to) } else { (0, 0) };
                if p.whole && from == p.from && to == p.to {
                    continue;
                }
                let keep = p.whole && from < to;
                if !keep {
                    let mut ns = *s;
                    ns.comp = Some(Comp {
                        old: i as u8,
                        new: NONE,
                    });
                    out.push(ns);
                    continue;
                }
                let mut puts = Vec::new();
                Self::put(s, Pack { from, to, ..p }, &mut puts);
                for (mut ns, j) in puts {
                    ns.comp = Some(Comp {
                        old: i as u8,
                        new: j,
                    });
                    out.push(ns);
                }
            }
        }

        // Compact finish: the rewrite read back, `REMOTE` moved to it (`Uploader::moved`), the old
        // pack deleted (`Packer::reap`).
        if let Some(c) = s.comp {
            let mut ns = *s;
            ns.comp = None;
            let ok = c.new == NONE || s.packs[c.new as usize].whole || !self.compact_confirms;
            if ok {
                for e in &mut ns.idx {
                    if *e == c.old {
                        *e = c.new;
                    }
                }
                ns.packs[c.old as usize] = Pack::default();
            } else {
                ns.packs[c.new as usize] = Pack::default();
            }
            out.push(ns);
        }

        // Read start (`Uploader::read_cold`): a sequence off the node's disk, by `REMOTE`.
        if s.read.is_none() && !s.fresh {
            for k in s.rfloor..s.low {
                // the node refuses a sequence below the delete's floor
                let refused = match deleted {
                    true => k < s.del,
                    false => !Self::live(s, k),
                };
                if refused {
                    continue;
                }
                let mut ns = *s;
                ns.read = Some((k, s.idx[k as usize], false));
                out.push(ns);
            }
        }

        // Read finish: the ranged GET; a 404 looks the sequence up again (`read_retry`).
        if let Some((k, i, retried)) = s.read {
            let mut ns = *s;
            ns.read = None;
            if i != NONE && s.packs[i as usize].holds(k) {
                ns.served_dead |= deleted;
            } else if self.read_retry && !retried && Self::find(s, k) != i {
                // (again while the look-up names another pack: each is a compaction's)
                ns.read = Some((k, Self::find(s, k), self.retry_once));
            } else if Self::live(s, k) {
                ns.failed = true;
            }
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        for k in 0..s.end {
            if Self::live(s, k) && k < s.low && !Self::whole(s).any(|p| p.holds(k)) {
                return Err("NoDataLoss");
            }
        }
        if s.failed {
            return Err("Readable");
        }
        if s.served_dead {
            return Err("NoResurrect");
        }
        if s.stale_put {
            return Err("NoStalePack");
        }
        Ok(())
    }
}

fn off(f: fn(&mut Tiered)) -> CheckResult {
    let mut m = Tiered::ALL;
    f(&mut m);
    check_safety(&m)
}

macro_rules! case {
    ($name:literal, $expect:expr, $f:expr) => {
        case!($name, $expect, false, $f)
    };
    ($name:literal, $expect:expr, $nightly:expr, $f:expr) => {
        Case {
            name: concat!("tiered/", $name),
            spec: "Tiered",
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || off($f),
        }
    };
}

pub fn cases() -> Vec<Case> {
    vec![
        case!("MC_tiered", None, |_| {}),
        case!("MC_tiered_big", None, true, |m| {
            (m.batches, m.tears, m.replaces) = (4, 2, 2);
        }),
        case!("MC_tiered_no_confirm", Some("NoDataLoss"), |m| m.confirm =
            false),
        case!("MC_tiered_no_reads", Some("NoDataLoss"), |m| m.reads =
            false),
        case!("MC_tiered_no_tier_gate", Some("NoDataLoss"), |m| m
            .tier_gate =
            false),
        case!("MC_tiered_no_remote_floor", Some("NoDataLoss"), |m| m
            .remote_floor =
            false),
        case!("MC_tiered_no_read_retry", Some("Readable"), |m| m
            .read_retry =
            false),
        case!("MC_tiered_no_ask_on_delete", Some("NoResurrect"), |m| m
            .ask_on_delete =
            false),
        case!("MC_tiered_retry_once", Some("Readable"), |m| m.retry_once =
            true),
        case!("MC_tiered_no_compact_confirms", Some("NoDataLoss"), |m| m
            .compact_confirms =
            false),
        case!("MC_tiered_no_adopt_first", Some("NoStalePack"), |m| m
            .adopt_first =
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
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
