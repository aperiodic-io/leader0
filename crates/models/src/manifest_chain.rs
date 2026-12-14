//! ManifestChain (the design notes §6): per-node `PCAM` v1 hash chains, cross-node
//! compaction retirement (`Dest::compacts`), and periodic `PCAK` v1 scope checkpoints over the
//! packed object-store archive. Modelled before it is built, as AGENTS.md asks: each rule of the
//! design has a switch, and a config that turns it off must fail its named invariant.
//!
//! Composes with `ArchivePack` (`crates/models/src/archive_pack.rs`): packs carry `Entry::Floor`
//! and `Entry::Tomb` marks (`marks_kept`, `compact_confirms`); `ManifestChain` models the
//! cryptographic manifest/checkpoint layer above them:
//! - One `PCAM` chain per node (`<scope>/manifests/n<node>/<seq:020>.pcam`), written only on work
//!   (pack put or compaction).
//! - Cross-node compaction: when node `a` becomes unfresh, fresh node `b` compacts `a`'s live
//!   pack `P_old` into `P_new`, appends a `PCAM` on `b`'s chain retiring `(a, P_old -> P_new)`,
//!   and only then deletes `P_old`.
//! - Periodic scope checkpoints (`<scope>/checkpoints/<seq:020>.pcak`) written with
//!   `PutMode::Create` committing to every node chain's head `(node_id, seq, manifest_sha256)`.
//!
//! The six rules, and what each is for:
//! - `manifest_create`: `PCAM` and `PCAK` are written with `PutMode::Create`, never overwrite
//!   (`Bucket::put_now(..., PutMode::Create)`). Otherwise a zombie writer or racing takeover
//!   overwrites a committed manifest/checkpoint at the same `seq` (`NoFork`).
//! - `prev_hash`: every `PCAM` and `PCAK` at `seq > 0` links `SHA-256(seq - 1)`
//!   (`manifest::encode_pcam`, `encode_pcak`). Otherwise the chain breaks (`LinearChain`).
//! - `pack_before_manifest`: `put_pack` (and read-back confirm) completes before emitting the
//!   `PCAM` that adds the pack (`tier::Packer::put_pack`). Otherwise a manifest references a
//!   missing or torn pack (`PackExists`).
//! - `manifest_before_delete`: compaction (same-node or cross-node) deletes `P_old` only after
//!   the compactor's `PCAM` retiring `(owner, P_old -> P_new)` is durable (`tier::compact`,
//!   `Dest::compacts`). Otherwise a crash between delete and manifest leaves a live pack gone
//!   without a retirement record (`ConserveLive`).
//! - `checkpoint_monotonic`: a `PCAK` takes `max(prev_checkpoint.head[n], observed_head[n])` for
//!   every node chain (`checkpoint::write`). Otherwise a node with a stale listing rolls a
//!   chain's committed head backward across a takeover (`NoRollback`).
//! - `checkpoint_durable_heads`: a `PCAK` commits only to manifest heads actually durable in the
//!   store, never an unconfirmed in-flight manifest (`checkpoint::write`). Otherwise an auditor
//!   walking from `PCAK` hits a missing manifest (`ChainComplete`).

use crate::checker::{Case, CheckResult, Model, check_safety};

const MAX_NODES: usize = 3;
/// Pack IDs 1..=MAX_PACKS (0 = none).
const MAX_PACKS: usize = 5;
/// Manifest / checkpoint slots 0..MAX_SEQ_CAP per chain.
const MAX_SEQ_CAP: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
enum PackState {
    #[default]
    Absent,
    Torn,
    Live,
    Deleted,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Pack {
    state: PackState,
    owner: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Pcam {
    present: bool,
    prev_ok: bool,
    /// Pack ID added by this manifest (1..=packs, 0 = none).
    added: u8,
    /// Pack ID retired by this manifest (1..=packs, 0 = none; may be owned by another node).
    retired: u8,
    /// Content tag (1..=2) to distinguish competing writers at the same seq.
    tag: u8,
    forked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Pcak {
    present: bool,
    prev_ok: bool,
    /// Committed manifest count per node chain (0 = none, 1 = seq 0, ...).
    heads: [u8; MAX_NODES],
    /// Every committed head existed in the store when written.
    valid_heads: bool,
    tag: u8,
    forked: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Inflight {
    /// Putting a new pack `pid` (0 = not yet landed, 1 = landed live, 2 = landed torn).
    Put { pid: u8, landed: u8 },
    /// Compacting `old_pid` (possibly owned by another node) into `new_pid`.
    Compact {
        old_pid: u8,
        new_pid: u8,
        new_landed: bool,
        manifest_done: bool,
        old_deleted: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    packs: [Pack; MAX_PACKS],
    next_pack: u8,
    pcam: [[Pcam; MAX_SEQ_CAP]; MAX_NODES],
    pcak: [Pcak; MAX_SEQ_CAP],
    inflight: [Option<Inflight>; MAX_NODES],
    /// Whether node `n` is unfresh (enables cross-node compaction of its packs by another node).
    unfresh: [bool; MAX_NODES],
    /// Fault budgets remaining.
    tears: u8,
    crashes: u8,
    races: u8,
    stale_ck: u8,
}

struct ManifestChain {
    nodes: usize,
    packs: usize,
    max_seq: usize,
    tears: u8,
    crashes: u8,
    races: u8,
    stale_ck: u8,
    manifest_create: bool,
    prev_hash: bool,
    pack_before_manifest: bool,
    manifest_before_delete: bool,
    checkpoint_monotonic: bool,
    checkpoint_durable_heads: bool,
}

impl ManifestChain {
    fn base() -> Self {
        Self {
            nodes: 2,
            packs: 3,
            max_seq: 2,
            tears: 1,
            crashes: 1,
            races: 1,
            stale_ck: 1,
            manifest_create: true,
            prev_hash: true,
            pack_before_manifest: true,
            manifest_before_delete: true,
            checkpoint_monotonic: true,
            checkpoint_durable_heads: true,
        }
    }

    /// Number of contiguous present manifests on node `n`'s chain (0..=self.max_seq).
    fn chain_len(&self, s: &St, n: usize) -> usize {
        let mut k = 0;
        while k < self.max_seq && s.pcam[n][k].present {
            k += 1;
        }
        k
    }

    /// Number of contiguous present checkpoints (0..=self.max_seq).
    fn ck_len(&self, s: &St) -> usize {
        let mut k = 0;
        while k < self.max_seq && s.pcak[k].present {
            k += 1;
        }
        k
    }

    /// Append a `PCAM` at `seq` on node `n`'s chain, respecting `manifest_create` and `prev_hash`.
    #[allow(clippy::too_many_arguments)]
    fn write_pcam(
        &self,
        s: &St,
        n: usize,
        seq: usize,
        added: u8,
        retired: u8,
        tag: u8,
        out: &mut Vec<St>,
    ) {
        if seq >= self.max_seq {
            return;
        }
        let prev_present = seq == 0 || s.pcam[n][seq - 1].present;
        let slot = s.pcam[n][seq];
        if slot.present {
            if self.manifest_create {
                // PutMode::Create refuses overwrite; loser reloads.
                return;
            }
            // Overwrite with different content forks the chain.
            let mut ns = *s;
            ns.pcam[n][seq] = Pcam {
                present: true,
                prev_ok: prev_present,
                added,
                retired,
                tag,
                forked: slot.forked
                    || slot.tag != tag
                    || slot.added != added
                    || slot.retired != retired,
            };
            out.push(ns);
            return;
        }
        let mut ns = *s;
        ns.pcam[n][seq] = Pcam {
            present: true,
            prev_ok: self.prev_hash && prev_present,
            added,
            retired,
            tag,
            forked: false,
        };
        out.push(ns);
    }

    /// Write a `PCAK` at `seq`, respecting `manifest_create`, `prev_hash`, `checkpoint_monotonic`,
    /// and `checkpoint_durable_heads`.
    fn write_pcak(
        &self,
        s: &St,
        seq: usize,
        observed: [u8; MAX_NODES],
        valid_heads: bool,
        tag: u8,
        out: &mut Vec<St>,
    ) {
        if seq >= self.max_seq {
            return;
        }
        let prev_present = seq == 0 || s.pcak[seq - 1].present;
        let mut heads = observed;
        if seq > 0 && s.pcak[seq - 1].present && self.checkpoint_monotonic {
            let p = s.pcak[seq - 1].heads;
            for n in 0..self.nodes {
                heads[n] = heads[n].max(p[n]);
            }
        }
        let slot = s.pcak[seq];
        if slot.present {
            if self.manifest_create {
                return;
            }
            let mut ns = *s;
            ns.pcak[seq] = Pcak {
                present: true,
                prev_ok: prev_present,
                heads,
                valid_heads,
                tag,
                forked: slot.forked || slot.tag != tag || slot.heads != heads,
            };
            out.push(ns);
            return;
        }
        let mut ns = *s;
        ns.pcak[seq] = Pcak {
            present: true,
            prev_ok: self.prev_hash && prev_present,
            heads,
            valid_heads,
            tag,
            forked: false,
        };
        out.push(ns);
    }
}

impl Model for ManifestChain {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            packs: [Pack::default(); MAX_PACKS],
            next_pack: 1,
            pcam: [[Pcam::default(); MAX_SEQ_CAP]; MAX_NODES],
            pcak: [Pcak::default(); MAX_SEQ_CAP],
            inflight: [None; MAX_NODES],
            unfresh: [false; MAX_NODES],
            tears: self.tears,
            crashes: self.crashes,
            races: self.races,
            stale_ck: self.stale_ck,
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        // 1. Per-node pack put, compaction (same-node or cross-node), and crash.
        for n in 0..self.nodes {
            match s.inflight[n] {
                None => {
                    // Start a new pack put on node `n` if pack and manifest slots remain.
                    let mlen = self.chain_len(s, n);
                    if !s.unfresh[n] && (s.next_pack as usize) <= self.packs && mlen < self.max_seq
                    {
                        let mut ns = *s;
                        let pid = ns.next_pack;
                        ns.next_pack += 1;
                        ns.inflight[n] = Some(Inflight::Put { pid, landed: 0 });
                        out.push(ns);
                    }
                    // Start a compaction of a Live pack owned by `n`, OR owned by an unfresh node
                    // (cross-node compaction: `Dest::compacts`).
                    if !s.unfresh[n] && (s.next_pack as usize) <= self.packs && mlen < self.max_seq
                    {
                        for p_idx in 0..self.packs {
                            let pid = (p_idx + 1) as u8;
                            let p = s.packs[p_idx];
                            let can_compact = p.owner == n as u8 || s.unfresh[p.owner as usize];
                            // Only compact packs already committed to some manifest and not yet retired.
                            let committed =
                                s.pcam.iter().flatten().any(|m| m.present && m.added == pid);
                            let retired = s
                                .pcam
                                .iter()
                                .flatten()
                                .any(|m| m.present && m.retired == pid);
                            let busy = s.inflight.iter().flatten().any(|f| {
                                matches!(f, Inflight::Compact { old_pid, .. } if *old_pid == pid)
                            });
                            if p.state == PackState::Live
                                && can_compact
                                && committed
                                && !retired
                                && !busy
                            {
                                let mut ns = *s;
                                let new_pid = ns.next_pack;
                                ns.next_pack += 1;
                                ns.inflight[n] = Some(Inflight::Compact {
                                    old_pid: pid,
                                    new_pid,
                                    new_landed: false,
                                    manifest_done: false,
                                    old_deleted: false,
                                });
                                out.push(ns);
                            }
                        }
                    }
                }
                Some(Inflight::Put { pid, landed }) => {
                    let p_idx = (pid - 1) as usize;
                    if landed == 0 {
                        // Pack lands whole (`Live`).
                        let mut ns = *s;
                        ns.packs[p_idx] = Pack {
                            state: PackState::Live,
                            owner: n as u8,
                        };
                        ns.inflight[n] = Some(Inflight::Put { pid, landed: 1 });
                        out.push(ns);
                        // Fault: pack lands torn (`Torn`).
                        if s.tears > 0 {
                            let mut ns = *s;
                            ns.tears -= 1;
                            ns.packs[p_idx] = Pack {
                                state: PackState::Torn,
                                owner: n as u8,
                            };
                            ns.inflight[n] = Some(Inflight::Put { pid, landed: 2 });
                            out.push(ns);
                        }
                        // Rule off (`!pack_before_manifest`): emit PCAM before pack lands.
                        if !self.pack_before_manifest {
                            let seq = self.chain_len(s, n);
                            let mut base = *s;
                            base.inflight[n] = None;
                            self.write_pcam(&base, n, seq, pid, 0, 1, out);
                        }
                    } else if landed == 1 {
                        // Pack confirmed whole -> emit PCAM adding `pid`.
                        let seq = self.chain_len(s, n);
                        let mut base = *s;
                        base.inflight[n] = None;
                        self.write_pcam(&base, n, seq, pid, 0, 1, out);
                    } else {
                        // Torn pack: with `pack_before_manifest`, abort without emitting PCAM.
                        let mut ns = *s;
                        ns.inflight[n] = None;
                        out.push(ns);
                        if !self.pack_before_manifest {
                            let seq = self.chain_len(s, n);
                            let mut base = *s;
                            base.inflight[n] = None;
                            self.write_pcam(&base, n, seq, pid, 0, 1, out);
                        }
                    }
                }
                Some(Inflight::Compact {
                    old_pid,
                    new_pid,
                    new_landed,
                    manifest_done,
                    old_deleted,
                }) => {
                    if !new_landed {
                        // Step A: write and confirm `new_pid` (`compact_confirms`).
                        let mut ns = *s;
                        ns.packs[(new_pid - 1) as usize] = Pack {
                            state: PackState::Live,
                            owner: n as u8,
                        };
                        ns.inflight[n] = Some(Inflight::Compact {
                            old_pid,
                            new_pid,
                            new_landed: true,
                            manifest_done,
                            old_deleted,
                        });
                        out.push(ns);
                    } else {
                        // Step B: emit PCAM on node `n`'s chain retiring `old_pid` -> `new_pid`.
                        if !manifest_done {
                            let seq = self.chain_len(s, n);
                            let mut base = *s;
                            base.inflight[n] = if old_deleted {
                                None
                            } else {
                                Some(Inflight::Compact {
                                    old_pid,
                                    new_pid,
                                    new_landed: true,
                                    manifest_done: true,
                                    old_deleted: false,
                                })
                            };
                            self.write_pcam(&base, n, seq, new_pid, old_pid, 1, out);
                        }
                        // Step C: delete `old_pid`. Allowed only after `manifest_done`,
                        // unless `manifest_before_delete` is turned off.
                        if !old_deleted && (manifest_done || !self.manifest_before_delete) {
                            let mut ns = *s;
                            ns.packs[(old_pid - 1) as usize].state = PackState::Deleted;
                            ns.inflight[n] = if manifest_done {
                                None
                            } else {
                                Some(Inflight::Compact {
                                    old_pid,
                                    new_pid,
                                    new_landed: true,
                                    manifest_done: false,
                                    old_deleted: true,
                                })
                            };
                            out.push(ns);
                        }
                    }
                }
            }

            // Fault: node `n` crashes / becomes unfresh (drops in-flight work, enables
            // cross-node compaction of its packs by another fresh node).
            if s.crashes > 0 && !s.unfresh[n] {
                let mut ns = *s;
                ns.crashes -= 1;
                ns.unfresh[n] = true;
                ns.inflight[n] = None;
                out.push(ns);
            }

            // Fault: zombie writer with same `node_id` races on the last committed PCAM seq.
            let mlen = self.chain_len(s, n);
            if s.races > 0 && mlen > 0 {
                let mut ns = *s;
                ns.races -= 1;
                self.write_pcam(&ns, n, mlen - 1, 0, 0, 2, out);
            }
        }

        // 2. Scope checkpoint (`PCAK`) actions.
        let mut durable_heads = [0u8; MAX_NODES];
        for (n, h) in durable_heads.iter_mut().enumerate().take(self.nodes) {
            *h = self.chain_len(s, n) as u8;
        }
        let ck_next = self.ck_len(s);
        if ck_next < self.max_seq && durable_heads.iter().take(self.nodes).any(|&h| h > 0) {
            // Normal checkpoint over durable heads.
            self.write_pcak(s, ck_next, durable_heads, true, 1, out);

            // Stale-listing takeover: a node taking over `PCAK` observes one chain 1 step behind.
            if s.stale_ck > 0 && ck_next > 0 {
                for n in 0..self.nodes {
                    if durable_heads[n] > 0 {
                        let mut obs = durable_heads;
                        obs[n] -= 1;
                        let mut ns = *s;
                        ns.stale_ck -= 1;
                        self.write_pcak(&ns, ck_next, obs, true, 1, out);
                    }
                }
            }
        }

        // Rule off (`!checkpoint_durable_heads`): a checkpoint commits an in-flight (not yet
        // durable) manifest head that may never land.
        if !self.checkpoint_durable_heads && ck_next < self.max_seq {
            for n in 0..self.nodes {
                if s.inflight[n].is_some() && (durable_heads[n] as usize) < self.max_seq {
                    let mut obs = durable_heads;
                    obs[n] += 1;
                    self.write_pcak(s, ck_next, obs, false, 1, out);
                }
            }
        }

        // Fault: two nodes race on the same `PCAK` seq during takeover.
        if s.races > 0 && ck_next > 0 {
            let mut ns = *s;
            ns.races -= 1;
            self.write_pcak(&ns, ck_next - 1, durable_heads, true, 2, out);
        }
    }

    fn check_inv(&self, s: &St, _has_next: bool) -> Result<(), &'static str> {
        // 1. NoFork: no committed PCAM or PCAK slot was overwritten with different bytes.
        if s.pcam.iter().flatten().any(|m| m.forked) || s.pcak.iter().any(|c| c.forked) {
            return Err("NoFork");
        }

        // 2. LinearChain: every PCAM/PCAK at seq > 0 links its predecessor without gaps.
        for n in 0..self.nodes {
            for seq in 0..self.max_seq {
                let m = s.pcam[n][seq];
                if m.present && seq > 0 && (!m.prev_ok || !s.pcam[n][seq - 1].present) {
                    return Err("LinearChain");
                }
            }
        }
        for seq in 0..self.max_seq {
            let c = s.pcak[seq];
            if c.present && seq > 0 && (!c.prev_ok || !s.pcak[seq - 1].present) {
                return Err("LinearChain");
            }
        }

        // 3. PackExists & 4. ConserveLive across all node chains (including cross-node retire).
        for n in 0..self.nodes {
            for seq in 0..self.max_seq {
                let m = s.pcam[n][seq];
                if !m.present || m.added == 0 {
                    continue;
                }
                let p = s.packs[(m.added - 1) as usize];
                if matches!(p.state, PackState::Absent | PackState::Torn) {
                    return Err("PackExists");
                }
                if p.state == PackState::Deleted {
                    let retired = s.pcam.iter().flatten().any(|r| {
                        r.present
                            && r.retired == m.added
                            && r.added != 0
                            && !matches!(
                                s.packs[(r.added - 1) as usize].state,
                                PackState::Absent | PackState::Torn
                            )
                    });
                    if !retired {
                        return Err("ConserveLive");
                    }
                }
            }
        }

        // 5. NoRollback: PCAK heads never move backward across checkpoints/takeovers.
        for seq in 1..self.max_seq {
            if s.pcak[seq].present && s.pcak[seq - 1].present {
                for n in 0..self.nodes {
                    if s.pcak[seq].heads[n] < s.pcak[seq - 1].heads[n] {
                        return Err("NoRollback");
                    }
                }
            }
        }

        // 6. ChainComplete: every head committed in a PCAK has its full PCAM chain in the store.
        for seq in 0..self.max_seq {
            let c = s.pcak[seq];
            if !c.present {
                continue;
            }
            if !c.valid_heads {
                return Err("ChainComplete");
            }
            for n in 0..self.nodes {
                if (c.heads[n] as usize) > self.chain_len(s, n) {
                    return Err("ChainComplete");
                }
            }
        }

        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    let case = |name, expect, nightly, run: fn() -> CheckResult| Case {
        name,
        spec: "ManifestChain",
        source_file: file!(),
        expect,
        nightly,
        run,
    };
    fn with(f: fn(&mut ManifestChain)) -> CheckResult {
        let mut m = ManifestChain::base();
        f(&mut m);
        check_safety(&m)
    }
    vec![
        case("manifest/MC_manifest_chain", None, false, || with(|_| {})),
        case(
            "manifest/MC_manifest_no_create",
            Some("NoFork"),
            false,
            || with(|m| m.manifest_create = false),
        ),
        case(
            "manifest/MC_manifest_no_prev_hash",
            Some("LinearChain"),
            false,
            || with(|m| m.prev_hash = false),
        ),
        case(
            "manifest/MC_manifest_before_pack",
            Some("PackExists"),
            false,
            || with(|m| m.pack_before_manifest = false),
        ),
        case(
            "manifest/MC_manifest_delete_before_manifest",
            Some("ConserveLive"),
            false,
            || with(|m| m.manifest_before_delete = false),
        ),
        case(
            "manifest/MC_manifest_checkpoint_rollback",
            Some("NoRollback"),
            false,
            || with(|m| m.checkpoint_monotonic = false),
        ),
        case(
            "manifest/MC_manifest_checkpoint_inflight",
            Some("ChainComplete"),
            false,
            || with(|m| m.checkpoint_durable_heads = false),
        ),
        case("manifest/Nightly_manifest_chain", None, true, || {
            with(|m| {
                m.nodes = 3;
                m.packs = 4;
                m.max_seq = 3;
                m.tears = 2;
                m.crashes = 2;
                m.races = 2;
                m.stale_ck = 2;
            })
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why: verifies the base design holds across tears, crashes, cross-node compaction, and
    /// takeover races, and that turning off each of the 6 rules violates its named invariant.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        for c in cases().into_iter().filter(|c| !c.nightly) {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}
