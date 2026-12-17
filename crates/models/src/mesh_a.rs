//! `Replication`, `Delete`, `Inventory`, `UnderReplicated`.

use crate::checker::{Case, FairModel, Model, check_liveness, check_safety};
use replication::Contest;

// ============================================================================
// Replication / MCReplication
// ============================================================================

mod replication {
    use super::*;

    const MAX_NODES: usize = 4;
    const MAX_IDS: usize = 2;
    const MAX_OPS: usize = 4; // max(num_ids * num_variants * max_sends) across all configs

    // `st[n][i]` encoding:
    //   0 => None
    //   bits 0..2: status (1 = Queued, 2 = Written, 3 = Synced)
    //   bit 2: variant (0 or 1)
    //   bit 3: kept (0 or 1)
    const ST_NONE: u8 = 0;
    const ST_QUEUED: u8 = 1;
    const ST_WRITTEN: u8 = 2;
    const ST_SYNCED: u8 = 3;

    #[inline]
    const fn encode_st(v: u8, kept: bool, s: u8) -> u8 {
        s | (v << 2) | ((kept as u8) << 3)
    }

    #[inline]
    const fn st_status(x: u8) -> u8 {
        x & 0x3
    }

    #[inline]
    const fn st_variant(x: u8) -> u8 {
        (x >> 2) & 0x1
    }

    /// The attempt of the op whose batch the copy is (`firsthand_votes`, bits 4..6).
    #[inline]
    const fn st_attempt(x: u8) -> u8 {
        (x >> 4) & 0x3
    }

    #[inline]
    const fn st_kept(x: u8) -> bool {
        ((x >> 3) & 0x1) != 0
    }

    #[inline]
    const fn st_durable(x: u8) -> bool {
        let s = st_status(x);
        s == ST_WRITTEN || s == ST_SYNCED
    }

    // `q[n]` encoding (length <= 2, elements in 0..2):
    //   bits 0..2: len (0..=2)
    //   bit 2: elem 0
    //   bit 3: elem 1
    #[inline]
    const fn q_len(q: u8) -> u8 {
        q & 0x3
    }

    #[inline]
    const fn q_push(q: u8, id: u8) -> u8 {
        let len = q_len(q);
        (q & !0x3) | (len + 1) | (id << (2 + len))
    }

    #[inline]
    const fn q_pop(q: u8) -> (u8, u8) {
        let len = q_len(q);
        let head = (q >> 2) & 0x1;
        let next = if len == 2 {
            let second = (q >> 3) & 0x1;
            1 | (second << 2)
        } else {
            0
        };
        (head, next)
    }

    // `ops[slot]` encoding:
    //   0 => absent
    //   bit 7: 1 (present)
    //   bits 5..7: origin node `n` (0..4)
    //   bit 4: `kept` (0 or 1)
    //   bits 0..4: `acks` node bitmask
    #[inline]
    const fn encode_op(n: u8, kept: bool, acks: u8) -> u8 {
        0x80 | (n << 5) | ((kept as u8) << 4) | (acks & 0x0f)
    }

    #[inline]
    const fn op_present(x: u8) -> bool {
        (x & 0x80) != 0
    }

    #[inline]
    const fn op_node(x: u8) -> u8 {
        (x >> 5) & 0x3
    }

    #[inline]
    const fn op_kept(x: u8) -> bool {
        ((x >> 4) & 0x1) != 0
    }

    #[inline]
    const fn op_acks(x: u8) -> u8 {
        x & 0x0f
    }

    // `msgs[slot]` encoding:
    //   0 => no messages in flight for this op_slot
    //   bits 0..4: destination node bitmask (non-zero)
    //   bit 4: `kept`
    #[inline]
    const fn encode_msgs(to_mask: u8, kept: bool) -> u8 {
        if to_mask == 0 {
            0
        } else {
            (to_mask & 0x0f) | ((kept as u8) << 4)
        }
    }

    #[inline]
    const fn msgs_to(x: u8) -> u8 {
        x & 0x0f
    }

    #[inline]
    const fn msgs_kept(x: u8) -> bool {
        ((x >> 4) & 0x1) != 0
    }

    #[inline]
    const fn msgs_remove(x: u8, t: u8) -> u8 {
        let rem = msgs_to(x) & !(1u8 << t);
        if rem == 0 { 0 } else { rem | (x & 0x10) }
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct State {
        st: [[u8; MAX_IDS]; MAX_NODES],
        q: [u8; MAX_NODES],
        idx: u8,
        ops: [u8; MAX_OPS],
        msgs: [u8; MAX_OPS],
        sends: [u8; 2], // indexed by i * num_variants + v
        acked: u8,      // bitmask over i * num_variants + v
        /// The variants whose client was told refused (Conflict on a first attempt: the SDK
        /// sends it no more), bitmask as `acked`.
        refused: u8,
        up: u8,
        lost: u8,
        faults: u8,
        crashes: u8,
        /// Bits `(n * MAX_IDS + i) * MAX_NODES + p` (`Contest`): the batch node `n` took from a
        /// client and peer `p` has not confirmed (`Node::track`'s `under`, in memory).
        tracked: u32,
        /// Bits `n * MAX_IDS + i`: node `n` learned a peer holds other bytes under its batch at
        /// `i` (a Conflict answer), and `settle_by_evidence` is due.
        pend: u8,
        /// The same bits: node `n` learned it and has not settled it since, whether or not a
        /// yield is due (a ghost: what the node knows; hidden from readers with
        /// `contested_hidden`: `LocalNode::contested`).
        knew: u8,
        /// The same bits: node `n` knows its bytes at `i` acknowledged (its own append's ack at
        /// `copies`: `Ack`), in RAM.
        ackd: u8,
        /// The same bits (`marks_durable`): node `n`'s mark of its batch at `i` is on its disk
        /// (a mark record, `LocalNode::persist_mark`): a crash keeps it.
        durd: u8,
        /// The same bits: node `n`'s retention took its batch at `i` (`Expire`): it holds
        /// none, takes none again (below its floor) and answers a replicate of it `Expired`.
        expired: u8,
        /// The variants a node gave a copy of up, to its retention (`Expire`) or a yield, bits
        /// as `acked`: other bytes held until then (`HiddenOnlyContested`).
        gone_v: u8,
        /// Bits `slot * MAX_NODES + n` (`firsthand_votes`): the op at `slot` was sent (its batch
        /// accepted) before node `n`, its disk lost, caught up (`CaughtUp`). A copy at `n` of
        /// such a batch (its op's attempt in `st`'s bits 4..6) does not vote.
        pre_ops: u16,
        /// Node bits (`firsthand_votes`): the node lost its disk and has not caught up since
        /// (`CaughtUp`): none of its copies votes.
        regrown: u8,
        /// Bits as `tracked` (`digest_incremental_only`): node `n` has not yet read past peer
        /// `p`'s write at `i` in `p`'s inventory (its cursor, kept on disk).
        fresh: u32,
    }

    #[derive(Clone, Copy)]
    pub struct Invs {
        pub acked_survive: bool,
        pub acked_in_copies_domains: bool,
        pub no_conflicting_acks: bool,
        pub dedup_loses_nothing: bool,
        pub index_covers_held: bool,
        pub one_copy_per_key: bool,
        pub end_covers_acked: bool,
        /// `RefusedNotHeld`: no node holds bytes their client was told refused.
        pub refused_not_held: bool,
        /// `ReadsAcked` (strict): no up node serves a reader bytes at an identity whose other
        /// bytes were acknowledged.
        pub reads_acked: bool,
        /// `ReadsAckedKnown`: the same, of a node that learned a peer holds other bytes there.
        pub reads_acked_known: bool,
        /// `ReadsAckedSettled`: once nothing is left to do (every node up, no message in
        /// flight, nothing queued, no repair, learning or yield enabled), every node serves
        /// each acknowledged batch's bytes.
        pub reads_acked_settled: bool,
        /// `AckedReadable`: a node serves the bytes it knows acknowledged (the an earlier change review's
        /// M3: the node holding the acknowledged batch hid it on a peer's Conflict).
        pub acked_readable: bool,
        /// `Settles`: once nothing is left to do, no node hides its batch (a log stalled there
        /// for good, with no step left to settle it: an availability cost).
        pub settles: bool,
        /// `HiddenOnlyContested`: once nothing is left to do, a node hides its batch only if
        /// some node holds other bytes under its identity, or held them until its retention or
        /// a yield took them (a conflict there was real).
        pub hidden_only_contested: bool,
    }

    impl Invs {
        pub const NONE: Self = Self {
            acked_survive: false,
            acked_in_copies_domains: false,
            no_conflicting_acks: false,
            dedup_loses_nothing: false,
            index_covers_held: false,
            one_copy_per_key: false,
            end_covers_acked: false,
            refused_not_held: false,
            reads_acked: false,
            reads_acked_known: false,
            reads_acked_settled: false,
            acked_readable: false,
            settles: false,
            hidden_only_contested: false,
        };
    }

    /// What a node does about other bytes a peer holds under an identity it holds (the
    /// Jepsen suite's `dedup` under a partition: a hedged twin of a conflicting batch stored by
    /// a node that lacked the identity, `Node::append_timed`), and what readers are served.
    /// Off (`yields` false): the configs before it, none of this modelled.
    #[derive(Clone, Copy)]
    pub struct Contest {
        /// Model it: `Learn`, `Yield`, and reads as what each node serves.
        pub yields: bool,
        /// Rule `contested_hidden` (`LocalNode::owner_ends`): a batch whose node learned a peer
        /// holds other bytes under its identity is served to no reader (a cursor stops at it
        /// as at a gap) until it is resolved.
        pub contested_hidden: bool,
        /// Rule `contested_retry` (`Node::repair_pass`'s `settle_contested`): a yield that found
        /// no majority (a partition, a peer down) is tried again; off, as the code was, it is
        /// tried once, after the fan-out's answers, and forgotten.
        pub contested_retry: bool,
        /// Rule `resend_learns` (`Node::resend_unconfirmed`): a peer's Conflict to a repair
        /// pass's resend of a batch it did not confirm is learned as one to the fan-out is (the
        /// fan-out's request lost to the partition); off, only the fan-out's answer is.
        pub resend_learns: bool,
        /// Rule `own_majority` (`settle_by_evidence`): the node's own copy counts toward the
        /// majority, and one that holds the majority's bytes settles by keeping them; off, as
        /// the code was, peers' copies alone count, and a node whose bytes are the majority's
        /// never settles (`Store::replaceable` refuses its own bytes): hidden for good.
        pub own_majority: bool,
        /// Rule `ack_settles` (the an earlier change review, the owner's: settle by acknowledgement, not
        /// head count): a node that knows its bytes acknowledged neither hides nor gives them
        /// up, and says so in its Conflict answer; a node of bytes it does not know
        /// acknowledged yields to bytes a peer shows acknowledged, whatever the count. The
        /// majority settles only where no node shows an ack.
        pub ack_settles: bool,
        /// Rule `ack_shown` (`Node::settle_by_evidence`, `Control::Acked`, `Control::Held`): a
        /// node yields to bytes a peer shows acknowledged, whatever the count; the origin tells
        /// the peers holding its bytes that they were acknowledged (`Tell`), each keeps the
        /// mark with the batch (the log's summary: a crash before its checkpoint may lose it),
        /// and a node that yields to bytes shown acknowledged marks its copy so.
        pub ack_shown: bool,
        /// Rule `hidden_unshared` (the review's M1, dropped: mesh/MC_contested_stalls): a hidden
        /// batch goes to no peer: not served to a peer's repair (`Control::FetchLog`), resent or
        /// handed off, nor sent on again for a client's retry (`stop_on_conflict`).
        pub hidden_unshared: bool,
        /// Rule `replica_learns` (`Node::replicate`): a node that answers a peer's replicate or
        /// resend Conflict learns of it as the sender does, hides its own and settles it (a
        /// replica of bytes no one tracks: its origin's disk lost, or a peer's copy of a fan-out).
        pub replica_learns: bool,
        /// A fault: a peer's Conflict answer lost after the peer sent it (to the fan-out, or to
        /// the resend before its inventory confirms the batch by frontier).
        pub answers_lost: bool,
        /// Rule `stop_on_conflict` (not built): a node that learned of a conflict at an
        /// identity sends the batch to no peer again (a client's retry through it).
        pub stop_on_conflict: bool,
        /// Rule `serve_after_ack` (not built): a node serves a batch only once it is
        /// acknowledged (read committed, an oracle here: every node would have to be told).
        pub serve_after_ack: bool,
        /// Rule `repair_compares` (not built: a per-log content digest in repair): a node learns
        /// of a peer's other bytes whether or not it tracks the batch (after a restart).
        pub repair_compares: bool,
        /// The code before the ack mark was kept apart from `under` (`Node::confirm`): a peer's
        /// inventory confirms a batch by frontier whatever bytes the peer holds there, and the
        /// entry that said it was acknowledged went with it. `Pass` clears `ackd`.
        pub ack_forgot_on_confirm: bool,
        /// Rule `firsthand_votes` (`Node::settle_by_evidence`): a copy taken by repair or a
        /// yield does not count toward a majority: a disk lost and regrown from a peer holding
        /// other bytes makes no majority for them.
        pub firsthand_votes: bool,
        /// With `repair_compares`: the digest rides only the incremental inventory (the
        /// peer's log from the saved cursor), so a node compares a log only once after the
        /// peer's write to it; off, a full sweep (`full_sweep_passes`, and the first pass
        /// after a start) compares every log again.
        pub digest_incremental_only: bool,
        /// A bound on the `Lose` fault, not a rule: a disk is lost only once its node has
        /// told every peer holding its bytes that they were acknowledged (`Tell`), to check
        /// what the telling buys apart from the window before it.
        pub lose_after_told: bool,
        /// A fault: `DropMark(n, i)`, node `n` forgets that its batch at `i` was acknowledged,
        /// up or down, without a crash (`store::marks::MARK_RUNS`: past it a log's lowest run of
        /// marks goes). Bounded by `max_crashes`, as a crash before the checkpoint loses marks.
        pub marks_dropped: bool,
        /// Rule `marks_durable` (not built: the cost is an fsync more each ack below a majority,
        /// for a writer that reuses an identity, and such an ack is not promised that far): an
        /// ack below a majority of the stream's nodes (`2 * copies <= nodes`) is answered only
        /// once the origin's mark is on its disk, which a crash keeps. Off: the mark is in RAM until the
        /// checkpoint, and a crash before it takes the one thing that kept the batch
        /// (`MC_contested_one_copy_crash`, `AckedSurvive`). An ack at a majority needs none: its
        /// first-hand copies are a majority.
        pub marks_durable: bool,
        /// A fault: `Expire(n, i)`, node `n`'s retention takes its batch at `i` (retention
        /// cleaners run at different moments on different nodes): it answers a replicate or a
        /// resend of it `Local::Expired`.
        pub expires: bool,
        /// Rule `expired_unknown` (`Node::replicate`'s answer to `Local::Expired`): a node whose
        /// retention took the batch answers `Unknown` (no copy here), which neither it nor the
        /// sender learns as a conflict. Off, as built before: answered `Conflict`, so the
        /// sender hides its own copy and yields to a majority that the expired peers do not
        /// make: hidden until another copy appears (`MC_contested_expired_conflict`, `Settles`).
        pub expired_unknown: bool,
    }

    impl Contest {
        pub const OFF: Self = Self {
            yields: false,
            contested_hidden: false,
            contested_retry: false,
            resend_learns: false,
            own_majority: false,
            ack_settles: false,
            ack_shown: false,
            hidden_unshared: false,
            replica_learns: false,
            answers_lost: false,
            stop_on_conflict: false,
            serve_after_ack: false,
            repair_compares: false,
            expires: false,
            expired_unknown: false,
            ack_forgot_on_confirm: false,
            firsthand_votes: false,
            digest_incremental_only: false,
            lose_after_told: false,
            marks_dropped: false,
            marks_durable: false,
        };
        /// The rules built.
        pub const BUILT: Self = Self {
            yields: true,
            contested_hidden: true,
            contested_retry: true,
            resend_learns: true,
            own_majority: true,
            ack_settles: true,
            ack_shown: true,
            replica_learns: true,
            repair_compares: true,
            firsthand_votes: true,
            expired_unknown: true,
            ..Self::OFF
        };
        /// The rules the code had before the acknowledgement was told, shown and kept, and
        /// before repair compared contents.
        pub const BEFORE: Self = Self {
            ack_shown: false,
            repair_compares: false,
            firsthand_votes: false,
            ..Self::BUILT
        };
    }

    #[inline]
    const fn nbit_i(n: u8, i: u8) -> u8 {
        1u8 << (n as usize * MAX_IDS + i as usize)
    }

    /// Where node `n`'s bits for `i` start in `State::tracked`.
    #[inline]
    const fn tbase(n: u8, i: u8) -> usize {
        (n as usize * MAX_IDS + i as usize) * MAX_NODES
    }

    pub struct Replication {
        pub nodes: u8,
        pub entry_mask: u8,
        pub num_ids: u8,
        pub has_key: bool,
        pub copies: u8,
        pub num_variants: u8,
        pub write_caching: bool,
        pub dedup: bool,
        pub max_sends: u8,
        pub max_faults: u8,
        /// Disks lost (`Lose`), within `max_faults`.
        pub max_losses: u8,
        pub max_crashes: u8,
        pub end_need: u8,
        pub repair_records: bool,
        pub record_refused: bool,
        /// Rule `conflict_stops` (`Node::append_timed`'s answer to a batch whose identity
        /// it holds with other bytes): a node that answers Conflict sends the batch to no peer.
        /// Off, as the code was before the Jepsen suite found it: the node answered Conflict
        /// and fanned the batch out all the same, and a peer that lacked the identity stored
        /// the refused bytes, which repair (frontiers only) never replaced.
        pub conflict_stops: bool,
        pub contest: Contest,
        pub invs: Invs,
    }

    impl Replication {
        #[inline]
        fn pair_idx(&self, i: u8, v: u8) -> usize {
            (i * self.num_variants + v) as usize
        }

        #[inline]
        fn op_slot(&self, i: u8, v: u8, attempt: u8) -> usize {
            ((i * self.num_variants + v) * self.max_sends + attempt) as usize
        }

        #[inline]
        fn decode_slot(&self, slot: usize) -> (u8, u8) {
            let pair = (slot as u8) / self.max_sends;
            let i = pair / self.num_variants;
            let v = pair % self.num_variants;
            (i, v)
        }

        #[inline]
        fn num_slots(&self) -> usize {
            (self.num_ids * self.num_variants * self.max_sends) as usize
        }

        #[inline]
        fn all_nodes_mask(&self) -> u8 {
            (1u8 << self.nodes) - 1
        }

        #[inline]
        fn targets_mask(&self, n: u8) -> u8 {
            self.all_nodes_mask() & !(1u8 << n)
        }

        #[inline]
        fn fair_commit_bit(&self, n: u8) -> u64 {
            1u64 << n
        }

        #[inline]
        fn fair_flush_bit(&self, n: u8) -> u64 {
            1u64 << (self.nodes + n)
        }

        #[inline]
        fn fair_restart_bit(&self, n: u8) -> u64 {
            1u64 << (2 * self.nodes + n)
        }

        #[inline]
        fn fair_repair_bit(&self, n: u8, p: u8, i: u8) -> u64 {
            let p_idx = if p < n { p } else { p - 1 };
            let pair = n * (self.nodes - 1) + p_idx;
            let base = 3 * self.nodes;
            1u64 << (base + pair * self.num_ids + i)
        }

        fn emit_steps<F>(&self, s: &State, mut emit: F)
        where
            F: FnMut(State, u64),
        {
            let n_nodes = self.nodes;
            let n_ids = self.num_ids;
            let n_vars = self.num_variants;
            let n_slots = self.num_slots();
            let written_status = if self.write_caching {
                ST_WRITTEN
            } else {
                ST_SYNCED
            };

            // Send(i, v, n)
            for i in 0..n_ids {
                for v in 0..n_vars {
                    let pidx = self.pair_idx(i, v);
                    let attempt = s.sends[pidx];
                    if attempt >= self.max_sends {
                        continue;
                    }
                    let slot = self.op_slot(i, v, attempt);
                    for n in 0..n_nodes {
                        let nbit = 1u8 << n;
                        // (a regrown node takes no client append till it caught up: Unknown,
                        // `Node::regrown`)
                        if (self.entry_mask & nbit) == 0
                            || (s.up & nbit) == 0
                            || s.regrown & nbit != 0
                        {
                            continue;
                        }
                        let mut ns = *s;
                        ns.sends[pidx] = attempt + 1;
                        let cur = s.st[n as usize][i as usize];
                        if s.expired & nbit_i(n, i) != 0 {
                            // below its retention's floor (`Local::Expired`): refused as a
                            // conflict, sent to no peer
                            if attempt == 0 {
                                ns.refused |= 1u8 << pidx;
                                ns.sends[pidx] = self.max_sends;
                            }
                        } else if cur == ST_NONE {
                            let kept = if self.dedup {
                                self.has_key && (s.idx & nbit) == 0
                            } else {
                                self.has_key
                            };
                            ns.st[n as usize][i as usize] =
                                encode_st(v, kept, ST_QUEUED) | self.attempt_bits(attempt);
                            ns.q[n as usize] = q_push(s.q[n as usize], i);
                            if self.dedup && self.has_key {
                                ns.idx |= nbit;
                            }
                            ns.ops[slot] = encode_op(n, kept, 0);
                            if self.contest.yields {
                                ns.tracked |= (self.targets_mask(n) as u32) << tbase(n, i);
                            }
                        } else if st_variant(cur) == v {
                            // (`stop_on_conflict`: a retry of a contested batch is sent on to
                            // no peer)
                            // (nor one whose copy here does not vote: Unknown, the client
                            // tries again elsewhere)
                            if !((self.contest.stop_on_conflict || self.contest.hidden_unshared)
                                && self.hides(s, n, i))
                                && self.votes(s, n, i)
                            {
                                ns.ops[slot] = encode_op(n, st_kept(cur), 0);
                            }
                        } else {
                            // other bytes under the identity here: Conflict, a refusal on a
                            // first attempt (sent no more); without `conflict_stops` the node
                            // fans the batch out all the same
                            if attempt == 0 {
                                ns.refused |= 1u8 << pidx;
                                ns.sends[pidx] = self.max_sends;
                            }
                            if !self.conflict_stops {
                                ns.ops[slot] = encode_op(n, st_kept(cur), 0);
                            }
                        }
                        emit(ns, 0);
                    }
                }
            }

            // Per-node actions: Commit, Flush, Crash, Restart, Lose
            for n in 0..n_nodes {
                let nu = n as usize;
                let nbit = 1u8 << n;
                let is_up = (s.up & nbit) != 0;

                // Commit(n)
                if is_up && q_len(s.q[nu]) > 0 {
                    let (i, next_q) = q_pop(s.q[nu]);
                    let mut ns = *s;
                    let cur = s.st[nu][i as usize];
                    ns.st[nu][i as usize] =
                        encode_st(st_variant(cur), st_kept(cur), written_status) | (cur & 0x30);
                    ns.q[nu] = next_q;
                    emit(ns, self.fair_commit_bit(n));
                }

                // Flush(n)
                if is_up && (0..n_ids as usize).any(|i| st_status(s.st[nu][i]) == ST_WRITTEN) {
                    let mut ns = *s;
                    for i in 0..n_ids as usize {
                        let cur = ns.st[nu][i];
                        if st_status(cur) == ST_WRITTEN {
                            ns.st[nu][i] =
                                encode_st(st_variant(cur), st_kept(cur), ST_SYNCED) | (cur & 0x30);
                        }
                    }
                    emit(ns, self.fair_flush_bit(n));
                }

                // Crash(n)
                if is_up
                    && s.crashes < self.max_crashes
                    && (!self.write_caching || s.faults < self.max_faults)
                {
                    let mut ns = *s;
                    ns.up &= !nbit;
                    for i in 0..n_ids as usize {
                        if st_status(ns.st[nu][i]) != ST_SYNCED {
                            ns.st[nu][i] = ST_NONE;
                        }
                    }
                    ns.q[nu] = 0;
                    self.forget(&mut ns, n);
                    // (`marks_durable`: its marks on disk, of the copies the crash kept; a mark
                    // record follows its batch's sync)
                    for i in 0..n_ids {
                        let b = nbit_i(n, i);
                        if s.durd & b != 0 && ns.st[nu][i as usize] != ST_NONE {
                            (ns.ackd, ns.durd) = (ns.ackd | b, ns.durd | b);
                        }
                    }
                    for slot in 0..n_slots {
                        if op_present(ns.ops[slot]) && op_node(ns.ops[slot]) == n {
                            ns.ops[slot] = 0;
                        }
                    }
                    // (`ack_shown`: the marks its summary's checkpoint kept, of the copies the
                    // crash kept; or none, a crash before the checkpoint)
                    if self.contest.ack_shown {
                        let mut kept = ns;
                        for i in 0..n_ids {
                            if kept.st[nu][i as usize] != ST_NONE {
                                kept.ackd |= s.ackd & nbit_i(n, i);
                            }
                        }
                        if kept.ackd != ns.ackd {
                            kept.crashes += 1;
                            if self.write_caching {
                                kept.faults += 1;
                            }
                            emit(kept, 0);
                        }
                    }
                    // Note: in the TLA+ Replication spec this ports, line 198,
                    // `m.to # n /\ OpOf(m.id) # {} => TRUE` parses in TLA+ as
                    // `(m.to # n /\ OpOf(m.id) # {}) => TRUE`, which is identically TRUE,
                    // so `msgs` is unchanged by Crash(n).
                    ns.crashes += 1;
                    if self.write_caching {
                        ns.faults += 1;
                    }
                    emit(ns, 0);
                }

                // DropMark(n, i)
                if self.contest.marks_dropped && s.crashes < self.max_crashes {
                    for i in 0..n_ids {
                        if s.ackd & nbit_i(n, i) != 0 {
                            let mut ns = *s;
                            // (the summary's runs and the record's alike: past the cap the
                            // run goes from RAM, and the next checkpoint writes it gone)
                            ns.ackd &= !nbit_i(n, i);
                            ns.durd &= !nbit_i(n, i);
                            ns.crashes += 1;
                            emit(ns, 0);
                        }
                    }
                }

                // Restart(n)
                if !is_up {
                    let mut ns = *s;
                    ns.up |= nbit;
                    let rebuilt = self.dedup
                        && (0..n_ids as usize)
                            .any(|i| s.st[nu][i] != ST_NONE && st_kept(s.st[nu][i]));
                    if rebuilt {
                        ns.idx |= nbit;
                    } else {
                        ns.idx &= !nbit;
                    }
                    emit(ns, self.fair_restart_bit(n));
                }

                // Lose(n)
                if s.faults < self.max_faults
                    && (s.lost.count_ones() as u8) < self.max_losses
                    && (s.lost & nbit) == 0
                    && !(self.contest.lose_after_told
                        && (0..n_nodes).any(|p| (0..n_ids).any(|i| self.tell_enabled(s, n, p, i))))
                {
                    let mut ns = *s;
                    ns.lost |= nbit;
                    ns.faults += 1;
                    for i in 0..n_ids as usize {
                        ns.st[nu][i] = ST_NONE;
                    }
                    ns.q[nu] = 0;
                    ns.idx &= !nbit;
                    self.forget(&mut ns, n);
                    ns.expired &= !(((1u8 << MAX_IDS) - 1) << (n as usize * MAX_IDS));
                    // (`firsthand_votes`: none of its copies votes till it caught up)
                    if self.contest.firsthand_votes {
                        ns.regrown |= nbit;
                    }
                    if self.contest.digest_incremental_only {
                        for i in 0..n_ids {
                            for p in (0..n_nodes).filter(|&p| p != n) {
                                if st_durable(s.st[p as usize][i as usize]) {
                                    ns.fresh |= 1u32 << (tbase(n, i) + p as usize);
                                }
                            }
                        }
                    }
                    for slot in 0..n_slots {
                        if op_present(ns.ops[slot]) && op_node(ns.ops[slot]) == n {
                            ns.ops[slot] = 0;
                        }
                        if ns.msgs[slot] != 0 {
                            ns.msgs[slot] = msgs_remove(ns.msgs[slot], n);
                        }
                    }
                    emit(ns, 0);
                }
            }

            // CaughtUp(n): a node whose disk was lost has followed every peer to its end
            // (`Node::repair_pass`'s `followed`, `Db::set_votes_since`): its copies of
            // batches accepted from now on vote; those accepted before never do
            for n in (0..n_nodes).filter(|&n| s.regrown & (1 << n) != 0 && s.up & (1 << n) != 0) {
                let behind = (0..n_ids).any(|i| {
                    s.st[n as usize][i as usize] == ST_NONE
                        && s.expired & nbit_i(n, i) == 0
                        && (0..n_nodes).any(|p| {
                            p != n
                                && s.up & (1 << p) != 0
                                && st_durable(s.st[p as usize][i as usize])
                        })
                });
                if !behind {
                    let mut ns = *s;
                    ns.regrown &= !(1 << n);
                    for slot in 0..n_slots {
                        let (si, sv) = self.decode_slot(slot);
                        let attempt = (slot % self.max_sends as usize) as u8;
                        if attempt < s.sends[self.pair_idx(si, sv)] {
                            ns.pre_ops |= 1u16 << (slot * MAX_NODES + n as usize);
                        }
                    }
                    emit(ns, 0);
                }
            }

            // Expire(n, i): node `n`'s retention takes its batch at `i` (`contest.expires`)
            for n in (0..n_nodes).filter(|_| self.contest.expires) {
                for i in 0..n_ids {
                    let b = nbit_i(n, i);
                    if (s.up >> n) & 1 == 0 || !st_durable(s.st[n as usize][i as usize]) {
                        continue;
                    }
                    let mut ns = *s;
                    ns.st[n as usize][i as usize] = ST_NONE;
                    ns.expired |= b;
                    ns.gone_v |= 1 << self.pair_idx(i, st_variant(s.st[n as usize][i as usize]));
                    (ns.pend, ns.knew, ns.ackd) = (ns.pend & !b, ns.knew & !b, ns.ackd & !b);
                    ns.durd &= !b;
                    ns.tracked &= !(0xf << tbase(n, i));
                    emit(ns, 0);
                }
            }

            // Per-op actions: Replicate(o), Ack(o)
            for slot in 0..n_slots {
                let op = s.ops[slot];
                if !op_present(op) {
                    continue;
                }
                let on = op_node(op);
                let okept = op_kept(op);
                let oacks = op_acks(op);

                // Replicate(o)
                if s.msgs[slot] == 0 && oacks == 0 {
                    let mut ns = *s;
                    ns.msgs[slot] = encode_msgs(self.targets_mask(on), okept);
                    ns.ops[slot] = encode_op(on, okept, 1u8 << on);
                    emit(ns, 0);
                }

                // Ack(o)
                let (oi, ov) = self.decode_slot(slot);
                let cur = s.st[on as usize][oi as usize];
                if (s.up & (1u8 << on)) != 0
                    && st_durable(cur)
                    && st_variant(cur) == ov
                    && (oacks.count_ones() as u8) >= self.copies
                {
                    let mut ns = *s;
                    ns.acked |= 1u8 << self.pair_idx(oi, ov);
                    ns.ops[slot] = 0;
                    if self.contest.yields {
                        let b = nbit_i(on, oi);
                        ns.ackd |= b;
                        if self.contest.marks_durable && 2 * self.copies <= self.nodes {
                            ns.durd |= b;
                        }
                        if self.contest.ack_settles {
                            (ns.pend, ns.knew) = (ns.pend & !b, ns.knew & !b);
                        }
                    }
                    emit(ns, 0);
                }
            }

            // Per-msg actions: Receive(m), Drop(m), Refuse(m)
            for slot in 0..n_slots {
                let m = s.msgs[slot];
                if m == 0 {
                    continue;
                }
                let to_mask = msgs_to(m);
                let m_kept = msgs_kept(m);
                let (mi, mv) = self.decode_slot(slot);
                for t in 0..n_nodes {
                    let tbit = 1u8 << t;
                    if (to_mask & tbit) == 0 {
                        continue;
                    }
                    let next_m = msgs_remove(m, t);

                    // Drop(m)
                    {
                        let mut ns = *s;
                        ns.msgs[slot] = next_m;
                        emit(ns, 0);
                    }

                    // (a regrown node takes no replicate till it caught up: Unknown, as a drop)
                    if (s.up & tbit) == 0 || s.regrown & tbit != 0 {
                        continue;
                    }

                    // Receive(m)
                    {
                        let mut ns = *s;
                        ns.msgs[slot] = next_m;
                        if self.dedup && m_kept {
                            ns.idx |= tbit;
                        }
                        let cur = s.st[t as usize][mi as usize];
                        if s.expired & nbit_i(t, mi) != 0 {
                            // below its retention's floor: `Local::Expired`, `Unknown` with
                            // `expired_unknown`, else answered as a conflict
                            if !self.contest.expired_unknown && op_present(ns.ops[slot]) {
                                self.settle_due(&mut ns, t, mi);
                                let origin = op_node(ns.ops[slot]);
                                self.learn(&mut ns, origin, mi);
                            }
                        } else if cur == ST_NONE {
                            ns.st[t as usize][mi as usize] = encode_st(mv, m_kept, written_status)
                                | self.attempt_bits(slot as u8 % self.max_sends);
                            self.wrote(&mut ns, t, mi);
                            if op_present(ns.ops[slot]) {
                                ns.ops[slot] |= tbit;
                            }
                        } else if st_variant(cur) == mv
                            && st_durable(cur)
                            && op_present(ns.ops[slot])
                        {
                            // (`firsthand_votes`: a copy that does not vote confirms nothing,
                            // Unknown: an ack is built of copies that vote)
                            if self.votes(s, t, mi) {
                                ns.ops[slot] |= tbit;
                            }
                        } else if self.contest.yields && st_variant(cur) != mv {
                            // other bytes here: Conflict, which this node learns of too
                            // (`replica_learns`), and the origin (`Fanout`'s `peer_conflict`),
                            // unless the answer is lost
                            if self.contest.replica_learns {
                                self.settle_due(&mut ns, t, mi);
                            }
                            if op_present(ns.ops[slot]) {
                                if self.contest.answers_lost {
                                    emit(ns, 0);
                                }
                                let origin = op_node(ns.ops[slot]);
                                self.learn(&mut ns, origin, mi);
                            }
                        }
                        emit(ns, 0);
                    }

                    // Refuse(m)
                    {
                        let mut ns = *s;
                        ns.msgs[slot] = next_m;
                        if self.dedup && self.record_refused && m_kept {
                            ns.idx |= tbit;
                        }
                        emit(ns, 0);
                    }
                }
            }

            // Repair(n, p, i)
            for n in 0..n_nodes {
                let nbit = 1u8 << n;
                if (s.up & nbit) == 0 {
                    continue;
                }
                for p in 0..n_nodes {
                    if p == n || (s.up & (1u8 << p)) == 0 {
                        continue;
                    }
                    for i in 0..n_ids {
                        let pcur = s.st[p as usize][i as usize];
                        if st_durable(pcur)
                            && s.st[n as usize][i as usize] == ST_NONE
                            && s.expired & nbit_i(n, i) == 0
                            && !(self.contest.hidden_unshared && self.hides(s, p, i))
                        {
                            let mut ns = *s;
                            let kept = st_kept(pcur);
                            ns.st[n as usize][i as usize] =
                                encode_st(st_variant(pcur), kept, written_status) | (pcur & 0x30);
                            self.wrote(&mut ns, n, i);
                            if self.dedup && self.repair_records && kept {
                                ns.idx |= nbit;
                            }
                            emit(ns, self.fair_repair_bit(n, p, i));
                        }
                    }
                }
            }

            // Pass(n, p, i): a repair pass of node `n` to peer `p` (`Node::repair_pass`): the
            // resend of what `p` has not confirmed (`resend_unconfirmed`), whose Conflict is
            // learned with `resend_learns`, then `p`'s inventory, which confirms by frontier
            // whatever bytes `p` holds there. Learn(n, p, i): repair comparing bytes
            // (`repair_compares`)
            for n in 0..n_nodes {
                for p in 0..n_nodes {
                    for i in 0..n_ids {
                        if self.pass_enabled(s, n, p, i) {
                            let mut ns = *s;
                            ns.tracked &= !(1u32 << (tbase(n, i) + p as usize));
                            if self.contest.ack_forgot_on_confirm {
                                ns.ackd &= !nbit_i(n, i);
                                ns.durd &= !nbit_i(n, i);
                            }
                            if self.contest.replica_learns && self.differ(s, n, p, i) {
                                self.settle_due(&mut ns, p, i);
                            }
                            if self.contest.resend_learns && self.differ(s, n, p, i) {
                                let mut learnt = ns;
                                self.learn(&mut learnt, n, i);
                                emit(learnt, 0);
                                if self.contest.answers_lost {
                                    emit(ns, 0);
                                }
                            } else {
                                emit(ns, 0);
                            }
                        }
                        // the resend to a peer whose retention took it (`Local::Expired`): with
                        // `expired_unknown` unconfirmed, and given up once the sender's own
                        // retention takes it (abstracted: given up); else a conflict learned
                        if s.tracked & (1u32 << (tbase(n, i) + p as usize)) != 0
                            && s.expired & nbit_i(p, i) != 0
                            && (s.up >> n) & (s.up >> p) & 1 != 0
                        {
                            let mut ns = *s;
                            ns.tracked &= !(1u32 << (tbase(n, i) + p as usize));
                            if !self.contest.expired_unknown && self.contest.resend_learns {
                                self.learn(&mut ns, n, i);
                            }
                            emit(ns, 0);
                        }
                        if self.compare_enabled(s, n, p, i) {
                            let mut ns = *s;
                            ns.fresh &= !(1u32 << (tbase(n, i) + p as usize));
                            self.learn(&mut ns, n, i);
                            emit(ns, 0);
                        }
                        // n reads p's inventory past p's write at `i` with nothing to compare
                        // yet (`digest_incremental_only`: its cursor moves on)
                        let fbit = 1u32 << (tbase(n, i) + p as usize);
                        if s.fresh & fbit != 0
                            && (s.up >> n) & (s.up >> p) & 1 != 0
                            && !self.differ(s, n, p, i)
                        {
                            let mut ns = *s;
                            ns.fresh &= !fbit;
                            emit(ns, 0);
                        }
                        // Tell(n, p, i): the origin tells a peer holding its bytes that they
                        // were acknowledged (`Node::tell_acked`, `Control::Acked`)
                        if self.tell_enabled(s, n, p, i) {
                            let mut ns = *s;
                            ns.ackd |= nbit_i(p, i);
                            (ns.pend, ns.knew) = (ns.pend & !nbit_i(p, i), ns.knew & !nbit_i(p, i));
                            emit(ns, 0);
                        }
                    }
                }
            }

            // Yield(n, i): `settle_by_evidence`, which finds a majority or does not (a
            // partition, a peer down: the fetches fail)
            for n in 0..n_nodes {
                for i in 0..n_ids {
                    let b = nbit_i(n, i);
                    let own = s.st[n as usize][i as usize];
                    if (s.up & (1u8 << n)) == 0 || s.pend & b == 0 || !st_durable(own) {
                        continue;
                    }
                    if let Some((w, shown)) = self.winner(s, n, i) {
                        let mut ns = *s;
                        if w == st_variant(own)
                            && !self.contest.own_majority
                            && !(self.contest.ack_settles && s.ackd & b != 0)
                        {
                            continue; // (`replace_with` refuses: nothing settles)
                        }
                        if w != st_variant(own) {
                            ns.ackd &= !b;
                            ns.durd &= !b;
                            ns.gone_v |= 1 << self.pair_idx(i, st_variant(own));
                        }
                        let from = (0..self.nodes)
                            .map(|m| s.st[m as usize][i as usize])
                            .find(|&c| st_durable(c) && st_variant(c) == w)
                            .unwrap_or(own);
                        ns.st[n as usize][i as usize] =
                            encode_st(w, st_kept(own), written_status) | (from & 0x30);
                        if w != st_variant(own) {
                            self.wrote(&mut ns, n, i);
                        }
                        if shown {
                            ns.ackd |= b;
                        }
                        (ns.pend, ns.knew) = (s.pend & !b, s.knew & !b);
                        // (kept, it stays unconfirmed where it was: `settle` leaves `under`)
                        if w != st_variant(own) {
                            ns.tracked &= !(0xf << tbase(n, i));
                        }
                        emit(ns, 0);
                    }
                    if !self.contest.contested_retry {
                        let mut ns = *s;
                        ns.pend &= !b;
                        emit(ns, 0);
                    }
                }
            }
        }

        /// What a crash or a lost disk takes of `Contest`'s sets: all of node `n`'s (memory).
        fn forget(&self, ns: &mut State, n: u8) {
            let mine = !(((1u8 << MAX_IDS) - 1) << (n as usize * MAX_IDS));
            (ns.pend, ns.knew, ns.ackd) = (ns.pend & mine, ns.knew & mine, ns.ackd & mine);
            ns.durd &= mine;
            ns.tracked &= !(0xffu32 << tbase(n, 0));
        }

        /// Nodes `n` and `p`, both up, hold other bytes durably at `i`.
        fn differ(&self, s: &State, n: u8, p: u8, i: u8) -> bool {
            let (mine, theirs) = (s.st[n as usize][i as usize], s.st[p as usize][i as usize]);
            (s.up >> n) & (s.up >> p) & 1 != 0
                && st_durable(mine)
                && st_durable(theirs)
                && st_variant(mine) != st_variant(theirs)
        }

        fn pass_enabled(&self, s: &State, n: u8, p: u8, i: u8) -> bool {
            s.tracked & (1u32 << (tbase(n, i) + p as usize)) != 0
                && (s.up >> n) & (s.up >> p) & 1 != 0
                && st_durable(s.st[n as usize][i as usize])
                && st_durable(s.st[p as usize][i as usize])
        }

        /// `Tell(n, p, i)` is enabled: `n` knows its bytes at `i` acknowledged and `p`, up,
        /// holds them unmarked.
        fn tell_enabled(&self, s: &State, n: u8, p: u8, i: u8) -> bool {
            self.contest.ack_shown
                && n != p
                && (s.up >> n) & (s.up >> p) & 1 != 0
                && s.ackd & nbit_i(n, i) != 0
                && s.ackd & nbit_i(p, i) == 0
                && st_durable(s.st[n as usize][i as usize])
                && st_durable(s.st[p as usize][i as usize])
                && st_variant(s.st[p as usize][i as usize])
                    == st_variant(s.st[n as usize][i as usize])
        }

        /// The bits a copy of an op's `attempt` carries (`firsthand_votes` only: else none,
        /// and no more states).
        fn attempt_bits(&self, attempt: u8) -> u8 {
            if self.contest.firsthand_votes {
                attempt << 4
            } else {
                0
            }
        }

        /// Node `m`'s copy at `i` votes: not one of a batch accepted before `m` lost its disk
        /// (`firsthand_votes`, `Node::votes`).
        fn votes(&self, s: &State, m: u8, i: u8) -> bool {
            let c = s.st[m as usize][i as usize];
            let slot = self.op_slot(i, st_variant(c), st_attempt(c));
            !self.contest.firsthand_votes
                || (s.regrown & (1 << m) == 0
                    && s.pre_ops & (1u16 << (slot * MAX_NODES + m as usize)) == 0)
        }

        /// Node `n` stored a copy at `i`: new to every peer's inventory of it.
        fn wrote(&self, ns: &mut State, n: u8, i: u8) {
            if self.contest.digest_incremental_only {
                for p in (0..self.nodes).filter(|&p| p != n) {
                    ns.fresh |= 1u32 << (tbase(p, i) + n as usize);
                }
            }
        }

        fn compare_enabled(&self, s: &State, n: u8, p: u8, i: u8) -> bool {
            self.contest.repair_compares
                && (!self.contest.digest_incremental_only
                    || s.fresh & (1u32 << (tbase(n, i) + p as usize)) != 0)
                && n != p
                && s.pend & nbit_i(n, i) == 0
                && self.differ(s, n, p, i)
        }

        /// The bytes node `n`'s yield settles on: those a strict majority of the stream's
        /// nodes hold among its up peers and, with `own_majority`, itself.
        fn majority(&self, s: &State, n: u8, i: u8) -> Option<u8> {
            (0..self.num_variants).find(|&v| {
                let mut holders = self.holders(s, i, v) & s.up;
                holders &= (0..self.nodes)
                    .filter(|&m| self.votes(s, m, i))
                    .fold(0u8, |a, m| a | 1 << m);
                if !self.contest.own_majority {
                    holders &= !(1u8 << n);
                }
                2 * holders.count_ones() as u8 > self.nodes
            })
        }

        /// Node `n`'s yield at `i` can settle (`Yield` succeeds).
        fn settles(&self, s: &State, n: u8, i: u8) -> bool {
            let own = st_variant(s.st[n as usize][i as usize]);
            let mine = self.contest.ack_settles && s.ackd & nbit_i(n, i) != 0;
            self.winner(s, n, i)
                .is_some_and(|(w, _)| w != own || self.contest.own_majority || mine)
        }

        /// Node `n` learns a peer holds other bytes at `i` (a Conflict answer): hidden and a
        /// yield due, unless it knows its own acknowledged (`ack_settles`).
        fn learn(&self, ns: &mut State, n: u8, i: u8) {
            let b = nbit_i(n, i);
            if !(self.contest.ack_settles && ns.ackd & b != 0) {
                (ns.pend, ns.knew) = (ns.pend | b, ns.knew | b);
            }
        }

        /// Node `n` answered Conflict at `i` (`replica_learns`): a yield due, nothing hidden
        /// (a replica does not know whether its copy was acknowledged: hiding it would hide an
        /// acknowledged copy whenever a peer offers other bytes).
        fn settle_due(&self, ns: &mut State, n: u8, i: u8) {
            let b = nbit_i(n, i);
            if !(self.contest.ack_settles && ns.ackd & b != 0) {
                ns.pend |= b;
            }
        }

        /// Node `n` hides its batch at `i` from readers.
        fn hides(&self, s: &State, n: u8, i: u8) -> bool {
            self.contest.contested_hidden && s.knew & nbit_i(n, i) != 0
        }

        /// The bytes node `n`'s yield settles on: its own if it knows them acknowledged, else
        /// those an up peer shows acknowledged (`ack_settles`), else the majority's; and
        /// whether they were shown acknowledged.
        fn winner(&self, s: &State, n: u8, i: u8) -> Option<(u8, bool)> {
            let own = st_variant(s.st[n as usize][i as usize]);
            if self.contest.ack_settles {
                if s.ackd & nbit_i(n, i) != 0 {
                    return Some((own, true));
                }
                let shown = (0..self.nodes)
                    .filter(|_| self.contest.ack_shown)
                    .find(|&m| {
                        m != n
                            && (s.up >> m) & 1 != 0
                            && s.ackd & nbit_i(m, i) != 0
                            && st_durable(s.st[m as usize][i as usize])
                    });
                if let Some(m) = shown {
                    return Some((st_variant(s.st[m as usize][i as usize]), true));
                }
            }
            self.majority(s, n, i).map(|v| (v, false))
        }

        /// Node `n` serves variant `v` at `i` to a reader.
        fn serves(&self, s: &State, n: u8, i: u8, v: u8) -> bool {
            let cur = s.st[n as usize][i as usize];
            (s.up >> n) & 1 != 0
                && st_durable(cur)
                && st_variant(cur) == v
                && !self.hides(s, n, i)
                && (!self.contest.serve_after_ack || s.acked & (1u8 << self.pair_idx(i, v)) != 0)
        }

        /// Nothing left to do: every node up, no message in flight, nothing queued, and no
        /// repair, learning or yield enabled.
        fn settled(&self, s: &State) -> bool {
            let nodes = 0..self.nodes;
            let busy = |n: u8, i: u8| {
                let own = s.st[n as usize][i as usize];
                let due = s.pend & nbit_i(n, i) != 0
                    && (!self.contest.contested_retry || self.settles(s, n, i));
                due || nodes.clone().any(|p| {
                    self.pass_enabled(s, n, p, i)
                        || (s.tracked & (1u32 << (tbase(n, i) + p as usize)) != 0
                            && s.expired & nbit_i(p, i) != 0)
                        || self.compare_enabled(s, n, p, i)
                        || self.tell_enabled(s, n, p, i)
                        || (p != n
                            && own == ST_NONE
                            && s.expired & nbit_i(n, i) == 0
                            && st_durable(s.st[p as usize][i as usize])
                            && !(self.contest.hidden_unshared && self.hides(s, p, i)))
                })
            };
            // (an op not sent on yet, or one its acks would acknowledge: `Replicate`, `Ack`)
            let op_due = |slot: usize| {
                let (op, (i, v)) = (s.ops[slot], self.decode_slot(slot));
                let cur = s.st[op_node(op) as usize][i as usize];
                op_present(op)
                    && (op_acks(op) == 0
                        || (st_durable(cur)
                            && st_variant(cur) == v
                            && op_acks(op).count_ones() as u8 >= self.copies))
            };
            s.up == self.all_nodes_mask()
                && s.regrown == 0
                && !(0..self.num_slots()).any(op_due)
                && s.msgs.iter().all(|&m| m == 0)
                && s.q.iter().all(|&q| q_len(q) == 0)
                && !nodes.clone().any(|n| (0..self.num_ids).any(|i| busy(n, i)))
        }

        fn holders(&self, s: &State, i: u8, v: u8) -> u8 {
            let mut mask = 0u8;
            for n in 0..self.nodes {
                let cur = s.st[n as usize][i as usize];
                if st_durable(cur) && st_variant(cur) == v {
                    mask |= 1u8 << n;
                }
            }
            mask
        }

        fn triples(&self) -> impl Iterator<Item = (u8, u8, u8)> + use<'_> {
            (0..self.nodes).flat_map(move |n| {
                (0..self.num_ids).flat_map(move |i| (0..self.num_variants).map(move |v| (n, i, v)))
            })
        }

        /// One variant at `i` is acknowledged, not two (a lost disk, or `copies` not a
        /// majority, can let both be: then neither is wrong to read).
        fn one_acked(&self, s: &State, i: u8) -> bool {
            (0..self.num_variants)
                .filter(|&v| s.acked & (1u8 << self.pair_idx(i, v)) != 0)
                .count()
                <= 1
        }

        fn no_copy_lost(&self, s: &State) -> bool {
            s.lost == 0 && (!self.write_caching || s.crashes == 0)
        }
    }

    impl Model for Replication {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                st: [[ST_NONE; MAX_IDS]; MAX_NODES],
                q: [0; MAX_NODES],
                idx: 0,
                ops: [0; MAX_OPS],
                msgs: [0; MAX_OPS],
                sends: [0; 2],
                acked: 0,
                refused: 0,
                up: self.all_nodes_mask(),
                lost: 0,
                faults: 0,
                crashes: 0,
                tracked: 0,
                pend: 0,
                knew: 0,
                ackd: 0,
                durd: 0,
                expired: 0,
                gone_v: 0,
                pre_ops: 0,
                regrown: 0,
                fresh: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            self.emit_steps(s, |ns, _| out.push(ns));
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            if self.invs.acked_survive {
                for i in 0..self.num_ids {
                    for v in 0..self.num_variants {
                        if (s.acked & (1u8 << self.pair_idx(i, v))) != 0
                            && self.holders(s, i, v) == 0
                        {
                            return Err("AckedSurvive");
                        }
                    }
                }
            }

            if self.invs.acked_in_copies_domains && s.faults == 0 && s.crashes == 0 {
                for i in 0..self.num_ids {
                    for v in 0..self.num_variants {
                        if (s.acked & (1u8 << self.pair_idx(i, v))) != 0
                            && (self.holders(s, i, v).count_ones() as u8) < self.copies
                        {
                            return Err("AckedInCopiesDomains");
                        }
                    }
                }
            }

            if self.invs.refused_not_held {
                for pair in 0..(self.num_ids * self.num_variants) {
                    let (i, v) = (pair / self.num_variants, pair % self.num_variants);
                    if s.refused & (1u8 << pair) != 0 && self.holders(s, i, v) != 0 {
                        return Err("RefusedNotHeld");
                    }
                }
            }

            if self.invs.acked_readable {
                for (n, i, v) in self.triples() {
                    let b = nbit_i(n, i);
                    let cur = s.st[n as usize][i as usize];
                    if s.ackd & b != 0
                        && st_variant(cur) == v
                        && st_durable(cur)
                        && !self.serves(s, n, i, v)
                        && (s.up >> n) & 1 != 0
                    {
                        return Err("AckedReadable");
                    }
                }
            }

            if self.invs.reads_acked || self.invs.reads_acked_known {
                for (n, i, v) in self.triples().filter(|t| self.one_acked(s, t.1)) {
                    let other_acked = (0..self.num_variants)
                        .any(|w| w != v && s.acked & (1u8 << self.pair_idx(i, w)) != 0);
                    if other_acked && self.serves(s, n, i, v) {
                        if self.invs.reads_acked {
                            return Err("ReadsAcked");
                        }
                        if s.knew & nbit_i(n, i) != 0 {
                            return Err("ReadsAckedKnown");
                        }
                    }
                }
            }

            if self.invs.settles && self.settled(s) {
                for (n, i, _) in self.triples() {
                    let held = st_durable(s.st[n as usize][i as usize]);
                    if (s.up >> n) & 1 != 0 && held && self.hides(s, n, i) {
                        return Err("Settles");
                    }
                }
            }

            if self.invs.hidden_only_contested && self.settled(s) {
                for (n, i, _) in self.triples() {
                    let own = s.st[n as usize][i as usize];
                    let other = (0..self.nodes).any(|m| {
                        let c = s.st[m as usize][i as usize];
                        st_durable(c) && st_variant(c) != st_variant(own)
                    }) || (0..self.num_variants).any(|v| {
                        v != st_variant(own) && s.gone_v & (1 << self.pair_idx(i, v)) != 0
                    });
                    if (s.up >> n) & 1 != 0 && st_durable(own) && self.hides(s, n, i) && !other {
                        return Err("HiddenOnlyContested");
                    }
                }
            }

            if self.invs.reads_acked_settled && self.settled(s) {
                for (n, i, v) in self.triples().filter(|t| self.one_acked(s, t.1)) {
                    if s.acked & (1u8 << self.pair_idx(i, v)) != 0 && !self.serves(s, n, i, v) {
                        return Err("ReadsAckedSettled");
                    }
                }
            }

            if self.invs.no_conflicting_acks && self.no_copy_lost(s) {
                for i in 0..self.num_ids {
                    let mut count = 0u8;
                    for v in 0..self.num_variants {
                        if (s.acked & (1u8 << self.pair_idx(i, v))) != 0 {
                            count += 1;
                        }
                    }
                    if count > 1 {
                        return Err("NoConflictingAcks");
                    }
                }
            }

            if self.invs.dedup_loses_nothing && s.acked != 0 && self.has_key {
                let mut found = false;
                'outer: for n in 0..self.nodes as usize {
                    for i in 0..self.num_ids as usize {
                        let cur = s.st[n][i];
                        if st_durable(cur) && st_kept(cur) {
                            found = true;
                            break 'outer;
                        }
                    }
                }
                if !found {
                    return Err("DedupLosesNothing");
                }
            }

            if self.invs.index_covers_held && self.dedup {
                for n in 0..self.nodes {
                    let nbit = 1u8 << n;
                    if (s.up & nbit) == 0 {
                        continue;
                    }
                    for i in 0..self.num_ids as usize {
                        let cur = s.st[n as usize][i];
                        if cur != ST_NONE && st_kept(cur) && (s.idx & nbit) == 0 {
                            return Err("IndexCoversHeld");
                        }
                    }
                }
            }

            if self.invs.one_copy_per_key && self.has_key {
                let mut ids_with_key = 0u8;
                for i in 0..self.num_ids as usize {
                    if (0..self.nodes as usize)
                        .any(|n| s.st[n][i] != ST_NONE && st_kept(s.st[n][i]))
                    {
                        ids_with_key += 1;
                    }
                }
                if ids_with_key > 1 {
                    return Err("OneCopyPerKey");
                }
            }

            if self.invs.end_covers_acked && self.no_copy_lost(s) {
                for i in 0..self.num_ids {
                    let is_acked = (0..self.num_variants)
                        .any(|v| (s.acked & (1u8 << self.pair_idx(i, v))) != 0);
                    if !is_acked {
                        continue;
                    }
                    let durable_count = (0..self.nodes as usize)
                        .filter(|&n| st_durable(s.st[n][i as usize]))
                        .count() as u8;
                    // Every subset of size EndNeed hits a durable holder iff
                    // non-holders < EndNeed.
                    if self.nodes - durable_count >= self.end_need {
                        return Err("EndCoversAcked");
                    }
                }
            }

            Ok(())
        }
    }

    impl FairModel for Replication {
        fn property_name(&self) -> &'static str {
            "Converge"
        }

        fn num_fair_actions(&self) -> usize {
            let n = self.nodes as usize;
            let ids = self.num_ids as usize;
            3 * n + n * (n - 1) * ids
        }

        fn next_fair(&self, s: &State, out: &mut Vec<(State, u64)>) {
            self.emit_steps(s, |ns, mask| out.push((ns, mask)));
        }

        fn goal(&self, s: &State) -> bool {
            for i in 0..self.num_ids as usize {
                let mut any = false;
                let mut all = true;
                for n in 0..self.nodes as usize {
                    if st_durable(s.st[n][i]) {
                        any = true;
                    } else {
                        all = false;
                    }
                }
                if any && !all {
                    return false;
                }
            }
            true
        }
    }

    /// Why (the diff's mutants: the `Expire` fault's steps, which no config's checker run told
    /// apart): what each retention step does to one state, checked directly. A client's send to
    /// nodes whose retention took the batch is refused at once, the client told; `Expire` takes
    /// only a durable copy on an up node and forgets what the node knew of it; a lost disk
    /// forgets its own retention's floor and no other node's.
    #[cfg(test)]
    mod model_expired_steps {
        use super::*;

        fn model() -> Replication {
            let c = Contest {
                expires: true,
                ..Contest::BUILT
            };
            contested_lost(c, 0, 1, 1)
        }

        fn steps(m: &Replication, s: &State) -> Vec<State> {
            let mut out = Vec::new();
            m.next(s, &mut out);
            out
        }

        #[test]
        fn a_send_to_an_expired_node_is_refused_and_stores_nothing() {
            let m = model();
            let mut s = m.init()[0];
            s.expired = nbit_i(0, 0) | nbit_i(1, 0) | nbit_i(2, 0);
            let next = steps(&m, &s);
            for v in 0..m.num_variants {
                let p = m.pair_idx(0, v);
                let sent: Vec<&State> =
                    next.iter().filter(|ns| ns.sends[p] != s.sends[p]).collect();
                assert_eq!(sent.len(), 3, "variant {v}: one send per node");
                for ns in sent {
                    assert_eq!(
                        ns.refused,
                        1 << p,
                        "variant {v}: the client is told refused"
                    );
                    assert_eq!(ns.sends[p], m.max_sends, "variant {v}: and sends no more");
                    assert_eq!((ns.st, ns.q, ns.ops), (s.st, s.q, s.ops), "variant {v}");
                }
            }
        }

        #[test]
        fn retention_takes_a_durable_copy_on_an_up_node_only() {
            let m = model();
            let mut s = m.init()[0];
            let held = encode_st(1, false, ST_SYNCED);
            s.up = 0b110; // node 0 down, with a copy
            s.st[0][0] = held;
            s.st[1][0] = held; // node 1 up, with a copy; node 2 up, with none
            (s.pend, s.knew, s.ackd, s.tracked) = (0b111111, 0b111111, 0b111111, u32::MAX);
            let b = nbit_i(1, 0);
            let next = steps(&m, &s);
            let expired: Vec<&State> = next.iter().filter(|ns| ns.expired != 0).collect();
            assert_eq!(expired.len(), 1, "only node 1's copy expires");
            let ns = expired[0];
            assert_eq!(ns.expired, b);
            assert_eq!(ns.st[1][0], ST_NONE);
            assert_eq!(ns.gone_v, 1 << m.pair_idx(0, 1));
            assert_eq!(
                (ns.pend, ns.knew, ns.ackd),
                (s.pend & !b, s.knew & !b, s.ackd & !b)
            );
            assert_eq!(ns.tracked, s.tracked & !(0xf << tbase(1, 0)));
        }

        /// The steps that change only what a node tracks as unconfirmed, as `tracked` values.
        fn untracked(m: &Replication, s: &State) -> Vec<u32> {
            let only = |ns: &State| {
                State {
                    tracked: s.tracked,
                    ..*ns
                } == *s
                    && ns != s
            };
            steps(m, s)
                .iter()
                .filter(|ns| only(ns))
                .map(|ns| ns.tracked)
                .collect()
        }

        #[test]
        fn a_resend_to_a_peer_whose_retention_took_it_is_given_up_unlearned() {
            let m = model();
            let mut s = m.init()[0];
            // node 1 holds the batch unconfirmed by node 2 (expired) and node 0 (holds none)
            s.st[1][0] = encode_st(0, false, ST_SYNCED);
            s.expired = nbit_i(2, 0);
            let (to_2, to_0) = (1u32 << (tbase(1, 0) + 2), 1u32 << tbase(1, 0));
            s.tracked = to_2 | to_0;
            assert_eq!(untracked(&m, &s), vec![to_0], "given up, nothing learned");
            assert!(
                !steps(&m, &s).contains(&s),
                "no resend of what nothing tracks"
            );
            for down in [0b011, 0b101] {
                s.up = down; // the expired peer down, or the sender
                assert_eq!(untracked(&m, &s), Vec::<u32>::new(), "up {down:#b}");
            }
        }

        #[test]
        fn a_resend_due_to_an_expired_peer_is_work_left_and_its_repair_is_not() {
            let m = model();
            let mut s = m.init()[0];
            s.sends = [m.max_sends; 2];
            s.st[0][0] = encode_st(0, false, ST_SYNCED);
            s.st[1][0] = s.st[0][0];
            assert!(!m.settled(&s), "node 2 is due a repair");
            s.expired = nbit_i(2, 0);
            assert!(
                m.settled(&s),
                "but its retention took it: it takes none again"
            );
            s.tracked = 1 << (tbase(1, 0) + 2);
            assert!(!m.settled(&s), "node 1's resend to it is due");
        }

        #[test]
        fn a_copy_hidden_with_no_other_bytes_anywhere_breaks_hidden_only_contested() {
            let mut m = model();
            m.invs = Invs {
                hidden_only_contested: true,
                ..Invs::NONE
            };
            for n in 0..m.nodes {
                let mut s = m.init()[0];
                s.sends = [m.max_sends; 2];
                s.st[n as usize][0] = encode_st(0, false, ST_SYNCED);
                // its peers' retention took theirs; it learned of other bytes, held nowhere
                s.expired = (0..m.nodes)
                    .filter(|&p| p != n)
                    .fold(0, |e, p| e | nbit_i(p, 0));
                s.knew = nbit_i(n, 0);
                assert!(m.settled(&s), "node {n}");
                assert_eq!(
                    m.check_inv(&s, false),
                    Err("HiddenOnlyContested"),
                    "node {n}"
                );
                s.gone_v = 1 << m.pair_idx(0, 1);
                assert_eq!(
                    m.check_inv(&s, false),
                    Ok(()),
                    "node {n}: other bytes were held"
                );
            }
        }

        #[test]
        fn a_lost_disk_forgets_its_own_floor_only() {
            let m = model();
            let mut s = m.init()[0];
            s.expired = 0b111111;
            let lost: Vec<State> = steps(&m, &s)
                .into_iter()
                .filter(|ns| ns.lost == 0b010)
                .collect();
            assert_eq!(lost.len(), 1);
            assert_eq!(lost[0].expired, 0b110011);
        }
    }
}

// ============================================================================
// Delete
// ============================================================================

mod delete {
    use super::*;

    const NODES: usize = 3;
    const MAX_EPOCH: u8 = 2; // Epochs = {1, 2}, Floors = {0, 1, 2, 3}
    const COPIES: u8 = 2;
    const END_NEED: u8 = 2;
    const MAX_DELETES: u32 = 2;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct State {
        has: [u8; NODES],
        pend: [u8; NODES],
        repl: [u8; NODES],
        floor: [u8; NODES],
        up: u8,
        acked: u8,
        issued: u16, // bit (f - 1) * 4 + before for f in 1..=3, before in 0..4
        lost: u8,
    }

    pub struct Delete {
        pub max_lost: u8,
        pub refuse: bool,
        pub recheck: bool,
        pub reapply: bool,
        pub quorum: bool,
        pub resettle: bool,
        pub check_deleted_stays_deleted: bool,
        pub check_acked_is_deleted: bool,
    }

    #[inline]
    fn filter_floor(mask: u8, floor: u8) -> u8 {
        let mut out = 0u8;
        for e in 1..=MAX_EPOCH {
            let bit = 1u8 << (e - 1);
            if (mask & bit) != 0 && e >= floor {
                out |= bit;
            }
        }
        out
    }

    #[inline]
    fn max_epoch_in(mask: u8) -> u8 {
        if (mask & 0b10) != 0 {
            2
        } else if (mask & 0b01) != 0 {
            1
        } else {
            0
        }
    }

    impl Model for Delete {
        type State = State;

        fn canonicalize(&self, mut s: State) -> State {
            let mut nodes = [
                (s.has[0], s.pend[0], s.repl[0], s.floor[0], s.up & 1),
                (s.has[1], s.pend[1], s.repl[1], s.floor[1], (s.up >> 1) & 1),
                (s.has[2], s.pend[2], s.repl[2], s.floor[2], (s.up >> 2) & 1),
            ];
            if nodes[0] > nodes[1] {
                nodes.swap(0, 1);
            }
            if nodes[1] > nodes[2] {
                nodes.swap(1, 2);
            }
            if nodes[0] > nodes[1] {
                nodes.swap(0, 1);
            }
            s.up = 0;
            for (i, &(h, p, r, f, u)) in nodes.iter().enumerate() {
                s.has[i] = h;
                s.pend[i] = p;
                s.repl[i] = r;
                s.floor[i] = f;
                s.up |= u << i;
            }
            s
        }

        fn init(&self) -> Vec<State> {
            vec![State {
                has: [0; NODES],
                pend: [0; NODES],
                repl: [0; NODES],
                floor: [0; NODES],
                up: (1u8 << NODES) - 1,
                acked: 0,
                issued: 0,
                lost: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // FromClient(n, e), Durable(n, e), ReplaceEnd(n, e)
            for n in 0..NODES {
                let nbit = 1u8 << n;
                if (s.up & nbit) == 0 {
                    continue;
                }
                for e in 1..=MAX_EPOCH {
                    let ebit = 1u8 << (e - 1);

                    // FromClient(n, e) == Reserve(n, e)
                    if ((s.has[n] | s.pend[n]) & ebit) == 0 && (!self.refuse || e >= s.floor[n]) {
                        let mut ns = *s;
                        ns.pend[n] |= ebit;
                        out.push(ns);
                    }

                    // Durable(n, e)
                    if (s.pend[n] & ebit) != 0 {
                        let mut ns = *s;
                        ns.pend[n] &= !ebit;
                        if !(self.recheck && e < s.floor[n]) {
                            ns.has[n] |= ebit;
                        }
                        out.push(ns);
                    }

                    // ReplaceEnd(n, e)
                    if (s.repl[n] & ebit) != 0 {
                        let mut ns = *s;
                        ns.repl[n] &= !ebit;
                        if self.resettle && e < s.floor[n] {
                            ns.has[n] &= !ebit;
                        } else {
                            ns.has[n] |= ebit;
                        }
                        out.push(ns);
                    }
                }
            }

            // FromPeer(m, n, e), ReplaceBegin(m, n, e), FloorFromPeer(m, n)
            for m in 0..NODES {
                if (s.up & (1u8 << m)) == 0 {
                    continue;
                }
                for n in 0..NODES {
                    if m == n || (s.up & (1u8 << n)) == 0 {
                        continue;
                    }
                    for e in 1..=MAX_EPOCH {
                        let ebit = 1u8 << (e - 1);
                        if (s.has[m] & ebit) == 0 {
                            continue;
                        }
                        // FromPeer(m, n, e)
                        if ((s.has[n] | s.pend[n]) & ebit) == 0 && (!self.refuse || e >= s.floor[n])
                        {
                            let mut ns = *s;
                            ns.pend[n] |= ebit;
                            out.push(ns);
                        }
                        // ReplaceBegin(m, n, e)
                        if (s.has[n] & ebit) != 0 {
                            let mut ns = *s;
                            ns.repl[n] |= ebit;
                            out.push(ns);
                        }
                    }

                    // FloorFromPeer(m, n)
                    if s.floor[m] > s.floor[n] {
                        let f = s.floor[m];
                        let mut ns = *s;
                        ns.floor[n] = f;
                        ns.has[n] = filter_floor(s.has[n], f);
                        out.push(ns);
                    }
                }
            }

            // Ack(e)
            for e in 1..=MAX_EPOCH {
                let ebit = 1u8 << (e - 1);
                if (s.acked & ebit) != 0 {
                    continue;
                }
                let holders = (0..NODES).filter(|&n| (s.has[n] & ebit) != 0).count() as u8;
                if holders >= COPIES {
                    let mut ns = *s;
                    ns.acked |= ebit;
                    out.push(ns);
                }
            }

            // Delete(n, Q, f)
            if s.issued.count_ones() < MAX_DELETES {
                let min_q = if self.quorum { END_NEED } else { 1 };
                for n in 0..NODES {
                    let nbit = 1u8 << n;
                    for q_mask in 1u8..(1u8 << NODES) {
                        if (q_mask & nbit) == 0
                            || (q_mask & !s.up) != 0
                            || (q_mask.count_ones() as u8) < min_q
                        {
                            continue;
                        }
                        let mut max_has = 0u8;
                        let mut max_floor = 0u8;
                        for q in 0..NODES {
                            if (q_mask & (1u8 << q)) != 0 {
                                max_has = max_has.max(max_epoch_in(s.has[q]));
                                max_floor = max_floor.max(s.floor[q]);
                            }
                        }
                        for f in 1..=(MAX_EPOCH + 1) {
                            if f > max_has && f >= max_floor && f > s.floor[n] {
                                let mut ns = *s;
                                ns.floor[n] = f;
                                ns.has[n] = filter_floor(s.has[n], f);
                                let bit = ((f - 1) * 4 + s.acked) as u16;
                                ns.issued |= 1u16 << bit;
                                out.push(ns);
                            }
                        }
                    }
                }
            }

            // Crash(n), Restart(n), Lose(n)
            for n in 0..NODES {
                let nbit = 1u8 << n;
                if (s.up & nbit) != 0 {
                    // Crash(n)
                    let candidates = s.pend[n] | s.repl[n];
                    for logged in 0..(1u8 << MAX_EPOCH) {
                        if (logged & !candidates) != 0 {
                            continue;
                        }
                        let mut ns = *s;
                        ns.up &= !nbit;
                        let combined = s.has[n] | logged;
                        ns.has[n] = if self.reapply {
                            filter_floor(combined, s.floor[n])
                        } else {
                            combined
                        };
                        ns.pend[n] = 0;
                        ns.repl[n] = 0;
                        out.push(ns);
                    }
                } else {
                    // Restart(n)
                    let mut ns = *s;
                    ns.up |= nbit;
                    out.push(ns);
                }

                // Lose(n)
                if s.lost < self.max_lost {
                    let mut ns = *s;
                    ns.lost += 1;
                    ns.has[n] = 0;
                    ns.pend[n] = 0;
                    ns.repl[n] = 0;
                    ns.floor[n] = 0;
                    ns.up |= nbit;
                    out.push(ns);
                }
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            if self.check_deleted_stays_deleted {
                for n in 0..NODES {
                    for e in 1..=MAX_EPOCH {
                        if (s.has[n] & (1u8 << (e - 1))) != 0 && e < s.floor[n] {
                            return Err("DeletedStaysDeleted");
                        }
                    }
                }
            }
            if self.check_acked_is_deleted {
                for f in 1..=(MAX_EPOCH + 1) {
                    for before in 0..4u8 {
                        let bit = ((f - 1) * 4 + before) as u16;
                        if (s.issued & (1u16 << bit)) == 0 {
                            continue;
                        }
                        for e in 1..=MAX_EPOCH {
                            if (before & (1u8 << (e - 1))) != 0 && e >= f {
                                return Err("AckedIsDeleted");
                            }
                        }
                    }
                }
            }
            Ok(())
        }
    }
}

// ============================================================================
// Inventory
// ============================================================================

mod inventory {
    use super::*;

    const MAX_CAP: usize = 4; // max(MaxIds, MaxCrashes + 1) <= 4

    const F: u8 = 0b001;
    const P: u8 = 0b010;
    const X: u8 = 0b100;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub enum Rejoin {
        All,
        Last,
        None,
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub enum Reset {
        All,
        Listed,
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct State {
        plog: [u8; MAX_CAP],
        plog_len: u8,
        synced: u8,
        boot: u8,
        recovered: [u8; MAX_CAP], // 0-based: recovered[b - 1] == TLA+ recovered[b]
        next_id: u8,
        cur: u8,
        seen: u8,
        saved_cur: u8,
        saved_seen: u8,
        has: u8, // bit (id - 1)
        crashes: u8,
        ver: u8, // 1..=len(Lists)
        done: bool,
    }

    pub struct Inventory {
        pub max_ids: u8,
        pub max_crashes: u8,
        pub rejoin: Rejoin,
        pub moves: bool,
        pub reset: Reset,
        pub check_covered: bool,
        pub check_in_log: bool,
    }

    #[inline]
    fn list_mask(v: u8) -> u8 {
        match v {
            1 => F | P,
            2 => P,
            3 => F | X,
            4 => F | P | X,
            _ => unreachable!(),
        }
    }

    #[inline]
    fn holds(v: u8) -> bool {
        (list_mask(v) & F) != 0
    }

    #[inline]
    fn listed(v: u8) -> bool {
        (list_mask(v) & P) != 0
    }

    #[inline]
    fn gains_none(v: u8, w: u8) -> bool {
        !holds(w) || (holds(v) && (list_mask(v) & !list_mask(w)) == 0)
    }

    impl Inventory {
        #[inline]
        fn resets(&self, v: u8) -> bool {
            self.reset == Reset::All || listed(v)
        }

        #[inline]
        fn num_lists(&self) -> u8 {
            if self.moves { 4 } else { 1 }
        }
    }

    impl Model for Inventory {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                plog: [0; MAX_CAP],
                plog_len: 0,
                synced: 0,
                boot: 1,
                recovered: [0; MAX_CAP],
                next_id: 1,
                cur: 0,
                seen: 0,
                saved_cur: 0,
                saved_seen: 0,
                has: 0,
                crashes: 0,
                ver: 1,
                done: true,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            // PeerLogs
            if s.next_id <= self.max_ids {
                let mut ns = *s;
                ns.plog[s.plog_len as usize] = s.next_id;
                ns.plog_len += 1;
                ns.next_id += 1;
                out.push(ns);
            }

            // PeerSyncs
            {
                let mut ns = *s;
                ns.synced = s.plog_len;
                out.push(ns);
            }

            // PeerCrashes
            if s.crashes < self.max_crashes {
                let mut ns = *s;
                for i in (s.synced as usize)..(s.plog_len as usize) {
                    ns.plog[i] = 0;
                }
                ns.plog_len = s.synced;
                ns.boot = s.boot + 1;
                ns.recovered[(ns.boot - 1) as usize] = s.synced;
                ns.crashes = s.crashes + 1;
                out.push(ns);
            }

            // Follow
            if listed(s.ver) {
                let from = if s.seen == s.boot || self.rejoin == Rejoin::None {
                    s.cur
                } else if self.rejoin == Rejoin::Last {
                    s.cur.min(s.recovered[(s.boot - 1) as usize])
                } else if s.seen == 0 {
                    0
                } else {
                    let mut min_rec = u8::MAX;
                    for b in (s.seen + 1)..=s.boot {
                        min_rec = min_rec.min(s.recovered[(b - 1) as usize]);
                    }
                    s.cur.min(min_rec)
                };
                let mut ns = *s;
                if from < s.plog_len {
                    if holds(s.ver) {
                        let id = s.plog[from as usize];
                        ns.has |= 1u8 << (id - 1);
                    }
                    ns.cur = from + 1;
                } else {
                    ns.cur = from;
                }
                ns.seen = s.boot;
                out.push(ns);
            }

            // Save
            {
                let mut ns = *s;
                ns.saved_cur = s.cur;
                ns.saved_seen = s.seen;
                out.push(ns);
            }

            // FollowerCrashes
            if s.crashes < self.max_crashes {
                let mut ns = *s;
                if !s.done && self.resets(s.ver) {
                    ns.cur = 0;
                    ns.seen = 0;
                } else {
                    ns.cur = s.saved_cur;
                    ns.seen = s.saved_seen;
                }
                ns.crashes = s.crashes + 1;
                out.push(ns);
            }

            // FollowerLosesItsDisk
            if s.crashes < self.max_crashes {
                let mut ns = *s;
                ns.has = 0;
                ns.cur = 0;
                ns.seen = 0;
                ns.saved_cur = 0;
                ns.saved_seen = 0;
                ns.crashes = s.crashes + 1;
                ns.ver = 1;
                ns.done = true;
                out.push(ns);
            }

            // Release
            if !holds(s.ver) && s.has != 0 {
                let mut ns = *s;
                ns.has = 0;
                out.push(ns);
            }

            // Done
            if !s.done
                && (!listed(s.ver) || (s.seen == s.boot && s.cur == s.plog_len))
                && (holds(s.ver) || s.has == 0)
            {
                let mut ns = *s;
                ns.saved_cur = s.cur;
                ns.saved_seen = s.seen;
                ns.done = true;
                out.push(ns);
            }

            // Learn(w)
            for w in (s.ver + 1)..=self.num_lists() {
                let mut ns = *s;
                ns.ver = w;
                ns.done = false;
                if !gains_none(s.ver, w) && self.resets(w) {
                    ns.cur = 0;
                    ns.seen = 0;
                }
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            if self.check_covered
                && holds(s.ver)
                && listed(s.ver)
                && s.seen == s.boot
                && s.cur == s.plog_len
            {
                for i in 0..(s.plog_len as usize) {
                    let id = s.plog[i];
                    if (s.has & (1u8 << (id - 1))) == 0 {
                        return Err("Covered");
                    }
                }
            }
            if self.check_in_log && s.seen == s.boot && s.cur > s.plog_len {
                return Err("InLog");
            }
            Ok(())
        }
    }
}

// ============================================================================
// UnderReplicated
// ============================================================================

mod under {
    use super::*;

    const MAX_BATCHES: usize = 4;

    const PHASE_IDLE: u8 = 0;
    const PHASE_SENT: u8 = 1;
    const PHASE_DONE: u8 = 2;

    const ENTRY_NONE: u8 = 0;
    const ENTRY_OPEN: u8 = 1;
    const ENTRY_COUNTED: u8 = 2;

    #[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
    pub struct State {
        phase: [u8; MAX_BATCHES],
        entry: [u8; MAX_BATCHES],
        replied: u8,
        reqs: u8,
        replies: u8,
        plog: [u8; MAX_BATCHES],
        plog_len: u8,
        cur: u8,
    }

    pub struct UnderReplicated {
        pub batches: u8,
        pub early: bool,
    }

    impl State {
        #[inline]
        fn plog_index(&self, b: u8) -> Option<u8> {
            for i in 0..(self.plog_len as usize) {
                if self.plog[i] == b {
                    return Some(i as u8);
                }
            }
            None
        }
    }

    impl Model for UnderReplicated {
        type State = State;

        fn init(&self) -> Vec<State> {
            vec![State {
                phase: [PHASE_IDLE; MAX_BATCHES],
                entry: [ENTRY_NONE; MAX_BATCHES],
                replied: 0,
                reqs: 0,
                replies: 0,
                plog: [0; MAX_BATCHES],
                plog_len: 0,
                cur: 0,
            }]
        }

        fn next(&self, s: &State, out: &mut Vec<State>) {
            for b in 0..self.batches {
                let bu = b as usize;
                let bbit = 1u8 << b;

                // Accept(b)
                if s.phase[bu] == PHASE_IDLE {
                    let mut ns = *s;
                    ns.phase[bu] = PHASE_SENT;
                    if self.early {
                        ns.entry[bu] = ENTRY_OPEN;
                    }
                    ns.reqs |= bbit;
                    out.push(ns);
                }

                // PeerStores(b) & LoseRequest(b)
                if (s.reqs & bbit) != 0 {
                    // PeerStores(b)
                    {
                        let mut ns = *s;
                        ns.reqs &= !bbit;
                        if s.plog_index(b).is_none() {
                            ns.plog[ns.plog_len as usize] = b;
                            ns.plog_len += 1;
                        }
                        ns.replies |= bbit;
                        out.push(ns);
                    }
                    // LoseRequest(b)
                    {
                        let mut ns = *s;
                        ns.reqs &= !bbit;
                        out.push(ns);
                    }
                }

                // Reply(b) & LoseReply(b)
                if (s.replies & bbit) != 0 {
                    // Reply(b)
                    {
                        let mut ns = *s;
                        ns.replies &= !bbit;
                        ns.replied |= bbit;
                        if self.early {
                            ns.entry[bu] = ENTRY_NONE;
                        }
                        out.push(ns);
                    }
                    // LoseReply(b)
                    {
                        let mut ns = *s;
                        ns.replies &= !bbit;
                        out.push(ns);
                    }
                }

                // Settle(b)
                if s.phase[bu] == PHASE_SENT && ((s.reqs | s.replies) & bbit) == 0 {
                    let mut ns = *s;
                    ns.phase[bu] = PHASE_DONE;
                    ns.entry[bu] = if self.early {
                        if s.entry[bu] == ENTRY_OPEN {
                            ENTRY_COUNTED
                        } else {
                            s.entry[bu]
                        }
                    } else if (s.replied & bbit) != 0 {
                        ENTRY_NONE
                    } else {
                        ENTRY_COUNTED
                    };
                    out.push(ns);
                }

                // PeerRepairs(b)
                if s.phase[bu] != PHASE_IDLE && s.plog_index(b).is_none() {
                    let mut ns = *s;
                    ns.plog[ns.plog_len as usize] = b;
                    ns.plog_len += 1;
                    out.push(ns);
                }
            }

            // OriginReads
            if s.cur < s.plog_len {
                let mut ns = *s;
                let b = s.plog[s.cur as usize] as usize;
                ns.cur = s.cur + 1;
                ns.entry[b] = ENTRY_NONE;
                out.push(ns);
            }
        }

        fn check_inv(&self, s: &State, _has_next: bool) -> Result<(), &'static str> {
            // NoStuck
            for b in 0..self.batches {
                if s.entry[b as usize] == ENTRY_COUNTED
                    && s.plog_index(b).is_some_and(|idx| idx < s.cur)
                {
                    return Err("NoStuck");
                }
            }
            // CountsMissing
            for b in 0..self.batches {
                if s.phase[b as usize] == PHASE_DONE
                    && s.plog_index(b).is_none()
                    && s.entry[b as usize] != ENTRY_COUNTED
                {
                    return Err("CountsMissing");
                }
            }
            Ok(())
        }
    }
}

// ============================================================================
// Case registration (one a config of the four retired TLA+ specs)
// ============================================================================

/// `MC_conflict` with what clients are told: two variants of one identity, `RefusedNotHeld`.
fn conflict_told(conflict_stops: bool) -> replication::Replication {
    use replication::{Invs, Replication};
    Replication {
        nodes: 3,
        entry_mask: 0b111,
        num_ids: 1,
        has_key: false,
        copies: 2,
        num_variants: 2,
        write_caching: false,
        dedup: false,
        max_sends: 2,
        max_faults: 1,
        max_losses: 0,
        max_crashes: 1,
        end_need: 2,
        repair_records: true,
        record_refused: false,
        conflict_stops,
        contest: Contest::OFF,
        invs: Invs {
            acked_survive: true,
            no_conflicting_acks: true,
            refused_not_held: true,
            ..Invs::NONE
        },
    }
}

/// A batch stored by a node that lacked its identity while other bytes under it were
/// acknowledged elsewhere (the Jepsen suite's `dedup` under a partition, run 48222364570: a
/// hedged twin of a conflicting batch reached the node cut off when the original was
/// acknowledged): three nodes, `copies = 2`, two variants of one identity sent once each,
/// lost messages standing in for the partition, and a yield that finds no majority (`Yield`'s
/// failure) for one that cannot reach it. What readers of each node are served.
fn contested(contest: Contest, crashes: u8, sends: u8) -> replication::Replication {
    contested_lost(contest, crashes, sends, 0)
}

/// `contested` with `losses` disks lost for good (the node comes back empty).
fn contested_lost(
    contest: Contest,
    crashes: u8,
    sends: u8,
    losses: u8,
) -> replication::Replication {
    use replication::{Invs, Replication};
    Replication {
        nodes: 3,
        entry_mask: 0b111,
        num_ids: 1,
        has_key: false,
        copies: 2,
        num_variants: 2,
        write_caching: false,
        dedup: false,
        max_sends: sends,
        max_faults: losses,
        max_losses: losses,
        max_crashes: crashes,
        end_need: 2,
        repair_records: true,
        record_refused: false,
        conflict_stops: true,
        contest,
        invs: Invs {
            acked_survive: true,
            no_conflicting_acks: true,
            reads_acked_known: true,
            reads_acked_settled: true,
            acked_readable: true,
            ..Invs::NONE
        },
    }
}

/// `contested` at `copies = 1`: one variant acknowledged at its origin alone, the other on
/// the two other nodes (an ack below a majority: only the mark keeps it). Both may be
/// acknowledged, so only what holds then is checked.
fn contested_one(contest: Contest) -> replication::Replication {
    let mut m = contested(contest, 0, 1);
    m.copies = 1;
    m.invs = replication::Invs {
        acked_survive: true,
        acked_readable: true,
        ..replication::Invs::NONE
    };
    m
}

/// `contested_one` with a crash.
fn contested_one_crash(contest: Contest) -> replication::Replication {
    let mut m = contested_one(contest);
    m.max_crashes = 1;
    m
}

/// `contested` checking `ReadsAcked` alone (strict).
fn contested_strict(contest: Contest) -> replication::Replication {
    let mut m = contested(contest, 0, 1);
    m.invs = replication::Invs {
        reads_acked: true,
        ..replication::Invs::NONE
    };
    m
}

pub fn cases() -> Vec<Case> {
    use delete::Delete;
    use inventory::{Inventory, Rejoin, Reset};
    use replication::{Invs, Replication};
    use under::UnderReplicated;

    vec![
        // --- MCReplication ---
        Case {
            name: "mesh/MC_append",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 2,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 1,
                    max_losses: 1,
                    max_crashes: 1,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        acked_in_copies_domains: true,
                        no_conflicting_acks: true,
                        end_covers_acked: true,
                        index_covers_held: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        // A hedged append (`leader0_wire::client::MeshClient::append`, client/MC_hedge): each
        // batch sent twice, to any two nodes, the second while the first may still be on its
        // way (`Send` is enabled whatever the first attempt is doing). The same bytes at two
        // nodes at once are stored once per node, acknowledged at `copies`, and never as two
        // contents.
        Case {
            name: "mesh/MC_append_hedged",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 1,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 2,
                    max_faults: 1,
                    max_losses: 1,
                    max_crashes: 1,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        acked_in_copies_domains: true,
                        no_conflicting_acks: true,
                        end_covers_acked: true,
                        index_covers_held: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_conflict",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 1,
                    has_key: false,
                    copies: 2,
                    num_variants: 2,
                    write_caching: false,
                    dedup: false,
                    max_sends: 1,
                    max_faults: 1,
                    max_losses: 1,
                    max_crashes: 1,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        no_conflicting_acks: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        // What the client of a conflicting batch is told (the Jepsen suite's `dedup` under
        // partitions and pauses): a Conflict on a first attempt is a refusal, and no node holds
        // the refused bytes (`RefusedNotHeld`) when a node that answers Conflict sends the
        // batch to no peer (`conflict_stops`)...
        Case {
            name: "mesh/MC_conflict_told",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&conflict_told(true)),
        },
        // ...and without it a peer that lacked the identity stores them (the counterexample:
        // variant 0 acked on nodes 0 and 1, node 2 down; variant 1 sent to node 0, answered
        // Conflict, fanned out; node 2 back takes it).
        Case {
            name: "mesh/MC_conflict_forwarded",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("RefusedNotHeld"),
            nightly: false,
            run: || check_safety(&conflict_told(false)),
        },
        // A node that lacked the identity stores other bytes under it (`contested`): with the
        // rules built, a node that learned a peer holds other bytes there serves them to no
        // reader (`ReadsAckedKnown`), once the partition heals every node serves the
        // acknowledged bytes (`ReadsAckedSettled`), and every log settles (`Settles`).
        Case {
            name: "mesh/MC_contested",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let mut m = contested(Contest::BUILT, 0, 1);
                m.invs.settles = true;
                check_safety(&m)
            },
        },
        // The code before them: one node holds bytes the others did not acknowledge (in the
        // checker's trace, variant 1 acknowledged on nodes 1 and 2, variant 0 on node 0, its
        // copies to them lost), and nothing settles them (a yield after the fan-out's Conflict
        // finds no majority, the Jepsen run's, and is forgotten; or there is none): node 0
        // serves them for good.
        Case {
            name: "mesh/MC_contested_before",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let before = Contest {
                    yields: true,
                    ..Contest::OFF
                };
                let mut m = contested(before, 0, 1);
                m.invs.reads_acked_known = false;
                check_safety(&m)
            },
        },
        // A disk lost for good: the empty node repairs from its peers (the review's M1). Before
        // the rules below (`Contest::BEFORE`) the acknowledgement was known to the origin alone,
        // in RAM, and went with its disk: variant 0 acknowledged on nodes 0 and 2, node 0's disk
        // lost, node 0 repairs variant 1 from node 1; node 2, told by node 1's resend, sees no
        // ack shown and yields to the majority the regrown copy made: the acknowledged batch is
        // on no node...
        Case {
            name: "mesh/MC_contested_lost_disk_before",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || check_safety(&contested_lost(Contest::BEFORE, 0, 1, 1)),
        },
        // ...which the rules built keep: the origin tells its replicas the ack (`ack_shown`),
        // and a regrown node neither votes with, nor confirms by, a copy of a batch accepted
        // before it caught up, nor takes a write till then (`firsthand_votes`)...
        Case {
            name: "mesh/MC_contested_lost_disk",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let mut m = contested_lost(Contest::BUILT, 0, 1, 1);
                m.invs.reads_acked_settled = false;
                check_safety(&m)
            },
        },
        // ...though a disk lost after the ack and before the origin told any replica leaves
        // no evidence: the acknowledged bytes on one node, unmarked, the other bytes on
        // another, and no majority of copies that vote. The log stalls there, hidden and
        // counted (`leader0_contested_batches`), as safety over availability chooses...
        Case {
            name: "mesh/MC_contested_lost_disk_untold",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || check_safety(&contested_lost(Contest::BUILT, 0, 1, 1)),
        },
        // ...and a disk lost once the origin told its replicas settles: the node holding the
        // other bytes yields to those a replica shows acknowledged...
        Case {
            name: "mesh/MC_contested_lost_told",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    lose_after_told: true,
                    ..Contest::BUILT
                };
                check_safety(&contested_lost(c, 0, 1, 1))
            },
        },
        // ...each of those rules off fails: the replicas never told, nor anything shown
        // (`ack_shown`: the same stall as the untold window, for good)...
        Case {
            name: "mesh/MC_contested_unshown",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let c = Contest {
                    ack_shown: false,
                    lose_after_told: true,
                    ..Contest::BUILT
                };
                check_safety(&contested_lost(c, 0, 1, 1))
            },
        },
        // ...a regrown node's copies voting (`firsthand_votes`)...
        Case {
            name: "mesh/MC_contested_secondhand_votes",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                let c = Contest {
                    firsthand_votes: false,
                    ..Contest::BUILT
                };
                let mut m = contested_lost(c, 0, 1, 1);
                m.invs.reads_acked_settled = false;
                check_safety(&m)
            },
        },
        // ...settled by head count (an earlier change as reviewed, `ack_settles` off), the same fault loses
        // it even while its origin knows: variant 0 acknowledged on nodes 0 and 2, node 2's
        // disk lost, node 2 repairs variant 1 from node 1, and node 0 yields its acknowledged
        // variant 0 to the majority the regrown copy made...
        Case {
            name: "mesh/MC_contested_head_count",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                let c = Contest {
                    ack_settles: false,
                    ..Contest::BUILT
                };
                let mut m = contested_lost(c, 0, 1, 1);
                m.invs.acked_readable = false;
                check_safety(&m)
            },
        },
        // ...which hides the acknowledged bytes on the node that holds them, on a peer's
        // Conflict to its resend (the review's M3)...
        Case {
            name: "mesh/MC_contested_hides_acked",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedReadable"),
            nightly: false,
            run: || {
                let c = Contest {
                    ack_settles: false,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 0, 1))
            },
        },
        // ...a replica of bytes no one tracks, never told (`replica_learns` off: node 0 loses its
        // disk, takes variant 1 from node 1's fan-out, which is acknowledged; node 2, holding
        // variant 0 unacknowledged, answers Conflict and serves variant 0 for good)...
        Case {
            name: "mesh/MC_contested_replica_untold",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let c = Contest {
                    replica_learns: false,
                    ..Contest::BUILT
                };
                check_safety(&contested_lost(c, 0, 1, 1))
            },
        },
        // Retention at different moments: node 0's batch reaches node 1 by repair before the
        // fan-out, and the retention of nodes 1 and 2 takes it before the fan-out reaches them.
        // Answered as a conflict (`expired_unknown` off, as built before), node 0 hides its own copy
        // and its yield finds no majority (the expired nodes hold nothing): hidden for good, with
        // no other bytes anywhere...
        Case {
            name: "mesh/MC_contested_expired_conflict",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("HiddenOnlyContested"),
            nightly: false,
            run: || {
                let c = Contest {
                    expires: true,
                    expired_unknown: false,
                    ..Contest::BUILT
                };
                let mut m = contested(c, 0, 1);
                m.invs = replication::Invs {
                    hidden_only_contested: true,
                    ..replication::Invs::NONE
                };
                check_safety(&m)
            },
        },
        // ...answered `Unknown`, it is no conflict: nothing is hidden for it. (Retention takes
        // acknowledged batches too, so `AckedSurvive` and `ReadsAckedSettled`, which count no
        // retention, are not checked here; nor `Settles`: a real conflict whose third node's
        // retention took its copy has no majority to settle on until retention ages the rest.)
        Case {
            name: "mesh/MC_contested_expired",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    expires: true,
                    ..Contest::BUILT
                };
                let mut m = contested(c, 0, 1);
                m.invs = replication::Invs {
                    hidden_only_contested: true,
                    no_conflicting_acks: true,
                    reads_acked_known: true,
                    acked_readable: true,
                    ..replication::Invs::NONE
                };
                check_safety(&m)
            },
        },
        // Why `hidden_unshared` (the review's M1) was dropped: with no fault but lost messages,
        // two contents neither acknowledged, hidden one on each of two nodes, the third holding
        // neither, which it can repair from neither: no majority, no ack, and the log stalls
        // there for good (`Settles`)...
        Case {
            name: "mesh/MC_contested_stalls",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("Settles"),
            nightly: false,
            run: || {
                let c = Contest {
                    hidden_unshared: true,
                    ..Contest::BUILT
                };
                let mut m = contested(c, 0, 1);
                m.invs = replication::Invs {
                    settles: true,
                    ..replication::Invs::NONE
                };
                check_safety(&m)
            },
        },
        // ...which with the rules built settles, a power loss included (the third node repairs
        // one, which makes a majority)...
        Case {
            name: "mesh/MC_contested_shared_settles",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let mut m = contested_lost(Contest::BUILT, 1, 1, 0);
                m.invs = replication::Invs {
                    settles: true,
                    ..replication::Invs::NONE
                };
                check_safety(&m)
            },
        },
        // ...but not a lost disk: the regrown node's copy does not vote (`firsthand_votes`),
        // and two contents neither acknowledged, one on each other node, have no majority:
        // the log stalls there, counted (the cost of `firsthand_votes`, as of
        // `MC_contested_stalls`).
        Case {
            name: "mesh/MC_contested_regrown_stalls",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("Settles"),
            nightly: false,
            run: || {
                let mut m = contested_lost(Contest::BUILT, 1, 1, 1);
                m.invs = replication::Invs {
                    settles: true,
                    ..replication::Invs::NONE
                };
                check_safety(&m)
            },
        },
        // Each rule off: `contested_hidden` (node 2 serves variant 1 while it waits for a
        // majority, as the Jepsen reads did once the conflict was answered)...
        Case {
            name: "mesh/MC_contested_shown",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedKnown"),
            nightly: false,
            run: || {
                let c = Contest {
                    contested_hidden: false,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 0, 1))
            },
        },
        // ...`contested_retry` (hidden for good, never yielded: node 2 never serves variant 0)...
        Case {
            name: "mesh/MC_contested_once",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let c = Contest {
                    contested_retry: false,
                    ..Contest::BEFORE
                };
                check_safety(&contested(c, 0, 1))
            },
        },
        // ...`resend_learns` (the fan-out's requests lost to the partition: node 2 never learns
        // once it heals, where a repair pass's resend would ask again)...
        Case {
            name: "mesh/MC_contested_not_resent",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    resend_learns: false,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 0, 1))
            },
        },
        // ...`own_majority` (node 0 holds the acknowledged bytes and learns of node 2's by a
        // resend; once node 2 gives its up, node 0's peers hold node 0's own bytes, which it
        // cannot replace itself with: hidden for good).
        Case {
            name: "mesh/MC_contested_peers_only",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let c = Contest {
                    own_majority: false,
                    ..Contest::BEFORE
                };
                check_safety(&contested(c, 0, 1))
            },
        },
        // A client's retry through the node that holds the contested bytes, sent on again:
        // the built rules hold without `stop_on_conflict` (not built).
        Case {
            name: "mesh/MC_contested_retried",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || check_safety(&contested(Contest::BUILT, 0, 2)),
        },
        // Strict `ReadsAcked` fails with the rules built: node 2 serves what it stored before
        // any peer answered (a node that lacks an identity cannot know)...
        Case {
            name: "mesh/MC_contested_strict",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAcked"),
            nightly: false,
            run: || check_safety(&contested_strict(Contest::BUILT)),
        },
        // ...and holds only with `serve_after_ack` (read committed: not built, a protocol
        // change, each node told what was acknowledged).
        Case {
            name: "mesh/MC_contested_committed",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    serve_after_ack: true,
                    ..Contest::BUILT
                };
                let mut m = contested(c, 0, 1);
                m.invs.reads_acked = true;
                check_safety(&m)
            },
        },
        // A power loss forgets what the node learned and tracked (memory): node 2, restarted,
        // serves variant 1 for good, the limit of the rules before repair compared contents
        // (`repair_compares` off)...
        Case {
            name: "mesh/MC_contested_restart",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let c = Contest {
                    repair_compares: false,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 1, 1))
            },
        },
        // ...as is a peer's Conflict answer lost after it was sent, to the fan-out and then to
        // the resend before the peer's inventory confirms the batch by frontier...
        Case {
            name: "mesh/MC_contested_answers_lost",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    answers_lost: true,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 0, 1))
            },
        },
        // ...both of which repair comparing contents closes (`repair_compares`: a per-log range
        // digest of identities in the inventory, `Control::Idents` on a mismatch)...
        Case {
            name: "mesh/MC_contested_restart_compared",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    answers_lost: true,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 1, 1))
            },
        },
        // ...but only with a full sweep: a digest in the incremental inventory alone is
        // compared once, after the peer's write, and what the node learned then a power loss
        // forgets (`digest_incremental_only`).
        Case {
            name: "mesh/MC_contested_restart_incremental",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("ReadsAckedSettled"),
            nightly: false,
            run: || {
                let c = Contest {
                    answers_lost: true,
                    digest_incremental_only: true,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 1, 1))
            },
        },
        // An ack at one copy (`copies = 1`), the other bytes on both other nodes: the origin's
        // mark is all that keeps it, and it keeps it...
        Case {
            name: "mesh/MC_contested_one_copy",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&contested_one(Contest::BUILT)),
        },
        // ...but not through a crash before the origin's checkpoint: its mark is in RAM till
        // then, the crash takes the one thing that kept the batch, and the origin yields it to
        // the other two nodes' bytes. Known limit, not promised (spec/README.md): an ack below a
        // majority of the stream's nodes survives its node's crash, not a writer that reuses its
        // identity with other bytes meanwhile...
        Case {
            name: "mesh/MC_contested_one_copy_crash",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || check_safety(&contested_one_crash(Contest::BUILT)),
        },
        // ...which the mark on the origin's disk before the ack would keep (`marks_durable`,
        // not built: an fsync more an ack below a majority, for a writer's bug)...
        Case {
            name: "mesh/MC_contested_one_copy_crash_durable",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    marks_durable: true,
                    ..Contest::BUILT
                };
                check_safety(&contested_one_crash(c))
            },
        },
        // ...nor a mark dropped from RAM past `MARK_RUNS` (a log of more runs than it: the
        // lowest goes, Known limit in spec/README.md)...
        Case {
            name: "mesh/MC_contested_one_copy_mark_dropped",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                let c = Contest {
                    marks_dropped: true,
                    ..Contest::BUILT
                };
                check_safety(&contested_one_crash(c))
            },
        },
        // ...which an ack at a majority does not need: its first-hand copies are a majority
        // whatever the marks...
        Case {
            name: "mesh/MC_contested_mark_dropped",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                let c = Contest {
                    marks_dropped: true,
                    ..Contest::BUILT
                };
                check_safety(&contested(c, 1, 1))
            },
        },
        // ...unless a disk is lost too: a replica's told mark dropped (a crash before its
        // checkpoint), and the origin's disk lost, two faults (Known limit in spec/README.md).
        Case {
            name: "mesh/MC_contested_mark_dropped_lost_told",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                let c = Contest {
                    marks_dropped: true,
                    lose_after_told: true,
                    ..Contest::BUILT
                };
                check_safety(&contested_lost(c, 1, 1, 1))
            },
        },
        // ...but not as the code kept it before: in `under`, whose entry a peer's frontier
        // confirms whatever bytes the peer holds there (`ack_forgot_on_confirm`): the origin
        // forgets its ack, learns of the other bytes by a resend, and yields to their majority.
        Case {
            name: "mesh/MC_contested_ack_confirmed",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                let c = Contest {
                    ack_forgot_on_confirm: true,
                    ..Contest::BEFORE
                };
                check_safety(&contested_one(c))
            },
        },
        // The Community default (the design notes, step G): one node, one copy, no write
        // caching. The ack follows the fsync (`Commit` makes the batch Synced), so a power cut
        // keeps every acknowledged batch. No disk loss: one copy does not survive it.
        Case {
            name: "mesh/MC_one_copy",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 1,
                    entry_mask: 0b1,
                    num_ids: 2,
                    has_key: true,
                    copies: 1,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 2,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 2,
                    end_need: 1,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        acked_in_copies_domains: true,
                        no_conflicting_acks: true,
                        end_covers_acked: true,
                        index_covers_held: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        // ...and with write caching (`flush_delay_ms > 0`) the ack comes before the fsync: with
        // no replica, the power cut loses it (lostwrites.feature), which a Community node refuses
        // at start (`node::edition`). (No disk loss here: `max_losses: 0`, so the power cut alone
        // loses the ack.)
        Case {
            name: "mesh/MC_one_copy_write_caching",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 1,
                    entry_mask: 0b1,
                    num_ids: 1,
                    has_key: true,
                    copies: 1,
                    num_variants: 1,
                    write_caching: true,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 1,
                    max_losses: 0,
                    max_crashes: 1,
                    end_need: 1,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        // The same bound with the ack after the fsync keeps every acknowledged batch, so the
        // config above fails for the write caching alone.
        Case {
            name: "mesh/MC_one_copy_write_caching_off",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 1,
                    entry_mask: 0b1,
                    num_ids: 1,
                    has_key: true,
                    copies: 1,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 1,
                    max_losses: 0,
                    max_crashes: 1,
                    end_need: 1,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_converge",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_liveness(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 1,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: true,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 1,
                    max_losses: 1,
                    max_crashes: 1,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs::NONE,
                })
            },
        },
        Case {
            name: "mesh/MC_dedup",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 2,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 2,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        dedup_loses_nothing: true,
                        index_covers_held: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_dedup_caching",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("DedupLosesNothing"),
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 2,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: true,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 1,
                    max_losses: 1,
                    max_crashes: 1,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        acked_in_copies_domains: true,
                        dedup_loses_nothing: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_dedup_refused",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("DedupLosesNothing"),
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 2,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 2,
                    end_need: 2,
                    repair_records: true,
                    record_refused: true,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        acked_survive: true,
                        dedup_loses_nothing: true,
                        index_covers_held: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_end4",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("EndCoversAcked"),
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 4,
                    entry_mask: 0b1111,
                    num_ids: 1,
                    has_key: false,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: false,
                    max_sends: 1,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 0,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        end_covers_acked: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_end4_fixed",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 4,
                    entry_mask: 0b1111,
                    num_ids: 1,
                    has_key: false,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: false,
                    max_sends: 1,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 0,
                    end_need: 3,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        end_covers_acked: true,
                        acked_in_copies_domains: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_one_index",
            spec: "MCReplication",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b001,
                    num_ids: 2,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 2,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 0,
                    end_need: 2,
                    repair_records: true,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        one_copy_per_key: true,
                        dedup_loses_nothing: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        Case {
            name: "mesh/MC_repair_unfixed",
            spec: "MCReplication",
            source_file: file!(),
            expect: Some("IndexCoversHeld"),
            nightly: false,
            run: || {
                check_safety(&Replication {
                    nodes: 3,
                    entry_mask: 0b111,
                    num_ids: 2,
                    has_key: true,
                    copies: 2,
                    num_variants: 1,
                    write_caching: false,
                    dedup: true,
                    max_sends: 1,
                    max_faults: 0,
                    max_losses: 0,
                    max_crashes: 1,
                    end_need: 2,
                    repair_records: false,
                    record_refused: false,
                    conflict_stops: true,
                    contest: Contest::OFF,
                    invs: Invs {
                        index_covers_held: true,
                        ..Invs::NONE
                    },
                })
            },
        },
        // --- Delete ---
        Case {
            name: "mesh/MC_delete",
            spec: "Delete",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 0,
                    refuse: true,
                    recheck: true,
                    reapply: true,
                    quorum: true,
                    resettle: true,
                    check_deleted_stays_deleted: true,
                    check_acked_is_deleted: true,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_lostdisk",
            spec: "Delete",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 1,
                    refuse: true,
                    recheck: true,
                    reapply: true,
                    quorum: true,
                    resettle: true,
                    check_deleted_stays_deleted: true,
                    check_acked_is_deleted: false,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_lostdisk_acked",
            spec: "Delete",
            source_file: file!(),
            expect: Some("AckedIsDeleted"),
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 1,
                    refuse: true,
                    recheck: true,
                    reapply: true,
                    quorum: true,
                    resettle: true,
                    check_deleted_stays_deleted: false,
                    check_acked_is_deleted: true,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_noreapply",
            spec: "Delete",
            source_file: file!(),
            expect: Some("DeletedStaysDeleted"),
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 0,
                    refuse: true,
                    recheck: true,
                    reapply: false,
                    quorum: true,
                    resettle: true,
                    check_deleted_stays_deleted: true,
                    check_acked_is_deleted: false,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_norecheck",
            spec: "Delete",
            source_file: file!(),
            expect: Some("DeletedStaysDeleted"),
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 0,
                    refuse: true,
                    recheck: false,
                    reapply: true,
                    quorum: true,
                    resettle: true,
                    check_deleted_stays_deleted: true,
                    check_acked_is_deleted: false,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_norefuse",
            spec: "Delete",
            source_file: file!(),
            expect: Some("DeletedStaysDeleted"),
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 0,
                    refuse: false,
                    recheck: false,
                    reapply: true,
                    quorum: true,
                    resettle: true,
                    check_deleted_stays_deleted: true,
                    check_acked_is_deleted: false,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_noresettle",
            spec: "Delete",
            source_file: file!(),
            expect: Some("DeletedStaysDeleted"),
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 0,
                    refuse: true,
                    recheck: true,
                    reapply: true,
                    quorum: true,
                    resettle: false,
                    check_deleted_stays_deleted: true,
                    check_acked_is_deleted: false,
                })
            },
        },
        Case {
            name: "mesh/MC_delete_onenode",
            spec: "Delete",
            source_file: file!(),
            expect: Some("AckedIsDeleted"),
            nightly: false,
            run: || {
                check_safety(&Delete {
                    max_lost: 0,
                    refuse: true,
                    recheck: true,
                    reapply: true,
                    quorum: false,
                    resettle: true,
                    check_deleted_stays_deleted: false,
                    check_acked_is_deleted: true,
                })
            },
        },
        // --- Inventory ---
        Case {
            name: "mesh/MC_inventory",
            spec: "Inventory",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Inventory {
                    max_ids: 4,
                    max_crashes: 3,
                    rejoin: Rejoin::All,
                    moves: false,
                    reset: Reset::All,
                    check_covered: true,
                    check_in_log: true,
                })
            },
        },
        Case {
            name: "mesh/MC_inventory_lastboot",
            spec: "Inventory",
            source_file: file!(),
            expect: Some("Covered"),
            nightly: false,
            run: || {
                check_safety(&Inventory {
                    max_ids: 3,
                    max_crashes: 2,
                    rejoin: Rejoin::Last,
                    moves: false,
                    reset: Reset::All,
                    check_covered: true,
                    check_in_log: true,
                })
            },
        },
        Case {
            name: "mesh/MC_inventory_lists",
            spec: "Inventory",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&Inventory {
                    max_ids: 3,
                    max_crashes: 2,
                    rejoin: Rejoin::All,
                    moves: true,
                    reset: Reset::All,
                    check_covered: true,
                    check_in_log: true,
                })
            },
        },
        Case {
            name: "mesh/MC_inventory_lists_listed",
            spec: "Inventory",
            source_file: file!(),
            expect: Some("Covered"),
            nightly: false,
            run: || {
                check_safety(&Inventory {
                    max_ids: 2,
                    max_crashes: 1,
                    rejoin: Rejoin::All,
                    moves: true,
                    reset: Reset::Listed,
                    check_covered: true,
                    check_in_log: true,
                })
            },
        },
        Case {
            name: "mesh/MC_inventory_norejoin",
            spec: "Inventory",
            source_file: file!(),
            expect: Some("Covered"),
            nightly: false,
            run: || {
                check_safety(&Inventory {
                    max_ids: 4,
                    max_crashes: 1,
                    rejoin: Rejoin::None,
                    moves: false,
                    reset: Reset::All,
                    check_covered: true,
                    check_in_log: false,
                })
            },
        },
        Case {
            name: "mesh/Nightly_inventory_lists",
            spec: "Inventory",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&Inventory {
                    max_ids: 4,
                    max_crashes: 3,
                    rejoin: Rejoin::All,
                    moves: true,
                    reset: Reset::All,
                    check_covered: true,
                    check_in_log: true,
                })
            },
        },
        // --- UnderReplicated ---
        Case {
            name: "mesh/MC_under",
            spec: "UnderReplicated",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&UnderReplicated {
                    batches: 3,
                    early: true,
                })
            },
        },
        Case {
            name: "mesh/MC_under_late",
            spec: "UnderReplicated",
            source_file: file!(),
            expect: Some("NoStuck"),
            nightly: false,
            run: || {
                check_safety(&UnderReplicated {
                    batches: 2,
                    early: false,
                })
            },
        },
        Case {
            name: "mesh/Nightly_under",
            spec: "UnderReplicated",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&UnderReplicated {
                    batches: 4,
                    early: true,
                })
            },
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Why (the diff's mutants: `expired_unknown` dropped from `Contest::BUILT`, the `Expire`
    /// fault's refusal inverted, both caught by no test): the model's mutants are caught only
    /// where its configs run (as `owned::tests`). The two expired configs, a fraction of a second
    /// in release, hold and fail as each says.
    #[test]
    fn the_expired_configs_hold_and_fail_as_each_says() {
        let expired = |c: &&Case| c.name.starts_with("mesh/MC_contested_expired");
        let cases: Vec<Case> = cases().into_iter().filter(|c| expired(&c)).collect();
        assert_eq!(cases.len(), 2);
        for c in &cases {
            assert_eq!((c.run)().violated, c.expect, "{}", c.name);
        }
    }
}

#[cfg(test)]
mod trace {
    use super::*;
    use crate::checker::{Model, find_trace};

    /// A trace `find_trace` gives starts at the initial state, takes one step of the model at
    /// a time, and ends at the state the check fails at, for the reason it fails
    /// (mesh/MC_contested_ack_confirmed: the code before the ack mark outlived `confirm`).
    #[test]
    fn a_trace_leads_step_by_step_to_the_violation() {
        let m = contested_one(Contest {
            ack_forgot_on_confirm: true,
            ..Contest::BEFORE
        });
        let (inv, path) = find_trace(&m).expect("a violation");
        assert_eq!(inv, "AckedSurvive");
        assert_eq!(path.first(), m.init().first());
        for w in path.windows(2) {
            let mut next = vec![];
            m.next(&w[0], &mut next);
            assert!(next.contains(&w[1]), "a step the model does not take");
        }
        assert_eq!(m.check_inv(path.last().unwrap(), true), Err("AckedSurvive"));
        assert!(
            path[..path.len() - 1]
                .iter()
                .all(|s| m.check_inv(s, true).is_ok())
        );
        assert!(find_trace(&contested_one(Contest::BUILT)).is_none());
    }
}
