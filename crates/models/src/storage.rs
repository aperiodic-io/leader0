//! `SegmentLog`, `SegmentRoll` and `FullRoll`:
//! active-segment group commit / recovery scan, segment roll crash recovery, and the roll of a
//! log whose manifest is full.

use crate::checker::{Case, Model, check_safety};

// ---------------------------------------------------------------------------
// SegmentLog
// ---------------------------------------------------------------------------

const MAX_N: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Slot {
    Zero,
    Stale,
    Torn,
    Rec { lsn: u8, gs: u8, id: u8 },
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct LogState {
    disk: [Slot; MAX_N],
    mem: [Slot; MAX_N],
    hist: [u8; MAX_N],
    acked: u32,
    last: u32,
    newest: u32,
    forgiven: u32,
    dirty: u8,
    end: u8,
    synced: u8,
    next_id: u8,
    up: bool,
    failed: bool,
    damaged: bool,
    crashes: u8,
    flush_to: i8,
    fatal: bool,
    sync_fails: u8,
    /// Slots whose writeback failed and whose page the kernel kept, its new bytes marked clean
    /// (ext4 and XFS): in the page cache, not on disk, and no later fsync writes them.
    stale: u8,
    /// This run writes with write caching (`flush_delay_ms > 0`): the config it started with.
    wc: bool,
    /// Where this run's caching began, as the manifest keeps it (`Caching::from`): every slot
    /// before it was synced at the open. `NONE`: this run fsyncs every group.
    cached_from: u8,
    /// The groups acknowledged on an fsync (without write caching): `FailClosed` owes these.
    fsynced: u32,
}

/// No caching in the run (`cached_from`).
const NONE: u8 = u8::MAX;

struct SegmentLog {
    n: u8,
    max_group: u8,
    write_caching: bool,
    flush_slots: u8,
    bound: u8,
    fixed: bool,
    media_faults: bool,
    max_crashes: u8,
    sync_faults: bool,
    fsync_fatal: bool,
    check_acked_survive: bool,
    check_no_false_alarm: bool,
    check_fail_closed: bool,
    /// Kill: the process dies and the page cache keeps its dirty slots (not yet on disk), which
    /// the next open reads; a later Crash (power loss) can still lose them.
    kills: bool,
    /// Rule: Recover (`Log::open`) fsyncs the active segment, so what it read is on disk before
    /// the log counts it as synced. Off, it syncs only when it zeroes a torn tail (the code
    /// before the Jepsen run of 2026-12-11), and `SyncedOnDisk` fails.
    sync_on_open: bool,
    /// A failed fsync leaves the pages it did not write in the page cache with their new bytes,
    /// marked clean, as ext4 and XFS do (Rebello et al., ATC'20, §4; PostgreSQL's fsyncgate):
    /// a process killed after it (`Error::Fatal`, exit 70) and restarted reads them, and its
    /// fsync writes nothing of them. Off: the cache is lost with the failure (btrfs reverts
    /// them), the model before this switch.
    stale_on_fail: bool,
    /// Rule: Recover (`Log::open`, `drop_cached`) fsyncs the active segment and then drops its
    /// clean pages from the page cache (`POSIX_FADV_DONTNEED`) before it reads it, so it reads
    /// what is on disk, never a page a failed fsync left behind. Off: it reads the cache, and
    /// with `stale_on_fail` `SyncedOnDisk` fails.
    drop_cache_on_open: bool,
    /// A restart may turn write caching on or off (the operator edits `flush_delay_ms`):
    /// `write_caching` is then only the first run's.
    mode_change: bool,
    /// Rule: Recover decides a lost tail by how the segment was written, as the manifest keeps
    /// it (`Manifest::caching`: caching from an offset on, with its bound), not by the config
    /// it starts with. Off: by the new run's config (the code before it), and a run that fsynced
    /// every group, damaged and restarted with caching, loses acknowledged groups silently
    /// (`FailClosed`); a power loss under caching restarted without it refuses to start
    /// (`NoFalseAlarm`).
    persist_mode: bool,
}

impl SegmentLog {
    /// Kills and power losses under fsync, with the rule.
    const KILL: SegmentLog = SegmentLog {
        n: 4,
        max_group: 2,
        write_caching: false,
        flush_slots: 1,
        bound: 3,
        fixed: true,
        media_faults: false,
        max_crashes: 2,
        sync_faults: false,
        fsync_fatal: true,
        check_acked_survive: true,
        check_no_false_alarm: true,
        check_fail_closed: true,
        kills: true,
        sync_on_open: true,
        stale_on_fail: false,
        drop_cache_on_open: true,
        mode_change: false,
        persist_mode: true,
    };

    fn written_at(c: Slot) -> bool {
        matches!(c, Slot::Rec { .. } | Slot::Torn)
    }
}

impl Model for SegmentLog {
    type State = LogState;

    fn init(&self) -> Vec<LogState> {
        let count = 1usize << self.n;
        let mut out = Vec::with_capacity(count);
        for mask in 0..count {
            let mut disk = [Slot::Zero; MAX_N];
            for (i, slot) in disk.iter_mut().enumerate().take(self.n as usize) {
                if (mask & (1 << i)) != 0 {
                    *slot = Slot::Stale;
                }
            }
            out.push(LogState {
                disk,
                mem: disk,
                hist: [0; MAX_N],
                acked: 0,
                last: 0,
                newest: 0,
                forgiven: 0,
                dirty: 0,
                end: 0,
                synced: 0,
                next_id: 1,
                up: true,
                failed: false,
                damaged: false,
                crashes: 0,
                flush_to: -1,
                fatal: false,
                sync_fails: 0,
                stale: 0,
                wc: self.write_caching,
                cached_from: if self.persist_mode && self.write_caching {
                    0
                } else {
                    NONE
                },
                fsynced: 0,
            });
        }
        out
    }

    fn next(&self, s: &LogState, out: &mut Vec<LogState>) {
        // Write(n) for n in 1..=MaxGroup
        if s.up && !s.fatal {
            let can_write = if s.wc {
                s.end - s.synced < 2 * self.flush_slots
            } else {
                s.synced == s.end
            };
            if can_write {
                for n in 1..=self.max_group {
                    if s.end + n <= self.n {
                        let mut ns = *s;
                        let mut group_mask = 0u32;
                        for offset in 0..n {
                            let i = s.end + offset;
                            let id = s.next_id + offset;
                            ns.mem[i as usize] = Slot::Rec {
                                lsn: i,
                                gs: s.end,
                                id,
                            };
                            ns.hist[i as usize] = id;
                            ns.dirty |= 1u8 << i;
                            group_mask |= 1u32 << id;
                        }
                        ns.last = group_mask;
                        if s.wc {
                            ns.acked |= group_mask;
                            ns.newest = group_mask;
                        }
                        ns.end = s.end + n;
                        ns.next_id = s.next_id + n;
                        out.push(ns);
                    }
                }
            }
        }

        // Sync
        if s.up && !s.fatal && s.synced < s.end {
            let mut ns = *s;
            for i in 0..self.n {
                if (s.dirty & (1u8 << i)) != 0 {
                    ns.disk[i as usize] = s.mem[i as usize];
                }
            }
            ns.dirty = 0;
            ns.synced = s.end;
            if !s.wc {
                ns.acked |= s.last;
                ns.fsynced |= s.last;
                ns.newest = s.last;
            }
            out.push(ns);
        }

        // BeginFlush
        if s.up && !s.fatal && s.wc && s.flush_to == -1 && s.synced < s.end {
            let mut ns = *s;
            ns.flush_to = s.end as i8;
            out.push(ns);
        }

        // EndFlush
        if s.up && !s.fatal && s.flush_to >= 0 {
            let ft = s.flush_to as u8;
            let mut ns = *s;
            for i in 0..ft {
                if (s.dirty & (1u8 << i)) != 0 {
                    ns.disk[i as usize] = s.mem[i as usize];
                    ns.dirty &= !(1u8 << i);
                }
            }
            if ft > s.synced {
                ns.synced = ft;
            }
            ns.flush_to = -1;
            out.push(ns);
        }

        // SyncFail
        if self.sync_faults && s.up && !s.fatal && s.sync_fails < 1 && s.dirty != 0 {
            let mut dirty_slots = [0u8; MAX_N];
            let mut k = 0usize;
            for i in 0..self.n {
                if (s.dirty & (1u8 << i)) != 0 {
                    dirty_slots[k] = i;
                    k += 1;
                }
            }
            let subsets = 1usize << k;
            for mask in 0..subsets {
                let mut ns = *s;
                for (j, &slot) in dirty_slots.iter().enumerate().take(k) {
                    if (mask & (1 << j)) != 0 {
                        ns.disk[slot as usize] = s.mem[slot as usize];
                    } else if self.stale_on_fail {
                        ns.stale |= 1u8 << slot;
                    }
                }
                ns.dirty = 0;
                ns.fatal = self.fsync_fatal;
                ns.sync_fails = s.sync_fails + 1;
                ns.flush_to = -1;
                out.push(ns);
            }
        }

        // Writeback(i) and Damage(i)
        for i in 0..self.n {
            let bit = 1u8 << i;
            if s.up && (s.dirty & bit) != 0 {
                let mut ns = *s;
                ns.disk[i as usize] = s.mem[i as usize];
                ns.dirty &= !bit;
                out.push(ns);
            }
            if self.media_faults
                && !s.damaged
                && matches!(s.disk[i as usize], Slot::Rec { .. })
                && (s.dirty & bit) == 0
                && (s.stale & bit) == 0
            {
                let mut ns = *s;
                ns.disk[i as usize] = Slot::Torn;
                ns.mem[i as usize] = Slot::Torn;
                ns.damaged = true;
                out.push(ns);
            }
        }

        // Crash
        if s.up && s.crashes < self.max_crashes {
            let mut dirty_slots = [0u8; MAX_N];
            let mut k = 0usize;
            for i in 0..self.n {
                if (s.dirty & (1u8 << i)) != 0 {
                    dirty_slots[k] = i;
                    k += 1;
                }
            }
            let total = 3usize.pow(k as u32);
            for mut code in 0..total {
                let mut ns = *s;
                for &slot in dirty_slots.iter().take(k) {
                    match code % 3 {
                        0 => {}                                             // old
                        1 => ns.disk[slot as usize] = s.mem[slot as usize], // new
                        _ => ns.disk[slot as usize] = Slot::Torn,           // torn
                    }
                    code /= 3;
                }
                ns.dirty = 0;
                ns.stale = 0;
                ns.up = false;
                ns.crashes = s.crashes + 1;
                ns.flush_to = -1;
                out.push(ns);
            }
        }

        // Kill: the process only; the dirty slots stay in the page cache
        if self.kills && s.up && s.crashes < self.max_crashes {
            let mut ns = *s;
            ns.up = false;
            ns.crashes = s.crashes + 1;
            ns.flush_to = -1;
            out.push(ns);
        }

        // Recover (`Log::open`): it reads the page cache, the dirty slots' bytes where a kill
        // left them, and the stale ones' unless it dropped them first
        if !s.up && !s.failed {
            let stale = if self.drop_cache_on_open { 0 } else { s.stale };
            let mut view = s.disk;
            for i in 0..self.n {
                if ((s.dirty | stale) & (1u8 << i)) != 0 {
                    view[i as usize] = s.mem[i as usize];
                }
            }
            let mut x = 0u8;
            let mut g = 0u8;
            while x < self.n {
                if let Slot::Rec { lsn, gs, .. } = view[x as usize]
                    && lsn == x
                    && (gs == x || gs == g)
                {
                    g = gs;
                    x += 1;
                    continue;
                }
                break;
            }

            let mut has_later = false;
            let mut furthest = x;
            let mut min_torn_own: Option<u8> = None;
            for i in (x + 1)..self.n {
                if let Slot::Rec { gs, .. } = view[i as usize] {
                    if gs > x {
                        has_later = true;
                        if i > furthest {
                            furthest = i;
                        }
                    } else {
                        min_torn_own = Some(match min_torn_own {
                            Some(m) => m.min(gs),
                            None => gs,
                        });
                    }
                }
            }

            // the next run's mode: the one before, or either if the operator may change it
            let modes: &[bool] = match (self.mode_change, s.wc) {
                (true, _) => &[false, true],
                (false, wc) => {
                    if wc {
                        &[true]
                    } else {
                        &[false]
                    }
                }
            };
            for &wc in modes {
                let mut view = view;
                // a lost tail is the unsynced writes of a run with caching: by the manifest, those
                // past where the caching began; by the config, whatever the new run's is
                let cached = if self.persist_mode {
                    s.cached_from != NONE && x >= s.cached_from
                } else {
                    wc
                };
                let in_bound = self.fixed && cached && (furthest < x + self.bound);
                let mut ns = *s;
                ns.wc = wc;
                if has_later && !in_bound {
                    ns.failed = true;
                } else {
                    let new_end = min_torn_own.unwrap_or(x);
                    let mut zeroed = 0u8;
                    for i in new_end..self.n {
                        if Self::written_at(view[i as usize]) {
                            view[i as usize] = Slot::Zero;
                            zeroed |= 1u8 << i;
                        }
                    }
                    // (the zeros' `sync_data` syncs the whole file, the kept tail too: every page
                    // but a stale one, which is clean)
                    if self.sync_on_open || zeroed != 0 {
                        for i in 0..self.n {
                            if (stale & !zeroed & (1u8 << i)) == 0 {
                                ns.disk[i as usize] = view[i as usize];
                            }
                        }
                        ns.dirty = 0;
                    }
                    ns.mem = view;
                    // (dropped; or, without the rule, kept in the cache and counted as
                    // synced, which `SyncedOnDisk` finds in this very state: no later step
                    // need track them)
                    ns.stale = 0;
                    ns.end = new_end;
                    ns.synced = new_end;
                    ns.cached_from = if self.persist_mode && wc {
                        new_end
                    } else {
                        NONE
                    };
                    ns.up = true;
                    ns.forgiven = s.forgiven | s.newest;
                }
                ns.fatal = false;
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &LogState, _has_next: bool) -> Result<(), &'static str> {
        // TypeOK
        let slot_mask = (1u8 << self.n) - 1;
        if s.end > self.n || s.synced > s.end || (s.dirty & !slot_mask) != 0 {
            return Err("TypeOK");
        }

        // Prefix
        if s.up {
            for i in 0..s.end {
                let ok = matches!(s.mem[i as usize], Slot::Rec { id, .. } if id == s.hist[i as usize])
                    || (s.damaged && s.mem[i as usize] == Slot::Torn);
                if !ok {
                    return Err("Prefix");
                }
            }
        }

        // SyncedOnDisk: what the log counts as synced (a checkpoint, a replica's ack rest on
        // it) is on disk, not only in the page cache. Checked where kills are (a retried fsync
        // breaks it too: MC_sync_retry keeps that as its AckedSurvive)
        if self.kills
            && s.up
            && !s.damaged
            && (0..s.synced).any(|i| s.disk[i as usize] != s.mem[i as usize])
        {
            return Err("SyncedOnDisk");
        }

        // AckedSurvive
        if self.check_acked_survive && s.up && !self.write_caching && !s.damaged {
            let mut live = 0u32;
            for i in 0..s.end {
                if let Slot::Rec { id, .. } = s.mem[i as usize] {
                    live |= 1u32 << id;
                }
            }
            if (s.acked & !live) != 0 {
                return Err("AckedSurvive");
            }
        }

        // NoFalseAlarm
        if self.check_no_false_alarm && !s.damaged && s.failed {
            return Err("NoFalseAlarm");
        }

        // FailClosed
        if self.check_fail_closed && s.up {
            let mut kept = 0u32;
            for i in 0..s.end {
                if matches!(s.mem[i as usize], Slot::Rec { .. } | Slot::Torn) {
                    kept |= 1u32 << s.hist[i as usize];
                }
            }
            // (a group acknowledged under write caching rests on the replicas until its fsync:
            // a lost tail may take it)
            let required = s.fsynced & !(s.newest | s.forgiven);
            if (required & !kept) != 0 {
                return Err("FailClosed");
            }
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SegmentRoll
// ---------------------------------------------------------------------------

const DIR_SPARE: u8 = 1 << 0;
const DIR_SEG1: u8 = 1 << 1;
const DIR_SEG2: u8 = 1 << 2;
const DIR_IDX1: u8 = 1 << 3;
const DIR_IDXTMP: u8 = 1 << 4;

const ACK_R1: u8 = 1 << 0;
const ACK_R2: u8 = 1 << 1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum ManifestSlot {
    Bad,
    M0,
    M1,
    M2,
}

impl ManifestSlot {
    fn seq(self) -> u8 {
        match self {
            Self::Bad => 0,
            Self::M0 => 3,
            Self::M1 => 4,
            Self::M2 => 5,
        }
    }

    fn valid(self) -> bool {
        self.seq() > 0
    }

    fn has_seg2(self) -> bool {
        matches!(self, Self::M2)
    }

    fn next_id(self) -> u8 {
        match self {
            Self::Bad => 0,
            Self::M0 | Self::M1 => 2,
            Self::M2 => 3,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Outcome {
    Fail,
    Adopt,
    Ok,
}

/// The sealed segment's index file `seg-1.idx` as its bytes are (what the name, once durable,
/// shows an open).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Idx {
    Absent,
    /// Torn or damaged: fewer entries than the segment holds, or a bad checksum.
    Partial,
    Full,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct RollState {
    /// The roll (`Log::roll`): 1=rename, 2=dirsync, 3=header, 4=manifest, 5=switch, 6=returned.
    pc: u8,
    /// The sealer (`seal` → `write_index`, on its own thread once the roll returned): 0=not
    /// started, 1=idxtmp (its chunks, each synced and paced: still only the tmp file), 2=idxsync, 3=idxrename, 4=idxdirsync, 5 and 6 publish to readers
    /// (`Seg::disk` set, then `Seg::entries` emptied), 7=done, 8=failed.
    sp: u8,
    dir_mem: u8,
    dir_disk: u8,
    hdr2_disk: bool,
    slots: [ManifestSlot; 2],
    recs2: u8,
    acked: u8,
    /// The tmp file's bytes are synced (`write_index`'s `sync_all`).
    tmp_full: bool,
    /// What the file at the index's name holds.
    idx: Idx,
    /// A media fault damaged the index file once.
    idx_damaged: bool,
    /// What readers find of segment 1: its index published (`disk`), its entries in RAM.
    disk: bool,
    ram: bool,
    /// A reader of R1 (`Seg::index`): 0 idle, 1 between its look at `disk` and its read, with
    /// what it saw.
    rd: u8,
    rd_disk: bool,
    /// A read found nothing of R1.
    missed: bool,
    /// The index write failed (`Log::seal_failed`), and an append was acked after it.
    seal_failed: bool,
    acked_after_fail: bool,
    /// Retention dropped segment 1 (`Log::drop_until`): its index file removed, R1 no longer
    /// owed.
    dropped1: bool,
    up: bool,
    failed: bool,
    crashes: u8,
}

/// Since an earlier change the index steps run after the roll has returned, on the log's sealer thread,
/// while appends go on into the new segment and readers read segment 1. The next roll waits
/// for it too (at most one index write is out): that is the code's
/// `model::appends_commit_while_the_sealed_segment_s_index_write_is_held`, not modelled here
/// (spec/README.md, Not verified).
struct SegmentRoll {
    dir_sync: bool,
    /// `Log::open` checks an index before using it (`decode_index`: checksum, header, entries
    /// to the manifest's end) and rebuilds one that fails from the segment (`scan`). Off: an
    /// open trusts whatever index file it finds, and a missing one as empty.
    validate_index: bool,
    /// A sealed segment whose index is not published yet is read from its entries in RAM
    /// (`Seg::index`, `Reader::by_key`). Off: only from its index.
    read_from_ram: bool,
    /// `seal` publishes the index before it empties the entries. Off: the other way round.
    disk_first: bool,
    /// A reader holds `Seg::entries`' lock from its look at `disk` to its read (and `seal`
    /// empties them under the write lock). Off: no lock between the two.
    reader_locks: bool,
    /// A write after a failed index write is refused (`Log::refuse_if_failed`).
    fence: bool,
    /// `drop_until` waits for the index write that is out (`Log::join_sealer`).
    drop_waits: bool,
}

impl SegmentRoll {
    const FIXED: SegmentRoll = SegmentRoll {
        dir_sync: true,
        validate_index: true,
        read_from_ram: true,
        disk_first: true,
        reader_locks: true,
        fence: true,
        drop_waits: true,
    };

    fn best(s: &RollState) -> ManifestSlot {
        if s.slots[0].valid() && (!s.slots[1].valid() || s.slots[0].seq() >= s.slots[1].seq()) {
            s.slots[0]
        } else {
            s.slots[1]
        }
    }

    fn outcome(s: &RollState) -> Outcome {
        let m = Self::best(s);
        let seg1_ok = (s.dir_disk & DIR_SEG1) != 0;
        let seg2_ok = (s.dir_disk & DIR_SEG2) != 0 && s.hdr2_disk;
        let listed_ok = match m {
            ManifestSlot::Bad => true,
            ManifestSlot::M0 | ManifestSlot::M1 => seg1_ok,
            ManifestSlot::M2 => seg1_ok && seg2_ok,
        };
        let succ = m.next_id() == 2 && (s.dir_disk & DIR_SEG2) != 0;
        if !(s.slots[0].valid() || s.slots[1].valid()) || !listed_ok {
            Outcome::Fail
        } else if succ && s.hdr2_disk {
            Outcome::Adopt
        } else {
            Outcome::Ok
        }
    }

    /// The index an open finds for segment 1.
    fn idx_on_disk(s: &RollState) -> Idx {
        if (s.dir_disk & DIR_IDX1) != 0 {
            s.idx
        } else {
            Idx::Absent
        }
    }

    fn recovered(&self, s: &RollState) -> u8 {
        // segment 1 is sealed (and read through an index) once the manifest says so; while it
        // is the active segment the open scans it
        let sealed1 = Self::best(s).has_seg2() || Self::outcome(s) == Outcome::Adopt;
        let mut rec = 0;
        if !sealed1 || self.validate_index || Self::idx_on_disk(s) == Idx::Full {
            rec |= ACK_R1;
        }
        if s.recs2 > 0 && sealed1 {
            rec |= ACK_R2;
        }
        rec
    }
}

impl Model for SegmentRoll {
    type State = RollState;

    fn init(&self) -> Vec<RollState> {
        let dir = DIR_SPARE | DIR_SEG1;
        vec![RollState {
            pc: 1,
            sp: 0,
            dir_mem: dir,
            dir_disk: dir,
            hdr2_disk: false,
            slots: [ManifestSlot::M1, ManifestSlot::M0],
            recs2: 0,
            acked: ACK_R1,
            tmp_full: false,
            idx: Idx::Absent,
            idx_damaged: false,
            disk: false,
            ram: true,
            rd: 0,
            rd_disk: false,
            missed: false,
            seal_failed: false,
            acked_after_fail: false,
            dropped1: false,
            up: true,
            failed: false,
            crashes: 0,
        }]
    }

    fn next(&self, s: &RollState, out: &mut Vec<RollState>) {
        if s.up && s.pc < 6 {
            let mut ns = *s;
            ns.pc = s.pc + 1;
            match s.pc {
                1 => ns.dir_mem = (s.dir_mem & !DIR_SPARE) | DIR_SEG2,
                2 if self.dir_sync => ns.dir_disk = s.dir_mem,
                3 => ns.hdr2_disk = true,
                // slot (M2.seq % 2) + 1 = 2 (index 1)
                4 => ns.slots[1] = ManifestSlot::M2,
                // the switch hands segment 1 to the sealer
                5 => ns.sp = 1,
                _ => {}
            }
            out.push(ns);
        }

        // The sealer
        if s.up && (1..7).contains(&s.sp) {
            let mut ns = *s;
            ns.sp = s.sp + 1;
            // the publish steps: emptying the entries waits for a reader that holds their lock
            let clears = (s.sp == 6) == self.disk_first;
            let blocked = (s.sp == 5 || s.sp == 6) && clears && self.reader_locks && s.rd == 1;
            match s.sp {
                1 => ns.dir_mem = s.dir_mem | DIR_IDXTMP,
                2 => ns.tmp_full = true,
                3 => {
                    ns.dir_mem = (s.dir_mem & !DIR_IDXTMP) | DIR_IDX1;
                    ns.idx = if s.tmp_full { Idx::Full } else { Idx::Partial };
                }
                4 => ns.dir_disk = s.dir_mem,
                _ if clears => ns.ram = false,
                _ => ns.disk = true,
            }
            if !blocked {
                out.push(ns);
            }
            if s.sp == 2 {
                // the index's fsync fails
                let mut f = *s;
                f.sp = 8;
                f.seal_failed = true;
                out.push(f);
            }
        }

        // A reader of R1 (`Seg::index`): looks at `disk`, then reads the index or the entries
        if s.up && s.rd == 0 && !s.dropped1 {
            let mut ns = *s;
            ns.rd = 1;
            ns.rd_disk = s.disk;
            out.push(ns);
        }
        if s.up && s.rd == 1 {
            let mut ns = *s;
            ns.rd = 0;
            let found = if s.rd_disk {
                true // published only once written and synced
            } else {
                self.read_from_ram && s.ram
            };
            ns.missed = s.missed || !found;
            out.push(ns);
        }

        // Append2: into the new segment once the roll has returned, the index written or not
        if s.up && s.pc == 6 && s.recs2 == 0 && !(self.fence && s.seal_failed) {
            let mut ns = *s;
            ns.recs2 = 1;
            ns.acked = s.acked | ACK_R2;
            ns.acked_after_fail = s.seal_failed;
            out.push(ns);
        }

        // Retention drops segment 1 (refused once the log is fenced)
        if s.up
            && s.pc == 6
            && !s.dropped1
            && !(self.fence && s.seal_failed)
            && (!self.drop_waits || s.sp >= 7)
        {
            let mut ns = *s;
            ns.dropped1 = true;
            ns.dir_mem = s.dir_mem & !DIR_IDX1;
            ns.acked = s.acked & !ACK_R1;
            out.push(ns);
        }

        // A media fault: the index file is damaged (an open must not trust it)
        if s.idx == Idx::Full && !s.idx_damaged {
            let mut ns = *s;
            ns.idx = Idx::Partial;
            ns.idx_damaged = true;
            out.push(ns);
        }

        // Crash
        if s.up && s.crashes < 1 {
            let mut ns = *s;
            ns.up = false;
            ns.crashes = s.crashes + 1;
            out.push(ns);
            if s.pc == 4 {
                let mut torn = ns;
                torn.slots[1] = ManifestSlot::Bad;
                out.push(torn);
            }
        }

        // Recover
        if !s.up && !s.failed {
            let mut ns = *s;
            ns.failed = Self::outcome(s) == Outcome::Fail;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &RollState, _has_next: bool) -> Result<(), &'static str> {
        if s.failed {
            return Err("OpensAfterAnyCrash");
        }
        if s.missed {
            return Err("ReadsFindAcked");
        }
        if s.acked_after_fail {
            return Err("FencedAfterIndexFailure");
        }
        if s.dropped1 && s.sp == 7 && (s.dir_mem & DIR_IDX1) != 0 {
            return Err("NoStrayIndex");
        }
        if !s.up && !s.failed && Self::outcome(s) != Outcome::Fail {
            let rec = self.recovered(s);
            if (s.acked & !rec) != 0 {
                return Err("AckedSurvive");
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// FullRoll
// ---------------------------------------------------------------------------

/// The file under the successor segment's name.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Succ {
    Absent,
    /// A spare renamed there, its header not written.
    Bare,
    /// Its header names the LSN the log ended at when it was written.
    Headed(u8),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct FullState {
    /// 0 idle, a roll (`Log::roll`): 1 renamed, 2 dirsync'd, 3 headed; the open's removal of a
    /// successor there is no room for: 4 unlinked, not synced.
    pc: u8,
    up: bool,
    /// The log refuses every write until a restart (`Log::failed`).
    fenced: bool,
    /// Segments the manifest has room for (the older ones it lists only take room).
    room: u8,
    /// The successor's name in the page cache and on disk.
    mem: Succ,
    disk: Succ,
    /// The manifest lists the successor: it is the active segment.
    listed: bool,
    /// Records of the active segment there was at first, each a group synced, and of the
    /// successor: all acknowledged.
    recs1: u8,
    recs2: u8,
    /// An open refused the log.
    refused: bool,
    crashes: u8,
}

/// A roll, and the open after it, of a log whose manifest has no room for one more segment
/// (`MF_SLOT`): the log refuses the append and goes on, opens after any crash, and rolls once
/// retention has dropped a segment. The active segment has room for smaller groups than the one
/// refused. It starts as such a log, up, or down as the release before `check_room` left it:
/// the successor durable and unlisted. `SegmentRoll` has the steps within a roll that fits.
struct FullRoll {
    /// `Log::roll` asks whether the manifest has room (`Manifest::fits`) before it renames the
    /// spare. Off: it finds out as it writes the manifest, a failed roll, which fences the log.
    check_room: bool,
    /// `Log::open` takes away an empty successor the manifest has no room for. Off: it adopts
    /// it, and fails as it writes the manifest.
    shed: bool,
    /// Taken away rather than left where it is: an append then moves the log's end off the
    /// LSN its header names, and an open refuses a successor that does not continue the log.
    remove: bool,
    /// The removal is durable (the directory synced) before the log takes an append.
    sync_removal: bool,
}

impl FullRoll {
    const FIXED: FullRoll = FullRoll {
        check_room: true,
        shed: true,
        remove: true,
        sync_removal: true,
    };

    fn end(s: &FullState) -> u8 {
        s.recs1 + s.recs2
    }

    /// `Log::open`, as a crash left the disk.
    fn open(&self, s: &FullState) -> FullState {
        let mut ns = *s;
        (ns.up, ns.fenced, ns.pc) = (true, false, 0);
        if s.listed {
            return ns;
        }
        match s.disk {
            Succ::Absent => {}
            // a roll that crashed before its header: back to the pool, durably
            Succ::Bare => (ns.mem, ns.disk) = (Succ::Absent, Succ::Absent),
            Succ::Headed(base) if base != Self::end(s) => ns.refused = true,
            Succ::Headed(_) if s.room > 0 => (ns.listed, ns.room) = (true, s.room - 1),
            Succ::Headed(_) if !self.shed => ns.refused = true,
            Succ::Headed(_) if !self.remove => {}
            Succ::Headed(_) => {
                ns.mem = Succ::Absent;
                ns.pc = if self.sync_removal { 4 } else { 0 };
            }
        }
        ns
    }
}

impl Model for FullRoll {
    type State = FullState;

    fn init(&self) -> Vec<FullState> {
        let up = FullState {
            pc: 0,
            up: true,
            fenced: false,
            room: 0,
            mem: Succ::Absent,
            disk: Succ::Absent,
            listed: false,
            recs1: 1,
            recs2: 0,
            refused: false,
            crashes: 0,
        };
        let stuck = FullState {
            up: false,
            mem: Succ::Headed(1),
            disk: Succ::Headed(1),
            ..up
        };
        vec![up, stuck]
    }

    fn next(&self, s: &FullState, out: &mut Vec<FullState>) {
        if s.refused {
            return;
        }
        if !s.up {
            out.push(self.open(s));
            return;
        }
        let mut step = |f: &dyn Fn(&mut FullState)| {
            let mut ns = *s;
            f(&mut ns);
            out.push(ns);
        };
        if !s.fenced {
            match s.pc {
                0 => {
                    // Append, into the active segment
                    if !s.listed && s.recs1 < 3 {
                        step(&|n| n.recs1 += 1);
                    }
                    if s.listed && s.recs2 < 2 {
                        step(&|n| n.recs2 += 1);
                    }
                    // Roll (one: the successor's own is the same steps again)
                    if !s.listed && (s.room > 0 || !self.check_room) {
                        step(&|n| (n.pc, n.mem) = (1, Succ::Bare));
                    }
                    // Retention drops the oldest segment (`Log::drop_until`)
                    if s.room == 0 {
                        step(&|n| n.room = 1);
                    }
                }
                1 => step(&|n| (n.pc, n.disk) = (2, n.mem)),
                2 => step(&|n| {
                    n.mem = Succ::Headed(Self::end(n));
                    (n.pc, n.disk) = (3, n.mem);
                }),
                3 if s.room > 0 => step(&|n| (n.pc, n.listed, n.room) = (0, true, n.room - 1)),
                3 => step(&|n| n.fenced = true),
                _ => step(&|n| (n.pc, n.disk) = (0, n.mem)),
            }
        }
        // Crash: the names not synced are on disk or not
        if s.crashes < 3 {
            for disk in [s.disk, s.mem] {
                step(&|n| {
                    (n.up, n.disk, n.mem) = (false, disk, disk);
                    n.crashes += 1;
                });
            }
        }
    }

    fn check_inv(&self, s: &FullState, _has_next: bool) -> Result<(), &'static str> {
        if s.refused {
            return Err("OpensAfterAnyCrash");
        }
        if s.fenced {
            return Err("FullIsNotFenced");
        }
        // (a manifest never lists a segment that is not there)
        if s.listed && !matches!(s.disk, Succ::Headed(_)) {
            return Err("ListedIsDurable");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Registered cases (one a config of the retired TLA+ specs)
// ---------------------------------------------------------------------------

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "storage/MC_caching",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 6,
                    max_group: 2,
                    write_caching: true,
                    flush_slots: 2,
                    bound: 6,
                    fixed: true,
                    media_faults: false,
                    max_crashes: 1,
                    sync_faults: true,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: true,
                    check_fail_closed: false,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: false,
                    persist_mode: true,
                })
            },
        },
        Case {
            name: "storage/MC_caching_onebound",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("NoFalseAlarm"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 6,
                    max_group: 2,
                    write_caching: true,
                    flush_slots: 2,
                    bound: 4,
                    fixed: true,
                    media_faults: false,
                    max_crashes: 1,
                    sync_faults: false,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: true,
                    check_fail_closed: false,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: false,
                    persist_mode: true,
                })
            },
        },
        Case {
            name: "storage/MC_caching_unfixed",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("NoFalseAlarm"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 6,
                    max_group: 2,
                    write_caching: true,
                    flush_slots: 2,
                    bound: 6,
                    fixed: false,
                    media_faults: false,
                    max_crashes: 1,
                    sync_faults: false,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: true,
                    check_fail_closed: false,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: false,
                    persist_mode: true,
                })
            },
        },
        Case {
            name: "storage/MC_roll",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&SegmentRoll::FIXED),
        },
        Case {
            name: "storage/MC_roll_nodirsync",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("OpensAfterAnyCrash"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    dir_sync: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_roll_trustindex",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    validate_index: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_roll_indexonly",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("ReadsFindAcked"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    read_from_ram: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_roll_clearfirst",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("ReadsFindAcked"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    disk_first: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_roll_unlocked",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("ReadsFindAcked"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    reader_locks: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_roll_nofence",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("FencedAfterIndexFailure"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    fence: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_roll_dropnowait",
            spec: "SegmentRoll",
            source_file: file!(),
            expect: Some("NoStrayIndex"),
            nightly: false,
            run: || {
                check_safety(&SegmentRoll {
                    drop_waits: false,
                    ..SegmentRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_full",
            spec: "FullRoll",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&FullRoll::FIXED),
        },
        Case {
            name: "storage/MC_full_nocheck",
            spec: "FullRoll",
            source_file: file!(),
            expect: Some("FullIsNotFenced"),
            nightly: false,
            run: || {
                check_safety(&FullRoll {
                    check_room: false,
                    ..FullRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_full_adopt",
            spec: "FullRoll",
            source_file: file!(),
            expect: Some("OpensAfterAnyCrash"),
            nightly: false,
            run: || {
                check_safety(&FullRoll {
                    shed: false,
                    ..FullRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_full_leave",
            spec: "FullRoll",
            source_file: file!(),
            expect: Some("OpensAfterAnyCrash"),
            nightly: false,
            run: || {
                check_safety(&FullRoll {
                    remove: false,
                    ..FullRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_full_nosync",
            spec: "FullRoll",
            source_file: file!(),
            expect: Some("OpensAfterAnyCrash"),
            nightly: false,
            run: || {
                check_safety(&FullRoll {
                    sync_removal: false,
                    ..FullRoll::FIXED
                })
            },
        },
        Case {
            name: "storage/MC_sync",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 5,
                    max_group: 2,
                    write_caching: false,
                    flush_slots: 1,
                    bound: 3,
                    fixed: true,
                    media_faults: true,
                    max_crashes: 2,
                    sync_faults: true,
                    fsync_fatal: true,
                    check_acked_survive: true,
                    check_no_false_alarm: true,
                    check_fail_closed: true,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: false,
                    persist_mode: true,
                })
            },
        },
        Case {
            name: "storage/MC_sync_retry",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("AckedSurvive"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 4,
                    max_group: 2,
                    write_caching: false,
                    flush_slots: 1,
                    bound: 3,
                    fixed: true,
                    media_faults: false,
                    max_crashes: 1,
                    sync_faults: true,
                    fsync_fatal: false,
                    check_acked_survive: true,
                    check_no_false_alarm: true,
                    check_fail_closed: true,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: false,
                    persist_mode: true,
                })
            },
        },
        // a kill keeps the page cache, then a power loss (the Jepsen run of 2026-12-11: a node
        // killed twice under write caching, its checkpoint past the log it reopened)
        Case {
            name: "storage/MC_kill",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&SegmentLog::KILL),
        },
        Case {
            name: "storage/MC_kill_caching",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    write_caching: true,
                    flush_slots: 2,
                    bound: 4,
                    check_acked_survive: false,
                    check_fail_closed: false,
                    ..SegmentLog::KILL
                })
            },
        },
        Case {
            name: "storage/MC_kill_noopensync",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("SyncedOnDisk"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    sync_on_open: false,
                    ..SegmentLog::KILL
                })
            },
        },
        // a failed fsync, then the process killed (`Error::Fatal`, exit 70) and restarted on
        // the same boot: ext4 and XFS keep the pages the fsync did not write, clean, with their
        // new bytes (fsyncgate). The open drops them before it reads.
        Case {
            name: "storage/MC_kill_syncfail",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    sync_faults: true,
                    stale_on_fail: true,
                    ..SegmentLog::KILL
                })
            },
        },
        Case {
            name: "storage/MC_kill_syncfail_trustcache",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("SyncedOnDisk"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    sync_faults: true,
                    stale_on_fail: true,
                    drop_cache_on_open: false,
                    ..SegmentLog::KILL
                })
            },
        },
        // the operator turns write caching on or off across a restart: the open decides a
        // lost tail by how the segment was written (the manifest's `caching`), not by the new
        // config
        Case {
            name: "storage/MC_modechange",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 5,
                    max_group: 2,
                    write_caching: false,
                    flush_slots: 1,
                    bound: 4,
                    fixed: true,
                    media_faults: true,
                    max_crashes: 2,
                    sync_faults: false,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: true,
                    check_fail_closed: true,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: true,
                    persist_mode: true,
                })
            },
        },
        Case {
            name: "storage/MC_modechange_tocaching",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("FailClosed"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 5,
                    max_group: 2,
                    write_caching: false,
                    flush_slots: 1,
                    bound: 4,
                    fixed: true,
                    media_faults: true,
                    max_crashes: 2,
                    sync_faults: false,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: false,
                    check_fail_closed: true,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: true,
                    persist_mode: false,
                })
            },
        },
        Case {
            name: "storage/MC_modechange_tofsync",
            spec: "SegmentLog",
            source_file: file!(),
            expect: Some("NoFalseAlarm"),
            nightly: false,
            run: || {
                check_safety(&SegmentLog {
                    n: 5,
                    max_group: 2,
                    write_caching: true,
                    flush_slots: 1,
                    bound: 4,
                    fixed: true,
                    media_faults: false,
                    max_crashes: 2,
                    sync_faults: false,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: true,
                    check_fail_closed: false,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: true,
                    persist_mode: false,
                })
            },
        },
        Case {
            name: "storage/Nightly_caching",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&SegmentLog {
                    n: 6,
                    max_group: 2,
                    write_caching: true,
                    flush_slots: 2,
                    bound: 6,
                    fixed: true,
                    media_faults: true,
                    max_crashes: 2,
                    sync_faults: false,
                    fsync_fatal: true,
                    check_acked_survive: false,
                    check_no_false_alarm: false,
                    check_fail_closed: true,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: true,
                    persist_mode: true,
                })
            },
        },
        Case {
            name: "storage/Nightly_sync",
            spec: "SegmentLog",
            source_file: file!(),
            expect: None,
            nightly: true,
            run: || {
                check_safety(&SegmentLog {
                    n: 6,
                    max_group: 3,
                    write_caching: false,
                    flush_slots: 1,
                    bound: 4,
                    fixed: true,
                    media_faults: true,
                    max_crashes: 2,
                    sync_faults: true,
                    fsync_fatal: true,
                    check_acked_survive: true,
                    check_no_false_alarm: true,
                    check_fail_closed: true,
                    kills: false,
                    sync_on_open: true,
                    stale_on_fail: false,
                    drop_cache_on_open: true,
                    mode_change: false,
                    persist_mode: true,
                })
            },
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `cargo test` runs every PR-bound case, so a mutant of the models is caught
    /// without the CLI: each case keeps its verdict and its state count.
    #[test]
    fn the_design_holds_and_each_rule_is_needed() {
        const DISTINCT: [(&str, usize); 26] = [
            ("storage/MC_caching", 1199742),
            ("storage/MC_caching_onebound", 35612),
            ("storage/MC_caching_unfixed", 19835),
            ("storage/MC_roll", 166),
            ("storage/MC_roll_nodirsync", 38),
            ("storage/MC_roll_trustindex", 22),
            ("storage/MC_roll_indexonly", 14),
            ("storage/MC_roll_clearfirst", 120),
            ("storage/MC_roll_unlocked", 153),
            ("storage/MC_roll_nofence", 59),
            ("storage/MC_roll_dropnowait", 281),
            ("storage/MC_full", 251),
            ("storage/MC_full_nocheck", 81),
            ("storage/MC_full_adopt", 12),
            ("storage/MC_full_leave", 76),
            ("storage/MC_full_nosync", 76),
            ("storage/MC_sync", 425867),
            ("storage/MC_sync_retry", 2357),
            ("storage/MC_kill", 8683),
            ("storage/MC_kill_caching", 288240),
            ("storage/MC_kill_noopensync", 458),
            ("storage/MC_kill_syncfail", 21306),
            ("storage/MC_kill_syncfail_trustcache", 1273),
            ("storage/MC_modechange", 1827924),
            ("storage/MC_modechange_tocaching", 48792),
            ("storage/MC_modechange_tofsync", 4050),
        ];
        let cases: Vec<Case> = cases().into_iter().filter(|c| !c.nightly).collect();
        assert_eq!(cases.len(), DISTINCT.len());
        let (mut got, mut want) = (vec![], vec![]);
        for (c, (name, distinct)) in cases.into_iter().zip(DISTINCT) {
            let r = (c.run)();
            got.push((c.name, r.violated, r.distinct));
            want.push((name, c.expect, distinct));
        }
        assert_eq!(got, want);
    }
}
