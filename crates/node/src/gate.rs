//! The write gate (the design notes §2.2; the WriteGate model,
//! crates/models/src/gate.rs): before the data directory's volume, the memory or the segments
//! the log's manifest has room for (docs/MEMORY.md, "A full manifest") run out the
//! node refuses new writes, a client's append and a peer's fresh replicate, before any side
//! effect and with the answer a client retries (`AckStatus::Unknown`, no copy). Repair and
//! hand-offs wait only under half its reserve, and retention and deletes are never refused: a full disk is then no longer the fatal
//! write error that "ack means durable" makes of it, and retention frees what reopens the gate.

use crate::wal::WalStats;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// What the gate measures, `RESOURCES[DISK]`, `RESOURCES[MEMORY]` and `RESOURCES[LOG]` (the
/// label of `leader0_write_gate_*{resource}`).
pub const DISK: usize = 0;
pub const MEMORY: usize = 1;
pub const LOG: usize = 2;
pub const RESOURCES: [&str; 3] = ["disk", "memory", "log"];

/// The segments the log keeps room for (of 1,336: new writes are refused past 1,300), its
/// `disk_reserve_bytes`: what the writes under way begin, and what retention writes before it
/// drops any (its copies forward, a delete's seal). A log without room refuses the write itself
/// (`leader0_storage::Error::Full`), and one that is on its way to a peer, or claimed its dedup
/// ids, then fences the node.
pub const LOG_RESERVE: u64 = 36;

/// Why a copy waits (`Gate::repair`).
pub const UNDER_FLOOR: &str = "the disk or the log is under the write gate's floor";

pub struct Gate {
    /// `disk_reserve_bytes` and `memory_reserve_bytes` (0: that half is open).
    pub reserve: [u64; 2],
    /// The volume's free bytes and the memory available when last looked at (`look`, every
    /// `RELIEF_MS`: a `statvfs` an append cost the node 13% more CPU a message under write
    /// caching); `u64::MAX`: not known.
    seen: [AtomicU64; 2],
    /// Bytes admitted and not yet written (the model's `pend`, `count_pending`), and bytes
    /// written since the last look: both counted against the free bytes it saw, so writes
    /// admitted at once do not each see the room for one, nor those after them the room the
    /// first took.
    pending: AtomicU64,
    since: AtomicU64,
    /// The log's, as of its last step: the segments its manifest has room for (`WalStats::room`).
    log: Arc<WalStats>,
    /// The bytes of records a segment holds.
    segment_room: u64,
    /// The node's log has said that this log is full (`warn_full`).
    said: AtomicBool,
    pub refused: [AtomicU64; 3],
}

/// An admitted write: its bytes are pending until it drops (once written or failed), and
/// written since the last look after.
pub struct Admitted<'a> {
    gate: &'a Gate,
    len: u64,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.gate.since.fetch_add(self.len, Ordering::Relaxed);
        self.gate.pending.fetch_sub(self.len, Ordering::Relaxed);
    }
}

impl Gate {
    pub fn new(disk: u64, memory: u64, segment_room: u64, log: Arc<WalStats>) -> Gate {
        Gate {
            reserve: [disk, memory],
            seen: [AtomicU64::new(u64::MAX), AtomicU64::new(u64::MAX)],
            pending: AtomicU64::new(0),
            since: AtomicU64::new(0),
            log,
            segment_room,
            said: AtomicBool::new(false),
            refused: Default::default(),
        }
    }

    /// The volume's free bytes as the gate counts them, with `pending` bytes admitted: what it
    /// saw, less what was written since and what is pending (`u64::MAX`: not known).
    fn free(&self, pending: u64) -> u64 {
        match self.seen[DISK].load(Ordering::Relaxed) {
            u64::MAX => u64::MAX,
            f => f.saturating_sub(self.since.load(Ordering::Relaxed) + pending),
        }
    }

    /// The most segments writes of `bytes` begin, in groups of at most `group` bytes: one, and
    /// one more for each segment filled, which was left for a group it had no room for (more
    /// than its room less a group in it), or with groups larger than half of it two for each
    /// segment's worth (two begun one after the other hold more than that).
    fn begin(&self, bytes: u64, group: u64) -> u64 {
        let filled = (self.segment_room.saturating_sub(group)).max(self.segment_room / 2);
        bytes.min(1) + bytes / filled.max(1)
    }

    fn log_room(&self) -> u64 {
        let room = self.log.room.load(Ordering::Relaxed);
        #[cfg(any(test, feature = "test-util"))]
        let room = room.saturating_sub(self.log.room_less.load(Ordering::Relaxed));
        room
    }

    /// Whether the log would have room for fewer segments than its reserve once `pending` bytes
    /// are written.
    fn log_short(&self, pending: u64) -> bool {
        self.log_room() < LOG_RESERVE + self.begin(pending, u64::MAX)
    }

    /// Whether the log has room for the copies of a retention pass, `bytes` of them in groups of
    /// `group` at most: one that ran out of it would drop nothing, and leave none for the next.
    pub fn log_takes(&self, bytes: u64, group: u64) -> bool {
        self.begin(bytes, group) <= self.log_room()
    }

    /// The most bytes a page of repair asks for: what a part of the log's room over the floor
    /// takes, so that `repair` admits it (small segments; else `most`).
    pub fn repair_page(&self, most: u32) -> u32 {
        let over = (self.log_room()).saturating_sub(LOG_RESERVE / 2 + 1);
        let bytes = (over / 4).saturating_mul(self.segment_room / 2);
        bytes.clamp(1, most as u64) as u32
    }

    /// What a delete's rewrite copies a pass at most, for it to take about half the log's room
    /// (`log_takes`).
    pub fn log_share(&self) -> u64 {
        (self.log_room() / 4).saturating_mul(self.segment_room)
    }

    /// What the gate is closed for (`RESOURCES`) with `pending` bytes admitted: the volume's
    /// free bytes under its reserve, the memory available under its own, or the log's room.
    fn short(&self, pending: u64) -> Option<usize> {
        let disk = self.free(pending) < self.reserve[DISK];
        let memory = self.seen[MEMORY].load(Ordering::Relaxed) < self.reserve[MEMORY];
        let log = self.log_short(pending);
        [disk, memory, log].iter().position(|&s| s)
    }

    /// Whether the gate guards resource `r` and does not know it (`leader0_write_gate_unknown`):
    /// its half is then open, as it never closes on what it cannot measure. A half turned off
    /// (reserve 0) is not unknown.
    pub fn unknown(&self, r: usize) -> bool {
        // (the log's room is always known)
        r != LOG && self.reserve[r] > 0 && self.seen[r].load(Ordering::Relaxed) == u64::MAX
    }

    /// Says, once each time it fills, that the log has no room for new writes: whether it did.
    pub fn warn_full(&self, node: u32) -> bool {
        let full = self.log_short(0);
        if self.said.swap(full, Ordering::Relaxed) || !full {
            return false;
        }
        let why = format!(
            "the log is full: its manifest lists {} segments, and what room is left is for \
             retention; new writes are refused until it drops some \
             (leader0_write_gate_closed{{resource=\"log\"}}; docs/MEMORY.md, \"A full manifest\")",
            self.log.segments.load(Ordering::Relaxed)
        );
        tracing::warn!(node, "{why}");
        true
    }

    /// Says, at a node's start, that the gate does not guard its disk (a volume of no size):
    /// whether it did.
    pub fn warn_unknown(&self, node: u32, dir: &std::path::Path) -> bool {
        let unknown = self.unknown(DISK);
        if unknown {
            // (said whole before the macro: tracing evaluates its fields only for a subscriber)
            let why = format!(
                "the data directory {} says no size (a filesystem with no statfs?): its size is not known, so the write gate does not guard the disk (leader0_write_gate_unknown)",
                dir.display()
            );
            tracing::warn!(node, "{why}");
        }
        unknown
    }

    /// Whether the gate is closed now, and for what (`leader0_write_gate_closed`).
    pub fn closed(&self) -> Option<usize> {
        self.short(self.pending.load(Ordering::Relaxed))
    }

    /// Admit (the model's `Admit`, and `Replicate` at a peer): a new write of `len` bytes,
    /// pending until the guard drops; or what it is refused for, counted. Each admission
    /// sees those before it (the add comes first), as the model's steps do.
    pub fn admit(&self, len: u64) -> Result<Admitted<'_>, usize> {
        let before = self.pending.fetch_add(len, Ordering::Relaxed);
        match self.short(before) {
            Some(r) => {
                // (refused: nothing of it is written, so not counted written since)
                self.pending.fetch_sub(len, Ordering::Relaxed);
                self.refused[r].fetch_add(1, Ordering::Relaxed);
                Err(r)
            }
            None => Ok(Admitted { gate: self, len }),
        }
    }

    /// The model's `repair_floor`: a copy repair or a hand-off makes of `len` bytes, counted
    /// as an admission is, or None (it waits for the next pass) if it would leave the volume
    /// or the log under half the reserve, which is for what retention writes to free any.
    pub fn repair(&self, len: u64) -> Option<Admitted<'_>> {
        let before = self.pending.fetch_add(len, Ordering::Relaxed);
        let disk = self.free(before).saturating_sub(len) < self.reserve[DISK] / 2;
        let begin = self.begin(before + len, u64::MAX);
        if disk || self.log_room() < LOG_RESERVE / 2 + begin {
            self.pending.fetch_sub(len, Ordering::Relaxed);
            return None;
        }
        Some(Admitted { gate: self, len })
    }

    /// Looks again: the volume's free bytes and the memory available now (None: not known).
    /// What was written before it is in what it sees (counted twice if it lands meanwhile).
    pub fn look(&self, free: Option<u64>, memory: Option<u64>) {
        // (the sample first: an admission between the two counts what was written twice,
        // never not at all)
        self.seen[DISK].store(free.unwrap_or(u64::MAX), Ordering::Relaxed);
        self.seen[MEMORY].store(memory.unwrap_or(u64::MAX), Ordering::Relaxed);
        self.since.store(0, Ordering::Relaxed);
    }
}

/// The memory limit of this process's cgroup or of one above it, the lowest (v2's
/// `memory.max`, v1's `memory.limit_in_bytes`), if one is set.
pub fn cgroup_limit() -> Option<u64> {
    let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    limit_in(std::path::Path::new("/sys/fs/cgroup"), &own)
}

/// The lowest limit set on the cgroup `/proc/self/cgroup` names (`own`) and its ancestors,
/// under the cgroup filesystem at `root`: v2's line `0::<path>`, v1's memory controller's.
fn limit_in(root: &std::path::Path, own: &str) -> Option<u64> {
    // (a hybrid host lists both: v2's line and v1's memory controller's, the limit in either)
    let places = own.lines().filter_map(|l| {
        let mut f = l.splitn(3, ':');
        let (_, controllers, path) = (f.next()?, f.next()?, f.next()?);
        match controllers {
            "" => Some((root.to_path_buf(), "memory.max", path)),
            c if c.split(',').any(|c| c == "memory") => {
                Some((root.join("memory"), "memory.limit_in_bytes", path))
            }
            _ => None,
        }
    });
    let mut lowest: Option<u64> = None;
    for (dir, file, path) in places {
        let mut at = std::path::PathBuf::from(path.trim_start_matches('/'));
        loop {
            let limit = std::fs::read_to_string(dir.join(&at).join(file)).ok();
            if let Some(l) = limit.as_deref().and_then(limit_of) {
                lowest = Some(lowest.map_or(l, |x| x.min(l)));
            }
            if !at.pop() {
                break;
            }
        }
    }
    lowest
}

/// A cgroup's limit as its file says it: "max", or v1's page-rounded `i64::MAX`, is none.
fn limit_of(s: &str) -> Option<u64> {
    s.trim().parse().ok().filter(|&l: &u64| l < 1 << 60)
}

/// The memory the node may still take: its cgroup's limit less what it holds resident, or with
/// no limit the machine's `MemAvailable`.
pub fn available_memory() -> Option<u64> {
    available_under(cgroup_limit())
}

/// `available_memory` under `limit`.
fn available_under(limit: Option<u64>) -> Option<u64> {
    match limit {
        Some(limit) => Some(limit.saturating_sub(crate::node::process()?.1)),
        None => mem_available(&std::fs::read_to_string("/proc/meminfo").ok()?),
    }
}

fn mem_available(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib << 10)
}

/// The gate against a reference that takes the WriteGate model's steps.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    enum Step {
        Admit(u64),
        Repair(u64),
        Done(usize),
        Free(u64),
        Memory(u64),
        Room(u64),
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            (1..64u64).prop_map(Step::Admit),
            (1..64u64).prop_map(Step::Repair),
            // (a page of many segments' worth)
            (64..1024u64).prop_map(Step::Repair),
            any::<usize>().prop_map(Step::Done),
            (0..256u64).prop_map(Step::Free),
            (0..256u64).prop_map(Step::Memory),
            (0..48u64).prop_map(Step::Room),
        ]
    }

    proptest! {
        /// Why: the model's `NoSpaceFault` holds only if a write is admitted exactly while the
        /// free bytes the gate last saw, less every write admitted since and not yet done
        /// and every write done since (`count_pending`), are at the reserve or above, and a
        /// repair's copy is taken only if it leaves half of it (`repair_floor`), counted as
        /// an admission (a repair's 4 MiB page uncounted wrote past a 1 MiB floor, review of
        /// this gate); the memory half refuses under its own reserve, and the log's while its
        /// manifest has room for less than 36 segments (18 for repair) and those the pending
        /// writes may begin (one, and two more a segment's worth). Each step agrees
        /// with the reference.
        #[test]
        fn the_gate_admits_exactly_what_the_model_admits(
            disk in 0..128u64,
            memory in 0..128u64,
            steps in prop::collection::vec(step(), 1..64),
        ) {
            let log = Arc::new(WalStats::default());
            log.room.store(48, Ordering::Relaxed);
            let gate = Gate::new(disk, memory, 64, log.clone());
            let (mut segments, mut said) = (48, false);
            let (mut free, mut avail, mut since) = (None, None, 0u64);
            let mut live: Vec<(Admitted, u64)> = vec![];
            let mut refused = [0u64; 3];
            for s in steps {
                let pending: u64 = live.iter().map(|l| l.1).sum();
                let room = |f: u64| f.saturating_sub(since + pending);
                let begin = |bytes| if bytes == 0 { 0 } else { 1 + bytes / 32 };
                match s {
                    Step::Admit(len) => {
                        let short_disk = free.is_some_and(|f| room(f) < disk);
                        let short_memory = avail.is_some_and(|m| m < memory);
                        let want = if short_disk { Some(DISK) }
                            else if short_memory { Some(MEMORY) }
                            else { (segments < 36 + begin(pending)).then_some(LOG) };
                        match gate.admit(len) {
                            Ok(a) => { prop_assert_eq!(want, None); live.push((a, len)); }
                            Err(r) => { prop_assert_eq!(want, Some(r)); refused[r] += 1; }
                        }
                    }
                    Step::Repair(len) => {
                        let waits = segments < 18 + begin(pending + len)
                            || free.is_some_and(|f| room(f).saturating_sub(len) < disk / 2);
                        match gate.repair(len) {
                            Some(a) => { prop_assert!(!waits); live.push((a, len)); }
                            None => prop_assert!(waits),
                        }
                    }
                    Step::Done(i) if !live.is_empty() => {
                        since += live.remove(i % live.len()).1;
                    }
                    Step::Done(_) => {}
                    Step::Free(f) => { free = Some(f); since = 0; gate.look(free, avail); }
                    Step::Memory(m) => { avail = Some(m); since = 0; gate.look(free, avail); }
                    // (a roll or a drop, as the log publishes it, and the node's look: it says
                    // so once each time the log fills)
                    Step::Room(n) => {
                        segments = n;
                        log.room.store(n, Ordering::Relaxed);
                        // (a pass's copies: what fits, and a share of the room that does)
                        prop_assert_eq!(gate.log_takes(100, 64), n >= 4);
                        prop_assert!(gate.log_takes(0, 64));
                        prop_assert_eq!(gate.log_share(), n / 4 * 64);
                        prop_assert!(n < 2 || gate.log_takes(gate.log_share(), 64));
                        // (a page of repair as large as it asks for is taken, if one is)
                        let page = gate.repair_page(1024) as u64;
                        prop_assert!((1..=1024).contains(&page));
                        prop_assert!(n < 19 || 18 + begin(page) <= n);
                        prop_assert!(n < 23 || page == ((n - 19) / 4 * 32).min(1024));
                        prop_assert_eq!(gate.warn_full(0), n < 36 && !said);
                        said = n < 36;
                    }
                }
                let pending: u64 = live.iter().map(|l| l.1).sum();
                prop_assert_eq!(gate.closed().is_some(), gate.short(pending).is_some());
                prop_assert_eq!(refused[0], gate.refused[0].load(Ordering::Relaxed));
                prop_assert_eq!(refused[1], gate.refused[1].load(Ordering::Relaxed));
                prop_assert_eq!(refused[2], gate.refused[2].load(Ordering::Relaxed));
                prop_assert!(!gate.unknown(LOG));
            }
            drop(live);
            prop_assert_eq!(gate.pending.load(Ordering::Relaxed), 0, "every guard gives its bytes back");
        }
    }

    proptest! {
        /// Why: a pass's copies are made only if the log has room for the segments they begin,
        /// so the count must never be too low (the log fills, and the pass drops nothing), nor
        /// near twice what groups much smaller than a segment take (a pass that fits refused,
        /// at every pass; review of this gate). Against the log's own rule: a group that does
        /// not fit the active segment begins one.
        #[test]
        fn copies_begin_no_more_segments_than_the_gate_counts(
            active in 0..=1000u64,
            most in 1..=1000u64,
            groups in prop::collection::vec(any::<prop::sample::Index>(), 0..200),
        ) {
            let gate = Gate::new(0, 0, 1000, Arc::new(WalStats::default()));
            let (mut at, mut begun, mut bytes) = (active, 0, 0);
            for g in groups {
                let g = g.index(most as usize) as u64 + 1;
                if at + g > 1000 {
                    (at, begun) = (0, begun + 1);
                }
                at += g;
                bytes += g;
            }
            let count = gate.begin(bytes, most);
            prop_assert!(begun <= count, "{begun} of {count}");
            if most <= 100 {
                prop_assert!(count <= 1 + bytes / 900);
            }
            gate.log.room.store(count, Ordering::Relaxed);
            prop_assert!(gate.log_takes(bytes, most));
            if count > 0 {
                gate.log.room.store(count - 1, Ordering::Relaxed);
                prop_assert!(!gate.log_takes(bytes, most));
            }
        }
    }

    /// A gate whose log has room.
    fn open(disk: u64, memory: u64) -> Gate {
        let log = WalStats::default();
        log.room.store(1_000, Ordering::Relaxed);
        Gate::new(disk, memory, 1 << 20, Arc::new(log))
    }

    /// Why: a node runs in a cgroup below the root (a pod's, a scenario's): its limit is the
    /// lowest of its own and its ancestors', in v2 (`0::<path>`) and in v1 (the memory
    /// controller's line, alone or with others); none set, or none found, is no limit.
    #[test]
    fn a_cgroup_s_limit_is_the_lowest_on_the_way_up_from_the_process_s_own() {
        let root = tempfile::tempdir().unwrap();
        let put = |dir: &str, file: &str, v: &str| {
            let d = root.path().join(dir);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join(file), v).unwrap();
        };
        put("", "memory.max", "max\n");
        put("pod", "memory.max", "1073741824\n");
        put("pod/node", "memory.max", "max\n");
        assert_eq!(limit_in(root.path(), "0::/pod/node\n"), Some(1 << 30));
        put("pod/node", "memory.max", "536870912\n");
        assert_eq!(limit_in(root.path(), "0::/pod/node\n"), Some(512 << 20));
        assert_eq!(
            limit_in(root.path(), "0::/\n"),
            None,
            "the root's: none set"
        );
        put("memory/scenario", "memory.limit_in_bytes", "268435456\n");
        put("memory", "memory.limit_in_bytes", "9223372036854771712\n");
        // (a limit under another controller's path is not the process's)
        put("memory/x", "memory.limit_in_bytes", "1048576\n");
        let v1 = "12:pids:/x\n4:cpu,memory:/scenario\n";
        assert_eq!(limit_in(root.path(), v1), Some(256 << 20));
        assert_eq!(
            limit_in(root.path(), "3:cpu:/x\n"),
            None,
            "no memory controller"
        );
        assert_eq!(limit_in(root.path(), "0::/gone\n"), None);
    }

    /// Why: a node under a cgroup limit must gate on it, and one with none on the machine's
    /// available memory: "max" and v1's `i64::MAX` rounded to a page are no limit.
    #[test]
    fn a_cgroup_s_limit_and_the_machine_s_available_memory_read_as_the_kernel_writes_them() {
        assert_eq!(limit_of("536870912\n"), Some(512 << 20));
        assert_eq!(limit_of("max\n"), None);
        assert_eq!(limit_of("9223372036854771712\n"), None);
        assert_eq!(
            limit_of(&(1u64 << 60).to_string()),
            None,
            "past any machine's memory"
        );
        assert_eq!(
            limit_of(&((1u64 << 60) - 1).to_string()),
            Some((1 << 60) - 1)
        );
        let meminfo = "MemTotal:  16000000 kB\nMemFree: 1 kB\nMemAvailable:    2048 kB\n";
        assert_eq!(mem_available(meminfo), Some(2 << 20));
        assert_eq!(mem_available("MemTotal: 1 kB\n"), None);
        let m = available_memory().expect("Linux has /proc/meminfo");
        assert!(
            m > 1 << 20,
            "{m}: a machine that runs tests has a MiB to spare"
        );
        assert!(available_under(None).is_some(), "no limit: MemAvailable");
        assert_eq!(
            available_under(Some(1)),
            Some(0),
            "a limit under what it holds"
        );
        let gate = open(0, 1);
        gate.look(None, available_memory());
        assert_eq!(gate.closed(), None, "this machine has a byte to spare");
    }

    /// Why (found by the Jepsen suite on LazyFS): a half the gate guards and cannot measure (a
    /// volume of no size) is open and said unknown (`leader0_write_gate_unknown`); one turned
    /// off is not unknown, and one measured is not.
    #[test]
    fn a_half_guarded_and_not_measured_is_unknown_and_open() {
        let gate = open(10, 0);
        gate.look(None, None);
        assert_eq!(gate.closed(), None);
        assert!(gate.unknown(DISK));
        assert!(gate.warn_unknown(0, std::path::Path::new("/d")));
        assert!(!gate.unknown(MEMORY), "turned off");
        gate.look(Some(5), None);
        assert!(!gate.unknown(DISK));
        assert!(!gate.warn_unknown(0, std::path::Path::new("/d")));
        assert_eq!(gate.closed(), Some(DISK));
    }
}
