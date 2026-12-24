//! `disk_check` against a reference, on sysfs trees made up of disks, partitions and stacks.

use super::*;
use crate::disk_check::{
    Checked, DiskCheck, Flushes, Reading, at_start, check_dir, gone, median, render, spent,
    synced_writes, verdict,
};
use proptest::prelude::*;
use std::io;
use std::os::unix::fs::{MetadataExt, symlink};
use std::path::Path;

/// One made-up disk: what `write_cache` says, whether it counts, and by how much its flush
/// count moves over the writes.
#[derive(Clone, Debug)]
struct Disk {
    cache: Option<bool>,
    counts: bool,
    moved: u64,
    partition: bool,
}

fn disk() -> impl Strategy<Value = Disk> {
    let cache = prop::option::weighted(0.9, any::<bool>());
    (cache, prop::bool::weighted(0.9), 0..3u64, any::<bool>()).prop_map(
        |(cache, counts, moved, partition)| Disk {
            cache,
            counts,
            moved,
            partition,
        },
    )
}

/// The flushes of one disk, restated: what the check must say of it alone.
fn reference_one(d: &Disk) -> Flushes {
    match d.cache {
        Some(false) => Flushes::NoVolatileCache,
        None => Flushes::Unknown,
        Some(true) if !d.counts => Flushes::Unknown,
        Some(true) if d.moved == 0 => Flushes::NotSeen,
        Some(true) => Flushes::Seen,
    }
}

fn reference(disks: &[Disk]) -> Flushes {
    let has = |f| disks.iter().any(|d| reference_one(d) == f);
    if has(Flushes::NotSeen) {
        Flushes::NotSeen
    } else if has(Flushes::Unknown) || disks.is_empty() {
        Flushes::Unknown
    } else if has(Flushes::Seen) {
        Flushes::Seen
    } else {
        Flushes::NoVolatileCache
    }
}

fn entry(sys: &Path, dir: &Path) -> std::path::PathBuf {
    let dev = std::fs::metadata(dir).unwrap().dev();
    sys.join(format!(
        "dev/block/{}:{}",
        libc::major(dev),
        libc::minor(dev)
    ))
}

fn stat(flushes: u64) -> String {
    format!("{}{flushes} 0\n", "7 ".repeat(15))
}

/// Writes the disk's files under `d`, with `flushes` completed.
fn put(d: &Path, disk: &Disk, flushes: u64) {
    std::fs::create_dir_all(d.join("queue")).unwrap();
    // (a disk whose requests go through the kernel's queue, which counts its flushes)
    std::fs::create_dir_all(d.join("mq")).unwrap();
    if let Some(c) = disk.cache {
        let c = if c { "write back" } else { "write through" };
        std::fs::write(d.join("queue/write_cache"), format!("{c}\n")).unwrap();
    }
    let counts = if disk.counts { "1\n" } else { "0\n" };
    std::fs::write(d.join("queue/iostats"), counts).unwrap();
    std::fs::write(d.join("stat"), stat(flushes)).unwrap();
}

/// A sysfs under `sys` whose device for `dir` is a stack over `disks` (one disk: the device
/// itself), a disk's partition where it says so; the disks' own directories.
fn sysfs(sys: &Path, dir: &Path, disks: &[Disk]) -> Vec<std::path::PathBuf> {
    let at = entry(sys, dir);
    std::fs::create_dir_all(at.parent().unwrap()).unwrap();
    let dirs: Vec<_> = (0..disks.len())
        .map(|i| sys.join(format!("devices/sd{i}")))
        .collect();
    // (what a device directory links to: the disk, or its partition below it)
    let target = |i: usize| match disks[i].partition {
        true => {
            let p = dirs[i].join(format!("sd{i}1"));
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join("partition"), "1\n").unwrap();
            p
        }
        false => dirs[i].clone(),
    };
    for (i, d) in disks.iter().enumerate() {
        put(&dirs[i], d, 5);
    }
    if disks.len() == 1 {
        symlink(target(0), &at).unwrap();
    } else {
        std::fs::create_dir_all(at.join("slaves")).unwrap();
        for i in 0..disks.len() {
            symlink(target(i), at.join(format!("slaves/{i}"))).unwrap();
        }
    }
    dirs
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Why: an operator relies on a warning, or a refused start, exactly where a disk with a
    /// volatile cache takes synced writes without a flush. Whatever the disks below the data
    /// directory's device (a disk, its partition, several under LVM or RAID), one of them
    /// that did not flush is reported, what cannot be read is never reported as flushed, and
    /// a write-through disk needs no flush.
    #[test]
    fn the_check_says_of_a_stack_what_its_disks_did(disks in prop::collection::vec(disk(), 0..4)) {
        let (sys, data) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let dirs = if disks.is_empty() { vec![] } else { sysfs(sys.path(), data.path(), &disks) };
        let (got, wrote) = check_dir(sys.path(), "data", data.path(), |_| {
            for (d, disk) in dirs.iter().zip(&disks) {
                std::fs::write(d.join("stat"), stat(5 + disk.moved)).unwrap();
            }
            Ok(Duration::from_micros(10))
        });
        prop_assert!(wrote.is_ok());
        prop_assert_eq!(got.flushes, reference(&disks));
        // writes that failed show nothing
        let (got, wrote) =
            check_dir(sys.path(), "data", data.path(), |_| Err(io::Error::other("EIO")));
        prop_assert!(wrote.is_err());
        prop_assert_eq!((got.flushes, got.sync), (Flushes::Unknown, None));
    }

    /// The verdict over readings alone: a count that went back (a wrap) is not a flush seen.
    #[test]
    fn a_count_that_did_not_rise_is_no_flush(before in 0..9u64, after in 0..9u64) {
        let got = verdict(&[Reading { volatile: Some(true), flushes: Some((before, after)) }]);
        let want = if after > before { Flushes::Seen } else { Flushes::NotSeen };
        prop_assert_eq!(got, want);
    }
}

/// A data directory over one disk with a volatile cache and a flush count nothing moves.
fn silent_disk() -> (tempfile::TempDir, std::path::PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let d = Disk {
        cache: Some(true),
        counts: true,
        moved: 0,
        partition: false,
    };
    sysfs(&root.path().join("sys"), &data, &[d]);
    (root, data)
}

/// Why: `refuse` keeps a node off a disk that drops its flushes; `warn` and `off` start it.
/// The check's probe file is gone after, and its series are in the metrics.
#[test]
fn each_mode_does_as_it_says_with_a_disk_that_does_not_flush() {
    let (root, data) = silent_disk();
    let e = at_start(DiskCheck::Refuse, root.path(), &data).unwrap_err();
    assert!(
        e.to_string().contains("its flush count did not move"),
        "{e}"
    );
    assert!(
        at_start(DiskCheck::Off, root.path(), &data)
            .unwrap()
            .is_empty()
    );
    let found = at_start(DiskCheck::Warn, root.path(), &data).unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].flushes, Flushes::NotSeen);
    assert!(found[0].sync.is_some_and(|s| s > Duration::ZERO));
    assert_eq!(std::fs::read_dir(&data).unwrap().count(), 0);
    let mut out = String::new();
    render(&mut out, &found);
    assert!(
        out.contains("leader0_disk_flushes{dir=\"data\",flushes=\"not_seen\"} 1\n"),
        "{out}"
    );
    assert!(
        out.contains("leader0_disk_sync_seconds{dir=\"data\",method=\"fdatasync\"} "),
        "{out}"
    );
    let mut none = String::new();
    render(&mut none, &[]);
    assert!(none.is_empty());
}

/// Why: where the check's own writes fail, `warn` starts (the log's first write decides) and
/// `refuse` does not.
#[test]
fn a_write_of_the_check_that_fails_refuses_only_a_node_told_to() {
    let (root, data) = silent_disk();
    std::fs::create_dir(data.join(".disk-check")).unwrap();
    let e = at_start(DiskCheck::Refuse, root.path(), &data).unwrap_err();
    assert!(e.to_string().contains("a synced write in"), "{e}");
    let found = at_start(DiskCheck::Warn, root.path(), &data).unwrap();
    assert_eq!((found[0].flushes, found[0].sync), (Flushes::Unknown, None));
    let mut out = String::new();
    render(&mut out, &found);
    assert!(!out.contains("leader0_disk_sync_seconds{"), "{out}");
}

/// Why: the log may be a volume of its own, and it is its disk that an acknowledgement rests
/// on. `/dev/shm` is one, wherever the test's temporary directory is not.
#[test]
fn a_log_on_a_volume_of_its_own_is_checked_too() {
    let data = tempfile::tempdir().unwrap();
    let log = tempfile::tempdir_in("/dev/shm").unwrap();
    let dev = |p: &Path| std::fs::metadata(p).unwrap().dev();
    assert_ne!(dev(data.path()), dev(log.path()), "set TMPDIR off /dev/shm");
    symlink(log.path(), data.path().join("log")).unwrap();
    let root = tempfile::tempdir().unwrap();
    let found = at_start(DiskCheck::Warn, root.path(), data.path()).unwrap();
    let dirs: Vec<&str> = found.iter().map(|c| c.dir).collect();
    assert_eq!(dirs, ["data", "log"]);
}

/// Why: a node that serves checks its disk before it opens its log, and says in its metrics
/// what it found; one merely opened (a restore, an embedder) does not look.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_starts_to_serve_checks_its_disk() {
    let (root, data) = silent_disk();
    let mut c = NodeConfig::single(0, "a", data.clone(), "admin".into());
    c.listen_tcp = None;
    c.target_copies = 1;
    c.disk_check_root = Some(root.path().into());
    c.disk_check = DiskCheck::Refuse;
    let e = LocalNode::start(c.clone()).await.err().expect("refused");
    assert!(e.to_string().contains("disk check"), "{e}");
    assert!(!data.join("log").exists(), "the node wrote its log first");
    let opened = LocalNode::open(c.clone()).await.unwrap();
    assert!(!opened.metrics().contains("leader0_disk_"));
    opened.shutdown().await;
    drop(opened);
    c.disk_check = DiskCheck::Warn;
    let node = LocalNode::start(c).await.unwrap();
    let m = node.metrics();
    assert!(
        m.contains("leader0_disk_flushes{dir=\"data\",flushes=\"not_seen\"} 1\n"),
        "{m}"
    );
    node.shutdown().await;
}

/// Runs the check over `sys` for `data`, the flush counts of `moved` rising meanwhile.
fn said(sys: &Path, data: &Path, moved: &[&Path]) -> Flushes {
    let (checked, wrote) = check_dir(sys, "data", data, |_| {
        for d in moved {
            std::fs::write(d.join("stat"), stat(9)).unwrap();
        }
        Ok(Duration::from_micros(10))
    });
    wrote.unwrap();
    checked.flushes
}

/// A made-up array: a sysfs whose device for `data` is `top`, over two member disks, each with
/// a volatile cache. The array counts no flush of its own, as md and LVM count none.
struct Array {
    root: tempfile::TempDir,
    data: tempfile::TempDir,
    top: std::path::PathBuf,
    members: [std::path::PathBuf; 2],
}

fn array() -> Array {
    let (root, data) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let top = root.path().join("devices/md0");
    let members = ["sda", "sdb"].map(|n| root.path().join(format!("devices/{n}")));
    let healthy = Disk {
        cache: Some(true),
        counts: true,
        moved: 0,
        partition: false,
    };
    std::fs::create_dir_all(top.join("slaves")).unwrap();
    std::fs::create_dir_all(top.join("queue")).unwrap();
    std::fs::write(top.join("queue/write_cache"), "write back\n").unwrap();
    std::fs::write(top.join("stat"), stat(0)).unwrap();
    for (m, n) in members.iter().zip(["sda", "sdb"]) {
        put(m, &healthy, 5);
        symlink(m, top.join("slaves").join(n)).unwrap();
    }
    Array {
        root,
        data,
        top,
        members,
    }
}

impl Array {
    /// Makes `dev` the device of the data directory.
    fn holds(&self, dev: &Path) {
        let at = entry(self.root.path(), self.data.path());
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        symlink(dev, at).unwrap();
    }

    fn says(&self, moved: &[&Path]) -> Flushes {
        said(self.root.path(), self.data.path(), moved)
    }
}

/// Why: a data directory on a partition of an array (`md0p1`) rests on the array's members,
/// not on the array, which counts no flush: a healthy one must not be refused.
#[test]
fn a_partition_of_an_array_is_judged_by_its_members() {
    let a = array();
    let part = a.top.join("md0p1");
    std::fs::create_dir_all(&part).unwrap();
    std::fs::write(part.join("partition"), "1\n").unwrap();
    a.holds(&part);
    let [x, y] = &a.members;
    assert_eq!(a.says(&[x, y]), Flushes::Seen);
}

/// Why: md sends no flush to a spare or a failed member, and a degraded array is when a node
/// must still start. A member in use that did not flush is still reported.
#[test]
fn an_array_s_spare_or_failed_member_needs_no_flush() {
    for (state, want) in [
        ("spare", Flushes::Seen),
        ("faulty", Flushes::Seen),
        ("in_sync", Flushes::NotSeen),
    ] {
        let a = array();
        std::fs::create_dir_all(a.top.join("md/dev-sdb")).unwrap();
        std::fs::write(a.top.join("md/dev-sdb/state"), format!("{state}\n")).unwrap();
        a.holds(&a.top);
        assert_eq!(a.says(&[&a.members[0]]), want, "{state}");
    }
}

/// Why: a request-based multipath device counts its flushes itself; its paths count none.
#[test]
fn a_multipath_device_is_judged_by_its_own_count() {
    let a = array();
    std::fs::create_dir_all(a.top.join("dm")).unwrap();
    std::fs::write(a.top.join("dm/uuid"), "mpath-3600a098\n").unwrap();
    std::fs::create_dir_all(a.top.join("mq")).unwrap();
    a.holds(&a.top);
    assert_eq!(a.says(&[&a.top]), Flushes::Seen);
    std::fs::write(a.top.join("stat"), stat(0)).unwrap();
    assert_eq!(a.says(&[]), Flushes::NotSeen);
}

/// Why: a device that takes its requests outside the kernel's queue (persistent memory, a ZFS
/// volume, an NVMe multipath head) counts no flush, so a count that did not move proves
/// nothing there.
#[test]
fn a_device_that_counts_no_flush_is_unknown() {
    let a = array();
    let [x, _] = &a.members;
    std::fs::remove_dir(x.join("mq")).unwrap();
    a.holds(x);
    assert_eq!(a.says(&[]), Flushes::Unknown);
}

/// Why: two processes started on one data directory both probe it before one takes its lock.
/// The one that finds its probe file removed must not report a disk that failed.
#[test]
fn two_probes_of_one_directory_do_not_fail_each_other() {
    let d = tempfile::tempdir().unwrap();
    std::thread::scope(|s| {
        let probes: Vec<_> = (0..4)
            .map(|_| s.spawn(|| (0..3).try_for_each(|_| synced_writes(d.path()).map(drop))))
            .collect();
        for p in probes {
            p.join().unwrap().unwrap();
        }
    });
}

/// Why: an operator alerts on what the log line and the series say: each verdict has its own
/// name in both, and a disk the check finds nothing wrong with is said so, with its latency.
#[test]
fn each_verdict_is_named_in_the_metrics_and_a_sound_disk_in_the_log() {
    let names = [
        (Flushes::Seen, "seen"),
        (Flushes::NotSeen, "not_seen"),
        (Flushes::NoVolatileCache, "no_volatile_cache"),
        (Flushes::Unknown, "unknown"),
    ];
    for (flushes, name) in names {
        let checked = Checked {
            dir: "data",
            sync: None,
            flushes,
        };
        let mut out = String::new();
        render(&mut out, &[checked]);
        let want = format!("leader0_disk_flushes{{dir=\"data\",flushes=\"{name}\"}} 1\n");
        assert!(out.ends_with(&want), "{out}");
    }
    let (root, data) = silent_disk();
    let d = Disk {
        cache: Some(false),
        counts: true,
        moved: 0,
        partition: false,
    };
    std::fs::remove_dir_all(root.path().join("sys")).unwrap();
    sysfs(&root.path().join("sys"), &data, &[d]);
    let (got, said) = crate::test_util::logged(|| at_start(DiskCheck::Warn, root.path(), &data));
    assert_eq!(got.unwrap()[0].flushes, Flushes::NoVolatileCache);
    let line = said.lines().find(|l| l.contains("disk check")).unwrap();
    assert!(line.contains(" INFO "), "{line}");
    let field = |name| crate::test_util::field(line, name);
    assert_eq!(field("flushes"), Some("no_volatile_cache"), "{line}");
    let sync_ms: f64 = field("sync_ms").unwrap().parse().unwrap();
    let got = crate::test_util::logged(|| at_start(DiskCheck::Warn, root.path(), &data));
    let (found, said) = (got.0.unwrap(), got.1);
    let line = said.lines().find(|l| l.contains("disk check")).unwrap();
    let logged: f64 = crate::test_util::field(line, "sync_ms")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(logged, found[0].sync.unwrap().as_secs_f64() * 1e3, "{line}");
    assert!(sync_ms > 0.0 && sync_ms < 60_000.0, "{sync_ms}");
}

/// Why: a slow disk must not hold a start up: no write begins once the time is up, and one is
/// made however late it is. The latency reported is the median, which one slow sync leaves be.
#[test]
fn the_writes_stop_at_their_time_and_the_middle_one_is_reported() {
    let ms = Duration::from_millis;
    assert!(!spent(0, ms(10_000)));
    assert!(!spent(1, ms(249)));
    assert!(spent(1, ms(250)));
    assert!(!spent(99, ms(0)));
    assert_eq!(median(vec![ms(9), ms(1), ms(2)]), ms(2));
    assert_eq!(median(vec![ms(4), ms(1), ms(9), ms(2)]), ms(4));
    assert_eq!(median(vec![ms(7)]), ms(7));
}

/// Why: the latency an operator reads is of a hundred writes of their own blocks, one after
/// another: each written past the last, none over it.
#[test]
fn the_probe_writes_its_blocks_one_after_another() {
    // (a file in memory, so a hundred writes are well within their time)
    let memory = tempfile::tempdir_in("/dev/shm").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let target = memory.path().join("probe");
    symlink(&target, dir.path().join(".disk-check")).unwrap();
    synced_writes(dir.path()).unwrap();
    assert_eq!(std::fs::metadata(&target).unwrap().len(), 100 * 4096);
    assert!(!dir.path().join(".disk-check").is_symlink());
}

/// Why: a sysfs whose devices point round, or a stack absurdly deep, must not hang or
/// overflow a start: past eight levels, the device reached is judged by its own count.
#[test]
fn a_stack_is_followed_eight_levels_down_and_no_further() {
    let healthy = Disk {
        cache: Some(true),
        counts: true,
        moved: 0,
        partition: false,
    };
    // levels 0..=9, each resting on the next; `parts`: levels that are a partition of it
    for (parts, judged) in [(vec![], 8), (vec![8], 8), (vec![0], 8)] {
        let root = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        let level = |i: usize| match parts.contains(&i) {
            true => root.path().join(format!("devices/{}/part", i + 1)),
            false => root.path().join(format!("devices/{i}")),
        };
        let all: Vec<_> = (0..10).map(level).collect();
        for (i, d) in all.iter().enumerate() {
            put(d, &healthy, 5);
            if parts.contains(&i) {
                std::fs::write(d.join("partition"), "1\n").unwrap();
                put(d.parent().unwrap(), &healthy, 5);
            }
        }
        for i in 0..9 {
            // (a partition rests on its disk, which is the next level)
            if !parts.contains(&i) {
                std::fs::create_dir_all(all[i].join("slaves")).unwrap();
                symlink(&all[i + 1], all[i].join("slaves/below")).unwrap();
            }
        }
        let at = entry(root.path(), data.path());
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        symlink(&all[0], at).unwrap();
        let got = said(root.path(), data.path(), &[&all[judged]]);
        assert_eq!(got, Flushes::Seen, "{parts:?}");
    }
}

/// Why: a probe file another process removed first is no failed disk; a removal that fails for
/// any other reason is told.
#[test]
fn only_a_probe_file_already_gone_is_no_failure() {
    assert!(gone(io::ErrorKind::NotFound.into()).is_ok());
    let e = gone(io::ErrorKind::PermissionDenied.into()).unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
}
