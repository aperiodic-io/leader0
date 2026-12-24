//! The disk check at a node's start (`NodeConfig::disk_check`): "ack means durable" rests on
//! `fdatasync` reaching stable storage, and some virtual machines' disks never get the flush.
//!
//! For each data directory the node times a few synced small writes and, on each disk below the
//! directory's device that says it has a volatile write cache, looks whether the kernel's count
//! of completed flushes moved over them. A count that did not move is a proven problem. Nothing
//! proves the opposite: a hypervisor may count a flush it drops, or call its cache write
//! through, and another process's flush moves the count too.

use crate::clock;
use serde::{Deserialize, Serialize};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// What a node does when a disk's flushes do not show at its start.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiskCheck {
    /// Logs a warning and starts.
    #[default]
    Warn,
    /// Does not start; nor where a synced write of the check fails.
    Refuse,
    /// Does not look.
    Off,
}

/// What the check saw of a data directory's flushes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flushes {
    /// Every disk with a volatile write cache counted a flush.
    Seen,
    /// A disk with a volatile write cache counted none.
    NotSeen,
    /// No disk says it has a volatile write cache.
    NoVolatileCache,
    /// The disks or their counts cannot be read (a filesystem with no block device of its own,
    /// a kernel before 5.5, a device that counts none).
    Unknown,
}

impl Flushes {
    fn name(self) -> &'static str {
        match self {
            Flushes::Seen => "seen",
            Flushes::NotSeen => "not_seen",
            Flushes::NoVolatileCache => "no_volatile_cache",
            Flushes::Unknown => "unknown",
        }
    }
}

/// One disk's sysfs, read before and after the synced writes.
#[derive(Clone, Copy, Debug)]
pub struct Reading {
    /// `queue/write_cache` says `write back` (false: `write through`). None: it does not say.
    pub volatile: Option<bool>,
    /// The disk's completed flushes before and after. None: not counted.
    pub flushes: Option<(u64, u64)>,
}

/// The verdict on a data directory whose device rests on `disks`: one disk that does not flush
/// is enough, and one that cannot be read keeps the rest from saying all is seen.
pub fn verdict(disks: &[Reading]) -> Flushes {
    let of = |d: &Reading| match (d.volatile, d.flushes) {
        (Some(false), _) => Flushes::NoVolatileCache,
        (Some(true), Some((before, after))) if after > before => Flushes::Seen,
        (Some(true), Some(_)) => Flushes::NotSeen,
        _ => Flushes::Unknown,
    };
    let all: Vec<Flushes> = disks.iter().map(of).collect();
    let worst = [Flushes::NotSeen, Flushes::Unknown, Flushes::Seen];
    match worst.into_iter().find(|w| all.contains(w)) {
        Some(w) => w,
        None if all.is_empty() => Flushes::Unknown,
        None => Flushes::NoVolatileCache,
    }
}

/// The disks under the sysfs directory of a block device, where their flushes are counted: the
/// members of a stack (LVM, RAID, dm-crypt), a partition's whole disk (or what that rests on:
/// `md0p1`), a multipath device itself (its requests are queued and counted there, not on its
/// paths).
fn disks(dev: &Path, depth: u32, out: &mut Vec<PathBuf>) {
    if depth < 8 && dev.join("partition").exists() {
        // (through the link: `..` of the partition's own directory is its disk's)
        let whole = dev.canonicalize().ok();
        if let Some(whole) = whole.as_deref().and_then(Path::parent) {
            return disks(whole, depth + 1, out);
        }
    }
    let multipath = read(dev, "dm/uuid").is_some_and(|u| u.starts_with("mpath-"));
    let below: Vec<PathBuf> = std::fs::read_dir(dev.join("slaves"))
        .map(|d| {
            d.flatten()
                .filter(|e| in_use(dev, e))
                .map(|e| e.path())
                .collect()
        })
        .unwrap_or_default();
    if depth < 8 && !multipath && !below.is_empty() {
        below.iter().for_each(|d| disks(d, depth + 1, out));
    } else {
        out.push(dev.into());
    }
}

/// Whether the device `dev` rests on sends `member` its flushes: not a RAID's spare or failed
/// member (md's own `state` of it).
fn in_use(dev: &Path, member: &std::fs::DirEntry) -> bool {
    let name = member.file_name();
    let state = read(dev, &format!("md/dev-{}/state", name.to_string_lossy()));
    !state.is_some_and(|s| s.split(',').any(|w| matches!(w.trim(), "spare" | "faulty")))
}

fn read(disk: &Path, file: &str) -> Option<String> {
    std::fs::read_to_string(disk.join(file)).ok()
}

/// The disk's completed flush requests: the 16th field of `stat` (kernel 5.5 on), unless the
/// disk counts none: `queue/iostats` 0, or no `mq`, its requests not going through the kernel's
/// queue, where flushes are counted (persistent memory, a ZFS volume, an NVMe multipath head).
fn flush_count(disk: &Path) -> Option<u64> {
    if !disk.join("mq").is_dir() {
        return None;
    }
    if read(disk, "queue/iostats").is_some_and(|s| s.trim() == "0") {
        return None;
    }
    read(disk, "stat")?.split_whitespace().nth(15)?.parse().ok()
}

/// One data directory as the check found it.
#[derive(Clone, Debug)]
pub struct Checked {
    /// `data` (the node's database) or `log`, where it is a volume of its own.
    pub dir: &'static str,
    /// The median of the synced writes. None: they failed.
    pub sync: Option<Duration>,
    pub flushes: Flushes,
}

/// Reads the disks under `dir` (in the sysfs at `sys`), runs `writes` there, reads them again.
pub fn check_dir(
    sys: &Path,
    name: &'static str,
    dir: &Path,
    writes: impl FnOnce(&Path) -> io::Result<Duration>,
) -> (Checked, io::Result<()>) {
    let mut found = vec![];
    if let Ok(m) = std::fs::metadata(dir) {
        let (major, minor) = (libc::major(m.dev()), libc::minor(m.dev()));
        let dev = sys.join(format!("dev/block/{major}:{minor}"));
        if dev.exists() {
            disks(&dev, 0, &mut found);
        }
    }
    let before: Vec<Option<u64>> = found.iter().map(|d| flush_count(d)).collect();
    let wrote = writes(dir);
    let readings: Vec<Reading> = (found.iter().zip(before))
        .map(|(d, before)| Reading {
            volatile: match read(d, "queue/write_cache").as_deref().map(str::trim) {
                Some("write back") => Some(true),
                Some("write through") => Some(false),
                _ => None,
            },
            flushes: before.zip(flush_count(d)),
        })
        .collect();
    let checked = Checked {
        dir: name,
        sync: wrote.as_ref().ok().copied(),
        // (writes that failed synced nothing a count could show)
        flushes: match wrote {
            Ok(_) => verdict(&readings),
            Err(_) => Flushes::Unknown,
        },
    };
    (checked, wrote.map(drop))
}

/// Up to this many synced writes, each of 4 KiB.
const WRITES: u32 = 100;
/// ... and no more of them once this long has gone by (one slow sync is not cut short).
const BUDGET: Duration = Duration::from_millis(250);

/// Whether the writes have had their time: the first is always made.
pub fn spent(made: u32, elapsed: Duration) -> bool {
    made > 0 && elapsed >= BUDGET
}

/// The middle one of the times `took` (the upper of two), which is not empty.
pub fn median(mut took: Vec<Duration>) -> Duration {
    took.sort();
    took[took.len() / 2]
}

/// A file to be removed that is not there is removed; any other failure is one.
pub fn gone(e: io::Error) -> io::Result<()> {
    (e.kind() == io::ErrorKind::NotFound).then_some(()).ok_or(e)
}

/// The median of a few synced writes to a file in `dir`, removed after.
pub fn synced_writes(dir: &Path) -> io::Result<Duration> {
    let path = dir.join(".disk-check");
    let file = std::fs::File::create(&path)?;
    let block = [0x5a; 4096];
    let (start, mut took) = (clock::now(), vec![]);
    let wrote = (0..WRITES).try_for_each(|i| {
        if spent(i, clock::now() - start) {
            return Ok(());
        }
        file.write_all_at(&block, u64::from(i) * block.len() as u64)?;
        let t = clock::now();
        file.sync_data()?;
        took.push(clock::now() - t);
        io::Result::Ok(())
    });
    // (another process starting on this directory, before either has its lock, may have
    // removed it first)
    let removed = std::fs::remove_file(&path).or_else(gone);
    wrote.and(removed)?;
    Ok(median(took))
}

/// The check of a node's data directory `data_dir` (and its log's, where that is a volume of
/// its own), with the sysfs under `root`: logged, and refused where `mode` says so.
pub fn at_start(mode: DiskCheck, root: &Path, data_dir: &Path) -> anyhow::Result<Vec<Checked>> {
    if mode == DiskCheck::Off {
        return Ok(vec![]);
    }
    let device = |p: &Path| std::fs::metadata(p).map(|m| m.dev()).ok();
    let log = data_dir.join("log");
    let mut dirs = vec![("data", data_dir.to_path_buf())];
    if device(&log).is_some_and(|d| Some(d) != device(data_dir)) {
        dirs.push(("log", log));
    }
    let sys = root.join("sys");
    let mut out = vec![];
    for (name, dir) in dirs {
        let (checked, wrote) = check_dir(&sys, name, &dir, synced_writes);
        let at = dir.display();
        let problem = match (&wrote, checked.flushes) {
            (Err(e), _) => Some(format!("a synced write in {at} failed: {e}")),
            (Ok(()), Flushes::NotSeen) => Some(format!(
                "{at}: a disk below it has a volatile write cache, and its flush count did not \
                 move over the synced writes: fdatasync may not reach stable storage, and a \
                 power cut lose what was acknowledged (look at the filesystem's mount options, \
                 nobarrier or barrier=0, and the virtual disk's cache mode)"
            )),
            _ => None,
        };
        let sync_ms = checked.sync.map(|s| s.as_secs_f64() * 1e3);
        match problem {
            Some(p) if mode == DiskCheck::Refuse => {
                anyhow::bail!("disk check: {p}; disk_check is \"refuse\"")
            }
            Some(p) => tracing::warn!(sync = "fdatasync", sync_ms, "disk check: {p}"),
            None => tracing::info!(
                dir = %at,
                sync = "fdatasync",
                sync_ms,
                flushes = checked.flushes.name(),
                "disk check"
            ),
        }
        out.push(checked);
    }
    Ok(out)
}

/// The check's series in `/metrics`.
pub fn render(out: &mut String, checked: &[Checked]) {
    use std::fmt::Write;
    if checked.is_empty() {
        return;
    }
    out.push_str("# TYPE leader0_disk_sync_seconds gauge\n");
    for c in checked {
        if let Some(s) = c.sync {
            let _ = writeln!(
                out,
                "leader0_disk_sync_seconds{{dir=\"{}\",method=\"fdatasync\"}} {:.6}",
                c.dir,
                s.as_secs_f64()
            );
        }
    }
    out.push_str("# TYPE leader0_disk_flushes gauge\n");
    for c in checked {
        let _ = writeln!(
            out,
            "leader0_disk_flushes{{dir=\"{}\",flushes=\"{}\"}} 1",
            c.dir,
            c.flushes.name()
        );
    }
}
