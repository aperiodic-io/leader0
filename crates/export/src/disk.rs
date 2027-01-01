//! What a node reads of its disks: the bytes under a directory, the volume's room, and whether
//! it is encrypted.

use anyhow::Result;

/// Bytes on disk under `path`, as `du` counts them (allocated blocks, directories too).
pub fn du(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let Ok(m) = std::fs::symlink_metadata(path) else {
        return 0; // (gone since it was listed: a spare renamed)
    };
    let mut n = m.blocks() * 512;
    if m.is_dir()
        && let Ok(entries) = std::fs::read_dir(path)
    {
        n += entries.flatten().map(|e| du(&e.path())).sum::<u64>();
    }
    n
}

/// The volume under `path`: its bytes free to an unprivileged writer, and its size (`df`).
pub fn volume(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let p = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: statvfs is plain integers: all zeroes is a value of it
    #[allow(unsafe_code)]
    let mut v: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: statvfs fills the struct given for a NUL-terminated path
    #[allow(unsafe_code)]
    if unsafe { libc::statvfs(p.as_ptr(), &mut v) } != 0 {
        return None;
    }
    volume_of(v.f_bavail, v.f_blocks, v.f_frsize as u64)
}

/// A volume's (free, size) in bytes from statvfs's blocks; None for a volume of no size (a
/// filesystem with no statfs, as some FUSE ones: taken as 0 bytes free, it closed the write
/// gate for good, found by the Jepsen suite on LazyFS).
pub fn volume_of(avail: u64, blocks: u64, unit: u64) -> Option<(u64, u64)> {
    let bytes = |blocks: u64| blocks.saturating_mul(unit);
    (blocks > 0).then(|| (bytes(avail), bytes(blocks)))
}

/// Whether `path` is on a dm-crypt device, or on a device stacked on such, by the sysfs at
/// `sys`: the block device it is on (`dev/block/<major>:<minor>`) has a `dm/uuid` that starts
/// `CRYPT-` (LUKS1, LUKS2 and plain dm-crypt), or it has `slaves` and every one of them is
/// so, down the stack: a device on several (RAID, an LVM volume over disks) writes to each.
/// A file system on no block device (tmpfs, overlay, btrfs' anonymous ids) is not, nor is a
/// device whose `slaves` do not read.
///
/// Best effort: the `CRYPT-` uuid is what cryptsetup names its devices, not the device's
/// target, which sysfs does not show (`dmsetup table` reads it, as root): `dmsetup create
/// --uuid CRYPT-x` over a plain disk passes. It guards against a node started on the wrong
/// volume, not against whoever is root on the machine.
pub fn encrypted_volume(sys: &std::path::Path, path: &std::path::Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let dev = std::fs::metadata(path)?.dev();
    let (major, minor) = (libc::major(dev), libc::minor(dev));
    Ok(crypt_below(
        &sys.join(format!("dev/block/{major}:{minor}")),
        0,
    ))
}

/// `encrypted_volume` for the device at `dir`, `depth` layers down (8 at most).
fn crypt_below(dir: &std::path::Path, depth: u32) -> bool {
    let uuid = std::fs::read_to_string(dir.join("dm/uuid")).unwrap_or_default();
    // every device below, each with dm-crypt on every path down (one plain disk of
    // an aggregate is tenants' bytes in the clear); none, or one that does not read, is not
    let below = || {
        let slaves =
            std::fs::read_dir(dir.join("slaves")).and_then(|d| d.collect::<Result<Vec<_>, _>>());
        slaves.is_ok_and(|s| !s.is_empty() && s.iter().all(|e| crypt_below(&e.path(), depth + 1)))
    };
    uuid.starts_with("CRYPT-") || (depth < 8 && below())
}

/// `encrypted_volume` against a reference, on sysfs trees made up of devices stacked on each
/// other, some dm-crypt; `du` and `volume` of a path gone.
#[cfg(test)]
mod props_volume;
