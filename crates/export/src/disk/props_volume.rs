use super::*;
use proptest::prelude::*;
use std::os::unix::fs::symlink;

proptest! {
    /// Why: an operator sets `require_encrypted_volume` so that no tenant's byte reaches a
    /// disk in the clear. A data directory on a stack of devices with dm-crypt on every
    /// path down is encrypted (LUKS under LVM, LVM under LUKS, an aggregate of encrypted
    /// disks); with a path down that has none, it is not, and the node must not start
    /// there.
    #[test]
    fn a_volume_is_encrypted_exactly_when_dm_crypt_is_below_it(
        crypt in prop::collection::vec(any::<bool>(), 1..6),
        under in prop::collection::vec(prop::collection::vec(any::<bool>(), 6), 6),
    ) {
        let sys = tempfile::tempdir().unwrap();
        let n = crypt.len();
        // device i may sit on any device j > i (a stack, no cycle)
        let on = |i: usize, j: usize| j > i && j < n && under[i][j];
        for (i, c) in crypt.iter().enumerate() {
            let d = sys.path().join(format!("devices/dm-{i}"));
            std::fs::create_dir_all(d.join("dm")).unwrap();
            std::fs::create_dir_all(d.join("slaves")).unwrap();
            let uuid = if *c { "CRYPT-LUKS2-0123-dm" } else { "LVM-abcdef" };
            std::fs::write(d.join("dm/uuid"), format!("{uuid}\n")).unwrap();
            for j in (0..n).filter(|&j| on(i, j)) {
                symlink(format!("../../dm-{j}"), d.join(format!("slaves/dm-{j}"))).unwrap();
            }
        }
        // dm-crypt on every path down: a device on several (an aggregate of disks) is
        // encrypted only if each of them is (one plain disk of an aggregate
        // takes tenants' bytes in the clear)
        fn reference(i: usize, crypt: &[bool], on: &dyn Fn(usize, usize) -> bool) -> bool {
            let below: Vec<usize> = (0..crypt.len()).filter(|&j| on(i, j)).collect();
            crypt[i] || (!below.is_empty() && below.iter().all(|&j| reference(j, crypt, on)))
        }
        // the data directory's own device is device 0
        let data = tempfile::tempdir().unwrap();
        use std::os::unix::fs::MetadataExt;
        let dev = std::fs::metadata(data.path()).unwrap().dev();
        std::fs::create_dir_all(sys.path().join("dev/block")).unwrap();
        let entry = sys.path().join(format!("dev/block/{}:{}", libc::major(dev), libc::minor(dev)));
        symlink("../../devices/dm-0", &entry).unwrap();
        prop_assert_eq!(encrypted_volume(sys.path(), data.path()).unwrap(), reference(0, &crypt, &on));
        // a device with no dm/uuid (a disk, a partition) and nothing below is not
        std::fs::remove_file(&entry).unwrap();
        std::fs::create_dir_all(sys.path().join("devices/sda")).unwrap();
        symlink("../../devices/sda", &entry).unwrap();
        prop_assert!(!encrypted_volume(sys.path(), data.path()).unwrap());
    }
}

/// Why: an aggregate of disks (RAID, an LVM volume over two disks) writes to each. One
/// encrypted disk and one plain one passed the check, and tenants' bytes went to the plain
/// one in the clear: every device below must be encrypted, and a device whose
/// devices below do not read is not.
#[test]
fn an_aggregate_is_encrypted_only_if_every_device_below_it_is() {
    for (below, encrypted) in [
        (vec![true, false], false),
        (vec![true, true], true),
        (vec![], false),
    ] {
        let sys = tempfile::tempdir().unwrap();
        let agg = sys.path().join("devices/md0");
        std::fs::create_dir_all(agg.join("slaves")).unwrap();
        for (i, crypt) in below.iter().enumerate() {
            let d = sys.path().join(format!("devices/dm-{i}"));
            std::fs::create_dir_all(d.join("dm")).unwrap();
            let uuid = if *crypt {
                "CRYPT-LUKS2-0-dm"
            } else {
                "LVM-abc"
            };
            std::fs::write(d.join("dm/uuid"), uuid).unwrap();
            symlink(format!("../../dm-{i}"), agg.join(format!("slaves/dm-{i}"))).unwrap();
        }
        assert_eq!(crypt_below(&agg, 0), encrypted, "{below:?}");
    }
}

/// Why: the walk down a device's stack stops 8 layers below the data directory's device, so
/// a loop of `slaves` links cannot hang a start; dm-crypt 8 layers down is found, 9 is not.
#[test]
fn dm_crypt_is_looked_for_8_layers_down_and_no_further() {
    for (layers, found) in [(8, true), (9, false)] {
        let sys = tempfile::tempdir().unwrap();
        for i in 0..=layers {
            let d = sys.path().join(format!("devices/dm-{i}"));
            std::fs::create_dir_all(d.join("dm")).unwrap();
            std::fs::create_dir_all(d.join("slaves")).unwrap();
            let uuid = if i == layers {
                "CRYPT-LUKS2-0123-dm"
            } else {
                "LVM-abcdef"
            };
            std::fs::write(d.join("dm/uuid"), format!("{uuid}\n")).unwrap();
            if i < layers {
                let below = format!("../../dm-{}", i + 1);
                symlink(below, d.join(format!("slaves/dm-{}", i + 1))).unwrap();
            }
        }
        let data = tempfile::tempdir().unwrap();
        use std::os::unix::fs::MetadataExt;
        let dev = std::fs::metadata(data.path()).unwrap().dev();
        std::fs::create_dir_all(sys.path().join("dev/block")).unwrap();
        let entry = (sys.path()).join(format!(
            "dev/block/{}:{}",
            libc::major(dev),
            libc::minor(dev)
        ));
        symlink("../../devices/dm-0", &entry).unwrap();
        assert_eq!(
            encrypted_volume(sys.path(), data.path()).unwrap(),
            found,
            "{layers} layers"
        );
    }
}

#[test]
fn a_path_gone_since_it_was_listed_holds_nothing_and_has_no_volume() {
    let gone = std::path::Path::new("/nonexistent/leader0");
    assert_eq!(du(gone), 0);
    assert_eq!(volume(gone), None);
}

/// Why (found by the Jepsen suite, jepsen/README.md): a filesystem with no statfs (LazyFS
/// 0.3.0, some FUSE ones) reports a volume of 0 blocks; taken as 0 bytes free it closed the
/// write gate for good. A volume of no size is not known (the gate's disk half then open).
#[test]
fn a_volume_of_no_size_is_not_known() {
    assert_eq!(volume_of(0, 0, 4096), None);
    assert_eq!(volume_of(0, 10, 4096), Some((0, 40960)));
    assert_eq!(volume_of(3, 10, 512), Some((1536, 5120)));
}
