- A cell has tiered streams. A class with `tier: true` stays in the archive past its age on the disks,
  for good or for `remote_retention_ms`. A cursor reads it from there, byte for byte, on any node, and a
  list names it. Nothing leaves a disk before the archive has it. A delete needs no store, and the
  store loses the stream's packs once it is back. A tiered class needs `object_store`, and takes no
  `extents` or `owned`. `remote_retention_ms` without `tier` is refused. A busy stream's own packs and
  the upload limit are still refused.
- A cell's snapshot format is 29 (28 is read, with no index of the archive), its peers speak 43,
  and its log has op kind 18 (`Indexed`). A node of a release before cannot read what one of this
  release writes.
