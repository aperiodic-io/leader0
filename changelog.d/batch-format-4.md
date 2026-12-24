- **Breaking: batch format 4 and peer protocol 18.** 0.10.0 nodes and SDKs work only with each other.
  A node, a gateway and an SDK refuse an earlier peer protocol by name when the connection opens,
  and refuse batch formats 1 to 3 by name.
- **Breaking: existing data directories do not open.** A node whose log holds an earlier release's
  batches refuses to start, and changes none of it. Start 0.10.0 on empty data directories, and
  give `object_store` an empty prefix: a node takes no chunks of an earlier release's from one.
- A stored batch keeps the dedup key of an event its node dropped as a duplicate (the key's
  bytes, no more), and a Rust or Go consumer's position says which such events it passed over.
