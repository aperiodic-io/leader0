- The SDKs (Rust, Go, Python, TypeScript) send every request to the node that answered them last,
  and to the next node only when that one fails: no stream is routed by a hash of its name, no
  writer spread by one. A producer asks
  the nodes whom they follow once, at its first append. A group's position is read from one node
  (a cell answers it after a barrier with its leader). A poll, `latest`, the end and a start at a
  time still hear from two nodes of three, as a cell's follower may trail its leader. Reads
  through any node see every acknowledged write.
- **Breaking:** a consumer keeps no record of what it missed: `Consumer::missed`,
  `Consumer::set_missed` and `Client::commit_missed` (Rust) and `Consumer.Missed`,
  `Consumer.SetMissed` (Go) are gone; a commit sends no `missed`, which a cell never stored.
