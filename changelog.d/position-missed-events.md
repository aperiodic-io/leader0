- A Rust consumer that starts again from its group's position delivers the events the group has yet
  to have from any copy of them, also where retention overtook it or it first began inside an
  event of several chunks. The position says what its readers missed; a caller that keeps the
  cursor itself keeps `Consumer::missed` beside it.
- **Breaking:** a reader group's position is stored in format 2. One of an earlier release is
  refused, naming its format: start under another group name. An agent's `Checkpoint` of an
  earlier release is refused too. Nodes and clients say peer protocol 17.
