- A cell node whose oldest sealed segment is cut short starts, keeping its vote, and serves what it
  lost from its peers: a start read a vote's record from the segment and failed ("io: failed to
  fill whole buffer") when an election had written one past the cut. A vote is now kept in its
  record's metadata, which the segment's index holds.
- **Breaking: cell disk format 2.** A cell node refuses a data directory of format 1 by name, and
  changes none of it; start it on an empty data directory.
