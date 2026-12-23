- A node that cannot read the whole of what it holds, because a stream's summary or an index does
  not read, says so and does not act on a part of it. It does not record a list of nodes as handed
  off, and looks again on the next pass. A backup fails, a consumer that seeks by time gets an
  error, `status` answers an error, retention of an extents stream trims nothing, a group's lag is
  left out of `/metrics`, and a start stops if it cannot read the deletes or a compacted stream.
- A stream whose summary never reads again keeps no other stream from being uploaded, archived,
  exported or handed off. Each pass names it, and `status` answers with the rest and the reason
  (`unread`).
- A hand-off of an owned stream whose summary does not read is refused. It no longer hands the
  stream's log on as one of which the node holds nothing.
