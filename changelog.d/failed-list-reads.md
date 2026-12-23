- A node that cannot read the whole of what it holds, because a stream's summary or an index does
  not read, says so and does not act on a part of it. It does not record a list of nodes as handed
  off, and looks again on the next pass. A backup fails, a consumer that seeks by time gets an
  error, `status` answers an error, retention of an extents stream trims nothing, a group's lag is
  left out of `/metrics`, and a start stops if it cannot read the deletes or a compacted stream.
