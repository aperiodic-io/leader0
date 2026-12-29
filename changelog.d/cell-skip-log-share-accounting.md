- The cell does no log-share accounting when no shares are configured: applying an entry is a
  check and a return, where it parsed every op and deserialised every commit. A node that leads
  with nothing refused does not rebuild the group's buffer.
