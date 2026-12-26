- A file store (`file://`) now syncs a directory that another PUT had made but not yet synced
  before it answers, and syncs the directory of what a GET, a list or "already there" found, so a
  power loss cannot take back an object it said it stored. A directory whose sync fails is refused,
  reads included, until the node restarts.
