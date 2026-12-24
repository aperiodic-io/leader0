- A file store (`file://`) now syncs a directory that another PUT had made but not yet synced
  before it answers, so a power loss cannot lose an object it said it stored. A directory whose
  sync fails takes no more objects until the node restarts.
