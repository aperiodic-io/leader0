- A delete sent just after a node's disk filled could wait out that node's lease, up to 3 s, longer
  than a client waits. A node that takes no more entries now drops its lease at once: it refuses
  reads as behind right away, not 3 s later.
