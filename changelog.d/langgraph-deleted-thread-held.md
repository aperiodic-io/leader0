- The LangGraph checkpoint savers (TypeScript and Python) no longer lose a write when a thread is
  deleted and written again while another process holds it: a stream created again starts its
  offsets again, and that process's records and state record went on the new one where it
  happened to end, so readers opened the thread without what was written to it. Each append is now
  also the next batch of the producer the process read last, which the new stream does not know
  and refuses.
