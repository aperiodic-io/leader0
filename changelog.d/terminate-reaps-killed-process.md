- The acceptance suite's `terminate` step reaps a process it SIGKILLs on a SIGTERM timeout before
  panicking. Previously the killed child was dropped without `wait()`, leaving a zombie process
  holding a PID slot for the rest of the run.
