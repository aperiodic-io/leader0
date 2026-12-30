- The acceptance suite reaps a process it SIGKILLs on a timeout before panicking, in `terminate`
  (a SIGTERM timeout) and in `second_on_one_directory` (a start deadline). Previously the killed
  child was dropped without `wait()`, leaving a zombie process holding a PID slot for the rest of
  the run.
