- The positions of reader groups on a node have a bound across all stream names as well as each
  name's: 128 MiB, as the node counts them (twice that with the logs that groups add). A commit
  that would start a position past it is refused, saying so; what is past its age is let go of
  first.
- A cursor read of the newest records that panics fails that read alone: the node goes on serving.
