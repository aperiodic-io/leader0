- Documented: a reader that starts at time `T` starts at what the cell stamped at or after `T`, by the
  middle of its nodes' clocks. That time can trail a client's clock by about a millisecond on one
  machine, and by more across machines, so a batch sent just after a client read `T` can fall
  before the start. Nothing changed in the nodes or the SDKs.
