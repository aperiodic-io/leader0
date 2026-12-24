- `/metrics` no longer walks every reader's position, nor reads back every idle stream that has one
  and no class: the node keeps the counts as positions are committed and batches land.
  `leader0_class_lag_events` now counts the lag on streams out of RAM too, and no lag metric counts
  a writer log that retention took whole and a checkpoint retired, or one a position has folded. Of the positions on
  streams no class covers, 1,000 have series of their own (the config's streams first); the rest are
  in `leader0_unnamed_positions` and `leader0_unnamed_lag_events`.
