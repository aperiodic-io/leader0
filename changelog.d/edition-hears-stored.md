- An edition of the cell hears of each client's batch the log takes (`edition::State::stored`:
  its stream, events, bytes and accept time), once each and on every node alike, never a retry
  nor the cell's own. `State::due` is asked with the leader's clock and the cell's own writer
  (`edition::writer`, the same on each of its nodes and another on any other cell's), and
  `State::wrote` is told the cell's own batch as the log took it. Core's own edition uses none of
  them, so a Core cell is unchanged.
