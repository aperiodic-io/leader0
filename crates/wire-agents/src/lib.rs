//! What the agents add to the wire: context extents (`extents`, the
//! codec and what a node and a reader do with a log of its events) and forks of owned streams
//! (`fork`, Core's `leader0_wire::fork` at its old path: a cell forks). Core's `leader0-wire`
//! decodes the extents' request (`Control::ReadEvent`) and a node without the agents' addon refuses it.

pub mod extents;
pub mod fork;
