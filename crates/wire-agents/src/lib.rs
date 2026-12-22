//! What the agents add to the wire: context extents (`extents`, the
//! codec and what a node and a reader do with a log of its events) and forks of owned streams
//! (`fork`). Core's `leader0-wire` holds neither: it decodes the requests (`Control::ReadEvent`,
//! `OwnerReq::Fork`) and a node without the agents' addon refuses them.

pub mod extents;
pub mod fork;
