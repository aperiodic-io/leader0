//! The steps that need the cluster's own code (the archive's pack index and chunks), built on
//! `leader0_acceptance`'s World.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

mod archive;
mod followed;
mod groups;
mod rebalance;
mod settled;
