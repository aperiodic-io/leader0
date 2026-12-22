//! The mesh's steps, which need the cluster's own code: leader0-cluster's `tests/acceptance/mesh`
//! (its own acceptance test runs them too), linked into this binary.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

#[path = "../../../cluster/tests/acceptance/mesh/archive.rs"]
mod archive;
#[path = "../../../cluster/tests/acceptance/mesh/followed.rs"]
mod followed;
