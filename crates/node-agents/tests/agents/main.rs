//! The agents' integration tests, one binary (each test binary links the whole node: one, not
//! four, on a CI runner's disk).
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]

mod extents;
mod fork;
mod go_fixtures;
mod sdk_model;
