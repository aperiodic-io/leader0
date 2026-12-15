//! The clock the crate reads: the one place it calls `Instant::now` and the like (clippy.toml
//! refuses them everywhere else), and so the seam a deterministic simulator replaces.
#![allow(clippy::disallowed_methods)]

use std::time::SystemTime;

/// Tokio's clock: a group member's session deadline and a request's, which a paused test
/// clock (`tokio::time::pause`) moves.
pub fn now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}

pub fn system_now() -> SystemTime {
    SystemTime::now()
}
