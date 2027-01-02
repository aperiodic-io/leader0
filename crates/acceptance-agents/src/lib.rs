//! The agents' acceptance steps, beside Core's (`leader0_acceptance`): extents classes and their
//! SDK, forks, appendable messages, the gateway and its doors, the OTLP export, the SDKs' and the
//! Kafka clients'. Each step registers itself with `cucumber` when this crate is linked, so a binary
//! that runs the scenarios (`tests/acceptance/main.rs`, or another build's) has only to link it
//! (`use leader0_acceptance_agents as _;`) and name its `Suite`.
// (it runs on the real clock)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use cucumber::{given, then, when};
use leader0_acceptance::*;
use leader0_client::Producer;
use leader0_client_agents::messages::{Appendable, Deltas};
use leader0_client_agents::{ClientExt, ConsumerExt, ExtentsReader, ExtentsWriter, ProducerExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub mod a2a;
pub mod agents;
pub mod agui;
pub mod clients;
pub mod dev;
pub mod digest;
pub mod durable_streams;
pub mod gateway;
pub mod kafka;
pub mod kafka_listener;
pub mod mcp;
pub mod otlp;
pub mod owned_http;
pub mod proxy;
pub mod router;
pub mod steps;
pub mod traces;
pub mod viewer;

pub use gateway::*;
pub use steps::*;
