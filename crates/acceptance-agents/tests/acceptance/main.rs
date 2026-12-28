//! The agents' acceptance scenarios (features/) against real nodes of the agents' build
//! (`leader0-node-core-agents`, the clustered one, which serves a node alone too) and its gateway
//! (`leader0-gateway-community`), with Core's World and steps (`leader0_acceptance`) and the
//! agents' own beside them. `LEADER0_NODE_BIN` names another node: the scenarios of one node
//! (not `@cluster`) run on `leader0-node-single-agents` too. The build without agents
//! (features/no-agents.feature) is the `leader0-node-mesh` in the target directory.
//!
//! cargo build && cargo build -p leader0-cluster --features agents --bin leader0-node-core-agents --bin leader0-node-mesh
//! cargo test -p leader0-acceptance-agents --test acceptance -- --tags 'not @nightly'
// (it runs on the real clock)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use cucumber::{given, then, when};
use leader0_acceptance::*;
use leader0_client::Producer;
use leader0_client_agents::messages::{Appendable, Deltas};
use leader0_client_agents::{ClientExt, ConsumerExt, ExtentsReader, ExtentsWriter, ProducerExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod a2a;
mod agents;
mod agui;
mod clients;
mod dev;
mod digest;
mod durable_streams;
mod gateway;
mod kafka;
mod kafka_listener;
mod mcp;
mod otlp;
mod owned_http;
mod proxy;
mod router;
mod steps;
mod traces;
mod viewer;

use gateway::*;
use steps::*;

#[tokio::main]
async fn main() {
    const NODE: &str = "LEADER0_NODE_BIN";
    let core_node = repo().join("target/debug/leader0-node-mesh");
    if std::env::var_os(NODE).is_none() {
        // (Core's steps start the node the variable names, else Core's own)
        let agents = core_node.with_file_name("leader0-node-core-agents");
        let mut again = Command::new(std::env::current_exe().unwrap());
        let gateway = core_node.with_file_name("leader0-gateway-community");
        again.args(std::env::args_os().skip(1)).env(NODE, agents);
        again.env("LEADER0_GATEWAY_BIN", gateway);
        panic!("{}", again.exec());
    }
    let suite = Suite {
        core_node,
        community_node: "leader0-node-single-agents",
        class: extents_class,
    };
    let features = concat!(env!("CARGO_MANIFEST_DIR"), "/features");
    leader0_acceptance::run(suite, features).await;
}
