//! The agents' acceptance scenarios (features/) against real nodes of the agents' build
//! (`leader0-node-single-agents`), with Core's World and steps (`leader0_acceptance`) and the
//! agents' own beside them. `LEADER0_NODE_BIN` names another node; the build without agents
//! (features/no-agents.feature) is the `leader0-node` in the target directory.
//!
//! cargo build && cargo test -p leader0-acceptance-agents --test acceptance -- --tags 'not @nightly'
// (it runs on the real clock)
#![allow(clippy::disallowed_methods)]

use bytes::Bytes;
use cucumber::{given, then, when};
use leader0_acceptance::*;
use leader0_client::Producer;
use leader0_client_agents::messages::{Appendable, Deltas};
use leader0_client_agents::{ClientExt, ConsumerExt, ExtentsReader, ExtentsWriter, ProducerExt};
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::{Duration, Instant};

mod agents;
mod steps;

use steps::*;

#[tokio::main]
async fn main() {
    const NODE: &str = "LEADER0_NODE_BIN";
    let core_node = repo().join("target/debug/leader0-node");
    if std::env::var_os(NODE).is_none() {
        // (Core's steps start the node the variable names, else Core's own)
        let agents = core_node.with_file_name("leader0-node-single-agents");
        let mut again = Command::new(std::env::current_exe().unwrap());
        again.args(std::env::args_os().skip(1)).env(NODE, agents);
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
