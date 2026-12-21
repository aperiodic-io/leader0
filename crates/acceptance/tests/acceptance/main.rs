//! The acceptance scenarios (crates/acceptance/features), with this crate's steps, against the
//! `leader0-node` beside the workspace's other binaries (`LEADER0_NODE_BIN` names another).
//!
//! cargo build && cargo test -p leader0-acceptance --test acceptance -- --tags 'not @nightly'

#[tokio::main]
async fn main() {
    let node = std::env::var_os("LEADER0_NODE_BIN").map_or_else(
        || leader0_acceptance::repo().join("target/debug/leader0-node"),
        std::path::PathBuf::from,
    );
    let suite = leader0_acceptance::Suite {
        core_node: node,
        community_node: "leader0-node",
        class: |_, _, _, _| {},
    };
    let features = concat!(env!("CARGO_MANIFEST_DIR"), "/features");
    leader0_acceptance::run(suite, features).await;
}
