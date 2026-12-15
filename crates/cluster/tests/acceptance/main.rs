//! Core's acceptance scenarios (tests/acceptance/features), with the steps of
//! `leader0_cluster::acceptance` (tests/acceptance/lib.rs).
//!
//! cargo test -p leader0-cluster --test acceptance -- --tags 'not @nightly'

#[tokio::main]
async fn main() {
    let suite = leader0_cluster::acceptance::Suite {
        core_node: env!("CARGO_BIN_EXE_leader0-node").into(),
        community_node: "leader0-node-community",
        class: |_, _, _, _| {},
    };
    leader0_cluster::acceptance::run(suite, "tests/acceptance/features").await;
}
