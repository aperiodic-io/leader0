//! The acceptance scenarios (features/), with the steps of `leader0_acceptance`, against the node
//! that `LEADER0_NODE_BIN` names, else the `leader0-node` in this build's target directory
//! (`scripts/acceptance.py --build` puts there what the scenarios run against).
//!
//! cargo test -p leader0-acceptance --test acceptance -- --tags 'not @nightly'

#[tokio::main]
async fn main() {
    // (this binary is target/<profile>/deps/acceptance-*: the nodes are in target/<profile>)
    let exe = std::env::current_exe().unwrap();
    let core_node = exe.ancestors().nth(2).unwrap().join("leader0-node");
    let suite = leader0_acceptance::Suite {
        core_node,
        community_node: "leader0-node-single",
        class: |_, _, _, _| {},
    };
    leader0_acceptance::run(suite, "features").await;
}
