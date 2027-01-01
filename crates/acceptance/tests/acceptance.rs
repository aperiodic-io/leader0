//! The acceptance scenarios (features/), with the steps of `leader0_acceptance`, against the node
//! that `LEADER0_NODE_BIN` names, else the `leader0-node` in this build's target directory
//! (`scripts/acceptance.py --build` puts there what the scenarios run against: run it again after
//! each change of a node, or a plain `cargo build`, whose node has no test hooks).
//!
//! cargo test -p leader0-acceptance --test acceptance -- --tags 'not @nightly'

#[tokio::main]
async fn main() {
    // (this binary is target/<profile>/deps/acceptance-*: the nodes are in target/<profile>)
    let exe = std::env::current_exe().unwrap();
    let core_node = exe.ancestors().nth(2).unwrap().join("leader0-node");
    assert!(
        std::env::var_os("LEADER0_NODE_BIN").is_some() || core_node.exists(),
        "no {}: run scripts/acceptance.py --build",
        core_node.display()
    );
    let suite = leader0_acceptance::Suite {
        node: core_node.clone(),
        core_node,
        community_node: "leader0-node-single",
        class: |_, _, _, _| {},
    };
    leader0_acceptance::run(suite, "features").await;
}
