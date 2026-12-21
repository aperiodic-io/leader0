//! The acceptance scenarios (tests/acceptance/features), with the steps of `leader0_acceptance`
//! (crates/acceptance) and the mesh's own (`mesh`).
//!
//! cargo test -p leader0-cluster --test acceptance -- --tags 'not @nightly'

// (the mesh's steps are registered by being linked in)
mod mesh;

#[tokio::main]
async fn main() {
    let suite = leader0_acceptance::Suite {
        core_node: env!("CARGO_BIN_EXE_leader0-node").into(),
        community_node: "leader0-node-single",
        class: |_, _, _, _| {},
    };
    leader0_acceptance::run(suite, "tests/acceptance/features").await;
}
