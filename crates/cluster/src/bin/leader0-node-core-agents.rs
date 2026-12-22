//! The clustered node of the agents' build: `leader0-node`'s commands (`leader0_cluster::cli`)
//! on `LocalNode<Agents>`.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> anyhow::Result<()> {
    leader0_cluster::cli::core_as::<leader0_node_agents::Agents>(env!("CARGO_BIN_NAME"))
}
