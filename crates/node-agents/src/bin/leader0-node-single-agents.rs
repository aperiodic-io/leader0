//! The Community node of the agents' build: Core's CLI (`leader0_node::community`) on
//! `LocalNode<Agents>`.

fn main() -> anyhow::Result<()> {
    leader0_node::community::main_as::<leader0_node_agents::Agents>()
}
