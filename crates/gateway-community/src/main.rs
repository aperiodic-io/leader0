#![forbid(unsafe_code)]
//! The Community gateway: the doors with the operator's tokens and no tenancy
//! (`admit::Operator`).

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let operator: leader0_gateway::MakeAdmit =
        |_| std::sync::Arc::new(leader0_gateway::admit::Operator);
    leader0_gateway_community::serve::main("leader0-gateway-community", operator, false).await
}
