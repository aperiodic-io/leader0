//! The agents' addon to the node (`leader0_node::addon::Addon`): the
//! extents class's rules (`extents`), the event read, forks of owned streams (`fork`), and the
//! export's (`export::Traces`, an `Exporter`'s type: no `dyn`). A binary of the agents' build
//! opens `LocalNode<Agents>` (`Node`); Core's node, `LocalNode<NoAddon>`, refuses each by name.

pub mod export;
pub mod extents;
pub mod fork;
#[cfg(test)]
mod test_util;

use anyhow::Result;
use bytes::Bytes;
use leader0_node::addon::{Addon, Cut};
use leader0_node::node::{LocalNode, NodeConfig};
use leader0_node::owner::ForkHost;
use leader0_node::proto::{Batch, LogId, OwnerCode};
use leader0_node::store::Store;
use leader0_wire_agents::fork::ForkRefused;

/// The agents' addon: the node of their build is `LocalNode<Agents>` (`Node`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Agents;

/// The agents' build's node.
pub type Node = LocalNode<Agents>;

impl Addon for Agents {
    const ON: bool = true;
    type Export = export::Traces;

    fn check(cfg: &NodeConfig) -> Result<()> {
        extents::kept_by_age(cfg)?;
        export::check(cfg)
    }

    #[inline]
    fn refuses(node: &Node, batch: &Bytes, now: u64) -> Option<&'static str> {
        extents::refuses(node, batch, now)
    }

    #[inline]
    fn orphan(node: &Node, b: &Batch) -> bool {
        extents::orphan(node, b)
    }

    fn trim(store: &Store, stream: &str, age: u64, now: u64) -> usize {
        extents::trim_arenas(store, stream, age, now)
    }

    fn cut(node: &Node, c: Cut<'_>) -> usize {
        let Cut {
            keep,
            stream,
            cost,
            limit,
            budget,
            next,
            bases,
            min,
        } = c;
        extents::cut_arenas(node, keep, stream, cost, limit, budget, next, bases, min)
    }

    async fn read_event(node: &Node, log: &LogId, seq: u64) -> Result<Result<Vec<u8>, bool>> {
        extents::read(node, log, seq).await
    }

    async fn fork<H: ForkHost>(
        host: &H,
        from: &str,
        at: u64,
        to: &str,
        epoch: u64,
    ) -> Result<(Option<H::Owner>, u64)> {
        fork::fork(host, from, at, to, epoch).await
    }

    fn fork_refused(e: &anyhow::Error) -> Option<(OwnerCode, u64)> {
        Some(match e.downcast_ref::<ForkRefused>()? {
            ForkRefused::NotOwned => (OwnerCode::NotOwned, 0),
            ForkRefused::BeyondEnd(len) => (OwnerCode::BeyondEnd, *len),
            ForkRefused::Conflict => (OwnerCode::Conflict, 0),
            ForkRefused::Exists => (OwnerCode::Exists, 0),
        })
    }
}
