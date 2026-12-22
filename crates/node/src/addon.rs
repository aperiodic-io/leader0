//! The hook a build adds to the node (`Addon`), the type parameter of `LocalNode<A>`: what a
//! stream class that sets the reserved field does, and the requests every build decodes but this crate
//! does not serve (`Control::ReadEvent`, `OwnerReq::Fork`). Core's node is `LocalNode<NoAddon>`,
//! whose hooks are constants and no-ops that compile away (`ON` false: each call site is behind
//! it), and it refuses a flagged class and those requests by name ("not in this build"), as a
//! Core node refuses a tenant's command. Static dispatch: a flagged stream's append, read and
//! trim call the addon directly, never through a `dyn`.

use crate::node::{LocalNode, NodeConfig};
use crate::owner::ForkHost;
use crate::proto::{Batch, LogId, OwnerCode};
use crate::store::{Kept, Store};
use anyhow::Result;
use bytes::Bytes;
use std::collections::HashMap;
use std::future::Future;

/// What a build adds to the node. Each function is called only where `ON` holds, for a stream
/// whose class sets the reserved field, or for the request it names.
pub trait Addon:
    Send + Sync + Sized + Clone + Copy + Default + PartialEq + Eq + std::fmt::Debug + 'static
{
    /// Whether the build has one: false, a flagged class and the addon's requests are refused.
    const ON: bool;
    /// The export's addition (`export::Ext`): the node's exporter is `Exporter<Self::Export>`.
    #[cfg(feature = "export")]
    type Export: crate::export::Ext;
    /// Why the node's config is refused, if it is (`LocalNode::open`), past Core's own checks.
    fn check(cfg: &NodeConfig) -> Result<()>;
    /// Why an append to a flagged class is refused before it is stored, if it is.
    fn refuses(node: &LocalNode<Self>, batch: &Bytes, now: u64) -> Option<&'static str>;
    /// Whether this node can never serve `b`, a batch of a flagged class, and so takes no
    /// copy of it (from a client, a peer or repair).
    fn orphan(node: &LocalNode<Self>, b: &Batch) -> bool;
    /// Retention by age of a flagged stream (`age` past `now`): the batches it dropped.
    fn trim(store: &Store, stream: &str, age: u64, now: u64) -> usize;
    /// The size bound's cut of a flagged stream (`LocalNode::fit`): the batches it dropped,
    /// with what `keep` holds of it and `cost` brought up to date.
    fn cut(node: &LocalNode<Self>, cut: Cut<'_>) -> usize;
    /// `Control::ReadEvent`: the event of `log` at `seq` as a reader of its stream reads it.
    /// `Ok(Err(gone))`: none; `gone`, retention took it for good.
    fn read_event(
        node: &LocalNode<Self>,
        log: &LogId,
        seq: u64,
    ) -> impl Future<Output = Result<Result<Vec<u8>, bool>>> + Send;
    /// `OwnerReq::Fork`: owned stream `to` from the first `at` events of `from`, at `epoch`:
    /// its owner (None: the fork was done already, and nothing was copied) and the bytes it
    /// copied. `host`: the owners it asks.
    fn fork<H: ForkHost>(
        host: &H,
        from: &str,
        at: u64,
        to: &str,
        epoch: u64,
    ) -> impl Future<Output = Result<(Option<H::Owner>, u64)>> + Send;
    /// The `OwnerCode` a fork's refusal is answered with (`OwnerResp::Refused`), if `e` is one.
    fn fork_refused(e: &anyhow::Error) -> Option<(OwnerCode, u64)>;
}

/// `Addon::cut`'s arguments: `LocalNode::fit`'s state as it cuts a flagged stream.
pub struct Cut<'a> {
    pub keep: &'a mut HashMap<String, Vec<Kept>>,
    pub stream: &'a str,
    pub cost: &'a mut u64,
    pub limit: u64,
    pub budget: u64,
    pub next: u64,
    pub bases: &'a [u64],
    pub min: u64,
}

/// Core's build: no addon. `ON` is false, so no call site reaches these.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoAddon;

impl Addon for NoAddon {
    const ON: bool = false;
    #[cfg(feature = "export")]
    type Export = crate::export::NoExt;
    #[inline(always)]
    fn check(_: &NodeConfig) -> Result<()> {
        Ok(())
    }
    #[inline(always)]
    fn refuses(_: &LocalNode<Self>, _: &Bytes, _: u64) -> Option<&'static str> {
        None
    }
    #[inline(always)]
    fn orphan(_: &LocalNode<Self>, _: &Batch) -> bool {
        false
    }
    #[inline(always)]
    fn trim(_: &Store, _: &str, _: u64, _: u64) -> usize {
        0
    }
    #[inline(always)]
    fn cut(_: &LocalNode<Self>, _: Cut<'_>) -> usize {
        0
    }
    async fn read_event(_: &LocalNode<Self>, _: &LogId, _: u64) -> Result<Result<Vec<u8>, bool>> {
        anyhow::bail!("an event read is {NOT_IN_BUILD}")
    }
    async fn fork<H: ForkHost>(
        _: &H,
        _: &str,
        _: u64,
        _: &str,
        _: u64,
    ) -> Result<(Option<H::Owner>, u64)> {
        anyhow::bail!("a fork is {NOT_IN_BUILD}")
    }
    #[inline(always)]
    fn fork_refused(_: &anyhow::Error) -> Option<(OwnerCode, u64)> {
        None
    }
}

/// The refusal of a flagged class or a request without an addon (the design notes §4.3).
pub const NOT_IN_BUILD: &str = "not in this build";

#[cfg(test)]
mod props {
    use super::*;

    /// Why: Core's hooks are no-ops a call site never needs (`ON` false): none refuses, trims,
    /// cuts or orphans anything, and the requests an addon serves are refused by name.
    #[tokio::test]
    async fn core_s_hooks_do_nothing_and_refuse_what_an_addon_serves() {
        let d = tempfile::tempdir().unwrap();
        let c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        NoAddon::check(&c).unwrap();
        let node = LocalNode::open(c).await.unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..])]).unwrap();
        assert!(!NoAddon::ON && NoAddon::refuses(&node, &b, 0).is_none());
        assert!(!NoAddon::orphan(&node, &Batch::parse(b).unwrap()));
        assert_eq!(NoAddon::trim(&node.store, "s", 1, 2), 0);
        let (mut keep, mut cost) = (HashMap::new(), 0);
        let cut = Cut {
            keep: &mut keep,
            stream: "s",
            cost: &mut cost,
            limit: 1,
            budget: 1,
            next: 0,
            bases: &[],
            min: 0,
        };
        assert_eq!(NoAddon::cut(&node, cut), 0);
        let e = NoAddon::read_event(&node, &log, 0).await.unwrap_err();
        assert!(e.to_string().contains(NOT_IN_BUILD));
    }
}
