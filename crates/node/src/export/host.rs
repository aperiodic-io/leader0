//! What writing a table asks of the node it runs in. The reading side (the logs, the dedup ids'
//! list) stays in the node; commits, deletes, retention and compaction ask it through `Host`.

use super::{Exporter, Ext, Row, State};
use crate::addon::Addon;
use crate::node::LocalNode;
use anyhow::Result;
use std::future::Future;

pub trait Host: Send + Sync {
    /// The node's id, in the names of the files it merges.
    fn id(&self) -> u32;
    /// The epoch the node has `stream` deleted below (0: never).
    fn deleted_below(&self, stream: &str) -> u64;
    /// How long the class of `stream` keeps its rows (`remote_retention_ms`; None: for ever).
    fn keeps_ms(&self, stream: &str) -> Option<u64>;
    /// Keeps the dedup ids of the rows a commit of `st` writes, durable before it is sent.
    fn record<'r, X: Ext>(
        &self,
        x: &Exporter<X>,
        st: &mut State<X>,
        rows: Vec<&'r Row>,
    ) -> impl Future<Output = Result<()>> + Send;
}

impl<A: Addon> Host for LocalNode<A> {
    fn id(&self) -> u32 {
        self.cfg.id
    }

    fn deleted_below(&self, stream: &str) -> u64 {
        self.store.floor(stream)
    }

    fn keeps_ms(&self, stream: &str) -> Option<u64> {
        self.class(stream).and_then(|c| c.1.remote_retention_ms)
    }

    async fn record<'r, X: Ext>(
        &self,
        x: &Exporter<X>,
        st: &mut State<X>,
        rows: Vec<&'r Row>,
    ) -> Result<()> {
        x.record(self, st, rows.into_iter()).await
    }
}

impl<H: Host> Host for std::sync::Arc<H> {
    fn id(&self) -> u32 {
        (**self).id()
    }

    fn deleted_below(&self, stream: &str) -> u64 {
        (**self).deleted_below(stream)
    }

    fn keeps_ms(&self, stream: &str) -> Option<u64> {
        (**self).keeps_ms(stream)
    }

    fn record<'r, X: Ext>(
        &self,
        x: &Exporter<X>,
        st: &mut State<X>,
        rows: Vec<&'r Row>,
    ) -> impl Future<Output = Result<()>> + Send {
        (**self).record(x, st, rows)
    }
}
