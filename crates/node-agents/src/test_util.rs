//! The tests' helpers (as Core's `node::props_classes`): a node with the agents' addon, its
//! config, and plain writes.

use leader0_node::node::{NodeConfig, StreamConfig};
use leader0_node::proto::{Batch, LogId};
use std::sync::Arc;

/// The node the tests open (`open`): the agents' build's.
pub type Node = crate::Node;

/// A node of `c`, of the agents' build.
pub async fn open(c: NodeConfig) -> Arc<Node> {
    Node::open_as(c).await.unwrap()
}

pub fn config(dir: &tempfile::TempDir, streams: &[(&str, StreamConfig)]) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.path().into(), "tok".into());
    c.segment_size = 16 << 10;
    for (k, s) in streams {
        c.streams.insert(k.to_string(), s.clone());
    }
    c
}

pub fn log(stream: &str) -> LogId {
    LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    }
}

pub async fn write(node: &Arc<Node>, stream: &str, seq: u64, size: usize) {
    let b = Batch::encode(&log(stream), seq, &[(seq, &vec![seq as u8; size][..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
}
