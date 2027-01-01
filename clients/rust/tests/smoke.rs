//! Why: the client is of use only if it speaks the protocol of the nodes that run: one event
//! produced through it is read back through it from a node built from this tree.
// (it runs on the real clock: the seam is the crate's own code)
#![allow(clippy::disallowed_methods)]
use leader0_client::testkit::{Cluster, Options};
use leader0_client::{Client, Start};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_produced_is_read_back_from_a_node_built_from_this_tree() {
    let c = tokio::task::spawn_blocking(|| Cluster::new(Options::nodes(1)))
        .await
        .unwrap()
        .unwrap();
    let client = Client::connect(&c.nodes, &c.token).unwrap();
    let mut p = client.producer("smoke", "w1");
    p.send(1, b"id-1", b"hello");
    p.sync().await.unwrap(); // (a flush alone sends it: the polls may all come before it is stored)
    let mut r = client
        .consumer("smoke", "g", Start::Beginning)
        .await
        .unwrap();
    let mut got = vec![];
    for _ in 0..50 {
        got.extend(r.poll(1 << 20).await.unwrap());
        if !got.is_empty() {
            break;
        }
    }
    assert_eq!(got.len(), 1);
    assert_eq!(&got[0].payload[..], b"hello");
}

/// Why: a config the node refuses must fail the test at once with the node's own words, not
/// after the minute a node is given to serve.
#[test]
fn a_node_that_exits_fails_the_cluster_at_once_with_its_log() {
    let t = std::time::Instant::now();
    let e = Cluster::new(Options::nodes(1).set("copy_ratio", serde_json::json!(0.5)))
        .err()
        .expect("a cell refuses copy_ratio")
        .to_string();
    assert!(
        e.contains("exited before it served") && e.contains("copy_ratio"),
        "{e}"
    );
    assert!(
        t.elapsed() < std::time::Duration::from_secs(30),
        "{:?}",
        t.elapsed()
    );
}
