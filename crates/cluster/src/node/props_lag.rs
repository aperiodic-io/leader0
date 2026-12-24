//! What a node of tenants says of their readers' lag.

use crate::control::test_edition::Tenanted;
use crate::control::{Command, StateOf};
use crate::node::NodeOf;
use crate::proto::{Batch, LogId};

/// Why: a tenant's streams are named by no config, so its readers are counted under its class
/// only if the scrape is told who the tenants are: else each of them has series of its own, a
/// tenant's sessions being any number. Of a stranger's stream they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tenant_s_readers_are_counted_under_its_class() {
    let d = tempfile::tempdir().unwrap();
    let mut c = leader0_node::test_util::single(0, "a", d.path().into(), "t".into());
    c.control = true;
    let node = NodeOf::<Tenanted>::open(c).await.unwrap();
    for stream in ["acme/1", "acme/2", "zed/1"] {
        let log = LogId {
            stream: stream.into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &b"x"[..]), (1, b"y"), (2, b"z")]).unwrap();
        assert!(node.local.append(1, b).await.is_success());
        let at = [(log, 1)].into();
        node.local.commit_position("g", stream, &at).await.unwrap();
    }
    let mut state = StateOf::<Tenanted>::default();
    for id in ["acme", "idle"] {
        state
            .apply(&Command::CreateTenant { id: id.into() })
            .unwrap();
    }
    let now = crate::clock::tokio_now();
    node.plane.confirmed(now, std::sync::Arc::new(state));
    let m = node.local.metrics();
    let lines: Vec<&str> = (m.lines())
        .filter(|l| l.contains("_lag_events{") || l.starts_with("leader0_class_positions{"))
        .collect();
    assert_eq!(
        lines,
        [
            r#"leader0_group_lag_events{group="g",stream="zed/1"} 2"#,
            r#"leader0_class_positions{stream="acme/*"} 2"#,
            r#"leader0_class_lag_events{stream="acme/*"} 4"#,
        ]
    );
}
