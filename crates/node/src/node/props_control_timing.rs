use super::*;

/// Why: an election is two commits of a vote at least, each an fsync of the control
/// plane's log. A config that does not name the timing gets elections long enough for a
/// loaded disk (`consensus::model::a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout`);
/// one that names it gets what it names; and one whose elections are not above its
/// heartbeat, or do not rise, cannot elect a leader that stays, and does not start.
#[tokio::test]
async fn the_control_plane_s_timing_is_the_config_s_and_a_bad_one_is_refused() {
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[]}"#;
    let c: NodeConfig = serde_json::from_str(json).unwrap();
    assert_eq!(
        (c.control_heartbeat_ms, c.control_election_ms),
        (250, (1000, 2000))
    );
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["control_heartbeat_ms"] = 300.into();
    v["control_election_ms"] = serde_json::json!([1500, 3000]);
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!(
        (c.control_heartbeat_ms, c.control_election_ms),
        (300, (1500, 3000))
    );
    let d = tempfile::tempdir().unwrap();
    for (heartbeat, election) in [(300, (300, 600)), (300, (200, 400)), (100, (900, 900))] {
        let mut c = NodeConfig::single(0, "a", d.path().join("n"), "t".into());
        (c.control_heartbeat_ms, c.control_election_ms) = (heartbeat, election);
        let e = LocalNode::open(c).await.err().unwrap().to_string();
        assert!(
            e.contains("control_election_ms") && e.contains("control_heartbeat_ms"),
            "{heartbeat} {election:?}: {e}"
        );
        assert!(
            !d.path().join("n").exists(),
            "a refused start wrote its directory"
        );
    }
}

/// Why: the control plane's voters at a first start are 3 or 5 (`control_voters`): any other
/// count would be a set a majority of which is no better than a smaller one's, or a typo that
/// every node must share. It is refused at the start, before the directory is written; and a
/// node on its own (the Community binary) answers a request for the voters with what it
/// cannot do, as for every request only a cluster keeps.
#[tokio::test]
async fn a_voter_count_other_than_3_or_5_is_refused_and_a_node_alone_has_no_voters() {
    let d = tempfile::tempdir().unwrap();
    for n in [0, 1, 4, 7] {
        let mut c = NodeConfig::single(0, "a", d.path().join("n"), "t".into());
        c.control_voters = Some(n);
        let e = LocalNode::open(c).await.err().unwrap().to_string();
        assert!(
            e.contains(&format!("control_voters {n}: 3 or 5")),
            "{n}: {e}"
        );
        assert!(
            !d.path().join("n").exists(),
            "a refused start wrote its directory"
        );
    }
    let mut c = NodeConfig::single(0, "a", d.path().join("ok"), "t".into());
    c.control_voters = Some(5);
    c.target_copies = 1;
    let node = LocalNode::start(c).await.unwrap();
    let asked = Control::Voters { change: None };
    let body = Bytes::from(serde_json::to_vec(&asked).unwrap());
    let e = node
        .handle(Frame::new(Kind::Control, 1, body), Ident::Client)
        .await;
    let e = e.unwrap_err().to_string();
    assert!(
        e.contains("this node is one node") || e.contains("cluster"),
        "{e}"
    );
    assert_eq!(
        control_edition(&asked),
        Edition::Cluster("the control plane's voters")
    );
}

/// Why: the control plane's voters are on every node's copy of its log, not on a stream's
/// nodes: a request for them is answered by the node asked (`on_its_nodes` None), as a
/// request about one stream is sent to that stream's nodes.
#[test]
fn a_request_for_the_voters_is_answered_by_any_node() {
    assert_eq!(on_its_nodes(&Control::Voters { change: None }), None);
    let floor = Control::Floor { stream: "s".into() };
    assert_eq!(on_its_nodes(&floor), Some("s"));
}
