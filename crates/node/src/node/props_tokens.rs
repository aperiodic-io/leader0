// Most of these tests are of the Enterprise edition; its helpers go unused without it.
#![cfg_attr(not(feature = "enterprise"), allow(dead_code, unused_imports))]

use super::*;

use proptest::prelude::*;

fn token(token: &str, prefixes: &[&str], read: bool, write: bool) -> TokenConfig {
    TokenConfig {
        token: token.into(),
        prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
        read,
        write,
        append_bytes_per_s: None,
    }
}

#[test]
fn a_config_from_before_the_scoped_tokens_still_reads() {
    // Why: a node config from before tokens must still load.
    let c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
    let mut v = serde_json::to_value(&c).unwrap();
    for field in ["tokens", "peer_token"] {
        assert!(v.as_object_mut().unwrap().remove(field).is_some());
    }
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!((c.tokens, c.peer_token), (vec![], None));
}

/// A label's value as a Prometheus parser reads it back, and what follows its closing quote.
fn unescape(s: &str) -> Option<(String, &str)> {
    let (mut out, mut it) = (String::new(), s.char_indices());
    while let Some((i, c)) = it.next() {
        match c {
            '"' => return Some((out, &s[i + 1..])),
            '\\' => out.push(match it.next()?.1 {
                'n' => '\n',
                c @ ('\\' | '"') => c,
                _ => return None,
            }),
            '\n' => return None,
            c => out.push(c),
        }
    }
    None
}

proptest! {
    /// Why: a reader group's name is a tenant's to choose, and it is a label in `/metrics`,
    /// which every tenant's operator reads. Whatever the name, the label reads back as
    /// that name and the line ends where it should: a quote or a newline in a name must
    /// not end the label and start a series of the tenant's own making.
    #[test]
    fn a_label_reads_back_as_the_name_it_was_given(name in "[a\"\\\\\n}{ =1]{0,12}") {
        let line = format!("m{{l=\"{}\"}} 1", label(&name));
        prop_assert!(!line.contains('\n'), "one line");
        let (got, rest) = unescape(line.strip_prefix("m{l=\"").unwrap()).unwrap();
        prop_assert_eq!((got.as_str(), rest), (name.as_str(), "} 1"));
    }
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_commit_leaves_no_hole_in_the_node_s_log_of_positions() {
    // Why: the node numbers its own commits. A commit refused after its number was taken
    // left a sequence nobody wrote: every live feed of that log then held each later
    // commit for ever, waiting for it, and repair fetched the log again at every pass.
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(alone(d.path())).await.unwrap();
    assert!(
        append(&node, Ident::Client, batch("acme/1", 0))
            .await
            .is_success()
    );
    let c = || cursor_of("acme/1", "w", 1, 1);
    let huge: WireCursor = (0..40_000).map(|i| ("w".repeat(250), i, 1)).collect();
    assert!(
        commit(&node, Ident::Client, "g", &"s".repeat(2_000), c())
            .await
            .is_err()
    );
    assert!(
        commit(&node, Ident::Client, "g", "acme/1", huge)
            .await
            .is_err()
    );
    commit(&node, Ident::Client, "g", "acme/1", c())
        .await
        .unwrap();
    commit(&node, Ident::Client, "h", "acme/1", c())
        .await
        .unwrap();
    let f = node.store.frontier(&node.pos_log);
    assert_eq!(
        (f.contiguous, f.high),
        (2, 2),
        "two commits, numbered 0 and 1"
    );
}

fn config(dir: &std::path::Path, peer_token: Option<&str>) -> NodeConfig {
    let mut c = NodeConfig::single(0, "a", dir.into(), "admin".into());
    c.peer_token = peer_token.map(Into::into);
    c.tokens = vec![
        token("acme", &["acme/"], true, true),
        token("reader", &["acme/", "beta/"], true, false),
    ];
    c.peers = vec![PeerConfig {
        id: 1,
        domain: "b".into(),
        addr: "tcp://127.0.0.1:1".parse().unwrap(),
        group: None,
    }];
    c.rpc_timeout_ms = 50; // nobody listens there
    c
}

fn batch(stream: &str, seq: u64) -> Bytes {
    let log = LogId {
        stream: stream.into(),
        writer: "w".into(),
        epoch: 1,
    };
    Batch::encode(&log, seq, &[(seq, b"x")]).unwrap()
}

async fn append(node: &Arc<Node>, ident: Ident, batch: Bytes) -> Ack {
    let f = Frame::new(Kind::Append, 1, encode_append(1, &batch));
    parse_frame_ack(&node.handle(f, ident).await.unwrap()).unwrap()
}

async fn control(node: &Arc<Node>, ident: Ident, c: &Control) -> Result<Frame> {
    let body = Bytes::from(serde_json::to_vec(c).unwrap());
    node.handle(Frame::new(Kind::Control, 1, body), ident).await
}

/// The tokens' node with no peer: what it commits is acknowledged by itself.
fn alone(dir: &std::path::Path) -> NodeConfig {
    let mut c = config(dir, Some("peers"));
    c.peers = vec![];
    c
}

fn cursor_of(stream: &str, writer: &str, epoch: u64, next: u64) -> WireCursor {
    let _ = stream;
    vec![(writer.into(), epoch, next)]
}

async fn commit(
    node: &Arc<Node>,
    ident: Ident,
    group: &str,
    stream: &str,
    c: WireCursor,
) -> Result<Frame> {
    let c = Control::Commit {
        group: group.into(),
        stream: stream.into(),
        cursor: c,
        generation: 0,
        missed: vec![],
    };
    control(node, ident, &c).await
}

/// Why: a node with no peers takes nothing that only a peer sends, from any token (a client that
/// sent one would have it fan out nowhere, or be answered for a cell), and a token that may only
/// read commits a position of its stream only of the writers that stream has here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lone_node_refuses_a_peer_s_requests_and_a_reader_commits_only_its_writers() {
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(alone(d.path())).await.unwrap();
    let refused = |f: Result<Frame>| format!("{:#}", f.err().unwrap());
    for kind in [Kind::Replicate, Kind::ReplicateTimed, Kind::Raft] {
        let e = refused(
            node.handle(Frame::new(kind, 1, Bytes::new()), Ident::Client)
                .await,
        );
        assert!(e.contains("no peers"), "{kind:?}: {e}");
    }
    let own = serde_json::json!({"op": "own", "stream": "acme/1", "epoch": 1, "log": []});
    let own: Control = serde_json::from_value(own).unwrap();
    let peer = encode_owner(&OwnerReq::Peer { own }, &[]);
    let e = refused(
        node.handle(Frame::new(Kind::Owner, 1, peer), Ident::Client)
            .await,
    );
    assert!(e.contains("no peers"), "{e}");
    let asked = Control::Suspension {
        prefix: "acme/".into(),
        token: 1,
    };
    let e = refused(control(&node, Ident::Client, &asked).await);
    assert!(e.contains("this node is one node"), "{e}");
    let ack = append(&node, Ident::Client, batch("acme/1", 0)).await;
    assert!(ack.is_success());
    let reader = Ident::Scoped(1);
    commit(&node, reader, "g", "acme/1", cursor_of("acme/1", "w", 1, 1))
        .await
        .unwrap();
    let other = commit(&node, reader, "g", "acme/1", cursor_of("acme/1", "v", 1, 1));
    assert!(other.await.is_err());
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scoped_token_that_is_another_token_is_refused_at_the_open() {
    // Why: a tenant's token equal to the unscoped or the peers' token would be read as
    // that one, or the other way round: not confined, or not working.
    let d = tempfile::tempdir().unwrap();
    for (dup, why) in [
        ("admin", "twice"),
        ("peers", "twice"),
        ("acme", "twice"),
        ("", "empty"),
    ] {
        let mut c = config(d.path(), Some("peers"));
        c.tokens.push(token(dup, &["x/"], true, true));
        let e = Node::open(c).await.err().unwrap().to_string();
        assert!(e.contains(why), "{dup:?}: {e}");
    }
    Node::open(config(d.path(), Some("peers"))).await.unwrap();
}

#[cfg(feature = "enterprise")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_config_that_would_not_confine_a_token_is_refused_at_the_open() {
    // Why: a config is written by hand, and its mistakes must fail closed. Each of these
    // read as a working config and gave a token, or anyone, more than was meant.
    let d = tempfile::tempdir().unwrap();
    let base = || config(d.path(), Some("peers"));
    type Change = Box<dyn Fn(&mut NodeConfig)>;
    let cases: Vec<(&str, Change)> = vec![
        (
            "an empty peers' token: anyone is a peer",
            Box::new(|c| c.peer_token = Some(String::new())),
        ),
        (
            "the peers' token is the clients': no separation",
            Box::new(|c| c.peer_token = Some(c.token.clone())),
        ),
        (
            "scoped tokens and no peers' token: the unscoped one makes a peer",
            Box::new(|c| c.peer_token = None),
        ),
        (
            "an empty unscoped token",
            Box::new(|c| c.token = String::new()),
        ),
        (
            "an empty prefix: every stream",
            Box::new(|c| c.tokens[0].prefixes = vec![String::new()]),
        ),
        (
            "a prefix that reaches the usage ledgers: every tenant's meter",
            Box::new(|c| c.tokens[0].prefixes = vec!["_".into()]),
        ),
        (
            "a prefix under the usage ledgers",
            Box::new(|c| c.tokens[0].prefixes = vec!["_usage/acme/".into()]),
        ),
    ];
    for (why, change) in cases {
        let mut c = base();
        change(&mut c);
        assert!(Node::open(c).await.is_err(), "{why}");
    }
    // a field's name mistyped: not a token that reads and writes after all
    let typo = r#"{"token":"t","prefixes":["a/"],"writes":false}"#;
    assert!(serde_json::from_str::<TokenConfig>(typo).is_err());
    // without scoped tokens the one shared token is the peers' too, as before
    let mut c = base();
    (c.tokens, c.peer_token) = (vec![], None);
    Node::open(c).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_hello_makes_a_peer() {
    // Why: a node has no peers. A hello that names a node, with any token, is refused: a
    // peer's connection passes checks a client's does not.
    let d = tempfile::tempdir().unwrap();
    let node = Node::open(alone(d.path())).await.unwrap();
    for token in ["admin", "peers", "acme"] {
        for id in [1, 2] {
            let hello = format!(r#"{{"token":"{token}","node_id":{id}}}"#);
            assert!(node.authenticate(hello.as_bytes()).is_err(), "{hello}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_config_of_keys_of_nodes_is_refused() {
    // Why: a setting that does nothing must not read as one that guards the node
    let d = tempfile::tempdir().unwrap();
    let cases: [fn(&mut NodeConfig); 2] = [
        |c| c.require_node_keys = true,
        |c| c.node_key = Some("00".repeat(32)),
    ];
    for change in cases {
        let mut c = alone(d.path());
        change(&mut c);
        let e = Node::open(c).await.err().unwrap().to_string();
        assert!(e.contains("this node has no peers"), "{e}");
    }
}
