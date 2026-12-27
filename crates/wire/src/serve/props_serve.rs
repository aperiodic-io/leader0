use super::*;
use proptest::prelude::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

proptest! {
    /// Why: a token's prefix is its tenant's boundary (P1: `acme` reached `acme-corp/...`).
    /// A prefix reaches a stream as a reference spells it: the name starts with it, and
    /// the prefix ends in `/` or `.`, or the name ends there or goes on with one. A list
    /// a prefix reaches names only streams it reaches, whatever follows (a list of `acme`
    /// would name `acme-corp`). And a token and a key of the same prefix agree.
    #[test]
    fn a_prefix_reaches_a_stream_only_at_a_boundary(
        prefix in "[a/.-]{0,4}",
        stream in "[a/.-]{0,6}",
        more in "[a/.-]{0,3}",
        read in proptest::bool::ANY,
    ) {
        let sep = |c: Option<char>| matches!(c, Some('/' | '.'));
        let want = stream.starts_with(&prefix)
            && (prefix.is_empty()
                || sep(prefix.chars().last())
                || stream.len() == prefix.len()
                || sep(stream[prefix.len()..].chars().next()));
        prop_assert_eq!(reaches(&prefix, &stream, false), want);
        if reaches(&prefix, &stream, true) {
            let longer = stream.clone() + &more;
            prop_assert!(reaches(&prefix, &longer, false), "{}", longer);
        }
        let t = TokenConfig {
            token: "t".into(),
            prefixes: vec![prefix.clone()],
            read,
            write: true,
            append_bytes_per_s: None,
        };
        let key = Scope { prefix: prefix.clone(), read, write: true, class: Default::default() };
        for need in [Need::Read(&stream), Need::Write(&stream), Need::Reach(&stream), Need::List(&stream)] {
            prop_assert_eq!(t.allows(need), key_allows(&key, need));
        }
        let own = stream.starts_with("__") || stream.starts_with(crate::keys::LEDGER);
        prop_assert_eq!(t.reads(&stream), read && want && !own);
    }
}

/// Why: a prefix that ends in neither `/` nor `.` reached past its name (`acme` reached
/// `acme-corp/...`) and now stops at a boundary (P1): a config that has one is warned of
/// at the start, as what it reaches changed; one that ends in either, or reaches
/// everything (empty), is not.
#[test]
fn a_prefix_that_reaches_past_its_name_is_warned_of() {
    let t = |p: &str| TokenConfig {
        token: "t".into(),
        prefixes: vec![p.into()],
        read: true,
        write: true,
        append_bytes_per_s: None,
    };
    for p in ["acme", "acme/team", "a-"] {
        assert!(open_prefix(p), "{p}");
        let (mine, other) = (format!("{p}/s"), format!("{p}x/s"));
        assert!(
            t(p).reads(&mine) && !t(p).reads(&other),
            "what the warning says"
        );
    }
    for p in ["acme/", "acme.", ""] {
        assert!(!open_prefix(p), "{p}");
    }
    // (warned of at the start, as `NodeConfig::parse` and the gateway's doors do: once, for
    // the one of the two that ends open)
    let warned = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::with_default(Count(warned.clone()), || {
        warn_unbounded(&[t("acme"), t("acme/")])
    });
    assert_eq!(warned.load(Ordering::Relaxed), 1);
}

/// Counts the events logged under it.
struct Count(Arc<AtomicUsize>);

impl tracing::Subscriber for Count {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Why: the owner's own log holds batches no reader is shown yet, so a token that only reads
/// must not fetch it by sequence; a writer's log it may.
#[test]
fn the_owner_s_log_is_fetched_with_write_and_a_writer_s_with_read() {
    let fetch = |writer: &str| Control::FetchLog {
        log: LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        },
        from_seq: 0,
        max_bytes: 1,
        times: false,
        end: None,
    };
    assert_eq!(need(&fetch(OWNER)), Need::Write("s"));
    assert_eq!(need(&fetch("w")), Need::Read("s"));
}

/// Why: a connection's room is what bounds the memory a slow client holds, and a read is
/// counted against it at the most its answer can be, whatever it asks for.
#[test]
fn a_connection_s_room_and_a_read_s_largest_answer() {
    assert_eq!(CONN_OUT_BYTES, 64 << 20);
    let read = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![],
        max_bytes: u32::MAX,
        times: false,
    };
    assert_eq!(answer_bound(&read), MAX_FRAME_BYTES / 2 + MAX_BATCH_BYTES);
}

/// Why: a token with `read` alone reads its prefixes and writes nothing; one with both does
/// both, and neither reaches past its prefixes. Its rate is counted under its digest (sent
/// about the cluster in place of the token): the same for one token, another for another.
#[test]
fn a_token_reads_and_writes_as_it_says_and_is_counted_under_its_digest() {
    let token = |read, write| TokenConfig {
        token: "t".into(),
        prefixes: vec!["acme/".into()],
        read,
        write,
        append_bytes_per_s: None,
    };
    let (reader, writer) = (token(true, false), token(true, true));
    assert!(reader.reads("acme/s") && !reader.writes("acme/s"));
    assert!(writer.reads("acme/s") && writer.writes("acme/s"));
    assert!(!writer.reads("beta/s") && !writer.writes("beta/s"));
    let key = rate_key("secret");
    assert_eq!(key, rate_key("secret"));
    assert_ne!(key, rate_key("other"));
    assert!(!key.contains("secret"), "{key}");
    let hex = key.strip_prefix("token/").unwrap();
    assert!(
        hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
        "{key}"
    );
}

/// Why: a position a scoped token or a key commits names writer logs; one that names a log
/// the stream does not have on its nodes, or any log of a stream with none, is refused, not
/// stored as a reader's place in another stream's logs.
#[test]
fn a_position_names_only_writer_logs_the_stream_has() {
    let has = HashSet::from([("w".to_string(), 1)]);
    let at = |w: &str, e| vec![(w.to_string(), e, 5)];
    assert!(names_its_writers("s", &at("w", 1), &has).is_ok());
    assert!(names_its_writers("s", &at("w", 2), &has).is_err());
    assert!(names_its_writers("s", &[], &HashSet::new()).is_err());
}

#[test]
fn every_request_about_one_stream_needs_that_stream_and_the_others_everything() {
    // Why: a request classified wrongly is a hole in every tenant's wall. Each kind of
    // control request, with what it must need (a new kind does not compile until `need`
    // names it).
    let (s, log) = ("acme/1".to_string(), || LogId {
        stream: "acme/1".into(),
        writer: "w".into(),
        epoch: 1,
    });
    let read = Need::Read("acme/1");
    let cases = [
        (
            Control::Read {
                stream: s.clone(),
                from_time_us: 0,
                limit: 1,
            },
            read,
        ),
        (
            Control::ReadCursor {
                stream: s.clone(),
                cursor: vec![],
                max_bytes: 1,
                times: false,
            },
            read,
        ),
        (
            Control::CursorAt {
                stream: s.clone(),
                time_ms: 0,
                settled: false,
            },
            read,
        ),
        (
            Control::Commit {
                group: "g".into(),
                stream: s.clone(),
                cursor: vec![],
                generation: 0,
                missed: vec![],
            },
            read,
        ),
        (
            Control::Position {
                group: "g".into(),
                stream: s.clone(),
            },
            read,
        ),
        (Control::Latest { stream: s.clone() }, read),
        (Control::Delete { stream: s.clone() }, Need::Write("acme/1")),
        (
            Control::DeleteOwned {
                stream: s.clone(),
                epoch: 1,
            },
            Need::Write("acme/1"),
        ),
        (Control::Nodes { stream: s.clone() }, Need::Reach("acme/1")),
        (
            Control::Streams {
                prefix: s.clone(),
                after: String::new(),
                limit: 1,
                local: false,
                have: None,
            },
            // (a list: every name the prefix can give, at a boundary)
            Need::List("acme/1"),
        ),
        (
            Control::FetchLog {
                log: log(),
                from_seq: 0,
                max_bytes: 1,
                times: false,
                end: None,
            },
            read,
        ),
        (Control::Status, Need::All),
        (Control::Repair, Need::All),
        (Control::Scrub, Need::All),
        (Control::Tenants, Need::All),
        (Control::Scope { token: s.clone() }, Need::All),
        (
            Control::Fetch {
                ids: vec![BatchId {
                    log: log(),
                    first_seq: 0,
                }],
            },
            Need::All,
        ),
        (
            Control::Inventory {
                from: 0,
                max: 1,
                incarnation: 0,
                format: 0,
                asker: 0,
                placement: None,
            },
            Need::All,
        ),
    ];
    for (c, want) in &cases {
        assert_eq!(need(c), *want, "{c:?}");
    }
}

#[test]
fn a_token_reads_and_writes_unless_its_config_says_otherwise() {
    // Why: a config is written by hand. Leaving `read` and `write` out must not make a
    // token that can do nothing.
    let token = |write| TokenConfig {
        token: "t".into(),
        prefixes: vec!["a/".into()],
        read: true,
        write,
        append_bytes_per_s: None,
    };
    let t: TokenConfig = serde_json::from_str(r#"{"token":"t","prefixes":["a/"]}"#).unwrap();
    assert_eq!(t, token(true));
    let t: TokenConfig =
        serde_json::from_str(r#"{"token":"t","prefixes":["a/"],"write":false}"#).unwrap();
    assert_eq!(t, token(false));
}

proptest! {
    /// Why: a tenant's token must reach its own streams and nothing else. Against the rule
    /// spelled out: only a read or a write, only if the token has that, only of a stream
    /// under one of its prefixes, at a boundary (`/`, `.`, the name's end, or a prefix
    /// that ends in one: P1), never of the node's own streams.
    #[test]
    fn a_scoped_token_reaches_only_its_prefixes_to_read_or_write(
        prefixes in prop::collection::vec(prop_oneof!["[a_/]{0,3}", Just("_".to_string()), Just("_usage/".to_string())], 0..4),
        read: bool, write: bool,
        stream in prop_oneof!["[a_/]{0,5}", "_usage/[a/]{0,3}"], kind in 0..4,
    ) {
        let t = TokenConfig { append_bytes_per_s: None, token: "t".into(), prefixes: prefixes.clone(), read, write };
        let under = prefixes.iter().any(|p| {
            stream.len() >= p.len() && stream[..p.len()] == p[..]
                && (p.is_empty() || p.ends_with('/') || stream.len() == p.len() || stream.as_bytes()[p.len()] == b'/')
        });
        // (the node's own streams, and the usage ledgers: an earlier change)
        let own = (stream.len() >= 2 && &stream[..2] == "__") || stream.starts_with("_usage/");
        let (need, want) = match kind {
            0 => (Need::Read(&stream), read && under && !own),
            1 => (Need::Write(&stream), write && under && !own),
            2 => (Need::Reach(&stream), (read || write) && under && !own),
            _ => (Need::All, false),
        };
        prop_assert_eq!(t.allows(need), want);
        if let Some(prefix) = prefixes.first() {
            let s = Scope { prefix: prefix.clone(), read, write, class: Default::default() };
            let one = TokenConfig { prefixes: vec![prefix.clone()], ..t };
            prop_assert_eq!(key_allows(&s, need), one.allows(need));
        }
    }
}

/// Why: what an answer takes of its connection's room before it is read is what the request
/// bounds it to and the one batch that may pass it: a small read that reserved a frame would hold
/// back the others, and one that reserved less than it sends would pass the room.
#[test]
fn a_request_reserves_what_its_answer_may_take() {
    // a small read reserves what it asks for and the one batch that may pass it
    let small = Control::ReadCursor {
        stream: "s".into(),
        cursor: vec![],
        max_bytes: 1000,
        times: false,
    };
    assert_eq!(answer_bound(&small), 1000 + MAX_BATCH_BYTES);
    let commit = Control::Commit {
        group: "g".into(),
        stream: "s".into(),
        cursor: vec![],
        generation: 0,
        missed: vec![],
    };
    assert_eq!(answer_bound(&commit), 0);
    assert_eq!(answer_bound(&Control::Status), MAX_FRAME_BYTES);
    assert_eq!(MAX_HELLO_BYTES, 64 << 10, "far below a frame");
}

/// Why: a door takes from here what it shares with a node, so that it is built, and released,
/// without the node's storage. One that links the node again drags all of it in, and nothing else
/// says so: it compiles either way. (A node its tests or its `testkit` run is not linked: a
/// dev-dependency, or optional. This reads the manifests' own lines: a node reached through another
/// crate is for the check of the adapters' workspace, docs/proposals/one-node-binary.md.)
#[test]
fn the_doors_link_no_node() {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    for door in [
        "gateway",
        "kafka",
        "router",
        "otlp",
        "proxy",
        "durable",
        "agents",
        "cli",
        "gateway-community",
    ] {
        let toml = std::fs::read_to_string(crates.join(door).join("Cargo.toml")).unwrap();
        let (_, deps) = toml.split_once("\n[dependencies]\n").unwrap();
        let deps = deps.split("\n[").next().unwrap();
        let linked: Vec<_> = (deps.lines())
            .filter(|l| {
                ["leader0-node", "leader0-cluster", "leader0-storage"]
                    .iter()
                    .any(|n| l.starts_with(n))
            })
            .filter(|l| !l.contains("optional = true"))
            .collect();
        assert!(linked.is_empty(), "leader0-{door} links a node: {linked:?}");
        // (and whose tests start a node process, crates/testkit, name none at all: PRs 4 and 5 of
        // docs/proposals/one-node-binary.md)
        assert!(
            !toml.contains("leader0-node"),
            "leader0-{door} tests with a node it links"
        );
    }
}

/// Why: Core's acceptance crate is built where no adapter is (the adapters become a workspace of
/// their own, docs/proposals/one-node-binary.md), so their steps and scenarios are not in it.
#[test]
fn cores_acceptance_suite_links_no_adapter() {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let toml = std::fs::read_to_string(crates.join("acceptance/Cargo.toml")).unwrap();
    for door in [
        "gateway", "kafka", "router", "otlp", "proxy", "durable", "agents", "cli",
    ] {
        let named = format!("\nleader0-{door} ");
        assert!(
            !toml.contains(&named),
            "Core's acceptance links leader0-{door}"
        );
    }
}
