use super::*;
use leader0_wire::proto::PLACEMENT_SCHEME_OWNED;

/// Why: `init` writes the config a node starts with, from outside the cgroup the node
/// will run in. The budgets the memory plan sizes were written as `init`'s plan (its
/// container's 13.6 GiB: a 1.7 GiB tail cache and requests in flight for a node limited
/// to 256 MiB, killed by the kernel); they are left out, for the node's own start to size.
#[test]
fn a_written_config_leaves_the_planned_budgets_to_the_node_s_start() {
    let mut c = NodeConfig::single(0, "a", "/d".into(), "t".into());
    c.segment_size = 1 << 20;
    let v = c.as_written();
    for k in PLANNED {
        assert!(v.get(k).is_none(), "{k}");
    }
    assert_eq!(v["segment_size"], 1 << 20);
    let back: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!(back.tail_cache_bytes, tail_cache_bytes());
    assert_eq!(back.inflight_bytes, inflight_bytes());
    assert_eq!(back.dedup_max_total_entries, dedup_max_total_entries());
}

/// Why: under a cgroup limit a budget the config leaves unset is a part of the limit (the
/// memory plan, docs/MEMORY.md), and the start says what they come to, warned of when the
/// config's budgets add up to more than the limit; without a limit, the fixed defaults.
#[test]
fn the_memory_plan_takes_its_parts_of_the_limit_and_says_when_they_pass_it() {
    let gib = 1u64 << 30;
    assert_eq!(plan_of(Some(gib), 16, 1 << 30), gib / 16);
    assert_eq!(plan_of(Some(gib), 16, 7), 7, "never past the fixed default");
    assert_eq!(plan_of(None, 16, 7), 7);
    assert_eq!((tenth_of(Some(gib)), tenth_of(None)), (gib / 10, 0));
    let mut c = NodeConfig::single(0, "a", "/d".into(), "t".into());
    c.memory_reserve_bytes = Some(gib / 10);
    c.dedup_window_ms = Some(1000);
    c.dedup_max_total_entries = (gib / 8 / DEDUP_ID_BYTES) as usize;
    (c.tail_cache_bytes, c.inflight_bytes) = ((gib / 16) as usize, (gib / 16) as usize);
    (c.hot_streams_bytes, c.summary_cache_bytes) = (256 << 20, 64 << 20);
    let (said, over) = c.plan_said(Some(gib));
    assert!(!over, "{said}");
    assert!(
        said.contains("limit 1024 MiB; tail cache 64, requests in flight 192"),
        "{said}"
    );
    assert!(
        said.contains("dedup ids 127, write gate reserve 102"),
        "{said}"
    );
    let (said, over) = c.plan_said(Some(gib / 2));
    assert!(over, "{said}");
    assert!(!c.plan_said(None).1);
    c.say_plan();
    c.say_plan_at(Some(gib / 2));
}

fn peer(id: u32) -> PeerConfig {
    PeerConfig {
        id,
        domain: format!("d{id}"),
        addr: format!("tcp://127.0.0.1:{}", 7000 + id).parse().unwrap(),
        group: None,
    }
}

/// Why: one ConfigMap serves a whole StatefulSet: each pod takes its id from its hostname's
/// ordinal, then its own entry of the peer list (its domain), and keeps the others as its
/// peers. A wrong ordinal or entry is a node that answers for another.
#[test]
fn a_member_takes_its_ordinal_and_its_own_entry_of_the_peer_list() {
    assert_eq!(ordinal("leader0-2").unwrap(), 2);
    assert_eq!(ordinal("leader0-node-12").unwrap(), 12);
    assert!(ordinal("leader0").is_err());
    assert!(ordinal("leader0-x").is_err());
    let mut c = NodeConfig::single(0, "", "/tmp/x".into(), "tok".into());
    c.peers = (0..3).map(peer).collect();
    let m = c.clone().for_member(1).unwrap();
    assert_eq!((m.id, m.domain.as_str()), (1, "d1"));
    assert_eq!(m.peers.iter().map(|p| p.id).collect::<Vec<_>>(), [0, 2]);
    assert!(c.for_member(5).is_err(), "not in the list");
}

/// Why: the list places streams by the config's rules: its target copies, and the copies
/// of each stream or class that names them. A rule left out places a class on the wrong
/// number of nodes.
#[test]
fn the_rules_are_the_target_copies_and_each_class_s_own() {
    let mut c = NodeConfig::single(0, "", "/tmp/x".into(), "tok".into());
    c.target_copies = 3;
    let two = StreamConfig {
        copies: Some(2),
        ..Default::default()
    };
    c.streams.insert("acme/*".into(), two);
    c.streams.insert("free".into(), StreamConfig::default());
    let r = c.rules();
    assert_eq!((r.scheme, r.target_copies), (PLACEMENT_SCHEME, 3));
    assert_eq!(r.copies, BTreeMap::from([("acme/*".to_string(), 2)]));
    assert!(r.owned.is_empty());
    // (an owned class: a list of scheme 2, its streams owned by it, the longest class's say)
    let owned = StreamConfig {
        owned: true,
        ..Default::default()
    };
    c.streams.insert("acme/kafka/*".into(), owned);
    let r = c.rules();
    assert_eq!(r.scheme, PLACEMENT_SCHEME_OWNED);
    assert_eq!(
        r.owned,
        BTreeMap::from([("acme/kafka/*".to_string(), true)])
    );
    assert!(owned_by(&r, "acme/kafka/orders/0"));
    assert!(!owned_by(&r, "acme/plain") && !owned_by(&r, "__acme/kafka/x"));
}

/// Why (O3, U6): the PCPK packs store is gone. A config written for it (`packs`, or a
/// class that says `pack`) would start a node that keeps none of it, its classes held on
/// disk or dropped by age with no store: it is refused, naming what to change, never read
/// as a config without it. What asks for nothing (`null`, `pack: false`, as the release
/// before's `init` writes every field) is no store: read as absent.
#[test]
fn a_config_that_still_names_the_packs_store_is_refused_by_name() {
    let v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/x",
        "token": "t", "listen_tcp": null, "peers": []});
    let mut packs = v.clone();
    packs["packs"] = serde_json::json!({ "url": "file:///p" });
    let mut pack = v.clone();
    pack["streams"] = serde_json::json!({ "s/*": { "retention_ms": 1000, "pack": true } });
    let mut none = v.clone();
    none["packs"] = serde_json::Value::Null;
    none["archive"] = serde_json::Value::Null;
    none["streams"] = serde_json::json!({ "s/*": { "retention_ms": 1000, "pack": false } });
    for ok in [&v, &none] {
        let c = NodeConfig::parse(&serde_json::to_vec(ok).unwrap());
        assert!(c.unwrap().object_store.is_none());
    }
    for (c, name) in [(&packs, "packs"), (&pack, "streams.s/*.pack")] {
        let e = NodeConfig::parse(&serde_json::to_vec(c).unwrap());
        let e = format!("{:#}", e.unwrap_err());
        assert!(e.contains(name) && e.contains("object_store"), "{e}");
    }
}

/// Why (U5): `archive` merged into `object_store` two releases ago, and the release before
/// this one read it as its `object_store` for one release; this one refuses it by name, with
/// or without `object_store` beside it, saying what to rename, never starts without the
/// store the operator named (its archive would stop unseen). `null` names no store, as before.
#[test]
fn an_archive_section_is_refused_naming_object_store() {
    let v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/nonexistent/x",
        "token": "t", "listen_tcp": null, "peers": []});
    let a = serde_json::json!({ "url": "file:///s" });
    let parse = |c: &serde_json::Value| NodeConfig::parse(&serde_json::to_vec(c).unwrap());
    for with_store in [false, true] {
        let mut c = v.clone();
        c["archive"] = a.clone();
        if with_store {
            c["object_store"] = a.clone();
        }
        let e = format!("{:#}", parse(&c).unwrap_err());
        assert!(e.contains("archive") && e.contains("object_store"), "{e}");
    }
    let mut none = v;
    none["archive"] = serde_json::Value::Null;
    assert!(parse(&none).unwrap().object_store.is_none());
}

/// Why: the entitlement file is read again every `reload_ms`; a config that leaves it out
/// reads it every minute, not in a loop, and not never. A tenant's audit stream is
/// `<tenant>/_audit`, and is the one `is_audit` knows.
#[test]
fn the_defaults_an_operator_leaves_out_and_the_audit_stream_s_name() {
    let e: EntitlementConfig = serde_json::from_str(r#"{"path": "/e"}"#).unwrap();
    assert_eq!(e.reload_ms, 60_000);
    let audit = leader0_wire::keys::audit_stream("acme");
    assert_eq!(audit, "acme/_audit");
    assert!(leader0_wire::keys::is_audit(audit.as_bytes()));
}

/// Why: one WAL holds every partition of a node, so Redpanda's per-partition 256 KiB of
/// unsynced bytes made a write-caching node fsync every 256 KiB, inline past twice that on
/// the runtime thread: the benchmark's saturation went from 512k to 746k records/s at 16 MiB
/// (the design notes). A config that does not name `flush_bytes` holds 8 MiB.
#[test]
fn a_config_that_does_not_name_flush_bytes_holds_8_mib_unsynced() {
    let json = r#"{"id":0,"domain":"a","data_dir":"/x","token":"t","listen_tcp":null,"peers":[],"flush_delay_ms":100}"#;
    let c: NodeConfig = serde_json::from_str(json).unwrap();
    assert_eq!(c.storage().flush_bytes, 8 << 20);
}

proptest::proptest! {
    /// Why: a config that does not say how many copies takes one rule in both editions, the
    /// lesser of three and the nodes it names (itself and its peers): a lone node could never
    /// meet three, a cluster of two never five. One that says takes what it says, and the
    /// rest of the file reads as it would.
    #[test]
    fn a_config_without_copies_takes_the_lesser_of_three_and_its_nodes(
        peers in 0usize..=5,
        copies in proptest::option::of(1u8..=5),
    ) {
        let mut v = serde_json::json!({"id": 0, "domain": "a", "data_dir": "/x",
            "token": "t", "listen_tcp": null, "segment_size": 4096,
            "peers": (1..=peers).map(|i| serde_json::json!({"id": i, "domain": "b",
                "addr": format!("tcp://127.0.0.1:{}", 9000 + i)})).collect::<Vec<_>>()});
        if let Some(n) = copies {
            v["target_copies"] = n.into();
        }
        let c = NodeConfig::parse(&serde_json::to_vec(&v).unwrap()).unwrap();
        let want = copies.unwrap_or((peers + 1).min(3) as u8);
        proptest::prop_assert_eq!((c.target_copies, c.segment_size), (want, 4096));
        let damaged = NodeConfig::parse(b"{not json");
        proptest::prop_assert!(damaged.is_err());
    }
}

/// Why: a node runs in a cgroup below the root (a pod's, a scenario's): its limit is the
/// lowest of its own and its ancestors', in v2 (`0::<path>`) and in v1 (the memory
/// controller's line, alone or with others); none set, or none found, is no limit.
#[test]
fn a_cgroup_s_limit_is_the_lowest_on_the_way_up_from_the_process_s_own() {
    let root = tempfile::tempdir().unwrap();
    let put = |dir: &str, file: &str, v: &str| {
        let d = root.path().join(dir);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join(file), v).unwrap();
    };
    put("", "memory.max", "max\n");
    put("pod", "memory.max", "1073741824\n");
    put("pod/node", "memory.max", "max\n");
    assert_eq!(limit_in(root.path(), "0::/pod/node\n"), Some(1 << 30));
    put("pod/node", "memory.max", "536870912\n");
    assert_eq!(limit_in(root.path(), "0::/pod/node\n"), Some(512 << 20));
    assert_eq!(
        limit_in(root.path(), "0::/\n"),
        None,
        "the root's: none set"
    );
    put("memory/scenario", "memory.limit_in_bytes", "268435456\n");
    put("memory", "memory.limit_in_bytes", "9223372036854771712\n");
    // (a limit under another controller's path is not the process's)
    put("memory/x", "memory.limit_in_bytes", "1048576\n");
    let v1 = "12:pids:/x\n4:cpu,memory:/scenario\n";
    assert_eq!(limit_in(root.path(), v1), Some(256 << 20));
    assert_eq!(
        limit_in(root.path(), "3:cpu:/x\n"),
        None,
        "no memory controller"
    );
    assert_eq!(limit_in(root.path(), "0::/gone\n"), None);
}
