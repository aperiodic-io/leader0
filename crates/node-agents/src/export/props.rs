//! The agents' export's tests, moved from leader0-node's `export` (`props`, `model_export`), on
//! the agents' node (`N`), whose exporter is `Exporter<Traces>`.

use super::*;
use leader0_node::export::{Ext, Faults, Message, live_files, rows_of, scan, version_of};
use leader0_node::node::NodeConfig;
use leader0_node::store::now_ms;
use leader0_wire_agents::extents::{Encoder, Extents};
use proptest::prelude::*;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// The agents' node, whose exporter is `Exporter<Traces>`.
pub type N = crate::Node;

/// A node of `classes` exporting to `table` (and with an object store at `store`).
async fn open_with(
    data: &std::path::Path,
    table: &std::path::Path,
    store: Option<&std::path::Path>,
    classes: &[(&str, StreamConfig)],
    more: serde_json::Value,
) -> Arc<N> {
    let mut c = NodeConfig::single(0, "a", data.into(), "tok".into());
    c.segment_size = 64 << 10;
    if let Some(store) = store {
        let o = serde_json::json!({ "url": format!("file://{}", store.display()) });
        c.object_store = Some(serde_json::from_value(o).unwrap());
    }
    let mut x = serde_json::json!({
        "url": format!("file://{}", table.display()),
        "max_delay_ms": 0,
        "interval_ms": 60_000,
    });
    for (k, v) in more.as_object().into_iter().flatten() {
        x[k] = v.clone();
    }
    let x: ExportConfig = serde_json::from_value(x).unwrap();
    c.export = Some(x);
    for (k, class) in classes {
        c.streams.insert(k.to_string(), class.clone());
    }
    N::open_as(c).await.unwrap()
}

fn config(l: &Layout) -> ExportConfig {
    let mut c: ExportConfig =
        serde_json::from_value(serde_json::json!({"url": "memory:///"})).unwrap();
    c.hour = l.hour;
    c.key = (l.key.clone()).map(|name| KeyConfig {
        name,
        from: Source::DedupKey,
        hash: None,
    });
    c
}

fn walk(d: &std::path::Path) -> Vec<String> {
    let mut out = vec![];
    for e in std::fs::read_dir(d).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p.display().to_string());
        }
    }
    out
}

const AGE: u64 = 60_000;

/// Why (E2): a column of type `hashes` names rows of a messages table, otel_traces' own: no
/// config takes one and kind otel_traces takes no key or columns of its own;
/// its partitions are the service and the hour.
#[test]
fn otel_traces_fixes_its_key_and_columns() {
    let j = r#"{"url":"memory:///","columns":[{"name":"m","from":"dedup_key","type":"hashes"}]}"#;
    assert!(serde_json::from_str::<ExportConfig>(j).is_err());
    let j = r#"{"url":"memory:///","columns":[{"name":"m","from":{"otlp":"a"},"type":"string"}]}"#;
    assert!(serde_json::from_str::<ExportConfig>(j).is_err());
    let mut o = config(&Layout {
        key: Some("sym".into()),
        hour: false,
    });
    o.kind = ExportKind::Named(KIND.into());
    assert!(
        o.preset::<Traces>().is_err(),
        "an otel_traces table's key and columns are its own"
    );
    let mut o = config(&Layout {
        key: None,
        hour: false,
    });
    o.kind = ExportKind::Named("otel_metrics".into());
    assert!(o.preset::<Traces>().is_err(), "no such kind");
    o.kind = ExportKind::Named(KIND.into());
    // (its config's kind, as written)
    assert_eq!(serde_json::to_value(&o).unwrap()["kind"], "otel_traces");
    o.preset::<Traces>().unwrap();
    o.check().unwrap();
    assert_eq!(o.layout().columns(), ["topic", "service_name", "dt", "hr"]);
}

proptest! {
    /// Why: a log is decoded on what its events say, so every event
    /// the codec stores, whole or the first chunk of a large one, says it, and no plain
    /// event does, nor a damaged head of an encoded one.
    #[test]
    fn an_encoded_event_says_so_and_a_plain_one_does_not(
        events in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..300), 1..6),
        large in any::<bool>(),
        plain in prop::collection::vec(any::<u8>(), 0..64),
        text in ".{0,64}",
        hit in 0usize..7,
    ) {
        let mut enc = Encoder::new(Extents::default());
        let max = if large { 64 } else { leader0_node::chunks::CHUNK_BYTES };
        for (seq, e) in events.iter().enumerate() {
            let stored = enc.encode(seq as u64, e).unwrap();
            let mut chunks = leader0_node::chunks::chunks(&stored, max);
            let first = chunks.next().unwrap();
            prop_assert!(encoded(&first));
            let mut damaged = first.to_vec();
            let i = hit.min(damaged.len() - 1);
            damaged[i] ^= 0x40;
            prop_assert!(!encoded(&damaged) || hit == 2, "{hit}");
            for rest in chunks {
                prop_assert!(!encoded(&rest));
            }
        }
        prop_assert!(!encoded(text.as_bytes()));
        prop_assert!(!encoded(&plain));
        // (an event far from its chain's root: its `back` takes more than a byte)
        for back in [&[0x81, 0x01][..], &[0xff, 0xff, 0x03][..]] {
            let p = [&[leader0_node::chunks::WHOLE, leader0_wire_agents::extents::VERSION][..], back, &[0x28, 0xb5, 0x2f, 0xfd, 0]].concat();
            prop_assert!(encoded(&p), "{back:?}");
        }
    }
}

/// Why: an `otel_traces` table made before E4 (its attributes strings, no
/// messages) is typed otherwise than this export writes, and its columns are fixed: it is
/// refused by what it is and what to do (export to a new url), not as any other mismatch.
#[test]
fn an_otel_traces_table_made_before_e4_is_refused_by_name() {
    let mut o = config(&Layout {
        key: None,
        hour: false,
    });
    o.kind = ExportKind::Named(KIND.into());
    o.preset::<Traces>().unwrap();
    let mut table = Table {
        layout: Some(o.layout()),
        schema: Some(o.schema_string()),
        ..Table::default()
    };
    assert!(fits(&o, &table).and_then(|_| o.fits(&table)).is_ok());
    let mut e3 = o.clone();
    (e3.columns.iter_mut())
        .filter(|c| c.name.ends_with("_attributes"))
        .for_each(|c| c.kind = Kind::String);
    table.schema = Some(e3.schema_string());
    let e = format!(
        "{:#}",
        fits(&o, &table).and_then(|_| o.fits(&table)).unwrap_err()
    );
    assert!(e.contains("before E4") && e.contains("new url"), "{e}");
    for other in ["{}", "not json"] {
        table.schema = Some(other.into());
        let e = format!(
            "{:#}",
            fits(&o, &table).and_then(|_| o.fits(&table)).unwrap_err()
        );
        assert!(e.contains("typed otherwise"), "{e}");
    }
}

proptest! {
    /// Why (E5): a message is named by its hash, of its role and content: the same role
    /// and content (whatever its keys' order, or sent as a string of it) one hash, another
    /// role or content another, so a conversation's repeated history is one row its spans
    /// name; its content is the message less its role.
    #[test]
    fn a_message_is_named_by_its_role_and_content(role in "[a-z]{0,6}", other in "[a-z]{0,6}", text in ".{0,20}", more in ".{0,20}") {
        let m = |r: &str, t: &str| serde_json::json!({"role": r, "parts": [{"type": "text", "content": t}]});
        let a = messages(&serde_json::json!([m(&role, &text)]));
        prop_assert_eq!(a.len(), 1);
        prop_assert_eq!(a[0].role.as_deref(), Some(role.as_str()));
        let sent = serde_json::Value::String(serde_json::json!([m(&role, &text)]).to_string());
        prop_assert_eq!(&messages(&sent), &a);
        let reordered: serde_json::Value = serde_json::from_str(&format!(
            r#"[{{"parts":[{{"content":{},"type":"text"}}],"role":{}}}]"#,
            serde_json::Value::from(text.clone()), serde_json::Value::from(role.clone()),
        )).unwrap();
        prop_assert_eq!(messages(&reordered)[0].hash, a[0].hash);
        prop_assert_eq!(messages(&serde_json::json!([m(&other, &text)]))[0].hash == a[0].hash, other == role);
        prop_assert_eq!(messages(&serde_json::json!([m(&role, &more)]))[0].hash == a[0].hash, more == text);
        let content: serde_json::Value = serde_json::from_str(&a[0].content).unwrap();
        prop_assert_eq!(content, serde_json::json!({"parts": [{"type": "text", "content": text}]}));
        // (a role cut into the content names another message)
        prop_assert_ne!(hash_of(Some("ab"), "c"), hash_of(Some("a"), "bc"));
        // (a role of another type, null, none and the empty one are four
        // messages, a role not a string kept in the content)
        let one = |m: serde_json::Value| messages(&serde_json::json!([m])).remove(0);
        let roles = [
            one(serde_json::json!({ "content": "x" })),
            one(serde_json::json!({ "role": "", "content": "x" })),
            one(serde_json::json!({ "role": null, "content": "x" })),
            one(serde_json::json!({ "role": 1, "content": "x" })),
            one(serde_json::json!({ "role": "1", "content": "x" })),
        ];
        for (i, a) in roles.iter().enumerate() {
            for b in &roles[i + 1..] {
                prop_assert_ne!(a.hash, b.hash, "{:?} {:?}", a, b);
            }
        }
        prop_assert_eq!((roles[3].role.as_deref(), roles[3].content.as_str()), (None, r#"{"content":"x","role":1}"#));
        // (a message of no object is its text, of no role; a value of no list, none)
        let norole = messages(&serde_json::json!([{ "content": "hi" }]));
        prop_assert_eq!((norole[0].role.as_deref(), norole[0].content.as_str()), (None, r#"{"content":"hi"}"#));
        let bare = messages(&serde_json::json!(["hi"]));
        prop_assert_eq!((bare[0].role.as_deref(), bare[0].content.as_str()), (None, "\"hi\""));
        let none = messages(&serde_json::json!({"role": "user"}));
        prop_assert!(none.is_empty());
        prop_assert!(messages(&serde_json::Value::String("[oops".into())).is_empty());
        prop_assert_eq!(Some(Val::List(<Traces as Ext>::list(&serde_json::json!([m(&role, &text)])))), Some(Val::List(vec![hex(a[0].hash)])));
        prop_assert_eq!(hex(a[0].hash).len(), 32);
    }

    /// Why (E5): a messages file holds its rows as written, and one cut short is refused.
    #[test]
    fn a_messages_file_round_trips_and_a_cut_one_is_refused(rows in prop::collection::vec((any::<u128>(), prop::option::of("[a-z]{0,6}"), ".{0,40}", any::<i64>(), prop::option::of("[a-z0-9-]{0,8}")), 1..20), cut in any::<prop::sample::Index>()) {
        let rows: Vec<Message> = rows.into_iter().map(|(hash, role, content, first_seen_ns, conversation_id)| Message {
            hash, role, content, first_seen_ns, conversation_id,
        }).collect();
        let file = write_messages(&rows).unwrap();
        prop_assert_eq!(messages_of(Bytes::from(file.clone())).unwrap(), rows);
        let i = cut.index(file.len());
        prop_assert!(messages_of(Bytes::from(file[..i].to_vec())).is_err());
    }
}

/// Why (E2): a value from a span the OTLP door stored is its attribute, by its key.
#[test]
fn a_span_s_attribute_is_taken_by_its_key() {
    let doc = serde_json::json!({"attributes": {"service.name": "api", "n": 3}});
    let take = |a: &str| super::take(a, &doc);
    assert_eq!(take("service.name"), Some("api".into()));
    assert_eq!(take("none"), None);
    // (a span stored as version 3 holds the GenAI ones as fields of their own: taken by
    // their attribute's key all the same, E4)
    let v3 = serde_json::json!({"attributes": {"x": 1}, "requestModel": "gpt-5", "inputMessages": [], "inputTokens": 7});
    let take = |a: &str| super::take(a, &v3);
    assert_eq!(take("gen_ai.request.model"), Some("gpt-5".into()));
    assert_eq!(take("gen_ai.usage.input_tokens"), Some(7.into()));
    assert_eq!(take("gen_ai.input.messages"), Some(serde_json::json!([])));
    assert_eq!(take("requestModel"), None);
    assert_eq!(take("x"), Some(1.into()));
}

/// Why (docs/OTLP.md: a column is its stored field): a GenAI attribute the door could not
/// use for a field (empty, or a count that is text) stays among a span's attributes, and the
/// field is another convention's: the column is the field's.
#[test]
fn a_field_the_door_filled_wins_over_an_attribute_it_could_not_use() {
    let doc = serde_json::json!({
        "attributes": {"gen_ai.conversation.id": "", "gen_ai.usage.input_tokens": "99"},
        "conversationId": "s-1", "inputTokens": 11,
    });
    assert_eq!(
        super::take("gen_ai.conversation.id", &doc),
        Some("s-1".into())
    );
    assert_eq!(
        super::take("gen_ai.usage.input_tokens", &doc),
        Some(11.into())
    );
    // (no field: the attribute, as it is)
    let doc = serde_json::json!({"attributes": {"gen_ai.usage.input_tokens": "99"}});
    assert_eq!(
        super::take("gen_ai.usage.input_tokens", &doc),
        Some("99".into())
    );
}

/// Why: a span names its input messages, its output messages, both or neither; each list it
/// names goes to the messages table, and one it does not is no message (E5).
#[test]
fn a_span_s_messages_are_those_of_the_lists_it_names() {
    let mut o = config(&Layout {
        key: None,
        hour: false,
    });
    o.kind = ExportKind::Named(KIND.into());
    o.preset::<Traces>().unwrap();
    let doc = serde_json::json!({"attributes": {
        "gen_ai.input.messages": [{"role": "user", "content": "hi"}],
    }});
    let mut r = Row {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
        seq: 0,
        event_time_us: 0,
        accept_ms: 0,
        key: vec![],
        payload: vec![],
        cols: vec![None; o.columns.len()],
        messages: vec![],
    };
    split(&o, &mut r, Some(&doc));
    let roles: Vec<_> = r.messages.iter().map(|m| m.role.clone()).collect();
    assert_eq!(roles, [Some("user".to_string())]);
    split(&o, &mut r, None);
    assert_eq!(r.messages.len(), 1);
}

/// Why: a `tier: true` trace-codec class's events past the watermark that left the disk
/// are read from `PCAP` (the model's `read_cold`), and decoded: an exporter restarted
/// inside a chain goes back to its reset for the decoder and writes each event once, from
/// its watermark on, as its producer sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tier_session_left_the_disk_exports_from_the_store_from_its_reset() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let class = StreamConfig {
        retention_ms: Some(AGE),
        extents: true,
        tier: true,
        export: true,
        ..Default::default()
    };
    let classes = [("acme/*", class)];
    let open = || {
        open_with(
            data.path(),
            table.path(),
            Some(store.path()),
            &classes,
            serde_json::json!({}),
        )
    };
    let node = open().await;
    let log = LogId {
        stream: "acme/s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut enc = Encoder::new(Extents {
        reset_events: 5,
        ..Default::default()
    });
    let mut sent = vec![];
    let mut append = async |node: &Arc<N>, seqs: std::ops::Range<u64>| {
        for seq in seqs {
            let event = format!(
                "{{\"call\":{seq},\"messages\":\"{}\"}}",
                "x".repeat(seq as usize * 40)
            )
            .into_bytes();
            let stored = enc.encode(seq, &event).unwrap();
            let chunk: Vec<_> =
                leader0_node::chunks::chunks(&stored, leader0_node::chunks::CHUNK_BYTES).collect();
            let b = Batch::encode(&log, seq, &[(seq + 1, &chunk[0][..])]).unwrap();
            assert!(node.append(1, b).await.is_success());
            sent.push(event);
        }
    };
    // (passes inside a chain: the second reads on from where the first left the decoder)
    append(&node, 0..7).await;
    node.export_pass_at(now_ms()).await.unwrap();
    append(&node, 7..9).await;
    node.export_pass_at(now_ms()).await.unwrap();
    append(&node, 9..12).await;
    node.upload_pass().await.unwrap();
    node.apply_retention_at(now_ms() + 2 * AGE).await.unwrap();
    assert!(node.store.trimmed(&log, 11), "off the disk");
    drop(node);
    let node = open().await;
    node.export_pass_at(now_ms()).await.unwrap();
    let url = format!("file://{}", table.path().display());
    let mut rows: Vec<Row> = scan(&url).await.unwrap().into_iter().map(|r| r.1).collect();
    rows.sort_by_key(|r| r.seq);
    let got: Vec<(u64, Vec<u8>)> = rows.into_iter().map(|r| (r.seq, r.payload)).collect();
    let want: Vec<(u64, Vec<u8>)> = sent
        .into_iter()
        .enumerate()
        .map(|(i, e)| (i as u64, e))
        .collect();
    assert!(
        got == want,
        "each event once, decoded: {:?}",
        got.iter().map(|g| g.0).collect::<Vec<_>>()
    );
    assert_eq!(
        node.exporter.as_ref().unwrap().stats.skipped.load(Relaxed),
        0
    );
}

/// Why: the gateway stores every event it writes encoded, whatever
/// its stream's class says; a class without `extents` exported their bytes. A log whose
/// events say they are encoded (`encoded`) is decoded, and a raw log's event that merely
/// begins like one is exported as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_class_without_extents_exports_the_events_the_gateway_stored_encoded() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("acme/*", class)],
        serde_json::json!({}),
    )
    .await;
    let log = |writer: &str| LogId {
        stream: "acme/s".into(),
        writer: writer.into(),
        epoch: 1,
    };
    let mut enc = Encoder::new(Extents::default());
    let mut want = vec![];
    for seq in 0..3u64 {
        let event = format!("{{\"call\":{seq},\"so far\":\"{}\"}}", "x".repeat(64)).into_bytes();
        let stored = enc.encode(seq, &event).unwrap();
        let chunk = leader0_node::chunks::chunks(&stored, leader0_node::chunks::CHUNK_BYTES)
            .next()
            .unwrap()
            .to_vec();
        let b = Batch::encode(&log("gateway"), seq, &[(seq + 1, &chunk[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
        want.push(("gateway".to_string(), event));
    }
    let raw = vec![0, leader0_wire_agents::extents::VERSION, 0, 1, 2, 3, 4, 5];
    let b = Batch::encode(&log("raw"), 0, &[(1, &raw[..])]).unwrap();
    assert!(node.append(1, b).await.is_success());
    want.push(("raw".to_string(), raw));
    node.export_pass_at(now_ms()).await.unwrap();
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    let mut got: Vec<_> = (rows.into_iter())
        .map(|r| ((r.1.writer.clone(), r.1.seq), r.1.payload))
        .collect();
    got.sort();
    let got: Vec<(String, Vec<u8>)> = got.into_iter().map(|((w, _), p)| (w, p)).collect();
    assert!(got == want, "{got:?}");
}

/// Why: an encoded event is small on disk and may be 256 MiB decoded, so a batch of them
/// decoded whole takes a node's memory however little a pass is to hold. A pass decodes up to
/// `target_file_bytes`, commits it, and goes on inside the batch: each event is exported once,
/// as sent, a file about that size at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_that_decodes_past_a_file_s_bytes_is_exported_a_file_at_a_time() {
    const EVENT: usize = 100_000;
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("acme/*", class)],
        serde_json::json!({ "target_file_bytes": 2 * EVENT, "compact_files": 0 }),
    )
    .await;
    let log = LogId {
        stream: "acme/s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    // (chains of four: the pass goes on inside one)
    let mut enc = Encoder::new(Extents {
        reset_events: 4,
        ..Default::default()
    });
    let sent: Vec<Vec<u8>> = (0..12u8).map(|i| vec![b'a' + i; EVENT]).collect();
    let stored: Vec<Vec<u8>> = (sent.iter().enumerate())
        .map(|(i, e)| {
            let e = enc.encode(i as u64, e).unwrap();
            let mut chunks = leader0_node::chunks::chunks(&e, leader0_node::chunks::CHUNK_BYTES);
            chunks.next().unwrap().to_vec()
        })
        .collect();
    let events: Vec<(u64, &[u8])> = stored.iter().map(|e| (1, &e[..])).collect();
    let b = Batch::encode(&log, 0, &events).unwrap();
    assert!(b.len() < EVENT, "small as stored: {}", b.len());
    assert!(node.append(1, b).await.is_success());
    node.export_pass_at(now_ms()).await.unwrap();
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    let mut got: Vec<(u64, Vec<u8>)> = rows.into_iter().map(|r| (r.1.seq, r.1.payload)).collect();
    got.sort();
    assert!(got.iter().map(|g| g.0).eq(0..12), "each event once");
    assert!(got.iter().map(|g| &g.1).eq(&sent), "as sent");
    let mut dirs = vec![table.path().to_path_buf()];
    let mut files = 0;
    while let Some(d) = dirs.pop() {
        for f in std::fs::read_dir(d).unwrap().map(|f| f.unwrap().path()) {
            match f.is_dir() {
                true if !f.ends_with("_delta_log") => dirs.push(f),
                true => {}
                false => files += usize::from(f.extension().is_some_and(|x| x == "parquet")),
            }
        }
    }
    assert_eq!(files, 6, "two events a file");
}

/// Why: a trace-codec event that does not decode is passed over to its log's next reset,
/// and said; the events from there on are exported as sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trace_codec_event_that_does_not_decode_is_passed_over() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        retention_ms: Some(AGE),
        extents: true,
        export: true,
        ..Default::default()
    };
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("acme/*", class)],
        serde_json::json!({}),
    )
    .await;
    let log = LogId {
        stream: "acme/s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let mut enc = Encoder::new(Extents::default());
    let mut sent = vec![];
    for seq in 0..3u64 {
        let event = format!("{{\"call\":{seq}}}").into_bytes();
        let stored = enc.encode(seq, &event).unwrap();
        let mut chunk: Vec<u8> =
            leader0_node::chunks::chunks(&stored, leader0_node::chunks::CHUNK_BYTES)
                .next()
                .unwrap()
                .to_vec();
        if seq == 0 {
            chunk[1] = 9; // (a codec version no reader knows)
            enc = Encoder::new(Extents::default());
        } else {
            sent.push(event);
        }
        let b = Batch::encode(&log, seq, &[(seq + 1, &chunk[..])]).unwrap();
        assert!(node.append(1, b).await.is_success());
    }
    node.export_pass_at(now_ms()).await.unwrap();
    let rows = scan(&format!("file://{}", table.path().display()))
        .await
        .unwrap();
    let mut got: Vec<(u64, Vec<u8>)> = rows.into_iter().map(|r| (r.1.seq, r.1.payload)).collect();
    got.sort();
    let got: Vec<Vec<u8>> = got.into_iter().map(|g| g.1).collect();
    assert!(got == sent, "{} rows", got.len());
}

/// Why (E3): an `otel_traces` table is what an engine asks of spans: partitioned by the
/// span's `service_name` (its resource's) and the hour, a span's fields as typed columns,
/// each file sorted by start and holding a Bloom filter on `trace_id`, so a query by trace
/// id or service reads little. A span stored before resources were kept (version 1) is
/// there too, of no service (Hive's null).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_export_as_an_otel_traces_table() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut class = StreamConfig {
        export: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "kind": "otel_traces" });
    // (the gateway stores spans encoded, as every event it writes: a class of none would
    // export their bytes, every column null)
    let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
    let x = serde_json::json!({ "url": format!("file://{}", table.path().display()), "kind": "otel_traces" });
    c.export = Some(serde_json::from_value(x).unwrap());
    c.streams.insert("acme/*".into(), class.clone());
    let refused = N::open_as(c).await.err().map(|e| format!("{e:#}"));
    assert!(
        refused.as_deref().is_some_and(|e| e.contains("extents")),
        "{refused:?}"
    );
    (class.extents, class.retention_ms) = (true, Some(AGE));
    let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
    let log = LogId {
        stream: "acme/traces/t".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let span = |id: u8, start: u64, service: Option<&str>| {
        let mut s = serde_json::json!({
            "traceId": format!("{id:032x}"), "spanId": format!("{id:016x}"),
            "parentSpanId": "", "name": format!("op{id}"), "kind": 2,
            "startTimeUnixNano": start.to_string(), "endTimeUnixNano": (start + 5).to_string(),
            "status": { "code": 1, "message": "" }, "attributes": { "gen_ai.system": "x" },
        });
        if let Some(service) = service {
            s["version"] = 2.into();
            s["resource"] = serde_json::json!({ "service.name": service, "host": "h" });
        }
        s.to_string().into_bytes()
    };
    // (E4: a span stored as version 3, all it was sent, and a log record beside it)
    let v3 = serde_json::json!({
        "version": 3, "traceId": format!("{:032x}", 4), "spanId": format!("{:016x}", 4),
        "parentSpanId": "", "name": "chat", "kind": 3,
        "startTimeUnixNano": "400", "endTimeUnixNano": "405", "status": { "code": 0, "message": "" },
        "conversationId": "c-1", "requestModel": "gpt-5", "inputTokens": 12,
        "attributes": { "server.address": "api.example.com", "retries": 2 },
        "droppedAttributesCount": 1, "droppedEventsCount": 2, "droppedLinksCount": 3,
        "events": [{ "timeUnixNano": "401", "name": "exception", "attributes": {} }],
        "links": [{ "traceId": format!("{:032x}", 1), "spanId": format!("{:016x}", 1), "attributes": {} }],
        "inputMessages": [{ "role": "user", "parts": [{ "type": "text", "content": "hi" }] }],
        "outputMessages": [],
        "resource": { "service.name": "api" },
    });
    let record = serde_json::json!({
        "version": 3, "signal": "log", "traceId": format!("{:032x}", 4), "spanId": format!("{:016x}", 4),
        "timeUnixNano": "402", "observedTimeUnixNano": "403", "severityNumber": 9, "severityText": "INFO",
        "eventName": "", "body": "slow", "attributes": {}, "droppedAttributesCount": 0,
        "inputMessages": [], "outputMessages": [], "resource": { "service.name": "api" },
    });
    let events = [
        span(1, 300, Some("api")),
        span(2, 100, Some("api")),
        span(3, 200, None),
        v3.to_string().into_bytes(),
        record.to_string().into_bytes(),
    ];
    let mut enc = Encoder::new(Extents::default());
    let stored: Vec<Vec<u8>> = (events.iter().enumerate())
        .map(|(seq, e)| {
            let stored = enc.encode(seq as u64, e).unwrap();
            let mut chunks =
                leader0_node::chunks::chunks(&stored, leader0_node::chunks::CHUNK_BYTES);
            chunks.next().unwrap().to_vec()
        })
        .collect();
    let refs: Vec<(u64, &[u8])> = stored.iter().map(|e| (5, &e[..])).collect();
    assert!(
        node.append(1, Batch::encode(&log, 0, &refs).unwrap())
            .await
            .is_success()
    );
    node.export_pass_at(now_ms()).await.unwrap();
    // (E5: the spans at `<url>/spans`, their messages at `<url>/messages`)
    let rows = scan(&format!("file://{}/spans", table.path().display()))
        .await
        .unwrap();
    let x = node.exporter.as_ref().unwrap();
    let layout = x.cfg().layout();
    assert_eq!(layout.columns(), ["topic", "service_name", "dt", "hr"]);
    let col = |name: &str| x.cfg().columns.iter().position(|c| c.name == name).unwrap();
    let (trace, start) = (col("trace_id"), col("start_time_unix_nano"));
    let mut got: Vec<(Option<String>, Option<Val>, Option<Val>)> = (rows.iter())
        .map(|(p, r)| {
            (
                p.key.clone().unwrap().1,
                r.cols[trace].clone(),
                r.cols[start].clone(),
            )
        })
        .collect();
    got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    let id = |i: u8| Some(Val::Str(format!("{i:032x}")));
    let want = vec![
        (None, id(3), Some(Val::Long(200))),
        (Some("api".into()), id(1), Some(Val::Long(300))),
        (Some("api".into()), id(2), Some(Val::Long(100))),
        (Some("api".into()), id(4), None),
        (Some("api".into()), id(4), Some(Val::Long(400))),
    ];
    assert_eq!(got, want);
    // (E4: every attribute a map, the GenAI ones typed, events, links and messages; a span
    // of version 2 has its GenAI attributes typed too, from its attributes)
    let of = |i: u8, at: Option<i64>, name: &str| {
        let (_, r) = (rows.iter())
            .find(|(_, r)| {
                r.cols[trace] == id(i) && r.cols[start].as_ref().and_then(Val::long) == at
            })
            .unwrap();
        r.cols[col(name)].clone()
    };
    let s = |v: &str| Some(Val::Str(v.into()));
    let map = |kv: &[(&str, &str)]| {
        Some(Val::Map(
            kv.iter()
                .map(|(k, v)| (k.to_string(), Some(v.to_string())))
                .collect(),
        ))
    };
    assert_eq!(
        of(4, Some(400), "span_attributes"),
        map(&[("retries", "2"), ("server.address", "api.example.com")])
    );
    assert_eq!(
        of(4, Some(400), "resource_attributes"),
        map(&[("service.name", "api")])
    );
    assert_eq!(of(4, Some(400), "conversation_id"), s("c-1"));
    assert_eq!(of(4, Some(400), "request_model"), s("gpt-5"));
    assert_eq!(of(4, Some(400), "input_tokens"), Some(Val::Long(12)));
    assert_eq!(of(4, Some(400), "output_tokens"), None);
    assert_eq!(
        of(4, Some(400), "dropped_attributes_count"),
        Some(Val::Long(1))
    );
    assert_eq!(
        (
            of(4, Some(400), "dropped_events_count"),
            of(4, Some(400), "dropped_links_count")
        ),
        (Some(Val::Long(2)), Some(Val::Long(3)))
    );
    let hashes = |v: &serde_json::Value| messages(v).iter().map(|m| hex(m.hash)).collect();
    assert_eq!(
        of(4, Some(400), "input_messages"),
        Some(Val::List(hashes(&v3["inputMessages"])))
    );
    assert_eq!(of(4, Some(400), "output_messages"), Some(Val::List(vec![])));
    assert_eq!(of(4, Some(400), "events"), s(&v3["events"].to_string()));
    assert_eq!(of(4, Some(400), "links"), s(&v3["links"].to_string()));
    assert_eq!(of(4, Some(400), "signal"), None);
    assert_eq!(of(4, None, "signal"), s("log"));
    assert_eq!(of(4, None, "body"), s("slow"));
    assert_eq!(of(4, None, "time_unix_nano"), Some(Val::Long(402)));
    assert_eq!(of(4, None, "severity_text"), s("INFO"));
    assert_eq!(of(1, Some(300), "gen_ai_system"), s("x"));
    assert_eq!(
        of(1, Some(300), "span_attributes"),
        map(&[("gen_ai.system", "x")])
    );
    assert_eq!(of(3, Some(200), "resource_attributes"), None);
    // (each file: sorted by start, a Bloom filter on trace_id)
    for f in walk(table.path())
        .into_iter()
        .filter(|f| f.ends_with(".parquet") && f.contains("/spans/topic="))
    {
        let bytes = Bytes::from(std::fs::read(&f).unwrap());
        let starts: Vec<Option<Val>> = rows_of(bytes.clone())
            .unwrap()
            .into_iter()
            .map(|r| r.cols[start].clone())
            .collect();
        let mut sorted = starts.clone();
        sorted.sort_by_key(|v| v.as_ref().and_then(Val::long));
        assert_eq!(starts, sorted, "{f}");
        let r = SerializedFileReader::new(bytes).unwrap();
        let schema = r.metadata().file_metadata().schema_descr();
        let i = (0..schema.num_columns()).find(|&i| schema.column(i).name() == "trace_id");
        let chunk = r.metadata().row_group(0).column(i.unwrap());
        assert!(
            chunk.bloom_filter_offset().is_some(),
            "{f}: no Bloom filter on trace_id"
        );
    }
}

/// E5's steps (the ExportCompact model's, at one node): a call of the conversation (its
/// history so far as its input, `n` new messages and a reply), a pass, a restart, a pass
/// that fails between the messages' commit and the spans' (`fail_commit`), one that fails
/// mid-compaction, a delete of the conversation's stream.
#[derive(Clone, Debug)]
enum Call {
    Span(u8),
    /// a call sent again: the conversation so far as its input, no reply (every message
    /// known)
    Retry,
    Pass,
    Restart,
    FailCommit,
    FailCompact,
    Delete,
    /// A delete of the calls before one whose span is in the tables, merged with theirs
    LateDelete,
}

fn call() -> impl Strategy<Value = Call> {
    prop_oneof![
        4 => (1u8..3).prop_map(Call::Span),
        1 => Just(Call::Retry),
        3 => Just(Call::Pass),
        1 => Just(Call::Restart),
        1 => Just(Call::FailCommit),
        1 => Just(Call::FailCompact),
        1 => Just(Call::Delete),
        1 => Just(Call::LateDelete),
    ]
}

/// A span the gateway stored (version 3) of conversation `c-1`, call `n`, its messages.
fn call_span(
    n: u64,
    input: &[serde_json::Value],
    output: &[serde_json::Value],
) -> serde_json::Value {
    call_span_of("c-1", n, input, output)
}

fn call_span_of(
    conv: &str,
    n: u64,
    input: &[serde_json::Value],
    output: &[serde_json::Value],
) -> serde_json::Value {
    let start = 1_796_428_800_000_000_000u64 + n * 1000;
    serde_json::json!({
        "version": 3, "traceId": format!("{n:032x}"), "spanId": format!("{n:016x}"),
        "parentSpanId": "", "name": "chat", "kind": 3,
        "startTimeUnixNano": start.to_string(), "endTimeUnixNano": (start + 1).to_string(),
        "status": { "code": 0, "message": "" }, "conversationId": conv,
        "attributes": {}, "droppedAttributesCount": 0, "events": [], "droppedEventsCount": 0,
        "links": [], "droppedLinksCount": 0, "inputMessages": input, "outputMessages": output,
        "resource": { "service.name": "api" }, "future": "kept",
    })
}

/// `spans` appended to `log` as the gateway stores them (trace-codec encoded, a chain of
/// their own), their event times their starts'.
async fn append_spans(node: &Arc<N>, log: &LogId, seq: u64, spans: &[serde_json::Value]) {
    let mut enc = Encoder::new(Extents::default());
    let stored: Vec<(u64, Vec<u8>)> = (spans.iter().enumerate())
        .map(|(i, s)| {
            let start: u64 = s["startTimeUnixNano"].as_str().unwrap().parse().unwrap();
            let e = enc
                .encode(seq + i as u64, s.to_string().as_bytes())
                .unwrap();
            let first = leader0_node::chunks::chunks(&e, leader0_node::chunks::CHUNK_BYTES)
                .next()
                .unwrap();
            (start / 1000, first.to_vec())
        })
        .collect();
    let refs: Vec<(u64, &[u8])> = stored.iter().map(|e| (e.0, &e.1[..])).collect();
    assert!(
        node.append(1, Batch::encode(log, seq, &refs).unwrap())
            .await
            .is_success()
    );
}

async fn open_traces(data: &std::path::Path, table: &std::path::Path) -> Arc<N> {
    let class = StreamConfig {
        export: true,
        extents: true,
        ..Default::default()
    };
    // (`timeout_ms`: as the export model's `config`)
    let more = serde_json::json!({ "kind": "otel_traces", "compact_files": 2, "checkpoint_interval": 2, "compact_grace_ms": 0, "timeout_ms": 120_000 });
    open_with(data, table, None, &[("acme/*", class)], more).await
}

/// The trace tables as a reader finds them: each live span's id and the hashes its input
/// names, and each message by its partition; each message once a partition, and every hash
/// a span names in its partition (the model's `MsgOnce` and `NoDangling`).
async fn trace_tables(
    table: &std::path::Path,
) -> (Vec<(String, Vec<String>)>, HashMap<String, Message>) {
    let url = format!("file://{}", table.display());
    let spans = scan(&format!("{url}/spans")).await.unwrap();
    let msgs = scan_messages(&format!("{url}/messages")).await.unwrap();
    let x = Exporter::<Traces>::open_as(
        &serde_json::from_value(serde_json::json!({ "url": url, "kind": "otel_traces" })).unwrap(),
    )
    .unwrap();
    let col = |name: &str| x.cfg().columns.iter().position(|c| c.name == name).unwrap();
    let mut by: HashMap<(String, String), HashMap<String, Message>> = HashMap::new();
    for (p, m) in msgs {
        assert_eq!(m.conversation_id.as_deref(), p.topic.strip_prefix("acme/"));
        let again = by
            .entry((p.topic.clone(), p.dt.clone()))
            .or_default()
            .insert(hex(m.hash), m);
        assert!(again.is_none(), "a message twice in {p:?}");
    }
    let mut out = vec![];
    let mut all = HashMap::new();
    for (p, r) in spans {
        let Some(Val::Str(id)) = r.cols[col("span_id")].clone() else {
            panic!("{r:?}")
        };
        let Some(Val::List(input)) = r.cols[col("input_messages")].clone() else {
            panic!("{r:?}")
        };
        let Some(Val::List(output)) = r.cols[col("output_messages")].clone() else {
            panic!("{r:?}")
        };
        let part = by.get(&(p.topic.clone(), p.dt.clone()));
        for h in input.iter().chain(&output) {
            let m = part.and_then(|m| m.get(h));
            assert!(
                m.is_some(),
                "span {id} names {h}, no message of its partition"
            );
            all.insert(h.clone(), m.unwrap().clone());
        }
        // (its payload: what no column holds, the messages not among it)
        let rest: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
        assert_eq!(rest, serde_json::json!({ "version": 3, "future": "kept" }));
        out.push((id, input));
    }
    out.sort();
    (out, all)
}

async fn run_traces(steps: Vec<Call>) {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut node = open_traces(data.path(), table.path()).await;
    let (mut history, mut sent, mut n, mut epoch, mut floor) = (vec![], vec![], 0u64, 1u64, 0u64);
    let now = || now_ms();
    let stream = "acme/c-1";
    for s in steps {
        match s {
            Call::LateDelete => {
                (n, epoch) = (n + 1, epoch + 1);
                history = vec![
                    serde_json::json!({ "role": "user", "parts": [{ "type": "text", "content": format!("late {n}") }] }),
                ];
                let log = LogId {
                    stream: stream.into(),
                    writer: format!("w{n}"),
                    epoch,
                };
                append_spans(&node, &log, 0, &[call_span(n, &history, &[])]).await;
                sent.push((epoch, format!("{n:016x}"), history.clone()));
                node.export_pass_at(now()).await.unwrap();
                let (f, at, b) = node.delete_record(stream, &[epoch - 1]).unwrap().unwrap();
                assert!(node.append(1, b).await.is_success());
                node.deleted(stream, f, at);
                floor = f;
            }
            Call::Span(k) => {
                n += 1;
                for i in 0..k {
                    history.push(serde_json::json!({ "role": "user", "parts": [{ "type": "text", "content": format!("ask {n}.{i}") }] }));
                }
                let reply = serde_json::json!({ "role": "assistant", "parts": [{ "type": "text", "content": format!("reply {n}") }] });
                let span = call_span(n, &history, std::slice::from_ref(&reply));
                let log = LogId {
                    stream: stream.into(),
                    writer: format!("w{n}"),
                    epoch,
                };
                append_spans(&node, &log, 0, std::slice::from_ref(&span)).await;
                sent.push((epoch, format!("{n:016x}"), history.clone()));
                history.push(reply);
            }
            Call::Retry => {
                n += 1;
                let span = call_span(n, &history, &[]);
                let log = LogId {
                    stream: stream.into(),
                    writer: format!("w{n}"),
                    epoch,
                };
                append_spans(&node, &log, 0, std::slice::from_ref(&span)).await;
                sent.push((epoch, format!("{n:016x}"), history.clone()));
            }
            Call::Pass => {
                node.export_pass_at(now()).await.unwrap();
                let (got, _) = trace_tables(table.path()).await;
                for (id, _) in &got {
                    assert!(sent.iter().any(|s| s.0 >= floor && &s.1 == id), "{id}");
                }
                assert!(got.windows(2).all(|w| w[0].0 != w[1].0), "a span twice");
            }
            Call::Restart => {
                drop(node);
                node = open_traces(data.path(), table.path()).await;
            }
            Call::FailCommit | Call::FailCompact => {
                let x = node.exporter.as_ref().unwrap();
                let fail = matches!(s, Call::FailCommit);
                (x.faults.lock().fail_commit, x.faults.lock().fail_compact) = (fail, !fail);
                let _ = node.export_pass_at(now()).await;
                *x.faults.lock() = Faults::default();
            }
            Call::Delete => {
                let f = node.delete_stream(stream).await.unwrap();
                if f > 0 {
                    (floor, epoch) = (f, f);
                }
            }
        }
    }
    node.export_pass_at(now()).await.unwrap();
    let (got, all) = trace_tables(table.path()).await;
    let mut want: Vec<(String, Vec<serde_json::Value>)> = sent
        .into_iter()
        .filter(|s| s.0 >= floor)
        .map(|s| (s.1, s.2))
        .collect();
    want.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got.iter().map(|g| &g.0).collect::<Vec<_>>(),
        want.iter().map(|w| &w.0).collect::<Vec<_>>()
    );
    // (and no message that deleted calls alone named: the model's `MsgGone`)
    let url = format!("file://{}/messages", table.path().display());
    let held = scan_messages(&url).await.unwrap().len();
    assert_eq!(held, all.len(), "messages no call names");
    // (each call's conversation rebuilt by its hashes, in order)
    for ((_, hashes), (_, input)) in got.iter().zip(&want) {
        let rebuilt: Vec<serde_json::Value> = hashes
            .iter()
            .map(|h| {
                let m = &all[h];
                let mut v: serde_json::Value = serde_json::from_str(&m.content).unwrap();
                v["role"] = m.role.clone().into();
                v
            })
            .collect();
        assert_eq!(&rebuilt, input);
    }
}

/// Why (E5, the ExportCompact model's `topic_check` and `live_check`): two nodes holding
/// two conversations export them to one scope's tables, compacting as they go: both nodes
/// both conversations (a takeover's overlap: a refused messages commit finds its topic
/// touched and reads the tables again; two compactions of one partition, one lands), or
/// each its own (a refused commit goes on at the next version). Each span stays once, each
/// message once a partition, every hash a span names in its partition, and in the end every
/// call is rebuilt.
#[test]
fn two_nodes_exporting_two_conversations_keep_each_span_and_message_once() {
    let steps = prop::collection::vec((0u8..4, 1u8..3), 1..14);
    proptest!(ProptestConfig { cases: 12, ..ProptestConfig::default() }, |(steps in steps, shared in any::<bool>())| {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let (a, b, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let nodes = [open_traces(a.path(), table.path()).await, open_traces(b.path(), table.path()).await];
            for (i, node) in nodes.iter().enumerate() {
                let mine = format!("c-{}", i + 1);
                let route = move |s: &str| (shared || s.ends_with(&mine)).then(|| ("_".to_string(), false));
                assert!(node.exporter.as_ref().unwrap().route.set(Box::new(route)).is_ok());
            }
            let at = table.path().join("_");
            let (mut history, mut sent, mut n) = ([vec![], vec![]], vec![], 0u64);
            for (what, k) in steps {
                match what {
                    // (a call of conversation c-1 or c-2, the same batch on both, as replicas hold it)
                    0 | 1 => {
                        let (c, conv) = (what as usize, format!("c-{}", what + 1));
                        n += 1;
                        for i in 0..k {
                            history[c].push(serde_json::json!({ "role": "user", "content": format!("{conv} ask {n}.{i}") }));
                        }
                        let span = call_span_of(&conv, n, &history[c], &[]);
                        let log = LogId { stream: format!("acme/{conv}"), writer: format!("w{n}"), epoch: 1 };
                        for node in &nodes {
                            append_spans(node, &log, 0, std::slice::from_ref(&span)).await;
                        }
                        sent.push((format!("{n:016x}"), history[c].clone()));
                    }
                    i => _ = nodes[i as usize - 2].export_pass_at(now_ms()).await,
                }
                if at.join("spans").exists() && at.join("messages").exists() {
                    trace_tables(&at).await;
                }
            }
            for _ in 0..4 {
                for node in &nodes {
                    let _ = node.export_pass_at(now_ms()).await;
                }
            }
            if sent.is_empty() {
                return;
            }
            let (got, all) = trace_tables(&at).await;
            sent.sort_by(|x, y| x.0.cmp(&y.0));
            assert_eq!(got.iter().map(|g| &g.0).collect::<Vec<_>>(), sent.iter().map(|s| &s.0).collect::<Vec<_>>());
            for ((_, hashes), (_, input)) in got.iter().zip(&sent) {
                let rebuilt: Vec<serde_json::Value> = hashes.iter().map(|h| {
                    let mut v: serde_json::Value = serde_json::from_str(&all[h].content).unwrap();
                    v["role"] = all[h].role.clone().into();
                    v
                }).collect();
                assert_eq!(&rebuilt, input);
            }
        });
    });
}

/// The spans of conversation `c-1` at epochs 1 and 5, in one spans file and their messages in
/// one, exported by `nodes[0]`; then its delete below 5, known to each node.
async fn both_sides(nodes: &[Arc<N>]) {
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    for (n, epoch, own) in [(1, 1, "old"), (2, 5, "new")] {
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: format!("w{epoch}"),
            epoch,
        };
        let span = call_span_of("c-1", n, &[m(own), m("shared")], &[]);
        for node in nodes {
            append_spans(node, &log, 0, std::slice::from_ref(&span)).await;
        }
    }
    for node in nodes {
        node.export_pass_at(now_ms()).await.unwrap();
    }
    for node in nodes {
        node.deleted("acme/c-1", 5, now_ms());
    }
}

/// Why (the ExportCompact model's `topic_check`): two nodes that both export a conversation,
/// as at a takeover, both find a messages file to replace. The second, whose table is older,
/// goes: what live spans name is written again once.
#[tokio::test(flavor = "current_thread")]
async fn two_nodes_replace_a_messages_file_once() {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes = [
        open_traces(dirs[0].path(), dirs[2].path()).await,
        open_traces(dirs[1].path(), dirs[2].path()).await,
    ];
    both_sides(&nodes).await;
    // (at once, then each in turn)
    let _ = tokio::join!(
        nodes[0].export_pass_at(now_ms()),
        nodes[1].export_pass_at(now_ms())
    );
    for _ in 0..2 {
        for node in &nodes {
            node.export_pass_at(now_ms()).await.unwrap();
        }
    }
    // (`trace_tables`: no message twice, none a span names missing)
    let (got, all) = trace_tables(dirs[2].path()).await;
    assert_eq!((got.len(), all.len()), (1, 2));
    let url = format!("file://{}/messages", dirs[2].path().display());
    assert_eq!(scan_messages(&url).await.unwrap().len(), 2);
}

/// Why: a spans file, or a messages file, of both sides of a delete that does not read is left,
/// and stops no pass: the scope's other conversations are exported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_of_both_sides_that_does_not_read_stops_no_pass() {
    for kind in ["spans", "messages"] {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let more =
            serde_json::json!({ "kind": "otel_traces", "compact_files": 0, "compact_grace_ms": 0 });
        let class = StreamConfig {
            export: true,
            extents: true,
            ..Default::default()
        };
        let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
        both_sides(std::slice::from_ref(&node)).await;
        let url = format!("file://{}/{kind}", table.path().display());
        let x = X::open_as(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap());
        let x = x.unwrap();
        let t = x.read_log_table(x.prefix()).await.unwrap();
        assert_eq!(t.files.len(), 1, "{kind}");
        let bad = un_uri(t.files.keys().next().unwrap()).unwrap();
        std::fs::write(table.path().join(kind).join(bad), b"no Parquet").unwrap();
        let m = serde_json::json!({ "role": "user", "content": "other" });
        for n in 0..3 {
            let log = LogId {
                stream: "acme/c-9".into(),
                writer: format!("w{n}"),
                epoch: 1,
            };
            let span = call_span_of("c-9", 10 + n, std::slice::from_ref(&m), &[]);
            append_spans(&node, &log, 0, &[span]).await;
            node.export_pass_at(now_ms()).await.unwrap();
        }
        let url = format!("file://{}/spans", table.path().display());
        let x = X::open_as(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap());
        let x = x.unwrap();
        let t = x.read_log_table(x.prefix()).await.unwrap();
        let others = t.files.values().filter(|f| f.topic == "acme/c-9").count();
        assert_eq!(others, 3, "{kind}");
    }
}

/// Why: a messages file that is gone is set aside by a merge as a damaged one is, and stops no
/// pass: the node holds its hashes, and exports on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_sets_aside_a_messages_file_that_is_gone() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_traces(data.path(), table.path()).await;
    let url = format!("file://{}/messages", table.path().display());
    let x = X::open_as(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap());
    let x = x.unwrap();
    for n in 0..4 {
        let log = LogId {
            stream: "acme/c-9".into(),
            writer: format!("w{n}"),
            epoch: 1,
        };
        let m = serde_json::json!({ "role": "user", "content": format!("m{n}") });
        append_spans(&node, &log, 0, &[call_span_of("c-9", n, &[m], &[])]).await;
        node.export_pass_at(now_ms()).await.unwrap();
        if n == 0 {
            let t = x.read_log_table(x.prefix()).await.unwrap();
            let first = un_uri(t.files.keys().next().unwrap()).unwrap();
            std::fs::remove_file(table.path().join("messages").join(first)).unwrap();
        }
    }
    let t = x.read_log_table(x.prefix()).await.unwrap();
    assert_eq!(t.files.len(), 2, "the others merged");
}

/// Why: the messages table commits a pass of its own only for files it removes (`due`): spans
/// that wait for `max_delay_ms` wait on, or every pass would write a small file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_wait_while_no_messages_file_is_due() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let more = serde_json::json!({ "kind": "otel_traces", "max_delay_ms": 3_600_000 });
    let class = StreamConfig {
        export: true,
        extents: true,
        ..Default::default()
    };
    let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
    let log = LogId {
        stream: "acme/c-9".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let m = serde_json::json!({ "role": "user", "content": "a" });
    append_spans(&node, &log, 0, &[call_span_of("c-9", 1, &[m], &[])]).await;
    let url = format!("file://{}/spans", table.path().display());
    let now = now_ms();
    for (at, spans) in [(now, 0), (now + 1, 0), (now + 3_600_000, 1)] {
        node.export_pass_at(at).await.unwrap();
        assert_eq!(scan(&url).await.unwrap().len(), spans);
    }
}

/// Why (E5): `compact_files: 0` never compacts, `checkpoint_interval: 0` never checkpoints,
/// and a compaction a delete overtook (the
/// stream deleted after its files were read: `overtaken`) is dropped, its files still
/// live and its merged file an orphan; files of a deleted stream that no commit removed
/// yet are not merged into a live one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_never_merges_what_a_delete_took() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        extents: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "kind": "otel_traces", "compact_files": 0, "checkpoint_interval": 0, "compact_grace_ms": 0 });
    let node = open_with(
        data.path(),
        table.path(),
        None,
        &[("acme/*", class.clone())],
        more,
    )
    .await;
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    let url = format!("file://{}", table.path().display());
    for n in 1..=3u64 {
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: format!("w{n}"),
            epoch: 1,
        };
        append_spans(&node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
        node.export_pass_at(now_ms()).await.unwrap();
    }
    let count = |t: &'static str| {
        let url = format!("{url}/{t}");
        async move { live_files(&url).await.unwrap().len() }
    };
    assert_eq!(
        (count("spans").await, count("messages").await),
        (3, 3),
        "0: never"
    );
    let last = table.path().join("spans/_delta_log/_last_checkpoint");
    assert!(!last.exists(), "checkpoint_interval 0: no checkpoint");
    // (the same files, compacting: a delete overtakes the merge of each table)
    drop(node);
    let more =
        serde_json::json!({ "kind": "otel_traces", "compact_files": 2, "compact_grace_ms": 0 });
    let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
    let x = node.exporter.as_ref().unwrap();
    x.faults.lock().overtaken = 2;
    node.export_pass_at(now_ms()).await.unwrap();
    let got = (count("spans").await, count("messages").await);
    assert_eq!(got, (3, 3), "both merges dropped");
    assert_eq!(trace_tables(table.path()).await.0.len(), 3);
    // (deleted, then compacted before any commit removes its files: nothing merged)
    node.delete_stream("acme/c-1").await.unwrap();
    {
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        compact(x, &node, &mut st.side, now_ms()).await.unwrap();
        x.compact(&node, st, now_ms()).await.unwrap();
    }
    assert!(scan(&format!("{url}/spans")).await.unwrap().is_empty());
    // (the spans' merge dropped every row: its removes alone, a change of the data)
    let log = table.path().join("spans/_delta_log");
    let newest = (std::fs::read_dir(&log).unwrap())
        .filter_map(|e| version_of(&e.unwrap().file_name().into_string().unwrap()))
        .max()
        .unwrap();
    let last = std::fs::read_to_string(log.join(format!("{newest:020}.json"))).unwrap();
    for line in last.lines() {
        let a: Action = serde_json::from_str(line).unwrap();
        assert_eq!(a.remove.map(|r| r.data_change), Some(true), "{line}");
    }
    // (a messages file of deleted spans alone is left to the commit that removes it, and
    // a merge picked before the delete is dropped)
    assert_eq!(count("messages").await, 3, "not merged");
    {
        let mut states = x.state.lock().await;
        let st = states.get_mut("_").unwrap();
        let picked: Vec<(String, File)> = (st.side.mtable.as_ref().unwrap().files.iter())
            .map(|(p, f)| (p.clone(), f.clone()))
            .collect();
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        merge(x, &node, &mut st.side, &dir, picked, now_ms())
            .await
            .unwrap();
    }
    assert_eq!(count("messages").await, 3, "the merge dropped");
    node.export_pass_at(now_ms()).await.unwrap();
    assert_eq!(
        (count("spans").await, count("messages").await),
        (0, 0),
        "removed, none added"
    );
}

/// Why (the ExportCompact model's `carry`): a delete below some spans of a
/// stream only (a writer of a later epoch survives it) removes the messages file of the
/// spans deleted; a message a surviving span named, deduplicated against that file, is
/// written again by the commit that removes it, so no hash names nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_below_some_spans_keeps_the_messages_the_others_name() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    // (a class with remote retention, its spans within it: the carry takes them)
    let class = StreamConfig {
        export: true,
        extents: true,
        tier: true,
        retention_ms: Some(AGE),
        remote_retention_ms: Some(AGE),
        ..Default::default()
    };
    let more =
        serde_json::json!({ "kind": "otel_traces", "compact_files": 0, "compact_grace_ms": 0 });
    let node = open_with(
        data.path(),
        table.path(),
        Some(store.path()),
        &[("acme/*", class)],
        more,
    )
    .await;
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    let (m0, m1) = (m("first"), m("second"));
    let append = |conv: &str, writer: &str, epoch: u64, n: u64, input: Vec<serde_json::Value>| {
        let log = LogId {
            stream: format!("acme/{conv}"),
            writer: writer.into(),
            epoch,
        };
        let (node, span) = (node.clone(), call_span_of(conv, n, &input, &[]));
        async move { append_spans(&node, &log, 0, &[span]).await }
    };
    // (epoch 1's span and another conversation's, which names one of its messages too;
    // then epoch 3's, which names epoch 1's other message, beside a later span of epoch 1
    // in one file)
    // (a span at the floor's epoch survives too, and names epoch 1's third message; the
    // other conversation's is of a later epoch)
    append(
        "c-1",
        "w1",
        1,
        1,
        vec![m0.clone(), m("at the floor"), m("shared")],
    )
    .await;
    append("c-2", "x", 5, 10, vec![m("shared")]).await;
    node.export_pass_at(now_ms()).await.unwrap();
    append("c-1", "w2", 3, 2, vec![m0.clone(), m1.clone()]).await;
    append("c-1", "w2b", 2, 4, vec![m("at the floor")]).await;
    append("c-1", "w1b", 1, 3, vec![m("late")]).await;
    node.export_pass_at(now_ms()).await.unwrap();
    // (the delete reaches the node below epoch 2: the first writer's log goes)
    node.deleted("acme/c-1", 2, now_ms());
    node.export_pass_at(now_ms()).await.unwrap();
    let (got, all) = trace_tables(table.path()).await;
    let second = got
        .iter()
        .find(|g| g.0 == format!("{:016x}", 2))
        .expect("the second span");
    assert!(
        !got.iter().any(|g| g.0 == format!("{:016x}", 1)),
        "the first deleted"
    );
    // (nor the later one, in a file with spans that stay)
    assert!(!got.iter().any(|g| g.0 == format!("{:016x}", 3)));
    let rebuilt: Vec<serde_json::Value> = (second.1.iter())
        .map(|h| {
            let mut v: serde_json::Value = serde_json::from_str(&all[h].content).unwrap();
            v["role"] = all[h].role.clone().into();
            v
        })
        .collect();
    assert_eq!(rebuilt, [m0.clone(), m1.clone()]);
    // (the conversation's messages are those its surviving spans name: none another
    // conversation's span names, none of the spans deleted)
    let url = format!("file://{}/messages", table.path().display());
    let mut held: Vec<String> = (scan_messages(&url).await.unwrap().into_iter())
        .filter(|(p, _)| p.topic == "acme/c-1")
        .map(|(_, m)| m.content)
        .collect();
    held.sort();
    let mut want: Vec<String> = [m0, m1, m("at the floor")]
        .iter()
        .map(|v| messages(&serde_json::json!([v]))[0].content.clone())
        .collect();
    want.sort();
    assert_eq!(held, want);
}

/// Why: the messages of a scope no span comes to any more go once
/// expired (a day past their newest span, plus remote retention), though nothing else
/// commits: they hold prompt content.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_scope_s_messages_expire() {
    let (data, table, store) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let class = StreamConfig {
        export: true,
        extents: true,
        tier: true,
        retention_ms: Some(AGE),
        remote_retention_ms: Some(AGE),
        ..Default::default()
    };
    let more = serde_json::json!({ "kind": "otel_traces", "compact_grace_ms": 0 });
    let node = open_with(
        data.path(),
        table.path(),
        Some(store.path()),
        &[("acme/*", class)],
        more,
    )
    .await;
    let log = LogId {
        stream: "acme/c-1".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let m = serde_json::json!({ "role": "user", "content": "a secret" });
    append_spans(&node, &log, 0, &[call_span(1, &[m], &[])]).await;
    let now = now_ms();
    node.export_pass_at(now).await.unwrap();
    let url = format!("file://{}", table.path().display());
    let count = |t: &'static str| {
        let url = format!("{url}/{t}");
        async move { live_files(&url).await.unwrap().len() }
    };
    assert_eq!((count("spans").await, count("messages").await), (1, 1));
    node.export_pass_at(now + AGE + 1_000).await.unwrap();
    assert_eq!(
        (count("spans").await, count("messages").await),
        (0, 1),
        "the span expired"
    );
    node.export_pass_at(now + AGE + DAY_MS + 1_000)
        .await
        .unwrap();
    assert_eq!(count("messages").await, 0, "its messages, a day after");
}

/// Why: an E4 table where E5 writes its two (`<scope>/_delta_log`, whose
/// VACUUM would delete them) is refused by name, nothing written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_e4_table_where_e5_writes_is_refused() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let log = table.path().join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    std::fs::write(log.join(format!("{:020}.json", 0)), b"{}\n").unwrap();
    let node = open_traces(data.path(), table.path()).await;
    let e = node.export_pass_at(now_ms()).await.unwrap_err();
    assert!(format!("{e:#}").contains("made before E5"), "{e:#}");
    assert!(!table.path().join("spans").exists() && !table.path().join("messages").exists());
}

/// Why (E5, the ExportCompact model's `live_check`): a node's compaction refused because
/// another node committed meanwhile reads the versions it missed, and finding a file it
/// merges no longer live (the other node merged it) drops its own merge: each span and
/// message stays once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_whose_files_another_node_merged_is_dropped() {
    let (a, b, table) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let class = StreamConfig {
        export: true,
        extents: true,
        ..Default::default()
    };
    let open = |dir: std::path::PathBuf, files: u64| {
        let (class, table) = (class.clone(), table.path().to_path_buf());
        async move {
            // (the files merged stay in the store their grace, as by default)
            let more = serde_json::json!({ "kind": "otel_traces", "compact_files": files, "compact_grace_ms": 60_000 });
            open_with(&dir, &table, None, &[("acme/*", class)], more).await
        }
    };
    let (na, nb) = (
        open(a.path().into(), 0).await,
        open(b.path().into(), 3).await,
    );
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    for n in 1..=3u64 {
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: format!("w{n}"),
            epoch: 1,
        };
        for node in [&na, &nb] {
            append_spans(node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
        }
        // (A commits the first two; B the third, then merges all three of each table)
        let node = if n < 3 { &na } else { &nb };
        node.export_pass_at(now_ms()).await.unwrap();
    }
    let url = format!("file://{}", table.path().display());
    assert_eq!(
        live_files(&format!("{url}/spans")).await.unwrap().len(),
        1,
        "B merged"
    );
    // (A, its tables two files a partition, merges them: refused, caught up, dropped)
    let x = na.exporter.as_ref().unwrap();
    let mut states = x.state.lock().await;
    let st = states.get_mut("_").unwrap();
    for messages in [false, true] {
        let t = if messages {
            st.side.mtable.as_ref()
        } else {
            st.table.as_ref()
        };
        let picked: Vec<(String, File)> = t
            .unwrap()
            .files
            .iter()
            .map(|(p, f)| (p.clone(), f.clone()))
            .collect();
        assert_eq!(picked.len(), 2, "A's view, before B's merge");
        let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
        match messages {
            true => merge(x, &na, &mut st.side, &dir, picked, now_ms()).await,
            false => x.merge(&na, st, &dir, picked, now_ms()).await,
        }
        .unwrap();
    }
    drop(states);
    assert_eq!(live_files(&format!("{url}/spans")).await.unwrap().len(), 1);
    assert_eq!(
        live_files(&format!("{url}/messages")).await.unwrap().len(),
        1
    );
    let (got, _) = trace_tables(table.path()).await;
    assert_eq!(got.len(), 3, "each span once");
}

/// Why (the ExportShared model's `look`): the messages table's log is cleaned up as the spans'
/// is. A node away meanwhile commits and merges messages where a reader finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_after_their_log_was_cleaned_up_are_in_the_table() {
    for merged in [false, true] {
        let (a, b, table) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let class = StreamConfig {
            export: true,
            extents: true,
            ..Default::default()
        };
        let more = serde_json::json!({ "kind": "otel_traces", "compact_files": 0,
            "checkpoint_interval": 1, "compact_grace_ms": 60_000 });
        let classes = [("acme/*", class)];
        let na = open_with(a.path(), table.path(), None, &classes, more.clone()).await;
        let nb = open_with(b.path(), table.path(), None, &classes, more).await;
        let export = async |node: &Arc<N>, n: u64| {
            let log = LogId {
                stream: format!("acme/c-{}", 1 + (3..=6).contains(&n) as u8),
                writer: format!("w{n}"),
                epoch: 1,
            };
            let m = serde_json::json!({ "role": "user", "content": format!("q{n}") });
            append_spans(node, &log, 0, &[call_span(n, &[m], &[])]).await;
            node.export_pass_at(now_ms()).await.unwrap();
        };
        for n in 1..=2 {
            export(&na, n).await;
        }
        for n in 3..=6 {
            export(&nb, n).await;
        }
        // (the messages' log, up to its newest checkpoint)
        let log = table.path().join("messages/_delta_log");
        let last = std::fs::read(log.join("_last_checkpoint")).unwrap();
        let last: serde_json::Value = serde_json::from_slice(&last).unwrap();
        for v in 0..=last["version"].as_u64().unwrap() {
            std::fs::remove_file(log.join(format!("{v:020}.json"))).unwrap();
        }
        let files = match merged {
            false => {
                export(&na, 7).await;
                7
            }
            true => {
                let x = na.exporter.as_ref().unwrap();
                let mut states = x.state.lock().await;
                let side = &mut states.get_mut("_").unwrap().side;
                let files = &side.mtable.as_ref().unwrap().files;
                let picked: Vec<(String, File)> = (files.iter())
                    .map(|(p, f)| (p.clone(), f.clone()))
                    .collect();
                assert_eq!(picked.len(), 2);
                let dir = picked[0].0.rsplit_once('/').unwrap().0.to_string();
                merge(x, &na, side, &dir, picked, now_ms()).await.unwrap();
                5
            }
        };
        let url = format!("file://{}/messages", table.path().display());
        assert_eq!(live_files(&url).await.unwrap().len(), files, "{merged}");
    }
}

/// Why (the ExportCompact model's `recheck`): a node whose pass
/// chose a span's messages against a messages table another node has since changed for
/// its conversation (a delete that reached the other node first removed the file it named)
/// refuses its spans commit and reads the tables again: the span then names messages
/// there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spans_commit_after_another_node_removed_its_messages_is_read_again() {
    let (a, b, table) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (na, nb) = (
        open_traces(a.path(), table.path()).await,
        open_traces(b.path(), table.path()).await,
    );
    let m0 = serde_json::json!({ "role": "user", "content": "first" });
    let log = |w: &str, epoch| LogId {
        stream: "acme/c-1".into(),
        writer: w.into(),
        epoch,
    };
    let span1 = call_span(1, std::slice::from_ref(&m0), &[]);
    for node in [&na, &nb] {
        append_spans(node, &log("w1", 1), 0, std::slice::from_ref(&span1)).await;
    }
    na.export_pass_at(now_ms()).await.unwrap();
    // (the delete below epoch 2 reaches B: it removes the span and its messages' file)
    nb.deleted("acme/c-1", 2, now_ms());
    nb.export_pass_at(now_ms()).await.unwrap();
    // (A, its tables as they were, exports a span of epoch 3 naming the same message)
    append_spans(&na, &log("w3", 3), 0, &[call_span(3, &[m0], &[])]).await;
    let first = na.export_pass_at(now_ms()).await;
    assert!(format!("{:#}", first.unwrap_err()).contains("committed by another node"));
    na.export_pass_at(now_ms()).await.unwrap();
    let (got, _) = trace_tables(table.path()).await;
    assert_eq!(
        got.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(),
        [format!("{:016x}", 3)]
    );
}

/// Why (the ExportCompact model's `topic_check`): a node whose messages commit finds its version
/// taken by another node's, of another conversation, goes on at the next one in the same pass:
/// refusing it would hold back each conversation for every other's commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_messages_commit_goes_on_past_another_conversation_s() {
    let (a, b, table) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (na, nb) = (
        open_traces(a.path(), table.path()).await,
        open_traces(b.path(), table.path()).await,
    );
    // (A's second pass has the tables as its first left them, before B's commits)
    for (node, conv, n) in [(&na, "c-1", 1), (&nb, "c-2", 2), (&na, "c-1", 3)] {
        let log = LogId {
            stream: format!("acme/{conv}"),
            writer: format!("w{n}"),
            epoch: 1,
        };
        let m = serde_json::json!({ "role": "user", "content": format!("ask {n}") });
        append_spans(node, &log, 0, &[call_span_of(conv, n, &[m], &[])]).await;
        node.export_pass_at(now_ms()).await.unwrap();
    }
    let (got, messages) = trace_tables(table.path()).await;
    assert_eq!((got.len(), messages.len()), (3, 3));
}

/// Why: a messages file of spans at the floor's epoch is live,
/// and merged as any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_at_the_floor_s_epoch_are_merged() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_traces(data.path(), table.path()).await;
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    // (a delete below epoch 1: nothing of the stream is below it)
    node.deleted("acme/c-1", 1, now_ms());
    for n in 1..=2u64 {
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: format!("w{n}"),
            epoch: 1,
        };
        append_spans(&node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
        node.export_pass_at(now_ms()).await.unwrap();
    }
    let url = format!("file://{}/messages", table.path().display());
    assert_eq!(live_files(&url).await.unwrap().len(), 1, "merged");
    assert_eq!(trace_tables(table.path()).await.0.len(), 2);
}

/// Why (E5): a conversation's messages are written once, its spans name them by hash in
/// order and rebuild it, whatever passes, restarts, crashes between the two tables'
/// commits or mid-compaction, and deletes come between; a message of a deleted file is
/// written again for a later span that names it.
#[test]
fn the_trace_tables_take_the_reference_s_steps() {
    proptest!(ProptestConfig { cases: 16, ..ProptestConfig::default() }, |(steps in prop::collection::vec(call(), 1..12))| {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(run_traces(steps));
    });
}

/// Why (E5): the trace tables' files are laid out for the queries: sorted by conversation
/// and start, a Bloom filter on trace_id and conversation_id (spans) and on hash and
/// conversation_id (messages), each sized to its file (no megabyte filter a small file).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_trace_tables_are_sorted_and_filtered_for_their_queries() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_traces(data.path(), table.path()).await;
    let m = |t: &str| serde_json::json!({ "role": "user", "parts": [{ "type": "text", "content": t }] });
    let spans: Vec<serde_json::Value> = [3u64, 1, 2]
        .iter()
        .map(|&n| call_span(n, &[m("hi"), m(&format!("q{n}"))], &[]))
        .collect();
    let log = LogId {
        stream: "acme/c-1".into(),
        writer: "w".into(),
        epoch: 1,
    };
    append_spans(&node, &log, 0, &spans).await;
    node.export_pass_at(now_ms()).await.unwrap();
    let (got, _) = trace_tables(table.path()).await;
    assert_eq!(got.len(), 3);
    let files: Vec<String> = walk(table.path())
        .into_iter()
        .filter(|f| f.ends_with(".parquet") && !f.contains("_delta_log"))
        .collect();
    assert_eq!(files.len(), 2, "{files:?}");
    for f in files {
        let bytes = Bytes::from(std::fs::read(&f).unwrap());
        assert!(bytes.len() < 16 << 10, "{f}: {} bytes", bytes.len());
        let r = SerializedFileReader::new(bytes.clone()).unwrap();
        let schema = r.metadata().file_metadata().schema_descr();
        let bloom = |name: &str| {
            let i = (0..schema.num_columns()).find(|&i| schema.column(i).path().string() == name);
            r.metadata()
                .row_group(0)
                .column(i.unwrap_or_else(|| panic!("{f}: no {name}")))
                .bloom_filter_offset()
                .is_some()
        };
        if f.contains("/messages/") {
            assert!(bloom("hash") && bloom("conversation_id"), "{f}");
            let rows = messages_of(bytes).unwrap();
            assert_eq!(rows.len(), 4, "hi once, and each question");
            let seen: Vec<i64> = rows.iter().map(|r| r.first_seen_ns).collect();
            assert!(seen.windows(2).all(|w| w[0] <= w[1]), "{seen:?}");
        } else {
            assert!(bloom("trace_id") && bloom("conversation_id"), "{f}");
            let x = node.exporter.as_ref().unwrap();
            let start = x
                .cfg()
                .columns
                .iter()
                .position(|c| c.name == "start_time_unix_nano")
                .unwrap();
            let starts: Vec<Option<Val>> = rows_of(bytes)
                .unwrap()
                .into_iter()
                .map(|r| r.cols[start].clone())
                .collect();
            let mut sorted = starts.clone();
            sorted.sort_by_key(|v| v.as_ref().and_then(Val::long));
            assert_eq!(starts, sorted);
        }
    }
    // (the messages table's schema names its files' columns and its partitions)
    {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let url = format!("file://{}/messages", table.path().display());
        let x = Exporter::<Traces>::open_as(
            &serde_json::from_value(serde_json::json!({ "url": url })).unwrap(),
        )
        .unwrap();
        let t = x.read_log_table(x.prefix()).await.unwrap();
        let schema: serde_json::Value = serde_json::from_str(t.schema.as_ref().unwrap()).unwrap();
        let names: Vec<&str> = schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        let f = walk(table.path())
            .into_iter()
            .find(|f| f.contains("/messages/topic="))
            .unwrap();
        let bytes = Bytes::from(std::fs::read(&f).unwrap());
        let r = SerializedFileReader::new(bytes).unwrap();
        let d = r.metadata().file_metadata().schema_descr();
        let mut want: Vec<String> = (0..d.num_columns())
            .map(|i| d.column(i).name().to_string())
            .collect();
        want.extend(["topic".into(), "dt".into()]);
        assert_eq!(names, want);
        // (its content, a few hundred bytes, one page: pages up to 8 MiB)
        let i = (0..d.num_columns())
            .find(|&i| d.column(i).name() == "content")
            .unwrap();
        let pages = r
            .get_row_group(0)
            .unwrap()
            .get_column_page_reader(i)
            .unwrap();
        let data = pages
            .filter(|p| p.as_ref().unwrap().page_type() == parquet::basic::PageType::DATA_PAGE)
            .count();
        assert_eq!(data, 1);
    }
    // (a partition's hashes let go once it is unwritten for a day)
    let x = node.exporter.as_ref().unwrap();
    let held = || async {
        x.state
            .lock()
            .await
            .get("_")
            .map_or(0, |s| s.side.known.len())
    };
    assert_eq!(held().await, 1);
    node.export_pass_at(now_ms() + DAY_MS - 60_000)
        .await
        .unwrap();
    assert_eq!(held().await, 1, "within the day");
    node.export_pass_at(now_ms() + 2 * DAY_MS).await.unwrap();
    assert_eq!(held().await, 0, "a day unwritten");
    // (a delete takes the conversation from both tables)
    node.delete_stream("acme/c-1").await.unwrap();
    node.export_pass_at(now_ms()).await.unwrap();
    let url = format!("file://{}", table.path().display());
    assert!(scan(&format!("{url}/spans")).await.unwrap().is_empty());
    assert!(
        scan_messages(&format!("{url}/messages"))
            .await
            .unwrap()
            .is_empty()
    );
}

/// Why (independent review): the messages table's files are read under the export's bounds
/// too: one that decodes past what it may is refused, not held.
#[test]
fn a_messages_file_that_decodes_past_its_bound_is_refused() {
    let m = Message {
        hash: 1,
        role: Some("r".repeat(5 << 20)),
        content: "c".into(),
        first_seen_ns: 1,
        conversation_id: None,
    };
    // (a dictionary of one 5 MiB role, 220 times: 1.1 GiB from a file of kilobytes)
    let file = write_messages(&vec![m; 220]).unwrap();
    let err = messages_of(Bytes::from(file)).map(|m| m.len()).unwrap_err();
    assert!(format!("{err:#}").contains("decodes past"), "{err:#}");
}

/// Why (independent review): a messages file is read back under the export's bounds, so a
/// commit splits its messages and a compaction merges no more than a file may hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_messages_file_holds_no_more_than_a_file_may() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = open_traces(data.path(), table.path()).await;
    // (each message is charged 200 bytes and more: one a file)
    node.exporter
        .as_ref()
        .unwrap()
        .merge_bytes
        .store(300, Relaxed);
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    let url = format!("file://{}/messages", table.path().display());
    for n in 1..=2u64 {
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: format!("w{n}"),
            epoch: 1,
        };
        let asked = [m(&format!("a{n}")), m(&format!("b{n}"))];
        append_spans(&node, &log, 0, &[call_span(n, &asked, &[])]).await;
        node.export_pass_at(now_ms()).await.unwrap();
    }
    node.export_pass_at(now_ms()).await.unwrap();
    assert_eq!(live_files(&url).await.unwrap().len(), 4);
    let (spans, messages) = trace_tables(table.path()).await;
    assert_eq!((spans.len(), messages.len()), (2, 4));
}

/// Why (independent review): a messages file the store could not give this once is read again,
/// not left out of compaction for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_messages_file_the_store_failed_to_give_is_merged_later() {
    let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let class = StreamConfig {
        export: true,
        extents: true,
        ..Default::default()
    };
    let more = serde_json::json!({ "kind": "otel_traces", "compact_files": 3, "compact_grace_ms": 0, "timeout_ms": 120_000 });
    let node = open_with(data.path(), table.path(), None, &[("acme/*", class)], more).await;
    let url = format!("file://{}/messages", table.path().display());
    let m = |t: &str| serde_json::json!({ "role": "user", "content": t });
    let pass = async |n: u64| {
        let log = LogId {
            stream: "acme/c-1".into(),
            writer: format!("w{n}"),
            epoch: 1,
        };
        append_spans(&node, &log, 0, &[call_span(n, &[m(&format!("q{n}"))], &[])]).await;
        let _ = node.export_pass_at(now_ms()).await;
    };
    pass(1).await;
    pass(2).await;
    let path = live_files(&url).await.unwrap()[0].clone();
    let path = table.path().join("messages").join(un_uri(&path).unwrap());
    let aside = path.with_extension("aside");
    std::fs::rename(&path, &aside).unwrap();
    // (a link to itself: the store's read fails, as it does when the store is away)
    std::os::unix::fs::symlink(&path, &path).unwrap();
    pass(3).await;
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(&aside, &path).unwrap();
    node.export_pass_at(now_ms()).await.unwrap();
    assert_eq!(live_files(&url).await.unwrap().len(), 1, "all three merged");
    assert_eq!(trace_tables(table.path()).await.0.len(), 3);
}

/// Why (mutants): the messages of a conversation share most of their text, which only a page
/// that holds them together removes; a page of the writer's own size held eight times fewer.
#[test]
fn messages_share_a_page_of_eight_mebibytes() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let rows: Vec<Message> = (0..12)
        .map(|i| Message {
            hash: i,
            role: None,
            content: char::from(b'a' + i as u8).to_string().repeat(1 << 20),
            first_seen_ns: 1,
            conversation_id: None,
        })
        .collect();
    let file = Bytes::from(write_messages(&rows).unwrap());
    let r = SerializedFileReader::new(file).unwrap();
    let pages = r.get_row_group(0).unwrap().get_column_page_reader(2);
    let values: Vec<_> = (pages.unwrap()).map(|p| p.unwrap().num_values()).collect();
    assert_eq!(values, [8, 4]);
}
