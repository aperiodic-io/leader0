use super::*;

/// Why: a cursor reads a writer log only as far as it goes on without a gap, so a
/// log held at a gap for long is a writer whose later batches no reader gets (a writer that
/// left the gap, or a node whose repair does not come). `leader0_logs_held_at_gap` counts
/// the logs this node holds past a gap for at least `gap_held_ms`, and lets go of one once
/// its gap fills.
#[tokio::test]
async fn a_log_held_at_a_gap_for_long_is_counted_until_it_fills() {
    let d = tempfile::tempdir().unwrap();
    let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
    // (a config that does not name it waits 5 minutes: repair fills a node's gaps first)
    let v = serde_json::to_value(&c).unwrap();
    let mut named = v.as_object().unwrap().clone();
    named.remove("gap_held_ms");
    let unnamed: NodeConfig = serde_json::from_value(named.into()).unwrap();
    assert_eq!((c.gap_held_ms, unnamed.gap_held_ms), (300_000, 300_000));
    c.gap_held_ms = 200;
    let node = Node::open(c).await.unwrap();
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let held = |node: &Node| {
        let m = node.metrics();
        let line = m
            .lines()
            .find(|l| l.starts_with("leader0_logs_held_at_gap "));
        line.and_then(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
    };
    let batch = |seq: u64| Batch::encode(&log, seq, &[(seq, &b"x"[..])]).unwrap();
    assert!(node.append(1, batch(1)).await.is_success());
    assert_eq!(held(&node), Some(0), "not yet for long");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(held(&node), Some(1), "held at the gap below seq 1");
    assert!(node.append(1, batch(0)).await.is_success());
    assert_eq!(held(&node), Some(0), "the gap filled");
}

use proptest::prelude::*;

proptest! {
    /// Why: a batch's identity is `(stream, writer, epoch, first_seq)` and its CRC
    /// (findings 10 and 11). A client's batch under the last epoch (`u64::MAX`)
    /// could never be deleted (a delete's floor is an epoch above the writer's), and one
    /// whose header names a CRC other than its own as its identity is taken by every node
    /// for a retry of that batch, or a conflict with it. A client's batch is refused for
    /// either, as for a block that does not decompress, with its identity; a peer's is
    /// not (it was checked where a client sent it), and a client's other batches pass.
    #[test]
    fn a_client_s_batch_is_refused_under_the_last_epoch_or_another_s_identity(
        epoch in prop_oneof![Just(u64::MAX), Just(u64::MAX - 1), 0u64..1000],
        forged in proptest::option::of(1u64..),
        compressed: bool,
    ) {
        let log = LogId { stream: "s".into(), writer: "w".into(), epoch };
        let b = match compressed {
            true => Batch::encode_compressed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]),
            false => Batch::encode_keyed(&log, 0, &[(1, &b"k"[..], &b"x"[..])]),
        }
        .unwrap();
        // its header's identity (after the magic, two names of one byte, epoch, sequence,
        // count) set, and its CRC made good again
        let b = match forged {
            None => b,
            Some(id) => {
                let mut f = b[..b.len() - 4].to_vec();
                f[30..38].copy_from_slice(&id.to_le_bytes());
                let crc = crc32c::crc32c(&f);
                f.extend_from_slice(&crc.to_le_bytes());
                Bytes::from(f)
            }
        };
        prop_assume!(forged != Some(batch_ident(&b)));
        let ident = Batch::parse(b.clone()).unwrap().ident();
        let refused = epoch == u64::MAX || forged.is_some();
        prop_assert_eq!(client_refuses(Ident::Client, &b).map(|r| r.0), refused.then_some(ident));
        prop_assert_eq!(client_refuses(Ident::Peer(1, 0), &b), None);
    }
}

/// Why: a client's compressed batch whose block does not decompress was acknowledged and
/// never read. `client_refuses` names it for a client, and only for a client: a
/// peer's was checked where a client sent it; a good batch, and bytes that are no batch
/// (refused where they are parsed), are not its.
#[test]
fn a_client_s_batch_that_does_not_decompress_is_unreadable() {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let good = Batch::encode_compressed(&log, 0, &[(1, &b"k"[..], &[7u8; 64][..])]).unwrap();
    let body = &good[..good.len() - 4];
    let len = |at: usize| u32::from_le_bytes(body[at - 4..at].try_into().unwrap()) as usize;
    let off = (8..body.len())
        .find(|&at| len(at) == body.len() - at)
        .unwrap();
    // (its block's bytes all 0xff: a literal run longer than the block, no decompression)
    let mut bad = body.to_vec();
    bad[off..].fill(0xff);
    let crc = crc32c::crc32c(&bad);
    bad.extend_from_slice(&crc.to_le_bytes());
    let bad = Bytes::from(bad);
    let ident = Batch::parse(bad.clone()).unwrap().ident();
    assert_eq!(
        client_refuses(Ident::Client, &bad).map(|r| r.0),
        Some(ident)
    );
    assert_eq!(client_refuses(Ident::Peer(1, 0), &bad), None);
    assert_eq!(client_refuses(Ident::Client, &good), None);
    assert_eq!(
        client_refuses(Ident::Client, &Bytes::from_static(b"no batch")),
        None
    );
}

/// Why: an operator who leaves a node's timings out gets a peer a second to answer, a
/// repair pass every second, a connection to a peer closed a minute after its last request, 10 s for a drain (a supervisor's grace is longer), and
/// a native connection's bounds: 5 minutes for a client to take an answer (an SDK feed's
/// app may stop reading while it works on a batch), and 16,384 connections at once, the
/// gateway's.
#[test]
fn a_config_without_its_timings_waits_a_second_for_a_peer_and_between_repairs() {
    let c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
    let mut v = serde_json::to_value(&c).unwrap();
    let fields = [
        "rpc_timeout_ms",
        "repair_interval_ms",
        "peer_idle_ms",
        "drain_timeout_ms",
        "write_timeout_ms",
        "max_conns",
    ];
    for field in fields {
        assert!(v.as_object_mut().unwrap().remove(field).is_some());
    }
    let c: NodeConfig = serde_json::from_value(v).unwrap();
    assert_eq!((c.rpc_timeout_ms, c.repair_interval_ms), (1000, 1000));
    assert_eq!((c.drain_timeout_ms, c.peer_idle_ms), (10_000, 60_000));
    assert_eq!((c.write_timeout_ms, c.max_conns), (300_000, 16_384));
}

proptest! {
    /// A compacted-stream snapshot (read at every start) round-trips, and any bytes under a
    /// matching checksum decode or are refused, never a panic.
    #[test]
    fn snapshots_round_trip_and_damaged_ones_are_refused(
        m in prop::collection::btree_map(
            prop::collection::vec(any::<u8>(), 0..4),
            ((any::<u64>(), "[a-z0-9-]{0,6}", any::<u64>(), any::<u64>()), any::<u64>(),
             prop::collection::vec(any::<u8>(), 0..4)),
            0..4,
        ),
        at in any::<prop::sample::Index>(), v: u8, cut in any::<prop::sample::Index>(),
    ) {
        let m: Compacted = m.into_iter().map(|(k, (o, l, p))| (k, (o, l, Bytes::from(p)))).collect();
        let b = encode_snapshot(&m);
        prop_assert_eq!(decode_snapshot(&b).unwrap(), m);
        let mut body = b[..b.len() - 4].to_vec();
        let i = at.index(body.len());
        body[i] = v;
        body.truncate(cut.index(body.len() + 1));
        let c = crc32c::crc32c(&body);
        body.extend_from_slice(&c.to_le_bytes());
        let _ = decode_snapshot(&body);
    }

    /// Why: `Node::answer` counts ack outcomes on the hot path by inspecting the frame's
    /// status byte directly instead of decoding the `Ack` and its nodes, of either layout. It must agree with
    /// `parse_frame_ack(f).is_ok_and(|a| a.is_success())` for every kind and body.
    #[test]
    fn ack_frame_is_success_matches_parse_frame_ack(
        status in 0u8..8,
        copies: u8,
        nodes: u32,
        crc: u32,
        is_ack: bool,
        ids in prop::collection::btree_set(any::<u32>(), 0..4),
        junk in prop::collection::vec(any::<u8>(), 0..16),
    ) {
        let kind = if is_ack { Kind::Ack } else { Kind::Push };
        let mut body = vec![status, copies];
        body.extend_from_slice(&nodes.to_le_bytes());
        body.extend_from_slice(&crc.to_le_bytes());
        let f = Frame::new(kind, 1, Bytes::from(body));
        prop_assert_eq!(
            ack_frame_is_success(&f),
            parse_frame_ack(&f).is_ok_and(|a| a.is_success())
        );
        let mut by_id = vec![0x80 | status, copies];
        by_id.extend_from_slice(&crc.to_le_bytes());
        by_id.extend_from_slice(&(ids.len() as u16).to_le_bytes());
        ids.iter().for_each(|id| by_id.extend_from_slice(&id.to_le_bytes()));
        for more in [&[][..], &junk[..], &by_id.clone()[..]] {
            let f = Frame::new(kind, 1, Bytes::from([&by_id[..], more].concat()));
            prop_assert_eq!(
                ack_frame_is_success(&f),
                parse_frame_ack(&f).is_ok_and(|a| a.is_success())
            );
        }
        let fj = Frame::new(kind, 1, Bytes::from(junk));
        prop_assert_eq!(
            ack_frame_is_success(&fj),
            parse_frame_ack(&fj).is_ok_and(|a| a.is_success())
        );
    }
}
