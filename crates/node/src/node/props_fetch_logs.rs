//! A peer's fetch of several logs in one answer (`Control::FetchLogs`) against its fetch of each
//! alone (`Control::FetchLog`).

use super::fake_ext::Fake;
use super::*;
use proptest::prelude::*;

fn log(l: usize) -> LogId {
    LogId {
        stream: format!("s{l}"),
        writer: "w".into(),
        epoch: 1,
    }
}

async fn ask(node: &Arc<Node>, ident: Ident, c: Control) -> Result<Vec<(u64, Bytes)>> {
    let body = Bytes::from(serde_json::to_vec(&c).unwrap());
    let f = node
        .handle(Frame::new(Kind::Control, 1, body), ident)
        .await?;
    assert_eq!(f.kind, Kind::TimedBatches);
    let (times, mut b) = decode_timed_batches(f.body)?;
    let mut out = vec![];
    for t in times {
        let n = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
        out.push((t, b.slice(4..4 + n)));
        b = b.slice(4 + n..);
    }
    Ok(out)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    /// Why: a node replaced empty has its batches from these answers, and goes on from what they
    /// hold. Whatever logs it asks for (one this node has not, one from its end) and of whatever
    /// size, the answer is what `FetchLog` answers of each in turn, times and contested batches
    /// included, up to the log that fills it, each cut to the room left; and something, if this
    /// node holds any of it: else the asker would ask again for ever. Only a peer is answered: a
    /// reader is not shown a contested batch.
    #[test]
    fn several_logs_are_answered_as_each_alone_until_the_answer_is_full(
        held in prop::collection::vec(prop::collection::vec(1usize..300, 0..5), 1..5),
        asked in prop::collection::vec((0usize..6, 0u64..6), 0..6),
        max in 1u32..1500,
        contested in prop::option::of(0usize..5),
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
        rt.unwrap().block_on(async {
            let d = tempfile::tempdir().unwrap();
            let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
            c.segment_size = 1 << 20;
            c.rpc_timeout_ms = 60_000;
            let node = Node::open_with(c, Arc::default(), true).await.unwrap();
            for (l, sizes) in held.iter().enumerate() {
                for (seq, &n) in (0u64..).zip(sizes) {
                    let b = Batch::encode(&log(l), seq, &[(seq, &vec![7u8; n][..])]).unwrap();
                    prop_assert!(node.append(1, b.clone()).await.is_success());
                    if contested == Some(l) && seq == 0 {
                        node.contest(&Batch::parse(b).unwrap());
                    }
                }
            }
            let _x = Fake::default().attach(&node);
            let logs: Vec<_> = asked.iter().map(|&(l, from)| (log(l), from)).collect();
            let several = || Control::FetchLogs { logs: logs.clone(), max_bytes: max };
            let peer = Ident::Peer(1, 7);
            let got = ask(&node, peer, several()).await.unwrap();
            let mut want: Vec<(u64, Bytes)> = vec![];
            for (log, from) in &logs {
                let full: usize = want.iter().map(|(_, b)| 4 + b.len()).sum();
                if full >= max as usize {
                    break;
                }
                let one = Control::FetchLog {
                    log: log.clone(),
                    from_seq: *from,
                    max_bytes: max - full as u32,
                    times: true,
                    end: None,
                };
                want.extend(ask(&node, peer, one).await.unwrap());
            }
            prop_assert!(got.iter().all(|(t, _)| *t > 0));
            prop_assert_eq!(got, want);
            let e = ask(&node, Ident::Client, several()).await.unwrap_err();
            prop_assert!(e.to_string().contains("a peer's to fetch"), "{}", e);
            Ok(())
        })?;
    }
}

/// Why: a request names as many logs as fit in a frame, and each is looked up whether it is held
/// or not. One is answered for the first `FETCH_LOGS` of them, and for no more than there is time
/// for: a peer whose disk is slow would else answer after the asker's `rpc_timeout_ms`, which
/// asks for the same again. The rest is asked for again, as what any answer lacks.
#[tokio::test]
async fn an_answer_is_of_so_many_logs_and_so_long_at_most() {
    for (rpc_timeout_ms, before, answered) in [
        (60_000, FETCH_LOGS - 1, 2),
        (60_000, FETCH_LOGS, 1),
        (1, 1, 1),
    ] {
        let d = tempfile::tempdir().unwrap();
        let mut c = NodeConfig::single(0, "a", d.path().into(), "tok".into());
        c.segment_size = 1 << 20;
        c.rpc_timeout_ms = rpc_timeout_ms;
        let node = Node::open_with(c, Arc::default(), true).await.unwrap();
        for l in 0..2 {
            let b = Batch::encode(&log(l), 0, &[(0, &b"event"[..])]).unwrap();
            node.take(&[Batch::parse(b).unwrap()]).await.unwrap()[0]
                .as_ref()
                .unwrap();
        }
        let _x = Fake::default().attach(&node);
        // (one it has first, however long that takes, then ones it has not)
        let mut logs = vec![(log(9), 0); before];
        logs[0] = (log(0), 0);
        logs.push((log(1), 0));
        let several = Control::FetchLogs {
            logs,
            max_bytes: 1 << 20,
        };
        let got = ask(&node, Ident::Peer(1, 7), several).await.unwrap();
        assert_eq!(got.len(), answered, "{before} logs, {rpc_timeout_ms} ms");
    }
}
