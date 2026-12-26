//! Where a reader that starts at a time, or at a stream's end, starts: enough of the stream's
//! nodes' answers to `Control::CursorAt` as one (the StartTime model in
//! crates/models/src/start_time.rs).

use crate::Cursor;
use std::collections::BTreeMap;

/// A node's answer to `Control::CursorAt`: its position; of the logs it lacks the sequence just
/// before that of, the first it lacks; and those whose batch before either place its retention
/// took.
pub(crate) type Answer = (Cursor, Cursor, Cursor);

/// The start from several nodes' answers. Per writer log the furthest a node vouches for: below
/// its position it logged a batch before that time, and what lies before that one was sent before
/// it, so all is up to its position, or to the first of the gap that ends there (rules `furthest`,
/// `gaps`); nothing, if retention took that batch, logged whenever (rule `taken`). But no less
/// than the least position answered, which an acknowledged batch logged since is at or past, on
/// the node asked that holds it (rule `held`: a gap retention made everywhere never fills, and a
/// reader would wait at it). A log a node does not name says nothing of the others' answers.
pub(crate) fn start_at(answers: Vec<Answer>) -> Cursor {
    // per log: the furthest vouched for, the least position
    let mut logs = BTreeMap::new();
    for (cursor, gaps, taken) in answers {
        for (log, at) in cursor {
            let vouched = match taken.contains_key(&log) {
                true => 0,
                false => gaps.get(&log).map_or(at, |&gap| gap.min(at)),
            };
            let l = logs.entry(log).or_insert((vouched, at));
            *l = (l.0.max(vouched), l.1.min(at));
        }
    }
    (logs.into_iter())
        .map(|(log, (vouched, least))| (log, vouched.max(least)))
        .collect()
}

#[cfg(test)]
mod model_start {
    use super::{Answer, start_at};
    use crate::proto::{Control, ControlResp, Frame, Kind, Member, PEER_PROTOCOL, WireCursor};
    use crate::{Client, Cursor, LogId, Start, cursor_from_wire};
    use proptest::prelude::*;
    use tokio::io::AsyncWriteExt;

    /// The nodes of a stream, each with its answer to `CursorAt`: a position, and the gaps
    /// and what retention took before it. `None`: one whose answer is of no cursor.
    async fn nodes(answers: &[Option<(WireCursor, WireCursor, WireCursor)>]) -> Vec<String> {
        let mut ls = vec![];
        for _ in answers {
            ls.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addr = |l: &tokio::net::TcpListener| format!("tcp://{}", l.local_addr().unwrap());
        let addrs: Vec<String> = ls.iter().map(addr).collect();
        let list = ControlResp::Nodes {
            nodes: (0..)
                .zip(addrs.clone())
                .map(|(id, addr)| Member {
                    group: None,
                    id,
                    domain: format!("d{id}"),
                    addr,
                })
                .collect(),
            dedup: None,
            earlier: 0,
            follows: None,
        };
        let list = serde_json::to_vec(&list).unwrap();
        for (l, a) in ls.into_iter().zip(answers) {
            let at = match a.clone() {
                Some((cursor, gaps, taken)) => ControlResp::Cursor {
                    missed: vec![],
                    cursor: Some(cursor),
                    order: vec![],
                    generation: 0,
                    gaps,
                    taken,
                },
                None => ControlResp::Committed,
            };
            let at = serde_json::to_vec(&at).unwrap();
            let list = list.clone();
            tokio::spawn(async move {
                while let Ok((mut c, _)) = l.accept().await {
                    let (at, list) = (at.clone(), list.clone());
                    tokio::spawn(async move {
                        let mut buf = bytes::BytesMut::new();
                        while let Ok(Some(f)) = crate::rpc::read_frame(&mut c, &mut buf).await {
                            let (kind, body) = match f.kind {
                                Kind::Hello => (Kind::Ack, PEER_PROTOCOL.to_le_bytes().to_vec()),
                                _ => match serde_json::from_slice(&f.body).unwrap() {
                                    Control::Nodes { .. } => (Kind::ControlResp, list.clone()),
                                    Control::CursorAt { .. } => (Kind::ControlResp, at.clone()),
                                    _ => (Kind::Error, b"no".to_vec()),
                                },
                            };
                            let mut b = bytes::BytesMut::new();
                            Frame::new(kind, f.req_id, body.into()).encode_into(&mut b);
                            c.write_all(&b).await.unwrap();
                        }
                    });
                }
            });
        }
        addrs
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Copy {
        Lacks,
        Before,
        After,
        /// Held, then taken by retention.
        Gone,
    }

    /// What a node that logged a log's events so answers (`Store::cursor_at`, and the gap
    /// `Control::CursorAt` names): its position, and the first sequence it lacks if it lacks the
    /// one just before it, else whether retention took that one.
    fn answer(copies: &[Copy]) -> Answer {
        let (mut cursor, mut gaps, mut taken) = Answer::default();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let held = copies.iter().rposition(|c| *c != Copy::Lacks);
        if let Some(last) = held {
            let since = copies.iter().position(|c| *c == Copy::After);
            let at = since.unwrap_or(last + 1);
            cursor.insert(log.clone(), at as u64);
            let gap = copies[..at].iter().position(|c| *c == Copy::Lacks);
            let mut to = at;
            if at > 0 && copies[at - 1] == Copy::Lacks {
                to = gap.unwrap();
                gaps.insert(log.clone(), to as u64);
            }
            if to > 0 && copies[to - 1] == Copy::Gone {
                taken.insert(log, to as u64);
            }
        }
        (cursor, gaps, taken)
    }

    proptest! {
        /// Why (the StartTime model's `SkipsNone` and `StartsAtTime`, at the code): whatever
        /// two of three nodes hold of a log, and whenever they logged it, a reader that starts
        /// at a time skips no event on two nodes (acknowledged) that may have been sent since (no
        /// node logged it, or a later one of its writer's, before that time) and that retention
        /// did not take on one of the two, and reads none older that two logged before it, if both
        /// nodes asked took theirs in order and hold the last.
        #[test]
        fn a_start_skips_nothing_logged_since_and_reads_nothing_older(
            nodes in prop::collection::vec((prop::collection::vec(
                prop::sample::select(vec![Copy::Lacks, Copy::Before, Copy::After]), 6), 0usize..7), 3),
            leave in 0usize..3,
        ) {
            // (retention took what each held of its first few)
            let trim = |(mut log, n): (Vec<Copy>, usize)| {
                log[..n].iter_mut().filter(|c| **c != Copy::Lacks).for_each(|c| *c = Copy::Gone);
                log
            };
            let nodes: Vec<_> = nodes.into_iter().map(trim).collect();
            let asked: Vec<_> = (0..3).filter(|n| *n != leave).map(|n| &nodes[n]).collect();
            let answers: Vec<_> = asked.iter().map(|n| answer(n)).collect();
            let start = start_at(answers.clone());
            let back = answers.into_iter().rev().collect();
            prop_assert_eq!(&start, &start_at(back), "whatever the order");
            let start = start.into_values().next().unwrap_or(0) as usize;
            let on = |i: usize, c: Copy| nodes.iter().filter(|n| n[i] == c).count();
            for i in 0..start {
                let acked = on(i, Copy::Lacks) <= 1;
                let has = |c: Copy| asked.iter().any(|n| n[i] == c);
                let taken = has(Copy::Gone) && !has(Copy::Before) && !has(Copy::After);
                let sent_before = (i..6).any(|j| on(j, Copy::Before) > 0);
                prop_assert!(!acked || taken || sent_before, "{i} skipped: from {start}");
            }
            let in_order = asked.iter().all(|n| {
                let had = |c: &Copy| matches!(c, Copy::Before | Copy::Gone);
                let past = n.iter().rposition(had).map_or(0, |i| i + 1);
                n[..past].iter().all(had) && (past == 0 || n[past - 1] == Copy::Before)
            });
            let older = (start..6).any(|i| on(i, Copy::Before) >= 2);
            prop_assert!(!in_order || !older, "older read: from {start}");
        }
    }

    /// Why (rule `held`): retention took a log's start everywhere, and nodes that never held it
    /// name a gap that never fills: a reader starts where they hold the log, not at the gap.
    #[test]
    fn a_start_is_not_a_gap_that_every_node_names() {
        let c = |seq| cursor_from_wire(at(&[("w", seq)]), "s");
        let new = |seq| (c(seq), c(0), Cursor::new());
        assert_eq!(start_at(vec![new(50), new(60)]), c(50));
        assert_eq!(
            start_at(vec![new(50), (c(55), Cursor::new(), Cursor::new())]),
            c(55)
        );
        assert_eq!(start_at(vec![]), Cursor::new());
    }

    fn at(logs: &[(&str, u64)]) -> WireCursor {
        logs.iter().map(|&(w, seq)| (w.into(), 1, seq)).collect()
    }

    /// Why (the StartTime model in crates/models/src/start_time.rs, `MC_start_one_node`): a node
    /// that holds nothing of the stream, or not its last batches, answers a time with less than
    /// the others, and a reader that asked it alone read events logged before that time. Enough
    /// of the stream's nodes are asked and the furthest taken, wherever the node behind is.
    #[tokio::test]
    async fn a_reader_starts_at_a_time_past_what_a_node_behind_missed() {
        let held = || Some((at(&[("a", 7), ("b", 3)]), vec![], vec![]));
        let past = || at(&[("a", 9), ("b", 3)]);
        for behind in [
            Some((vec![], vec![], vec![])),
            Some((at(&[("a", 2)]), vec![], vec![])),
            None,
            // (one that lacks what others logged since, and one whose retention took it)
            Some((past(), at(&[("a", 7)]), vec![])),
            Some((past(), vec![], at(&[("a", 9)]))),
        ] {
            for i in 0..3 {
                let mut answers = vec![held(), held()];
                answers.insert(i, behind.clone());
                let client = Client::connect(&nodes(&answers).await, "tok").unwrap();
                for start in [Start::Time(5), Start::End] {
                    let c = client.consumer("s", "g", start).await.unwrap();
                    let want = cursor_from_wire(at(&[("a", 7), ("b", 3)]), "s");
                    assert_eq!(c.cursor(), &want, "node {i} answers {behind:?}");
                }
            }
        }
    }

    /// Why: with fewer nodes answering than hold a copy of every acknowledged batch between
    /// them, a start would be a guess: opening fails, rather than starting anywhere.
    #[tokio::test]
    async fn a_reader_that_too_few_nodes_answer_does_not_open() {
        let held = || Some((at(&[("a", 7)]), vec![], vec![]));
        for answers in [vec![None], vec![held(), None, None]] {
            let client = Client::connect(&nodes(&answers).await, "tok").unwrap();
            let e = client.consumer("s", "g", Start::Time(5)).await.err();
            let e = format!("{:#}", e.unwrap());
            assert!(e.contains("where a reader of s starts"), "{e}");
        }
    }
}
