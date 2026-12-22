//! `fork(A, at, B)`: the owned streams' fork, which a node's
//! owner serves (`OwnerReq::Fork`, through `addon::Addon::fork`).

use anyhow::Result;
use bytes::Bytes;
use leader0_node::owner::{Copy, ForkHost, batches, best, from_zero, run_of};
use leader0_wire::proto::Control;
use leader0_wire::proto::{Batch, OWNER};
use leader0_wire_agents::fork::{ForkRefused, fork_event, resume_step};

/// The bytes of the batches a fork copies at most in one append (`Owner::append`'s frame
/// takes 16 MiB, in JSON numbers up to four bytes a byte).
const FORK_BATCH_BYTES: usize = 256 << 10;

/// `fork(A, at, B)` (the model is `crates/models/src/fork.rs`,
/// `Forks`): copies owned stream `from`'s first `at` events into owned stream `to`, each at its
/// sequence number, then the fork event (`fork_event`) at `at`, and returns `to`'s owner, at
/// `epoch`: its own events go on at `at + 1`; and the bytes of the events it copied. Idempotent on
/// (`from`, `at`, `to`): a retry after a crash goes on from where the copy got to; one after
/// the fork finished returns None, and takes nothing over. A refused fork takes nothing over,
/// but one of events `from`'s readers are not told of yet, where the copy finds it
/// (`BeyondEnd`): `to` is a prefix of the fork then, which asked again goes on.
/// While it copies, readers of `to` read a prefix of the fork.
pub async fn fork<H: ForkHost>(
    host: &H,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> Result<(Option<H::Owner>, u64)> {
    // (a stream is a whole prefix of itself: its live owner would be fenced for it)
    if from == to {
        return Err(ForkRefused::Exists.into());
    }
    // A owned, and held as far as `at` by a node: else refused before anything is read
    let copies = host.copies(from).await?;
    if !copies.iter().any(|c| !c.log.is_empty()) {
        return Err(ForkRefused::NotOwned.into());
    }
    let held = copies.iter().map(|c| c.held).max().unwrap_or(0);
    if at > held {
        return Err(ForkRefused::BeyondEnd(held).into());
    }
    let fork = fork_event(from, at);
    // Start(c): B as its readers read it, against A, before anything is claimed (rules
    // `check_prefix`, `committed_only`, `hide_superseded`: A's readers read committed events,
    // and no superseded owner's)
    let (mut a, mut b) = (Seqs::new(host, from), Seqs::new(host, to));
    let beyond = |k| anyhow::Error::from(ForkRefused::BeyondEnd(k));
    let mut k = 0;
    while let Some(e) = b.next().await? {
        let x = match k < at {
            true => Some(a.next().await?.ok_or_else(|| beyond(k))?),
            false => None,
        };
        if resume_step(k, x.as_ref(), &e, &fork)? {
            return Ok((None, 0));
        }
        k += 1;
    }
    if b.plain {
        return Err(ForkRefused::Exists.into());
    }
    // what B's best copy holds past what its readers read (an owner's appends no reader was
    // told of yet: another owner's, or an attempt's that died): compared as well, before
    // anything is claimed
    // Limitation: a superseded owner's entry on that copy is compared too, and refuses a fork
    // its readers would take; the copies of a majority if that ever refuses one
    let copies: Vec<Copy> = (host.copies(to).await?.into_iter())
        .filter(|c| from_zero(&c.log))
        .collect();
    if let Some(c) = best(&copies).cloned() {
        while k < c.held {
            let (run, end) = run_of(&c.log, k);
            let got = host
                .fetch_log(c.node, to, (run, k, end.min(c.held)), 1 << 20)
                .await?;
            anyhow::ensure!(
                !got.is_empty(),
                "node {} holds nothing of {to} at {k}",
                c.node
            );
            for e in got.iter().flat_map(|b| b.events()) {
                let x = match k < at {
                    true => Some(a.next().await?.ok_or_else(|| beyond(k))?),
                    false => None,
                };
                if resume_step(k, x.as_ref(), &(e.event_time_us, e.payload), &fork)? {
                    return Ok((None, 0));
                }
                k += 1;
            }
        }
    }
    let mut o = host.takeover(to, epoch).await?;
    let mut copied = 0;
    // B's owner holds what was compared, no more and no less: an append past the look (a
    // writer's, raced) is no fork's, and the next ask compares it
    anyhow::ensure!(
        host.next_seq(&o) == k,
        "{to} changed as it was compared: ask again"
    );
    // Copy(c): A's events from B's length (rule `resume_len`), a batch an append, each
    // charged; fenced by a newer claim of B (rule `fence`)
    while k < at {
        let (mut batch, mut bytes) = (vec![], 0);
        while k + (batch.len() as u64) < at {
            let Some(e) = a.peek().await? else { break };
            if !batch.is_empty() && bytes + e.1.len() > FORK_BATCH_BYTES {
                break;
            }
            bytes += e.1.len();
            batch.push(a.next().await?.expect("peeked"));
        }
        if batch.is_empty() {
            return Err(beyond(k));
        }
        copied += bytes as u64;
        let events: Vec<(u64, &[u8])> = batch.iter().map(|e| (e.0, &e.1[..])).collect();
        host.append(&mut o, &events).await?;
        k += batch.len() as u64;
    }
    // Finish(c): the fork event at `at` (rule `stop_at`)
    let event: [(u64, &[u8]); 1] = [(leader0_wire::cursor::now_ms() * 1000, &fork)];
    host.append(&mut o, &event).await?;
    Ok((Some(o), copied + fork.len() as u64))
}

/// Bytes of an owned stream's events a reader holds ahead of the next sequence number (one
/// owner log read before the one before it) before it gives up.
/// Limitation: 64 MiB; read the logs in the order of the runs if a fork ever needs more.
const AHEAD_BYTES: usize = 64 << 20;

/// An owned stream's events (time, payload) by sequence number from 0, as its readers read
/// them: a read at a time, never the stream. `plain`: it holds a writer's events too.
struct Seqs<'a, H> {
    host: &'a H,
    stream: String,
    cursor: leader0_wire::proto::WireCursor,
    next: u64,
    ahead: std::collections::BTreeMap<u64, (u64, Bytes)>,
    ahead_bytes: usize,
    done: bool,
    plain: bool,
}

impl<'a, H: ForkHost> Seqs<'a, H> {
    fn new(host: &'a H, stream: &str) -> Seqs<'a, H> {
        Seqs {
            host,
            stream: stream.into(),
            cursor: vec![],
            next: 0,
            ahead: Default::default(),
            ahead_bytes: 0,
            done: false,
            plain: false,
        }
    }

    /// The next event, None once the readers read no further.
    async fn peek(&mut self) -> Result<Option<&(u64, Bytes)>> {
        while !self.done && !self.ahead.contains_key(&self.next) {
            let batches = self.poll().await?;
            self.done = batches.is_empty();
            for b in batches {
                let log = &b.id.log;
                let end = b.end_seq();
                match self
                    .cursor
                    .iter_mut()
                    .find(|c| c.0 == log.writer && c.1 == log.epoch)
                {
                    Some(c) => c.2 = c.2.max(end),
                    None => self.cursor.push((log.writer.clone(), log.epoch, end)),
                }
                if log.writer != OWNER {
                    self.plain = true;
                    continue;
                }
                for (seq, e) in (b.id.first_seq..).zip(b.events()) {
                    if seq >= self.next {
                        self.ahead_bytes += e.payload.len();
                        self.ahead.insert(seq, (e.event_time_us, e.payload));
                    }
                }
            }
            anyhow::ensure!(
                self.ahead_bytes <= AHEAD_BYTES,
                "read {} bytes ahead of {}",
                self.ahead_bytes,
                self.next
            );
        }
        Ok(self.ahead.get(&self.next))
    }

    /// The stream's next batches past the cursor, as a reader of this node's door reads them
    /// (`Control::ReadCursor`: a stream it does not hold, from one of its nodes).
    async fn poll(&mut self) -> Result<Vec<Batch>> {
        let c = Control::ReadCursor {
            stream: self.stream.clone(),
            cursor: self.cursor.clone(),
            max_bytes: 1 << 20,
            times: false,
        };
        batches(&self.host.read(&c).await?)
    }

    async fn next(&mut self) -> Result<Option<(u64, Bytes)>> {
        self.peek().await?;
        let e = self.ahead.remove(&self.next);
        if let Some(e) = &e {
            self.next += 1;
            self.ahead_bytes -= e.1.len();
        }
        Ok(e)
    }
}

/// A fork served by a node's owner (`Alone`); the SDK's, over TCP, is tests/agents/fork.rs.
#[cfg(test)]
mod props_fork {
    use super::*;
    use crate::test_util::Node;
    use leader0_node::node::NodeConfig;
    use leader0_node::owner::{Alone, Local};
    use leader0_wire::proto::{OwnerCode, OwnerReq, OwnerResp};
    use std::sync::Arc;

    async fn node(d: &std::path::Path) -> Arc<Node> {
        let mut c = NodeConfig::single(1, "a", d.into(), "tok".into());
        c.target_copies = 1;
        crate::test_util::open(c).await
    }

    async fn ask(node: &Arc<Node>, req: OwnerReq) -> OwnerResp {
        let body = Local::serve(node, req, Bytes::new()).await;
        leader0_wire::proto::decode_owner(&body).unwrap().0
    }

    /// Waits until `stream`'s readers read `n` events: the last once its owner has told the
    /// node it is acknowledged, in the background.
    async fn read_to(h: &Alone<crate::Agents>, stream: &str, n: u64) {
        let all = async {
            loop {
                let (mut seqs, mut got) = (Seqs::new(h, stream), 0);
                while seqs.next().await.unwrap().is_some() {
                    got += 1;
                }
                if got == n {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };
        let most = std::time::Duration::from_secs(60);
        tokio::time::timeout(most, all).await.expect("read");
    }

    /// Why: a fork's owner holds the events copied, a batch of at most `FORK_BATCH_BYTES`
    /// an append, then the fork event, stamped now, at `at`; the fork is charged the bytes
    /// it copied and its event's.
    #[tokio::test]
    async fn a_fork_copies_the_prefix_and_charges_its_bytes() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let h = Alone(n.clone());
        let mut a = h.takeover("a", 1).await.unwrap();
        let big = vec![7u8; FORK_BATCH_BYTES / 2 + 1];
        let events: Vec<(u64, Vec<u8>)> = (0..4).map(|i| (i + 1, big.clone())).collect();
        for (t, p) in &events {
            let s = h.next_seq(&a);
            assert_eq!(h.append(&mut a, &[(*t, p)]).await.unwrap(), s);
        }
        let at = 3;
        let before = leader0_wire::cursor::now_ms() * 1000;
        let (o, bytes) = fork(&h, "a", at, "b", 1).await.unwrap();
        let o = o.expect("a fork's owner");
        let after = leader0_wire::cursor::now_ms() * 1000;
        let fe = leader0_wire_agents::fork::fork_event("a", at);
        assert_eq!(bytes, 3 * big.len() as u64 + fe.len() as u64);
        assert_eq!(h.next_seq(&o), at + 1);
        read_to(&h, "b", at + 1).await;
        let mut b = Seqs::new(&h, "b");
        for e in &events[..at as usize] {
            let g = b.next().await.unwrap().expect("a copied event");
            assert_eq!((g.0, &g.1[..]), (e.0, &e.1[..]));
        }
        let (t, p) = b.next().await.unwrap().expect("the fork event");
        assert_eq!(&p[..], &fe[..]);
        assert!((before..=after).contains(&t), "{before} <= {t} <= {after}");
        assert!(b.next().await.unwrap().is_none());
        // asked again, the fork is done: nothing more is taken over or charged
        assert!(matches!(
            fork(&h, "a", at, "b", 2).await.unwrap(),
            (None, 0)
        ));
    }

    /// Why: a fork asked again of a node once it is whole is answered whole, its length the
    /// fork event's number plus one, nothing taken over.
    #[tokio::test]
    async fn a_fork_asked_again_once_whole_answers_whole() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let h = Alone(n.clone());
        let mut a = h.takeover("a", 1).await.unwrap();
        for k in 0..3 {
            h.append(&mut a, &[(k, b"e")]).await.unwrap();
        }
        let f = |epoch| OwnerReq::Fork {
            from: "a".into(),
            at: 2,
            to: "b".into(),
            epoch,
        };
        let r = ask(&n, f(1)).await;
        assert!(
            matches!(
                r,
                OwnerResp::Forked {
                    whole: false,
                    len: 3,
                    ..
                }
            ),
            "{r:?}"
        );
        let r = ask(&n, f(2)).await;
        assert!(
            matches!(
                r,
                OwnerResp::Forked {
                    whole: true,
                    epoch: 0,
                    len: 3,
                    bytes: 0
                }
            ),
            "{r:?}"
        );
    }

    /// Why: a fork a client gave up on goes on at its node (a request is served whole), and a
    /// fork asked again meanwhile waits for it: it finds the fork copied, or copies what is
    /// left, and is never told the stream changed under it.
    #[tokio::test]
    async fn a_fork_asked_while_the_node_still_copies_it_waits_for_it() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let h = Alone(n.clone());
        let mut a = h.takeover("a", 1).await.unwrap();
        let big = vec![7u8; FORK_BATCH_BYTES / 2 + 1];
        for k in 0..12 {
            h.append(&mut a, &[(k, &big)]).await.unwrap();
        }
        for (k, wait) in [0u64, 1, 3, 10, 30].into_iter().enumerate() {
            let to = format!("b{k}");
            let f = |epoch| OwnerReq::Fork {
                from: "a".into(),
                at: 12,
                to: to.clone(),
                epoch,
            };
            let first = tokio::spawn({
                let (n, req) = (n.clone(), f(1));
                async move { ask(&n, req).await }
            });
            tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
            let r = ask(&n, f(2)).await;
            assert!(
                matches!(r, OwnerResp::Forked { len: 13, .. }),
                "{wait} ms: {r:?}"
            );
            let r = first.await.unwrap();
            assert!(
                matches!(
                    r,
                    OwnerResp::Forked { len: 13, .. }
                        | OwnerResp::Refused {
                            code: OwnerCode::Fenced,
                            ..
                        }
                ),
                "{wait} ms, the first: {r:?}"
            );
        }
    }

    /// Why: a fork reads the stream as its readers do, every owner's log in order across
    /// claims (`Seqs`): each log's place in the cursor is its own.
    #[tokio::test]
    async fn a_fork_reads_every_claim_s_events_in_order() {
        let d = tempfile::tempdir().unwrap();
        let n = node(d.path()).await;
        let h = Alone(n.clone());
        for (epoch, k) in [(1, 0), (2, 2), (3, 4)] {
            let mut o = h.takeover("a", epoch).await.unwrap();
            for i in k..k + 2 {
                h.append(&mut o, &[(i, format!("{i}").as_bytes())])
                    .await
                    .unwrap();
            }
        }
        read_to(&h, "a", 6).await;
        let mut seqs = Seqs::new(&h, "a");
        let mut got = vec![];
        while let Some(e) = seqs.next().await.unwrap() {
            got.push(String::from_utf8(e.1.to_vec()).unwrap());
        }
        assert_eq!(got, ["0", "1", "2", "3", "4", "5"]);
        assert!(!seqs.plain);
        // (each claim's log once in the cursor, at its end)
        let at = |e| (OWNER.to_string(), e, 2 * e);
        assert_eq!(seqs.cursor, [at(1), at(2), at(3)]);
    }
}
