//! A node's part of a copy of a prefix's streams into another cluster (`Kind::Import`; the Import
//! model, crates/models/src/import.rs): what a node of the source holds, and what one of the
//! target takes. Each batch keeps its bytes, its identity and when it was accepted.

use super::*;
use crate::addon::Addon;
use bytes::Buf;
use leader0_wire::import::{HeldLog, Import, Imported, Position, Settle};
use std::collections::BTreeSet;

/// Streams, or positions, an answer names at most.
const PAGE: usize = if cfg!(test) { 2 } else { 1000 };
/// Writer logs an answer names at most: a stream may have a million, retired ones counted.
const LOGS: usize = if cfg!(test) { 2 } else { 20_000 };
/// The bytes of batches, or of positions, an answer holds at most, but for a first that is larger.
/// (A test's: two of its batches, each with its length.)
pub(super) const BYTES: usize = if cfg!(test) { 124 } else { MAX_FRAME_BYTES / 2 };

impl<A: Addon> LocalNode<A> {
    /// Serves a copy's request, which only the cluster's token may make.
    pub(super) async fn import(self: &Arc<Self>, f: Frame) -> Result<Frame> {
        let (req, tail): (Import, Bytes) = decode_owner(&f.body)?;
        let answer = match req {
            Import::Streams { prefix, after } => {
                let (names, more) = self.store.known(&prefix, &after, PAGE)?;
                let mut names: BTreeSet<String> = names.into_iter().collect();
                let cold = self.remote_logs(b"").await?.into_iter().map(|l| l.stream);
                names.extend(cold.filter(|s| *s > after && s.starts_with(&prefix)));
                Imported::Streams {
                    node: self.cfg.id,
                    more: more || names.len() > PAGE,
                    names: names.into_iter().take(PAGE).collect(),
                }
            }
            Import::Held { stream, after } => self.held_for_copy(&stream, after).await?,
            Import::Fetch { log, from } => {
                let (times, batches) = self.fetch_for_copy(&log, from).await?;
                let body = encode_timed_batches(&times, &batches);
                return Ok(Frame::new(Kind::TimedBatches, f.req_id, body));
            }
            Import::Positions { prefix, after } => self.positions_for_copy(&prefix, after)?,
            Import::Take { token, keep } => self.take_copied(token, keep, tail).await?,
            Import::Own { token, own } => {
                let Control::Own { stream, ckpt, .. } = &*own else {
                    bail!("a copy hands over a Control::Own")
                };
                let (handed, stream) = (*ckpt, stream.clone());
                let _admitted = self.admit_copy(&stream, token)?;
                // (as a hand-off's: one fenced at a newer owner, or deleted, keeps its own)
                let answer = self.owned_control(*own).await?;
                let kept = |r: &Refused| matches!(r, Refused::Fenced(_) | Refused::Deleted(_));
                ensure!(
                    matches!(&answer, ControlResp::Copy { refused, .. } if refused.as_ref().is_none_or(kept)),
                    "the owner's copy is not taken: {answer:?}"
                );
                // (a checkpoint the node does not hold is dropped, and an owner could not build
                // its state here)
                ensure!(
                    matches!(&answer, ControlResp::Copy { refused, ckpt, .. } if refused.is_some() || *ckpt >= handed),
                    "the log from the owner's checkpoint {handed:?} on is not here: {answer:?}"
                );
                self.still_copied(&stream)?;
                Imported::Done
            }
            Import::Settle {
                token,
                stream,
                with,
            } => {
                let _admitted = self.admit_copy(&stream, token)?;
                self.settle_copied(&stream, with).await?;
                self.still_copied(&stream)?;
                Imported::Done
            }
            Import::Commit { token, at } => {
                let _admitted = self.admit_import(&at.stream, token)?;
                cursor_fits(&at.cursor)?;
                let cursor = crate::store::cursor_from_wire(at.cursor.clone(), &at.stream);
                let missed = Missed::from_wire(at.missed);
                self.commit_ranked(&at.group, &at.stream, &cursor, missed, at.generation)
                    .await?;
                Imported::Done
            }
        };
        let body = serde_json::to_vec(&answer)?;
        Ok(Frame::new(Kind::ControlResp, f.req_id, body.into()))
    }

    /// `admit_import`, for a stream this node holds: another keeps nothing it is handed of it.
    fn admit_copy(&self, stream: &str, token: Option<u64>) -> Result<suspend::Admitted> {
        self.still_copied(stream)?;
        self.admit_import(stream, token)
    }

    /// Whether the stream is this node's: asked as it is let in, and again once what was copied
    /// of it is stored (the Import model, `asks_again`). A list that takes it from this node
    /// after that finds it here to hand off; one before may not have.
    fn still_copied(&self, stream: &str) -> Result<()> {
        ensure!(
            !stream.starts_with("__") && self.holds(stream),
            "stream {stream:?} is not this node's by its list of nodes"
        );
        Ok(())
    }

    /// A log the node's disk knows nothing of, and its object store does, too (a node replaced
    /// empty: `read_tier_cold`).
    async fn held_for_copy(&self, stream: &str, after: Option<(String, u64)>) -> Result<Imported> {
        let floor = self.store.floor(stream);
        let mut held = self.store.logs_held(stream).map_err(anyhow::Error::msg)?;
        let mut key = (stream.len() as u16).to_le_bytes().to_vec();
        key.extend_from_slice(stream.as_bytes());
        for log in self.remote_logs(&key).await? {
            let db = self.store.db();
            let first = db.remote_after(&log, 0).map_err(anyhow::Error::msg)?;
            let ends = db.remote_ends(&log).map_err(anyhow::Error::msg)?;
            if let Some(((_, row), (_, end))) = first.zip(ends)
                && log.epoch >= floor
            {
                let first = row.from;
                let (writer, epoch) = (log.writer, log.epoch);
                (held.entry((writer.clone(), epoch))).or_insert_with(|| HeldLog {
                    writer,
                    epoch,
                    gone: if first > 0 { vec![(0, first)] } else { vec![] },
                    whole: 0,
                    end,
                });
            }
        }
        let mut logs = held.into_iter().filter(|(k, _)| Some(k) > after.as_ref());
        let page: Vec<_> = logs.by_ref().take(LOGS).map(|(_, l)| l).collect();
        Ok(Imported::Held {
            floor,
            logs: page,
            more: logs.next().is_some(),
            own: self.handed_copy(stream)?.map(Box::new),
        })
    }

    /// The logs the object store holds chunks of, of a tier stream (`read_tier_cold` reads no
    /// other's there), whose key begins with `key`: all of them, as the store is looked at first.
    async fn remote_logs(&self, key: &[u8]) -> Result<Vec<LogId>> {
        let Some(u) = &self.uploader else {
            return Ok(vec![]);
        };
        u.adopted(self).await?;
        let logs = self.store.db().remote_logs(key);
        let mut logs = logs.map_err(anyhow::Error::msg)?;
        logs.retain(|l| self.tier_class(&l.stream));
        Ok(logs)
    }

    /// The log's batches from `from` on, or none past it: about half a frame of them, up to the
    /// first hole. What this node's log lacks there the object store may hold, so the next ask,
    /// from the hole, looks there first. An error where it holds more and cannot give it.
    async fn fetch_for_copy(&self, log: &LogId, from: u64) -> Result<(Vec<u64>, Bytes)> {
        let next = || self.store.ids(log, from, 1).map_err(anyhow::Error::msg);
        let was = next()?;
        let here = (self.log_batches_shared(log, from, BYTES, leader0_storage::Lsn::MAX))
            .map_err(anyhow::Error::msg)?;
        let mut of = vec![];
        for (b, lsn) in here {
            of.push((self.store.time_at(lsn).unwrap_or(0), Batch::parse(b)?));
        }
        let first = |of: &[(u64, Batch)]| of.first().map_or(u64::MAX, |(_, b)| b.id.first_seq);
        if first(&of) > from
            && let Some(u) = &self.uploader
        {
            u.adopted(self).await?;
            let read = u.read_cold(self, log, from, &crate::obj::BACKGROUND);
            if let Some(c) = read.await? {
                let mut cold = vec![];
                for (at, b) in c.accept_ms.into_iter().zip(c.batches) {
                    let b = Batch::parse(b)?;
                    // (a chunk is whole: it may begin before)
                    if b.end_seq() > from {
                        cold.push((at, b));
                    }
                }
                if first(&cold) < first(&of) {
                    of = cold;
                }
            }
        }
        let (mut times, mut out, mut end) = (vec![], BytesMut::new(), first(&of));
        for (at, b) in of {
            let full = !times.is_empty() && out.len() + b.bytes.len() > BYTES;
            if full || b.id.first_seq > end {
                break;
            }
            end = b.end_seq();
            times.push(at);
            out.put_u32_le(b.bytes.len() as u32);
            out.put_slice(&b.bytes);
        }
        // (there before the read and after it: neither new nor just dropped)
        ensure!(
            !times.is_empty() || was.is_empty() || was != next()?,
            "{log:?}: the batch at {} is held back until the stream's nodes agree on it: run a \
             repair there first",
            was[0].0
        );
        Ok((times, out.freeze()))
    }

    fn positions_for_copy(
        &self,
        prefix: &str,
        after: Option<(String, String)>,
    ) -> Result<Imported> {
        let after = after.map(|(group, stream)| position_key(&group, &stream));
        let g = self.compact.get(POSITIONS).map(|m| m.lock());
        let past = (
            after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
            std::ops::Bound::Unbounded,
        );
        let (mut of, mut bytes, mut more) = (vec![], 0, false);
        let all = (g.iter()).flat_map(|m| m.range(past.clone()));
        let named = all.filter_map(|(key, (_, _, payload))| {
            let (group, stream) = std::str::from_utf8(key).ok()?.split_once('\0')?;
            Some((group, stream, payload))
        });
        for (group, stream, payload) in named {
            if stream.starts_with(prefix) {
                more = of.len() == PAGE || bytes > BYTES;
                if more {
                    break;
                }
                bytes += group.len() + stream.len() + payload.len();
                let (generation, cursor, missed) = decode_position(payload)?;
                of.push(Position {
                    group: group.into(),
                    stream: stream.into(),
                    generation,
                    cursor,
                    missed: missed.to_wire(),
                });
            }
        }
        Ok(Imported::Positions { of, more })
    }

    /// Stores a copy's batches as a restore's are, unfenced and each with when it was accepted.
    async fn take_copied(
        &self,
        token: Option<u64>,
        keep: Option<u64>,
        body: Bytes,
    ) -> Result<Imported> {
        let (times, mut rest) = decode_timed_batches(body)?;
        let mut batches = vec![];
        for at in times {
            let len = rest.get_u32_le() as usize;
            let mut b = Batch::parse(rest.split_to(len))?;
            b.accept_ms = (at > 0).then_some(at);
            batches.push(b);
        }
        let streams: BTreeSet<&str> = batches.iter().map(|b| b.id.log.stream.as_str()).collect();
        let _admitted = (streams.iter())
            .map(|s| self.admit_copy(s, token))
            .collect::<Result<Vec<_>>>()?;
        if let Some(k) = keep {
            for s in &streams {
                let k = self.store.kept(s).map_or(k, |at| at.min(k));
                self.store.keep(s, Some(k));
            }
        }
        // (as repair's: what retention needs to free any room is not taken)
        let bytes = batches.iter().map(|b| b.bytes.len() as u64).sum();
        let _taken = (self.gate.repair(bytes))
            .context("the disk is under the write gate's floor: copy again once there is room")?;
        let stored = batches.iter().map(|b| self.store_local(b, false));
        let mut expired = vec![];
        for (i, stored) in futures::future::join_all(stored)
            .await
            .into_iter()
            .enumerate()
        {
            match stored? {
                Local::Stored | Local::Duplicate => {}
                Local::Expired(_) => expired.push(i as u32),
                Local::Conflict(e) | Local::Closed(e) => bail!("a copied batch is refused: {e}"),
            }
        }
        for s in &streams {
            self.still_copied(s)?;
        }
        Ok(Imported::Took { expired })
    }

    /// The stream's delete floor and what its logs lack for good, on disk as this returns, with
    /// all the node took before (the Import model, `floors`, `begins` and `on_disk`).
    async fn settle_copied(&self, stream: &str, with: Settle) -> Result<()> {
        if with.floor > self.store.floor(stream) {
            let below = with.floor - 1;
            if let Some((epoch, at, b)) = self.delete_record(stream, &[below])? {
                self.store_local(&Batch::parse(b)?, false).await?;
                self.deleted(stream, epoch, at);
            }
        }
        for (writer, epoch, lo, hi) in with.gone {
            let stream = stream.into();
            let log = LogId {
                stream,
                writer,
                epoch,
            };
            self.store.gone_between(&log, lo, hi);
        }
        self.checkpoint().await
    }
}

#[cfg(test)]
mod model {
    use super::*;

    type Node = Arc<LocalNode>;

    async fn open(dir: &std::path::Path, with: impl FnOnce(&mut NodeConfig)) -> Node {
        let mut c = NodeConfig::single(0, "a", dir.into(), "t".into());
        c.segment_size = 1 << 20;
        with(&mut c);
        LocalNode::open(c).await.unwrap()
    }

    async fn ask(node: &Node, req: Import, batches: &[Bytes]) -> Result<Imported> {
        let (mut body, times) = (BytesMut::new(), vec![7; batches.len()]);
        for b in batches {
            body.put_u32_le(b.len() as u32);
            body.put_slice(b);
        }
        let tail = encode_timed_batches(&times, &body);
        let f = Frame::new(Kind::Import, 1, encode_owner(&req, &tail));
        Ok(serde_json::from_slice(&node.import(f).await?.body)?)
    }

    const TAKE: Import = Import::Take {
        token: None,
        keep: None,
    };

    fn log(stream: &str, writer: &str) -> LogId {
        let (stream, writer, epoch) = (stream.into(), writer.into(), 1);
        LogId {
            stream,
            writer,
            epoch,
        }
    }

    fn batch(log: &LogId, seq: u64) -> Bytes {
        Batch::encode(
            log,
            seq,
            &[(seq, format!("{}{seq}", log.writer).as_bytes())],
        )
        .unwrap()
    }

    async fn append(node: &Node, log: &LogId, seqs: &[u64]) {
        for &q in seqs {
            assert!(node.append(1, batch(log, q)).await.is_success(), "{q}");
        }
    }

    /// The first sequences a node gives of a log, asked as the copier does until there is no more.
    async fn given(node: &Node, log: &LogId) -> Vec<u64> {
        let (mut all, mut from) = (vec![], 0);
        loop {
            let (times, mut rest) = node.fetch_for_copy(log, from).await.unwrap();
            if times.is_empty() {
                return all;
            }
            for at in times {
                let len = rest.get_u32_le() as usize;
                let b = Batch::parse(rest.split_to(len)).unwrap();
                assert!(
                    b.end_seq() > from && at > 0,
                    "from {from}: {}",
                    b.id.first_seq
                );
                all.push(b.id.first_seq);
                from = b.end_seq();
            }
        }
    }

    async fn held(node: &Node, stream: &str) -> Vec<HeldLog> {
        let (mut all, mut after) = (vec![], None);
        loop {
            let stream = stream.into();
            match ask(node, Import::Held { stream, after }, &[])
                .await
                .unwrap()
            {
                Imported::Held { logs, more, .. } => {
                    assert!(logs.len() <= LOGS);
                    all.extend(logs);
                    if !more {
                        return all;
                    }
                }
                r => panic!("{r:?}"),
            }
            after = all.last().map(|l| (l.writer.clone(), l.epoch));
        }
    }

    /// Why (model rule `asks_again`): a list of nodes may take the stream from this one while it
    /// does what it is asked. What it did then is on none of the stream's nodes, and it says so:
    /// the batches, the owner's log, and what is gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_is_copied_as_the_stream_leaves_the_node_is_not_done() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let late = fake_ext::Fake {
            drops_late: true,
            looks: 1.into(),
            ..Default::default()
        };
        let list = late.attach(&node);
        let (l, stream) = (log("a/1", "w"), || "a/1".to_string());
        let own = Control::Own {
            stream: "a/2".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            acked: 0,
            gone: 0,
            ckpt: None,
            handed: true,
        };
        let gone = vec![("w".to_string(), 1, 5, 7)];
        let settle = Import::Settle {
            token: None,
            stream: stream(),
            with: Settle { floor: 0, gone },
        };
        let own = Import::Own {
            token: None,
            own: Box::new(own),
        };
        for (req, batches) in [(TAKE, vec![batch(&l, 0)]), (own, vec![]), (settle, vec![])] {
            // (its node's as it is let in, and not from then on)
            list.asked.store(false, Ordering::Relaxed);
            let said = format!("{req:?}");
            let r = ask(&node, req, &batches).await;
            assert!(list.asked.load(Ordering::Relaxed), "{said}: not let in");
            let e = r.expect_err(&said).to_string();
            assert!(e.contains("is not this node's by its list"), "{said}: {e}");
        }
        assert!(
            node.store
                .get(&Batch::parse(batch(&l, 0)).unwrap().id)
                .is_some()
        );
    }

    /// Why: a stream, a writer's log or a position left off the end of a page is left behind for
    /// good, and one frame does not hold those of a large prefix.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_page_together_names_all_of_it_once() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let names = ["a/", "a/1", "a/2", "a/3", "a/4"];
        for s in ["a", "b/1"].iter().chain(&names) {
            append(&node, &log(s, "w"), &[0]).await;
            let cursor = node.store.cursor_at(s, u64::MAX).unwrap();
            node.commit_ranked("g", s, &cursor, Default::default(), 0)
                .await
                .unwrap();
        }
        for w in ["v", "x", "y", "z"] {
            append(&node, &log("a/1", w), &[0]).await;
        }
        let (mut got, mut after) = (vec![], String::new());
        loop {
            let prefix = "a/".into();
            let r = ask(&node, Import::Streams { prefix, after }, &[]).await;
            let Imported::Streams { names, more, .. } = r.unwrap() else {
                panic!("not streams")
            };
            assert_eq!(names.len(), if more { PAGE } else { 1 });
            got.extend(names);
            if !more {
                break;
            }
            after = got.last().unwrap().clone();
        }
        assert_eq!(got, names);
        let (prefix, after) = ("a/".into(), "a/2".into());
        let r = ask(&node, Import::Streams { prefix, after }, &[]).await;
        let Imported::Streams {
            names: last, more, ..
        } = r.unwrap()
        else {
            panic!("not streams")
        };
        assert_eq!(
            (last.len(), more),
            (PAGE, false),
            "a full page, and the last"
        );
        let (mut got, mut after) = (vec![], None);
        loop {
            let prefix = "a/".into();
            let r = ask(&node, Import::Positions { prefix, after }, &[]).await;
            let Imported::Positions { of, more } = r.unwrap() else {
                panic!("not positions")
            };
            assert_eq!(of.len(), if more { PAGE } else { 1 });
            got.extend(of);
            if !more {
                break;
            }
            after = got
                .last()
                .map(|p: &Position| (p.group.clone(), p.stream.clone()));
        }
        assert_eq!(got.iter().map(|p| &p.stream).collect::<Vec<_>>(), names);
        assert_eq!(got[1].cursor, [("w".to_string(), 1, 1)]);
        let logs = held(&node, "a/1").await;
        let writers: Vec<_> = logs.iter().map(|l| &*l.writer).collect();
        assert_eq!(writers, ["v", "w", "x", "y", "z"]);
        assert!(
            logs.iter()
                .all(|l| (l.whole, l.end) == (1, 1) && l.gone.is_empty())
        );
    }

    /// Why: a group's name and a cursor are as long as their reader makes them, and an answer over a
    /// frame's size ends the copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_page_of_positions_ends_where_its_bytes_do() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let stream = "a/session-1";
        append(&node, &log(stream, "w"), &[0]).await;
        let cursor = node.store.cursor_at(stream, u64::MAX).unwrap();
        let page = async |groups: [&str; 2]| {
            for g in groups {
                node.commit_ranked(g, stream, &cursor, Default::default(), 0)
                    .await
                    .unwrap();
            }
            let r = node.positions_for_copy("a/", None).unwrap();
            let Imported::Positions { of, more } = r else {
                panic!("not positions")
            };
            (of.len(), more)
        };
        assert_eq!(page([&"g".repeat(20), &"h".repeat(20)]).await, (2, false));
        assert_eq!(page([&"e".repeat(BYTES), "f"]).await, (1, true));
    }

    /// Why: retention goes by when a batch was accepted, so one that arrived without its time
    /// would be kept in the target as long as a new one, and one with none is as old as its copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copied_batch_keeps_the_time_it_was_accepted_at() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let l = log("a/s", "w");
        let before = crate::store::now_ms();
        for (seq, at) in [(0, 7), (1, 0)] {
            let b = batch(&l, seq);
            let mut body = BytesMut::new();
            body.put_u32_le(b.len() as u32);
            body.put_slice(&b);
            let body = encode_timed_batches(&[at], &body);
            node.take_copied(None, None, body).await.unwrap();
        }
        assert_eq!(node.fetch_for_copy(&l, 0).await.unwrap().0[0], 7);
        assert!(node.fetch_for_copy(&l, 1).await.unwrap().0[0] >= before);
    }

    /// Why: what is gone may lie around a batch the node holds, past a gap that is still to be
    /// filled: taken for one range, the batch would go too, or the look for the next never ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_is_gone_around_a_batch_leaves_it() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let l = log("a/s", "w");
        let two = Batch::encode(&l, 5, &[(5, b"w5"), (6, b"w6")]).unwrap();
        ask(&node, TAKE, &[batch(&l, 0), two]).await.unwrap();
        node.store.gone_between(&l, 2, 10);
        let logs = held(&node, "a/s").await;
        assert_eq!(logs[0].gone, [(2, 5), (7, 10)]);
        assert_eq!((logs[0].whole, logs[0].end), (1, 10));
    }

    /// Why: a request that is not a copy's, a batch that is another under its identity, and a range
    /// of a log below the stream's delete are none of a copy's to take: the first two are said,
    /// and the last, whose log the delete took with it, brings nothing back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_a_copy_cannot_be_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let own = Import::Own {
            token: None,
            own: Box::new(Control::Repair),
        };
        let e = ask(&node, own, &[]).await.unwrap_err().to_string();
        assert!(e.contains("hands over"), "{e}");
        let l = log("a/s", "w");
        append(&node, &l, &[0]).await;
        let other = Batch::encode(&l, 0, &[(0, b"another")]).unwrap();
        let e = ask(&node, TAKE, &[other]).await.unwrap_err().to_string();
        assert!(e.contains("a copied batch is refused"), "{e}");
        let settle = Import::Settle {
            token: None,
            stream: "a/s".into(),
            with: Settle {
                floor: 2,
                gone: vec![("w".into(), 1, 0, 4)],
            },
        };
        ask(&node, settle, &[]).await.unwrap();
        assert_eq!(node.store.floor("a/s"), 2);
        let logs = held(&node, "a/s").await;
        assert!(logs.iter().all(|l| l.end == 1), "{logs:?}");
    }

    /// Why (the Import model, `gap_stays`): retention goes by when a batch arrived, so what it
    /// took may lie on both sides of a gap that its writer has yet to fill. The gap taken for
    /// gone, the writer is refused in the target, or its batch, taken by the source meanwhile, is
    /// left out of the last copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_gap_between_two_ranges_that_are_gone_stays_a_gap() {
        let d = tempfile::tempdir().unwrap();
        let from = open(&d.path().join("a"), |_| ()).await;
        let l = log("a/s", "w");
        append(&from, &l, &[1, 3]).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        append(&from, &l, &[0]).await;
        let one = batch(&l, 0).len() as u64;
        from.store.trim_stream("a/s", Some(one), None, 0);
        assert_eq!(given(&from, &l).await, [0]);
        let logs = held(&from, "a/s").await;
        assert_eq!(logs[0].gone, [(1, 2), (3, 4)]);
        assert_eq!((logs[0].whole, logs[0].end), (2, 4));

        let to = open(&d.path().join("b"), |_| ()).await;
        ask(&to, TAKE, &[batch(&l, 0)]).await.unwrap();
        let gone = (logs[0].gone.iter()).map(|&(lo, hi)| ("w".to_string(), 1, lo, hi));
        let settle = Import::Settle {
            token: None,
            stream: "a/s".into(),
            with: Settle {
                floor: 0,
                gone: gone.collect(),
            },
        };
        ask(&to, settle.clone(), &[]).await.unwrap();
        assert_eq!(held(&to, "a/s").await, logs);
        let Imported::Took { expired } =
            ask(&to, TAKE, &[batch(&l, 1), batch(&l, 0), batch(&l, 3)])
                .await
                .unwrap()
        else {
            panic!("not taken")
        };
        assert_eq!(expired, [0, 2]);
        append(&to, &l, &[2, 4]).await;
        // (told again, what it holds by now stays)
        ask(&to, settle, &[]).await.unwrap();
        assert_eq!(given(&to, &l).await, [0, 2, 4]);
        assert_eq!(held(&to, "a/s").await[0].whole, 5);
    }

    fn tiered(c: &mut NodeConfig, store: &std::path::Path) {
        std::fs::create_dir_all(store).unwrap();
        let url = format!("file://{}", store.display());
        c.object_store = Some(serde_json::from_value(serde_json::json!({"url": url})).unwrap());
        let class = serde_json::json!({"retention_ms": 3_600_000, "tier": true});
        for s in ["a/s", "a/t", "a/u", "b/s"] {
            (c.streams).insert(s.into(), serde_json::from_value(class.clone()).unwrap());
        }
    }

    /// Why (the Import model, `batches_first`): of a tier stream the object store alone may hold
    /// what lies between two batches still on the disk, or, once each of its nodes was replaced,
    /// all of it: passed over, it is taken for gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_the_object_store_alone_holds_is_given_wherever_it_lies() {
        let (d, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let node = open(&d.path().join("a"), |c| tiered(c, store.path())).await;
        let l = log("a/s", "w");
        append(&node, &l, &[1, 2]).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let between = crate::store::now_ms() - 200;
        append(&node, &l, &[0, 3]).await;
        for s in ["a/t", "a/u", "b/s"] {
            node.store.gone_between(&log(s, "w"), 0, 5);
            append(&node, &log(s, "w"), &[5]).await;
        }
        node.upload_pass().await.unwrap();
        assert_eq!(given(&node, &l).await, [0, 1, 2, 3]);
        // what the node holds from the place asked for on needs no object store
        let away = d.path().join("away");
        std::fs::rename(store.path(), &away).unwrap();
        for from in 0..4 {
            assert!(!node.fetch_for_copy(&l, from).await.unwrap().0.is_empty());
        }
        std::fs::rename(&away, store.path()).unwrap();
        node.apply_retention_at(between + 3_600_000).await.unwrap();
        assert_eq!(held(&node, "a/s").await[0].gone, [(1, 3)]);
        assert_eq!(given(&node, &l).await, [0, 1, 2, 3]);
        node.shutdown().await;

        let node = open(&d.path().join("empty"), |c| tiered(c, store.path())).await;
        for (prefix, after, want, last) in [
            ("a/", "", &["a/s", "a/t"][..], false),
            ("a/", "a/s", &["a/t", "a/u"], true),
            ("a/", "a/u", &[], true),
            ("b/", "", &["b/s"], true),
        ] {
            let (prefix, after) = (prefix.into(), after.into());
            let r = ask(&node, Import::Streams { prefix, after }, &[]).await;
            let Imported::Streams { names, more, .. } = r.unwrap() else {
                panic!("not streams")
            };
            assert_eq!(
                (names, more),
                (want.iter().map(|s| s.to_string()).collect(), !last)
            );
        }
        // (one that begins past 0 lacks what was before)
        assert_eq!(held(&node, "a/t").await[0].gone, [(0, 5)]);
        let logs = held(&node, "a/s").await;
        assert_eq!((logs[0].whole, logs[0].end), (0, 4));
        assert!(logs[0].gone.is_empty());
        assert_eq!(given(&node, &l).await, [0, 1, 2, 3]);
        // a chunk is as large as a pass made it: an answer holds a frame's worth
        let one = batch(&l, 0).len();
        assert_eq!(BYTES, 2 * one + 4);
        assert_eq!(node.fetch_for_copy(&l, 0).await.unwrap().0.len(), 2);
    }

    /// Why: a copy writes as much as a prefix holds. Past the room retention needs to free any,
    /// the log's next write would fail, and the node with it, for every tenant on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_waits_for_room_on_the_disk() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let l = log("a/s", "w");
        node.gate.look(Some(0), None);
        let e = ask(&node, TAKE, &[batch(&l, 0)]).await.unwrap_err();
        assert!(e.to_string().contains("write gate"), "{e}");
        assert!(given(&node, &l).await.is_empty());
        node.gate.look(None, None);
        ask(&node, TAKE, &[batch(&l, 0)]).await.unwrap();
        assert_eq!(given(&node, &l).await, [0]);
    }

    /// Why: a node holds back a batch whose bytes its peers do not agree on. "No more" at it was
    /// taken for the log's end, and what follows was left behind with no word of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_says_no_more_only_where_it_holds_no_more() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let l = log("a/s", "w");
        append(&node, &l, &[0, 1, 2]).await;
        let held_back = Batch::parse(batch(&l, 1)).unwrap();
        node.contest(&held_back);
        assert_eq!(node.fetch_for_copy(&l, 0).await.unwrap().0.len(), 1);
        let e = node.fetch_for_copy(&l, 1).await.unwrap_err();
        assert!(e.to_string().contains("repair"), "{e}");
        node.settle(&held_back.id);
        assert_eq!(given(&node, &l).await, [0, 1, 2]);
        assert_eq!(node.fetch_for_copy(&l, 3).await.unwrap().0.len(), 0);
    }

    /// Why: an owned stream's next owner builds its state from the checkpoint on. The target's
    /// retention knows of none until the owner's copy comes, which is last; and a copy that came
    /// too late for it is not to be taken for one that is whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_owned_stream_is_kept_from_its_checkpoint_while_it_is_copied() {
        let d = tempfile::tempdir().unwrap();
        let node = open(d.path(), |_| ()).await;
        let l = log("a/s", crate::proto::OWNER);
        let all: Vec<Bytes> = (0..4).map(|q| batch(&l, q)).collect();
        let own = |ckpt| Import::Own {
            token: None,
            own: Box::new(Control::Own {
                stream: "a/s".into(),
                epoch: 1,
                log: vec![(1, 0)],
                batch: None,
                gone: 0,
                acked: 4,
                ckpt: Some(ckpt),
                handed: true,
            }),
        };
        let take = |k| Import::Take {
            token: None,
            keep: Some(k),
        };
        ask(&node, take(1), &all).await.unwrap();
        ask(&node, take(2), &all[..1]).await.unwrap();
        node.store.trim_stream("a/s", Some(0), None, 0);
        assert_eq!(given(&node, &l).await, [1, 2, 3]);
        assert_eq!(held(&node, "a/s").await[0].gone, [(0, 1)]);
        ask(&node, own(1), &[]).await.unwrap();
        // (and from no earlier once its copy is there, though a node of the source lags)
        ask(&node, own(2), &[]).await.unwrap();
        ask(&node, take(1), &all[1..]).await.unwrap();
        assert_eq!(node.store.kept("a/s"), Some(1));
        ask(&node, own(1), &[]).await.unwrap();
        assert_eq!(node.store.kept("a/s"), Some(2));

        let node = open(&d.path().join("late"), |_| ()).await;
        ask(&node, TAKE, &all).await.unwrap();
        node.store.trim_stream("a/s", Some(0), None, 0);
        let e = ask(&node, own(1), &[]).await.unwrap_err();
        assert!(e.to_string().contains("from the owner's checkpoint"), "{e}");
    }
}
