//! A node's part of a copy of a prefix's streams into another cluster (`Kind::Import`; the Import
//! model, crates/models/src/import.rs): what a node of the source holds, and what one of the
//! target takes. Each batch keeps its bytes, its identity and when it was accepted.

use super::*;
use crate::addon::Addon;
use bytes::Buf;
use leader0_wire::import::{HeldLog, Import, Imported, Position, Settle};
use std::collections::BTreeSet;

/// Streams, or positions, an answer names at most.
const PAGE: usize = 1000;

impl<A: Addon> LocalNode<A> {
    /// Serves a copy's request, which only the cluster's token may make.
    pub(super) async fn import(self: &Arc<Self>, f: Frame) -> Result<Frame> {
        let (req, tail): (Import, Bytes) = decode_owner(&f.body)?;
        let answer = match req {
            Import::Streams { prefix, after } => {
                let (names, more) = self.store.known(&prefix, &after, PAGE)?;
                let node = self.cfg.id;
                Imported::Streams { node, names, more }
            }
            Import::Held { stream } => self.held_for_copy(&stream)?,
            Import::Fetch { log, from } => {
                let (times, batches) = self.fetch_for_copy(&log, from).await?;
                let body = encode_timed_batches(&times, &batches);
                return Ok(Frame::new(Kind::TimedBatches, f.req_id, body));
            }
            Import::Positions { prefix, after } => self.positions_for_copy(&prefix, after)?,
            Import::Take { token } => self.take_copied(token, tail).await?,
            Import::Own { token, own } => {
                let Control::Own { stream, .. } = &*own else {
                    bail!("a copy hands over a Control::Own")
                };
                let _admitted = self.admit_copy(stream, token)?;
                // (as a hand-off's: one fenced at a newer owner, or deleted, keeps its own)
                let answer = self.owned_control(*own).await?;
                let kept = |r: &Refused| matches!(r, Refused::Fenced(_) | Refused::Deleted(_));
                ensure!(
                    matches!(&answer, ControlResp::Copy { refused, .. } if refused.as_ref().is_none_or(kept)),
                    "the owner's copy is not taken: {answer:?}"
                );
                Imported::Done
            }
            Import::Settle {
                token,
                stream,
                with,
            } => {
                let _admitted = self.admit_copy(&stream, token)?;
                self.settle_copied(&stream, with).await?;
                Imported::Done
            }
            Import::Commit { token, at } => {
                let _admitted = self.admit_import(&at.stream, token)?;
                cursor_fits(&at.cursor)?;
                let cursor = crate::store::cursor_from_wire(at.cursor.clone(), &at.stream);
                (self.commit_ranked(&at.group, &at.stream, &cursor, at.generation)).await?;
                Imported::Done
            }
        };
        let body = serde_json::to_vec(&answer)?;
        Ok(Frame::new(Kind::ControlResp, f.req_id, body.into()))
    }

    /// `admit_import`, for a stream this node holds: another keeps nothing it is handed of it.
    fn admit_copy(&self, stream: &str, token: Option<u64>) -> Result<suspend::Admitted> {
        ensure!(
            !stream.starts_with("__") && self.holds(stream),
            "stream {stream:?} is not this node's by its list of nodes"
        );
        self.admit_import(stream, token)
    }

    fn held_for_copy(&self, stream: &str) -> Result<Imported> {
        let here: HashMap<LogId, (u64, u64)> = (self.store.frontiers(Some(stream)).into_iter())
            .map(|f| (f.log, (f.contiguous, f.high)))
            .collect();
        let (ends, _) = self.store.ends(stream)?;
        let logs = ends.into_iter().map(|(l, (trimmed, _))| {
            // (none: retention took all of it. Its end is not that of `ends`, which counts a
            // batch still on its way to the disk)
            let (whole, end) = here.get(&l).copied().unwrap_or_default();
            HeldLog {
                writer: l.writer,
                epoch: l.epoch,
                trimmed,
                whole: whole.max(trimmed),
                end: end.max(trimmed),
            }
        });
        Ok(Imported::Held {
            floor: self.store.floor(stream),
            logs: logs.collect(),
            own: self.handed_copy(stream)?.map(Box::new),
        })
    }

    /// The log's batches from `from` on that this node's log holds, or the object store's where
    /// that begins earlier: about half a frame of them, or none.
    async fn fetch_for_copy(&self, log: &LogId, from: u64) -> Result<(Vec<u64>, Bytes)> {
        let max = MAX_FRAME_BYTES / 2;
        let here = (self.log_batches_shared(log, from, max, leader0_storage::Lsn::MAX))
            .map_err(anyhow::Error::msg)?;
        let mut of: Vec<(u64, Bytes)> = (here.into_iter())
            .map(|(b, lsn)| (self.store.time_at(lsn).unwrap_or(0), b))
            .collect();
        if let Some(u) = &self.uploader {
            u.adopted(self).await?;
            let cold = u
                .read_cold(self, log, from, &crate::obj::BACKGROUND)
                .await?;
            let first = |b: Option<&Bytes>| match b {
                Some(b) => Batch::parse(b.clone()).map(|b| b.id.first_seq),
                None => Ok(u64::MAX),
            };
            if let Some(c) = cold
                && first(c.batches.first())? < first(of.first().map(|x| &x.1))?
            {
                of = c.accept_ms.into_iter().zip(c.batches).collect();
            }
        }
        let (mut times, mut out) = (vec![], BytesMut::new());
        for (at, b) in of {
            if Batch::parse(b.clone())?.end_seq() <= from {
                continue; // (a chunk is whole: it may begin before)
            }
            if !times.is_empty() && out.len() + b.len() > max {
                break;
            }
            times.push(at);
            out.put_u32_le(b.len() as u32);
            out.put_slice(&b);
        }
        Ok((times, out.freeze()))
    }

    fn positions_for_copy(
        &self,
        prefix: &str,
        after: Option<(String, String)>,
    ) -> Result<Imported> {
        let after = after.map(|(group, stream)| position_key(&group, &stream));
        let g = self.compact.lock();
        let past = (
            after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
            std::ops::Bound::Unbounded,
        );
        let (mut of, mut bytes, mut more) = (vec![], 0, false);
        for (key, (_, _, payload)) in g
            .get(POSITIONS)
            .into_iter()
            .flat_map(|m| m.range(past.clone()))
        {
            let Some((group, stream)) = std::str::from_utf8(key)
                .ok()
                .and_then(|k| k.split_once('\0'))
            else {
                continue;
            };
            if stream.starts_with(prefix) {
                more = of.len() == PAGE || bytes > MAX_FRAME_BYTES / 4;
                if more {
                    break;
                }
                bytes += key.len() + payload.len();
                let (generation, cursor) = decode_position(payload)?;
                of.push(Position {
                    group: group.into(),
                    stream: stream.into(),
                    generation,
                    cursor,
                });
            }
        }
        Ok(Imported::Positions { of, more })
    }

    /// Stores a copy's batches as a restore's are, unfenced and each with when it was accepted.
    async fn take_copied(&self, token: Option<u64>, body: Bytes) -> Result<Imported> {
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
        Ok(Imported::Took { expired })
    }

    /// The stream's delete floor and where its logs begin, on disk as this returns (the Import
    /// model, `floors`, `begins` and `on_disk`).
    async fn settle_copied(&self, stream: &str, with: Settle) -> Result<()> {
        if with.floor > self.store.floor(stream) {
            let below = with.floor - 1;
            if let Some((epoch, at, b)) = self.delete_record(stream, &[below])? {
                self.store_local(&Batch::parse(b)?, false).await?;
                self.deleted(stream, epoch, at);
            }
        }
        for (writer, epoch, seq) in with.begins {
            let stream = stream.into();
            self.store.gone_below(
                &LogId {
                    stream,
                    writer,
                    epoch,
                },
                seq,
            );
        }
        self.checkpoint().await
    }
}
