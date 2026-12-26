//! Frontiers, inventories, gaps and the peers' positions.

use super::*;
use leader0_storage::Error;

/// A look at every stream the node holds that did not read whole: when it is taken again. A
/// summary that does not decode never will, and the walk of them all holds the store's lock
/// (~1.3 s at 1M streams): the next is once 50 times as long as the last took has passed.
#[derive(Default)]
pub struct Unread(Option<std::time::Instant>);

impl Unread {
    /// The last look did not read whole, and another is due.
    pub fn due(&self) -> bool {
        self.0.is_some_and(|at| crate::clock::now() >= at)
    }

    /// The last look did not read whole, and it is too soon for another.
    pub fn waits(&self) -> bool {
        self.0.is_some() && !self.due()
    }

    /// A look: `frontiers_read` of every stream.
    pub fn look(&mut self, store: &Store) -> (Vec<Frontier>, Option<Error>) {
        let from = crate::clock::now();
        let (read, unread) = store.frontiers_read(None);
        let to = crate::clock::now();
        self.0 = (unread.is_some()).then(|| Self::next(from, to));
        (read, unread)
    }

    /// When the look after one that took from `from` to `to` is due.
    fn next(from: std::time::Instant, to: std::time::Instant) -> std::time::Instant {
        to + to.duration_since(from) * 50
    }

    /// One whose next look is due at `at`.
    #[cfg(test)]
    pub fn until(at: std::time::Instant) -> Unread {
        Unread(Some(at))
    }
}

impl Store {
    /// The logs of every dormant stream (from their summaries): `stream` None. A stream whose
    /// summary predates segments retention dropped since is woken instead (`reconcile`): its
    /// logs are then in RAM. Any other `stream`: nothing. With the `since` of each of them
    /// that has retired logs (`retired_logs`), and the error of those that did not read: what
    /// goes by the list alone would take each for a stream the node does not hold.
    pub(super) fn dormant_logs(
        &self,
        g: &mut Inner,
        stream: Option<&str>,
    ) -> (Vec<Log>, HashMap<String, Lsn>, Option<Error>) {
        let (mut out, mut stale, mut since) = (vec![], vec![], HashMap::new());
        // (one stream is woken, in RAM: no summary is read for it, and none of the others')
        if stream.is_some() {
            return (out, since, None);
        }
        let floor = g.floor;
        let read = self.db.each(|name, s| {
            if g.streams.contains_key(name) {
                return;
            }
            // (and one with a gap below a log's floor: a write in flight at its checkpoint may
            // have held it, failed or lost in a crash since, and the wake takes it: as a
            // stream in RAM answers, `below_held`)
            let gap = s.logs.iter().any(|l| l.contig < l.trimmed);
            match gap || s.cold.first().is_some_and(|c| c.0 < floor) {
                true => stale.push(name.to_string()),
                false => {
                    if s.retired {
                        since.insert(name.to_string(), s.since);
                    }
                    out.extend(s.logs.into_iter().map(|l| log_of(name, l)))
                }
            }
        });
        let mut unread = read.map_err(corrupt).err();
        for name in stale {
            let woke = g.wake(&self.db, &self.reader, &name, false);
            unread = unread.or(woke.err());
        }
        (out, since, unread)
    }

    /// The retired logs of `stream` (None: of every stream), from their records: those their
    /// stream still goes by (`Inner::restore`). A stream must be in RAM, or dormant with its
    /// `since` in `dormant` (`dormant_logs`). A log in RAM is not one; a dormant stream's
    /// summary may list one too, and its entry is the one to go by.
    /// Limitation: a scan of the stream's records (of all of them for None) a listing; a count
    /// per stream, or records only of logs that cannot be woken, if listings show in a profile.
    pub(super) fn retired_logs(
        &self,
        g: &Inner,
        stream: Option<&str>,
        dormant: &HashMap<String, Lsn>,
    ) -> Res<Vec<Log>> {
        let since = |name: &str| match g.streams.get(name) {
            Some(s) => s.retired.then_some(s.since),
            None => dormant.get(name).copied(),
        };
        if stream.is_some_and(|s| since(s).is_none()) {
            return Ok(vec![]);
        }
        let v = self.db.retired_from(&stream.map_or(vec![], retired_prefix));
        Ok((v.map_err(corrupt)?.into_iter())
            .filter(|(name, _, at)| since(name) == Some(*at))
            .map(|(name, l, _)| log_of(&name, l))
            .filter(|l| !g.ix.contains_key(&l.id))
            .collect())
    }

    /// The end of the log's durable batch starting at `seq`, if its LSN is below `pos` (a tail
    /// from `pos` does not return it).
    pub fn durable_below(&self, log: &LogId, seq: u64, pos: Lsn) -> Option<u64> {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, true);
        let e = self.durable_at(&g, log, seq)?;
        (e.lsn < pos).then_some(seq + e.count as u64)
    }

    /// The LSN a subscription "from now" starts at.
    pub fn durable_len(&self) -> u64 {
        self.inner.lock().contiguous
    }

    pub fn totals(&self) -> (u64, u64, u64) {
        let g = self.inner.lock();
        (g.batches, g.events, g.bytes)
    }

    /// (Contiguous past what went, not past the floor: a sequence never held below it is
    /// missing, and repair brings it.)
    pub(super) fn frontier_of(l: &Log) -> Frontier {
        let contiguous = l.contiguous();
        Frontier {
            log: l.id.clone(),
            contiguous,
            high: l.high.max(contiguous),
        }
    }

    /// The first sequence of the log that retention has not forgotten here, and the epoch
    /// its stream is deleted below: what the archive goes by (`Archive::pass`).
    pub fn begins(&self, log: &LogId) -> Res<(u64, u64)> {
        let mut g = self.inner.lock();
        g.wake(&self.db, &self.reader, &log.stream, false)?;
        let first = self.reader.first_lsn();
        let floor = g.log(log).map_or(0, |(_, l)| {
            let gone = l.cold.iter().take_while(|c| c.base < first);
            gone.fold(l.trimmed, |t, c| t.max(c.hi))
        });
        Ok((floor, g.epoch_floor(&log.stream)))
    }

    /// Whether retention has forgotten sequence `seq` of the log here.
    pub fn trimmed(&self, log: &LogId, seq: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.trimmed(&self.reader, log, seq)
    }

    /// Whether sequence `seq` of the log is neither durable here nor gone (`went`); a log or an
    /// index that does not read lacks it.
    pub fn lacks(&self, log: &LogId, seq: u64) -> bool {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        let held = |ix| g.overlap(&self.reader, ix, seq, seq + 1);
        let e = g.log(log).and_then(|(ix, _)| held(ix).ok().flatten());
        !e.is_some_and(|(_, e)| e.durable()) && !g.went(&self.reader, log, seq, seq + 1)
    }

    /// Of the logs of `stream` a cursor from this store names, those retention took the batch of
    /// just below its place, or below the log's place in `gaps`, each with that place. A log that
    /// is no longer in RAM holds nothing (`retired_logs`).
    pub fn taken(&self, stream: &str, cursor: &Cursor, gaps: &Cursor) -> Cursor {
        let mut g = self.inner.lock();
        self.wake(&mut g, stream, true);
        let took = |log: &LogId, to: u64| {
            to > 0 && (g.log(log).is_none() || g.went(&self.reader, log, to - 1, to))
        };
        (cursor.iter())
            .map(|(log, at)| (log, *gaps.get(log).unwrap_or(at)))
            .filter(|&(log, to)| took(log, to))
            .map(|(log, to)| (log.clone(), to))
            .collect()
    }

    /// A log's durable batches from sequence `from` (one that starts before it included), up to
    /// about `max_bytes` (repair).
    /// `Err`: the first of them does not read (`read_batch`), nor the index or the summary that
    /// says where it is; one after the first that does not ends them. So none is the log's end
    /// here, and a peer's repair may go past it (the RepairSkip model, `whole_answers`).
    pub fn log_batches(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
    ) -> Result<Vec<bytes::Bytes>, String> {
        let got = self.log_batches_below(log, from, max_bytes, Lsn::MAX)?;
        Ok(got.into_iter().map(|b| b.0).collect())
    }

    /// `log_batches`, up to the first batch logged at or past LSN `below` (an archive pass's
    /// sync: under write caching what was written after it may not be fsynced yet), each with
    /// its LSN (`time_at` says when this node took it).
    pub fn log_batches_below(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
        below: Lsn,
    ) -> Result<Vec<(bytes::Bytes, Lsn)>, String> {
        // (as a cursor's read: its first batch moved under it, again: `Store::read_logs_at`)
        for _ in 0..super::read::MOVED_TRIES {
            if let Some(got) = self.log_batches_once(log, from, max_bytes, below)? {
                return Ok(got);
            }
        }
        Err(format!(
            "{log:?}: its next batch moved under {} reads",
            super::read::MOVED_TRIES
        ))
    }

    /// `log_batches_below` once. None: its first batch no longer reads where the walk found it.
    fn log_batches_once(
        &self,
        log: &LogId,
        from: u64,
        max_bytes: usize,
        below: Lsn,
    ) -> Result<Option<Vec<(bytes::Bytes, Lsn)>>, String> {
        let lsns: Vec<Lsn> = {
            let mut g = self.inner.lock();
            // (a dormant stream's from its summary: a peer's repair fetches every log)
            let v = self.asleep(&g, log)?;
            if v.is_none() {
                self.wake_or(&mut g, log)?;
            }
            let g = v.as_ref().unwrap_or(&g);
            let Some((ix, _)) = g.log(log) else {
                return Ok(Some(vec![]));
            };
            let mut size = 0usize;
            let mut out = vec![];
            let read = g.log_from(&self.reader, ix, (from, u64::MAX), |_, e| {
                if size >= max_bytes || e.durable() && e.lsn >= below {
                    return false;
                }
                if e.durable() {
                    size += e.len as usize;
                    out.push(e.lsn);
                }
                true
            });
            // (as a batch that does not read below: it ends what came before it, and is an
            // error at the next read, which starts at it. Nothing read is not the log's end)
            if let Err(e) = read {
                let e = format!("reading the index of {log:?}: {e}");
                tracing::error!("{e}");
                if out.is_empty() {
                    return Err(e);
                }
            }
            out
        };
        #[cfg(test)]
        if let Some(f) = super::read::BEFORE_READ.with(|h| h.borrow_mut().take()) {
            f()
        }
        // up to a batch that does not read: what follows it is not the log's next
        let mut out = vec![];
        for (res, &lsn) in self.read_raw_many(&lsns).into_iter().zip(&lsns) {
            match res {
                Ok(Some(b)) => out.push((b, lsn)),
                // (moved since the walk: never stepped over, it lives on at its new place)
                Ok(None) if out.is_empty() => return Ok(None),
                Err(e) if out.is_empty() => return Err(e),
                Ok(None) | Err(_) => break,
            }
        }
        Ok(Some(out))
    }

    /// The frontiers of the stream's logs, or of every log (`None`: dormant streams' from their
    /// summaries, a read of every one of them).
    /// The logs in memory this node holds past a gap (one not contiguous to its highest batch):
    /// a cursor reads each only as far as its gap. A dormant log's gap is not looked at:
    /// nothing is appended to it, and the walk stays a pass over what is in memory.
    pub fn gapped(&self) -> Vec<LogId> {
        let g = self.inner.lock();
        (g.logs.values())
            .filter(|l| l.contiguous() < l.high)
            .map(|l| l.id.clone())
            .collect()
    }

    /// Whether `log`'s epoch is newer than what this node holds of its writer and not yet
    /// released for: only then has `stranded_by` anything to say (asked without the dedup lock).
    pub fn newer_epoch(&self, log: &LogId) -> bool {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        matches!(inner.newest(&self.db, &log.stream, &log.writer), Ok(n) if n < log.epoch)
            && (inner.streams.get(&log.stream))
                .is_some_and(|s| s.released.get(&log.writer).is_none_or(|&r| r < log.epoch))
    }

    /// When `log` is an epoch newer than any its writer has a durable batch of here: the
    /// writer's older logs in RAM holding batches past a sequence neither stored nor on its way,
    /// each with that sequence. Those batches
    /// are never read (a client's or a peer's batch of their epochs is refused from now on,
    /// `reserve_fenced`), so their dedup ids go (the DedupGap model's `release`).
    /// Limitation: a retired log's stranded batches keep their ids till the window ends; wake
    /// them here if a writer refused mid-window outlasts its stream's stay in RAM.
    pub fn stranded_by(&self, log: &LogId) -> Vec<(LogId, u64)> {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let n = match inner.newest(&self.db, &log.stream, &log.writer) {
            Ok(n) if n < log.epoch => n,
            _ => return vec![],
        };
        // once an epoch (a readable resend's own id is claimed by then)
        let Some(s) = inner.streams.get_mut(&log.stream) else {
            return vec![];
        };
        let released = s.released.entry(log.writer.clone()).or_default();
        if *released >= log.epoch {
            return vec![];
        }
        *released = log.epoch;
        let id = |epoch| LogId {
            stream: log.stream.clone(),
            writer: log.writer.clone(),
            epoch,
        };
        // the newest epoch held only: an older one's were released when it came (or left out
        // by a restart's rebuild), and its successors' ids may be claimed by readable copies
        // since. Past what is stored or on its way (a batch still being written may yet fill its
        // gap), the rule `past_pending`
        let inner = &*inner;
        (inner.ix.range(id(n)..id(log.epoch)))
            .filter_map(|(_, &ix)| {
                let l = &inner.logs[ix as usize];
                // (in RAM or in a sealed segment's index: one that does not read keeps its ids)
                let mut end = l.contiguous();
                let walked = inner.log_from(&self.reader, ix, (end, u64::MAX), |first, e| {
                    let next = first <= l.past_gone(end);
                    if next {
                        end = l.past_gone(end).max(first + e.count as u64);
                    }
                    next
                });
                let end = l.past_gone(end);
                (walked.is_ok() && end < l.high).then(|| (l.id.clone(), end))
            })
            .collect()
    }

    /// Whether the batch lies past a gap of its log and its writer has a newer epoch here,
    /// stored or arrived (`stranded_by`): never read, so its ids claim nothing.
    pub fn stranded(&self, id: &BatchId) -> bool {
        let mut g = self.inner.lock();
        let inner = &mut *g;
        let log = &id.log;
        let arrived = (inner.streams.get(&log.stream))
            .and_then(|s| s.released.get(&log.writer))
            .is_some_and(|&e| e > log.epoch);
        (arrived || (inner.newest(&self.db, &log.stream, &log.writer)).is_ok_and(|n| n > log.epoch))
            && inner
                .log(log)
                .is_some_and(|(_, l)| id.first_seq >= l.contiguous())
    }

    /// The frontier of every log the node holds batches of (of `stream`, or of every one). A
    /// summary that does not read is an error, not a log fewer: a hand-off, a settle and a
    /// backup would each go on without it.
    pub fn frontiers(&self, stream: Option<&str>) -> Res<Vec<Frontier>> {
        let (v, unread) = self.frontiers_read(stream);
        unread.map_or(Ok(v), Err)
    }

    /// `frontiers` of what reads, and the error of what does not: for what each stream gets on
    /// its own (an upload, a hand-off), which one that never reads again must not keep from
    /// every other. The caller goes by the error too, and looks again (`Unread`).
    pub fn frontiers_read(&self, stream: Option<&str>) -> (Vec<Frontier>, Option<Error>) {
        let mut g = self.inner.lock();
        if let Some(s) = stream
            && let Err(e) = g.wake(&self.db, &self.reader, s, false)
        {
            return (vec![], Some(e));
        }
        let (dormant, since, mut unread) = self.dormant_logs(&mut g, stream);
        // (one stream's logs by its own index, not every log's: the archive asks this once a
        // log, and a walk of every log under the lock made its pass quadratic in streams)
        let mut v: Vec<_> = match stream {
            Some(s) => (g.streams.get(s).into_iter())
                .flat_map(|st| st.logs.iter().filter_map(|ix| g.logs.get(ix)))
                .map(Self::frontier_of)
                .collect(),
            None => g.logs.values().map(Self::frontier_of).collect(),
        };
        v.extend(dormant.iter().map(Self::frontier_of));
        let listed: std::collections::HashSet<&LogId> = dormant.iter().map(|l| &l.id).collect();
        let retired = self.retired_logs(&g, stream, &since);
        let retired = retired.unwrap_or_else(|e| {
            unread.get_or_insert(e);
            vec![]
        });
        let retired = retired.iter().filter(|l| !listed.contains(&l.id));
        v.extend(retired.map(Self::frontier_of));
        v.retain(|f| f.high > 0);
        v.sort_by(|a, b| a.log.cmp(&b.log));
        (v, unread)
    }

    /// Whether the stream's summary reads, where it is out of RAM: `frontier`, `floor` and
    /// `trimmed` of one that does not say 0, as of a stream the node does not hold.
    pub fn reads(&self, stream: &str) -> Res<()> {
        self.inner
            .lock()
            .wake(&self.db, &self.reader, stream, false)
    }

    /// Every log the node holds or keeps a record of: in RAM, in a dormant stream's summary, or
    /// retired, whether or not a batch of it is durable yet (`frontiers` leaves those out). A
    /// summary that does not read is an error, not a log fewer (`Node::owned_classes_clean`,
    /// OwnedWriter rule `adopt_clean`: what it misses, a list is taken over).
    pub fn held_logs(&self) -> Res<Vec<LogId>> {
        let g = self.inner.lock();
        let mut v: Vec<LogId> = g.logs.values().map(|l| l.id.clone()).collect();
        let mut since = HashMap::new();
        let read = self.db.each(|name, s| {
            if g.streams.contains_key(name) {
                return;
            }
            if s.retired {
                since.insert(name.to_string(), s.since);
            }
            v.extend(s.logs.into_iter().map(|l| log_of(name, l).id));
        });
        read.map_err(corrupt)?;
        let since = |name: &str| match g.streams.get(name) {
            Some(s) => s.retired.then_some(s.since),
            None => since.get(name).copied(),
        };
        for (name, l, at) in self.db.retired_from(&[]).map_err(corrupt)? {
            if since(&name) == Some(at) {
                v.push(log_of(&name, l).id);
            }
        }
        v.sort();
        v.dedup();
        Ok(v)
    }

    /// Repair's view of this node's log from LSN `from`: the next LSN to ask for, the end of what
    /// is durable here now, and the frontier of every log with a batch logged in between (at most
    /// `max` records of it, naming at most `max_logs` logs). A peer that follows it compares
    /// only those logs, not every one. A page's work is a frontier per log it names, so it is
    /// cut by logs: cut by records, 256-record pages named ~256 logs each at 1k streams where
    /// 16k-record pages named ~1k (11% of 1k streams' throughput).
    /// An index that does not read is an error: an empty page at `from` would have the peer
    /// ask again at once, for as long as it does not read. A log whose summary does not read is
    /// named up to its records in the page, not left out: a peer that lacks one of them asks for
    /// it, and that is the error (the RepairSkip model, `whole_answers`); one that holds them
    /// goes on to the other logs.
    pub fn inventory(
        &self,
        from: Lsn,
        max: usize,
        max_logs: usize,
        skip: impl Fn(&LogId, u64) -> bool,
    ) -> Result<(Lsn, Lsn, Vec<Frontier>), String> {
        let end = self.durable_len();
        let from = from.max(self.reader.first_lsn());
        let stop = end.min(from.saturating_add(max as u64));
        let (mut next, mut logs) = (from.max(end.min(from)), BTreeMap::<LogId, u64>::new());
        // read a chunk at a time: a page of many streams ends after a few of its records, and
        // one whose logs reach `max_logs` at a chunk's end reads no further for a log it holds
        'page: while next < stop && logs.len() < max_logs.max(1) {
            let n = (stop - next).min(max_logs.max(1) as u64) as usize;
            // (none, below where the log is durable: an index that does not read either)
            let es = match self.reader.entries(next, n) {
                Ok(es) if !es.is_empty() => es,
                r => {
                    let why = r.err().map_or("no entries".into(), |e| e.to_string());
                    let e = format!("reading the log's index at lsn {next}: {why}");
                    tracing::error!("{e}");
                    return Err(e);
                }
            };
            for e in &es {
                // (a log `skip` says the asker holds up to this record's end: judged by the
                // page's own records, before its frontier is looked up, RepairSkip's
                // `skip_by_page`; a later record of it that the asker lacks names it)
                let end = e.meta.first_seq + e.meta.count as u64;
                if let Ok((log, _)) = decode_record_key(&e.meta.key) {
                    if let Some(to) = logs.get_mut(&log) {
                        *to = end.max(*to);
                    } else if !skip(&log, end) {
                        // (it ends before the record of a log one too many: at least one log
                        // a page)
                        if logs.len() >= max_logs.max(1) {
                            next = e.lsn;
                            break 'page;
                        }
                        logs.insert(log, end);
                    }
                }
                next = e.lsn + 1;
            }
        }
        let mut g = self.inner.lock();
        let mut out = vec![];
        for (log, high) in logs {
            // a dormant stream's from its summary (`asleep`): woken, every stream a peer's
            // full repair named was in RAM at once
            let f = self.asleep(&g, &log).and_then(|v| match v {
                Some(v) => Ok(v.log(&log).map(|(_, l)| Self::frontier_of(l))),
                None => {
                    self.wake_or(&mut g, &log)?;
                    Ok(g.log(&log).map(|(_, l)| Self::frontier_of(l)))
                }
            });
            let f = f.unwrap_or_else(|e| {
                tracing::error!("{e}");
                Some(Frontier {
                    log,
                    contiguous: 0,
                    high,
                })
            });
            // (one of a stream given up holds nothing: as one never seen, as `frontiers` lists)
            out.extend(f.filter(|f| f.high > 0));
        }
        Ok((next, end, out))
    }

    /// The log's stream as waking it would put it in RAM (`wake_log`, `reconcile` included),
    /// in an `Inner` of its own as `view` copies one: what a peer's repair reads of a dormant
    /// stream (inventory, fetches), which then stays out of RAM. None: the stream is in
    /// RAM. `Err`: its summary does not read.
    pub(super) fn asleep(&self, g: &Inner, log: &LogId) -> Result<Option<Inner>, String> {
        if g.streams.contains_key(&log.stream) {
            return Ok(None);
        }
        let mut v = Inner {
            cold_end: g.cold_end,
            dead: g.dead.clone(),
            floor: g.floor,
            ..Default::default()
        };
        (v.wake_log(&self.db, &self.reader, log, false))
            .map_err(|e| format!("waking {log:?}: {e}"))?;
        Ok(Some(v))
    }

    /// `wake_log` for a peer's read: what does not wake is an error, not a log never seen.
    pub(super) fn wake_or(&self, g: &mut Inner, log: &LogId) -> Result<(), String> {
        g.wake_log(&self.db, &self.reader, log, false)
            .map_err(|e| format!("waking {log:?}: {e}"))
    }

    /// The log's frontier here (contiguous 0 for a log this node has never seen).
    pub fn frontier(&self, log: &LogId) -> Frontier {
        let mut g = self.inner.lock();
        self.wake_log(&mut g, log, false);
        g.log(log).map_or(
            Frontier {
                log: log.clone(),
                contiguous: 0,
                high: 0,
            },
            |(_, l)| Self::frontier_of(l),
        )
    }

    /// Repair's position in a peer's log (kept with the checkpoint): its incarnation and the next
    /// LSN to ask for.
    pub fn peer(&self, id: u32) -> Option<(u64, Lsn)> {
        self.peers.lock().peers.get(&id).copied()
    }

    pub fn set_peer(&self, id: u32, incarnation: u64, next: Lsn) {
        self.peers.lock().peers.insert(id, (incarnation, next));
    }

    /// Repair follows every peer's log from its start again, those of no list the node goes
    /// by now too: a position is good only for the lists it was reached under.
    pub fn forget_peers(&self) {
        self.peers.lock().peers.clear();
    }

    /// Sets the fault the summaries' database injects (tests: `summary::Db`).
    pub fn set_failpoint(&self, at: Option<&'static str>) {
        self.db.set_failpoint(at);
    }

    /// A boot of this node, `incarnation`, whose log ended at `recovered` when it opened. Kept
    /// with the checkpoint, at most `BOOTS` of them.
    pub fn boot(&self, incarnation: u64, recovered: Lsn) {
        let mut g = self.peers.lock();
        g.boots.push((incarnation, recovered));
        let n = g.boots.len().saturating_sub(BOOTS);
        g.boots.drain(..n);
    }

    /// Where a peer that followed this node's log up to `from` in its boot `theirs` goes on from
    /// (`rejoin`).
    pub fn rejoin(&self, from: Lsn, theirs: u64) -> Lsn {
        rejoin(from, theirs, &self.peers.lock().boots)
    }

    /// Every durable batch of the stream, by LSN (a compacted stream's replay at start), or why
    /// they are not known.
    pub fn lsns(&self, stream: &str) -> anyhow::Result<Vec<Lsn>> {
        let mut lsns = vec![];
        let read = self.visit_stream(
            stream,
            |_| vec![],
            |_| Ok(Some(0)),
            (false, 0),
            None,
            |_, x| {
                lsns.push(x.lsn);
                true
            },
        );
        read.with_context(|| format!("reading the index of stream {stream:?}"))?;
        Ok(lsns)
    }
}

#[cfg(test)]
mod props_unread {
    use super::*;

    /// Why: a look walks every stream under the store's lock. After one that read whole none is
    /// due; after one that did not, none before its time, or a pass every few seconds holds the
    /// lock for a stream that never reads; and one then, or what reads again is never taken.
    #[test]
    fn a_look_that_did_not_read_whole_is_due_again_at_its_time_and_not_before() {
        let said = |u: &Unread| (u.due(), u.waits());
        let hour = std::time::Duration::from_secs(3600);
        assert_eq!(said(&Unread::default()), (false, false));
        assert_eq!(
            said(&Unread::until(crate::clock::now() + hour)),
            (false, true)
        );
        let mut u = Unread::until(crate::clock::now());
        assert_eq!(said(&u), (true, false));
        // (a store that reads: the look is the last)
        let dir = tempfile::tempdir().unwrap();
        let c = leader0_storage::Config::new(dir.path().join("log"));
        let log = leader0_storage::Log::open(c).unwrap();
        let s = Store::open(log.reader(), Db::memory()).unwrap();
        assert!(u.look(&s).1.is_none());
        assert_eq!(said(&u), (false, false));
        s.set_failpoint(Some("summary:read"));
        assert!(u.look(&s).1.is_some());
        assert!(u.due() || u.waits());
        // (one that took 2 s: 100 s after it, so that looks hold the lock a fiftieth of the time)
        let (from, s) = (crate::clock::now(), std::time::Duration::from_secs);
        assert_eq!(Unread::next(from, from + s(2)), from + s(102));
    }
}
