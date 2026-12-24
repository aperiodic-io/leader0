//! How far each reader group is behind its stream, kept as positions are committed and batches
//! land: a scrape reads the counts, and neither walks the positions nor wakes a stream
//! (`LocalNode::metrics`). Part of the store's state, under its lock (`Store::read_to`): the end
//! of a log and what its readers lag by change in one hold.

use crate::proto::LogId;
use leader0_wire::cursor::FOLDED;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// What a stream's positions are counted under. In the order they are named in.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Under {
    /// A class of the config, by its key.
    Class(String),
    /// The stream's own entry in the config.
    Own,
    /// No entry: its tenant (the name up to its first `/`, with it), whose class the control
    /// plane may give or take at any time, or none (empty).
    Tenant(String),
}

impl Under {
    /// Where the positions on `stream` go, given its entry in the config.
    pub fn of(stream: &str, key: Option<&str>) -> Under {
        match key {
            Some(k) if k.ends_with('*') => Under::Class(k.into()),
            Some(_) => Under::Own,
            None => Under::Tenant(stream[..stream.find('/').map_or(0, |i| i + 1)].into()),
        }
    }
}

/// Positions, and the events they lag by.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Count {
    pub positions: u64,
    pub lag: u64,
}

#[derive(Default)]
struct Bucket {
    count: Count,
    /// Its streams, but a class's: only those may be named.
    streams: BTreeSet<Box<str>>,
}

/// A stream that has a position: under 300 bytes with one log and one group (and about as much
/// again for a tenant of its own), of which a node may hold 500,000, so each list is one
/// allocation of the size it needs.
struct Read {
    under: Arc<Under>,
    /// Its writer logs, by writer and epoch: those the node holds something of (not one a
    /// checkpoint retired) and those a position names.
    logs: Vec<End>,
    /// The groups with a position in it, by name.
    groups: Vec<Arc<str>>,
}

/// A writer log: the end of what the node holds of it, and the position in it of each group
/// that has one there, by name (for the others see `Read::at`). A batch moves its own log's
/// end alone, so what it costs is by that log's readers, not the stream's logs.
struct End {
    writer: Box<str>,
    epoch: u64,
    end: u64,
    at: Vec<(Arc<str>, u64)>,
}

impl End {
    fn of(&self, group: &str) -> Result<usize, usize> {
        self.at.binary_search_by(|(g, _)| (**g).cmp(group))
    }
}

impl Read {
    /// Where the log is, put there if it is new.
    fn log(&mut self, writer: &str, epoch: u64) -> usize {
        let key = |l: &End| (*l.writer).cmp(writer).then(l.epoch.cmp(&epoch));
        self.logs.binary_search_by(key).unwrap_or_else(|i| {
            self.logs.reserve_exact(1);
            let (end, at) = (0, vec![]);
            let writer = writer.into();
            self.logs.insert(
                i,
                End {
                    writer,
                    epoch,
                    end,
                    at,
                },
            );
            i
        })
    }

    /// The writer's log at `i` and those of its later epochs: none, for the one it writes now.
    fn later(&self, i: usize) -> impl Iterator<Item = &End> {
        let writer = &self.logs[i].writer;
        self.logs[i..]
            .iter()
            .take_while(move |l| l.writer == *writer)
    }

    /// What the group lags by, as `cursor::position` reads its position: in a log it does not
    /// name it is at the start, or, with a later epoch of the writer folded, past the end.
    fn lag(&self, group: &str) -> u64 {
        let (mut lag, mut folded) = (0u64, None);
        for l in self.logs.iter().rev() {
            let read = folded == Some(&l.writer);
            let at = match l.of(group) {
                Ok(i) => l.at[i].1,
                Err(_) if read => FOLDED,
                Err(_) => 0,
            };
            if at == FOLDED {
                folded = Some(&l.writer);
            }
            lag = lag.wrapping_add(l.end.saturating_sub(at));
        }
        lag
    }

    /// What all its groups lag by in the log at `i`, together. (Sums wrap: a writer may number
    /// its events from anywhere, and what is added is what is taken off again.)
    fn lags(&self, i: usize) -> u64 {
        let l = &self.logs[i];
        let at = l.at.iter().map(|(_, at)| l.end.saturating_sub(*at));
        let folds = self
            .later(i)
            .flat_map(|x| x.at.iter().filter(|a| a.1 == FOLDED));
        let folded: BTreeSet<&str> = folds.map(|a| &*a.0).filter(|g| l.of(g).is_err()).collect();
        let unread = (self.groups.len() - l.at.len() - folded.len()) as u64;
        at.fold(l.end.wrapping_mul(unread), u64::wrapping_add)
    }
}

/// A position a scrape names: its group, its stream and its lag.
pub type Named = (String, String, u64);

#[derive(Default)]
pub struct Lags {
    streams: HashMap<Box<str>, Read>,
    under: BTreeMap<Arc<Under>, Bucket>,
    /// The count of every position but a class's (of the config).
    others: Count,
    /// The groups' names, one of each however many streams a group reads.
    names: HashSet<Arc<str>>,
}

impl Lags {
    /// Moves the count of what is `under` it.
    fn count(&mut self, under: &Under, by: impl Fn(&mut Count)) {
        by(&mut self.under.get_mut(under).expect("its bucket").count);
        if !matches!(under, Under::Class(_)) {
            by(&mut self.others);
        }
    }

    /// Whether a position on the stream is counted.
    pub fn has(&self, stream: &str) -> bool {
        self.streams.contains_key(stream)
    }

    /// The group's position in the stream is `at`, in place of the one before. `ends`: the
    /// stream's logs, asked for its first position (later they come by `landed`).
    pub fn set(
        &mut self,
        (group, stream): (&str, &str),
        under: impl FnOnce() -> Under,
        ends: impl FnOnce() -> Vec<(LogId, u64)>,
        at: &[(String, u64, u64)],
    ) {
        if !self.has(stream) {
            self.open(stream, under(), ends());
        }
        self.unset(group, stream, false);
        let group = match self.names.get(group) {
            Some(g) => g.clone(),
            None => {
                let g: Arc<str> = group.into();
                self.names.insert(g.clone());
                g
            }
        };
        let r = self.streams.get_mut(stream).expect("just put there");
        for (w, e, s) in at {
            let i = r.log(w, *e);
            let l = &mut r.logs[i];
            match l.of(&group) {
                Ok(i) => l.at[i].1 = *s,
                Err(i) => {
                    l.at.reserve_exact(1);
                    l.at.insert(i, (group.clone(), *s));
                }
            }
        }
        let lag = r.lag(&group);
        let i = r.groups.binary_search(&group).unwrap_or_else(|i| i);
        r.groups.reserve_exact(1);
        r.groups.insert(i, group);
        // (the logs only the position before named)
        r.logs.retain(|l| l.end > 0 || !l.at.is_empty());
        let under = r.under.clone();
        self.count(&under, |c| {
            (c.positions, c.lag) = (c.positions + 1, c.lag.wrapping_add(lag));
        });
    }

    /// Follows the stream's logs, whose ends are `ends`, for the positions `set` next.
    pub fn open(&mut self, stream: &str, under: Under, ends: Vec<(LogId, u64)>) {
        let under = Arc::new(under);
        let under = match self.under.get_key_value(&under) {
            Some((k, _)) => k.clone(),
            None => under,
        };
        let b = self.under.entry(under.clone()).or_default();
        if !matches!(*under, Under::Class(_)) {
            b.streams.insert(stream.into());
        }
        let mut r = Read {
            under,
            logs: vec![],
            groups: vec![],
        };
        for (l, end) in ends {
            let i = r.log(&l.writer, l.epoch);
            r.logs[i].end = end;
        }
        self.streams.insert(stream.into(), r);
    }

    /// The group has no position in the stream any more (it expired, or was deleted).
    pub fn drop(&mut self, group: &str, stream: &str) {
        self.unset(group, stream, true);
    }

    fn unset(&mut self, group: &str, stream: &str, last: bool) {
        let Some(r) = self.streams.get_mut(stream) else {
            return;
        };
        let (under, mut had) = (r.under.clone(), None);
        if let Ok(i) = r.groups.binary_search_by(|g| (**g).cmp(group)) {
            had = Some(r.lag(group));
            r.groups.remove(i);
            for l in &mut r.logs {
                if let Ok(i) = l.of(group) {
                    l.at.remove(i);
                }
            }
            if last {
                r.logs.retain(|l| l.end > 0 || !l.at.is_empty());
            }
        }
        let none = r.groups.is_empty();
        if let Some(lag) = had {
            self.count(&under, |c| {
                (c.positions, c.lag) = (c.positions - 1, c.lag.wrapping_sub(lag));
            });
        }
        if last && none {
            let b = self.under.get_mut(&under).expect("its bucket");
            b.streams.remove(stream);
            if b.count.positions == 0 {
                self.under.remove(&under);
            }
            self.streams.remove(stream);
        }
        // (its name, once it has a position nowhere)
        if last && (self.names.get(group)).is_some_and(|g| Arc::strong_count(g) == 1) {
            self.names.remove(group);
        }
    }

    /// The node holds the log up to `end` now (0: nothing of it, the stream given up or the
    /// log retired).
    pub fn landed(&mut self, log: &LogId, end: u64) {
        let Some(r) = self.streams.get_mut(&*log.stream) else {
            return;
        };
        let i = r.log(&log.writer, log.epoch);
        let was = r.lags(i);
        r.logs[i].end = end;
        let by = r.lags(i).wrapping_sub(was);
        if end == 0 && r.logs[i].at.is_empty() {
            r.logs.remove(i);
        }
        let under = r.under.clone();
        self.count(&under, |c| c.lag = c.lag.wrapping_add(by));
    }

    /// The logs it keeps.
    #[cfg(test)]
    pub fn logs(&self) -> usize {
        self.streams.values().map(|r| r.logs.len()).sum()
    }

    /// Each class's count (`tenants`: those that have a class, each a name's start up to its
    /// `/`, counted under `<tenant>/*`), up to `max` of the other positions by name, and the
    /// count of the rest. The config's own streams come first, then those of no tenant, then by
    /// tenant and name: a scrape names those the one before did, while the positions are the
    /// same. It looks at the classes and at what it names, not at every tenant a name has.
    pub fn counts(
        &self,
        max: usize,
        tenants: &[String],
    ) -> (BTreeMap<String, Count>, Vec<Named>, Count) {
        let (mut classes, mut named, mut rest) = (BTreeMap::new(), vec![], self.others);
        let class = |x: &(&Arc<Under>, &Bucket)| matches!(**x.0, Under::Class(_));
        for (under, b) in self.under.iter().take_while(class) {
            if let Under::Class(k) = &**under {
                classes.insert(k.clone(), b.count);
            }
        }
        let tenants: BTreeSet<&str> = tenants.iter().map(|t| &**t).collect();
        for t in &tenants {
            if let Some(b) = self.under.get(&Under::Tenant(t.to_string())) {
                rest.positions -= b.count.positions;
                rest.lag = rest.lag.wrapping_sub(b.count.lag);
                classes.insert(format!("{t}*"), b.count);
            }
        }
        for (under, b) in self.under.iter().skip_while(class) {
            if named.len() >= max {
                break;
            }
            if matches!(&**under, Under::Tenant(t) if tenants.contains(&**t)) {
                continue;
            }
            for stream in &b.streams {
                let r = &self.streams[stream];
                for group in r.groups.iter().take(max - named.len()) {
                    let lag = r.lag(group);
                    rest.positions -= 1;
                    rest.lag = rest.lag.wrapping_sub(lag);
                    named.push((group.to_string(), stream.to_string(), lag));
                }
                if named.len() >= max {
                    break;
                }
            }
        }
        (classes, named, rest)
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use leader0_wire::cursor::{cursor_from_wire, position};
    use proptest::prelude::*;

    fn at() -> impl Strategy<Value = Option<u64>> {
        prop_oneof![2 => Just(None), 4 => (0u64..9).prop_map(Some), 1 => Just(Some(FOLDED))]
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// (group, stream, its position in each of two logs, none if absent)
        Set(usize, usize, [Option<u64>; 2]),
        Drop(usize, usize),
        /// (stream, log, end)
        Landed(usize, usize, u64),
    }

    const STREAMS: [&str; 6] = ["c/1", "c/2", "own", "t/1", "u/1", "bare"];

    fn key(stream: &str) -> Option<&'static str> {
        match stream {
            "own" => Some("own"),
            s => s.starts_with("c/").then_some("c/*"),
        }
    }

    fn log(s: usize, l: usize) -> LogId {
        LogId {
            stream: STREAMS[s].into(),
            writer: "w".into(),
            epoch: l as u64,
        }
    }

    proptest! {
        /// Why: an operator's alerts go by these counts, and a scrape no longer looks at what
        /// they count: one missed step is wrong for as long as the node runs. After every step
        /// they are what a walk of every position and every log's end gives, whatever the order
        /// of positions, batches and drops, a position ahead of the node's logs or behind them.
        #[test]
        fn the_counts_are_a_walk_s_after_every_step(
            max in 0usize..8,
            t_has_class: bool,
            ops in prop::collection::vec(prop_oneof![
                4 => (0usize..3, 0usize..6, [at(), at()])
                    .prop_map(|(g, s, at)| Op::Set(g, s, at)),
                2 => (0usize..3, 0usize..6).prop_map(|(g, s)| Op::Drop(g, s)),
                4 => (0usize..6, 0usize..2, 0u64..9).prop_map(|(s, l, e)| Op::Landed(s, l, e)),
            ], 0..60),
        ) {
            let mut lags = Lags::default();
            let class = ["t/".to_string(), "none/".to_string()];
            let mut ends = [[0u64; 2]; 6];
            let mut at: BTreeMap<(usize, usize), [Option<u64>; 2]> = BTreeMap::new();
            for op in ops {
                match op {
                    Op::Set(g, s, p) => {
                        let entries: Vec<_> = (0..2)
                            .filter_map(|l| Some(("w".to_string(), l as u64, p[l]?)))
                            .collect();
                        lags.set(
                            (&format!("g{g}"), STREAMS[s]),
                            || Under::of(STREAMS[s], key(STREAMS[s])),
                            || (0..2).map(|l| (log(s, l), ends[s][l])).collect(),
                            &entries,
                        );
                        at.insert((s, g), p);
                    }
                    Op::Drop(g, s) => {
                        lags.drop(&format!("g{g}"), STREAMS[s]);
                        at.remove(&(s, g));
                    }
                    Op::Landed(s, l, end) => {
                        ends[s][l] = end;
                        lags.landed(&log(s, l), end);
                    }
                }
                let (mut classes, mut others) = (BTreeMap::<String, Count>::new(), vec![]);
                for (&(s, g), p) in &at {
                    let lag = (0..2)
                        .map(|l| {
                            let e = p.iter().enumerate();
                            let e = e.filter_map(|(l, x)| Some(("w".into(), l as u64, (*x)?)));
                            let c = cursor_from_wire(e.collect(), STREAMS[s]);
                            ends[s][l].saturating_sub(position(&c, &log(s, l)).unwrap_or(0))
                        })
                        .sum::<u64>();
                    let class = match STREAMS[s] {
                        "t/1" if t_has_class => "t/*",
                        s if s.starts_with("c/") => "c/*",
                        _ => {
                            others.push((format!("g{g}"), STREAMS[s].to_string(), lag));
                            continue;
                        }
                    };
                    let c = classes.entry(class.into()).or_default();
                    (c.positions, c.lag) = (c.positions + 1, c.lag + lag);
                }
                // the config's own first, then a stream of no tenant, then by tenant
                others.sort_by_key(|(g, s, _)| {
                    (s != "own", s.contains('/'), s.clone(), g.clone())
                });
                let past = others.split_off(others.len().min(max));
                let rest = Count {
                    positions: past.len() as u64,
                    lag: past.iter().map(|x| x.2).sum(),
                };
                let got = lags.counts(max, if t_has_class { &class } else { &[] });
                prop_assert_eq!(got, (classes, others, rest));
                let streams: BTreeSet<_> = at.keys().map(|k| k.0).collect();
                prop_assert_eq!(lags.streams.len(), streams.len(), "no stream is kept for none");
                let groups: BTreeSet<_> = at.keys().map(|k| k.1).collect();
                prop_assert_eq!(lags.names.len(), groups.len(), "nor a group's name");
                let kept = (0..6).flat_map(|s| [(s, 0), (s, 1)]).filter(|&(s, l)| {
                    let named = (0..3).any(|g| at.get(&(s, g)).is_some_and(|p| p[l].is_some()));
                    streams.contains(&s) && (ends[s][l] > 0 || named)
                });
                prop_assert_eq!(lags.logs(), kept.count(), "nor a log of nothing");
            }
        }
    }

    /// Why: a position is what its bytes decode to, and nothing there refuses a log named
    /// twice: the last one counts, as in the cursor a reader gets (`cursor_from_wire`).
    #[test]
    fn a_log_named_twice_is_read_to_the_last() {
        let mut lags = Lags::default();
        let at = [("w".to_string(), 0, 1), ("w".to_string(), 0, 4)];
        let ends = || vec![(log(2, 0), 9)];
        lags.set(("g", "own"), || Under::Own, ends, &at);
        let c = cursor_from_wire(at.to_vec(), "own");
        assert_eq!(position(&c, &log(2, 0)), Some(4));
        let named = vec![("g".to_string(), "own".to_string(), 5)];
        assert_eq!(lags.counts(9, &[]).1, named);
    }
}
