//! How far each reader group is behind its stream, kept as positions are committed and batches
//! land: a scrape reads the counts, and neither walks the positions nor wakes a stream
//! (`LocalNode::metrics`). Part of the store's state, under its lock (`Store::read_to`): the end
//! of a log and what its readers lag by change in one hold.

use crate::proto::LogId;
use std::collections::{BTreeMap, BTreeSet, HashMap};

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

/// A stream that has a position.
struct Read {
    under: Under,
    /// Its writer logs, each with the end of what the node holds of it.
    logs: Vec<(Box<str>, u64, u64)>,
    /// Each group's position in those logs, in their order (0 past its end).
    groups: BTreeMap<Box<str>, Vec<u64>>,
}

impl Read {
    fn log(&mut self, writer: &str, epoch: u64) -> usize {
        let at = (self.logs.iter()).position(|(w, e, _)| **w == *writer && *e == epoch);
        at.unwrap_or_else(|| {
            self.logs.push((writer.into(), epoch, 0));
            self.logs.len() - 1
        })
    }

    fn lag(&self, at: &[u64]) -> u64 {
        let at = at.iter().chain(std::iter::repeat(&0));
        let behind = self.logs.iter().zip(at);
        behind.map(|((.., end), at)| end.saturating_sub(*at)).sum()
    }
}

/// A position a scrape names: its group, its stream and its lag.
pub type Named = (String, String, u64);

#[derive(Default)]
pub struct Lags {
    streams: HashMap<Box<str>, Read>,
    under: BTreeMap<Under, Bucket>,
}

impl Lags {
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
            let mut r = Read {
                under: under(),
                logs: vec![],
                groups: BTreeMap::new(),
            };
            for (l, end) in ends() {
                r.logs.push((l.writer.into(), l.epoch, end));
            }
            let b = self.under.entry(r.under.clone()).or_default();
            if !matches!(r.under, Under::Class(_)) {
                b.streams.insert(stream.into());
            }
            self.streams.insert(stream.into(), r);
        }
        self.unset(group, stream, false);
        let r = self.streams.get_mut(stream).expect("just put there");
        let mut v = vec![];
        for (w, e, s) in at {
            let i = r.log(w, *e);
            v.resize(v.len().max(i + 1), 0);
            v[i] = *s;
        }
        let lag = r.lag(&v);
        r.groups.insert(group.into(), v);
        let c = &mut self.under.get_mut(&r.under).expect("its bucket").count;
        (c.positions, c.lag) = (c.positions + 1, c.lag + lag);
    }

    /// The group has no position in the stream any more (it expired, or was deleted).
    pub fn drop(&mut self, group: &str, stream: &str) {
        self.unset(group, stream, true);
    }

    fn unset(&mut self, group: &str, stream: &str, last: bool) {
        let Some(r) = self.streams.get_mut(stream) else {
            return;
        };
        let b = self.under.get_mut(&r.under).expect("its bucket");
        if let Some(at) = r.groups.remove(group) {
            b.count.positions -= 1;
            b.count.lag -= r.lag(&at);
        }
        if last && r.groups.is_empty() {
            b.streams.remove(stream);
            if b.count.positions == 0 {
                self.under.remove(&r.under);
            }
            self.streams.remove(stream);
        }
    }

    /// The node holds the log up to `end` now (0: the stream was given up).
    pub fn landed(&mut self, log: &LogId, end: u64) {
        let Some(r) = self.streams.get_mut(&*log.stream) else {
            return;
        };
        let i = r.log(&log.writer, log.epoch);
        let was = std::mem::replace(&mut r.logs[i].2, end);
        let c = &mut self.under.get_mut(&r.under).expect("its bucket").count;
        for at in r.groups.values() {
            let at = at.get(i).copied().unwrap_or(0);
            c.lag = c.lag + end.saturating_sub(at) - was.saturating_sub(at);
        }
    }

    /// Each class's count (`tenant`: whether the tenant of a name has a class, counted under
    /// `<tenant>/*`), up to `max` of the other positions by name, and the count of the rest.
    /// The config's own streams come first, then by tenant and name: a scrape names those the
    /// one before did, while the positions are the same.
    pub fn counts(
        &self,
        max: usize,
        tenant: impl Fn(&str) -> bool,
    ) -> (BTreeMap<String, Count>, Vec<Named>, Count) {
        let (mut classes, mut named, mut rest) = (BTreeMap::new(), vec![], Count::default());
        for (under, b) in &self.under {
            match under {
                Under::Class(k) => _ = classes.insert(k.clone(), b.count),
                Under::Tenant(t) if !t.is_empty() && tenant(t) => {
                    classes.insert(format!("{t}*"), b.count);
                }
                _ => {
                    rest.positions += b.count.positions;
                    rest.lag += b.count.lag;
                    for stream in &b.streams {
                        if named.len() >= max {
                            break;
                        }
                        let r = &self.streams[stream];
                        for (group, at) in r.groups.iter().take(max - named.len()) {
                            let lag = r.lag(at);
                            (rest.positions, rest.lag) = (rest.positions - 1, rest.lag - lag);
                            named.push((group.to_string(), stream.to_string(), lag));
                        }
                    }
                }
            }
        }
        (classes, named, rest)
    }
}

#[cfg(test)]
mod model {
    use super::*;
    use proptest::prelude::*;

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
                4 => (0usize..3, 0usize..6, [prop::option::of(0u64..9), prop::option::of(0u64..9)])
                    .prop_map(|(g, s, at)| Op::Set(g, s, at)),
                2 => (0usize..3, 0usize..6).prop_map(|(g, s)| Op::Drop(g, s)),
                4 => (0usize..6, 0usize..2, 0u64..9).prop_map(|(s, l, e)| Op::Landed(s, l, e)),
            ], 0..60),
        ) {
            let mut lags = Lags::default();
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
                        .map(|l| ends[s][l].saturating_sub(p[l].unwrap_or(0)))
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
                let got = lags.counts(max, |t| t == "t/" && t_has_class);
                prop_assert_eq!(got, (classes, others, rest));
                let streams: BTreeSet<_> = at.keys().map(|k| k.0).collect();
                prop_assert_eq!(lags.streams.len(), streams.len(), "no stream is kept for none");
            }
        }
    }
}
