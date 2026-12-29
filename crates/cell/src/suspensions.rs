//! What an operator suspended (`Command::Suspend`): all that Core's build keeps beside the
//! streams, made by ops of the log (`edition`). The rules are the Suspend model's.
use leader0_wire::control::{Level, Suspension};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The longest prefix taken, and the most there are.
const PREFIX_BYTES: usize = 256;
const PREFIXES: usize = 4096;
/// The most of a state.
const MAX_STATE_BYTES: usize = 12 << 20;
/// The format of the state, in its first byte.
const FORMAT: u8 = 9;

fn suspension_bytes(prefix: &str) -> usize {
    6 * prefix.len() + 64
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Suspensions {
    #[serde(default)]
    suspended: BTreeMap<String, Suspension>,
    /// What else a state may hold: an edition's, which this build refuses but where it is empty.
    #[serde(flatten)]
    others: BTreeMap<String, serde_json::Value>,
}

impl Suspensions {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![FORMAT];
        serde_json::to_writer(&mut out, self).expect("a state is JSON");
        out
    }

    /// The state that `encode` wrote; why not, of anything else: never read without what it holds.
    pub fn load(bytes: &[u8]) -> Result<Self, String> {
        let (&format, body) = bytes.split_first().ok_or("no bytes")?;
        if format != FORMAT {
            return Err(format!(
                "a state of format {format}, which this version does not read"
            ));
        }
        let mut state: Self = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        let empty = |v: &serde_json::Value| {
            v.as_object().is_some_and(|o| o.is_empty()) || v.as_array().is_some_and(Vec::is_empty)
        };
        if let Some(k) = state.others.iter().find(|o| !empty(o.1)).map(|o| o.0) {
            return Err(format!("a state that holds {k}"));
        }
        state.others.clear();
        Ok(state)
    }

    fn bytes(&self) -> usize {
        self.suspended.keys().map(|p| suspension_bytes(p)).sum()
    }

    /// Takes a `Command::Suspend` of these, or says why not and changes nothing (the Suspend
    /// model, Commit).
    pub fn apply(
        &mut self,
        prefixes: &[String],
        level: Option<Level>,
        token: u64,
        take: bool,
    ) -> Result<(), &'static str> {
        // (`__` is the nodes' own streams: every reader's positions, every delete)
        let named = |p: &String| {
            !p.is_empty()
                && p.len() <= PREFIX_BYTES
                && !"__".starts_with(p.as_str())
                && !p.starts_with("__")
        };
        if prefixes.is_empty() || !prefixes.iter().all(named) {
            return Err("no prefix, or one that is empty, too long or the nodes' own");
        }
        // (taken over, one that is not suspended stays so: the model, `as_it_is`)
        let on = |p: &String| (self.suspended.get(p)).is_some_and(|s| s.level.is_some());
        let of = |p: &String| level.filter(|_| !take || on(p));
        // (within a run only onward, writes, reads, lifted: a command that arrives twice, its
        // second time late, puts back nothing, and a node's word for the run stays good:
        // `suspend::Admissions::drained` of leader0-node)
        let seen = |p: &String| {
            let level = of(p);
            let onward =
                |s: &Suspension| s.level.is_some() && (level.is_none() || s.level <= level);
            let again = |s: &Suspension| s.token == token && s.level != level && !onward(s);
            (self.suspended.get(p)).is_some_and(|s| s.token > token || again(s))
        };
        if prefixes.iter().any(seen) {
            return Err("a later run, or this one since, has suspended or lifted it");
        }
        let mut suspended = self.suspended.clone();
        suspended.extend((prefixes.iter()).map(|p| {
            let level = of(p);
            (p.clone(), Suspension { token, level })
        }));
        match self.keep(suspended) {
            true => Ok(()),
            false => Err("too many prefixes were suspended"),
        }
    }

    /// Has these prefixes suspended or lifted as another state had them, whatever this one has of
    /// them, tokens too: a cell that a tenant moves to, or that is restored (the CellHeld model).
    /// Whether all are now: a state takes so many.
    pub fn carry(&mut self, held: &[(String, Suspension)]) -> bool {
        let mut suspended = self.suspended.clone();
        suspended.extend(held.iter().cloned());
        self.keep(suspended)
    }

    /// Takes `suspended` for the prefixes' suspensions, if the state holds that many.
    fn keep(&mut self, suspended: BTreeMap<String, Suspension>) -> bool {
        let grows = suspended.len() > self.suspended.len();
        let was = std::mem::replace(&mut self.suspended, suspended);
        let over = grows && (self.suspended.len() > PREFIXES || self.bytes() > MAX_STATE_BYTES);
        if over {
            self.suspended = was;
        }
        !over
    }

    /// The suspension of `prefix`, if it ever had one.
    pub fn suspension(&self, prefix: &str) -> Option<Suspension> {
        self.suspended.get(prefix).copied()
    }

    /// The prefixes suspended now.
    pub fn suspended_prefixes(&self) -> impl Iterator<Item = &String> {
        let on = self.suspended.iter().filter(|(_, s)| s.level.is_some());
        on.map(|(p, _)| p)
    }

    /// What is suspended of a stream, the most that any prefix of its name says, and by which
    /// run: 0, no run's, where two runs' suspensions hold it (a copy goes under one alone).
    // ponytail: every prefix is looked at (4,096 at most); by the name's own prefixes if a request
    // ever notices
    pub fn of(&self, stream: &str) -> Option<Suspension> {
        let of =
            (self.suspended.iter()).filter(|(p, s)| s.level.is_some() && stream.starts_with(*p));
        of.map(|(_, s)| *s).reduce(|a, b| Suspension {
            token: if a.token == b.token { a.token } else { 0 },
            level: a.level.max(b.level),
        })
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: a snapshot holds every suspension, and a state that holds an edition's (or is
        /// damaged) is refused, never served without it.
        #[test]
        fn a_state_is_read_back_whole_or_refused(
            held in proptest::collection::vec(("[a-c]{1,3}/", 0u64..9, proptest::bool::ANY), 0..6),
            at in 0usize..200,
        ) {
            let held: Vec<_> = held
                .into_iter()
                .map(|(p, token, on)| (p, Suspension { token, level: on.then_some(Level::Writes) }))
                .collect();
            let mut state = Suspensions::default();
            prop_assert!(state.carry(&held));
            let bytes = state.encode();
            prop_assert_eq!(&Suspensions::load(&bytes).unwrap(), &state);
            let cut = &bytes[..at.min(bytes.len() - 1)];
            prop_assert!(Suspensions::load(cut).is_err());
        }
    }

    /// Why: a state is in every snapshot of the cell, and the prefixes a command adds past its
    /// bound are refused whole, none of them taken; one that changes those it has is taken.
    #[test]
    fn a_suspension_past_the_most_prefixes_is_refused_whole() {
        let names = |from: usize, n: usize| {
            (from..from + n)
                .map(|i| format!("p{i}/"))
                .collect::<Vec<_>>()
        };
        let mut state = Suspensions::default();
        let on = Some(Level::Writes);
        state.apply(&names(0, PREFIXES - 1), on, 1, false).unwrap();
        let was = state.encode();
        let e = state
            .apply(&names(PREFIXES - 1, 2), on, 1, false)
            .unwrap_err();
        assert_eq!(
            (e, state.encode()),
            ("too many prefixes were suspended", was)
        );
        state.apply(&names(PREFIXES - 1, 1), on, 1, false).unwrap();
        state
            .apply(&names(0, 2), Some(Level::Reads), 1, false)
            .unwrap();
        assert_eq!(state.suspension("p0/").unwrap().level, Some(Level::Reads));
    }

    #[test]
    fn a_state_with_tenants_is_refused() {
        let e = Suspensions::load(b"\x09{\"tenants\":{\"a\":{}},\"deleted\":[]}").unwrap_err();
        assert!(e.contains("tenants"), "{e}");
        assert!(Suspensions::load(b"\x09{\"tenants\":{},\"deleted\":[]}").is_ok());
    }
}
