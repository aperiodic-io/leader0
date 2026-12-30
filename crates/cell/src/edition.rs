//! What an edition keeps beside the streams: a state made by ops of the one log (`op::Kind::Command`),
//! as the table is, so every node that applied the same entries holds the same. An
//! edition's is its tenants, their keys and classes; Core's is the prefixes an operator suspended
//! (`Command::Suspend`, `Suspensions`). The engine knows only its bytes.
//!
//! A node of a build with none stops at such an op, by name (`halt` of the Editions model in
//! leader0's crates/models/src/editions.rs): it would hold another state than its peers.
use crate::op::Kind;
use crate::suspensions::Suspensions;
use anyhow::Result;
use bytes::Bytes;
use leader0_export::config::NodeConfig;
use leader0_wire::control::{Command, Level, Scope, Suspension};
use leader0_wire::keys::Presented;
use leader0_wire::proto::{Control, ControlResp};
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::sync::OnceLock;

/// Why an op is not taken, and whether its client is to ask again later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct No {
    pub why: &'static str,
    pub again: bool,
}

/// The most that a batch of `State::due` takes: it goes in an entry on a node of any config, as
/// each has segments of `LEAST_SEGMENT` or more where there is an edition. (Half a segment, less the entry's heads.)
pub const MOST_DUE: usize = LEAST_SEGMENT as usize / 2 - 1024;
pub const LEAST_SEGMENT: u64 = 1 << 20;

/// The largest command taken, in JSON: its record holds no more, but for the batch's head.
// (a tenant with a thousand keys or so, revoked ones too, is larger: a restore sends it in parts)
pub const MOST: usize = 256 << 10;

pub trait State: Send {
    /// Applies a command of entry `at` (its number, and when the leader took it), or says why not
    /// and changes nothing: by the state, the command and `at` alone, never a clock or a file. An error
    /// is bytes that this build does not read: every node that comes to them stops, for good. So whatever
    /// `Control::Tenant` may bring is ruled on, one in another too (`Command::Restore`).
    fn apply(&mut self, command: &[u8], at: (u64, u64)) -> Result<Result<(), String>>;
    /// It all, for a snapshot: `Load` makes the same of it, and an error, no panic, of damaged bytes. Nothing, of one as it was at first.
    fn save(&self) -> Vec<u8>;
    /// For the edition's own requests, which know what it is.
    fn any(&self) -> &dyn Any;
    /// What is suspended of `prefix` (`Command::Suspend`), if it ever was.
    fn suspension(&self, _prefix: &str) -> Option<Suspension> {
        None
    }
    /// The prefixes suspended now.
    fn suspended(&self) -> Vec<String> {
        vec![]
    }
    /// The prefixes that `command` suspends or resumes.
    fn suspends(&self, _command: &[u8]) -> Vec<String> {
        vec![]
    }
    /// Has these prefixes suspended or lifted as another cell had them, whatever this one has of them.
    /// Whether all are now: a state takes so many.
    fn carry(&mut self, held: &[(String, Suspension)]) -> bool {
        held.is_empty()
    }
    /// The deleted tenants' ids, which are never given out again. An archive keeps them, as it keeps
    /// their streams.
    fn deleted(&self) -> Vec<String> {
        vec![]
    }
    /// The commands that make the tenants there are of none, with their keys (as digests) and classes: one a
    /// tenant, whatever its size. An archive keeps them, for a cell that is made from it.
    fn tenants(&self) -> Vec<Command> {
        vec![]
    }

    // ---- what the log's ops are ruled by: by the state alone, never a clock or the config ----

    /// Why an op of `kind` on `stream` is not taken, asked as it is applied. (One that the log
    /// holds already is answered as before.) `cell`: it is the cell's own, of `due`.
    fn refuses(&self, _stream: &str, _kind: Kind, _cell: bool) -> Option<No> {
        None
    }
    /// Whether nobody commits a position of `stream` ever again: none is kept.
    fn gone(&self, _stream: &str) -> bool {
        false
    }
    /// Another number whenever `gone` says so of more streams.
    fn goes(&self) -> usize {
        0
    }
    /// The next batch that the cell itself is to write, of a stream that is written `here`: the
    /// same bytes whoever asks, till `wrote` hears of it, and `MOST_DUE` at most, which `apply` sees to. The
    /// leader has it logged, one at a time. `now_ms`: the leader's clock, which may say when one is
    /// due, never what it holds; `writer`: the cell's own (`writer`), for a batch numbered by this
    /// state.
    fn due(&self, _here: &dyn Fn(&str) -> bool, _now_ms: u64, _writer: &str) -> Option<Bytes> {
        None
    }
    /// How many are due.
    fn owes(&self) -> usize {
        0
    }
    /// The batch of `due` that begins at `first` is in `stream`, as `batch`. (Said once more, it
    /// changes nothing.)
    fn wrote(&mut self, _stream: &str, _first: u64, _batch: &[u8]) {}
    /// A batch of a client's, of `events` in `bytes`, that the log took for `stream`, accepted at
    /// `ms`: heard once each, on every node alike, as its entry is applied, and one that waited at
    /// a gap with the one that fills it. Never a retry, nor the cell's own.
    fn stored(&mut self, _stream: &str, _events: u64, _bytes: u64, _ms: u64) {}
    /// It is not: `stream` has others there, up to `next`. It is due again, from there on.
    fn taken(&mut self, _stream: &str, _first: u64, _next: u64) {}

    // ---- what a node goes by: its own view, as far as it has applied ----

    /// Why nobody reads `stream` here, whatever token they have. Open feeds of it end.
    fn hides(&self, _stream: &str) -> Option<&'static str> {
        None
    }
    /// The tenant that `stream` is of, with those that were deleted: what readers have of its streams is
    /// counted for all of them together (`/metrics`), however many sessions it has.
    fn tenant<'a>(&self, _stream: &'a str) -> Option<&'a str> {
        None
    }
    /// How many reader groups may hold a position in the streams of its tenant, which are all that begin
    /// as `stream` does up to its first `/`, and have one `floor` (`Table::full`).
    fn groups_max(&self, _stream: &str) -> Option<u64> {
        None
    }
    /// What of `stream` is too old to be read (`Sees::has`). It never falls (rule `rises` of `CellAges`).
    fn floor(&self, _stream: &str) -> Floor {
        Floor::default()
    }
    /// The highest of any stream's.
    fn floors(&self) -> u64 {
        0
    }
    /// The command that raises them, if some are due to rise at `now`: `moves` says when.
    fn ages(&self, _now: u64, _newest: u64, _every: u64) -> Option<Bytes> {
        None
    }
    /// `stream` came from a cell where that was its floor (rule `moves_along`).
    fn aged(&mut self, _stream: &str, _floor: Floor) {}
    /// The cell has an archive from now on: what the floors took so far it never gets (rule `counts_floors`).
    fn archived(&mut self) {}
    /// What a presented key opens, asked at every request. No key is ever logged, nor shown.
    fn opens(&self, _key: &Presented, _now_ms: u64) -> Option<Scope> {
        None
    }
    /// The command to log for the one a client gave, or why there is none. A courtesy to who
    /// asks: a rule that must hold is `apply`'s too.
    fn takes(&self, c: Command, _cfg: &NodeConfig, _now_ms: u64) -> Result<Command> {
        Ok(c)
    }
    /// The command that is logged with a client's delete of `stream`, which is not done if it is refused.
    fn before(&self, _stream: &str, _cfg: &NodeConfig, _now_ms: u64) -> Option<Command> {
        None
    }
    /// The answer to a request about what the edition keeps, from a node that has all that was
    /// committed when it was asked. None: it serves no such request.
    fn answer(&self, _c: &Control, _now_ms: u64) -> Option<ControlResp> {
        None
    }
}

/// What a node has for its edition that is its own, as its config says: its peers may have something else,
/// so an entry holds what it is to be ruled by.
pub trait Local: Send {
    /// What is logged for `c`, for `State::apply` to read.
    fn logs(&self, c: &Command, _now_ms: u64) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(c)?)
    }
    /// Its lines of `/metrics`.
    fn metrics(&self, _now_ms: u64) -> String {
        String::new()
    }
    /// Whether the export keeps a table a scope, the one the state names a stream's (the scope its
    /// readers are counted under): each scope's streams at `<url>/<scope>`, its table emptied once
    /// `State::deleted` names it, and the rest at `<url>/_`. Not: every stream in the one table at `<url>`.
    fn tables(&self) -> bool {
        false
    }
}

impl Local for () {}

/// Nothing that was accepted before `ms` is read, but for what an owner's newest checkpoint keeps. Of what
/// the archive lacks, nothing before `sure`, which is no more than `ms` (rule `stored_first`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Floor {
    pub ms: u64,
    pub sure: u64,
}

/// The writer of the cell's own batches (`State::due`): the same on each of its nodes, and on none of
/// another cell's, as it is of the Raft ids its members were formed with, which are drawn.
pub fn writer(formed: &[u64]) -> String {
    let mut ids = formed.to_vec();
    ids.sort_unstable();
    let ids: Vec<u8> = ids.iter().flat_map(|id| id.to_le_bytes()).collect();
    let d = leader0_wire::keys::digest(&ids);
    let hex: String = d[..8].iter().map(|b| format!("{b:02x}")).collect();
    format!("cell-{hex}")
}

/// Whether a floor is due to rise, of streams that keep what is no older than `age`: in steps of `every`,
/// till it is past the cell's newest batch, and no more after that: a cell that nobody writes to is
/// to rest (rules `past_last`, `to_last`).
pub fn moves(floor: u64, age: u64, now: u64, newest: u64, every: u64) -> bool {
    let to = now.saturating_sub(age);
    to > floor && newest >= floor.max(1) && (to > newest || to - floor >= every)
}

pub type Load = fn(&[u8]) -> Result<Box<dyn State>>;
pub type Open = fn(&NodeConfig) -> Result<Box<dyn Local>>;

/// (of the process: a snapshot is read, and a segment applied, on threads that have no node)
static EDITION: OnceLock<(Load, Open)> = OnceLock::new();

/// The build's edition, said before a node starts: the first stands. `load` of no bytes is its first
/// state, and `open` what a node of a config has of its own.
pub fn set(load: Load, open: Open) {
    EDITION.get_or_init(|| (load, open));
}

pub fn open(cfg: &NodeConfig) -> Result<Box<dyn Local>> {
    EDITION.get().map_or(Ok(Box::new(())), |e| (e.1)(cfg))
}

pub fn is_set() -> bool {
    EDITION.get().is_some()
}

pub fn load(b: &[u8]) -> Result<Box<dyn State>> {
    load_of(EDITION.get().map(|e| &e.0), b)
}

fn load_of(l: Option<&Load>, b: &[u8]) -> Result<Box<dyn State>> {
    match l {
        Some(l) => l(b),
        None => Ok(Box::new(Core(match b.is_empty() {
            true => Default::default(),
            // (which refuses one that holds tenants)
            false => Suspensions::load(b).map_err(|e| anyhow::anyhow!("{NOT_HERE} ({e})"))?,
        }))),
    }
}

/// Core's state as a node of its build loads it, whatever the tests of the process set.
#[cfg(test)]
pub(crate) fn core_state(b: &[u8]) -> Result<Box<dyn State>> {
    load_of(None, b)
}

const NOT_HERE: &str = "the cell holds what this build does not serve (its tenants): start the \
                        build of the edition that its other nodes run";

/// Core's: what an operator suspended, and no tenants.
struct Core(Suspensions);

/// Why a client's write or read of a suspended stream is refused.
const SUSPENDED: &str = "the stream is suspended: ask again later";

/// `command` if it suspends or resumes: the one command that Core's build serves.
fn suspension_of(command: &[u8]) -> Option<Command> {
    let c = serde_json::from_slice(command).ok()?;
    matches!(c, Command::Suspend { .. }).then_some(c)
}

impl State for Core {
    fn apply(&mut self, c: &[u8], _: (u64, u64)) -> Result<Result<(), String>> {
        let Some(Command::Suspend {
            prefixes,
            level,
            token,
            take,
        }) = suspension_of(c)
        else {
            anyhow::bail!(NOT_HERE)
        };
        Ok((self.0.apply(&prefixes, level, token, take)).map_err(String::from))
    }
    fn save(&self) -> Vec<u8> {
        // (nothing, of one that never suspended: a build before reads it)
        match self.0 == Suspensions::default() {
            true => vec![],
            false => self.0.encode(),
        }
    }
    fn any(&self) -> &dyn Any {
        self
    }
    fn suspension(&self, prefix: &str) -> Option<Suspension> {
        self.0.suspension(prefix)
    }
    fn suspended(&self) -> Vec<String> {
        self.0.suspended_prefixes().cloned().collect()
    }
    fn suspends(&self, command: &[u8]) -> Vec<String> {
        match suspension_of(command) {
            Some(Command::Suspend { prefixes, .. }) => prefixes,
            _ => vec![],
        }
    }
    fn carry(&mut self, held: &[(String, Suspension)]) -> bool {
        self.0.carry(held)
    }
    fn refuses(&self, stream: &str, _: Kind, cell: bool) -> Option<No> {
        let why = SUSPENDED;
        let on = !cell && self.0.of(stream).is_some();
        on.then_some(No { why, again: true })
    }
    fn hides(&self, stream: &str) -> Option<&'static str> {
        let level = self.0.of(stream)?.level;
        (level == Some(Level::Reads)).then_some(SUSPENDED)
    }
}

impl Default for Box<dyn State> {
    fn default() -> Self {
        load(&[]).expect("an edition's first state")
    }
}

#[cfg(test)]
pub mod model {
    use super::*;
    use anyhow::ensure;
    use leader0_wire::proto::{Batch, LogId};
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    /// Why: an archive of a cell whose edition has no tenants names none as deleted.
    #[test]
    fn a_build_with_no_edition_has_deleted_no_tenant() {
        let t = load_of(None, b"").unwrap();
        assert!(t.deleted().is_empty() && t.tenants().is_empty());
    }

    /// Why: an edition that keeps nothing of suspensions (its own state, none of Core's) is to have
    /// suspended nothing, take only no prefixes as carried, and refuse and hide no stream for them.
    #[test]
    fn an_edition_with_no_suspensions_holds_none_and_hides_nothing() {
        struct Bare;
        impl State for Bare {
            fn apply(&mut self, _: &[u8], _: (u64, u64)) -> Result<Result<(), String>> {
                Ok(Ok(()))
            }
            fn save(&self) -> Vec<u8> {
                vec![]
            }
            fn any(&self) -> &dyn Any {
                self
            }
        }
        let mut b = Bare;
        assert!(b.any().downcast_ref::<Bare>().is_some());
        assert!(b.suspension("a").is_none() && b.suspended().is_empty());
        assert!(b.refuses("a/s", Kind::Append, false).is_none() && b.hides("a/s").is_none());
        assert!(b.carry(&[]));
        let held = [(
            "a".to_string(),
            Suspension {
                token: 1,
                level: None,
            },
        )];
        assert!(!b.carry(&held));
        let core = load_of(None, b"").unwrap();
        assert!(core.any().downcast_ref::<Core>().is_some());
    }

    /// What Core's state has of each prefix ever suspended: the run's token and what it left.
    type Held = BTreeMap<String, (u64, Option<Level>)>;
    /// A prefix, what it had, and the level a command would leave it at.
    type Change = (String, Option<(u64, Option<Level>)>, Option<Level>);

    /// `Command::Suspend` against `Held`, by the rules of the Suspend model (`token`, `as_it_is`).
    fn suspend(held: &mut Held, of: &[&str], level: Option<Level>, token: u64, take: bool) -> bool {
        let named = |p: &&str| !p.is_empty() && !"__".starts_with(p) && !p.starts_with("__");
        if of.is_empty() || !of.iter().all(named) {
            return false;
        }
        let new: Vec<Change> = (of.iter())
            .map(|p| {
                let was = held.get(*p).copied();
                let on = was.is_some_and(|w| w.1.is_some());
                (p.to_string(), was, level.filter(|_| !take || on))
            })
            .collect();
        // (a later run's, or this one's that is not onward: writes, reads, lifted)
        let late = |(_, was, new): &Change| {
            was.is_some_and(|(t, l)| {
                let onward = l.is_some() && (new.is_none() || l <= *new);
                t > token || (t == token && l != *new && !onward)
            })
        };
        if new.iter().any(late) {
            return false;
        }
        held.extend(new.into_iter().map(|(p, _, l)| (p, (token, l))));
        true
    }

    fn prefix() -> impl Strategy<Value = &'static str> {
        prop::sample::select(vec!["a/", "a/b/", "b/", "a", "", "_", "__x"])
    }

    fn level() -> impl Strategy<Value = Option<Level>> {
        prop::sample::select(vec![None, Some(Level::Writes), Some(Level::Reads)])
    }

    proptest! {
        /// Why: what a node of Core's build refuses and hides is what an operator takes to stand
        /// still while the prefix is copied: after every command, and again as a snapshot has it.
        #[test]
        fn core_suspends_what_it_was_told_to(steps in prop::collection::vec(
            (prop::collection::vec(prefix(), 0..3), level(), 0..4u64, any::<bool>(), any::<bool>()),
            0..24,
        )) {
            let mut state = load_of(None, b"").unwrap();
            let mut held = Held::new();
            prop_assert!(state.suspends(b"x").is_empty());
            for (of, level, token, take, carried) in steps {
                if carried {
                    // (as another cell had them, whatever this one has)
                    let as_there: Vec<_> = (of.iter().filter(|p| !p.is_empty()))
                        .map(|p| (p.to_string(), Suspension { token, level }))
                        .collect();
                    prop_assert!(state.carry(&as_there));
                    held.extend(as_there.into_iter().map(|(p, s)| (p, (s.token, s.level))));
                } else {
                    let prefixes: Vec<String> = of.iter().map(|p| p.to_string()).collect();
                    let c = Command::Suspend { prefixes: prefixes.clone(), level, token, take };
                    let c = serde_json::to_vec(&c).unwrap();
                    prop_assert_eq!(state.suspends(&c), prefixes);
                    let took = suspend(&mut held, &of, level, token, take);
                    prop_assert_eq!(state.apply(&c, (1, 1)).unwrap().is_ok(), took);
                }
                let again = load_of(None, &state.save()).unwrap();
                for state in [&state, &again] {
                    let on: Vec<_> = (held.iter().filter(|h| h.1.1.is_some()))
                        .map(|h| h.0.clone())
                        .collect();
                    prop_assert_eq!(state.suspended(), on);
                    for (p, &(token, level)) in &held {
                        prop_assert_eq!(state.suspension(p), Some(Suspension { token, level }));
                    }
                    for s in ["a/s", "a/b/s", "b/s", "c"] {
                        let most = (held.iter().filter(|h| s.starts_with(h.0.as_str())))
                            .filter_map(|h| h.1.1)
                            .max();
                        let no = state.refuses(s, Kind::Append, false);
                        prop_assert_eq!(no.map(|n| n.again), most.map(|_| true), "{}", s);
                        // (the cell's own writes are no client's)
                        prop_assert_eq!(state.refuses(s, Kind::Append, true), None);
                        let hidden = state.hides(s).is_some();
                        prop_assert_eq!(hidden, most == Some(Level::Reads), "{}", s);
                    }
                }
            }
        }
    }

    /// Why: a node takes so many prefixes: one that dropped some of what a move brought, and said
    /// nothing, would let in whom the operator stopped.
    #[test]
    fn core_carries_no_more_than_it_takes() {
        let mut state = load_of(None, b"").unwrap();
        let held = Suspension {
            token: 1,
            level: Some(Level::Writes),
        };
        let many: Vec<_> = (0..5000).map(|i| (format!("t{i}/"), held)).collect();
        assert!(!state.carry(&many));
        assert!(state.save().is_empty() && state.suspended().is_empty());
    }

    /// An edition of the tests: names, each taken once, with the entry that took it and how often it
    /// was asked for.
    ///
    /// Some of them do something: `shut:S`, `hold:S` and `hide:S` refuse stream `S`'s writes, for
    /// good or for now, and its reads; `key:K` has the key of tenant `t` and id `K` open `t/`, and
    /// `unkey:K` not any more, nor past the time of `ends:K`, only to read with `reads:K`, and at 1000 bytes a
    /// second with `slow:K`, till `fast:K`; `note:S` has the cell write a batch to `S`; and
    /// `tell:S` has a delete of `S` told first, once; `scope:T` is the scope of the streams under `T/`, and
    /// `gone:T` one that was deleted. (So many are written.) `keep:S:A` has it keep what is
    /// no older than `A`, `most:T:N` has `N` reader groups at most hold positions under `T/`, and `aged:S:T` is that its floor is `T` (`sure:S:T`: `Floor::sure`).
    #[derive(Default)]
    pub struct Names(pub Vec<(String, u64, u64, u32)>, pub BTreeMap<String, u64>);

    impl Names {
        fn has(&self, what: &str, of: &str) -> bool {
            let is = |n: &str| n.strip_prefix(what).is_some_and(|n| n == of);
            self.0.iter().any(|n| is(&n.0))
        }
        /// The streams that the cell writes to, a batch each, in turn.
        pub fn notes<'a>(&'a self) -> impl Iterator<Item = &'a str> {
            let of = |n: &'a (String, u64, u64, u32)| n.0.strip_prefix("note:")?.split('#').next();
            self.0.iter().filter_map(of)
        }
        /// How many of them `stream` has.
        pub fn wrote_to(&self, stream: &str) -> u64 {
            self.1.get(stream).copied().unwrap_or(0)
        }
        /// Each stream with the number that a `what` gives it.
        fn of<'a>(&'a self, what: &'a str) -> impl Iterator<Item = (&'a str, u64, u64)> {
            self.0.iter().filter_map(move |n| {
                let (s, of) = n.0.strip_prefix(what)?.rsplit_once(':')?;
                Some((s, of.parse().ok()?, n.2))
            })
        }
        /// Whether it is owed one.
        pub fn owed(&self, stream: &str) -> bool {
            self.wrote_to(stream) < self.notes().filter(|s| *s == stream).count() as u64
        }
    }

    /// Batch `first` of those that the cell writes to `stream`.
    pub fn note(stream: &str, first: u64) -> Bytes {
        let log = LogId {
            stream: stream.into(),
            writer: "cell".into(),
            epoch: 1,
        };
        Batch::encode(&log, first, &[(first, b"note")]).unwrap()
    }

    impl State for Names {
        fn apply(&mut self, c: &[u8], (idx, ms): (u64, u64)) -> Result<Result<(), String>> {
            // (a client's is a command, whose id is the name)
            let name = match serde_json::from_slice(c) {
                Ok(Command::CreateTenant { id }) => id,
                _ => String::from_utf8(c.to_vec())?,
            };
            let was = self.0.iter_mut().find(|n| n.0 == name);
            if let Some(n) = was.filter(|_| !name.starts_with("aged:")) {
                n.3 += 1;
                return Ok(Err(format!("{name} is taken")));
            }
            self.0.push((name, idx, ms, 1));
            Ok(Ok(()))
        }
        fn save(&self) -> Vec<u8> {
            match self.0.is_empty() {
                true => vec![],
                false => serde_json::to_vec(&(&self.0, &self.1)).unwrap(),
            }
        }
        fn any(&self) -> &dyn Any {
            self
        }
        fn refuses(&self, stream: &str, _: Kind, cell: bool) -> Option<No> {
            let no = |what, again| {
                let why = "the edition refuses it";
                (!cell && self.has(what, stream)).then_some(No { why, again })
            };
            no("shut:", false).or(no("hold:", true))
        }
        fn gone(&self, stream: &str) -> bool {
            self.has("shut:", stream)
        }
        fn goes(&self) -> usize {
            self.0.iter().filter(|n| n.0.starts_with("shut:")).count()
        }
        fn due(&self, here: &dyn Fn(&str) -> bool, _: u64, _: &str) -> Option<Bytes> {
            let s = self.notes().find(|s| self.owed(s) && here(s))?;
            Some(note(s, self.wrote_to(s)))
        }
        fn wrote(&mut self, stream: &str, first: u64, _: &[u8]) {
            if self.owed(stream) && first == self.wrote_to(stream) {
                *self.1.entry(stream.into()).or_default() += 1;
            }
        }
        fn hides(&self, stream: &str) -> Option<&'static str> {
            (self.has("hide:", stream)).then_some("the edition hides it")
        }
        /// (one that `keep:`, `scope:` or `gone:` names)
        fn tenant<'a>(&self, stream: &'a str) -> Option<&'a str> {
            let (t, _) = stream.split_once('/')?;
            let named = self.has("scope:", t) || self.has("gone:", t);
            (named || self.of("keep:").any(|k| k.0 == t)).then_some(t)
        }
        fn deleted(&self) -> Vec<String> {
            let gone = self.0.iter().filter_map(|n| n.0.strip_prefix("gone:"));
            gone.map(String::from).collect()
        }
        fn groups_max(&self, stream: &str) -> Option<u64> {
            let (t, _) = stream.split_once('/')?;
            // (the last that was said)
            self.of("most:").filter(|m| m.0 == t).last().map(|m| m.1)
        }
        fn floor(&self, stream: &str) -> Floor {
            let of = |what| {
                // (`aged:T/:M` is of all under `T/`, as a tenant's is)
                let all = |s: &str| s.ends_with('/') && stream.starts_with(s);
                let of = self.of(what).filter(|f| f.0 == stream || all(f.0));
                of.map(|f| f.1.min(f.2)).max().unwrap_or(0)
            };
            let (ms, sure) = (of("aged:"), of("sure:"));
            Floor { ms, sure }
        }
        fn floors(&self) -> u64 {
            let of = self.of("aged:");
            of.map(|f| f.1.min(f.2)).max().unwrap_or(0)
        }
        fn ages(&self, now: u64, newest: u64, every: u64) -> Option<Bytes> {
            let mut of = self.of("keep:");
            let (s, age, _) =
                of.find(|(s, age, _)| moves(self.floor(s).ms, *age, now, newest, every))?;
            Some(format!("aged:{s}:{}", now - age).into())
        }
        fn aged(&mut self, stream: &str, f: Floor) {
            for (what, ms) in [("aged", f.ms), ("sure", f.sure)] {
                self.0.push((format!("{what}:{stream}:{ms}"), 0, ms, 1));
            }
        }
        fn archived(&mut self) {
            let all: Vec<_> = (self.of("aged:"))
                .map(|(s, t, ms)| (format!("sure:{s}:{t}"), 0, ms, 1))
                .collect();
            self.0.extend(all);
        }
        fn opens(&self, k: &Presented, now_ms: u64) -> Option<Scope> {
            let is = |what| self.has(what, k.ids().1);
            let ends = |n: &&(String, u64, u64, u32)| n.0.strip_prefix("ends:") == Some(k.ids().1);
            let over = (self.0.iter().find(ends)).is_some_and(|n| n.2 <= now_ms);
            (is("key:") && !is("unkey:") && !over).then(|| Scope {
                prefix: format!("{}/", k.ids().0),
                read: true,
                write: !is("reads:"),
                class: leader0_wire::control::Class {
                    append_bytes_per_s: (is("slow:") && !is("fast:")).then_some(1000),
                    ..Default::default()
                },
            })
        }
        fn takes(&self, c: Command, _: &NodeConfig, _: u64) -> Result<Command> {
            let refused = matches!(&c, Command::CreateTenant { id } if id == "refused");
            ensure!(!refused, "not in this cell");
            Ok(c)
        }
        fn before(&self, stream: &str, _: &NodeConfig, _: u64) -> Option<Command> {
            let id = format!("deletes {stream}");
            (self.has("tell:", stream)).then_some(Command::CreateTenant { id })
        }
        fn answer(&self, c: &Control, _: u64) -> Option<ControlResp> {
            let tenants = self.0.iter().map(|n| (n.0.clone(), 0)).collect();
            matches!(c, Control::Tenants).then_some(ControlResp::Tenants { tenants })
        }
    }

    pub fn names(b: &[u8]) -> Result<Box<dyn State>> {
        let (of, wrote) = match b.is_empty() {
            true => Default::default(),
            false => serde_json::from_slice(b)?,
        };
        Ok(Box::new(Names(of, wrote)))
    }

    /// (the tests of a process share it: nothing else in them logs a command)
    pub fn of_the_tests() {
        set(names, |cfg| Ok(Box::new(Tables(cfg.control))));
    }

    /// A node's part of the edition of the tests: a table a scope where its config says `control`.
    struct Tables(bool);

    impl Local for Tables {
        fn tables(&self) -> bool {
            self.0
        }
    }

    /// Why: a node of Core's build in a cell with tenants that went on would hold another state than
    /// its peers, and open the tenants' streams to who may not read them.
    #[test]
    fn a_build_with_no_edition_stops_at_what_it_does_not_serve() {
        let mut none = load_of(None, b"").unwrap();
        assert!(none.save().is_empty());
        let e = none.apply(b"x", (1, 1)).unwrap_err().to_string();
        assert!(e.contains("does not serve"), "{e}");
        let k = Presented::of("t", "k", [0; 32]).unwrap();
        assert!(none.opens(&k, 1).is_none() && none.answer(&Control::Tenants, 1).is_none());
        let due = none.due(&|_| true, 0, "");
        assert!(due.is_none() && none.owes() == 0 && none.hides("s").is_none());
        let c = Command::CreateTenant { id: "a".into() };
        let cfg = NodeConfig::single(0, "", "d".into(), "own".into());
        assert_eq!(none.takes(c.clone(), &cfg, 1).unwrap(), c);
        assert_eq!(none.before("a/s", &cfg, 1), None);
        assert_eq!(().logs(&c, 1).unwrap(), serde_json::to_vec(&c).unwrap());
        assert_eq!(().metrics(1), "");
        none.aged("s", Floor { ms: 9, sure: 9 });
        none.archived();
        assert_eq!((none.floor("s"), none.floors()), (Floor::default(), 0));
        assert!(none.ages(9, 9, 0).is_none() && !none.gone("s"));
        assert!(none.groups_max("a/s").is_none() && none.tenant("a/s").is_none());
        let e = load_of(None, b"[]").err().unwrap().to_string();
        assert!(e.contains("does not serve"), "{e}");
        let mut some = load_of(Some(&(names as Load)), b"").unwrap();
        assert_eq!(some.apply(b"x", (1, 2)).unwrap(), Ok(()));
        assert!(some.apply(b"x", (3, 4)).unwrap().is_err());
        assert_eq!(names(&some.save()).unwrap().save(), some.save());
    }

    /// Why: a floor that stops at the last batch leaves it to be read for ever, and one that rises on
    /// for good has a cell that nobody writes to write to its own disks for good.
    #[test]
    fn a_floor_rises_in_steps_till_it_is_past_the_last_batch() {
        for (floor, now, newest, want) in [
            (0, 100, 0, false),
            (0, 110, 500, true),
            (100, 119, 500, false),
            (100, 120, 500, true),
            (100, 112, 101, true),
            (100, 111, 101, false),
            (100, 111, 100, true),
            (102, 900, 101, false),
            (100, 90, 500, false),
        ] {
            let got = moves(floor, 10, now, newest, 10);
            assert_eq!(got, want, "{floor} {now} {newest}");
        }
        // (with no steps at all, one that would not rise is not due)
        assert!(!moves(100, 10, 110, 500, 0));
    }

    /// Why: two cells' own batches of one stream meet when one cell's streams are copied into the
    /// other: under one writer they would be the same numbers, and the second cell's refused for good.
    #[test]
    fn each_cell_writes_its_own_batches_under_a_writer_of_its_own() {
        let one = super::writer(&[7, 3, 5]);
        assert!(one.starts_with("cell-") && one.len() <= 32, "{one}");
        assert_eq!(super::writer(&[5, 7, 3]), one);
        for other in [&[7, 3, 6][..], &[7, 3], &[3, 5, 7, 9]] {
            assert_ne!(super::writer(other), one);
        }
    }
}
