//! The control plane's state: the cluster's own (the list of nodes, `Command::Replace`) and
//! what an edition adds to it (`Tenancy`: the Enterprise edition's tenants, `tenants::Tenants`,
//! or none in Core, `NoTenants`; the design notes, "Clustering in Core"). It is a log of
//! `Command`s applied in order (`State::apply`), the same on every node: the nodes replicate
//! the log among themselves and each answers from its own copy. Nothing here knows how the log
//! is replicated.
//!
//! - A command that cannot be applied is refused the same way on every node (`apply` reads
//!   nothing but the state and the command), and leaves the state as it was.
//! - A command an edition does not serve (a tenant's, on a Core node) is never applied there:
//!   the node's plane stops before it (`consensus::Machine::apply`), and a snapshot that holds
//!   one is refused on load (`NoTenants`). The Editions model in crates/models/src/editions.rs,
//!   `halt` and `refuse`.
//! - The snapshot's bytes are the edition's fields, then the cluster's, as one JSON object: a
//!   Core state is an Enterprise state of no tenant, byte for byte (`NoTenants`'s `Serialize`).

use crate::proto::{ListBefore, MAX_NODES, Member, Rules};
use serde::de::{DeserializeOwned, Deserializer, IgnoredAny, MapAccess};
use serde::ser::{SerializeStruct, Serializer};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
// (the clock a test of the lease moves by hand: the machine's monotonic clock otherwise)
use tokio::time::Instant;

/// The snapshot's format (`State::encode`): bumped when its fields change. (2: the deleted
/// tenants' ids; 3: the list of nodes the control plane gave, `Command::Replace`; 4: the audit
/// records pending and each tenant's count of them; 5: the archive's destination a tenant
/// names, `Command::SetArchive`; 6: a tenant's quota of streams, `Class::streams`; 7: how long
/// the object store keeps a tier class's streams, `Class::remote_retention_ms`; 8: the reader
/// groups a tenant may commit under, `Class::position_groups_max`; 9: the prefixes suspended,
/// `Command::Suspend`; 10: the placement groups of the list of nodes, `Rules::groups`; 11: the
/// list before the one the control plane gave, `List::before`. Cumulative: a reader
/// of a format reads every one before it, and `encode` writes the lowest that holds the state.
/// A snapshot of an older format has none of the later fields and reads as it is.)
pub const VERSION: u8 = 11;

pub use leader0_wire::control::{Class, Command, Level, Scope, Suspension};
pub use leader0_wire::keys::{
    CONFIRM_MS, LEASE_MS, Presented, SAY_NO_MS, audit_stream, constant_time_eq, digest, is_audit,
    is_id, parse_key,
};
/// This crate's edition: Core's, no tenant (the Enterprise edition's build has its
/// own).
pub type Edition = NoTenants;
/// The state and the plane of a node.
pub type State = StateOf<Edition>;
pub type Plane = PlaneOf<Edition>;

pub const LEASE: std::time::Duration = std::time::Duration::from_millis(LEASE_MS);

/// The list of nodes the control plane gave last (`Command::Replace`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct List {
    pub version: u64,
    pub nodes: Vec<Member>,
    pub rules: Rules,
    /// The list it was made from (`Command::Replace`'s `before`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<Box<ListBefore>>,
}

impl List {
    /// The room it takes of the state: its own and as much for the one before it, by the longer of
    /// the two, so that a list no longer than the last one always has room.
    fn bytes(&self) -> usize {
        let before = self.before.as_ref().map_or(0, |b| b.nodes.len());
        2 * list_bound(self.nodes.len().max(before))
    }
}

/// The most a state takes as a snapshot (`State::encode`): every node keeps it in RAM, and a
/// node far behind is sent it in one message, which is one frame (`consensus::Msg::Snapshot`).
/// A command that would grow the state past this is refused. It is some 25,000 tenants of
/// one key each at the least (ids, digests and numbers at their longest), about twice that
/// as they come.
/// Limitation: send a snapshot in parts when a cluster has more tenants than this holds.
pub const MAX_STATE_BYTES: usize = 12 << 20;
/// A list of 32 nodes at its longest, some 500 bytes a node (`list_bound`).
const LIST_BYTES: usize = 16 << 10;

/// A list of `nodes` nodes at its longest (`Command::Replace`): `LIST_BYTES` for each 32, up to
/// a cluster's most. By the list's own size, so a node of a release before, which knew 32 nodes
/// and `LIST_BYTES` alone, applies every list it can be a node of as this one does.
fn list_bound(nodes: usize) -> usize {
    LIST_BYTES * nodes.clamp(1, MAX_NODES).div_ceil(32)
}
pub const FULL: &str = "the state is full: delete a tenant";

/// What an edition adds to the control plane's state: every command but the cluster's own
/// (`Command::Replace`), and the fields they make, which the snapshot holds beside the
/// cluster's. The hook between Core and the Enterprise edition (the design notes).
pub trait Tenancy:
    Clone
    + Default
    + PartialEq
    + Eq
    + std::fmt::Debug
    + Serialize
    + DeserializeOwned
    + Send
    + Sync
    + 'static
{
    /// The node's addon in this edition's build (`leader0_node::addon`): Core's is `NoAddon`.
    type Addon: leader0_node::addon::Addon;
    /// Whether this edition applies `c`, a command not the cluster's own. A node's plane stops
    /// at a committed one it does not (`consensus::Machine::apply`; Editions, `halt`).
    fn serves(c: &Command) -> bool;
    /// Applies `c`, or refuses it and changes nothing; `base`: what the rest of the state
    /// takes of `MAX_STATE_BYTES`.
    fn apply(&mut self, c: &Command, base: usize) -> Result<(), &'static str>;
    /// The snapshot format it is written in: 7, the release before's, unless it holds what a
    /// newer one added (`VERSION`).
    fn format(&self) -> u8;
    /// No less than what it takes in a snapshot.
    fn bytes(&self) -> usize;
    /// `bytes` counted again, for a state just read.
    fn recount(&mut self) {}
    /// Why this build cannot serve the state, if it cannot: its plane stops at it, and a
    /// snapshot that holds it is refused.
    fn unserved(&self) -> Option<String>;

    // What a node reads of its copy of the state (`node::NodeOf`, `archive::Scopes`).
    /// The audit records not yet in their streams, oldest first (`NodeOf::drain_audit`).
    fn pending(&self) -> &[Pending];
    /// The class of the tenant whose stream this is, if it is a tenant's.
    fn class(&self, stream: &str) -> Option<Class>;
    /// The tenants' ids, in order, with how many keys each holds.
    fn tenants(&self) -> Vec<(String, usize)>;
    /// The deleted tenants' ids.
    fn deleted(&self) -> Vec<String>;
    /// Whether the tenant was deleted (its id is never a tenant's again).
    fn is_deleted(&self, tenant: &str) -> bool;
    /// The archive's destination a tenant names; None: the default, or no such tenant.
    fn archive_of(&self, tenant: &str) -> Option<&str>;
    /// The tenants that name a destination, each with it.
    fn archives(&self) -> Vec<(String, String)>;
    /// What a node's copy says of a presented key (`KeyLease::said_at`).
    fn said_at(
        plane: &PlaneOf<Self>,
        k: &Presented,
        at: Instant,
        since: Option<Instant>,
        now_ms: u64,
    ) -> Option<Option<Scope>>;

    // What a node asks of the edition beside its state.
    /// What the node keeps of the edition, opened with it (`NodeConfig::entitlement`'s file).
    type Local: Send + Sync + 'static;
    /// Opens it, or refuses the node's config.
    fn open(cfg: &crate::node::NodeConfig) -> anyhow::Result<Self::Local>;
    /// Its lines of the node's `/metrics`.
    fn metrics(local: &Self::Local, out: &mut String);
    /// A tenant's request (`Control::Tenant`, `Tenants`, `Scope` and `ScopeOf`).
    fn request(
        node: &std::sync::Arc<crate::node::NodeOf<Self>>,
        c: crate::proto::Control,
    ) -> futures::future::BoxFuture<'_, anyhow::Result<crate::proto::ControlResp>>;
    /// Whether the archive goes by the node's copy of the tenants: it has one (`Scopes::has_copy`).
    fn has_copy(plane: &PlaneOf<Self>) -> bool;
    /// The parts of the state the archive puts beside the tenants' streams (`Scopes::parts`).
    fn parts(plane: &PlaneOf<Self>) -> Option<Vec<(String, Vec<u8>)>>;
    /// What a restore goes by of the tenants the archive holds (`Archive::restore`).
    fn homes<'a>(
        archive: &'a crate::archive::Archive,
        tenant: Option<&'a str>,
        lossy: bool,
    ) -> futures::future::BoxFuture<'a, anyhow::Result<crate::archive::Homes>>;
    /// The deleted tenants' ids an archive holds (`restore --from` takes them beside what the
    /// store it reads holds).
    fn deleted_in(
        archive: &crate::archive::Archive,
    ) -> futures::future::BoxFuture<'_, anyhow::Result<std::collections::BTreeSet<String>>>;
}

/// Core's: no tenant. It serves no command but the cluster's, and writes the fields of an
/// Enterprise state of no tenant. Read, it notes anything else it finds (a tenant, a deleted
/// tenant's id, an audit record, a field it does not know), which it cannot serve: a node
/// refuses such a snapshot, and stops its plane at one a leader sends (Editions, `refuse`).
/// `X`: the node's addon in this build (`leader0_node::addon`): Core's none, a build's own in
/// it (an edition and a build's addon pair freely).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NoTenants<X = leader0_node::addon::NoAddon> {
    /// The first field read that holds what this edition cannot serve.
    held: Option<String>,
    addon: std::marker::PhantomData<fn() -> X>,
}

/// Why a tenant's command is refused while its streams are suspended, and a run's while they are
/// not under that run's suspension.
pub const FROZEN: &str = "the tenant's streams are suspended: ask again once that is lifted";
pub const NOT_UNDER: &str = "the tenant's prefix is not under this run's suspension";

pub const NEEDS_ENTERPRISE: &str = "a tenant's command needs the Enterprise edition";

impl<X: leader0_node::addon::Addon> Tenancy for NoTenants<X> {
    type Addon = X;
    fn serves(_: &Command) -> bool {
        false
    }
    fn apply(&mut self, _: &Command, _: usize) -> Result<(), &'static str> {
        Err(NEEDS_ENTERPRISE)
    }
    fn format(&self) -> u8 {
        7
    }
    fn bytes(&self) -> usize {
        0
    }
    fn unserved(&self) -> Option<String> {
        (self.held.as_ref()).map(|k| {
            format!("a state that holds {k}: its control plane needs the Enterprise edition")
        })
    }
    // (none: what an empty Enterprise state answers)
    fn pending(&self) -> &[Pending] {
        &[]
    }
    fn class(&self, _: &str) -> Option<Class> {
        None
    }
    fn tenants(&self) -> Vec<(String, usize)> {
        vec![]
    }
    fn deleted(&self) -> Vec<String> {
        vec![]
    }
    fn is_deleted(&self, _: &str) -> bool {
        false
    }
    fn archive_of(&self, _: &str) -> Option<&str> {
        None
    }
    fn archives(&self) -> Vec<(String, String)> {
        vec![]
    }
    /// No such key, as of any copy of its own (Core's clients present the operator's tokens,
    /// which a node checks itself).
    fn said_at(
        _: &PlaneOf<Self>,
        _: &Presented,
        _: Instant,
        _: Option<Instant>,
        _: u64,
    ) -> Option<Option<Scope>> {
        Some(None)
    }

    /// No entitlement: a node told to read one refuses to start, rather than run without what
    /// the operator thinks it enforces.
    type Local = ();
    fn open(cfg: &crate::node::NodeConfig) -> anyhow::Result<()> {
        anyhow::ensure!(
            cfg.entitlement.is_none(),
            "an entitlement file is the Enterprise edition's: remove `entitlement`"
        );
        Ok(())
    }
    fn metrics(_: &(), _: &mut String) {}
    /// None of a tenant's requests (`edition_serves` says so first).
    fn request(
        _: &std::sync::Arc<crate::node::NodeOf<Self>>,
        _: crate::proto::Control,
    ) -> futures::future::BoxFuture<'_, anyhow::Result<crate::proto::ControlResp>> {
        Box::pin(async { anyhow::bail!("a tenant's request needs the Enterprise edition") })
    }
    /// The archive goes by no copy of tenants: every stream to the default destination, and
    /// nothing put beside its packs.
    fn has_copy(_: &PlaneOf<Self>) -> bool {
        false
    }
    fn parts(_: &PlaneOf<Self>) -> Option<Vec<(String, Vec<u8>)>> {
        None
    }
    /// None known: a restore takes every scope as it is.
    fn homes<'a>(
        _: &'a crate::archive::Archive,
        _: Option<&'a str>,
        _: bool,
    ) -> futures::future::BoxFuture<'a, anyhow::Result<crate::archive::Homes>> {
        Box::pin(async { Ok(Default::default()) })
    }
    /// None: a cluster without tenants has deleted none.
    fn deleted_in(
        _: &crate::archive::Archive,
    ) -> futures::future::BoxFuture<'_, anyhow::Result<std::collections::BTreeSet<String>>> {
        Box::pin(async { Ok(Default::default()) })
    }
}

impl<X> Serialize for NoTenants<X> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("NoTenants", 2)?;
        st.serialize_field("tenants", &BTreeMap::<String, ()>::new())?;
        st.serialize_field("deleted", &[(); 0])?;
        st.end()
    }
}

impl<'de, X> Deserialize<'de> for NoTenants<X> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor<X>(std::marker::PhantomData<fn() -> X>);
        impl<'de, X> serde::de::Visitor<'de> for Visitor<X> {
            type Value = NoTenants<X>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a state")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<NoTenants<X>, A::Error> {
                let mut held = None;
                while let Some(k) = m.next_key::<String>()? {
                    let empty = match k.as_str() {
                        "tenants" => m.next_value::<BTreeMap<String, IgnoredAny>>()?.is_empty(),
                        "deleted" | "pending" => m.next_value::<Vec<IgnoredAny>>()?.is_empty(),
                        _ => m.next_value::<IgnoredAny>().map(|_| false)?,
                    };
                    if !empty && held.is_none() {
                        held = Some(k);
                    }
                }
                let addon = std::marker::PhantomData;
                Ok(NoTenants { held, addon })
            }
        }
        d.deserialize_map(Visitor(std::marker::PhantomData))
    }
}

/// The control plane's state: the edition's part, then the list of nodes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateOf<T> {
    #[serde(flatten)]
    ext: T,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list: Option<List>,
    /// The prefixes ever suspended (`Command::Suspend`), those lifted since too: the token
    /// each has seen stays, or a command that is late would be taken.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    suspended: BTreeMap<String, Suspension>,
}

/// A prefix at its longest, and how many the state holds.
const PREFIX_BYTES: usize = 256;
const PREFIXES: usize = 4096;

/// What a prefix takes in a snapshot at its longest (each byte escaped; its token, its level).
fn suspension_bytes(prefix: &str) -> usize {
    6 * prefix.len() + 64
}

/// The edition's part (`Tenants`: its tenants, keys and audit records).
impl<T> std::ops::Deref for StateOf<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.ext
    }
}

impl<T: Tenancy> StateOf<T> {
    /// Whether this edition applies `c`: the cluster's own commands, and the edition's
    /// (`Tenancy::serves`). A node's plane stops at a committed one it does not
    /// (`consensus::Machine::apply`; Editions, `halt`).
    pub fn serves(c: &Command) -> bool {
        match c {
            Command::Replace { .. } | Command::Suspend { .. } => true,
            Command::Under { command, .. } => T::serves(command),
            _ => T::serves(c),
        }
    }

    /// Applies `c`, or refuses it and changes nothing.
    pub fn apply(&mut self, c: &Command) -> Result<(), &'static str> {
        let (from, nodes, rules, before) = match c {
            Command::Replace {
                from,
                nodes,
                rules,
                before,
            } => (from, nodes, rules, before),
            Command::Suspend {
                prefixes,
                level,
                token,
                take,
            } => return self.suspend(prefixes, *level, *token, *take),
            _ => {
                let c = self.thawed(c)?;
                let base = self.list_bytes() + self.suspended_bytes();
                return self.ext.apply(c, base);
            }
        };
        // (the Replace model, Commit: two leaders never give two lists of one version, and
        // one that looked at a list older than the last one given gives none)
        if self.list.as_ref().is_some_and(|l| *from < l.version) {
            return Err("a list was given from a newer one");
        }
        if nodes.is_empty() {
            return Err("a list of no nodes");
        }
        let fits = |nodes: &[Member], rules: &Rules| {
            let len = serde_json::to_vec(&(nodes, rules)).map_or(usize::MAX, |b| b.len());
            len <= list_bound(nodes.len())
        };
        if !fits(nodes, rules) {
            return Err("a list too long");
        }
        if before.as_ref().is_some_and(|b| !fits(&b.nodes, &b.rules)) {
            return Err("the list before it is too long");
        }
        let list = List {
            version: from + 1,
            nodes: nodes.clone(),
            rules: rules.clone(),
            before: before.clone(),
        };
        if list.bytes() > self.list_bytes()
            && self.ext.bytes() + self.suspended_bytes() + list.bytes() > MAX_STATE_BYTES
        {
            return Err(FULL);
        }
        self.list = Some(list);
        Ok(())
    }

    /// The tenant's command in `c`, if the tenant's suspension lets it through: a tenant whose
    /// streams are suspended stands still, but for the run that suspended them (the Frozen model:
    /// `frozen`, `applied`, `under`, `by_token`). One about several (`Restore`) goes if it may
    /// for each. (A record that is stored is drained all the same.)
    fn thawed<'a>(&self, c: &'a Command) -> Result<&'a Command, &'static str> {
        let (token, c) = match c {
            Command::Under { token, command } => (Some(*token), &**command),
            _ => (None, c),
        };
        let what = match (token, c) {
            (None, Command::Logged { command, .. }) => &**command,
            _ => c,
        };
        let about: Vec<&str> = match what {
            Command::Restore { commands } => commands.iter().filter_map(Command::tenant).collect(),
            _ => what.tenant().into_iter().collect(),
        };
        let runs = |tenant: &str| -> Vec<u64> {
            let prefix = format!("{tenant}/");
            let on = (self.suspended.iter())
                .filter(|(p, s)| s.level.is_some() && prefix.starts_with(p.as_str()));
            on.map(|(_, s)| s.token).collect()
        };
        match token {
            None if about.iter().all(|t| runs(t).is_empty()) => Ok(c),
            None => Err(FROZEN),
            // (another run's too: the tenant is that one's to find still)
            Some(token) => {
                let ours = |r: Vec<u64>| !r.is_empty() && r.iter().all(|t| *t == token);
                match !about.is_empty() && about.iter().all(|t| ours(runs(t))) {
                    true => Ok(c),
                    false => Err(NOT_UNDER),
                }
            }
        }
    }

    /// `Command::Suspend` (the Suspend model, Commit).
    fn suspend(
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
        // `leader0_node`'s `suspend::Admissions::drained`)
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
    pub fn suspended(&self, stream: &str) -> Option<Suspension> {
        let of =
            (self.suspended.iter()).filter(|(p, s)| s.level.is_some() && stream.starts_with(*p));
        of.map(|(_, s)| *s).reduce(|a, b| Suspension {
            token: if a.token == b.token { a.token } else { 0 },
            level: a.level.max(b.level),
        })
    }

    /// The list of nodes the control plane gave last, if it gave one.
    pub fn list(&self) -> Option<&List> {
        self.list.as_ref()
    }

    fn list_bytes(&self) -> usize {
        self.list.as_ref().map_or(0, List::bytes)
    }

    fn suspended_bytes(&self) -> usize {
        self.suspended.keys().map(|p| suspension_bytes(p)).sum()
    }

    /// No less than what `encode` gives: the sum of what each part takes at its longest.
    pub fn bytes(&self) -> usize {
        self.ext.bytes() + self.list_bytes() + self.suspended_bytes()
    }

    /// The edition's part, to change: a test's.
    #[cfg(any(test, feature = "test-util"))]
    pub fn ext_mut(&mut self) -> &mut T {
        &mut self.ext
    }

    /// A state of the edition's part `ext` alone, with no list.
    pub fn of(ext: T) -> Self {
        StateOf {
            ext,
            list: None,
            suspended: BTreeMap::new(),
        }
    }

    /// The state as a snapshot: its version, then the state. Until 1.0 a node reads the
    /// formats of its release and the one before: a state is written as format 7 (the release
    /// before reads it, so a cluster rolls back to it) unless it holds what a later one added.
    pub fn encode(&self) -> Vec<u8> {
        let list = self.list.as_ref();
        let grouped = |l: &List| !l.rules.groups.is_empty();
        let mut out = vec![match list.is_some_and(|l| l.before.is_some()) {
            true => VERSION,
            false if list.is_some_and(grouped) => 10,
            false if !self.suspended.is_empty() => 9,
            false => self.ext.format(),
        }];
        serde_json::to_writer(&mut out, self).expect("a state is JSON");
        out
    }

    /// The state a snapshot holds; None for anything else (another version, damage).
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        Self::decode_as(bytes, VERSION).ok()
    }

    /// `decode`, saying why not: what a node that opens or is handed a snapshot reports.
    pub fn load(bytes: &[u8]) -> Result<Self, String> {
        Self::decode_as(bytes, VERSION)
    }

    /// `decode` by a version of the node that knows the formats up to `newest`: each holds
    /// what those below it hold, and a newer one is refused, never read without what it adds.
    pub fn decode_as(bytes: &[u8], newest: u8) -> Result<Self, String> {
        let state = Self::read_as(bytes, newest)?;
        // (a state this build cannot serve is refused, never served without what it holds)
        match state.ext.unserved() {
            Some(why) => Err(why),
            None => Ok(state),
        }
    }

    /// The state a snapshot holds, whether or not this build serves it (`Tenancy::unserved`):
    /// Err only for what is no state of a format it reads. A node handed one it cannot serve
    /// stops its plane (`consensus`), where one that is damaged is refused for its sender.
    pub fn read(bytes: &[u8]) -> Result<Self, String> {
        Self::read_as(bytes, VERSION)
    }

    fn read_as(bytes: &[u8], newest: u8) -> Result<Self, String> {
        let (&version, body) = bytes.split_first().ok_or("no bytes")?;
        // (format 1 was never written; 2 to 7 are the release before's, the lowest that held
        // the state)
        if !(2..=newest).contains(&version) {
            return Err(format!(
                "a state of format {version}, which this version does not read"
            ));
        }
        let mut state: Self = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        if let Some(l) = &state.list {
            l.rules.known()?;
            if let Some(b) = &l.before {
                b.rules.known()?;
            }
        }
        state.ext.recount();
        Ok(state)
    }
}

/// What a node's copy says of a presented key: the KeyLease model's Take and CheckNo, on the
/// plane's copy and the question it was confirmed as of (`PlaneOf`).
pub trait KeyLease {
    /// What a presented key lets its holder do now, `now_ms` by the wall clock (a key's
    /// expiry is a date); None if there is no such key, or the node's copy is not confirmed
    /// recently enough to say (the KeyLease model, Take).
    fn scope(&self, k: &Presented, now_ms: u64) -> Option<Scope> {
        self.said(k, None, now_ms).flatten()
    }

    /// `scope` at the instant `at` of the clock the lease is counted on.
    fn scope_at(&self, k: &Presented, at: Instant, now_ms: u64) -> Option<Scope> {
        self.said_at(k, at, None, now_ms).flatten()
    }

    /// What the node's copy says of a presented key now: what it opens, or that there is
    /// no such key (Some(None)). None: the copy is not confirmed recently enough to say
    /// either, or it would say no and was confirmed by a question asked before `since`. A
    /// gateway is told the two apart (`Control::Scope`): a key that cannot be checked is not
    /// a bad key, and a copy confirmed before a key was issued does not hold it, so it says
    /// no only as of a question asked after the gateway's came (the KeyLease model, CheckNo).
    fn said(&self, k: &Presented, since: Option<Instant>, now_ms: u64) -> Option<Option<Scope>> {
        self.said_at(k, crate::clock::tokio_now(), since, now_ms)
    }

    /// `said` at the instant `at` of the clock the lease is counted on.
    fn said_at(
        &self,
        k: &Presented,
        at: Instant,
        since: Option<Instant>,
        now_ms: u64,
    ) -> Option<Option<Scope>>;
}

impl<T: Tenancy> KeyLease for PlaneOf<T> {
    fn said_at(
        &self,
        k: &Presented,
        at: Instant,
        since: Option<Instant>,
        now_ms: u64,
    ) -> Option<Option<Scope>> {
        T::said_at(self, k, at, since, now_ms)
    }
}

/// An audit record the state holds until it is in its tenant's stream (`Command::Drained`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub tenant: String,
    /// Its place in the tenant's stream: the tenant's records before it.
    pub seq: u64,
    pub at_ms: u64,
    /// The command as JSON, with `at_ms` and without a key's digest.
    pub record: String,
}

/// The writer of every audit stream: one writer log, numbered by the state.
pub const AUDIT_WRITER: &str = "audit";
/// Its epoch: the last but one. A `<tenant>/_audit` stream a client wrote and deleted while
/// the audit log was off has a delete floor (the highest epoch it had, and one), which is
/// below this unless a client used one of the last two epochs; and the floor this one leaves,
/// if the stream is deleted with the audit log off again, is still a number (`delete_floor`).
/// A record the store refuses all the same is dropped, not retried (`Node::drain_audit`).
pub const AUDIT_EPOCH: u64 = u64::MAX - 1;

/// The record's batch: the same bytes whoever builds it, whenever (the Audit model, Same).
pub fn audit_batch(p: &Pending) -> anyhow::Result<bytes::Bytes> {
    let log = crate::proto::LogId {
        stream: audit_stream(&p.tenant),
        writer: AUDIT_WRITER.into(),
        epoch: AUDIT_EPOCH,
    };
    let time = p.at_ms.saturating_mul(1000);
    crate::proto::Batch::encode(&log, p.seq, &[(time, p.record.as_bytes())])
}

/// A node's copy of the control plane's state, and the latest question to the leader that
/// it was confirmed as of (none since the node started: it answers for no key).
pub struct PlaneOf<T> {
    copy: parking_lot::RwLock<(std::sync::Arc<StateOf<T>>, Option<Instant>)>,
    /// The node's storage fence (`LocalNode::fence`), which the plane sets as it stops
    /// (`stop`).
    fence: std::sync::OnceLock<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

impl<T: Default> Default for PlaneOf<T> {
    fn default() -> Self {
        PlaneOf {
            copy: Default::default(),
            fence: Default::default(),
        }
    }
}

impl<T: Tenancy> PlaneOf<T> {
    /// The node's copy is `state`, which holds everything the leader had committed when it
    /// answered a question the node asked at `asked` (the KeyLease model, Apply: the lease runs
    /// from the question, since the answer says nothing of what was committed after it).
    pub fn confirmed(&self, asked: Instant, state: std::sync::Arc<StateOf<T>>) {
        // (a node takes no copy it cannot serve: its plane stops at one, `stop`, and an answer
        // in flight then does not bring it back)
        if state.unserved().is_some() {
            return;
        }
        let mut copy = self.copy.write();
        // (an answer to an older question than the one the copy answers changes nothing: its
        // state may be older, and must not stand under the newer question's lease)
        if copy.1.is_none_or(|held| asked >= held) {
            *copy = (state, Some(asked));
        }
    }

    /// The node's copy and the question it was confirmed as of.
    pub fn copy(&self) -> (std::sync::Arc<StateOf<T>>, Option<Instant>) {
        self.copy.read().clone()
    }

    pub fn state(&self) -> std::sync::Arc<StateOf<T>> {
        self.copy.read().0.clone()
    }

    /// The node's copy, if it was confirmed within the lease: what the leader had committed
    /// no longer ago than that. What the archive keeps of the control plane
    /// (`Node::archive_pass`): a copy that may be older is not put over a newer one.
    pub fn confirmed_state(&self) -> Option<std::sync::Arc<StateOf<T>>> {
        self.confirmed_state_at(crate::clock::tokio_now())
    }

    /// `confirmed_state` at the instant `at` of the clock the lease is counted on.
    pub fn confirmed_state_at(&self, at: Instant) -> Option<std::sync::Arc<StateOf<T>>> {
        let copy = self.copy.read();
        let fresh = |asked: Instant| at.saturating_duration_since(asked) < LEASE;
        copy.1.is_some_and(fresh).then(|| copy.0.clone())
    }

    /// The plane that stopped at what it cannot serve (`consensus::Machine::apply`): its copy
    /// is no state, confirmed by nothing, as a node's that has started and asked none
    /// (crates/models/src/editions.rs, `fence`).
    pub fn stop(&self) {
        *self.copy.write() = Default::default();
        // and fences the node's storage as a fatal error does: it takes no write or replicate
        // and runs no retention pass, and the node exits (`LocalNode::until_fault`, 70), so it
        // neither stores nor cuts the tenant's data by a state that lacks what it cannot
        // serve; started again, it replays the entry and stops again, or refuses the state on
        // load (`decode`)
        if let Some(f) = self.fence.get() {
            f.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// The node's storage fence, which `stop` sets.
    pub(crate) fn fence_with(&self, fence: std::sync::Arc<std::sync::atomic::AtomicBool>) {
        let _ = self.fence.set(fence);
    }

    /// A test's node that has confirmed nothing since it started.
    #[cfg(any(test, feature = "test-util"))]
    pub fn forget(&self) {
        *self.copy.write() = Default::default();
    }

    /// A test's node whose copy, whatever it is, is confirmed again as of a second ago, as a
    /// node of a cluster confirms its own every few seconds (`Consensus::confirm`). (Not as of
    /// now: a test's own `confirmed` of a newer copy, asked just before, would be refused.)
    #[cfg(any(test, feature = "test-util"))]
    pub fn renew(&self) {
        let ago = crate::clock::tokio_now().checked_sub(std::time::Duration::from_secs(1));
        let mut copy = self.copy.write();
        copy.1 = copy.1.map(|held| ago.map_or(held, |ago| held.max(ago)));
    }

    /// When the node asked the latest question its copy was confirmed as of; None if it has
    /// confirmed none since it started, and its copy is no state at all.
    pub fn asked(&self) -> Option<Instant> {
        self.copy.read().1
    }
}

/// A test's edition beside Core's, for the tests of what is generic over the edition (the control
/// plane's log, `consensus`): tenants by id, each with a class, and their keys' ids. It serves
/// every command, refuses the same way on every node, and is held to `MAX_STATE_BYTES` as an
/// edition is. Its snapshot names its tenants as an Enterprise state does, so a Core node
/// refuses it.
#[cfg(test)]
pub(crate) mod test_edition {
    use super::*;
    use std::collections::BTreeSet;

    const TENANT: usize = 320;

    #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) struct Tenanted {
        tenants: BTreeMap<String, Class>,
        #[serde(default)]
        deleted: BTreeSet<String>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        keys: BTreeSet<(String, String)>,
    }

    impl Tenanted {
        /// What a key opens: its tenant's streams, if the tenant holds it (whatever its digest).
        pub(crate) fn scope(&self, tenant: &str, key: &str, _: &[u8; 32], _: u64) -> Option<Scope> {
            let class = *self.tenants.get(tenant)?;
            let held = self.keys.contains(&(tenant.to_string(), key.to_string()));
            held.then(|| Scope {
                prefix: format!("{tenant}/"),
                read: true,
                write: true,
                class,
            })
        }
    }

    impl Tenancy for Tenanted {
        type Addon = leader0_node::addon::NoAddon;
        // (an edition knows its own commands, and the cluster what holds them)
        fn serves(c: &Command) -> bool {
            !matches!(c, Command::Under { .. })
        }
        fn apply(&mut self, c: &Command, base: usize) -> Result<(), &'static str> {
            let has = |t: &Self, id: &str| t.tenants.contains_key(id);
            match c {
                Command::CreateTenant { id } if has(self, id) || self.deleted.contains(id) => {
                    Err("the tenant exists")
                }
                Command::CreateTenant { .. } if base + self.bytes() + TENANT > MAX_STATE_BYTES => {
                    Err(FULL)
                }
                Command::CreateTenant { id } => {
                    self.tenants.insert(id.clone(), Class::default());
                    Ok(())
                }
                Command::DeleteTenant { id } if self.tenants.remove(id).is_some() => {
                    self.keys.retain(|(t, _)| t != id);
                    self.deleted.insert(id.clone());
                    Ok(())
                }
                Command::IssueKey { tenant, key, .. } if has(self, tenant) => {
                    match self.keys.insert((tenant.clone(), key.clone())) {
                        true => Ok(()),
                        false => Err("the key exists"),
                    }
                }
                Command::RevokeKey { tenant, key } => {
                    match self.keys.remove(&(tenant.clone(), key.clone())) {
                        true => Ok(()),
                        false => Err("no such key"),
                    }
                }
                Command::SetClass { tenant, class } if has(self, tenant) => {
                    self.tenants.insert(tenant.clone(), *class);
                    Ok(())
                }
                Command::Replace { .. } => Err("not a tenant's command"),
                _ => Err("no such tenant"),
            }
        }
        fn format(&self) -> u8 {
            7
        }
        /// (At their longest, as the Enterprise edition counts them: a tenant with its class, a
        /// deleted id, a key's ids.)
        fn bytes(&self) -> usize {
            TENANT * self.tenants.len() + 40 * self.deleted.len() + 80 * self.keys.len()
        }
        /// A tenant of a class this build has not (the design notes §4.3).
        fn unserved(&self) -> Option<String> {
            if self.tenants.values().any(|c| c.extents) {
                return Some("an extents class, and extents is not in this build".into());
            }
            None
        }
        fn pending(&self) -> &[Pending] {
            &[]
        }
        fn class(&self, stream: &str) -> Option<Class> {
            self.tenants.get(stream.split_once('/')?.0).copied()
        }
        fn tenants(&self) -> Vec<(String, usize)> {
            let keys = |id: &String| self.keys.iter().filter(|k| &k.0 == id).count();
            self.tenants
                .keys()
                .map(|id| (id.clone(), keys(id)))
                .collect()
        }
        fn deleted(&self) -> Vec<String> {
            self.deleted.iter().cloned().collect()
        }
        fn is_deleted(&self, tenant: &str) -> bool {
            self.deleted.contains(tenant)
        }
        fn archive_of(&self, _: &str) -> Option<&str> {
            None
        }
        fn archives(&self) -> Vec<(String, String)> {
            vec![]
        }
        /// As the Enterprise edition's: what the copy says of a key, within the lease, and a
        /// no only from a copy confirmed as of a question asked after `since`.
        fn said_at(
            plane: &PlaneOf<Self>,
            k: &Presented,
            at: Instant,
            since: Option<Instant>,
            _: u64,
        ) -> Option<Option<Scope>> {
            let (state, asked) = plane.copy();
            let asked = asked?;
            if at.saturating_duration_since(asked) >= LEASE {
                return None;
            }
            let (tenant, key) = k.ids();
            let said = state.scope(tenant, key, &k.digest, 0);
            (said.is_some() || since.is_none_or(|since| asked >= since)).then_some(said)
        }
        type Local = ();
        fn open(_: &crate::node::NodeConfig) -> anyhow::Result<()> {
            Ok(())
        }
        fn metrics(_: &(), _: &mut String) {}
        fn request(
            _: &std::sync::Arc<crate::node::NodeOf<Self>>,
            _: crate::proto::Control,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<crate::proto::ControlResp>> {
            Box::pin(async { anyhow::bail!("a test's edition takes no request") })
        }
        fn has_copy(_: &PlaneOf<Self>) -> bool {
            false
        }
        fn parts(_: &PlaneOf<Self>) -> Option<Vec<(String, Vec<u8>)>> {
            None
        }
        fn homes<'a>(
            _: &'a crate::archive::Archive,
            _: Option<&'a str>,
            _: bool,
        ) -> futures::future::BoxFuture<'a, anyhow::Result<crate::archive::Homes>> {
            Box::pin(async { Ok(Default::default()) })
        }
        fn deleted_in(
            _: &crate::archive::Archive,
        ) -> futures::future::BoxFuture<'_, anyhow::Result<BTreeSet<String>>> {
            Box::pin(async { Ok(Default::default()) })
        }
    }
}

#[cfg(test)]
mod props_core {
    use super::*;
    type Core = StateOf<NoTenants>;
    use super::test_edition::Tenanted;
    type Tenants = StateOf<Tenanted>;
    fn replace(from: u64, n: u32) -> Command {
        Command::Replace {
            from,
            nodes: (0..n)
                .map(|id| Member {
                    id,
                    domain: format!("d{id}"),
                    addr: format!("tcp://n{id}:7000"),
                    group: None,
                })
                .collect(),
            rules: Rules {
                zones: false,
                scheme: 1,
                target_copies: 3,
                copies: Default::default(),
                owned: Default::default(),
                groups: vec![],
                keys: Default::default(),
            },
            before: None,
        }
    }
    /// Why: whichever node leads builds a pending audit record's batch, and again after a
    /// restart (the Audit model, Same): it is the same bytes, and says the record, its place and
    /// its time under the tenant's audit stream.
    #[test]
    fn an_audit_record_s_batch_says_the_record_at_its_place() {
        let p = Pending {
            tenant: "acme".into(),
            seq: 7,
            at_ms: 1_700_000_000_123,
            record: r#"{"op":"create"}"#.into(),
        };
        let bytes = audit_batch(&p).unwrap();
        assert_eq!(bytes, audit_batch(&p.clone()).unwrap());
        let b = crate::proto::Batch::parse(bytes).unwrap();
        let log = &b.id.log;
        assert_eq!(
            (log.stream.as_str(), log.writer.as_str(), log.epoch),
            (audit_stream("acme").as_str(), AUDIT_WRITER, AUDIT_EPOCH)
        );
        let events = b.keyed().unwrap();
        let (seq, time, key, payload) = &events[0];
        assert_eq!((events.len(), *seq, *time), (1, 7, 1_700_000_000_123_000));
        assert_eq!((&key[..], &payload[..]), (&b""[..], p.record.as_bytes()));
    }

    /// `replace(from, n)`, made from the list `replace(from - 1, was)` gives.
    fn after(from: u64, n: u32, was: u32) -> Command {
        let mut c = replace(from, n);
        let (Command::Replace { before, .. }, Command::Replace { nodes, rules, .. }) =
            (&mut c, replace(from - 1, was))
        else {
            unreachable!()
        };
        *before = Some(Box::new(ListBefore {
            version: from,
            nodes,
            rules,
        }));
        c
    }

    /// Why (SkippedLists rule `log_says`): a node that was down for the list before learns of it
    /// from the log, or from a snapshot of the state, which one that would drop it refuses.
    #[test]
    fn the_list_given_last_says_which_one_it_was_made_from() {
        let mut s = Core::default();
        s.apply(&replace(0, 3)).unwrap();
        assert_eq!(s.list().unwrap().before, None);
        assert!(Core::decode_as(&s.encode(), 9).is_ok());
        s.apply(&after(1, 2, 3)).unwrap();
        let before = s.list().unwrap().before.clone().unwrap();
        assert_eq!((before.version, before.nodes.len()), (1, 3));
        let snap = s.encode();
        assert_eq!(Core::decode(&snap), Some(s.clone()));
        assert!(Core::decode_as(&snap, 10).is_err());
        s.apply(&suspend(&["a/"], Some(Level::Writes), 1)).unwrap();
        assert!(Core::decode_as(&s.encode(), 10).is_err());
        assert!(s.encode().len() <= s.bytes() + 64);
    }

    /// Why: the list before is held to a list's length too, and the two have their room from
    /// the first: in a full state a list with a node less, and the one before it, always fit.
    #[test]
    fn the_list_before_has_its_room() {
        let size = |c: &Command| {
            let mut s = Core::default();
            s.apply(c).map(|()| s.bytes() / LIST_BYTES)
        };
        assert_eq!(size(&replace(1, 33)), Ok(4));
        assert_eq!(size(&after(1, 32, 33)), Ok(4));
        assert_eq!(size(&after(1, 33, 32)), Ok(4));
        assert_eq!(size(&after(1, 32, 32)), Ok(2));
        for (more, takes) in [(0, Ok(2)), (1, Err("the list before it is too long"))] {
            let mut c = after(1, 3, 3);
            let Command::Replace {
                before: Some(b), ..
            } = &mut c
            else {
                unreachable!()
            };
            let len = serde_json::to_vec(&(&b.nodes, &b.rules)).unwrap().len();
            b.nodes[0].addr += &"a".repeat(LIST_BYTES - len + more);
            assert_eq!(size(&c), takes);
        }
    }

    /// Why: every node applies the log alone, so two that disagree on a command hold two states.
    /// A list of up to 32 nodes is taken and refused exactly as by a release before
    /// (`before`), whose nodes can be of such a cluster; only one of more, which they are never
    /// a node of, has more room, enough for the most nodes at the longest a node is planned for.
    #[test]
    fn a_list_has_room_by_its_nodes_and_one_of_32_what_a_release_before_gave_it() {
        let list = |n: u32, addr: usize| {
            let Command::Replace {
                from,
                mut nodes,
                rules,
                before,
            } = replace(1, n)
            else {
                unreachable!()
            };
            nodes.iter_mut().for_each(|m| m.addr = "a".repeat(addr));
            Command::Replace {
                from,
                nodes,
                rules,
                before,
            }
        };
        let took = |c: &Command| Core::default().apply(c);
        for n in [1, 3, 31, 32] {
            for addr in [10, 460, 470, 480, 490, 5_400, 16_500] {
                let c = list(n, addr);
                let Command::Replace { nodes, rules, .. } = &c else {
                    unreachable!()
                };
                let before = serde_json::to_vec(&(nodes, rules)).unwrap().len() <= 16_384;
                assert_eq!(took(&c).is_ok(), before, "{n} nodes of {addr}");
            }
        }
        for n in [33, 64, 65, MAX_NODES as u32] {
            assert_eq!(took(&list(n, 460)), Ok(()), "{n} nodes");
        }
        assert_eq!(took(&list(128, 520)), Err("a list too long"));
        let bounds = [0, 1, 32, 33, 64, 65, 96, 97, 128, 1000].map(list_bound);
        assert_eq!(
            bounds.map(|b| b / LIST_BYTES),
            [1, 1, 1, 2, 2, 3, 3, 4, 4, 4]
        );
    }

    /// Why: a snapshot is sent in one frame, so what a list may take of the state is counted as
    /// it is given, not found out as the snapshot fails to send. A list that needs more room
    /// than the one before it is refused when tenants have taken that; one that needs no more is
    /// always taken, or a full cluster could not replace a dead node. To the byte: the tenants
    /// and a list of 65 to 96 nodes are together the most a state is.
    #[test]
    fn a_list_grows_only_into_the_room_the_tenants_leave() {
        use super::test_edition::Tenanted;
        let mut s = StateOf::<Tenanted>::default();
        let tenant = |i: usize| Command::CreateTenant { id: i.to_string() };
        let room = MAX_STATE_BYTES - 6 * LIST_BYTES;
        // (a prefix takes what is no whole tenant's)
        let prefix = "p".repeat(64);
        let rest = 64 + 6 * prefix.len();
        s.apply(&suspend(&[&prefix], Some(Level::Writes), 1))
            .unwrap();
        for i in 0..(room - rest) / 320 {
            s.apply(&tenant(i)).unwrap();
        }
        assert_eq!(s.bytes(), room);
        let mut version = 0;
        let mut give = |s: &mut StateOf<Tenanted>, n: u32| {
            let r = s.apply(&replace(version, n));
            version += r.is_ok() as u64;
            r
        };
        assert_eq!(give(&mut s, 32), Ok(()));
        assert_eq!(s.bytes(), room + 2 * LIST_BYTES);
        // (a key of a tenant there is, which this edition does not count as it issues it)
        let key = |k: usize| Command::IssueKey {
            tenant: "0".into(),
            key: k.to_string(),
            digest: [0; 32],
            read: true,
            write: true,
            expires_ms: None,
        };
        // (nor into what the suspended prefixes take)
        let mut held = s.clone();
        held.apply(&suspend(&["a/"], Some(Level::Writes), 1))
            .unwrap();
        let full = held.bytes() + 4 * LIST_BYTES;
        assert!(full > MAX_STATE_BYTES && full < MAX_STATE_BYTES + LIST_BYTES);
        assert_eq!(held.apply(&replace(1, 96)), Err(FULL));
        assert_eq!(held.apply(&replace(1, 64)), Ok(()));
        // (six bytes for one of its name, and its number and level; past the most, no prefix more)
        assert_eq!(held.bytes(), room + 4 * LIST_BYTES + 6 * 2 + 64);
        assert_eq!(held.apply(&tenant(room)), Ok(()), "there is room yet");
        for i in (0..).take_while(|i| i * 80 <= 2 * LIST_BYTES) {
            held.apply(&key(i)).unwrap();
        }
        assert!(held.bytes() > MAX_STATE_BYTES);
        let more = held.apply(&suspend(&["b/"], Some(Level::Writes), 1));
        assert_eq!(more, Err("too many prefixes were suspended"));
        assert_eq!(held.apply(&suspend(&["a/"], None, 1)), Ok(()), "lifted");
        assert_eq!(give(&mut s, 97), Err(FULL), "a frame more than there is");
        assert_eq!(give(&mut s, 96), Ok(()));
        assert_eq!(s.bytes(), MAX_STATE_BYTES);
        assert_eq!(
            s.apply(&tenant(room)),
            Err(FULL),
            "the list's room is taken"
        );
        s.apply(&key(0)).unwrap();
        assert!(s.bytes() > MAX_STATE_BYTES);
        assert_eq!(give(&mut s, 65), Ok(()), "a node replaced in a full state");
        assert_eq!(give(&mut s, 3), Ok(()));
        assert_eq!(s.bytes(), room + 80 + 2 * LIST_BYTES);
        assert_eq!(give(&mut s, 96), Err(FULL));
    }

    /// Why: a list is held to its room to the byte, on every node alike.
    #[test]
    fn a_list_fills_its_room_and_no_more() {
        for (n, most) in [(1, LIST_BYTES), (32, LIST_BYTES), (33, 2 * LIST_BYTES)] {
            let of = |more: usize| {
                let mut c = replace(0, n);
                let Command::Replace { nodes, rules, .. } = &mut c else {
                    unreachable!()
                };
                let len = serde_json::to_vec(&(&*nodes, &*rules)).unwrap().len();
                nodes[0].addr += &"a".repeat(most - len + more);
                Core::default().apply(&c)
            };
            assert_eq!((of(0), of(1)), (Ok(()), Err("a list too long")), "{n}");
        }
    }

    /// Why: a Core node (`NodeOf<NoTenants>`, in any build) has no entitlement and no tenant.
    /// Told to read an entitlement file it refuses to start, rather than run without what the
    /// operator thinks it enforces; asked a tenant's request it says that needs the Enterprise
    /// edition; and its copy answers no tenant, key, class, audit record or destination, as an
    /// empty Enterprise state does (its archive's: `a_core_node_has_no_tenants_for_the_archive`).
    #[tokio::test]
    async fn a_core_node_holds_no_entitlement_and_answers_no_tenant() {
        use crate::node::NodeOf;
        use crate::proto::Control;
        let data = tempfile::tempdir().unwrap();
        let c = leader0_node::test_util::single(0, "a", data.path().into(), "t".into());
        let mut told = c.clone();
        told.entitlement = Some(crate::node::EntitlementConfig {
            path: "x".into(),
            reload_ms: 1,
        });
        let e = NodeOf::<NoTenants>::open(told).await.err().unwrap();
        assert!(e.to_string().contains("Enterprise"), "{e}");
        let node = NodeOf::<NoTenants>::open(c).await.unwrap();
        for c in [
            Control::Tenants,
            Control::Scope {
                token: "pk_a_b_c".into(),
            },
        ] {
            let e = NoTenants::request(&node, c).await.unwrap_err();
            assert!(
                e.to_string().contains("needs the Enterprise edition"),
                "{e}"
            );
        }
        let mut out = String::new();
        <NoTenants>::metrics(&node.tenancy, &mut out);
        assert_eq!(out, "");
        let state = node.plane.state();
        assert!(state.pending().is_empty() && state.tenants().is_empty());
        assert!(state.deleted().is_empty() && state.archives().is_empty());
        assert!(!state.is_deleted("acme") && state.archive_of("acme").is_none());
        assert_eq!(state.class("acme/s"), None);
        let key = Presented::of("acme", "k", [0; 32]).unwrap();
        assert_eq!(node.plane.said(&key, None, 0), Some(None));
    }
    proptest::proptest! {
        /// Why: a node of the release before reads a list and leaves out what it does not know:
        /// handed a snapshot whose list has placement groups, it would keep, and hand on, one
        /// that says scheme 3 and names no group, which no node can go by. The format says so,
        /// and it refuses the snapshot, with a prefix suspended (format 9) or none; a state with no
        /// groups is the format it always was.
        #[test]
        fn a_snapshot_whose_list_has_groups_is_of_a_format_the_release_before_refuses(
            weights in proptest::collection::vec(1u32..20, 0..4), from in 0u64..9, suspended: bool,
            made_from: bool,
        ) {
            let Command::Replace { mut nodes, mut rules, .. } = replace(from, 9) else { unreachable!() };
            rules.groups = (0..).zip(&weights).map(|(id, w)| crate::proto::Group { id, weight: *w }).collect();
            rules.scheme = rules.scheme_of();
            for n in &mut nodes {
                n.group = (!weights.is_empty()).then(|| n.id % weights.len() as u32);
            }
            let mut state = Core::default();
            let Command::Replace { before, .. } = after(from + 1, 9, 9) else { unreachable!() };
            let before = before.filter(|_| made_from);
            state.apply(&Command::Replace { from, nodes, rules, before }).unwrap();
            if suspended {
                state.apply(&suspend(&["a/"], Some(Level::Writes), 1)).unwrap();
            }
            let bytes = state.encode();
            let format = match (weights.is_empty(), suspended) {
                _ if made_from => 11,
                (false, _) => 10,
                (true, true) => 9,
                (true, false) => 7,
            };
            proptest::prop_assert_eq!(bytes[0], format);
            proptest::prop_assert_eq!(Core::load(&bytes), Ok(state));
            for newest in 7..=11 {
                let read = Core::decode_as(&bytes, newest);
                proptest::prop_assert_eq!(read.is_ok(), format <= newest);
            }
            // (nor does this one read a list of a scheme to come without what that adds)
            // (nor the list before of one)
            for of in ["/list/rules/scheme", "/list/before/scheme"] {
                let mut v: serde_json::Value = serde_json::from_slice(&bytes[1..]).unwrap();
                let Some(scheme) = v.pointer_mut(of) else {
                    proptest::prop_assert!(!made_from);
                    continue;
                };
                *scheme = 9.into();
                let later = [&bytes[..1], &serde_json::to_vec(&v).unwrap()].concat();
                let e = Core::load(&later).unwrap_err();
                proptest::prop_assert!(e.contains("placement scheme 9"), "{e}");
            }
        }
    }

    /// Why: a later edition's field (a grant, a role) that Core read without would leave it
    /// running on a state that lacks it: refused, as a tenant is.
    #[test]
    fn a_core_node_refuses_a_field_it_does_not_know() {
        let snap = |format: u8, json: &str| [&[format][..], json.as_bytes()].concat();
        let e = Core::load(&snap(2, r#"{"tenants":{},"deleted":[],"roles":{}}"#)).unwrap_err();
        assert_eq!(
            e,
            "a state that holds roles: its control plane needs the Enterprise edition"
        );
        assert_eq!(
            Core::load(&snap(3, r#"{"tenants":{},"deleted":[],"pending":[]}"#)),
            Ok(Core::default())
        );
        // (read, it is a state: a node handed it stops its plane rather than refuse it to
        // its sender as damage)
        let read = Core::read(&snap(2, r#"{"tenants":{"acme":{}},"deleted":[]}"#)).unwrap();
        assert!(read.unserved().unwrap().contains("holds tenants"));
        // (nor is what is no state's fields taken for one)
        let e = serde_json::from_str::<NoTenants>("[]")
            .unwrap_err()
            .to_string();
        assert!(e.contains("expected a state"), "{e}");
        // (the cluster's own command is the state's, never an edition's to apply)
        let replace = replace(0, 1);
        assert_eq!(
            <NoTenants>::default().apply(&replace, 0),
            Err(NEEDS_ENTERPRISE)
        );
    }

    fn suspend(prefixes: &[&str], level: Option<Level>, token: u64) -> Command {
        Command::Suspend {
            prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
            level,
            token,
            take: false,
        }
    }

    proptest::proptest! {
        /// Why: whoever copies a prefix's streams while its writes are suspended loses what is
        /// written if a command of a run that died lifts it late. Each prefix goes by the
        /// highest token it has seen, and by how far that run got (writes, reads, lifted) and
        /// never back; one that a run takes over is suspended if it was, and its earlier run changes
        /// it no more; a command is taken whole or not at all; and a snapshot holds it all, in a
        /// format that a node which would drop it refuses.
        #[test]
        fn a_prefix_goes_by_the_latest_run_s_last_command(
            cs in proptest::collection::vec((1u8..8, 0u8..3, 0u64..4, proptest::bool::weighted(0.3)), 0..20),
        ) {
            let names = ["a/", "a/b/", "\"\u{1}/"];
            let (mut state, mut want) = (Core::default(), BTreeMap::new());
            for (which, level, token, take) in cs {
                let of = (0..3).filter(|i| which & (1 << i) != 0).map(|i| names[i]);
                let of: Vec<&str> = of.collect();
                let level = [None, Some(Level::Writes), Some(Level::Reads)][level as usize];
                let step = |l: Option<Level>| [Some(Level::Writes), Some(Level::Reads), None]
                    .iter().position(|x| *x == l);
                let to = |p: &&str, want: &BTreeMap<&str, (u64, Option<Level>)>| match take {
                    true => want.get(p).and_then(|w| w.1).and(level),
                    false => level,
                };
                let taken = of.iter().all(|p| want.get(p).is_none_or(|w: &(u64, _)| {
                    (w.0, step(w.1)) <= (token, step(to(p, &want)))
                }));
                let mut c = suspend(&of, level, token);
                if let Command::Suspend { take: t, .. } = &mut c {
                    *t = take;
                }
                proptest::prop_assert_eq!(state.apply(&c).is_ok(), taken);
                if taken {
                    let of: Vec<_> = of.iter().map(|p| (*p, (token, to(p, &want)))).collect();
                    want.extend(of);
                }
                for p in names {
                    let is = state.suspension(p).map(|s| (s.token, s.level));
                    proptest::prop_assert_eq!(is, want.get(p).copied());
                }
                let at = |p| want.get(p).and_then(|w: &(u64, Option<Level>)| w.1);
                proptest::prop_assert_eq!(state.suspended("a/x").and_then(|s| s.level), at("a/"));
                proptest::prop_assert_eq!(state.suspended("a/b/x").and_then(|s| s.level), at("a/").max(at("a/b/")));
                // (by the run whose suspension holds it, or by none where two runs' do)
                let of = |p| want.get(p).filter(|w: &&(u64, Option<Level>)| w.1.is_some()).map(|w| w.0);
                let run = match (of("a/"), of("a/b/")) {
                    (Some(x), Some(y)) if x != y => Some(0),
                    (x, y) => x.or(y),
                };
                proptest::prop_assert_eq!(state.suspended("a/b/x").map(|s| s.token), run);
                proptest::prop_assert_eq!(state.suspended("a"), None);
                let snap = state.encode();
                proptest::prop_assert!(snap.len() <= state.bytes() + 64);
                proptest::prop_assert_eq!(&Core::decode(&snap).unwrap(), &state);
                proptest::prop_assert!(want.is_empty() || Core::decode_as(&snap, 8).is_err());
            }
        }
    }

    proptest::proptest! {
        /// Why (the Frozen model's `Still` and `Own`, on the state): who suspends a tenant's
        /// streams to take it elsewhere reads its keys and class once. One changed after that is
        /// lost there, and one that a dead run sends late changes a tenant that is in use. The
        /// edition's part changes as one that is asked only what the rules let through.
        #[test]
        fn a_suspended_tenant_changes_by_its_run_s_commands_alone(
            steps in proptest::collection::vec((0u8..9, 0usize..3, 1u64..4, 0u8..3), 1..40),
        ) {
            let tenants = ["a", "ab", "b"];
            let (mut state, mut want) = (Tenants::default(), Tenanted::default());
            for (what, i, token, key) in steps {
                let tenant = tenants[i].to_string();
                let key = format!("k{key}");
                let about = match what {
                    0..=2 => {
                        // ("a" holds the tenant "ab" too)
                        let prefix = ["a/", "a", "b/"][i];
                        let level = [None, Some(Level::Writes), Some(Level::Reads)][what as usize];
                        let _ = state.apply(&suspend(&[prefix], level, token));
                        proptest::prop_assert_eq!(&state.ext, &want);
                        continue;
                    }
                    3 => Command::CreateTenant { id: tenant.clone() },
                    4 | 5 => {
                        let (digest, read, write) = ([0; 32], true, true);
                        let expires_ms = None;
                        Command::IssueKey {
                            tenant: tenant.clone(), key, digest, read, write, expires_ms,
                        }
                    }
                    6 => Command::RevokeKey { tenant: tenant.clone(), key },
                    7 => Command::DeleteTenant { id: tenant.clone() },
                    _ => replace(0, 1),
                };
                let on: Vec<u64> = ["a/", "a", "b/"]
                    .iter()
                    .filter(|p| format!("{tenant}/").starts_with(**p))
                    .filter_map(|p| state.suspension(p).filter(|s| s.level.is_some()))
                    .map(|s| s.token)
                    .collect();
                let ours = !on.is_empty() && on.iter().all(|t| *t == token) && what != 8;
                let command = Box::new(about.clone());
                let under = Command::Under { token, command };
                proptest::prop_assert_eq!(under.tenant(), None, "it is recorded nowhere");
                let said = state.apply(&under);
                if ours {
                    proptest::prop_assert_eq!(said, want.apply(&about, 0));
                } else {
                    proptest::prop_assert_eq!(said, Err(NOT_UNDER));
                }
                proptest::prop_assert_eq!(&state.ext, &want);
                if what != 8 {
                    let command = Box::new(about.clone());
                    let logged = Command::Logged { at_ms: 1, command };
                    let (said, recorded) = (state.apply(&about), state.apply(&logged));
                    if on.is_empty() {
                        proptest::prop_assert_eq!(said, want.apply(&about, 0));
                        proptest::prop_assert_ne!(recorded, Err(FROZEN));
                    } else {
                        proptest::prop_assert_eq!((said, recorded), (Err(FROZEN), Err(FROZEN)));
                    }
                    proptest::prop_assert_eq!(&state.ext, &want);
                }
                // (a record that is stored is drained whatever is suspended)
                let drained = Command::Drained { tenant: tenant.clone(), seq: 0 };
                proptest::prop_assert_ne!(state.apply(&drained), Err(FROZEN));
                // (and one about two tenants goes if it may for both: the deleted ids' part)
                let commands = [tenant, "c".to_string()].map(|id| Command::CreateTenant { id });
                let both = Command::Restore { commands: commands.to_vec() };
                proptest::prop_assert_eq!(state.apply(&both) == Err(FROZEN), !on.is_empty());
                let command = Box::new(both);
                let said = state.apply(&Command::Under { token, command });
                proptest::prop_assert_eq!(said, Err(NOT_UNDER));
            }
        }
    }

    /// Why: a client that could send the audit log's own commands would write a tenant's history, or
    /// drop a record of it that waits; a run's command is no way around that. And a Core node stops at a
    /// tenant's command under a run as at the command itself.
    #[test]
    fn a_run_s_command_is_let_through_and_served_as_what_it_holds() {
        let id = || "a".to_string();
        let under = |c| Command::Under {
            token: 1,
            command: Box::new(c),
        };
        let drained = || Command::Drained {
            tenant: id(),
            seq: 0,
        };
        let create = || Command::CreateTenant { id: id() };
        let logged = Command::Logged {
            at_ms: 1,
            command: Box::new(create()),
        };
        assert!(under(create()).from_clients() && !under(drained()).from_clients());
        let audited = Command::Audited {
            tenant: id(),
            seq: 7,
        };
        assert_eq!(audited.tenant(), Some("a"));
        assert!(under(audited).from_clients());
        assert!(!drained().from_clients() && !logged.from_clients());
        assert!(!under(logged).from_clients());
        assert!(
            !under(Command::StreamDeleted {
                stream: "a/s".into()
            })
            .from_clients()
        );
        assert!(!Core::serves(&under(create())) && Tenants::serves(&under(create())));
        assert!(Core::serves(&suspend(&["a/"], None, 1)) && Core::serves(&replace(0, 1)));
        assert!(!Core::serves(&create()));
    }

    /// Why: a state is one message to a node far behind, and the nodes' own streams hold every
    /// reader's positions: a prefix that named them would stop every client of the cluster.
    #[test]
    fn a_prefix_that_is_none_or_one_too_many_is_refused() {
        let mut state = Core::default();
        let long = "x".repeat(PREFIX_BYTES + 1);
        for bad in [
            &[][..],
            &[""],
            &["_"],
            &["__positions"],
            &["a/", ""],
            &[&long],
        ] {
            assert!(state.apply(&suspend(bad, None, 1)).is_err(), "{bad:?}");
        }
        assert_eq!(state, Core::of(NoTenants::default()));
        // (and an edition's part alone is a state with that part and no prefix)
        let mut ext = super::test_edition::Tenanted::default();
        ext.apply(&Command::CreateTenant { id: "a".into() }, 0)
            .unwrap();
        let alone = StateOf::of(ext.clone());
        assert_eq!((&alone.ext, alone.suspended.len()), (&ext, 0));
        let many: Vec<String> = (0..PREFIXES).map(|i| format!("t{i}/")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        state
            .apply(&suspend(&many, Some(Level::Writes), 1))
            .unwrap();
        let full = state.clone();
        assert!(state.apply(&suspend(&["one/"], None, 1)).is_err());
        assert_eq!(state, full);
        // (one it has is lifted all the same)
        state.apply(&suspend(&["t0/"], None, 1)).unwrap();
        assert_eq!(state.suspended("t0/x"), None);
        assert_eq!(state.suspended_prefixes().count(), PREFIXES - 1);
    }
}
