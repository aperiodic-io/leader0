//! Classic dynamic consumer groups on one listener (from darkfiber#954, almostintuitive).
//! Clients give opaque subscriptions and the leader assigns. Membership is volatile: after a
//! restart every old member rejoins with a fresh random member id. Committed positions are
//! durable apart from it (`Tenant::commit`).
//!
//! The rules are the `KafkaGroup` model's (crates/models/src/kafka.rs, `Coordinator`):
//! `fence` (a commit or heartbeat of a generation not the current one is refused:
//! CurrentGeneration), `expire` (a member whose session ran out is no longer one: LiveMember)
//! and `immutable` (a generation's assignment, once installed, is never replaced:
//! StableAssignment). `Group` is the state machine, with the time given; `Tenant::membership`
//! waits on it. `model_group` checks it against the model's invariants.
use crate::codec::*;
use crate::tenant::Tenant;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Groups a tenant has at once, members a group has, and the bytes of a group's subscriptions
/// (and of a sync's assignments).
pub const MAX_GROUPS: usize = 256;
pub const MAX_MEMBERS: usize = 128;
pub const MAX_GROUP_BYTES: usize = 128 << 10;
/// Protocols a member may name.
pub const MAX_PROTOCOLS: usize = 16;

#[derive(Default)]
pub struct Group {
    generation: i32,
    members: BTreeMap<String, Member>,
    /// The round's protocol, once every member joined: None while it rebalances.
    protocol: Option<String>,
    /// Told on each change that a waiting JoinGroup or SyncGroup reads again.
    pub(crate) changed: Arc<Notify>,
}

struct Member {
    until: Instant,
    timeout: Duration,
    protocols: Vec<(String, Bytes)>,
    joined: bool,
    assignment: Option<Bytes>,
}

/// What a JoinGroup or a SyncGroup comes to, so far: done, refused, or waiting for the others
/// until the first member's session ends (or a change).
#[derive(Debug, PartialEq, Eq)]
pub enum Step<T> {
    Done(T),
    Refused(i16),
    Wait(Instant),
}

/// A done round, as JoinGroup answers a member: (generation, protocol, leader, and to the
/// leader alone every member's subscription in that protocol).
pub type Round<'a> = (i32, &'a str, &'a str, Vec<(&'a str, &'a Bytes)>);

/// The bytes a member's protocols take of the group's.
fn bytes(ps: &[(String, Bytes)]) -> usize {
    ps.iter().map(|(name, data)| name.len() + data.len()).sum()
}

impl Group {
    pub fn generation(&self) -> i32 {
        self.generation
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// A new round: every member joins again, and no assignment holds.
    fn rebalance(&mut self) {
        if self.protocol.take().is_some() {
            for m in self.members.values_mut() {
                m.joined = false;
                m.assignment = None;
            }
        }
        self.changed.notify_waiters();
    }

    /// Members whose session ran out by `now` leave (model rule `expire`).
    pub fn expire(&mut self, now: Instant) {
        let before = self.members.len();
        self.members.retain(|_, m| m.until > now);
        if self.members.len() != before {
            self.rebalance();
        }
    }

    /// Whether member `id` at `generation` is the group's now (model rules `fence` and
    /// `expire`), and, `stable`, holds its round's assignment. 0, or the code it is refused.
    pub fn check(&self, id: &str, generation: i32, stable: bool) -> i16 {
        match self.members.get(id) {
            None => UNKNOWN_MEMBER_ID,
            Some(_) if generation != self.generation => ILLEGAL_GENERATION,
            Some(m) if self.protocol.is_none() || (stable && m.assignment.is_none()) => {
                REBALANCE_IN_PROGRESS
            }
            _ => 0,
        }
    }

    /// Whether an OffsetCommit of member `id` at `generation` is taken: a member's of the
    /// current, stable round, or a standalone consumer's (no member, generation -1) while the
    /// group has no members. The caller holds the group across the commit's append, so that no
    /// new generation overtakes the check.
    pub fn commit_code(&mut self, id: &str, generation: i32, now: Instant) -> i16 {
        self.expire(now);
        match (id.is_empty() && generation == -1, self.members.is_empty()) {
            (true, true) => 0,
            (true, false) => ILLEGAL_GENERATION,
            (false, _) => self.check(id, generation, true),
        }
    }

    /// Ends the round once every member joined and they share a protocol: the first protocol of
    /// the first member that all of them name, at the next generation.
    fn complete(&mut self) {
        let waiting = self.protocol.is_some() || self.members.values().any(|m| !m.joined);
        let first = match self.members.values().next() {
            Some(first) if !waiting => first,
            _ => return,
        };
        let common = first.protocols.iter().find(|(name, _)| {
            (self.members.values()).all(|m| m.protocols.iter().any(|(n, _)| n == name))
        });
        if let Some((name, _)) = common {
            self.protocol = Some(name.clone());
            self.generation = self.generation.checked_add(1).unwrap_or(1);
            self.changed.notify_waiters();
        }
    }

    /// Whether member `id` (empty: a new one) may join with `protocols` of `kind`, a session of
    /// `session_ms`: 0, or the code it is refused.
    pub fn join_code(
        &self,
        id: &str,
        session_ms: i32,
        kind: &str,
        protocols: &[(String, Bytes)],
    ) -> i16 {
        let others = (self.members.iter()).filter(|(k, _)| *k != id);
        let used = others.map(|(_, m)| bytes(&m.protocols)).sum::<usize>();
        let shared = |n: &String| {
            (self.members.iter())
                .all(|(other, m)| other == id || m.protocols.iter().any(|(p, _)| p == n))
        };
        if !(1000..=300_000).contains(&session_ms) {
            INVALID_SESSION_TIMEOUT
        } else if !id.is_empty() && !self.members.contains_key(id) {
            UNKNOWN_MEMBER_ID
        } else if (id.is_empty() && self.members.len() >= MAX_MEMBERS)
            || used + bytes(protocols) > MAX_GROUP_BYTES
        {
            POLICY_VIOLATION
        } else if kind != "consumer" || !protocols.iter().any(|(n, _)| !n.is_empty() && shared(n)) {
            INCONSISTENT_GROUP_PROTOCOL
        } else {
            0
        }
    }

    /// Member `id` (empty: a new one, given a random id) joins: a new round. Its id.
    pub fn join(
        &mut self,
        id: &str,
        protocols: Vec<(String, Bytes)>,
        timeout: Duration,
        now: Instant,
    ) -> String {
        let id = match id.is_empty() {
            true => format!("{:032x}", rand::random::<u128>()),
            false => id.to_string(),
        };
        self.rebalance();
        let m = Member {
            until: now + timeout,
            timeout,
            protocols,
            joined: true,
            assignment: None,
        };
        self.members.insert(id.clone(), m);
        id
    }

    /// The first session to end (`now` with none): a waiting member reads again then at the
    /// latest.
    fn first_end(&self, now: Instant) -> Instant {
        self.members.values().map(|m| m.until).min().unwrap_or(now)
    }

    /// Where member `id`'s join stands: refused (it expired meanwhile), waiting for the others,
    /// or done with the round's generation.
    pub fn joined(&mut self, id: &str, now: Instant) -> Step<i32> {
        self.expire(now);
        if !self.members.contains_key(id) {
            return Step::Refused(UNKNOWN_MEMBER_ID);
        }
        self.complete();
        match self.protocol {
            Some(_) => Step::Done(self.generation),
            None => Step::Wait(self.first_end(now)),
        }
    }

    /// A done round, as JoinGroup answers member `id`: (generation, protocol, leader, and to
    /// the leader alone every member's subscription in that protocol).
    pub fn round(&self, id: &str) -> Result<Round<'_>> {
        let protocol = self.protocol.as_deref().context("no common protocol")?;
        let leader = self.members.keys().next().context("no group leader")?;
        let mut subs = vec![];
        if leader == id {
            for (member, m) in &self.members {
                let (_, data) = (m.protocols.iter().find(|(p, _)| p == protocol))
                    .context("missing protocol")?;
                subs.push((member.as_str(), data));
            }
        }
        Ok((self.generation, protocol, leader, subs))
    }

    /// Member `id` leaves: a new round. 0, or UNKNOWN_MEMBER_ID.
    pub fn leave(&mut self, id: &str) -> i16 {
        match self.members.remove(id) {
            Some(_) => {
                self.rebalance();
                0
            }
            None => UNKNOWN_MEMBER_ID,
        }
    }

    /// Member `id`'s heartbeat at `generation`: its session goes on if it is the group's, in a
    /// stable round. 0, or the code it is refused.
    pub fn heartbeat(&mut self, id: &str, generation: i32, now: Instant) -> i16 {
        self.expire(now);
        let code = self.check(id, generation, true);
        if let (0, Some(m)) = (code, self.members.get_mut(id)) {
            m.until = now + m.timeout;
        }
        code
    }

    /// Member `id`'s SyncGroup at `generation`, with `assignments` if it is the leader: the
    /// leader's install the round's assignment, which a retry may give again but never change
    /// (model rule `immutable`); then each member gets its own once it is installed.
    pub fn sync(
        &mut self,
        id: &str,
        generation: i32,
        assignments: &mut BTreeMap<String, Bytes>,
        now: Instant,
    ) -> Step<Bytes> {
        self.expire(now);
        let code = self.check(id, generation, false);
        if code != 0 {
            return Step::Refused(code);
        }
        if !assignments.is_empty() {
            let leader = self.members.keys().next().is_some_and(|l| l == id);
            let replaced = self.members.iter().any(|(k, m)| {
                (m.assignment.as_ref()).is_some_and(|a| Some(a) != assignments.get(k))
            });
            if !leader || !assignments.keys().eq(self.members.keys()) || replaced {
                return Step::Refused(INVALID_REQUEST);
            }
            for (k, m) in &mut self.members {
                m.assignment = assignments.remove(k);
            }
            self.changed.notify_waiters();
        }
        let first = self.first_end(now);
        match self.members.get_mut(id) {
            Some(Member {
                assignment: Some(data),
                until,
                timeout,
                ..
            }) => {
                *until = now + *timeout;
                Step::Done(data.clone())
            }
            _ => Step::Wait(first),
        }
    }
}

impl Tenant {
    /// The group `key`, held: made if the tenant has fewer than `MAX_GROUPS`, else once an
    /// idle, empty one is put out.
    pub(crate) async fn group(&self, key: &str) -> Result<tokio::sync::OwnedMutexGuard<Group>> {
        ensure!(!key.is_empty() && key.len() <= 255, "invalid group name");
        let g = {
            let mut groups = self.groups.lock();
            if groups.len() >= MAX_GROUPS && !groups.contains_key(key) {
                let now = crate::clock::now();
                groups.retain(|_, group| {
                    // (a waiter may hold the Arc without the lock yet)
                    if Arc::strong_count(group) == 1
                        && let Ok(mut g) = group.try_lock()
                    {
                        g.expire(now);
                        return !g.is_empty();
                    }
                    true
                });
                ensure!(groups.len() < MAX_GROUPS, "too many active groups");
            }
            groups.entry(key.to_owned()).or_default().clone()
        };
        Ok(g.lock_owned().await)
    }

    /// JoinGroup (v0 to v3), SyncGroup, Heartbeat and LeaveGroup (v0 to v2).
    pub(crate) async fn membership(
        &self,
        key: i16,
        v: i16,
        r: &mut Rd<'_>,
        w: &mut Wr,
        allowed: bool,
    ) -> Result<()> {
        let name = r.string()?;
        let mut g = self.group(&name).await?;
        if v >= if key == JOIN_GROUP { 2 } else { 1 } {
            w.i32(0); // throttle_time_ms
        }
        let now = crate::clock::now();
        let code = match key {
            JOIN_GROUP => {
                let session = r.i32()?;
                if v >= 1 {
                    let _rebalance_timeout_ms = r.i32()?;
                }
                let id = r.string()?;
                let kind = r.string()?;
                let count = r.array(6)?;
                ensure!(
                    count <= MAX_PROTOCOLS && r.buf.len() <= MAX_GROUP_BYTES,
                    "oversized subscription"
                );
                let mut protocols = vec![];
                for _ in 0..count {
                    let protocol = r.string()?;
                    protocols.push((protocol, Bytes::copy_from_slice(r.bytes()?)));
                }
                ensure!(r.buf.is_empty(), "trailing JoinGroup bytes");
                g.expire(now);
                let code = match allowed {
                    true => g.join_code(&id, session, &kind, &protocols),
                    false => GROUP_AUTHORIZATION_FAILED,
                };
                let mut answer = Step::Refused(code);
                let mut id = id;
                if code == 0 {
                    let timeout = Duration::from_millis(session as u64);
                    id = g.join(&id, protocols, timeout, now);
                    loop {
                        answer = g.joined(&id, crate::clock::now());
                        let Step::Wait(until) = answer else { break };
                        let changed = g.changed.clone().notified_owned();
                        drop(g);
                        let _ = tokio::time::timeout_at(until, changed).await;
                        g = self.group(&name).await?;
                    }
                }
                if let Step::Refused(code) = answer {
                    w.err(code);
                    w.i32(-1);
                    w.string("");
                    w.string("");
                    w.string("");
                    w.array(0);
                    return Ok(());
                }
                let (generation, protocol, leader, subs) = g.round(&id)?;
                w.err(0);
                w.i32(generation);
                w.string(protocol);
                w.string(leader);
                w.string(&id);
                w.array(subs.len());
                for (member, data) in subs {
                    w.string(member);
                    w.nbytes(Some(data));
                }
                return Ok(());
            }
            LEAVE_GROUP => {
                let id = r.string()?;
                ensure!(r.buf.is_empty(), "trailing LeaveGroup bytes");
                g.expire(now);
                match allowed {
                    true => g.leave(&id),
                    false => GROUP_AUTHORIZATION_FAILED,
                }
            }
            HEARTBEAT => {
                let generation = r.i32()?;
                let id = r.string()?;
                ensure!(r.buf.is_empty(), "trailing Heartbeat bytes");
                match allowed {
                    true => g.heartbeat(&id, generation, now),
                    false => GROUP_AUTHORIZATION_FAILED,
                }
            }
            _ => {
                let generation = r.i32()?;
                let id = r.string()?;
                let mut assignments = BTreeMap::new();
                let count = r.array(6)?;
                ensure!(
                    count <= MAX_MEMBERS && r.buf.len() <= MAX_GROUP_BYTES,
                    "oversized assignment"
                );
                for _ in 0..count {
                    let member = r.string()?;
                    let data = Bytes::copy_from_slice(r.bytes()?);
                    ensure!(
                        assignments.insert(member, data).is_none(),
                        "duplicate assignment"
                    );
                }
                ensure!(r.buf.is_empty(), "trailing SyncGroup bytes");
                if !allowed {
                    w.err(GROUP_AUTHORIZATION_FAILED);
                    w.nbytes(Some(&[]));
                    return Ok(());
                }
                loop {
                    match g.sync(&id, generation, &mut assignments, crate::clock::now()) {
                        Step::Done(data) => {
                            w.err(0);
                            w.nbytes(Some(&data));
                            return Ok(());
                        }
                        Step::Refused(code) => {
                            w.err(code);
                            w.nbytes(Some(&[]));
                            return Ok(());
                        }
                        Step::Wait(until) => {
                            let changed = g.changed.clone().notified_owned();
                            drop(g);
                            let _ = tokio::time::timeout_at(until, changed).await;
                            g = self.group(&name).await?;
                        }
                    }
                }
            }
        };
        w.err(code);
        Ok(())
    }
}

#[cfg(test)]
mod model_group {
    //! `Group` against the `KafkaGroup` model (crates/models/src/kafka.rs, `Coordinator` with
    //! every rule on): members join, sync, heartbeat, commit and leave at any generation, the
    //! leader installs one of two assignments, and time passes past sessions, in any order. The
    //! reference keeps what the model keeps (the live members, the generation, the installed
    //! assignment) and the model's invariants are checked after every step.
    use super::*;
    use proptest::prelude::*;

    const SESSION: Duration = Duration::from_millis(1000);

    #[derive(Clone, Debug)]
    enum Op {
        Join(usize),
        Sync(usize, bool, u8),
        Heartbeat(usize, bool),
        Commit(usize, bool),
        Leave(usize),
        Pass(u64),
    }

    fn op() -> impl Strategy<Value = Op> {
        let m = 0usize..3;
        prop_oneof![
            3 => m.clone().prop_map(Op::Join),
            3 => (m.clone(), any::<bool>(), 0u8..3).prop_map(|(m, c, a)| Op::Sync(m, c, a)),
            2 => (m.clone(), any::<bool>()).prop_map(|(m, c)| Op::Heartbeat(m, c)),
            2 => (m.clone(), any::<bool>()).prop_map(|(m, c)| Op::Commit(m, c)),
            1 => m.prop_map(Op::Leave),
            1 => (0u64..1500).prop_map(Op::Pass),
        ]
    }

    /// The reference: what the model's `Members` holds.
    #[derive(Default)]
    struct Reference {
        /// Each member the group took, by slot: its id and when its session ends.
        live: BTreeMap<usize, (String, Instant)>,
        generation: i32,
        /// The installed assignment of `generation`, by member id.
        installed: Option<BTreeMap<String, Bytes>>,
    }

    impl Reference {
        fn expire(&mut self, now: Instant) {
            let before = self.live.len();
            self.live.retain(|_, (_, until)| *until > now);
            if self.live.len() != before {
                self.installed = None;
            }
        }
    }

    proptest! {
        /// Why: a group that took a stale or an expired member's commit would let a consumer
        /// that lost its partitions overwrite the position of the one that has them now
        /// (CurrentGeneration, LiveMember); a sync that changed an installed assignment would
        /// give two members one partition (StableAssignment).
        #[test]
        fn the_group_keeps_the_models_invariants(ops in proptest::collection::vec(op(), 1..60)) {
            let mut g = Group::default();
            let mut r = Reference::default();
            let mut now = crate::clock::now();
            let protocols = || vec![("range".to_string(), Bytes::from_static(b"sub"))];
            for op in ops {
                r.expire(now);
                let id_of = |r: &Reference, m: usize| r.live.get(&m).map_or_else(|| format!("gone-{m}"), |(id, _)| id.clone());
                let gen_of = |r: &Reference, current: bool| if current { r.generation } else { r.generation - 1 };
                match op {
                    Op::Join(m) => {
                        let id = r.live.get(&m).map_or(String::new(), |(id, _)| id.clone());
                        g.expire(now);
                        prop_assert_eq!(g.join_code(&id, 1000, "consumer", &protocols()), 0);
                        let id = g.join(&id, protocols(), SESSION, now);
                        r.live.insert(m, (id.clone(), now + SESSION));
                        r.installed = None;
                        if let Step::Done(generation) = g.joined(&id, now) {
                            // every live member joined: a new generation
                            prop_assert!(generation > r.generation);
                            r.generation = generation;
                        }
                    }
                    Op::Sync(m, current, which) => {
                        let id = id_of(&r, m);
                        let leader = r.live.values().map(|(id, _)| id.clone()).min();
                        let mut assign: BTreeMap<String, Bytes> = match (Some(&id) == leader.as_ref(), which) {
                            (true, 1 | 2) => r.live.values().map(|(id, _)| (id.clone(), Bytes::from(vec![which]))).collect(),
                            _ => BTreeMap::new(),
                        };
                        let gave = assign.clone();
                        match g.sync(&id, gen_of(&r, current), &mut assign, now) {
                            Step::Done(data) => {
                                prop_assert!(current && r.live.values().any(|(i, _)| *i == id), "LiveMember, CurrentGeneration");
                                match &r.installed {
                                    // StableAssignment: the installed one, never another
                                    Some(inst) => prop_assert_eq!(Some(&data), inst.get(&id)),
                                    None => {
                                        prop_assert!(!gave.is_empty());
                                        prop_assert_eq!(Some(&data), gave.get(&id));
                                        r.installed = Some(gave);
                                    }
                                }
                                r.live.get_mut(&m).unwrap().1 = now + SESSION;
                            }
                            Step::Refused(code) => {
                                if let (Some(inst), false) = (&r.installed, gave.is_empty())
                                    && *inst != gave
                                    && current
                                {
                                    prop_assert_eq!(code, INVALID_REQUEST, "StableAssignment");
                                }
                                if !current { prop_assert!(code == ILLEGAL_GENERATION || code == UNKNOWN_MEMBER_ID); }
                            }
                            Step::Wait(_) => prop_assert!(r.installed.is_none() && gave.is_empty()),
                        }
                    }
                    Op::Heartbeat(m, current) => {
                        let id = id_of(&r, m);
                        let code = g.heartbeat(&id, gen_of(&r, current), now);
                        if code == 0 {
                            prop_assert!(current && r.installed.is_some(), "CurrentGeneration");
                            r.live.get_mut(&m).unwrap().1 = now + SESSION;
                        }
                        if !r.live.contains_key(&m) { prop_assert_eq!(code, UNKNOWN_MEMBER_ID, "LiveMember"); }
                    }
                    Op::Commit(m, current) => {
                        let id = id_of(&r, m);
                        let code = g.commit_code(&id, gen_of(&r, current), now);
                        if code == 0 {
                            prop_assert!(current && r.live.contains_key(&m), "CurrentGeneration, LiveMember");
                            prop_assert!(r.installed.as_ref().is_some_and(|i| i.contains_key(&id)));
                        } else if !r.live.contains_key(&m) {
                            prop_assert_eq!(code, UNKNOWN_MEMBER_ID, "LiveMember");
                        } else if !current {
                            prop_assert_eq!(code, ILLEGAL_GENERATION, "CurrentGeneration");
                        }
                        // a standalone commit is taken only by an empty group
                        let alone = g.commit_code("", -1, now);
                        prop_assert_eq!(alone == 0, r.live.is_empty());
                    }
                    Op::Leave(m) => {
                        let id = id_of(&r, m);
                        g.expire(now);
                        let code = g.leave(&id);
                        prop_assert_eq!(code == 0, r.live.remove(&m).is_some());
                        if code == 0 { r.installed = None; }
                    }
                    Op::Pass(ms) => now += Duration::from_millis(ms),
                }
                prop_assert!(g.generation() >= r.generation);
            }
        }
    }

    /// Why: JoinGroup is refused before it changes the group when its session is out of range,
    /// it names a member the group does not have, the group is full or over its bytes, or it
    /// shares no protocol; a done round answers the leader every subscription and the others none.
    #[test]
    fn joins_are_refused_before_they_change_the_group() {
        let now = crate::clock::now();
        let p = |n: &str| vec![(n.to_string(), Bytes::from_static(b"s"))];
        let mut g = Group::default();
        assert_eq!(
            g.join_code("", 999, "consumer", &p("range")),
            INVALID_SESSION_TIMEOUT
        );
        assert_eq!(
            g.join_code("", 300_001, "consumer", &p("range")),
            INVALID_SESSION_TIMEOUT
        );
        assert_eq!(
            g.join_code("ghost", 1000, "consumer", &p("range")),
            UNKNOWN_MEMBER_ID
        );
        assert_eq!(
            g.join_code("", 1000, "connect", &p("range")),
            INCONSISTENT_GROUP_PROTOCOL
        );
        assert_eq!(
            g.join_code("", 1000, "consumer", &p("")),
            INCONSISTENT_GROUP_PROTOCOL
        );
        // a member's protocols take their names' and data's bytes, up to MAX_GROUP_BYTES
        let sized = |n: usize| vec![("r".to_string(), Bytes::from(vec![0; n]))];
        assert_eq!(
            g.join_code("", 1000, "consumer", &sized(MAX_GROUP_BYTES)),
            POLICY_VIOLATION
        );
        assert_eq!(
            g.join_code("", 1000, "consumer", &sized(MAX_GROUP_BYTES - 1)),
            0
        );
        let a = g.join("", p("range"), SESSION, now);
        assert_eq!(g.joined(&a, now), Step::Done(1));
        // a member joining again: its own old protocols are not counted against it
        assert_eq!(
            g.join_code(&a, 1000, "consumer", &sized(MAX_GROUP_BYTES - 1)),
            0
        );
        assert_eq!(
            g.join_code("", 1000, "consumer", &p("rr")),
            INCONSISTENT_GROUP_PROTOCOL
        );
        let b = g.join("", p("range"), SESSION, now);
        assert!(g.round(&a).is_err(), "a new round");
        assert_eq!(
            g.joined(&b, now),
            Step::Wait(now + SESSION),
            "a has not joined again"
        );
        g.join(&a, p("range"), SESSION, now);
        assert_eq!(g.joined(&a, now), Step::Done(2));
        let (leader, other) = if a < b { (&a, &b) } else { (&b, &a) };
        let (generation, protocol, l, subs) = g.round(leader).unwrap();
        assert_eq!((generation, protocol, l), (2, "range", leader.as_str()));
        assert_eq!(subs.len(), 2);
        assert!(g.round(other).unwrap().3.is_empty());
        // assignments from a member other than the leader are refused
        let mut all: BTreeMap<String, Bytes> = [
            (a.clone(), Bytes::from_static(b"x")),
            (b.clone(), Bytes::from_static(b"y")),
        ]
        .into();
        assert_eq!(
            g.sync(other, generation, &mut all, now),
            Step::Refused(INVALID_REQUEST)
        );
        for _ in g.members.len()..MAX_MEMBERS {
            g.join("", p("range"), SESSION, now);
        }
        assert_eq!(
            g.join_code("", 1000, "consumer", &p("range")),
            POLICY_VIOLATION
        );
        assert_eq!(g.joined("ghost", now), Step::Refused(UNKNOWN_MEMBER_ID));
        g.expire(now + SESSION);
        assert!(g.is_empty());
        assert_eq!(g.first_end(now), now);
        assert_eq!(g.leave("ghost"), UNKNOWN_MEMBER_ID);
    }
}
