//! Wire types of the control plane (`Command`, `Class`, `Scope`), shared by `leader0-cluster`
//! and `leader0-client`.

use crate::proto::{ListBefore, Member, Rules};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Command {
    CreateTenant {
        id: String,
    },
    /// Its keys stop at once, and its id is no tenant's again. Its streams stay as they are:
    /// they are deleted by whoever sent this, as any stream is (`Control::Delete`).
    DeleteTenant {
        id: String,
    },
    IssueKey {
        tenant: String,
        key: String,
        /// The digest of the key's secret.
        digest: [u8; 32],
        read: bool,
        write: bool,
        /// The key is not taken from this time on (ms since the epoch).
        expires_ms: Option<u64>,
    },
    RevokeKey {
        tenant: String,
        key: String,
    },
    /// What the tenant's streams are kept by, and its rate.
    SetClass {
        tenant: String,
        class: Class,
    },
    /// Where the tenant's streams are archived: a destination of the nodes' config by its
    /// name (`ObjectStoreConfig::destinations`); None: the cluster's default. A name, never a
    /// url or a credential: this state is replicated and logged.
    SetArchive {
        tenant: String,
        archive: Option<String>,
    },
    /// `command`, recorded in its tenant's audit stream once it applies (`Pending`). A node
    /// with `audit` on sends this for what it is asked; a client sends none (`from_clients`).
    Logged {
        at_ms: u64,
        command: Box<Command>,
    },
    /// The tenant's audit record `seq` is in its stream: it is no longer pending.
    Drained {
        tenant: String,
        seq: u64,
    },
    /// A stream of a tenant was asked to be deleted: nothing changes, it is there to be
    /// recorded (`Logged`).
    StreamDeleted {
        stream: String,
    },
    /// The list of nodes, without a node that stayed unreachable, decided by the leader from
    /// the list of version `from` (`Node::replace`; Replace, Commit). It is the list of
    /// version `from + 1`, and every node goes by it once it is applied. Refused if one was
    /// decided from a list newer than `from`: that leader looked at an old list.
    Replace {
        from: u64,
        nodes: Vec<Member>,
        rules: Rules,
        /// The list it was made from, if an operator or a leader gave that one: a node that was
        /// down for it goes by this list from the log as it would from a peer (`Node::adopt_after`;
        /// SkippedLists rule `log_says`, crates/models/src/skips.rs).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before: Option<Box<ListBefore>>,
    },
    /// Suspends what clients may do to every stream whose name starts with one of `prefixes`, or
    /// with None lifts it, for all of them or none. `token`: the operator's run's, one for each
    /// prefix; refused below one the state has seen for a prefix, so that a command of a run
    /// that died changes nothing when it arrives late (the Suspend model, `token`:
    /// crates/models/src/suspend.rs). `take`: a prefix that is not suspended as this is applied
    /// stays so, its token raised all the same: a run that goes on from one that died finds what
    /// that one left, and nothing of it changes that after (the model, `as_it_is`). Every node of
    /// the cluster runs a version that knows it.
    Suspend {
        prefixes: Vec<String>,
        level: Option<Level>,
        token: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        take: bool,
    },
    /// The tenant's audit stream goes to `seq` already (it was brought from another cluster): the
    /// next record of it is numbered from there, or from where it is if that is further.
    Audited {
        tenant: String,
        seq: u64,
    },
    /// `command` about a tenant whose prefix `<tenant>/` the run `token` has suspended: applied
    /// under that run's suspension only (the Frozen model, `under` and `by_token`:
    /// crates/models/src/frozen.rs), where the command alone is refused under any. It is in no
    /// audit stream: what a run puts there was recorded where it was first done.
    Under {
        token: u64,
        command: Box<Command>,
    },
    /// One part of the state restored (`State::restore_commands`): a tenant's commands, or
    /// the deleted ids' (each created and deleted), applied as one, all or none. A pass of the
    /// archive then sees the part whole or not at all.
    Restore {
        commands: Vec<Command>,
    },
}

impl Command {
    /// Whether a client may send this (an operator's command): not one of the audit log's own,
    /// which a node sends (`Logged`, `Drained`, `StreamDeleted`).
    pub fn from_clients(&self) -> bool {
        match self {
            Command::Logged { .. } | Command::Drained { .. } | Command::StreamDeleted { .. } => {
                false
            }
            Command::Under { command, .. } => command.from_clients(),
            _ => true,
        }
    }

    /// The tenant a command recorded in an audit stream is about.
    pub fn tenant(&self) -> Option<&str> {
        match self {
            Command::CreateTenant { id } | Command::DeleteTenant { id } => Some(id),
            Command::IssueKey { tenant, .. }
            | Command::RevokeKey { tenant, .. }
            | Command::SetClass { tenant, .. }
            | Command::Audited { tenant, .. }
            | Command::SetArchive { tenant, .. } => Some(tenant),
            Command::StreamDeleted { stream } => stream.split_once('/').map(|s| s.0),
            // (the deleted ids' is no tenant's)
            Command::Restore { commands } => {
                let tenant = commands.first().and_then(Command::tenant);
                commands
                    .iter()
                    .all(|c| c.tenant() == tenant)
                    .then_some(tenant)
                    .flatten()
            }
            Command::Logged { .. }
            | Command::Drained { .. }
            | Command::Replace { .. }
            | Command::Suspend { .. }
            | Command::Under { .. } => None,
        }
    }
}

/// What is suspended of a prefix (`Command::Suspend`), each with what is before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    /// Appends, claims, deletes and the commits of readers' positions.
    Writes,
    /// Reads too, and the feeds that are open.
    Reads,
}

/// A prefix's suspension: the highest token seen for it, and what that run left suspended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Suspension {
    pub token: u64,
    pub level: Option<Level>,
}

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Class {
    pub retention_ms: Option<u64>,
    pub extents: bool,
    pub append_bytes_per_s: Option<u64>,
    /// What the tenant may store, in bytes on the nodes' disks, every copy counted: a
    /// gateway takes no append from a tenant that stores this much (`gateway::Keys::over`).
    #[serde(default)]
    pub stored_bytes: Option<u64>,
    /// The streams the tenant may hold: a gateway takes no append that would start one more
    /// (`gateway::Keys::streams_over`). Left out of the bytes when None, so a state that
    /// sets none is the format before it (`control::VERSION`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams: Option<u64>,
    /// The tenant's streams stay in the object store past their age limit, and are read
    /// from there (`StreamConfig::tier`). Named `pack` in the bytes: a state's JSON is as it
    /// was before the field was renamed.
    #[serde(default, rename = "pack")]
    pub tier: bool,
    /// How long the object store keeps a `tier` stream's batches (`StreamConfig::
    /// remote_retention_ms`); None: for good. Left out of the bytes when None, so a state that
    /// sets none is the format before it (`control::VERSION`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_retention_ms: Option<u64>,
    /// The reader groups the tenant may commit positions under, across its streams: a node
    /// takes no commit of its key that would start one more (`LocalNode::groups_room`). Left
    /// out of the bytes when None, so a state that sets none is the format before it
    /// (`control::VERSION`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_groups_max: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    /// The tenant's streams: every name that starts with this.
    pub prefix: String,
    pub read: bool,
    pub write: bool,
    pub class: Class,
}
