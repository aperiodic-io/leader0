//! A node's config file, as an operator writes it (`node-N.json`, `leader0-node init`'s): what a
//! cell serves, and nothing else (docs/SIMPLIFICATION.md, step E2). A setting that a cell does
//! not serve is refused by its name, with why: dropped, not built yet, the leaderless mesh's, or
//! not a setting at all. The engine still takes the releases before's `NodeConfig`, which this
//! one becomes (`CellConfig::node`) until it has its own.
use crate::share;
use anyhow::{Context, Result, anyhow, bail};
use leader0_export::config::ObjectStoreConfig;
use leader0_export::config::{EntitlementConfig, NodeConfig, PeerConfig};
use leader0_export::export::ExportConfig;
use leader0_wire::serve::{TlsConfig, TokenConfig};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;

/// What a node of a cell is configured with. Each field is the `NodeConfig` field of its name,
/// and one left out has that one's default.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellConfig {
    pub id: u32,
    pub domain: String,
    pub data_dir: PathBuf,
    pub token: String,
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_tcp: Option<SocketAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_metrics: Option<SocketAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConfig>,
    pub peers: Vec<PeerConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_copies: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_conns: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_interval_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallocate_spares: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap_held_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_cache_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_window_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_max_entries: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_max_total_entries: Option<usize>,
    /// The most writer logs that a stream may have for a client's append to open one more: past it that is
    /// refused, with nothing stored. A log that is there takes more, and a retry of what is stored is answered.
    /// 10,000 at most (`table::LOGS_MAX`), and with none. The leader's is the cell's, through the log
    /// (`Limits::logs`): the same on every node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_writer_logs_per_stream: Option<u64>,
    #[serde(default)]
    pub streams: BTreeMap<String, CellClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_held_batches_per_feed: Option<u64>,
    /// (an edition's: refused by the node without one, `node::check`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_encrypted_volume: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_progress_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_reserve_bytes: Option<u64>,
    /// The cell's archive (`bucket::archive`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_store: Option<ObjectStoreConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<ExportConfig>,
    /// (an edition's, as `audit`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entitlement: Option<EntitlementConfig>,
    /// A tenant's share of the log, by the prefix of its streams (`share::Shares`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_shares: Option<share::Bytes>,
}

/// A stream, or a class of them (`streams."acme/*"`): `StreamConfig`'s fields that a cell serves.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellClass {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned: Option<bool>,
    /// Each event is stored as what it adds to those before it: the class is kept whole, till it is deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extents: Option<bool>,
    /// Kept in the archive past its age on the disk, and read from there (docs/SIMPLIFICATION.md, T).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<bool>,
    /// How long the archive keeps a tiered class's batches: none, for good.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_retention_ms: Option<u64>,
}

/// Dropped for good (docs/SIMPLIFICATION.md, "One engine"), and what holds instead.
const DROPPED: [(&str, &str); 4] = [
    (
        "copy_ratio",
        "dropped: a cell copies nothing forward in its log; what streams keep past the cap is in a \
         file of its own, at most half the cap",
    ),
    (
        "compacted_stream_bytes_max",
        "dropped with compacted streams, which are not before 1.0",
    ),
    (
        "archive",
        "dropped: object_store took its place; rename the section object_store (its pack field \
         dropped)",
    ),
    (
        "packs",
        "dropped: the packs store is gone; name the store as object_store",
    ),
];

/// Not built in a cell yet (docs/ARCHITECTURE.md, "Not built yet"), whatever the value.
const NOT_BUILT: [(&str, &str); 7] = [
    (
        "flush_delay_ms",
        "write caching: every append waits for its sync",
    ),
    (
        "delete_within_ms",
        "a bound on when deleted bytes leave the disk and the store",
    ),
    (
        "node_key",
        "a key for each node: nodes are told apart by the peers' token",
    ),
    (
        "require_node_keys",
        "a key for each node: nodes are told apart by the peers' token",
    ),
    ("memory_reserve_bytes", "a write gate on the memory"),
    ("dormant_after_ms", "idle streams leaving memory"),
    ("hot_streams_bytes", "idle streams leaving memory"),
];

/// The leaderless mesh's (the releases up to 0.10): what it tuned, a cell does not have.
const MESH: [&str; 16] = [
    "repair_interval_ms",
    "peer_idle_ms",
    "commit_delay_us",
    "commit_siblings",
    "replicate_frames_in_flight",
    "summary_cache_bytes",
    "control",
    "control_voters",
    "control_heartbeat_ms",
    "control_election_ms",
    "replace_after_ms",
    "replace_voters_after_ms",
    "place_through_log",
    "flush_bytes",
    "feed_wake_batch_ms",
    "inflight_bytes",
];

/// A class's, as `DROPPED` and `NOT_BUILT`.
const CLASS_DROPPED: [(&str, &str); 2] = [
    ("compacted", "dropped: compacted streams are not before 1.0"),
    (
        "pack",
        "dropped: the packs store is gone; its place is a class's tier",
    ),
];
const CLASS_NOT_BUILT: [(&str, &str); 1] = [(
    "copies",
    "a number of copies of its own: every stream has the cell's",
)];

/// Each setting of `v` that a cell refuses by name, with why.
fn refused(v: &Value) -> Vec<String> {
    let mut no = vec![];
    let mut by = |at: &str,
                  k: &str,
                  dropped: &[(&str, &'static str)],
                  not_built: &[(&str, &'static str)]| {
        let named = |of: &[(&str, &'static str)]| of.iter().find(|d| d.0 == k).map(|d| d.1);
        if let Some(why) = named(dropped) {
            no.push(format!("{at}{k}: {why}"));
        } else if let Some(what) = named(not_built) {
            no.push(format!(
                "{at}{k}: not built yet in a cell ({what}); leave it out"
            ));
        } else if at.is_empty() && MESH.contains(&k) {
            no.push(format!(
                "{k}: the mesh's (releases up to 0.10), which a cell has no use for; leave it out"
            ));
        }
    };
    for k in v.as_object().into_iter().flatten().map(|kv| kv.0) {
        by("", k, &DROPPED, &NOT_BUILT);
    }
    let classes = v
        .get("streams")
        .and_then(Value::as_object)
        .into_iter()
        .flatten();
    for (class, c) in classes {
        for k in c.as_object().into_iter().flatten().map(|kv| kv.0) {
            by(
                &format!("streams.{class}."),
                k,
                &CLASS_DROPPED,
                &CLASS_NOT_BUILT,
            );
        }
    }
    no
}

/// A refusal of the config at `at` (`""`, or `streams.<class>.`), said with the setting it is of,
/// `which`: an unknown field that is that setting is none of the node's; one of a section (`tls`,
/// a token, `object_store`) is that section's; and one with no setting to name is said of `at`.
fn unknown(e: serde_json::Error, at: &str, which: Option<String>) -> anyhow::Error {
    let said = e.to_string();
    let field = said
        .strip_prefix("unknown field `")
        .and_then(|r| r.split_once('`'));
    match (field, which) {
        (Some((name, _)), of) if of.as_deref().is_none_or(|of| of == name) => {
            anyhow!("{at}{name}: not a setting of a cell's node")
        }
        (_, Some(of)) => anyhow!("{at}{of}: {e}"),
        (None, None) if !at.is_empty() => anyhow!("{}: {e}", at.trim_end_matches('.')),
        (_, None) => anyhow!(e),
    }
}

/// The first setting of `v` that does not read as a `T` on its own, over `least`, which has the rest.
fn which<T: for<'de> Deserialize<'de>>(v: &Value, least: Value) -> Option<String> {
    let setting = |(k, x): (&String, &Value)| {
        let mut one = least.clone();
        one[k] = x.clone();
        T::deserialize(&one).is_err().then(|| k.clone())
    };
    v.as_object()?.iter().find_map(setting)
}

impl CellConfig {
    /// The config of the file's bytes, or every setting it has that a cell refuses, by name.
    pub fn parse(bytes: &[u8]) -> Result<CellConfig> {
        let v: Value = serde_json::from_slice(bytes)?;
        let no = refused(&v);
        if !no.is_empty() {
            bail!("{}", no.join("; "));
        }
        let classes = v
            .get("streams")
            .and_then(Value::as_object)
            .into_iter()
            .flatten();
        for (class, c) in classes {
            let named = |e| {
                unknown(
                    e,
                    &format!("streams.{class}."),
                    which::<CellClass>(c, json!({})),
                )
            };
            CellClass::deserialize(c).map_err(named)?;
        }
        if let Some(shares) = v.get("log_shares") {
            share::Bytes::deserialize(shares)
                .context("log_shares are bytes, by the prefix of a tenant's streams")?;
        }
        let least = json!({ "id": 0, "domain": "", "data_dir": "", "token": "", "peers": [] });
        let c = CellConfig::deserialize(&v)
            .map_err(|e| unknown(e, "", which::<CellConfig>(&v, least)))?;
        if c.rpc_timeout_ms == Some(0) {
            // (an append goes by its client's wait: none, and the cell takes no append)
            bail!("rpc_timeout_ms: 0 is no wait at all, and the cell would take no append");
        }
        Ok(c)
    }

    /// The engine's config of the same settings, and the defaults of those left out. (`log_shares`
    /// is the cell's own field, which the engine's config does not know: it reads past it.)
    pub fn node(&self) -> Result<NodeConfig> {
        NodeConfig::parse(&serde_json::to_vec(self)?)
    }
}

/// The node's config and its `log_shares` (`{ "<prefix>": bytes }`), from the file's bytes.
pub fn read(bytes: &[u8]) -> Result<(NodeConfig, share::Bytes)> {
    let c = CellConfig::parse(bytes).context("the node's config")?;
    Ok((c.node()?, c.log_shares.clone().unwrap_or_default()))
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;
    use serde_json::{Value, json};

    /// A config of one node with `more` set over it, as an operator would write it.
    fn with(more: Value) -> Vec<u8> {
        let mut v = json!({
            "id": 0, "domain": "d0", "data_dir": "/data", "token": "tok",
            "listen_tcp": "127.0.0.1:7000", "peers": [], "retention_ms": 604_800_000u64,
        });
        for (k, x) in more.as_object().unwrap() {
            v[k] = x.clone();
        }
        serde_json::to_vec(&v).unwrap()
    }

    /// What reading it says, if it is refused.
    fn refused(more: Value) -> String {
        read(&with(more))
            .err()
            .map_or_else(String::new, |e| format!("{e:#}"))
    }

    /// Why: an operator who sets a setting that was dropped (docs/SIMPLIFICATION.md) is told
    /// it is gone, by its name, and not left to think the node keeps it.
    #[test]
    fn a_dropped_setting_is_refused_by_name_as_dropped() {
        for (name, more) in [
            ("copy_ratio", json!({ "copy_ratio": 0.5 })),
            (
                "compacted_stream_bytes_max",
                json!({ "compacted_stream_bytes_max": 1 }),
            ),
            (
                "streams.acme/*.compacted",
                json!({ "streams": { "acme/*": { "compacted": true } } }),
            ),
        ] {
            let said = refused(more);
            assert!(
                said.contains(name) && said.contains("dropped"),
                "{name}: {said:?}"
            );
        }
    }

    /// Why: a cell's node gives an append its client's wait, `rpc_timeout_ms`, and takes none past
    /// it (`Core::round`): with 0 it would take no append at all. It is refused by its name, as
    /// the operator wrote it.
    #[test]
    fn a_wait_of_nothing_for_a_client_is_refused_by_name() {
        let said = refused(json!({ "rpc_timeout_ms": 0 }));
        assert!(
            said.contains("rpc_timeout_ms") && said.contains("no append"),
            "{said:?}"
        );
        assert_eq!(refused(json!({ "rpc_timeout_ms": 1 })), "");
    }

    /// Why: a setting a cell has not built yet asks for what the node would not do; it is
    /// refused by its name, whatever its value, and says it is not built.
    #[test]
    fn a_setting_not_built_yet_is_refused_by_name() {
        for (name, more) in [
            ("flush_delay_ms", json!({ "flush_delay_ms": 0 })),
            ("delete_within_ms", json!({ "delete_within_ms": 60_000 })),
            ("node_key", json!({ "node_key": "k" })),
            ("require_node_keys", json!({ "require_node_keys": false })),
            ("memory_reserve_bytes", json!({ "memory_reserve_bytes": 0 })),
            ("dormant_after_ms", json!({ "dormant_after_ms": 1 })),
            ("hot_streams_bytes", json!({ "hot_streams_bytes": 1 })),
            (
                "streams.a/*.copies",
                json!({ "streams": { "a/*": { "copies": 1 } } }),
            ),
        ] {
            let said = refused(more);
            assert!(
                said.contains(name) && said.contains("not built"),
                "{name}: {said:?}"
            );
        }
    }

    /// Why: `max_writer_logs_per_stream` caps what one client can grow a stream's memory by
    /// (docs/MEMORY.md finding 8); the cell serves it, and reads it as the node does.
    #[test]
    fn a_cap_on_writer_logs_is_accepted() {
        assert_eq!(refused(json!({ "max_writer_logs_per_stream": 9 })), "");
        let (got, _) = read(&with(json!({ "max_writer_logs_per_stream": 9 }))).unwrap();
        assert_eq!(got.max_writer_logs_per_stream, 9);
    }

    /// Why: the leaderless mesh's settings tune what a cell does not have: one that is set is
    /// refused by its name, and says so, not read and ignored.
    #[test]
    fn a_setting_of_the_mesh_is_refused_by_name() {
        for name in [
            "repair_interval_ms",
            "peer_idle_ms",
            "commit_delay_us",
            "commit_siblings",
            "replicate_frames_in_flight",
            "summary_cache_bytes",
            "control",
            "control_voters",
            "control_heartbeat_ms",
            "control_election_ms",
            "replace_after_ms",
            "replace_voters_after_ms",
            "place_through_log",
            "flush_bytes",
            "feed_wake_batch_ms",
            "inflight_bytes",
        ] {
            let said = refused(json!({ name: 1 }));
            assert!(
                said.contains(name) && said.contains("mesh"),
                "{name}: {said:?}"
            );
        }
    }

    /// Why: a setting of the wrong kind (a word where a number goes) is refused saying which
    /// setting it is, not only what serde expected.
    #[test]
    fn a_setting_of_the_wrong_kind_is_refused_by_its_name() {
        for (name, more) in [
            ("segment_size", json!({ "segment_size": "big" })),
            ("peers", json!({ "peers": 3 })),
            ("id", json!({ "id": -1 })),
            ("tokens", json!({ "tokens": [{ "token": "t" }] })),
            (
                "streams.a/*.export",
                json!({ "streams": { "a/*": { "retention_ms": 1, "export": "x" } } }),
            ),
        ] {
            let said = refused(more);
            assert!(
                said.starts_with(&format!("the node's config: {name}: ")),
                "{name}: {said:?}"
            );
        }
    }

    /// Why: a config without what every node needs (its token, its id) says which is missing.
    #[test]
    fn a_config_without_a_setting_every_node_needs_names_it() {
        for name in ["id", "token", "data_dir", "peers"] {
            let mut v: Value = serde_json::from_slice(&with(json!({}))).unwrap();
            v.as_object_mut().unwrap().remove(name);
            let said = read(&serde_json::to_vec(&v).unwrap())
                .err()
                .map(|e| format!("{e:#}"));
            assert!(
                said.as_ref()
                    .is_some_and(|s| s.contains(&format!("missing field `{name}`"))),
                "{name}: {said:?}"
            );
        }
    }

    /// Why: a field that a section of the config does not know (a misspelt `ca` of `tls`, a
    /// token's `raed`) is the section's: naming it as a setting of the node's sends the operator
    /// to look for it at the top.
    #[test]
    fn a_field_a_section_does_not_know_is_named_with_its_section() {
        for (section, field, more) in [
            (
                "tls",
                "cas",
                json!({ "tls": { "cert": "c", "key": "k", "cas": "a" } }),
            ),
            (
                "object_store",
                "upload_bytes_per_second",
                json!({ "object_store": { "url": "file:///s", "upload_bytes_per_second": 1 } }),
            ),
            (
                "tokens",
                "raed",
                json!({ "tokens": [{ "token": "t", "prefixes": ["a/"], "raed": true }] }),
            ),
        ] {
            let said = refused(more);
            assert!(
                said.starts_with(&format!("the node's config: {section}: "))
                    && said.contains(field),
                "{section}.{field}: {said:?}"
            );
        }
    }

    /// Why: a class of streams that is not an object is refused with the class it is.
    #[test]
    fn a_class_that_is_no_object_is_named() {
        let said = refused(json!({ "streams": { "a/*": 5 } }));
        assert!(
            said.starts_with("the node's config: streams.a/*: "),
            "{said:?}"
        );
    }

    /// Why: a config of the releases before that still says `archive` or `packs` (or a class's
    /// `pack`) is told what took their place.
    #[test]
    fn the_sections_of_the_releases_before_say_what_took_their_place() {
        for (name, more, took) in [
            (
                "archive",
                json!({ "archive": { "url": "file:///s" } }),
                "object_store",
            ),
            (
                "packs",
                json!({ "packs": { "url": "file:///s" } }),
                "object_store",
            ),
            (
                "streams.a/*.pack",
                json!({ "streams": { "a/*": { "pack": true } } }),
                "tier",
            ),
        ] {
            let said = refused(more);
            assert!(
                said.contains(&format!("{name}: dropped")) && said.contains(took),
                "{name}: {said:?}"
            );
        }
    }

    /// Why: an operator with several settings a cell lacks learns of all of them at once, not
    /// one a start.
    #[test]
    fn every_setting_refused_is_named_not_the_first_alone() {
        let said = refused(json!({
            "replace_after_ms": 1, "copy_ratio": 0.5, "streams": { "a": { "copies": 1 } },
        }));
        for name in ["replace_after_ms", "copy_ratio", "streams.a.copies"] {
            assert!(said.contains(name), "{name}: {said:?}");
        }
    }

    proptest! {
        /// Why: a misspelt or made-up field would otherwise be dropped in silence, and the
        /// node run without what the operator meant; it is refused, by its name.
        #[test]
        fn an_unknown_field_is_refused_by_its_name(name in "zz_[a-z]{1,12}", at_class in any::<bool>()) {
            let more = match at_class {
                false => json!({ name.clone(): 1 }),
                true => json!({ "streams": { "a/*": { name.clone(): 1 } } }),
            };
            let said = refused(more);
            prop_assert!(said.contains(&name), "{}: {:?}", name, said);
        }

        /// Why: what a cell serves is read as today's node reads it: this change refuses
        /// settings, it does not change what a served one means.
        #[test]
        fn a_served_config_is_read_as_the_node_reads_it(
            segment in 1u64..1 << 40,
            bytes in proptest::option::of(1u64..1 << 50),
            dedup in proptest::option::of(1u64..1 << 30),
            rpc in 1u64..1 << 20,
            copies in 1u8..=3,
            class in proptest::option::of((1u64..1 << 30, any::<bool>(), any::<bool>())),
            tier in proptest::option::of(proptest::option::of(1u64..1 << 40)),
        ) {
            let mut more = json!({
                "segment_size": segment, "retention_bytes": bytes, "dedup_window_ms": dedup,
                "rpc_timeout_ms": rpc, "target_copies": copies,
            });
            if let Some((ms, export, owned)) = class {
                more["streams"] = json!({ "a/*": { "retention_ms": ms, "export": export, "owned": owned } });
            }
            if let Some(remote) = tier {
                more["streams"]["t/*"] = json!({ "tier": true, "remote_retention_ms": remote });
            }
            let b = with(more);
            let (got, _) = read(&b).unwrap();
            let want = NodeConfig::parse(&b).unwrap();
            prop_assert_eq!(serde_json::to_value(got).unwrap(), serde_json::to_value(want).unwrap());
        }
    }

    /// Why: a tenant's share of the log is the config's too, and one that does not read is
    /// refused with what it should be.
    #[test]
    fn log_shares_are_read_and_a_bad_one_refused() {
        let (_, shares) = read(&with(json!({ "log_shares": { "acme/": 1024 } }))).unwrap();
        assert_eq!(shares.get("acme/"), Some(&1024));
        assert!(refused(json!({ "log_shares": { "acme/": "x" } })).contains("log_shares"));
    }
}
