//! Core's protocol models, run by this crate's runner (src/lib.rs), which a private crate of
//! models runs its own on too.
//!
//! Usage:
//!   leader0-models [pr|nightly|test] [filter-substring]
//!   SHARD=k/n leader0-models ...
//!   MODELS_CACHE_DIR=<dir> leader0-models ...
#![forbid(unsafe_code)]

mod append_many;
mod archive_pack;
mod client;
mod consumers;
mod cursor;
mod dedup_gap;
mod dedup_read;
mod deletes;
mod editions;
mod emptiest;
mod export;
mod export_iceberg;
mod gate;
mod identity;
mod kafka;
mod latest;
mod livefeed;
mod manifest_chain;
mod multifeed;
mod owned_local;
mod restore;
mod scrub;
mod seed;
mod storage;
mod store;
mod tiered;
mod wal;

// The agents' (crates/wire-agents, crates/node-agents, clients/codec, clients/rust-agents), and the
// protocols their gateway's doors speak.
mod a2a;
mod agui;
mod client_agents;
mod door_room;
mod durable;
mod extents;
mod fork;
mod journal;
mod mailbox;
mod otlp;
mod session;
mod tasks;

// (the models' `crate::checker`)
use leader0_models::checker::{self, Case};
use std::process::ExitCode;

fn all_cases() -> Vec<Case> {
    let mut out = Vec::new();
    out.extend(append_many::cases());
    out.extend(latest::cases());
    out.extend(archive_pack::cases());
    out.extend(dedup_gap::cases());
    out.extend(dedup_read::cases());
    out.extend(identity::cases());
    out.extend(kafka::cases());
    out.extend(seed::cases());
    out.extend(client::cases());
    out.extend(consumers::cases());
    out.extend(editions::cases());
    out.extend(cursor::cases());
    out.extend(deletes::cases());
    out.extend(export::cases());
    out.extend(export::parts_cases());
    out.extend(export::window_cases());
    out.extend(export::takeover_cases());
    out.extend(export::shared_cases());
    out.extend(export::compact_cases());
    out.extend(export_iceberg::cases());
    out.extend(gate::cases());
    out.extend(livefeed::cases());
    out.extend(livefeed::news_cases());
    out.extend(livefeed::push_cases());
    out.extend(multifeed::cases());
    out.extend(manifest_chain::cases());
    out.extend(owned_local::cases());
    out.extend(restore::cases());
    out.extend(scrub::cases());
    out.extend(storage::cases());
    out.extend(store::cases());
    out.extend(emptiest::cases());
    out.extend(tiered::cases());
    out.extend(wal::cases());
    out.extend(a2a::cases());
    out.extend(agui::cases());
    out.extend(client_agents::cases());
    out.extend(door_room::cases());
    out.extend(durable::cases());
    out.extend(extents::cases());
    out.extend(fork::cases());
    out.extend(journal::cases());
    out.extend(mailbox::cases());
    out.extend(otlp::cases());
    out.extend(session::cases());
    out.extend(tasks::cases());
    out
}

fn main() -> ExitCode {
    leader0_models::run(all_cases())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cases_are_unique_and_valid() {
        leader0_models::assert_cases(
            &leader0_models::repo_root(),
            &all_cases(),
            &[
                ("append_many", append_many::cases().len(), 7),
                ("archive_pack", archive_pack::cases().len(), 21),
                ("dedup_gap", dedup_gap::cases().len(), 9),
                ("dedup_read", dedup_read::cases().len(), 14),
                ("client", client::cases().len(), 24),
                ("consumers", consumers::cases().len(), 24),
                ("cursor", cursor::cases().len(), 25),
                ("deletes", deletes::cases().len(), 19),
                ("editions", editions::cases().len(), 4),
                ("emptiest", emptiest::cases().len(), 10),
                ("export", export::cases().len(), 16),
                ("export parts", export::parts_cases().len(), 5),
                ("export window", export::window_cases().len(), 5),
                ("export takeover", export::takeover_cases().len(), 6),
                ("export shared", export::shared_cases().len(), 6),
                ("export compact", export::compact_cases().len(), 11),
                ("export iceberg", export_iceberg::cases().len(), 8),
                ("gate", gate::cases().len(), 9),
                ("identity", identity::cases().len(), 5),
                ("kafka", kafka::cases().len(), 9),
                ("livefeed", livefeed::cases().len(), 15),
                ("livefeed news", livefeed::news_cases().len(), 3),
                ("livefeed push", livefeed::push_cases().len(), 9),
                ("multifeed", multifeed::cases().len(), 9),
                ("latest", latest::cases().len(), 4),
                ("manifest_chain", manifest_chain::cases().len(), 8),
                ("owned_local", owned_local::cases().len(), 6),
                ("restore", restore::cases().len(), 9),
                ("scrub", scrub::cases().len(), 9),
                ("seed", seed::cases().len(), 4),
                ("storage", storage::cases().len(), 23),
                ("store", store::cases().len(), 38),
                ("tiered", tiered::cases().len(), 11),
                ("wal", wal::cases().len(), 9),
                ("a2a", a2a::cases().len(), 6),
                ("agui", agui::cases().len(), 6),
                ("client_agents", client_agents::cases().len(), 7),
                ("door_room", door_room::cases().len(), 8),
                ("durable", durable::cases().len(), 12),
                ("extents", extents::cases().len(), 9),
                ("fork", fork::cases().len(), 7),
                ("journal", journal::cases().len(), 5),
                ("mailbox", mailbox::cases().len(), 5),
                ("otlp", otlp::cases().len(), 7),
                ("session", session::cases().len(), 8),
                ("tasks", tasks::cases().len(), 7),
            ],
        );
    }
}
