//! Core's protocol models, run by this crate's runner (src/lib.rs), which a private crate of
//! models runs its own on too.
//!
//! Usage:
//!   leader0-models [pr|nightly|test] [filter-substring]
//!   SHARD=k/n leader0-models ...
//!   MODELS_CACHE_DIR=<dir> leader0-models ...
#![forbid(unsafe_code)]

mod a2a;
mod agui;
mod append_many;
mod archive;
mod archive_pack;
mod cell_again;
mod cell_asks;
mod cell_bucket;
mod cell_cut;
mod cell_dedup;
mod cell_delete_ack;
mod cell_delete_quiet;
mod cell_delete_terms;
mod cell_disk;
mod cell_feed;
mod cell_fork;
mod cell_gap;
mod cell_give;
mod cell_groups;
mod cell_held;
mod cell_late;
mod cell_lease;
mod cell_leave;
mod cell_log;
mod cell_members;
mod cell_most;
mod cell_move;
mod cell_owed;
mod cell_restore;
mod cell_retire;
mod cell_rewind;
mod cell_room;
mod cell_share;
mod cell_sync;
mod cell_tier;
mod cell_told;
mod checkpoint_saver;
mod chunked_dedup;
mod chunked_read;
mod client;
mod client_agents;
mod consumers;
mod cursor;
mod db_log;
mod dedup_gap;
mod dedup_read;
mod deletes;
mod door_room;
mod durable;
mod export;
mod export_compactor;
mod export_iceberg;
mod extents;
mod failover;
mod file_store;
mod follow;
mod fork;
mod gate;
mod identity;
mod import;
mod journal;
mod kafka;
mod latest;
mod livefeed;
mod mailbox;
mod multifeed;
mod otlp;
mod owned_group;
mod owned_local;
mod owned_replica;
mod restore;
mod router;
mod router_lease;
mod s3_put;
mod seed;
mod session;
mod session_store;
mod start_time;
mod storage;
mod store;
mod stream_state;
mod suspend;
mod sync;
mod tasks;
mod tiered;
mod wal;

// The agents' (crates/wire-agents, crates/node-agents, clients/codec, clients/rust-agents), and the
// protocols their gateway's doors speak.

// (the models' `crate::checker`)
use leader0_models::checker::{self, Case};
use std::process::ExitCode;

fn all_cases() -> Vec<Case> {
    let mut out = Vec::new();
    out.extend(append_many::cases());
    out.extend(latest::cases());
    out.extend(archive::cases());
    out.extend(archive_pack::cases());
    out.extend(dedup_gap::cases());
    out.extend(dedup_read::cases());
    out.extend(identity::cases());
    out.extend(kafka::cases());
    out.extend(seed::cases());
    out.extend(file_store::cases());
    out.extend(s3_put::cases());
    out.extend(chunked_dedup::cases());
    out.extend(start_time::cases());
    out.extend(chunked_read::cases());
    out.extend(client::cases());
    out.extend(follow::cases());
    out.extend(consumers::cases());
    out.extend(cursor::cases());
    out.extend(db_log::cases());
    out.extend(deletes::cases());
    out.extend(export::cases());
    out.extend(export::parts_cases());
    out.extend(export::window_cases());
    out.extend(export::takeover_cases());
    out.extend(export::shared_cases());
    out.extend(export::compact_cases());
    out.extend(export_compactor::cases());
    out.extend(export_iceberg::cases());
    out.extend(gate::cases());
    out.extend(livefeed::cases());
    out.extend(livefeed::news_cases());
    out.extend(livefeed::push_cases());
    out.extend(multifeed::cases());
    out.extend(owned_group::cases());
    out.extend(owned_local::cases());
    out.extend(owned_replica::cases());
    out.extend(restore::cases());
    out.extend(storage::cases());
    out.extend(cell_again::cases());
    out.extend(cell_asks::cases());
    out.extend(cell_bucket::cases());
    out.extend(cell_cut::cases());
    out.extend(cell_dedup::cases());
    out.extend(cell_delete_ack::cases());
    out.extend(cell_delete_quiet::cases());
    out.extend(cell_delete_terms::cases());
    out.extend(cell_feed::cases());
    out.extend(cell_fork::cases());
    out.extend(cell_disk::cases());
    out.extend(cell_gap::cases());
    out.extend(cell_late::cases());
    out.extend(cell_give::cases());
    out.extend(cell_groups::cases());
    out.extend(cell_held::cases());
    out.extend(cell_lease::cases());
    out.extend(cell_leave::cases());
    out.extend(cell_log::cases());
    out.extend(cell_members::cases());
    out.extend(cell_most::cases());
    out.extend(cell_move::cases());
    out.extend(cell_owed::cases());
    out.extend(cell_restore::cases());
    out.extend(cell_retire::cases());
    out.extend(cell_rewind::cases());
    out.extend(cell_room::cases());
    out.extend(cell_share::cases());
    out.extend(cell_sync::cases());
    out.extend(cell_tier::cases());
    out.extend(cell_told::cases());
    out.extend(failover::cases());
    out.extend(store::cases());
    out.extend(import::cases());
    out.extend(suspend::cases());
    out.extend(sync::cases());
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
    out.extend(router::cases());
    out.extend(router_lease::cases());
    out.extend(session::cases());
    out.extend(session_store::cases());
    out.extend(checkpoint_saver::cases());
    out.extend(stream_state::cases());
    out.extend(tasks::cases());
    out
}

fn main() -> ExitCode {
    leader0_models::run(&leader0_models::repo_root(), all_cases())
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
                ("archive", archive::cases().len(), 21),
                ("archive_pack", archive_pack::cases().len(), 21),
                ("dedup_gap", dedup_gap::cases().len(), 13),
                ("dedup_read", dedup_read::cases().len(), 17),
                ("chunked_dedup", chunked_dedup::cases().len(), 6),
                ("chunked_read", chunked_read::cases().len(), 11),
                ("client", client::cases().len(), 24),
                ("follow", follow::cases().len(), 18),
                ("consumers", consumers::cases().len(), 24),
                ("cursor", cursor::cases().len(), 25),
                ("db_log", db_log::cases().len(), 19),
                ("deletes", deletes::cases().len(), 30),
                ("export", export::cases().len(), 22),
                ("export parts", export::parts_cases().len(), 5),
                ("export window", export::window_cases().len(), 5),
                ("export takeover", export::takeover_cases().len(), 6),
                ("export shared", export::shared_cases().len(), 8),
                ("export compact", export::compact_cases().len(), 13),
                ("export compactor", export_compactor::cases().len(), 15),
                ("export iceberg", export_iceberg::cases().len(), 8),
                ("gate", gate::cases().len(), 9),
                ("identity", identity::cases().len(), 4),
                ("kafka", kafka::cases().len(), 9),
                ("livefeed", livefeed::cases().len(), 15),
                ("livefeed news", livefeed::news_cases().len(), 3),
                ("livefeed push", livefeed::push_cases().len(), 9),
                ("multifeed", multifeed::cases().len(), 9),
                ("latest", latest::cases().len(), 4),
                ("owned_group", owned_group::cases().len(), 4),
                ("owned_local", owned_local::cases().len(), 6),
                ("owned_replica", owned_replica::cases().len(), 10),
                ("restore", restore::cases().len(), 9),
                ("seed", seed::cases().len(), 4),
                ("file_store", file_store::cases().len(), 9),
                ("s3_put", s3_put::cases().len(), 5),
                ("start_time", start_time::cases().len(), 7),
                ("storage", storage::cases().len(), 28),
                ("cell_again", cell_again::cases().len(), 11),
                ("cell_asks", cell_asks::cases().len(), 9),
                ("cell_bucket", cell_bucket::cases().len(), 10),
                ("cell_cut", cell_cut::cases().len(), 25),
                ("cell_dedup", cell_dedup::cases().len(), 7),
                ("cell_delete_ack", cell_delete_ack::cases().len(), 8),
                ("cell_delete_quiet", cell_delete_quiet::cases().len(), 7),
                ("cell_delete_terms", cell_delete_terms::cases().len(), 3),
                ("cell_feed", cell_feed::cases().len(), 10),
                ("cell_fork", cell_fork::cases().len(), 18),
                ("cell_disk", cell_disk::cases().len(), 11),
                ("cell_gap", cell_gap::cases().len(), 7),
                ("cell_late", cell_late::cases().len(), 6),
                ("cell_give", cell_give::cases().len(), 8),
                ("cell_groups", cell_groups::cases().len(), 15),
                ("cell_held", cell_held::cases().len(), 8),
                ("cell_lease", cell_lease::cases().len(), 12),
                ("cell_leave", cell_leave::cases().len(), 11),
                ("cell_log", cell_log::cases().len(), 111),
                ("cell_members", cell_members::cases().len(), 21),
                ("cell_most", cell_most::cases().len(), 7),
                ("cell_move", cell_move::cases().len(), 25),
                ("cell_owed", cell_owed::cases().len(), 7),
                ("cell_restore", cell_restore::cases().len(), 11),
                ("cell_retire", cell_retire::cases().len(), 7),
                ("cell_rewind", cell_rewind::cases().len(), 27),
                ("cell_room", cell_room::cases().len(), 14),
                ("cell_share", cell_share::cases().len(), 12),
                ("cell_sync", cell_sync::cases().len(), 19),
                ("cell_tier", cell_tier::cases().len(), 16),
                ("cell_told", cell_told::cases().len(), 17),
                ("failover", failover::cases().len(), 35),
                ("store", store::cases().len(), 38),
                ("import", import::cases().len(), 10),
                ("suspend", suspend::cases().len(), 11),
                ("sync", sync::cases().len(), 12),
                ("tiered", tiered::cases().len(), 11),
                ("wal", wal::cases().len(), 9),
                ("a2a", a2a::cases().len(), 6),
                ("agui", agui::cases().len(), 6),
                ("client_agents", client_agents::cases().len(), 7),
                ("door_room", door_room::cases().len(), 12),
                ("durable", durable::cases().len(), 15),
                ("extents", extents::cases().len(), 9),
                ("fork", fork::cases().len(), 7),
                ("journal", journal::cases().len(), 5),
                ("mailbox", mailbox::cases().len(), 5),
                ("otlp", otlp::cases().len(), 7),
                ("router", router::cases().len(), 14),
                ("router_lease", router_lease::cases().len(), 3),
                ("session", session::cases().len(), 8),
                ("session_store", session_store::cases().len(), 10),
                ("checkpoint_saver", checkpoint_saver::cases().len(), 14),
                ("stream_state", stream_state::cases().len(), 9),
                ("tasks", tasks::cases().len(), 7),
            ],
        );
    }
}
