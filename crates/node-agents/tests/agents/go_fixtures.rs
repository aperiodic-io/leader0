//! Golden bytes of a fork's event for the other SDKs, as the Rust SDK writes it
//! (`leader0_client_agents::fork_event`): each encodes the same inputs and must match byte for
//! byte. Fails when the committed fixture drifts;
//! regenerate it with `LEADER0_WRITE_FIXTURES=1 cargo test -p leader0-node-agents --test agents
//! go_fixtures`. The wire's own fixtures are crates/wire's (`clients/fixtures/wire.json`).

use serde_json::json;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../clients/fixtures/fork.json"
);

fn golden() -> serde_json::Value {
    // a fork's event, byte for byte: a fork one SDK cut short another goes on with only if both
    // write it alike (U+2028/9 raw, \b and \f short, `<` raw)
    let forks: Vec<_> = [
        "acme/a",
        "a\u{2028}b\u{2029}c",
        "q\"\\\u{8}\u{c}\n\r\t\u{1}\u{1f}\u{7f}<>&é🌍",
    ]
    .iter()
    .map(|from| {
        let event = leader0_client_agents::fork_event(from, 3);
        json!({ "from": from, "at": 3, "event": leader0_node::proto::hex_encode(&event) })
    })
    .collect();
    json!({ "fork_events": forks })
}

#[test]
fn go_client_fork_fixture_matches_the_rust_sdk() {
    let want = serde_json::to_string_pretty(&golden()).unwrap() + "\n";
    if std::env::var_os("LEADER0_WRITE_FIXTURES").is_some() {
        std::fs::write(FIXTURE, &want).unwrap();
    }
    let have = std::fs::read_to_string(FIXTURE).unwrap_or_default();
    assert!(
        have == want,
        "{FIXTURE} is stale; regenerate it (see this file's header)"
    );
}
