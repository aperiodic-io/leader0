//! features/digest.feature: a stream's digest saved from the HTTP door, and `leader0 verify`
//! run against it as a tenant runs it.
use super::*;

fn saved(w: &Mesh) -> PathBuf {
    w.root().join("digest.json")
}

#[when(regex = r#"^tenant "(\w+)" saves the digest of stream "([\w/-]+)", covering (\d+) events$"#)]
async fn saves_digest(w: &mut Mesh, tenant: String, stream: String, events: u64) {
    let (status, said) = curl(w, &tenant, &[], &format!("/v1/streams/{stream}/digest"));
    assert_eq!(status, 200, "{said}");
    let d: serde_json::Value = serde_json::from_str(&said).unwrap();
    let logs = d["logs"].as_array().expect("logs");
    let covered: u64 = logs.iter().map(|l| l["events"].as_u64().unwrap()).sum();
    assert_eq!(covered, events, "{said}");
    std::fs::write(saved(w), said).unwrap();
}

#[when(
    regex = r#"^the client with the codec posts the session's requests to stream "([\w/-]+)" as tenant "(\w+)" with request (\d+) changed$"#
)]
async fn posts_changed(w: &mut Mesh, stream: String, tenant: String, at: usize) {
    // the session's own writer log and keys (`http_posts_encoded`), one event's bytes other
    let mut enc = leader0_wire_agents::extents::Encoder::new(Default::default());
    w.ext.get::<crate::gateway::Encoded>().0 = (w.session.iter().enumerate())
        .map(|(seq, e)| {
            let e = if seq == at {
                [&e[..], b" "].concat()
            } else {
                e.clone()
            };
            (
                format!("agent-1:1:{seq}"),
                enc.encode(seq as u64, &e).unwrap(),
            )
        })
        .collect();
    post_encoded(w, &stream, &tenant);
}

/// `leader0 verify` as a tenant runs it, against `digest`: whether it passed, and what it said.
fn verify(w: &Mesh, tenant: &str, stream: &str, digest: &Path) -> (bool, String) {
    let leader0 = gateway_bin().with_file_name("leader0");
    let key = w.keys.get(tenant).cloned();
    let out = Command::new(&leader0)
        .env(
            "LEADER0_URL",
            format!("http://127.0.0.1:{}", w.http_port.unwrap()),
        )
        .env("LEADER0_KEY", key.unwrap_or(format!("tok-{tenant}")))
        .args(["verify", stream, "--digest"])
        .arg(digest)
        .output()
        .unwrap_or_else(|e| panic!("{leader0:?} (cargo build -p leader0-gateway): {e}"));
    let text = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    (out.status.success(), text(&out.stdout) + &text(&out.stderr))
}

#[then(
    regex = r#"^the CLI verifies stream "([\w/-]+)" against the saved digest as tenant "(\w+)"$"#
)]
async fn verifies(w: &mut Mesh, stream: String, tenant: String) {
    let (ok, said) = verify(w, &tenant, &stream, &saved(w));
    assert!(ok && said.contains("verified"), "{said}");
}

#[then(
    regex = r#"^the CLI does not verify stream "([\w/-]+)" against the saved digest( with a head edited)? as tenant "(\w+)", saying "([^"]+)"$"#
)]
async fn does_not_verify(
    w: &mut Mesh,
    stream: String,
    edited: String,
    tenant: String,
    why: String,
) {
    let mut digest = saved(w);
    if !edited.is_empty() {
        // a head of a covered log changed, and the root made the logs' own again: what a
        // forger who knows the rule would hand over
        let mut d: leader0_gateway::chain::Digest =
            serde_json::from_slice(&std::fs::read(&digest).unwrap()).unwrap();
        let flipped = if d.logs[0].head.starts_with('0') {
            "1"
        } else {
            "0"
        };
        d.logs[0].head.replace_range(..1, flipped);
        d.digest = leader0_gateway::chain::root(&d.logs).unwrap();
        digest = w.root().join("forged.json");
        std::fs::write(&digest, serde_json::to_vec(&d).unwrap()).unwrap();
    }
    let (ok, said) = verify(w, &tenant, &stream, &digest);
    assert!(!ok && said.contains(&why), "{said}");
}
