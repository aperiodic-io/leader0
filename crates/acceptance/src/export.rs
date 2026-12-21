//! `leader0 export` (features/session-export.feature): a tenant's export of a session as rows, run as
//! the tenant runs it, while a writer goes on with `curl`.

use super::*;

/// `leader0 export <args>` as `tenant`: whether it succeeded, what it printed and what it said.
pub fn export(w: &Mesh, tenant: &str, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(gateway_bin().with_file_name("leader0"))
        .env(
            "LEADER0_URL",
            format!("http://127.0.0.1:{}", w.http_port.unwrap()),
        )
        .env("LEADER0_KEY", format!("tok-{tenant}"))
        .arg("export")
        .args(args)
        .output()
        .expect("the CLI runs (cargo build -p leader0-gateway)");
    let text = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    (out.status.success(), text(&out.stdout), text(&out.stderr))
}

pub fn rows(out: &str) -> Vec<serde_json::Value> {
    out.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[when(
    regex = r#"^tenant "(\w+)" exports stream "([\w/-]+)" with the CLI while a writer appends (\d+) more requests to it$"#
)]
pub async fn exports_while_appending(w: &mut Mesh, tenant: String, stream: String, more: usize) {
    let had = w.session.len();
    w.session = text_session(had + more);
    let (port, bodies) = (w.http_port.unwrap(), w.session[had..].to_vec());
    let file = w.root().join("more.json");
    let (auth, url) = (
        format!("Authorization: Bearer tok-{tenant}"),
        format!("http://127.0.0.1:{port}/v1/streams/{stream}/events"),
    );
    let writer = std::thread::spawn(move || {
        for body in bodies {
            std::fs::write(&file, body).unwrap();
            let data = format!("@{}", file.display());
            let out = Command::new("curl")
                .args(["-sS", "-o", "/dev/null", "-w", "%{http_code}", "-X", "POST"])
                .args(["-H", &auth, "--data-binary", &data, &url])
                .output()
                .expect("curl");
            assert_eq!(out.stdout, b"200");
        }
    });
    let (ok, out, err) = export(w, &tenant, &[&stream]);
    writer.join().unwrap();
    assert!(ok, "{err}");
    w.session_export = (had, out);
}

#[then(
    regex = r"^the export holds the session's first (\d+) requests in order, each once, and after them only the requests appended next$"
)]
pub async fn export_holds(w: &mut Mesh, first: usize) {
    let (had, out) = &w.session_export;
    assert_eq!(*had, first);
    let got = rows(out);
    assert!(
        got.len() >= first && got.len() <= w.session.len(),
        "{} rows",
        got.len()
    );
    for (i, r) in got.iter().enumerate() {
        let body = r["text"].as_str().map(str::as_bytes);
        assert!(
            body == Some(&w.session[i][..]),
            "row {i} is not the {i}th request"
        );
    }
}
