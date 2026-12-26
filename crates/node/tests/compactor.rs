//! `leader0-export-compactor --once`, as a cron job runs it: what its exit says.

use std::io::{Read, Write};
use std::process::{Command, Output};

fn once(dir: &std::path::Path, config: &str, files: &str) -> Output {
    let path = dir.join("node.json");
    std::fs::write(&path, config).unwrap();
    Command::new(env!("CARGO_BIN_EXE_leader0-export-compactor"))
        .arg("--config")
        .arg(&path)
        .args(["--once", "--compact-files", files])
        .output()
        .unwrap()
}

/// A store that refuses every request: its `export` section.
fn refusing(more: &str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for mut c in listener.incoming().map_while(Result::ok) {
            let _ = c.read(&mut [0; 4096]);
            let _ = c.write_all(
                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    format!(
        r#"{{"url": "s3://bucket/table", "options": {{"aws_endpoint": "http://127.0.0.1:{port}",
        "aws_allow_http": "true", "aws_region": "us-east-1", "aws_access_key_id": "ak",
        "aws_secret_access_key": "sk"}}{more}}}"#
    )
}

/// Why: an operator's job reads the exit: 0 with nothing to do, from a node's config or its
/// `export` section alone; not 0, with the reason, for what it cannot run or a pass that failed.
/// The nodes' own `compact_files`, 0 beside a compactor, is not its.
#[test]
fn a_pass_s_exit_says_whether_it_failed() {
    let dir = tempfile::tempdir().unwrap();
    let section = r#"{"url": "memory:///table", "compact_files": 0}"#;
    for config in [section, &format!(r#"{{"id": 0, "export": {section}}}"#)] {
        let out = once(dir.path(), config, "2");
        assert!(out.status.success(), "{out:?}");
        let said = String::from_utf8(out.stdout).unwrap();
        assert!(said.contains("no table at"), "{said}");
    }
    let refused = |config: &str, files, why: &str| {
        let out = once(dir.path(), config, files);
        let said = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success() && said.contains(why), "{said}");
    };
    refused(section, "1", "compact_files");
    refused(r#"{"export": {"uri": "x"}}"#, "2", "the export section");
    refused(&refusing(""), "2", "403");
}

/// Why: the compactor writes the table beside the nodes, and a directory has one writer: it
/// is refused by name before anything in it is touched.
#[test]
fn a_table_in_a_directory_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().join("table").display());
    let out = once(dir.path(), &format!(r#"{{"url": "{url}"}}"#), "2");
    let said = String::from_utf8(out.stderr).unwrap();
    assert!(!out.status.success(), "{said}");
    assert!(said.contains(&url) && said.contains("one writer"), "{said}");
    assert!(!dir.path().join("table").exists());
}

/// Why: a service passes until it is stopped. A pass that fails is logged and tried again.
#[test]
fn without_once_it_passes_on_after_a_failed_one() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("export.json");
    std::fs::write(&config, refusing(r#", "interval_ms": 10"#)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_leader0-export-compactor"))
        .arg("--config")
        .arg(&config)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let said = std::io::BufReader::new(child.stdout.take().unwrap());
    let failed = (std::io::BufRead::lines(said).map_while(Result::ok))
        .filter(|l| l.contains("a pass failed"))
        .take(2)
        .count();
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(failed, 2, "it ended after a pass");
}
