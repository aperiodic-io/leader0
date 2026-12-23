//! `leader0-export-compactor --once`, as a cron job runs it: what its exit says.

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

/// Why: an operator's job reads the exit: 0 with nothing to do, from a node's config or its
/// `export` section alone; not 0, with the reason, for what it cannot run or a pass that failed.
/// The nodes' own `compact_files`, 0 beside a compactor, is not its.
#[test]
fn a_pass_s_exit_says_whether_it_failed() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("table");
    std::fs::create_dir(&table).unwrap();
    let section = format!(
        r#"{{"url": "file://{}", "compact_files": 0}}"#,
        table.display()
    );
    for config in [&section, &format!(r#"{{"id": 0, "export": {section}}}"#)] {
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
    refused(&section, "1", "compact_files");
    refused(r#"{"export": {"uri": "x"}}"#, "2", "the export section");
    std::fs::create_dir(table.join("_delta_log")).unwrap();
    std::fs::write(
        table.join("_delta_log/00000000000000000000.json"),
        "no JSON\n",
    )
    .unwrap();
    refused(&section, "2", "a commit's line");
}

/// Why: a service passes until it is stopped. A pass that fails is logged and tried again.
#[test]
fn without_once_it_passes_on_after_a_failed_one() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("table/_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    std::fs::write(log.join("00000000000000000000.json"), "no JSON\n").unwrap();
    let config = dir.path().join("export.json");
    let url = dir.path().join("table");
    let section = format!(
        r#"{{"url": "file://{}", "interval_ms": 10}}"#,
        url.display()
    );
    std::fs::write(&config, section).unwrap();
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
