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
