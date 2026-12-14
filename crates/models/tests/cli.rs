use std::process::Command;

#[test]
fn runner_self_test_passes() {
    let output = Command::new(env!("CARGO_BIN_EXE_leader0-models"))
        .arg("test")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    // (the package's own name: an export renames the runner's, never a byte literal)
    let ok = format!("{}: test ok\n", env!("CARGO_PKG_NAME"));
    assert_eq!(output.stdout, ok.as_bytes());
}

#[test]
fn liveness_cases_explore_beyond_the_initial_state() {
    for case in ["mesh/MC_converge", "mesh/MC_replace_heals"] {
        let output = Command::new(env!("CARGO_BIN_EXE_leader0-models"))
            .args(["pr", case])
            .env_remove("SHARD")
            .env_remove("MODELS_CACHE_DIR")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (_, count) = stdout.split_once(": ").unwrap();
        let (count, _) = count.split_once(" distinct states").unwrap();
        assert!(count.parse::<usize>().unwrap() > 1, "{stdout}");
    }
}
