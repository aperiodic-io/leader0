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
