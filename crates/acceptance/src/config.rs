//! features/config.feature: a node's config as an operator edits it, by hand, and what a
//! `leader0-node` command says of a setting or a command it does not have.

use super::*;

/// `"<field>": <json>` set in a node's config, at its top or in a class of its streams.
#[when(
    regex = r#"^the operator writes "(\w+)": (.+?) into (?:the class "([^"]+)" of )?node (\d+)'s config$"#
)]
pub async fn write_setting(w: &mut Mesh, field: String, value: String, class: String, i: usize) {
    let (p, mut v) = node_config(w, i);
    let value: serde_json::Value = serde_json::from_str(&value).unwrap();
    match class.as_str() {
        "" => v[&field] = value,
        class => v["streams"][class][&field] = value,
    }
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

/// A command of the node's binary, on node `i`'s config, that fails and says `told`.
#[then(
    regex = r#"^the operator running "leader0-node (\w+)" on node (\d+)'s config is told "([^"]+)"$"#
)]
pub async fn command_refused(w: &mut Mesh, command: String, i: usize, told: String) {
    let config = w.root().join(format!("node-{i}.json"));
    let out = Command::new(w.bin(i))
        .arg(&command)
        .arg("--config")
        .arg(&config)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && said.contains(&told), "{said}");
}
