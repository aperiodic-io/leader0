use super::*;

/// Why: the check is what an operator relies on to keep a node off a plain disk. On this
/// machine's own volume the node starts with the flag exactly when that volume is
/// dm-crypt, says why when it does not, and writes nothing first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_requires_an_encrypted_volume_starts_only_on_one() {
    let d = tempfile::tempdir().unwrap();
    let data = d.path().join("data");
    let mut c = NodeConfig::single(0, "a", data.clone(), "admin".into());
    c.require_encrypted_volume = true;
    let encrypted = encrypted_volume(std::path::Path::new("/sys"), d.path()).unwrap();
    match Node::open(c).await {
        Ok(_) => assert!(encrypted),
        Err(e) => {
            assert!(!encrypted, "{e}");
            assert!(
                e.to_string().contains("is not on an encrypted volume"),
                "{e}"
            );
            assert!(!data.exists(), "the node wrote its directory first");
        }
    }
}
