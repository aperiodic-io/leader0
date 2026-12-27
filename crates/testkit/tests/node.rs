//! The testkit against the node it starts: what a test may count on from it.
use std::process::{Command, Stdio};
use std::time::Duration;

/// Why: a test kills its node to see what a client is left with, and reads the node again after.
/// What was acknowledged is there after a SIGKILL and a restart, at the same address, for the same
/// client; and nothing answers in between.
#[tokio::test]
async fn a_killed_node_comes_back_at_its_address_with_what_it_acknowledged() {
    let mut node = leader0_testkit::node().start().await;
    let (client, at, first) = (node.client(), node.addr(), node.pid());
    let mut p = client.producer("s", "w");
    p.send(0, &[], b"one");
    p.sync().await.unwrap();
    node.kill();
    assert_eq!(node.pid(), None);
    assert!(tokio::net::TcpStream::connect(at).await.is_err());
    node.restart().await;
    assert!(node.addr() == at && node.pid() != first);
    let from = leader0_client::Start::Beginning;
    let mut reader = client.consumer("s", "g", from).await.unwrap();
    let got = reader.poll(1 << 20).await.unwrap();
    let got: Vec<_> = got.iter().map(|e| &e.payload[..]).collect();
    assert_eq!(got, [b"one"]);
    // (and stopped as a supervisor stops it, it exits 0: `stop` checks)
    node.stop().await;
    assert!(tokio::net::TcpStream::connect(at).await.is_err());
}

/// Why: a config a test gets wrong fails at the start, with what the node said of it, not 30
/// seconds later with nothing.
#[tokio::test]
#[should_panic(expected = "the packs store is gone")]
async fn a_node_that_refuses_its_config_fails_the_test_with_its_reason() {
    let node = leader0_testkit::node().set("packs", serde_json::json!({"dir": "x"}));
    node.start().await;
}

/// Why: a runner that kills a test (a timeout, a mutant's first failure) runs no `Drop`: the node
/// would go on, with its port and its directory, for every test after. It ends with the test's
/// process, whose own thread that asked for it has ended long before.
#[test]
fn a_node_ends_with_the_process_that_started_it_however_that_ends() {
    const HOLD: &str = "LEADER0_TESTKIT_HOLDS_A_NODE";
    if std::env::var_os(HOLD).is_some() {
        // the test's process: a node started from a thread that ends, then a wait for the kill
        let start = || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(leader0_testkit::node().start())
        };
        let node = std::thread::spawn(start).join().unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            std::net::TcpStream::connect(node.addr()).is_ok(),
            "it outlives the thread"
        );
        println!("\npid {}", node.pid().unwrap());
        std::thread::sleep(Duration::from_secs(60));
        return;
    }
    let name = "a_node_ends_with_the_process_that_started_it_however_that_ends";
    // (the node's directory, which its killed process does not remove, goes with this one)
    let dir = tempfile::tempdir().unwrap();
    let mut test = Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture"])
        .env(HOLD, "1")
        .env("TMPDIR", dir.path())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::BufRead;
    let said = std::io::BufReader::new(test.stdout.take().unwrap()).lines();
    let pid = said
        .map_while(Result::ok)
        .find_map(|l| l.strip_prefix("pid ").map(str::to_owned))
        .expect("the node's pid");
    // (gone, or a zombie whose parent has yet to collect it)
    let runs = || {
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .is_ok_and(|s| !s.rsplit(") ").next().unwrap().starts_with('Z'))
    };
    assert!(runs());
    test.kill().unwrap();
    test.wait().unwrap();
    for _ in 0..500 {
        if !runs() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = Command::new("kill").args(["-9", &pid]).status();
    panic!("the node {pid} outlived the test's process");
}

/// Why: a test that starts several nodes in turn keeps none of the dropped ones running, with their
/// ports and directories.
#[tokio::test]
async fn a_dropped_node_is_gone() {
    let node = leader0_testkit::node().start().await;
    let proc = format!("/proc/{}", node.pid().unwrap());
    let proc = std::path::Path::new(&proc);
    assert!(proc.exists());
    drop(node);
    assert!(!proc.exists());
}

/// Why: a test asks a node what it counted (the feeds opened on it) and cannot look into it: it
/// reads what an operator does, also once the node was started again.
#[tokio::test]
async fn a_node_says_its_metrics() {
    let mut node = leader0_testkit::node().start().await;
    for _ in 0..2 {
        let said = node.metrics().await;
        assert!(said.starts_with("# "), "the body alone: {said}");
        assert!(said.contains("leader0_requests_total"), "{said}");
        node.restart().await;
    }
}

/// Why: a test of a node that is not there needs an address that refuses every call.
#[tokio::test]
async fn a_reserved_port_refuses_calls_while_it_is_held() {
    let (held, at) = leader0_testkit::reserve();
    let said = tokio::net::TcpStream::connect(at).await.unwrap_err();
    assert_eq!(said.kind(), std::io::ErrorKind::ConnectionRefused);
    drop(held);
}
