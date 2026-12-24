//! A prefix suspended by an operator (features/suspend.feature).

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

/// `leader0-node suspend` of the prefix, as it runs: it ends once every node is quiet.
fn suspending(w: &Mesh, prefix: &str, reads: bool) -> Child {
    let mut c = Command::new(node_bin());
    c.args(["suspend", "--prefix", prefix, "--cluster"]);
    c.arg(w.root().join("cluster.json"));
    if reads {
        c.arg("--reads");
    }
    (c.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()).unwrap()
}

/// Waits for it to end, and returns when it had.
async fn quiet(w: &Mesh, c: Child) -> Instant {
    let out = tokio::task::spawn_blocking(move || c.wait_with_output().unwrap());
    let out = tokio::time::timeout(Duration::from_secs(60), out).await;
    let out = out.expect("the command ends").unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}{err}");
    assert!(
        said.contains(&format!("quiet on {} nodes", w.n)),
        "{said}{err}"
    );
    Instant::now()
}

/// The batches of `stream` on each node.
async fn held(w: &Mesh, stream: &str) -> Vec<usize> {
    let mut all = vec![];
    for i in 0..w.n {
        all.push(tenant_read(&w.client(), i, stream).await.unwrap().len());
    }
    all
}

/// Once the command has ended, no batch sent is acknowledged and no node's copy grows, though the
/// writer goes on sending the one it has. (One sent before is stored and answered by then, and its
/// answer may still be on its way here.)
#[when(
    regex = r#"^the operator suspends the writes to prefix "([\w/-]+)" while the writer appends$"#
)]
pub async fn suspend_while_appending(w: &mut Mesh, prefix: String) {
    let stop = Arc::new(AtomicBool::new(false));
    let ws = w.writers.last().unwrap();
    let (stream, name, size) = (ws.stream.clone(), ws.name.clone(), ws.size);
    let mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    let mut mc = Arc::into_inner(mc).unwrap();
    mc.append_deadline = Duration::from_secs(2);
    let mut writer = Writer::new(Arc::new(mc), &stream, &name, ws.epoch, 0, ws.copies);
    writer.next_seq = ws.acked;
    let stopped = stop.clone();
    let appends = tokio::spawn(async move {
        let mut last = Instant::now();
        while !stopped.load(Ordering::Relaxed) {
            let seq = writer.next_seq;
            let p = payload(&name, seq, size);
            let sent = Instant::now();
            if writer.append(&[(seq, &p[..])]).await.is_ok() {
                last = sent;
            }
        }
        (writer.next_seq, last)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let quiet = quiet(w, suspending(w, &prefix, false)).await;
    // (what repair and a copy past the ack's still bring, an append's end: `Rule::Drained` is of
    // the requests, so the nodes may level out for a moment after)
    tokio::time::sleep(Duration::from_secs(2)).await;
    let then = held(w, &stream).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(held(w, &stream).await, then, "a node took a batch");
    stop.store(true, Ordering::Relaxed);
    let (next, last) = appends.await.unwrap();
    assert!(
        last < quiet,
        "sent after the prefix was quiet, and acknowledged"
    );
    let ws = w.writers.last_mut().unwrap();
    assert!(next > ws.acked, "the writer appended nothing before");
    ws.acked = next;
}

#[when(regex = r#"^the operator suspends the (writes|reads and writes) to prefix "([\w/-]+)"$"#)]
pub async fn suspends(w: &mut Mesh, what: String, prefix: String) {
    quiet(w, suspending(w, &prefix, what != "writes")).await;
}

#[when(
    regex = r#"^the operator suspends the writes to prefix "([\w/-]+)", which waits until node (\d+) is started$"#
)]
pub async fn suspend_waits(w: &mut Mesh, prefix: String, node: usize) {
    let mut c = suspending(w, &prefix, false);
    tokio::time::sleep(Duration::from_secs(5)).await;
    if c.try_wait().unwrap().is_some() {
        panic!("ended with a node down: {:?}", c.wait_with_output());
    }
    w.start(node);
    quiet(w, c).await;
}

/// `suspend --take`: a run that goes on from another, of which nothing counts after it.
#[then(
    regex = r#"^the operator takes over the suspension of prefix "([\w/-]+)", which (is suspended|had been lifted)$"#
)]
pub async fn takes_over(w: &mut Mesh, prefix: String, is: String) {
    let asked = Control::Suspension {
        prefix: prefix.clone(),
        token: 0,
    };
    let Ok(ControlResp::Suspension { now: Some(was), .. }) = w.client().control(0, &asked).await
    else {
        panic!("{prefix} was never suspended")
    };
    let (ok, said) = operator(w, &["suspend", "--take", "--prefix", &prefix]).await;
    assert_eq!(ok, is == "is suspended", "{said}");
    let want = if ok { "quiet on" } else { "is not suspended" };
    assert!(said.contains(want), "{said}");
    let token = was.token.to_string();
    let late = ["resume", "--token", &token, "--prefix", &prefix];
    let (ok, said) = operator(w, &late).await;
    assert!(!ok && said.contains("a later run"), "{said}");
}

#[when(regex = r#"^the operator resumes prefix "([\w/-]+)"$"#)]
pub async fn resumes(w: &mut Mesh, prefix: String) {
    let (ok, said) = operator(w, &["resume", "--prefix", &prefix]).await;
    assert!(ok, "{said}");
}

#[then("the reader's tail ends, and says the stream is suspended")]
pub async fn tail_suspended(w: &mut Mesh) {
    let (t, _) = w.tail.as_mut().unwrap();
    let e = loop {
        let end = tokio::time::timeout(Duration::from_secs(20), t.next()).await;
        match end.expect("the tail says something").expect("an end, said") {
            Ok(_) => continue,
            Err(e) => break e.to_string(),
        }
    };
    assert!(e.contains("is suspended"), "{e}");
}
