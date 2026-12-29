//! A prefix copied into another cluster by an operator (features/copy.feature).

use super::*;

/// The token of the other cluster's suspension.
const TOKEN: &str = "7";

/// Another world: as many nodes, configured alike.
#[given("another cluster like it")]
pub async fn another(w: &mut Mesh) {
    let mut other = Mesh::default();
    let root = w.root().join("node-0.json");
    let c: serde_json::Value = serde_json::from_slice(&std::fs::read(root).unwrap()).unwrap();
    let mb = |k: &str| c[k].as_u64().map(|b| b >> 20);
    let retention = mb("retention_bytes").map_or(String::new(), |b| b.to_string());
    let none = String::new;
    super::cluster(
        &mut other,
        w.n,
        mb("segment_size").unwrap(),
        retention,
        none(),
        none(),
        none(),
        none(),
        none(),
        ", where the nodes keep the control plane".into(),
        none(),
        none(),
        none(),
        none(),
        none(),
    )
    .await;
    w.other = Some(Box::new(other));
}

#[when(
    regex = r#"^the operator suspends the reads and writes to prefix "([\w/-]+)" in the other cluster$"#
)]
pub async fn suspends_there(w: &mut Mesh, prefix: String) {
    let other = w.other.as_ref().unwrap();
    let args = ["suspend", "--reads", "--token", TOKEN, "--prefix", &prefix];
    let (ok, said) = operator(other, &args).await;
    assert!(ok, "{said}");
    w.token_there = Some(TOKEN.into());
}

#[when(regex = r#"^the operator resumes prefix "([\w/-]+)" in the other cluster$"#)]
pub async fn resumes_there(w: &mut Mesh, prefix: String) {
    let other = w.other.as_ref().unwrap();
    let args = ["resume", "--token", TOKEN, "--prefix", &prefix];
    let (ok, said) = operator(other, &args).await;
    assert!(ok, "{said}");
    // (a node that has not heard of it yet says "ask again later", which the steps' reads do not)
    let token = TOKEN.parse().unwrap();
    let asked = Control::Suspension { prefix, token };
    let until = Instant::now() + Duration::from_secs(20);
    for node in 0..other.n {
        loop {
            match other.client().control(node, &asked).await {
                Ok(ControlResp::Suspension { now: Some(s), .. }) if s.level.is_none() => break,
                r => assert!(Instant::now() < until, "node {node}: {r:?}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[when(regex = r#"^the operator copies prefix "([\w/-]+)" to the other cluster$"#)]
pub async fn copies(w: &mut Mesh, prefix: String) {
    let from = w.root().join("cluster.json");
    let mut args = vec![
        "copy",
        "--prefix",
        &prefix,
        "--from",
        from.to_str().unwrap(),
    ];
    if let Some(t) = &w.token_there {
        args.extend(["--token", t]);
    }
    let (ok, said) = operator(w.other.as_ref().unwrap(), &args).await;
    assert!(ok && said.contains("1 streams"), "{said}");
}

/// A copy that the death of a node of the other cluster ends: the node is killed with `kill -9`
/// while the copy runs, and the copy fails or ends as it may.
#[when(
    regex = r#"^node (\d+) of the other cluster is killed during a copy of prefix "([\w/-]+)" there$"#
)]
pub async fn killed_during_copy(w: &mut Mesh, node: usize, prefix: String) {
    let from = w.root().join("cluster.json");
    let other = w.other.as_mut().unwrap();
    let to = other.root().join("cluster.json");
    let mut wait = Duration::from_millis(400);
    loop {
        let mut copy = std::process::Command::new(node_bin());
        copy.args(["copy", "--prefix", &prefix, "--from"])
            .arg(&from);
        copy.args(["--token", TOKEN, "--cluster"]).arg(&to);
        let mut run = copy
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        tokio::time::sleep(wait).await;
        let during = run.try_wait().unwrap().is_none();
        if during {
            other.kill(node);
        }
        let _ = run.wait();
        if during {
            return;
        }
        // (it ended before the node died: once more, the node killed sooner)
        other.kill(node);
        other.start(node);
        wait /= 2;
        assert!(
            wait >= Duration::from_millis(10),
            "every copy ended before its node died"
        );
    }
}

#[when(regex = r#"^node (\d+) of the other cluster is started$"#)]
pub async fn started_there(w: &mut Mesh, node: usize) {
    w.other.as_mut().unwrap().start(node);
}

#[when("every node of the other cluster is killed and started")]
pub async fn restarted_there(w: &mut Mesh) {
    let other = w.other.as_mut().unwrap();
    for i in 0..other.n {
        other.kill(i);
    }
    for i in 0..other.n {
        other.start(i);
    }
}

/// From here on the steps are about the other cluster, and the writers go on there.
#[when("the clients go over to the other cluster")]
pub async fn go_over(w: &mut Mesh) {
    let mut other = w.other.take().unwrap();
    std::mem::swap(w, &mut other);
    w.writers = std::mem::take(&mut other.writers);
    // (the first cluster goes on: nothing of the second's needs it, and nothing says so)
    w.other = Some(other);
}

#[then("every node is whole to the end of the writer's stream, and no longer holds its beginning")]
pub async fn whole_to_the_end(w: &mut Mesh) {
    let ws = w.writers.last().unwrap();
    let c = Control::Read {
        stream: ws.stream.clone(),
        from_time_us: 0,
        limit: 1,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    for i in 0..w.n {
        loop {
            let ControlResp::Read { coverage, .. } = w.client().control(i, &c).await.unwrap()
            else {
                panic!("not a read")
            };
            // (an append's copies past those it waited for arrive a moment later)
            if coverage
                .iter()
                .any(|f| f.log.writer == ws.name && f.contiguous == ws.acked)
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {i}: {coverage:?}, {}",
                ws.acked
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let read = tenant_read(&w.client(), i, &ws.stream).await.unwrap();
        assert!(
            !read.is_empty() && (read.len() as u64) < ws.acked,
            "{}",
            read.len()
        );
    }
}

#[then(
    regex = r#"^a reader resuming from reader group "(\w+)"'s position reads batches (\d+) to (\d+) of the writer's stream from node (\d+)$"#
)]
pub async fn resumes_from_position(w: &mut Mesh, group: String, from: u64, to: u64, i: usize) {
    let stream = w.writers.last().unwrap().stream.clone();
    let q = Control::Position {
        group,
        stream: stream.clone(),
    };
    let at = w
        .client()
        .control(i, &q)
        .await
        .unwrap()
        .cursor()
        .expect("a position");
    let seqs = cursor_seqs_from(w, i, &stream, at).await;
    assert_eq!(seqs, (from..=to).collect::<Vec<_>>(), "node {i}");
}
