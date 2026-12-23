//! Streams that move in the background, within a budget (features/rebalance.feature).

use leader0_acceptance::*;

/// A budget's burst: a page of a log for each peer followed, paid for once it is here, and here a
/// whole stream.
const BURST: u64 = 5 * 10 * 20_100;

#[when(
    regex = r"^a writer appends (\d+) batches of (\d+) bytes to each of (\d+) streams with (\d+) copies$"
)]
pub async fn append_streams(w: &mut Mesh, n: u64, size: usize, streams: usize, copies: u8) {
    for s in 0..streams {
        let i = new_writer(w, size, copies);
        w.writers[i].stream = format!("session-{s}");
        w.append(i, n).await;
    }
}

/// The bytes node `i` copied: handed to other nodes, and fetched from them.
async fn copied(w: &Mesh, i: usize) -> u64 {
    let m = scrape(w, i).await;
    let copies = |l: &&str| {
        l.starts_with("leader0_handed_off_bytes_total ")
            || l.starts_with("leader0_repair_fetched_bytes_total{")
    };
    let lines = series_of(&m).into_iter().filter(copies);
    lines
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

#[when(
    regex = r"^the operator gives every node the list of all (\d+) nodes, and it moves the streams within the budget$"
)]
pub async fn moves_within(w: &mut Mesh, n: usize) {
    let config = std::fs::read(w.root().join("node-0.json")).unwrap();
    let config: serde_json::Value = serde_json::from_slice(&config).unwrap();
    let rate = config["repair_bytes_per_sec"].as_u64().unwrap();
    let mut before = vec![];
    for i in 0..n {
        before.push(copied(w, i).await);
    }
    let began = Instant::now();
    place(
        w,
        n.to_string(),
        String::new(),
        String::new(),
        String::new(),
    )
    .await;
    settled(w).await;
    let took = began.elapsed().as_secs_f64();
    let mut all = 0;
    for (i, before) in before.into_iter().enumerate() {
        let bytes = copied(w, i).await - before;
        let most = rate as f64 * took + BURST as f64;
        assert!(bytes as f64 <= most, "node {i} copied {bytes} in {took} s");
        all += bytes;
    }
    // (the node added is on three of every four streams)
    assert!(all > 30 * 10 * 20_000 / 2, "only {all} bytes moved");
}

#[then(regex = r"^each of the streams is stored on exactly (\d+) nodes$")]
pub async fn each_stored(w: &mut Mesh, copies: usize) {
    for ws in &w.writers {
        let seqs: Vec<u64> = (0..ws.acked).collect();
        let mut on = vec![];
        for i in 0..w.n {
            match w.fetch(i, ws, &seqs).await.len() as u64 {
                0 => {}
                n if n == ws.acked => on.push(i),
                n => panic!(
                    "node {i} holds {n} of {} batches of {}",
                    ws.acked, ws.stream
                ),
            }
        }
        assert_eq!(on.len(), copies, "{} is on {on:?}", ws.stream);
    }
}

#[then(regex = r"^a cursor reads every batch of each of the streams from every node$")]
pub async fn each_read(w: &mut Mesh) {
    for ws in &w.writers {
        for i in 0..w.n {
            let got = tenant_read(&w.client(), i, &ws.stream).await.unwrap();
            assert_eq!(
                got,
                (0..ws.acked).collect::<Vec<_>>(),
                "{} from node {i}",
                ws.stream
            );
        }
    }
}

#[when(
    regex = r"^node (\d+) is killed with some of its streams handed off and others not, and started again$"
)]
pub async fn killed_midway(w: &mut Mesh, i: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let leaving = metric(w, i, "leader0_streams_leaving").await;
        let released = metric(w, i, "leader0_streams_released_total").await;
        if leaving > 0 && released > 0 {
            break;
        }
        let said = format!("{leaving} streams left, {released} given up");
        assert!(Instant::now() < deadline, "node {i}: {said}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

/// How many of the streams node `i` holds whole.
async fn whole(w: &Mesh, i: usize) -> usize {
    let mut whole = 0;
    for ws in &w.writers {
        let seqs: Vec<u64> = (0..ws.acked).collect();
        whole += (w.fetch(i, ws, &seqs).await.len() as u64 == ws.acked) as usize;
    }
    whole
}

#[when(
    regex = r"^node (\d+) is started, killed with some of the streams back and others not, and started again$"
)]
pub async fn killed_as_it_rebuilds(w: &mut Mesh, i: usize) {
    w.start(i);
    w.wait_ready(i).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    while metric(w, i, "leader0_streams_hot").await == 0 {
        assert!(Instant::now() < deadline, "node {i} gets nothing back");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
    let back = whole(w, i).await;
    assert!(back < w.writers.len(), "it had all {back} streams back");
}

#[then(regex = r"^node (\d+) asked its peers for the streams in at most (\d+) requests$")]
pub async fn asked_in(w: &mut Mesh, i: usize, most: u64) {
    let asked = metric(w, i, "leader0_peer_requests_total{kind=\"FetchLogs\"}").await;
    assert!((1..=most).contains(&asked), "{asked} requests");
}
