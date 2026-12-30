//! The derived Parquet + Delta Log export (features/export.feature): an export class as an
//! operator writes it, and its table read as an engine reads it, by DuckDB's `delta_scan` or
//! by the Delta log replayed and its live Parquet files read (`leader0_node::export::scan`),
//! from the directory alone.

use super::*;
use leader0_node::export::{Row, escape, live_files_iceberg, scan, scan_iceberg};

pub fn table(w: &Mesh) -> PathBuf {
    // (a cluster's nodes share the directory: on one host with no disk failing, as
    // object_store::archive_dir says)
    // (the S3 stand-in keeps an object as a file of its bucket's directory)
    let s3 = w.root().join("s3");
    match s3.exists() {
        true => s3.join("bucket/leader0"),
        false => w.root().join("table"),
    }
}

/// The table of `stream`: a node alone's at the directory, a cluster's under it by the
/// stream's tenant (`_`: none).
pub fn table_of(w: &Mesh, stream: &str) -> PathBuf {
    let root = table(w);
    match root.join("_delta_log").exists() || root.join("metadata").exists() {
        true => root,
        false => root.join(leader0_node::archive::scope(stream)),
    }
}

/// Which format the table at `dir` is: `delta` or `iceberg`.
pub fn format_of(dir: &Path) -> &'static str {
    match dir.join("metadata").exists() && !dir.join("_delta_log").exists() {
        true => "iceberg",
        false => "delta",
    }
}

/// The rows of `stream` the table holds now (none while it has no log yet).
pub async fn rows(w: &Mesh, stream: &str) -> Vec<Row> {
    let dir = table_of(w, stream);
    let url = format!("file://{}", dir.display());
    let all = match format_of(&dir) {
        "iceberg" => scan_iceberg(&url).await.unwrap_or_default(),
        _ => scan(&url).await.unwrap_or_default(),
    };
    let mut got: Vec<Row> = (all.into_iter())
        .filter(|(p, r)| p.topic == stream && r.stream == stream)
        .map(|(_, r)| r)
        .collect();
    got.sort_by(|a, b| (&a.writer, a.epoch, a.seq).cmp(&(&b.writer, b.epoch, b.seq)));
    got
}

/// Waits up to `secs` for `ok` of the rows of `stream`, and says what it last saw.
pub async fn within(w: &Mesh, secs: u64, stream: &str, ok: impl Fn(&[Row]) -> bool) -> Vec<Row> {
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let got = rows(w, stream).await;
        if ok(&got) {
            return got;
        }
        let seqs: Vec<(String, u64, u64)> = got
            .iter()
            .map(|r| (r.writer.clone(), r.epoch, r.seq))
            .collect();
        assert!(
            Instant::now() < deadline,
            "stream {stream:?} in the table: {seqs:?}; node 0: {}",
            w.node_log(0)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[given(
    regex = r#"^the operator exports class "([\w./*-]+)" of node (\d+) to (a directory|the S3 stand-in) every (\d+) ms(?:, partitioned by the JSON field "([^"]+)" as "(\w+)" with at most (\d+) partitions a commit, with the double "(\w+)" from "([^"]+)")?(?:, merging a partition's files once it holds (\d+))?(, with a checkpoint every commit)?(?: as "(delta|iceberg)")?$"#
)]
#[allow(clippy::too_many_arguments)]
pub async fn exports(
    w: &mut Mesh,
    class: String,
    i: usize,
    to: String,
    ms: u64,
    field: String,
    name: String,
    most: String,
    col: String,
    col_from: String,
    merge: String,
    checkpoint: String,
    format: String,
) {
    let (p, mut v) = node_config(w, i);
    v["export"] = serde_json::json!({
        "url": format!("file://{}", table(w).display()),
        "interval_ms": ms,
        "max_delay_ms": 0,
        "dedup_window_ms": 300_000,
        "compact_grace_ms": 0,
    });
    if to == "the S3 stand-in" {
        let export = v["export"].take();
        v["export"] = crate::tiered::s3_store(w, &w.root().join("s3"), export).await;
    }
    if !merge.is_empty() {
        v["export"]["compact_files"] = merge.parse::<u64>().unwrap().into();
    }
    if !checkpoint.is_empty() {
        v["export"]["checkpoint_interval"] = 1.into();
    }
    if !format.is_empty() {
        v["export"]["format"] = format.into();
    }
    if !field.is_empty() {
        v["export"]["key"] = serde_json::json!({ "name": name, "from": { "json": field } });
        v["export"]["max_open_partitions"] = most.parse::<u64>().unwrap().into();
        v["export"]["columns"] =
            serde_json::json!([{ "name": col, "from": { "json": col_from }, "type": "double" }]);
    }
    v["streams"][&class] = serde_json::json!({ "export": true });
    w.class_hook(&class, "stream", &mut v["streams"][&class]);
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of the export table reads stream "([\w./-]+)"'s (\d+) events once each, under topic "([\w./-]+)" and day "([\d-]+)", the one with no event time under the day it was accepted$"#
)]
pub async fn duckdb_reads(
    w: &mut Mesh,
    secs: u64,
    stream: String,
    n: usize,
    topic: String,
    day: String,
) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let sql = format!(
        "INSTALL delta; LOAD delta; SELECT topic, dt, stream, writer, seq, octet_length(payload) AS len \
         FROM delta_scan('{}') WHERE topic = '{stream}' ORDER BY seq",
        table(w).display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let out = Command::new("duckdb")
            .args(["-json", "-c", &sql])
            .output()
            .expect("the duckdb CLI on PATH (scripts/duckdb.sh)");
        let text = String::from_utf8_lossy(&out.stdout);
        let got: Vec<serde_json::Value> = serde_json::from_str(text.trim()).unwrap_or_default();
        let want: Vec<u64> = (0..n as u64).collect();
        let seqs: Vec<u64> = got.iter().map(|r| r["seq"].as_u64().unwrap()).collect();
        if seqs == want {
            // (the writer's event times are its sequences: the first's is 0, none, and its
            // day is the one it was accepted, today's or, across midnight, yesterday's)
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let accepted = [now, now - 120_000_000].map(|t| leader0_node::export::day_hour(t).0);
            for r in &got {
                let dt = r["dt"].as_str().unwrap();
                match r["seq"].as_u64() {
                    Some(0) => assert!(accepted.iter().any(|d| d == dt), "{dt}"),
                    _ => assert_eq!(dt, day),
                }
                assert_eq!(
                    (&r["topic"], &r["stream"]),
                    (&topic.clone().into(), &stream.clone().into())
                );
                assert_eq!(
                    (&r["writer"], &r["len"]),
                    (&ws.name.clone().into(), &ws.size.into())
                );
            }
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DuckDB read {seqs:?}: {}{}",
            text,
            String::from_utf8_lossy(&out.stderr)
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[when(
    regex = r#"^node (\d+) is killed (\d+) times at a moment of its passes as it compacts the export table, the writer appending (\d+) batches a pass apart before each, and started again$"#
)]
pub async fn killed_compacting(w: &mut Mesh, i: usize, times: usize, batches: u64) {
    use rand::Rng;
    let writer = w.writers.len() - 1;
    for _ in 0..times {
        // (a pass every 100 ms: each commits a file of what came, and merges it with the
        // partition's file, so the node is killed within a compaction or close to one)
        for _ in 0..batches {
            w.append(writer, 1).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let at = rand::rng().random_range(0..150);
        tokio::time::sleep(Duration::from_millis(at)).await;
        w.kill(i);
        w.start(i);
        w.wait_ready(i).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds each of the export table's partitions of stream "([\w./-]+)" is one file$"#
)]
pub async fn one_file(w: &mut Mesh, secs: u64, stream: String) {
    let url = format!("file://{}", table(w).display());
    let dir = format!("topic={}/", escape(&stream));
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let live = match format_of(&table(w)) {
            "iceberg" => live_files_iceberg(&url).await.unwrap(),
            _ => leader0_node::export::live_files(&url).await.unwrap(),
        };
        let of: Vec<&String> = live.iter().filter(|f| f.starts_with(&dir)).collect();
        let mut parts: Vec<&str> = of.iter().map(|f| f.rsplit_once('/').unwrap().0).collect();
        parts.dedup();
        if !of.is_empty() && parts.len() == of.len() {
            return;
        }
        assert!(Instant::now() < deadline, "live files: {of:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(
    regex = r#"^within (\d+) seconds the export table's Delta log holds a checkpoint, and its commits up to it are deleted as Delta's log cleanup does$"#
)]
pub async fn log_cleaned(w: &mut Mesh, secs: u64) {
    let log = table(w).join("_delta_log");
    let deadline = Instant::now() + Duration::from_secs(secs);
    let last = loop {
        if let Ok(b) = std::fs::read(log.join("_last_checkpoint")) {
            break serde_json::from_slice::<serde_json::Value>(&b).unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "no checkpoint: {}",
            w.node_log(0)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let v = last["version"].as_u64().unwrap();
    assert!(log.join(format!("{v:020}.checkpoint.parquet")).exists());
    for e in std::fs::read_dir(&log).unwrap().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        let commit = name
            .strip_suffix(".json")
            .and_then(|n| n.parse::<u64>().ok());
        if commit.is_some_and(|n| n <= v) {
            std::fs::remove_file(e.path()).unwrap();
        }
    }
    assert!(!log.join(format!("{:020}.json", 0)).exists());
}

/// The names in the table's Delta log, sorted.
fn delta_log_names(w: &Mesh) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(table(w).join("_delta_log"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names
}

/// Bit 3 of byte 12 of the newest checkpoint: inside its first page's header, where the
/// `delta_log` fuzz target found the `parquet` crate's reader asserting on a length
/// (`export::props::a_damaged_checkpoint_panic_is_an_error`). The log's names are kept for the
/// step that says the table is as it was.
#[when(
    regex = r"^one byte of the export table's newest checkpoint is damaged where the Parquet reader panicked on it$"
)]
pub async fn checkpoint_damaged(w: &mut Mesh) {
    let names = delta_log_names(w);
    let newest = (names.iter().rev())
        .find(|n| n.ends_with(".checkpoint.parquet"))
        .expect("the table has a checkpoint");
    let at = table(w).join("_delta_log").join(newest);
    let mut b = std::fs::read(&at).unwrap();
    b[12] ^= 8;
    std::fs::write(&at, b).unwrap();
    w.delta_log_at_damage = names;
    w.log_from.insert(0, w.node_log(0).len());
}

/// A Parquet file of one column whose one page says it inflates to 2 GiB - 1
/// (`export_tests::props_bounds::a_page_that_says_it_inflates_to_gigabytes_is_refused`).
#[rustfmt::skip]
const LYING_PARQUET: &[u8] = &[
    0x50, 0x41, 0x52, 0x31, 0x15, 0x00, 0x15, 0xfe, 0xff, 0xff, 0xff, 0x0f, 0x15, 0x1c, 0x2c, 0x15, 0x02, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x05, 0x29, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x78, 0x15, 0x02, 0x19, 0x2c, 0x48, 0x01, 0x72, 0x15, 0x02, 0x00, 0x15, 0x0c, 0x25, 0x00, 0x18, 0x01, 0x63, 0x00, 0x16, 0x02, 0x19, 0x1c, 0x19, 0x1c, 0x26, 0x08, 0x1c, 0x15, 0x0c, 0x19, 0x15, 0x00, 0x19, 0x18, 0x01, 0x63, 0x15, 0x0c, 0x16, 0x02, 0x16, 0x46, 0x16, 0x46, 0x26, 0x08, 0x00, 0x00, 0x16, 0x46, 0x16, 0x02, 0x00, 0x00, 0x36, 0x00, 0x00, 0x00, 0x50, 0x41, 0x52, 0x31,
];

#[when(
    regex = r"^the export table's newest checkpoint is replaced by one whose page says it holds 2 GiB$"
)]
pub async fn checkpoint_lies(w: &mut Mesh) {
    let names = delta_log_names(w);
    let newest = (names.iter().rev())
        .find(|n| n.ends_with(".checkpoint.parquet"))
        .expect("the table has a checkpoint");
    let at = table(w).join("_delta_log").join(newest);
    std::fs::write(&at, LYING_PARQUET).unwrap();
    w.delta_log_at_damage = names;
    w.log_from.insert(0, w.node_log(0).len());
}

#[then(
    regex = r"^the export table's Delta log holds what it held when its checkpoint was damaged$"
)]
pub async fn delta_log_as_it_was(w: &mut Mesh) {
    assert_eq!(delta_log_names(w), w.delta_log_at_damage);
}

/// An export class's local retention, beside what its class says (a pass every 200 ms, not ten
/// seconds).
#[given(regex = r#"^class "([\w./*-]+)" of node (\d+) keeps at most (\d+) bytes a stream$"#)]
pub async fn class_keeps(w: &mut Mesh, class: String, i: usize, bytes: u64) {
    let (p, mut v) = node_config(w, i);
    v["retention_interval_ms"] = 200.into();
    v["streams"][&class]["retention_bytes"] = bytes.into();
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
    w.kill(i);
    w.start(i);
    w.wait_ready(i).await;
}

/// `what` in node `i`'s log since its last start `n` times: a pass that fails says why, and
/// the next pass goes on (a pass whose task ended would say it once).
#[then(regex = r#"^node (\d+)'s log says "([^"]+)" at (\d+) passes within (\d+) seconds$"#)]
pub async fn log_says_at_passes(w: &mut Mesh, i: usize, what: String, n: usize, secs: u64) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    let from = w.log_from.get(&i).copied().unwrap_or(0);
    loop {
        let log = w.node_log(i);
        let said = log.get(from..).map_or(0, |l| l.matches(&what).count());
        if said >= n {
            return;
        }
        assert!(Instant::now() < deadline, "{said} times: {log}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[when(
    regex = r"^the export table's commits are rewritten as delta-rs writes them, with commitInfo and no final newline$"
)]
pub async fn commits_lose_their_newline(w: &mut Mesh) {
    let log = table(w).join("_delta_log");
    let mut n = 0;
    for e in std::fs::read_dir(&log).unwrap().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if name.strip_suffix(".json").is_some_and(|v| v.len() == 20) {
            // (commitInfo first, as delta-rs writes it, and the final newline dropped)
            let mut b = br#"{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"#.to_vec();
            b.push(b'\n');
            b.extend(std::fs::read(e.path()).unwrap());
            assert_eq!(b.pop(), Some(b'\n'), "{name}");
            std::fs::write(e.path(), b).unwrap();
            n += 1;
        }
    }
    assert!(n > 0, "the table has no commit");
}

#[when(regex = r#"^node (\d+)'s config exports to a directory with the format "(\w+)"$"#)]
pub async fn config_exports_format(w: &mut Mesh, i: usize, format: String) {
    let (p, mut v) = node_config(w, i);
    v["export"] = serde_json::json!({
        "url": format!("file://{}", table(w).display()),
        "format": format,
    });
    v["streams"]["raw.*"] = serde_json::json!({ "export": true });
    std::fs::write(&p, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's delta_scan of the export table reads stream "([\w./-]+)"'s (\d+) events once each$"#
)]
pub async fn duckdb_reads_once(w: &mut Mesh, secs: u64, stream: String, n: u64) {
    let sql = format!(
        "SELECT seq FROM delta_scan('{}') WHERE topic = '{stream}' ORDER BY seq",
        table(w).display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let got: Vec<u64> = duckdb(&sql)
            .iter()
            .map(|r| r["seq"].as_u64().unwrap())
            .collect();
        if got == (0..n).collect::<Vec<_>>() {
            return;
        }
        assert!(Instant::now() < deadline, "DuckDB read {got:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[when(
    regex = r#"^node (\d+) is killed once the export table holds a file of stream "([\w./-]+)"$"#
)]
pub async fn killed_mid_export(w: &mut Mesh, i: usize, stream: String) {
    within(w, 30, &stream, |r| !r.is_empty()).await;
    w.kill(i);
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds the writer's (\d+) events of stream "([\w./-]+)", each once$"#
)]
pub async fn holds_the_writers(w: &mut Mesh, secs: u64, n: usize, stream: String) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let (name, epoch, size) = (ws.name.clone(), ws.epoch, ws.size);
    let got = within(w, secs, &stream, |r| r.len() >= n).await;
    let want: Vec<(String, u64, u64, Vec<u8>)> = (0..n as u64)
        .map(|seq| (name.clone(), epoch, seq, payload(&name, seq, size)))
        .collect();
    let got: Vec<(String, u64, u64, Vec<u8>)> = got
        .into_iter()
        .map(|r| (r.writer, r.epoch, r.seq, r.payload))
        .collect();
    assert_eq!(got, want);
}

pub async fn holds(w: &Mesh, secs: u64, n: usize, stream: &str, key: &str) {
    let got = within(w, secs, stream, |r| r.len() == n).await;
    if !key.is_empty() {
        assert!(got.iter().all(|r| r.key == key.as_bytes()), "{got:?}");
    }
    // (and stays so: a later pass adds no copy)
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(rows(w, stream).await.len(), n);
}

#[when(
    regex = r#"^within (\d+) seconds the export table holds (\d+) events? of stream "([\w./-]+)"$"#
)]
pub async fn holds_when(w: &mut Mesh, secs: u64, n: usize, stream: String) {
    holds(w, secs, n, &stream, "").await;
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds (\d+) events? of stream "([\w./-]+)", with dedup key "(\w+)"$"#
)]
pub async fn holds_keyed(w: &mut Mesh, secs: u64, n: usize, stream: String, key: String) {
    holds(w, secs, n, &stream, &key).await;
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds no event of stream "([\w./-]+)" and (\d+) of stream "([\w./-]+)"$"#
)]
pub async fn holds_none_of(w: &mut Mesh, secs: u64, gone: String, n: usize, other: String) {
    within(w, secs, &gone, |r| r.is_empty()).await;
    assert_eq!(rows(w, &other).await.len(), n);
}

pub fn files(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return vec![];
    };
    let mut out = vec![];
    for e in rd.flatten() {
        match e.path().is_dir() {
            true => out.extend(files(&e.path())),
            false => out.push(e.path()),
        }
    }
    out
}

#[then(
    regex = r#"^within (\d+) seconds no Parquet file of stream "([\w./-]+)" is left in the export directory$"#
)]
pub async fn no_file_left(w: &mut Mesh, secs: u64, stream: String) {
    let dir = format!("topic={}", escape(&stream));
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let left: Vec<PathBuf> = (files(&table(w)).into_iter())
            .filter(|p| {
                p.to_string_lossy().contains(&dir) && p.extension().is_some_and(|x| x == "parquet")
            })
            .collect();
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "left: {left:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds stream "([\w./-]+)"'s session, its requests byte for byte, each once$"#
)]
pub async fn holds_session(w: &mut Mesh, secs: u64, stream: String) {
    let n = w.session.len();
    let got = within(w, secs, &stream, |r| r.len() >= n).await;
    let payloads: Vec<Vec<u8>> = got.into_iter().map(|r| r.payload).collect();
    assert_eq!(payloads.len(), n, "each once");
    assert!(payloads == w.session, "the session's requests, in order");
}

#[when(
    regex = r#"^a writer appends (\d+) batches of (\d+) JSON events, each of another symbol, to stream "([\w./-]+)"$"#
)]
pub async fn symbols(w: &mut Mesh, batches: u64, each: u64, stream: String) {
    let mut writer = Writer::new(w.client(), &stream, "bomb", 1, 0, 1);
    for b in 0..batches {
        let events: Vec<(u64, Vec<u8>)> = (0..each)
            .map(|j| {
                let n = b * each + j;
                let e = serde_json::json!({ "symbol": format!("S{n}"), "price": n as f64 + 0.5 });
                (n, serde_json::to_vec(&e).unwrap())
            })
            .collect();
        let refs: Vec<(u64, &[u8])> = events.iter().map(|(t, p)| (*t, &p[..])).collect();
        writer.append(&refs).await.unwrap();
    }
}

/// A metric's value in node `i`'s `/metrics`.
pub async fn metric(w: &Mesh, i: usize, name: &str) -> f64 {
    let body = scrape(w, i).await;
    let line = body.lines().find(|l| l.starts_with(&format!("{name} ")));
    line.and_then(|l| l.split(' ').nth(1)?.parse().ok())
        .unwrap_or_else(|| panic!("{name} in {body}"))
}

#[then(
    regex = r#"^within (\d+) seconds the export table holds stream "([\w./-]+)"'s (\d+) events, each with its price, in at most (\d+) "(\w+)" partitions a commit and the rest under "_other"$"#
)]
pub async fn bomb_held(
    w: &mut Mesh,
    secs: u64,
    stream: String,
    n: usize,
    most: usize,
    name: String,
) {
    let url = format!("file://{}", table(w).display());
    within(w, secs, &stream, |r| r.len() >= n).await;
    let all = scan(&url).await.unwrap();
    assert_eq!(all.len(), n, "each once");
    let mut other = 0;
    for (p, r) in &all {
        let doc: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
        let price = doc["price"].as_f64().unwrap();
        assert_eq!(r.cols, vec![Some(leader0_node::export::Val::Double(price))]);
        let (key, v) = p.key.clone().unwrap();
        assert_eq!(key, name);
        let v = v.unwrap();
        if v == "_other" {
            other += 1;
            continue;
        }
        assert_eq!(v, doc["symbol"].as_str().unwrap(), "its own partition");
    }
    // (the files a commit put, from the directory: `<min>-<max>-<node>-<version>_<n>-<r>.parquet`)
    let mut per: std::collections::BTreeMap<String, usize> = Default::default();
    for f in files(&table(w))
        .iter()
        .filter(|f| f.extension().is_some_and(|x| x == "parquet"))
    {
        let s = f.to_string_lossy();
        if s.contains(&format!("{name}=_other")) {
            continue;
        }
        let file = f.file_name().unwrap().to_string_lossy().to_string();
        let version = file
            .rsplit('-')
            .nth(1)
            .unwrap()
            .split('_')
            .next()
            .unwrap()
            .to_string();
        *per.entry(version).or_default() += 1;
    }
    assert!(
        per.values().all(|&k| k <= most),
        "key partitions a commit: {per:?}"
    );
    assert!(
        other >= n - per.values().sum::<usize>(),
        "{other} under _other"
    );
    assert!(other > 0, "the bomb lands in _other");
}

#[then(
    regex = r"^node (\d+)'s metrics count (\d+) rows exported, in at most (\d+) files a commit$"
)]
pub async fn puts_bounded(w: &mut Mesh, i: usize, rows: u64, most: u64) {
    assert_eq!(metric(w, i, "leader0_export_rows_total").await as u64, rows);
    let files = metric(w, i, "leader0_export_files_total").await as u64;
    let commits = metric(w, i, "leader0_export_commits_total").await as u64;
    assert!(
        commits > 0 && files <= most * commits,
        "{files} files in {commits} commits"
    );
    assert_eq!(metric(w, i, "leader0_export_skipped_total").await, 0.0);
}

#[when("every Parquet file of the export table is gone from the directory")]
pub async fn data_files_gone(w: &mut Mesh) {
    fn remove(dir: &std::path::Path) -> usize {
        let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
        let mut n = 0;
        for p in entries {
            if p.is_dir() {
                n += remove(&p);
            } else if p.extension().is_some_and(|x| x == "parquet") {
                std::fs::remove_file(p).unwrap();
                n += 1;
            }
        }
        n
    }
    assert!(remove(&table(w)) > 0);
}

#[then(
    regex = r"^within (\d+) seconds node (\d+)'s metrics count (\d+) copies skipped by the export, and no failed pass$"
)]
pub async fn copies_skipped(w: &mut Mesh, secs: u64, i: usize, want: u64) {
    let end = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        let got = metric(w, i, "leader0_export_late_copies_total").await as u64;
        assert_eq!(metric(w, i, "leader0_export_failures_total").await, 0.0);
        if got == want {
            return;
        }
        assert!(std::time::Instant::now() < end, "{got} copies skipped");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

// ---- a cluster's export (features/export-cluster.feature) ----

#[given(
    regex = r#"^every node exports (the gateway's spans as otel_traces, )?class "([\w./*-]+)" to the export table every (\d+) ms(?:, with a dedup window of (\d+) seconds)?$"#
)]
pub async fn every_node_exports(
    w: &mut Mesh,
    spans: String,
    class: String,
    ms: u64,
    window: String,
) {
    let url = format!("file://{}", table(w).display());
    super::archive::reconfigure(w, |v| {
        v["export"] = serde_json::json!({
            "url": url, "interval_ms": ms, "max_delay_ms": 0, "compact_grace_ms": 0,
        });
        v["streams"][&class] = serde_json::json!({ "export": true });
        if let Ok(secs) = window.parse::<u64>() {
            v["export"]["dedup_window_ms"] = (secs * 1000).into();
        }
        if !spans.is_empty() {
            // (the gateway stores the spans encoded, as every event it writes)
            v["export"]["kind"] = "otel_traces".into();
            w.class_hook(&class, "spans", &mut v["streams"][&class]);
        }
    })
    .await;
    super::archive::start_all(w).await;
}

/// The rows a node's `/metrics` says it exported.
pub async fn exported_rows(w: &Mesh, i: usize) -> u64 {
    let m = super::scrape(w, i).await;
    (m.lines())
        .find_map(|l| l.strip_prefix("leader0_export_rows_total "))
        .map_or(0, |n| n.trim().parse().unwrap())
}

#[when(
    regex = r#"^the node that exports stream "([\w./-]+)" is killed once the export table holds a file of it$"#
)]
pub async fn exporter_killed(w: &mut Mesh, stream: String) {
    within(w, 60, &stream, |r| !r.is_empty()).await;
    let mut exporters = vec![];
    for i in 0..w.n {
        if exported_rows(w, i).await > 0 {
            exporters.push(i);
        }
    }
    assert_eq!(exporters.len(), 1, "one node exports it: {exporters:?}");
    w.kill(exporters[0]);
    w.killed = Some(exporters[0]);
}

#[when(regex = r#"^the node that exports stream "([\w./-]+)" is replaced by an empty one$"#)]
pub async fn exporter_replaced(w: &mut Mesh, stream: String) {
    within(w, 60, &stream, |r| !r.is_empty()).await;
    let mut exporters = vec![];
    for i in 0..w.n {
        if exported_rows(w, i).await > 0 {
            exporters.push(i);
        }
    }
    assert_eq!(exporters.len(), 1, "one node exports it: {exporters:?}");
    super::replace_node(w, exporters[0]).await;
}

fn duckdb_ext(ext: &str, sql: &str) -> Vec<serde_json::Value> {
    let out = Command::new("duckdb")
        .args(["-json", "-c", &format!("INSTALL {ext}; LOAD {ext}; {sql}")])
        .output()
        .expect("the duckdb CLI on PATH (scripts/duckdb.sh)");
    serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap_or_default()
}

#[then(
    regex = r#"^within (\d+) seconds DuckDB's iceberg_scan of the export table reads stream "([\w./-]+)"'s (\d+) events once each, under topic "([\w./-]+)" and day "([\d-]+)", the one with no event time under the day it was accepted$"#
)]
pub async fn duckdb_reads_iceberg(
    w: &mut Mesh,
    secs: u64,
    stream: String,
    n: usize,
    topic: String,
    day: String,
) {
    let ws = w.writers.iter().rev().find(|x| x.stream == stream).unwrap();
    let sql = format!(
        "SELECT topic, dt, stream, writer, seq, octet_length(payload) AS len \
         FROM iceberg_scan('{}') WHERE topic = '{stream}' ORDER BY seq",
        table(w).display()
    );
    let deadline = Instant::now() + Duration::from_secs(secs);
    loop {
        let got = duckdb_ext("iceberg", &sql);
        let want: Vec<u64> = (0..n as u64).collect();
        let seqs: Vec<u64> = got.iter().map(|r| r["seq"].as_u64().unwrap()).collect();
        if seqs == want {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64;
            let accepted = [now, now - 120_000_000].map(|t| leader0_node::export::day_hour(t).0);
            for r in &got {
                let dt = r["dt"].as_str().unwrap();
                match r["seq"].as_u64() {
                    Some(0) => assert!(accepted.iter().any(|d| d == dt), "{dt}"),
                    _ => assert_eq!(dt, day),
                }
                assert_eq!(
                    (&r["topic"], &r["stream"]),
                    (&topic.clone().into(), &stream.clone().into())
                );
                assert_eq!(
                    (&r["writer"], &r["len"]),
                    (&ws.name.clone().into(), &ws.size.into())
                );
            }
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DuckDB Iceberg read {seqs:?} for {stream}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// DuckDB's answer to `sql`, as JSON rows (none while the table has no log yet).
pub fn duckdb(sql: &str) -> Vec<serde_json::Value> {
    let out = Command::new("duckdb")
        .args(["-json", "-c", &format!("INSTALL delta; LOAD delta; {sql}")])
        .output()
        .expect("the duckdb CLI on PATH (scripts/duckdb.sh)");
    serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap_or_default()
}

/// The export's compactor, started by a step: stopped with the World.
#[derive(Default)]
struct Compactor(Option<std::process::Child>);

impl Compactor {
    /// The binary beside the node's, with node 0's config and a log of its own.
    fn start(&mut self, config: &Path, files: usize, log: &Path) {
        let bin = node_bin().with_file_name("leader0-export-compactor");
        let mut out = std::fs::File::options();
        let out = out.create(true).append(true).open(log).unwrap();
        let child = Command::new(&bin)
            .args(["--config".as_ref(), config.as_os_str()])
            .args(["--compact-files", &files.to_string()])
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn();
        self.0 = Some(child.unwrap_or_else(|e| panic!("{}: {e}", bin.display())));
    }

    fn kill(&mut self) {
        if let Some(mut c) = self.0.take() {
            c.kill().unwrap();
            c.wait().unwrap();
        }
    }
}

impl Drop for Compactor {
    fn drop(&mut self) {
        self.kill();
    }
}

#[when(
    regex = r#"^the operator runs the export's compactor with node (\d+)'s config, merging a partition's files once it holds (\d+)$"#
)]
pub async fn compactor_runs(w: &mut Mesh, i: usize, files: usize) {
    let (config, log) = (node_config(w, i).0, w.root().join("compactor.log"));
    w.ext.get::<Compactor>().start(&config, files, &log);
}

#[when(
    regex = r#"^the compactor is killed (\d+) times at a moment of its passes, the writer appending (\d+) batches a pass apart before each, and started again$"#
)]
pub async fn compactor_killed(w: &mut Mesh, times: usize, batches: u64) {
    use rand::Rng;
    let (config, log) = (node_config(w, 0).0, w.root().join("compactor.log"));
    let writer = w.writers.len() - 1;
    for _ in 0..times {
        for _ in 0..batches {
            w.append(writer, 1).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let at = rand::rng().random_range(0..150);
        tokio::time::sleep(Duration::from_millis(at)).await;
        let c = w.ext.get::<Compactor>();
        c.kill();
        c.start(&config, 2, &log);
    }
}

#[then(regex = r#"^within (\d+) seconds the compactor ends, saying "([^"]+)"$"#)]
pub async fn compactor_ends(w: &mut Mesh, secs: u64, said: String) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    // (kept where its drop kills it, should it run on)
    let status = loop {
        let child = w.ext.get::<Compactor>().0.as_mut().expect("a compactor");
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "it runs on");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(!status.success());
    let log = std::fs::read_to_string(w.root().join("compactor.log")).unwrap();
    assert!(log.contains(&said), "{log}");
}

#[then(regex = r#"^node (\d+)'s metrics count no merge of its own and no failed pass$"#)]
pub async fn no_merge_of_its_own(w: &mut Mesh, i: usize) {
    for series in ["compactions", "failures"] {
        let series = format!("leader0_export_{series}_total");
        assert_eq!(metric(w, i, &series).await, 0.0, "{series}");
    }
}
