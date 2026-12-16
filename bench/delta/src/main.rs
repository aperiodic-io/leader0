use anyhow::{Result, ensure};
use serde_json::Value;
use std::{fs, path::Path, time::Instant};
use url::Url;
type Marks = std::collections::HashMap<String, i64>;
#[cfg(not(feature = "native"))]
mod bulk;

#[cfg(feature = "kernel")]
#[path = "kernel.rs"]
mod api;
#[cfg(feature = "native")]
#[path = "native.rs"]
mod api;
#[cfg(feature = "rs")]
#[path = "rs.rs"]
mod api;

fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.
}
fn uri(p: &Path) -> Url {
    Url::from_directory_path(p).unwrap()
}

fn main() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    runtime.block_on(run())
}

async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let source = Path::new(&args[1]).canonicalize()?;
    let n: usize = args[2].parse()?;
    let out = Path::new(&args[3]);
    let log = source.join("_delta_log");
    let mut files = vec![];
    let mut marks = vec![];
    let mut last = (0, 0, 0);
    for v in 1.. {
        let path = log.join(format!("{v:020}.json"));
        if !path.exists() {
            break;
        }
        last = (v, files.len(), marks.len());
        for line in fs::read_to_string(path)?.lines() {
            let action: Value = serde_json::from_str(line)?;
            if let Some(a) = action.get("add") {
                files.push(a.clone());
            } else {
                ensure!(action.get("txn").is_some());
                marks.push(action["txn"].clone());
            }
        }
    }
    // A large log can span two original commits. A consolidated commit
    // must contain only its final watermark.
    let (version, file_start, mark_start) = last;
    let tail = marks[mark_start..].to_vec();
    let mut seen = std::collections::HashSet::new();
    marks.reverse();
    marks.retain(|m| seen.insert(m["appId"].as_str().unwrap().to_owned()));
    ensure!(!files.is_empty() && marks.len() == n);
    let expected: Marks = marks
        .iter()
        .map(|m| {
            (
                m["appId"].as_str().unwrap().to_owned(),
                m["version"].as_i64().unwrap(),
            )
        })
        .collect();
    ensure!(expected.len() == n);
    let engine = api::engine()?;
    let open = |path: &Path| api::open(&engine, uri(path));
    let iterations: usize = args[4].parse()?;
    if iterations == 0 {
        // Time end-to-end recovery separately from a simple file listing.
        let t = Instant::now();
        let table = open(out).await?;
        ensure!(api::count(&engine, &table).await? == files.len());
        if args.get(5).is_some_and(|s| s == "bulk") {
            ensure!(api::bulk(&engine, &table)? == expected);
            println!("recovery_ms={:.3}", ms(t));
            return Ok(());
        }
        for m in &marks {
            ensure!(
                api::version(&engine, &table, m["appId"].as_str().unwrap()).await?
                    == m["version"].as_i64()
            );
        }
        println!("recovery_ms={:.3}", ms(t));
        return Ok(());
    }
    fs::create_dir(out)?;
    for i in 0..=iterations {
        let dir = out.join(i.to_string());
        let target = dir.join("_delta_log");
        fs::create_dir_all(&target)?;
        fs::copy(
            log.join("00000000000000000000.json"),
            target.join("00000000000000000000.json"),
        )?;
        for file in &files {
            let path = Path::new(file["path"].as_str().unwrap());
            ensure!(
                path.components()
                    .all(|c| matches!(c, std::path::Component::Normal(_)))
            );
            fs::create_dir_all(dir.join(path).parent().unwrap())?;
            fs::hard_link(source.join(path), dir.join(path))?;
        }
        if i == iterations {
            // Continue a populated Leader0 table by generating its final
            // commit from the preceding snapshot, preserving all prior bytes.
            for v in 1..version {
                let name = format!("{v:020}.json");
                fs::copy(log.join(&name), target.join(&name))?;
            }
            let prior = open(&dir).await?;
            api::commit(&engine, &prior, &files[file_start..], &tail).await?;
            let result = open(&dir).await?;
            ensure!(api::count(&engine, &result).await? == files.len());
            ensure!(api::bulk(&engine, &result)? == expected);
            break;
        }
        let base = open(&dir).await?;
        let publish;
        if i == 0 {
            // Race independent writers from v0 with distinct paths for
            // identical source positions. Only one may publish its rows.
            let mut other = files.clone();
            for f in &mut other {
                let p = dir.join(f["path"].as_str().unwrap());
                let new = p.with_extension("other.parquet");
                fs::hard_link(p, &new)?;
                f["path"] = Value::from(new.strip_prefix(&dir)?.to_str().unwrap());
            }
            let second = api::engine()?;
            let stale = api::open(&second, uri(&dir)).await?;
            let gate = std::sync::Arc::new(tokio::sync::Barrier::new(2));
            let peer = gate.clone();
            let ids = marks.clone();
            let task = tokio::spawn(async move {
                peer.wait().await;
                api::commit(&second, &stale, &other, &ids).await
            });
            let t = Instant::now();
            gate.wait().await;
            let a = api::commit(&engine, &base, &files, &marks).await;
            let b = task.await?;
            publish = ms(t);
            println!("race_ms={publish:.3} a={a:?} b={b:?}");
            ensure!(a.is_ok() != b.is_ok(), "expected exactly one winner");
        } else {
            let t = Instant::now();
            api::commit(&engine, &base, &files, &marks).await?;
            publish = ms(t);
        }
        let t = Instant::now();
        let snapshot = open(&source).await?;
        ensure!(api::count(&engine, &snapshot).await? == files.len());
        let reopen = ms(t);
        let recovered = api::bulk(&engine, &snapshot)?;
        let recovery = ms(t);
        ensure!(recovered == expected);
        let t = Instant::now();
        let sample = marks.len().min(20);
        for j in 0..sample {
            let m = &marks[j * n / sample];
            ensure!(
                api::version(&engine, &snapshot, m["appId"].as_str().unwrap()).await?
                    == m["version"].as_i64()
            );
        }
        let lookup = ms(t) / sample as f64;
        let new = open(&dir).await?;
        ensure!(api::count(&engine, &new).await? == files.len());
        ensure!(api::bulk(&engine, &new)? == expected);
        let t = Instant::now();
        api::checkpoint(&engine, &new).await?;
        let ckpt = ms(t);
        ensure!(target.join("_last_checkpoint").exists());
        println!(
            "{i} publish={publish:.3} open={reopen:.3} recover={recovery:.3} lookup={lookup:.4} checkpoint={ckpt:.3}"
        );
    }
    Ok(())
}
