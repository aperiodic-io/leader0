//! Compare the Delta, Iceberg and immutable Parquet export formats on the Gate 5 fixture.
//! See bench/formats/README.md and docs/EXPORT-FORMATS.md.
#![cfg(feature = "export")]

use anyhow::Result;
use leader0_node::clock;
use leader0_node::export::{ExportConfig, Exporter};
use leader0_node::node::{LocalNode, NodeConfig, StreamConfig};
use leader0_node::proto::LogId;
use std::path::PathBuf;

#[path = "../../../bench/segments/workload.rs"]
mod workload;

fn config(dir: &std::path::Path, format: &str) -> Result<ExportConfig> {
    std::fs::create_dir_all(dir)?;
    Ok(serde_json::from_value(serde_json::json!({
        "url": format!("file://{}", dir.display()),
        "format": format,
        "max_delay_ms": 0,
        "compact_files": 0,
        "checkpoint_interval": 0,
    }))?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes millions of events to FORMAT_BENCH"]
async fn compare_formats() -> Result<()> {
    let root = PathBuf::from(std::env::var("FORMAT_BENCH")?).canonicalize()?;
    let cases: Vec<usize> = std::env::var("FORMAT_LOGS")
        .ok()
        .map(|s| s.split(',').filter_map(|x| x.parse().ok()).collect())
        .unwrap_or_else(|| vec![1, 100, 1000, 5000]);
    for logs in cases {
        let path = root.join(logs.to_string());
        std::fs::create_dir(&path)?;
        let delta = config(&path.join("delta"), "delta")?;
        let data = tempfile::tempdir()?;
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.streams.insert(
            "trades".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        cfg.export = Some(delta.clone());
        let node = LocalNode::open(cfg).await?;
        let minutes = if logs == 5000 { 1 } else { 5 };
        for i in 0..logs {
            let id = LogId {
                stream: "trades".into(),
                writer: format!("w{:04}", i % 1000),
                epoch: 1 + (i / 1000) as u64,
            };
            for m in 0..minutes {
                let ack = node.append(1, workload::minute(&id, i as u64, m)?).await;
                assert!(ack.is_success(), "{ack:?}");
            }
        }
        for format in ["delta", "iceberg", "parquet"] {
            let dir = path.join(format);
            let cfg = match format {
                "delta" => delta.clone(),
                _ => config(&dir, format)?,
            };
            if format == "delta" {
                let _ = &dir;
            }
            let now = leader0_node::store::now_ms();
            for pass in ["publish", "reopen"] {
                let start = clock::now();
                Exporter::open(&cfg)?.pass(&node, now).await?;
                let ms = clock::elapsed(start).as_secs_f64() * 1000.;
                let mut files = 0u64;
                let mut bytes = 0u64;
                fn walk(d: &std::path::Path, files: &mut u64, bytes: &mut u64) {
                    let Ok(rd) = std::fs::read_dir(d) else {
                        return;
                    };
                    for e in rd.flatten() {
                        let p = e.path();
                        if p.is_dir() {
                            if p.file_name()
                                .is_some_and(|n| n == "metadata" || n == "_delta_log")
                            {
                                continue;
                            }
                            walk(&p, files, bytes);
                        } else if p.extension().is_some_and(|x| x == "parquet") {
                            *files += 1;
                            *bytes += p.metadata().map_or(0, |m| m.len());
                        }
                    }
                }
                walk(&dir, &mut files, &mut bytes);
                println!("{logs} {format} {pass} ms={ms:.2} files={files} parquet_bytes={bytes}");
            }
        }
    }
    Ok(())
}
