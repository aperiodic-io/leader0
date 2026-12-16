//! Local file-count experiment. See docs/IMMUTABLE-PARQUET.md.
#![cfg(feature = "export")]

use anyhow::Result;
use leader0_node::export::{ExportConfig, Exporter};
use leader0_node::node::{LocalNode, NodeConfig, StreamConfig};
use leader0_node::proto::LogId;
#[path = "../../../bench/segments/workload.rs"]
mod workload;
use leader0_node::clock;
use std::path::PathBuf;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes several million events to SEGMENT_BENCH"]
async fn compare_layouts() -> Result<()> {
    let root = PathBuf::from(std::env::var("SEGMENT_BENCH")?).canonicalize()?;
    for logs in [1, 100, 1000, 5000] {
        let path = root.join(logs.to_string());
        std::fs::create_dir(&path)?;
        let config = |layout: &str| -> Result<ExportConfig> {
            let dir = path.join(layout);
            std::fs::create_dir(&dir)?;
            Ok(serde_json::from_value(serde_json::json!({
                "url":format!("file://{}",dir.display()),
                "max_delay_ms":0,"compact_files":0,"checkpoint_interval":0
            }))?)
        };
        let delta = config("delta")?;
        let segments = config("segments")?;
        let data = tempfile::tempdir()?;
        let mut cfg = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        cfg.export = Some(delta.clone());
        cfg.streams.insert(
            "trades".into(),
            StreamConfig {
                export: true,
                ..Default::default()
            },
        );
        let node = LocalNode::open(cfg).await?;
        let mut ids = Vec::new();
        let minutes = if logs == 5000 { 1 } else { 5 };
        for i in 0..logs {
            let id = LogId {
                stream: "trades".into(),
                writer: format!("w{:04}", i % 1000),
                epoch: 1 + i / 1000,
            };
            for m in 0..minutes {
                let ack = node.append(1, workload::minute(&id, i, m)?).await;
                assert!(ack.is_success(), "{ack:?}");
            }
            ids.push(id);
        }
        for pass in ["publish", "reopen"] {
            let start = clock::now();
            Exporter::open(&delta)?
                .pass(&node, leader0_node::store::now_ms())
                .await?;
            let delta_ms = clock::elapsed(start).as_secs_f64() * 1000.;
            let start = clock::now();
            let x = Exporter::open(&segments)?;
            for id in &ids {
                assert_eq!(x.export_segments(&node, id).await?, minutes * 600);
            }
            println!(
                "{logs} {pass} delta_ms={delta_ms:.2} segments_ms={:.2}",
                clock::elapsed(start).as_secs_f64() * 1000.
            );
        }
    }
    Ok(())
}
