//! A cell's node with an export whose passes are made on demand, for the tests ported from
//! `crates/node/src/export_tests/`.

use super::*;
use bytes::Bytes;
use leader0_export::export::{
    ExportConfig, Exporter, Host, live_files, live_files_iceberg, scan, scan_iceberg, un_uri,
};

/// A cell's node with one exported stream `s`, its table of `format` in a directory of its
/// own, and an exporter whose passes are made on demand: the host's asks are run by this
/// thread (the node is its loop's), the pass by another.
pub(super) struct Rig<H> {
    _dir: tempfile::TempDir,
    _own: Option<tempfile::TempDir>,
    pub(super) table: std::path::PathBuf,
    pub(super) url: String,
    pub(super) n: Node,
    pub(super) to: To,
    conn: usize,
    pub(super) x: Exporter,
    pub(super) host: H,
    pub(super) asks: std::sync::mpsc::Receiver<crate::export::Ask>,
    pub(super) rt: tokio::runtime::Runtime,
    pub(super) format: String,
    /// What it was opened of: the export's config, the streams' class and the streams.
    cfg: (serde_json::Value, StreamConfig, Vec<String>),
}

impl Rig<()> {
    pub(super) fn new(format: &str, compact_files: usize) -> Rig<impl Host + use<>> {
        Rig::with(
            format,
            serde_json::json!({ "compact_files": compact_files }),
        )
    }

    /// `extra`'s fields added to the export's config.
    pub(super) fn with(format: &str, extra: serde_json::Value) -> Rig<impl Host + use<>> {
        Rig::open(format, extra, &["s"], None)
    }

    /// A node of the exported streams `streams`, its table in `at` if it is given (another
    /// node's), with the config's `extra` fields.
    pub(super) fn open(
        format: &str,
        extra: serde_json::Value,
        streams: &[&str],
        at: Option<&std::path::Path>,
    ) -> Rig<impl Host + use<>> {
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        Rig::open_as(format, extra, class, streams, at)
    }

    /// `open`, the streams of the class `class`.
    pub(super) fn open_as(
        format: &str,
        extra: serde_json::Value,
        class: StreamConfig,
        streams: &[&str],
        at: Option<&std::path::Path>,
    ) -> Rig<impl Host + use<>> {
        let own = at.is_none().then(|| tempfile::tempdir().unwrap());
        let table = at.map_or_else(|| own.as_ref().unwrap().path().into(), |p| p.to_path_buf());
        let url = format!("file://{}", table.display());
        let mut x = serde_json::json!({
            "url": url, "format": format, "max_delay_ms": 0, "interval_ms": 60_000,
        });
        x.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let streams = streams.iter().map(|s| s.to_string()).collect();
        Rig::build(tempfile::tempdir().unwrap(), own, table, x, class, streams)
    }

    /// A node on `dir` (its log, if it has one) of the export config `x`.
    fn build(
        dir: tempfile::TempDir,
        own: Option<tempfile::TempDir>,
        table: std::path::PathBuf,
        x: serde_json::Value,
        class: StreamConfig,
        streams: Vec<String>,
    ) -> Rig<impl Host + use<>> {
        let export: ExportConfig = serde_json::from_value(x.clone()).unwrap();
        let (dir, n, to, conn) = lone_in(dir, Shares::default(), |c| {
            c.export = Some(export.clone());
            c.streams = streams
                .iter()
                .map(|s| (s.to_string(), class.clone()))
                .collect();
        });
        let db = leader0_export::summary::Db::open(&dir.path().join("a.redb"), 1 << 20).unwrap();
        let (tx, asks) = std::sync::mpsc::channel::<crate::export::Ask>();
        let tx = parking_lot::Mutex::new(tx);
        let host = crate::export::host(
            n.cfg.clone(),
            db,
            Box::new(move |f| tx.lock().send(f).is_ok()),
        );
        Rig {
            x: Exporter::open(&export).unwrap(),
            host,
            _dir: dir,
            _own: own,
            conn,
            url: format!("file://{}", table.display()),
            format: x["format"].as_str().unwrap().into(),
            table,
            n,
            to,
            asks,
            rt: tokio::runtime::Runtime::new().unwrap(),
            cfg: (x, class, streams),
        }
    }
}

impl<H: Host> Rig<H> {
    /// The node stopped and started again on its disk and the table, with `extra`'s fields
    /// set in the export's config over what it had: its exporter knows nothing but what the
    /// table and the log tell it.
    pub(super) fn restart(self, extra: serde_json::Value) -> Rig<impl Host + use<H>> {
        let Rig {
            _dir,
            _own,
            table,
            n,
            to,
            host,
            x,
            asks,
            cfg: (mut json, class, streams),
            ..
        } = self;
        drop((n, to, host, x, asks));
        json.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Rig::build(_dir, _own, table, json, class, streams)
    }

    /// Runs `f` on another thread while this one serves the node's asks.
    pub(super) fn serve<T: Send>(
        &mut self,
        f: impl FnOnce(&tokio::runtime::Runtime, &Exporter, &H) -> T + Send,
    ) -> T {
        let (rt, x, host, n, asks) = (&self.rt, &self.x, &self.host, &self.n, &self.asks);
        std::thread::scope(|s| {
            let made = s.spawn(|| f(rt, x, host));
            while !made.is_finished() {
                if let Ok(a) = asks.recv_timeout(Duration::from_millis(5)) {
                    a(n);
                }
            }
            made.join().unwrap()
        })
    }

    pub(super) fn pass(&mut self) {
        self.pass_at(leader0_wire::cursor::now_ms());
    }

    /// A pass, as of `now` ms.
    pub(super) fn pass_at(&mut self, now: u64) {
        self.try_pass_at(now).unwrap();
    }

    /// A pass, as of `now` ms, and what it says.
    pub(super) fn try_pass_at(&mut self, now: u64) -> anyhow::Result<()> {
        self.serve(|rt, x, host| rt.block_on(x.pass(host, now)).map(|_| ()))
    }

    /// One batch of the stream `s` at `seq`, of an event of `payload`, exported at once.
    pub(super) fn append_of(&mut self, seq: u64, payload: &[u8]) {
        let b = Batch::encode(&log("s", "w", 1), seq, &[(seq + 1, payload)]).unwrap();
        self.put(&b, seq, 1);
        self.pass();
    }

    pub(super) fn put(&mut self, b: &Bytes, seq: u64, count: u64) {
        self.put_on(&log("s", "w", 1), b, seq, count);
    }

    /// A batch of `log`, applied by the node.
    pub(super) fn put_on(&mut self, log: &LogId, b: &Bytes, seq: u64, count: u64) {
        self.to.put(Kind::Append, &encode_append(1, b)).unwrap();
        let end = seq + count - 1;
        let n = &mut self.n;
        until("it is applied", || {
            n.turn().unwrap();
            n.core.table.get(&log.stream).is_some_and(|s| {
                (s.logs.iter())
                    .any(|l| (&*l.writer, l.epoch) == (&*log.writer, log.epoch) && l.next > end)
            })
        });
    }

    pub(super) fn append(&mut self, seq: u64) {
        self.append_of(seq, b"x");
    }

    /// The table's live files.
    pub(super) fn live(&self) -> Vec<String> {
        match self.format.as_str() {
            "delta" => self.rt.block_on(live_files(&self.url)).unwrap(),
            _ => self.rt.block_on(live_files_iceberg(&self.url)).unwrap(),
        }
    }

    /// The first live file's path in the table's directory.
    pub(super) fn first(&self) -> std::path::PathBuf {
        let f = self.live().remove(0);
        let f = if self.format == "delta" {
            un_uri(&f).unwrap()
        } else {
            f
        };
        self.table.join(f)
    }

    pub(super) fn rows(&self) -> usize {
        match self.format.as_str() {
            "delta" => self.rt.block_on(scan(&self.url)).unwrap().len(),
            _ => self.rt.block_on(scan_iceberg(&self.url)).unwrap().len(),
        }
    }

    /// Event `seq` of the log of `epoch` of `stream`, exported in a file of its own.
    pub(super) fn export_of(&mut self, stream: &str, epoch: u64, seq: u64) {
        self.export_as(&log(stream, "w", epoch), seq);
    }

    /// Event `seq` of `log`, exported in a file of its own.
    pub(super) fn export_as(&mut self, log: &LogId, seq: u64) {
        let b = Batch::encode(log, seq, &[(seq + 1, b"x")]).unwrap();
        self.put_on(log, &b, seq, 1);
        self.pass();
    }

    /// Deletes `stream`; the floor it says (epochs below it are refused from then on).
    pub(super) fn delete(&mut self, stream: &str) -> u64 {
        let c = Control::Delete {
            stream: stream.into(),
        };
        self.to
            .put(Kind::Control, &serde_json::to_vec(&c).unwrap())
            .unwrap();
        let (n, t) = (&mut self.n, self.conn);
        until("a delete is answered", || {
            n.turn().unwrap();
            n.inflight == 0 && n.conns[&t].wire.queued == 0
        });
        // (the acks of the batches put before come first)
        let f = loop {
            let f = self.to.frame().unwrap();
            if matches!(f.kind, Kind::ControlResp | Kind::Error) {
                break f;
            }
        };
        match ControlResp::decode(&f.body) {
            Ok(ControlResp::Deleted { epoch }) => epoch,
            r => panic!("{:?} {r:?}", f.kind),
        }
    }
}
