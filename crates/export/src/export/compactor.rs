//! The export's compactor as a process of its own (`leader0-export-compactor`), so that merging
//! files takes none of a broker's CPU or memory (the ExportCompactor model). It reads and
//! writes the table alone and asks no node anything: a stream's delete is the floor the nodes
//! say in the table's log (`Exporter::unsaid`). Run it with the nodes' `export.compact_files` at
//! 0; a node that compacts too is another writer, as a second compactor is, and each merge
//! lands once (`live_check`).
//!
//! Limitations of the prototype: a Delta table of events (no Iceberg, no kind a build adds); one
//! table a process (`Compactor`; `Compactors` takes each scope's under a url where the nodes keep
//! a table a scope); `remote_retention_ms` is not known here, so an event past it goes with the
//! newest it is merged with, of the day it was accepted on (`picks`); and a floor stands in the
//! table though the one node that knew it lost its disk: a writer that then takes an older epoch
//! has its events dropped.

use super::*;

test_pub! {
const DAY_MS: u64 = 86_400_000;
}

/// A table's compactor.
pub struct Compactor {
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub x: Exporter,
    #[cfg(not(any(test, feature = "test-util")))]
    x: Exporter,
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub st: State,
    #[cfg(not(any(test, feature = "test-util")))]
    st: State,
}

impl Compactor {
    /// Of the table a node's `export` section `cfg` names.
    pub fn open(cfg: &ExportConfig) -> Result<Compactor> {
        ensure!(
            cfg.format == ExportFormat::Delta && cfg.kind == ExportKind::default(),
            "a compactor takes a Delta table of events"
        );
        ensure!(
            cfg.compact_files >= 2,
            "export.compact_files: 2 or more for a compactor"
        );
        let x = Exporter::open(cfg)?;
        let st = State {
            prefix: x.prefix.clone(),
            ..Default::default()
        };
        Ok(Compactor { x, st })
    }

    /// How often it is to pass.
    pub fn interval(&self) -> Duration {
        self.x.interval
    }

    /// Merges committed since it started.
    pub fn merged(&self) -> u64 {
        self.x.stats.compactions.load(Relaxed)
    }

    /// One pass: the versions committed since the last are read, the files of both sides of a
    /// floor are written again, each partition's small files merged, and the files removed a
    /// grace ago deleted. One that fails may be tried again: what it did not learn of is read at
    /// the next.
    pub async fn pass(&mut self, now: u64) -> Result<()> {
        let prefix = self.st.prefix.clone();
        // (one it fails to follow, made again say, is read whole at the next pass)
        if let Some(mut table) = self.st.table.take() {
            self.x.missed(&prefix, &mut table, false).await?;
            self.st.table = Some(table);
        } else {
            let table = self.x.read_log_table(&prefix).await?;
            if table.next == 0 {
                // (a cluster's nodes write a table a scope, each under the url: it is named whole)
                tracing::warn!(
                    "no table at {prefix}: no node made it yet, or it is under this url"
                );
                return Ok(());
            }
            self.x.cfg.fits(&table)?;
            self.st.table = Some(table);
        }
        let table = self.st.table.as_ref().context("no table")?;
        let mixed = self.x.mixed(table, |topic| floor_said(table, topic));
        let mut work: Vec<_> = (mixed.into_iter())
            .map(|one| {
                let dir = one.0.rsplit_once('/').map_or("", |d| d.0).to_string();
                (dir, vec![one])
            })
            .collect();
        // (one repaired here is live no more, and a merge that took it too is dropped)
        work.extend(self.picks(table));
        let mut failed = Ok(());
        for (dir, picked) in work {
            let topic = picked[0].1.topic.clone();
            let what = format!("merging {} and {} more", picked[0].0, picked.len() - 1);
            let by = By {
                id: "compactor".into(),
                keep: None,
                floor: &|t| floor_said(t, &topic),
            };
            let r = self.x.merge_by(&by, &mut self.st, &dir, picked, now).await;
            // (the first said once the rest is done: a file that does not read stops no other's)
            failed = failed.and(r.context(what));
        }
        self.x.purge(&prefix, self.st.table.as_mut(), now).await?;
        failed
    }

    test_pub! {
    /// What it merges: a partition's small files accepted on one day. A file expires by its
    /// newest event, which a compactor cannot drop events by (it knows no class).
    fn picks(&self, table: &Table) -> Vec<(String, Vec<(String, File)>)> {
        self.x.picks_by(table, |f| f.max_accept_ms / DAY_MS)
    }
    }
}

/// The compactor of the tables a url holds: the url's own, or, where the nodes keep a table a scope
/// (`<url>/<scope>`, `Exporter::prefix_of`), each scope's, found at every pass (a scope's first
/// commit may come while it runs). One `Compactor` a table.
pub struct Compactors {
    cfg: ExportConfig,
    /// The url's own, opened at the start (its config is refused there); None: the url is no table's.
    base: Compactor,
    /// Each scope's, by its name.
    scopes: std::collections::BTreeMap<String, Compactor>,
}

impl Compactors {
    /// Of the url `cfg` names, as `Compactor::open` refuses a config.
    pub fn open(cfg: &ExportConfig) -> Result<Compactors> {
        Ok(Compactors {
            base: Compactor::open(cfg)?,
            cfg: cfg.clone(),
            scopes: Default::default(),
        })
    }

    /// How often it is to pass.
    pub fn interval(&self) -> Duration {
        self.base.interval()
    }

    /// The names under the url that hold a Delta table of their own.
    async fn found(&self) -> Result<Vec<String>> {
        let at = self.base.x.prefix.clone();
        let store = self.base.x.store().clone();
        let listed = self
            .base
            .x
            .call("LIST", store.list_with_delimiter(Some(&at)))
            .await;
        let mut found = vec![];
        for p in listed?.common_prefixes {
            let Some(name) = p.filename().map(str::to_string) else {
                continue;
            };
            // (a partition's directory, or the log, is none)
            if name.starts_with('_') && name != "_" || name.contains('=') {
                continue;
            }
            if self.base.x.read_log_table(&p).await?.next > 0 {
                found.push(name);
            }
        }
        Ok(found)
    }

    /// A pass of each table: the url's own if it is one, and each scope's. The first that fails is
    /// the pass's error, once the others are done.
    pub async fn pass(&mut self, now: u64) -> Result<()> {
        let mut failed = Ok(());
        for name in self.found().await? {
            if !self.scopes.contains_key(&name) {
                let url = format!("{}/{name}", self.cfg.url.trim_end_matches('/'));
                let cfg = ExportConfig {
                    url,
                    ..self.cfg.clone()
                };
                self.scopes.insert(name, Compactor::open(&cfg)?);
            }
        }
        // (the url's own, when it is no scope's parent: the one table of a node alone)
        if self.scopes.is_empty() {
            return self.base.pass(now).await;
        }
        for (name, c) in &mut self.scopes {
            let r = c.pass(now).await.with_context(|| format!("table {name}"));
            failed = failed.and(r);
        }
        failed
    }
}
