//! A cell's node: `init` writes a cell's configs, `serve` runs one.
use crate::cli;
use crate::config::CellConfig;
use crate::mover::Cell;
use crate::node::Stop;
use crate::restore::Says;
use crate::share::Shares;
use crate::tls;
use anyhow::{Context, Result, bail, ensure};
use leader0_export::config::{NodeConfig, PeerConfig, copies_of, ordinal};
use leader0_export::disk::volume;
use leader0_wire::serve::{TlsConfig, private_dir, private_file};
use leader0_wire::transport::Addr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::prelude::*;

const USAGE: &str = "leader0-node init --dir D [--nodes 3 | --hosts a,b,c] [--base-port 7000] \
[--segment-mb 1024] [--retention-hours 168] [--retention-mb N] [--rpc-timeout-ms 1000]\n\
[--data-dir D (with --hosts)] [--metrics-port P] [--tls D]\n\
(--tls: every node serves TLS, with D/node.pem, D/node.key and D/ca.pem on its own machine)\n\
(--hosts: each node at its own name or address, all on --base-port, listening on every interface)\n\
leader0-node serve --config F [--member-from-hostname]\n\
leader0-node check --config F  (this node stopped: whether this build reads its files; serves nothing)\n\
leader0-node form --config F   (this node stopped, the others' disks lost: its disk alone is the cell)\n\
leader0-node status|streams|owner|stored|read|demo|repair|scrub|suspend|resume --cluster F \n\
leader0-node restore --config F --cluster F (--leave T [--leave T]... | --no-moves) [--keep T]... [--missing-start]\n\
(the bucket of the node config F, into the empty cell of the cluster F)";

/// The commands that only ask a node over the wire (`cli`).
const ASKS: [&str; 11] = [
    "status",
    "streams",
    "owner",
    "stored",
    "read",
    "demo",
    "repair",
    "scrub",
    "suspend",
    "resume",
    "--version",
];

/// Today's others, and why a cell has none.
const NOT_HERE: [(&str, &str); 3] = [
    ("voters", "each of its nodes votes, those its configs name"),
    (
        "place",
        "each of its nodes has every stream; what one cell cannot hold goes to another",
    ),
    (
        "backup",
        "dropped: the archive does it, to an object store or a directory (`object_store`, \
         `file:///dir`), and `restore` takes it back",
    ),
];

/// `--name value`, or None.
fn arg(args: &[String], name: &str) -> Result<Option<String>> {
    let Some(at) = args.iter().position(|a| a == name) else {
        return Ok(None);
    };
    Ok(Some(
        args.get(at + 1)
            .with_context(|| format!("{name} what?"))?
            .clone(),
    ))
}

fn number(args: &[String], name: &str, or: u64) -> Result<u64> {
    arg(args, name)?.map_or(Ok(or), |v| v.parse().with_context(|| format!("{name} {v}")))
}

fn init(args: &[String]) -> Result<()> {
    let dir = PathBuf::from(arg(args, "--dir")?.context(USAGE)?);
    let hosts: Option<Vec<String>> =
        arg(args, "--hosts")?.map(|h| h.split(',').map(String::from).collect());
    let count = hosts.as_ref().map_or(3, |h| h.len() as u64);
    let nodes = number(args, "--nodes", count)? as u32;
    if let Some(h) = &hosts {
        ensure!(h.len() == nodes as usize, "--hosts names one host a node");
        let distinct: std::collections::BTreeSet<_> = h.iter().collect();
        ensure!(distinct.len() == h.len(), "--hosts names a host twice");
        ensure!(
            h.iter()
                .all(|h| !h.is_empty() && !h.contains([':', '/', ' '])),
            "--hosts takes names or IPv4 addresses, without scheme or port"
        );
    }
    let port = number(args, "--base-port", 7000)?;
    ensure!((1..=3).contains(&nodes), "a cell is of one to three nodes");
    ensure!(port + nodes as u64 <= 1 << 16, "the last port is 65535");
    // (every stream has an age limit: it is how long deleted data lasts)
    let hours = number(args, "--retention-hours", 168)?;
    // (a node takes no longer age: `node.rs`, `check`)
    ensure!(
        (1..=36_500 * 24).contains(&hours),
        "--retention-hours is of 1 to 876000"
    );
    let data_dir = arg(args, "--data-dir")?.map(PathBuf::from);
    ensure!(
        data_dir
            .as_ref()
            .is_none_or(|d| hosts.is_some() && d.is_absolute()),
        "--data-dir is each host's own, an absolute path: with --hosts"
    );
    let tls = arg(args, "--tls")?.map(PathBuf::from);
    ensure!(
        tls.as_ref().is_none_or(|d| d.is_absolute()),
        "--tls is each host's own directory, an absolute path"
    );
    let scheme = if tls.is_some() { "tls" } else { "tcp" };
    let ca = tls.as_ref().map(|d| d.join("ca.pem"));
    let metrics = number(args, "--metrics-port", 0)?;
    ensure!(metrics + nodes as u64 <= 1 << 16, "the last port is 65535");
    private_dir(&dir)?;
    let secret = || leader0_wire::proto::hex_encode(&rand::random::<[u8; 16]>());
    // (two: what clients hold, `cluster.json`'s, must make no peer, which is given the whole log)
    let (token, peers) = (secret(), secret());
    // (hosts of their own share one port; on one host, each node has the next)
    let addr = |i: u32| match &hosts {
        Some(h) => format!("{scheme}://{}:{port}", h[i as usize]),
        None => format!("{scheme}://127.0.0.1:{}", port + i as u64),
    };
    let listen = |i: u32| match &hosts {
        Some(_) => format!("0.0.0.0:{port}"),
        None => format!("127.0.0.1:{}", port + i as u64),
    };
    for i in 0..nodes {
        let data = match &data_dir {
            Some(d) => d.clone(),
            None => std::path::absolute(dir.join(format!("n{i}")))?,
        };
        let at = match &hosts {
            Some(_) => format!("0.0.0.0:{metrics}"),
            None => format!("127.0.0.1:{}", metrics + i as u64),
        };
        let retention = number(args, "--retention-mb", 0)?;
        let cfg = CellConfig {
            id: i,
            domain: format!("domain-{i}"),
            data_dir: data,
            token: token.clone(),
            listen_tcp: Some(listen(i).parse()?),
            listen_metrics: (metrics > 0).then(|| at.parse()).transpose()?,
            tls: tls.as_ref().map(|d| TlsConfig {
                cert: d.join("node.pem"),
                key: d.join("node.key"),
                ca: ca.clone(),
            }),
            peer_token: (nodes > 1).then(|| peers.clone()),
            target_copies: Some(copies_of(nodes as usize)),
            peers: (0..nodes)
                .filter(|&j| j != i)
                .map(|j| PeerConfig {
                    group: None,
                    id: j,
                    domain: format!("domain-{j}"),
                    addr: addr(j),
                })
                .collect(),
            rpc_timeout_ms: Some(number(args, "--rpc-timeout-ms", 1000)?),
            segment_size: Some(number(args, "--segment-mb", 1024)? << 20),
            retention_bytes: (retention > 0).then_some(retention << 20),
            retention_ms: Some(hours * 3_600_000),
            ..CellConfig::default()
        };
        let b = serde_json::to_vec_pretty(&cfg)?;
        private_file(&dir.join(format!("node-{i}.json")), &b)?;
    }
    let nodes: Vec<String> = (0..nodes).map(addr).collect();
    let cluster = serde_json::json!({ "token": token, "nodes": nodes, "ca": ca });
    private_file(
        &dir.join("cluster.json"),
        &serde_json::to_vec_pretty(&cluster)?,
    )?;
    println!(
        "wrote the configs and cluster.json to {}: events are kept {hours} h, and are \
         off the disks at 1.5 times that",
        dir.display()
    );
    Ok(())
}

/// The node's config, and its `log_shares`, which today's node does not know: `{ "<prefix>": bytes }`.
fn config(args: &[String]) -> Result<(NodeConfig, Shares)> {
    let path = arg(args, "--config")?.context(USAGE)?;
    let text = std::fs::read(Path::new(&path)).with_context(|| path.clone())?;
    let (cfg, shares) = crate::config::read(&text).with_context(|| path.clone())?;
    let shares = Shares::of(&cfg, shares)?;
    Ok((cfg, shares))
}

/// The config of `serve`, whose other words are taken or refused by name.
fn serve_config(args: &[String]) -> Result<(NodeConfig, Shares)> {
    let mut words = args.iter().skip(1);
    let mut member = false;
    while let Some(word) = words.next() {
        match word.as_str() {
            "--config" => _ = words.next(),
            "--member-from-hostname" => member = true,
            // (of the mesh's node: a node here is one thread)
            "--threads" | "--runtime" => {
                words.next();
                eprintln!("{word} does nothing: a node is one thread");
            }
            _ => bail!("{word}: not taken\n{USAGE}"),
        }
    }
    let (cfg, shares) = config(args)?;
    if !member {
        return Ok((cfg, shares));
    }
    let host = std::env::var("HOSTNAME").context("HOSTNAME")?;
    Ok((cfg.for_member(ordinal(&host)?)?, shares))
}

/// `node::run`, till a SIGTERM.
fn serve(
    (cfg, shares): (NodeConfig, Shares),
    term: &leader0_export::sigterm::Stop,
) -> Result<Option<anyhow::Error>> {
    let deadline = Duration::from_millis(cfg.drain_timeout_ms);
    // (a fault of the storage ends `run` at once: the thread that waits for the deadline need not
    // know of one)
    let mut came = None;
    let dir = cfg.data_dir.clone();
    let room = Arc::new(move || Some(volume(&dir)?.0));
    let stop = || {
        let came = came.get_or_insert_with(|| term.serving(deadline, Arc::default()));
        match came.try_recv() {
            Ok(()) => Stop::Drained,
            Err(_) => Stop::No,
        }
    };
    // (`object_store` stays in the config: the node reads the archive's settings from it)
    crate::node::run(cfg, shares, stop, room, None)
}

/// What the bucket of a lost cell has, into an empty one.
fn restore(args: &[String]) -> Result<()> {
    // (a word that is not taken may be a tenant that was meant to be left out)
    let mut words = args.iter().skip(1);
    let (mut leave, mut keep) = (vec![], vec![]);
    while let Some(word) = words.next() {
        let mut value = || {
            let v = words
                .next()
                .filter(|v| !v.is_empty() && !v.starts_with("--"));
            v.cloned()
                .with_context(|| format!("{word} takes a value\n{USAGE}"))
        };
        match word.as_str() {
            "--leave" => leave.push(value()?),
            "--keep" => keep.push(value()?),
            "--config" | "--cluster" => _ = value()?,
            "--no-moves" | "--missing-start" => {}
            _ => bail!("{word}: not taken\n{USAGE}"),
        }
    }
    let (mut lost, _) = config(args)?;
    let from = (lost.object_store.take()).context("the lost node's config has no object_store")?;
    let to = arg(args, "--cluster")?.context(USAGE)?;
    // (the archive is older than the loss: a tenant may have left since, and would be in two cells)
    let mut says = Says {
        keep,
        missing_start: args.iter().any(|a| a == "--missing-start"),
        ..Says::default()
    };
    ensure!(
        !leave.is_empty() || args.iter().any(|a| a == "--no-moves"),
        "say which tenants have moved away since: --leave T for each, or --no-moves if none has"
    );
    says.typed = leave;
    let got = crate::restore::restore(&from, &mut cluster(Path::new(&to))?, &says)?;
    if got.already {
        println!("this cell was restored already");
        return Ok(());
    }
    got.left.iter().for_each(|t| println!("left out: {t}"));
    println!(
        "restored {} batches of {} streams, and {} tenants with their keys and classes, as of the \
         last upload: a key revoked after it opens again, and a tenant deleted after it is back",
        got.batches, got.streams, got.tenants
    );
    Ok(())
}

/// A cell as a `cluster.json` names it.
fn cluster(p: &Path) -> Result<Cell> {
    let b = std::fs::read(p).with_context(|| format!("read {}", p.display()))?;
    let v: serde_json::Value = serde_json::from_slice(&b)?;
    let nodes = v["nodes"].as_array().into_iter().flatten().map(|n| {
        let n: Addr = n.as_str().context("a node's address")?.parse()?;
        // (or its token would go in the clear, or to whoever answers)
        let (p, ca) = (p.display(), v["ca"].is_string());
        ensure!(n.is_tls() || !ca, "{n} has no TLS, and {p} has a `ca`");
        ensure!(
            !n.is_tls() || ca,
            "{n} has TLS, and {p} no `ca` to check it by"
        );
        Ok(n.to_string())
    });
    let token = v["token"].as_str().context("a cell's token")?;
    let mut c = Cell::new(nodes.collect::<Result<_>>()?, token.into());
    let ca = v["ca"].as_str().map(|ca| tls::trusts(Path::new(ca)));
    c.tls = ca.transpose()?.map(Arc::new);
    Ok(c)
}

/// Has what other crates log on stderr: errors (a replaced certificate that does not read), and
/// the lines of a recovery.
fn says() {
    // (and how far a start's recovery is)
    let said = Targets::new()
        .with_default(LevelFilter::ERROR)
        .with_target("leader0_node::store", LevelFilter::INFO);
    let out = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    tracing_subscriber::registry()
        .with(out.with_filter(said))
        .init();
}

fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("init") => init(&args),
        Some("form") => {
            let (cfg, shares) = config(&args)?;
            let upto = crate::node::form(cfg, shares)?;
            println!(
                "this disk alone is the cell now, with all its log, to entry {upto}. Start this \
                 node, then the others with empty data directories"
            );
            Ok(())
        }
        Some("check") => {
            let (cfg, shares) = config(&args)?;
            if let Some(s) = &cfg.object_store {
                crate::bucket::archive(s)?;
            }
            says();
            crate::edition::open(&cfg)?;
            let (snapshot, last) = crate::node::verify(cfg, shares)?;
            println!(
                "this build reads this node: its snapshot at entry {snapshot}, its log to {last}"
            );
            Ok(())
        }
        Some("restore") => restore(&args),
        Some("serve") => {
            let cfg = serve_config(&args)?;
            says();
            // (before any other thread starts)
            let term = leader0_export::sigterm::watch();
            if let Some(e) = serve(cfg, &term)? {
                eprintln!("the node's storage failed: {e:#}");
                std::process::exit(70);
            }
            Ok(())
        }
        Some(what) if ASKS.contains(&what) => cli::main_of(std::env::args_os()),
        what => match NOT_HERE.iter().find(|n| Some(n.0) == what) {
            Some((what, why)) => bail!("no {what} in a cell: {why}"),
            None => bail!(USAGE),
        },
    }
}

/// As leader0's node has it: on a host that gives them, each 2 MiB that the allocator touched is all in
/// memory. A kernel without the call keeps its setting.
#[allow(unsafe_code)]
fn no_huge_pages() {
    // SAFETY: a prctl of this process's own flag, with no pointer argument.
    unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
}

// (so that the allocator below is linked, in whatever binary)
extern crate mimalloc as _;

/// `mi_option_purge_delay` of mimalloc.h, v3.
const PURGE_DELAY: std::ffi::c_int = 15;
/// How long (ms) the allocator keeps what was freed before it goes back to the system. By mimalloc's own second a
/// node holds, over its bounds, all the batches it freed in the last second: as much as it is fast. With
/// less than this each batch faults its pages in again: at 10 ms that was 14% of an append's CPU.
/// An operator's `MIMALLOC_PURGE_DELAY` stands: this is only the default.
const PURGE_MS: std::ffi::c_long = 250;

#[allow(unsafe_code)]
unsafe extern "C" {
    fn mi_option_set_default(option: std::ffi::c_int, value: std::ffi::c_long);
}

#[allow(unsafe_code)]
fn purge_soon() {
    // SAFETY: sets a number of the allocator that this process links: no pointer.
    unsafe { mi_option_set_default(PURGE_DELAY, PURGE_MS) };
}

/// The node's main: what `leader0-node` runs, for another binary to run after it set its edition
/// (`edition::set`). The process's exit status: 70 where the storage failed, and the node must start
/// again and recover (AGENTS.md, "Ack means durable"). The global allocator is the binary's own.
pub fn main() -> ExitCode {
    // (first: a page that the allocator touched before it is huge for good)
    no_huge_pages();
    purge_soon();
    crate::panics::abort_on_core_panic();
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e:#}");
            ExitCode::from(if e.is::<leader0_storage::Error>() {
                70
            } else {
                1
            })
        }
    }
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: the option is given by its place in mimalloc's list, which another version may move: another option
    /// would be set, and the node hold a second of what it freed again. Its default says which it is.
    #[test]
    #[allow(unsafe_code)]
    fn the_allocator_gives_back_what_was_freed_after_a_quarter_of_a_second() {
        unsafe extern "C" {
            fn mi_option_get(option: std::ffi::c_int) -> std::ffi::c_long;
        }
        // SAFETY: reads a number of the allocator that this process links: no pointer.
        let delay = || unsafe { mi_option_get(PURGE_DELAY) };
        assert_eq!(delay(), 1000);
        purge_soon();
        assert_eq!(delay(), 250);
    }
}
