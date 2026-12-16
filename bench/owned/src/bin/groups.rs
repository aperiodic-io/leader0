#![allow(
    clippy::disallowed_methods,
    reason = "measure real elapsed time outside the simulator"
)]
use openraft::{
    OptionalSend, Raft,
    alias::{SnapshotOf, VoteOf},
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
};
use openraft_memstore::{ClientRequest, TypeConfig as T, new_mem_store};
use std::{
    collections::BTreeMap,
    io::Cursor,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
type Group = OnceLock<Vec<Raft<T, Arc<openraft_memstore::MemStateMachine>>>>;
struct Net(Weak<Group>);
struct Peer(Weak<Group>, usize);
static APPENDS: AtomicU64 = AtomicU64::new(0);
impl RaftNetworkFactory<T> for Net {
    type Network = Peer;
    async fn new_client(&mut self, to: u64, _: &()) -> Peer {
        Peer(self.0.clone(), to as usize - 1)
    }
}
impl Peer {
    fn target(&self) -> Raft<T, Arc<openraft_memstore::MemStateMachine>> {
        self.0.upgrade().unwrap().get().unwrap()[self.1].clone()
    }
}
impl RaftNetworkV2<T> for Peer {
    type SnapshotData = Cursor<Vec<u8>>;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<T>,
        _: RPCOption,
    ) -> Result<AppendResult<T>, RPCError<T>> {
        APPENDS.fetch_add(1, Relaxed);
        Ok(self
            .target()
            .append_entries(rpc)
            .await
            .map_err(Unreachable::from_string)?)
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<T>,
        _: RPCOption,
    ) -> Result<VoteResponse<T>, RPCError<T>> {
        Ok(self
            .target()
            .vote(rpc)
            .await
            .map_err(Unreachable::from_string)?)
    }
    async fn full_snapshot(
        &mut self,
        v: VoteOf<T>,
        s: SnapshotOf<T, Self::SnapshotData>,
        _: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<T>, StreamingError<T>> {
        Ok(self
            .target()
            .install_full_snapshot(v, s)
            .await
            .map_err(Unreachable::from_string)?)
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
    // Tokio detaches replication tasks. A panic in any of them invalidates the run.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        hook(info);
        std::process::exit(1)
    }));
    let count: usize = std::env::args().nth(1).unwrap().parse().unwrap();
    let cfg = Arc::new(openraft::Config::default().validate().unwrap());
    let before = owned_bench::rss();
    let mut groups = Vec::new();
    for _ in 0..count {
        let g = Arc::new(Group::new());
        let mut nodes = vec![];
        for id in 1..=3 {
            let (log, sm) = new_mem_store();
            nodes.push(
                Raft::new(id, cfg.clone(), Net(Arc::downgrade(&g)), log, sm)
                    .await
                    .unwrap(),
            );
        }
        assert!(g.set(nodes).is_ok());
        g.get().unwrap()[0]
            .initialize(BTreeMap::from([(1, ()), (2, ()), (3, ())]))
            .await
            .unwrap();
        groups.push(g);
    }
    for g in &groups {
        g.get().unwrap()[0]
            .wait(Some(Duration::from_secs(10)))
            .current_leader(1, "initial election")
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let delta = owned_bench::rss() - before;
    APPENDS.store(0, Relaxed);
    let start = Instant::now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rate = APPENDS.load(Relaxed) as f64 / start.elapsed().as_secs_f64();
    let mut ns = vec![];
    for i in 0..1024 {
        let request = ClientRequest {
            client: format!("stream-{}", i % 512),
            serial: i as u64,
            status: i.to_string(),
        };
        let start = Instant::now();
        let r = groups[i % count].get().unwrap()[0]
            .client_write(request)
            .await
            .unwrap();
        ns.push(start.elapsed().as_nanos());
        assert_eq!(r.data.0, (i >= 512).then(|| (i - 512).to_string()));
    }
    ns.sort_unstable();
    // Stop the first group's leader. Its successor must see the acknowledged value.
    let first = groups[0].get().unwrap();
    let fail = Instant::now();
    first[0].shutdown().await.unwrap();
    let successor = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(node) = first[1..].iter().find(|r| r.is_leader()) {
                break node;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let prior = successor
        .client_write(ClientRequest {
            client: "stream-0".into(),
            serial: 1024,
            status: "recovered".into(),
        })
        .await
        .unwrap();
    assert_eq!(prior.data.0.as_deref(), Some("512"));
    println!(
        "{count},{delta},{rate:.2},{},{},{},{}",
        cfg.heartbeat_interval,
        ns[511],
        ns[1013],
        fail.elapsed().as_millis()
    );
    for g in &groups {
        for node in g.get().unwrap() {
            node.shutdown().await.unwrap();
        }
    }
}
