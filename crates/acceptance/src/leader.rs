//! features/leader.feature: clients of nodes that say which leader they follow. No node of this
//! repository elects one, so a relay stands in front of each and adds it to the node's own
//! answers (`ControlResp::Nodes::follows`); all else passes as it came. A node
//! that is frozen stays silent behind its relay.

use crate::*;
use leader0_wire::proto::{Control, ControlResp, Follows};
use tokio::io::AsyncWriteExt;

/// What the relays say, and what they were asked.
#[derive(Default)]
pub struct Relays {
    follows: Mutex<Option<Follows>>,
    /// When they were asked whom they follow.
    asked: Mutex<Vec<Instant>>,
}

impl Relays {
    /// A relay of the node at `node`, each node known to its clients by its relay's address
    /// (`names`: the node's, the relay's).
    fn serve(self: &Arc<Self>, l: tokio::net::TcpListener, node: Addr, names: Arc<Names>) {
        let (relays, to) = (self.clone(), node.to_string().replace("tcp://", ""));
        tokio::spawn(async move {
            while let Ok((c, _)) = l.accept().await {
                let Ok(n) = tokio::net::TcpStream::connect(&to).await else {
                    continue;
                };
                c.set_nodelay(true).unwrap();
                n.set_nodelay(true).unwrap();
                let ((from_client, to_client), (from_node, to_node)) =
                    (c.into_split(), n.into_split());
                let (asks, says, names) = (relays.clone(), relays.clone(), names.clone());
                tokio::spawn(pump(from_client, to_node, move |f| {
                    let asked = f.kind == Kind::Control
                        && matches!(serde_json::from_slice(&f.body), Ok(Control::Nodes { .. }));
                    if asked {
                        asks.asked.lock().unwrap().push(Instant::now());
                    }
                }));
                tokio::spawn(pump(from_node, to_client, move |f| {
                    if f.kind == Kind::ControlResp
                        && let Ok(mut r) = ControlResp::decode(&f.body)
                        && let ControlResp::Nodes { nodes, follows, .. } = &mut r
                    {
                        *follows = *says.follows.lock().unwrap();
                        for m in nodes {
                            let named = names.iter().find(|(node, _)| *node == m.addr);
                            m.addr = named.map_or(m.addr.clone(), |(_, relay)| relay.clone());
                        }
                        f.body = r.encode().unwrap().into();
                    }
                }));
            }
        });
    }
}

type Names = Vec<(String, String)>;

/// Passes on each frame, as `edit` leaves it, until either side closes.
async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    edit: impl Fn(&mut Frame),
) {
    let mut buf = bytes::BytesMut::new();
    while let Ok(Some(mut f)) = leader0_wire::rpc::read_frame(&mut from, &mut buf).await {
        edit(&mut f);
        let mut out = bytes::BytesMut::new();
        f.encode_into(&mut out);
        if to.write_all(&out).await.is_err() {
            return;
        }
    }
}

/// The client reaches the nodes through relays from now on, and does not hedge, as the SDKs in
/// other languages do not: an append is sent to a second node for what that node says alone.
#[given(
    regex = r"^clients that do not hedge, to which every node says that it follows node (\d+) in term (\d+)$"
)]
pub async fn relayed(w: &mut Mesh, leader: u32, term: u64) {
    let relays = Arc::new(Relays::default());
    *relays.follows.lock().unwrap() = Some(Follows {
        leader: Some(leader),
        term,
    });
    let (mut doors, mut names) = (vec![], vec![]);
    for node in &w.addrs {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay = format!("tcp://{}", l.local_addr().unwrap());
        names.push((node.to_string(), relay));
        doors.push((l, node.clone()));
    }
    let addrs = names.iter().map(|n| n.1.parse().unwrap()).collect();
    let names = Arc::new(names);
    for (l, node) in doors {
        relays.serve(l, node, names.clone());
    }
    let mut mc = MeshClient::new(addrs, w.token.clone()).unwrap();
    Arc::get_mut(&mut mc).unwrap().hedge_after = Duration::from_secs(3600);
    (w.client, w.relays) = (Some(mc), relays);
}

/// The same, at the nodes themselves.
#[given("clients that do not hedge")]
pub async fn unhedged(w: &mut Mesh) {
    let mut mc = MeshClient::new(w.addrs.clone(), w.token.clone()).unwrap();
    Arc::get_mut(&mut mc).unwrap().hedge_after = Duration::from_secs(3600);
    w.client = Some(mc);
}

/// `producers_try_first_frozen`, and the others with a new leader a while after the freeze.
#[when(
    regex = r"^(\d+) producers append to node (\d+) for (\d+) seconds, it is frozen (\d+) seconds in, and (\d+) milliseconds later the others follow node (\d+) in term (\d+)$"
)]
#[allow(clippy::too_many_arguments)]
pub async fn frozen_and_followed(
    w: &mut Mesh,
    producers: usize,
    node: usize,
    secs: u64,
    at: u64,
    later: u64,
    leader: u32,
    term: u64,
) {
    let relays = w.relays.clone();
    let elected = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(at) + Duration::from_millis(later)).await;
        *relays.follows.lock().unwrap() = Some(Follows {
            leader: Some(leader),
            term,
        });
    });
    w.relays.asked.lock().unwrap().clear();
    produce(w, producers, 1000, 2, secs, node, Some(at)).await;
    elected.await.unwrap();
}

/// The same, and nothing said of a leader.
#[when(
    regex = r"^(\d+) producers append to node (\d+) for (\d+) seconds, and it is frozen (\d+) seconds in$"
)]
pub async fn frozen_alone(w: &mut Mesh, producers: usize, node: usize, secs: u64, at: u64) {
    w.relays.asked.lock().unwrap().clear();
    produce(w, producers, 1000, 2, secs, node, Some(at)).await;
}

#[then(regex = r"^every one of their appends was acknowledged within (\d+) milliseconds$")]
pub async fn acked_within(w: &mut Mesh, ms: u64) {
    let longest = w.waits.0;
    assert!(
        longest <= Duration::from_millis(ms),
        "the longest wait: {longest:?}"
    );
}

/// As without the field: the appends in flight to the frozen node are sent on once it has had
/// the client's timeout, and settled then.
#[then(regex = r"^their appends in flight waited out the client's timeout, and were acknowledged$")]
pub async fn waited_timeout(w: &mut Mesh) {
    let (longest, timeout) = (w.waits.0, w.client().rpc_timeout);
    assert!(
        longest >= timeout && longest < 2 * timeout,
        "the longest wait: {longest:?}, the client's timeout {timeout:?}"
    );
}

/// The producers that wait at one node share its asks: two each 50 ms, for as long as they wait.
/// (How many in all says how slow the machine is.)
#[then(
    regex = r"^the nodes were asked whom they follow at most (\d+) times in any (\d+) milliseconds$"
)]
pub async fn asked_at_most(w: &mut Mesh, n: usize, ms: u64) {
    let mut asked = w.relays.asked.lock().unwrap().clone();
    asked.sort_unstable();
    let within = |i: usize| {
        let end = asked[i] + Duration::from_millis(ms);
        asked[i..].iter().take_while(|&&t| t < end).count()
    };
    let most = (0..asked.len()).map(within).max().unwrap_or(0);
    println!("asked {} times, {most} at once", asked.len());
    assert!((2..=n).contains(&most), "asked {most} times in {ms} ms");
}
