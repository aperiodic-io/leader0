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
    asked: std::sync::atomic::AtomicUsize,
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
                    asks.asked.fetch_add(asked as usize, Ordering::Relaxed);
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
    w.relays.asked.store(0, Ordering::Relaxed);
    produce(w, producers, 1000, 2, secs, node, Some(at)).await;
    elected.await.unwrap();
}

/// The same, and nothing said of a leader.
#[when(
    regex = r"^(\d+) producers append to node (\d+) for (\d+) seconds, and it is frozen (\d+) seconds in$"
)]
pub async fn frozen_alone(w: &mut Mesh, producers: usize, node: usize, secs: u64, at: u64) {
    w.relays.asked.store(0, Ordering::Relaxed);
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

#[then(regex = r"^the nodes were asked whom they follow at most (\d+) times$")]
pub async fn asked_at_most(w: &mut Mesh, n: usize) {
    let asked = w.relays.asked.load(Ordering::Relaxed);
    assert!(asked <= n, "asked {asked} times");
}

struct Says {
    follows: Vec<Mutex<Follows>>,
    stalls: Vec<AtomicBool>,
    /// When each append reached the relay of node 1, the leader named next.
    came: Mutex<Vec<Instant>>,
}

fn measured_relay(
    says: Arc<Says>,
    i: usize,
    l: tokio::net::TcpListener,
    node: Addr,
    names: Arc<Names>,
) {
    let to = node.to_string().replace("tcp://", "");
    tokio::spawn(async move {
        while let Ok((c, _)) = l.accept().await {
            let Ok(n) = tokio::net::TcpStream::connect(&to).await else {
                continue;
            };
            c.set_nodelay(true).unwrap();
            n.set_nodelay(true).unwrap();
            let ((from_client, to_client), (from_node, to_node)) = (c.into_split(), n.into_split());
            let (a, b, names) = (says.clone(), says.clone(), names.clone());
            tokio::spawn(async move {
                let (mut from, mut to) = (from_client, to_node);
                let mut buf = bytes::BytesMut::new();
                while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut from, &mut buf).await {
                    if a.stalls[i].load(Ordering::Relaxed)
                        && matches!(f.kind, Kind::Append | Kind::AppendMany)
                    {
                        continue;
                    }
                    if i == 1 && matches!(f.kind, Kind::Append | Kind::AppendMany) {
                        a.came.lock().unwrap().push(Instant::now());
                    }
                    let mut out = bytes::BytesMut::new();
                    f.encode_into(&mut out);
                    if to.write_all(&out).await.is_err() {
                        return;
                    }
                }
            });
            tokio::spawn(pump(from_node, to_client, move |f| {
                if f.kind == Kind::ControlResp
                    && let Ok(mut r) = ControlResp::decode(&f.body)
                    && let ControlResp::Nodes { nodes, follows, .. } = &mut r
                {
                    let its = *b.follows[i].lock().unwrap();
                    *follows = Some(its);
                    for m in nodes.iter_mut() {
                        let named = names.iter().find(|(node, _)| *node == m.addr);
                        m.addr = named.map_or(m.addr.clone(), |(_, relay)| relay.clone());
                    }
                    nodes.sort_by_key(|m| Some(m.id) != its.leader);
                    f.body = r.encode().unwrap().into();
                }
            }));
        }
    });
}

#[when("the silences of its producers are measured")]
pub async fn measured(w: &mut Mesh) {
    let runs: usize = std::env::var("MEASURE_RUNS").map_or(1, |v| v.parse().unwrap());
    let f = |leader, term| Follows {
        leader: Some(leader),
        term,
    };
    let ms = Duration::from_millis;
    let n = w.addrs.len();
    let mut lost = 0;
    println!("CSV,fault,elect_ms,run,producer,before_max_ms,fault_max_ms,back_max_ms,acked");
    for run in 0..runs {
        for fault in ["none", "freeze", "kill", "cut"] {
            for elect in [50u64, 150] {
                if fault == "none" && elect != 50 {
                    continue;
                }
                let says = Arc::new(Says {
                    follows: (0..n).map(|_| Mutex::new(f(0, 1))).collect(),
                    stalls: (0..n).map(|_| AtomicBool::new(false)).collect(),
                    came: Mutex::default(),
                });
                let set = |i: usize, v| *says.follows[i].lock().unwrap() = v;
                let (mut doors, mut names) = (vec![], vec![]);
                for node in &w.addrs {
                    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    names.push((
                        node.to_string(),
                        format!("tcp://{}", l.local_addr().unwrap()),
                    ));
                    doors.push((l, node.clone()));
                }
                let addrs: Vec<String> = names.iter().map(|n| n.1.clone()).collect();
                let names = Arc::new(names);
                for (i, (l, node)) in doors.into_iter().enumerate() {
                    measured_relay(says.clone(), i, l, node, names.clone());
                }
                let client = leader0_client::Client::connect(&addrs, &w.token).unwrap();
                let begin = Instant::now();
                let end = begin + ms(18_000 + 37 * run as u64);
                let tag = format!("m-{fault}-{elect}-{run}");
                let writers: Vec<_> = (0..64)
                    .map(|p| {
                        let (client, stream) = (client.clone(), format!("{tag}-{p}"));
                        tokio::spawn(async move {
                            let mut pr = client.producer(&stream, "w");
                            let (mut waits, mut k) = (vec![], 0u64);
                            while Instant::now() < end {
                                let t = Instant::now();
                                pr.send(k, b"", &k.to_le_bytes());
                                pr.sync().await.expect("an append failed");
                                waits.push((t, t.elapsed()));
                                k += 1;
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                            (stream, waits)
                        })
                    })
                    .collect();
                tokio::time::sleep(ms(3000 + 37 * run as u64)).await;
                let at = Instant::now();
                match fault {
                    "freeze" => signal(w, 0, "STOP"),
                    "kill" => w.kill(0),
                    "cut" => says.stalls[0].store(true, Ordering::Relaxed),
                    _ => {}
                }
                tokio::time::sleep(ms(elect)).await;
                if fault != "none" {
                    set(1, f(1, 2));
                    set(2, f(1, 2));
                }
                tokio::time::sleep(ms(10_000 - elect)).await;
                let back = Instant::now();
                match fault {
                    "freeze" => signal(w, 0, "CONT"),
                    "kill" => {
                        w.start(0);
                        w.wait_ready(0).await;
                    }
                    "cut" => says.stalls[0].store(false, Ordering::Relaxed),
                    _ => {}
                }
                tokio::time::sleep(ms(300)).await;
                if fault != "none" {
                    set(0, f(1, 2));
                    tokio::time::sleep(ms(1500)).await;
                    (0..n).for_each(|i| set(i, f(0, 3)));
                }
                let direct = leader0_client::Client::connect(
                    &w.addrs.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
                    &w.token,
                )
                .unwrap();
                for (p, t) in writers.into_iter().enumerate() {
                    let (stream, waits) = t.await.unwrap();
                    let max = |from: Instant, to: Instant| {
                        let of = waits
                            .iter()
                            .filter(|(t, d)| *t + *d >= from && *t + *d < to);
                        of.map(|w| w.1.as_micros() as f64 / 1000.0)
                            .fold(0.0, f64::max)
                    };
                    println!(
                        "CSV,{fault},{elect},{run},{p},{:.1},{:.1},{:.1},{}",
                        max(begin + ms(1000), at),
                        max(at, back),
                        max(back, end + ms(60_000)),
                        waits.len()
                    );
                    let mut c = direct.consumer_at(&stream, Default::default());
                    let mut got = vec![0u8; waits.len()];
                    let until = Instant::now() + ms(20_000);
                    while got.contains(&0) && Instant::now() < until {
                        for e in c.poll(1 << 20).await.unwrap_or_default() {
                            got[e.event_time_us as usize] += 1;
                        }
                    }
                    lost += got.iter().filter(|&&g| g != 1).count();
                }
                let came = says.came.lock().unwrap().clone();
                let came: Vec<_> = (came.iter().filter(|c| **c > at).take(8))
                    .map(|c| c.duration_since(at).as_millis())
                    .collect();
                println!("CAME {tag}: the first appends at node 1, ms after the fault: {came:?}");
                println!("DONE {tag} lost_or_twice={lost}");
            }
        }
    }
    assert_eq!(lost, 0);
}
