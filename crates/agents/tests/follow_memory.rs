//! Why: an A2A send that waits, and a stream, held the task they follow as a `serde_json::Value`,
//! up to ~100 times its text, for as long as they lasted, and the door's room counted the
//! request's bytes alone: 8 waits held 3 MB of room and 1 GB of memory. Measured here against the
//! room with a counting allocator, in a binary of its own.

// a counting allocator is a `GlobalAlloc`, an unsafe trait: it only counts and forwards to `System`
#![allow(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size(), Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static A: Counting = Counting;

mod model {
    use super::*;
    use leader0_gateway::http::Products;
    use leader0_gateway::testkit::{Node, ask_with, door_to, one_node};
    use serde_json::{Value, json};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    const PRODUCTS: Products = |cfg| Ok(vec![Arc::new(leader0_agents::a2a::A2a::new(cfg)?)]);

    /// A request's body, as text alone: what is measured is the door's.
    fn body(method: &str, params: Value) -> String {
        format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{params}}}"#)
    }

    async fn rpc(at: SocketAddr, body: String) -> Value {
        let head = "a2a-version: 1.0\r\n";
        let path = "/a2a/acme/echo";
        let (status, said) = ask_with(at, "POST", path, "acme", head, body.as_bytes()).await;
        let ok = status == 200 && said.get("error").is_none();
        assert!(ok, "{status}: {}", said.get("error").unwrap_or(&said));
        said["result"].clone()
    }

    /// Why (`MC_door_room_follow_whole`): however many requests wait on their tasks, the memory
    /// they hold is in the door's room, so the room bounds it: nothing they parsed is held. Each
    /// is answered with its whole task all the same.
    ///
    /// It goes by what the door and its node hold and answer: a slow runner's node took longer
    /// than the door gives one (1.5 s), a send not yet stored was taken for one that waits, and
    /// was answered 503. The one clock left is a send's own `MAX_WAIT` (60 s): the sends are all
    /// waiting, and their tasks canceled, within it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn requests_that_wait_hold_no_more_than_their_room() {
        const WAITS: usize = 8;
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        // (room for every send to parse at once)
        let meter = leader0_wire::rpc::Meter::new(1 << 30);
        let own = meter.clone();
        let (_door, at) = door_to(node_at, PRODUCTS, |d| {
            // (its node answers when it does: how long that takes is not measured here)
            let (nodes, long) = ([format!("tcp://{node_at}")], Duration::from_secs(600));
            let client = leader0_client::Client::connect_with_timeout(&nodes, "tok", long);
            let mut client = client.unwrap();
            client.set_append_deadline(long).unwrap();
            (d.admitted, d.client) = (own, client);
            // (a send that waits opens one feed, not one each 15 s)
            d.keep_alive = long;
        })
        .await;
        // (bounded only so that room never given back fails here, and does not hang)
        let free = async || {
            let given = async {
                while meter.held() != 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            let given = tokio::time::timeout(Duration::from_secs(60), given).await;
            assert!(given.is_ok(), "{} of room never given back", meter.held());
        };
        // (small values, the costliest: 100 KB of text, ~10 MB as `Value`s)
        let send = |id: usize, now: bool| {
            let params = json!({"configuration": {"returnImmediately": now},
                "message": {"messageId": format!("m{id}"), "role": "ROLE_USER",
                    "parts": [{"text": "hi"}], "metadata": {"a": vec![json!({"": 0}); 15_000]}}});
            body("SendMessage", params)
        };
        rpc(at, send(100, true)).await;
        free().await;
        let before = LIVE.load(Relaxed);
        let asks: Vec<_> = (0..WAITS).map(|i| send(i, false)).collect();
        // (a send gives back all but its body's length once its task is stored, then reads the
        // task and waits on a feed of it: so much held, and a feed each, is all of them waiting)
        let bodies: usize = asks.iter().map(String::len).sum();
        let waits: Vec<_> = (asks.into_iter())
            .map(|ask| {
                tokio::spawn(async move {
                    let task = &rpc(at, ask).await["task"];
                    let small = &task["history"][0]["metadata"]["a"];
                    (small.as_array().map(Vec::len), task["status"].clone())
                })
            })
            .collect();
        let feeds = || {
            let ok = "leader0_requests_total{kind=\"subscribe\",outcome=\"ok\"} ";
            let said = node.metrics();
            let n = said.lines().find_map(|l| l.strip_prefix(ok));
            n.map_or(0, |n| n.parse::<usize>().unwrap())
        };
        // (beside them: the node's and its client's copies of the events, as text. Asked until
        // it holds, as a read's bytes may be let go a moment after, or until a send is answered:
        // with no update to its task, that is after `MAX_WAIT`)
        let beside = 16 << 20;
        loop {
            let (held, live) = (meter.held(), LIVE.load(Relaxed).saturating_sub(before));
            if feeds() == WAITS && held == bodies && live <= held + beside {
                break;
            }
            assert!(
                waits.iter().all(|w| !w.is_finished()),
                "one ended: {live} bytes live, {held} of room, {bodies} of bodies, {} feeds",
                feeds()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // (together: each must end its task within its send's `MAX_WAIT`)
        let cancels = (0..WAITS).map(|i| {
            let id = leader0_agents::a2a::task_id(&format!("m{i}"));
            tokio::spawn(rpc(at, body("CancelTask", json!({ "id": id }))))
        });
        for c in cancels.collect::<Vec<_>>() {
            c.await.unwrap();
        }
        for w in waits {
            let (small, status) = w.await.unwrap();
            assert_eq!(small, Some(15_000));
            assert_eq!(status["state"], "TASK_STATE_CANCELED");
        }
        // (all of it given back)
        free().await;
        drop(node);
    }
}
