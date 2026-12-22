//! Why: an A2A send that waits, and a stream, hold the task they follow as a `serde_json::Value`,
//! up to ~100 times its text, for as long as they last, and the door's room counted the request's
//! bytes alone: 8 waits held 3 MB of room and 1 GB of memory. Measured here against the room
//! with a counting allocator, in a binary of its own.

// a counting allocator is a `GlobalAlloc`, an unsafe trait: it only counts and forwards to `System`
#![allow(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    /// What this thread allocated and did not free.
    static MINE: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
}
/// One test at a time: what is live is the whole binary's.
static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size(), Relaxed);
        MINE.set(MINE.get() + l.size() as isize);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        MINE.set(MINE.get() - l.size() as isize);
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static A: Counting = Counting;

mod props {
    use super::*;
    use leader0_agents::a2a::size;
    use proptest::prelude::*;
    use serde_json::Value;

    fn value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<i32>().prop_map(Value::from),
            "[a-z]{0,40}".prop_map(Value::from),
        ];
        leaf.prop_recursive(4, 200, 30, |v| {
            prop_oneof![
                proptest::collection::vec(v.clone(), 0..30).prop_map(Value::from),
                proptest::collection::btree_map("[a-z]{0,6}", v, 0..30)
                    .prop_map(|m| Value::Object(m.into_iter().collect())),
            ]
        })
    }

    proptest! {
        /// Why: a followed task's room is `size` of it: less than it takes, and the room bounds
        /// nothing; many times more, and few tasks could be followed at once. Whatever the
        /// value, parsed or cloned, it is what the value allocates or up to three times that.
        #[test]
        fn a_value_s_size_is_at_least_what_it_allocates(v in value()) {
            let _alone = ALONE.blocking_lock();
            let text = v.to_string();
            let before = MINE.get();
            let parsed: Value = serde_json::from_str(&text).unwrap();
            let taken = (MINE.get() - before) as usize;
            let said = size(&parsed);
            prop_assert!(said >= taken, "{} said, {} taken: {}", said, taken, text);
            prop_assert!(said <= 3 * taken, "{} said, {} taken: {}", said, taken, text);
        }
    }
}

mod model {
    use super::*;
    use leader0_gateway::http::Products;
    use leader0_gateway::testkit::{Node, ask_with, door_to, holds, one_node};
    use serde_json::{Value, json};
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    const PRODUCTS: Products = |cfg| Ok(vec![Arc::new(leader0_agents::a2a::A2a::new(cfg)?)]);

    async fn rpc(at: SocketAddr, method: &str, params: Value) -> Value {
        // (as text alone: what is measured is the door's)
        let body = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{params}}}"#);
        drop(params);
        let head = "a2a-version: 1.0\r\n";
        let path = "/a2a/acme/echo";
        let (status, said) = ask_with(at, "POST", path, "acme", head, body.as_bytes()).await;
        assert!(status == 200 && said.get("error").is_none(), "{status}");
        said["result"].clone()
    }

    /// What the room holds once it has held it for half a second.
    async fn settled(meter: &leader0_wire::rpc::Meter) -> usize {
        let (mut held, mut same) = (meter.held(), 0);
        while same < 10 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let now = meter.held();
            same = if now == held { same + 1 } else { 0 };
            held = now;
        }
        held
    }

    /// Why (`MC_door_room_follow_uncounted`): however many requests wait on their tasks, the
    /// memory they hold is in the door's room, so the room bounds it. All of it is given back
    /// once they are answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_room_holds_what_requests_that_wait_hold() {
        const WAITS: usize = 8;
        let _alone = ALONE.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let (_held, node_at) = leader0_node::test_util::reserve();
        let mut node = one_node(dir.path());
        node.listen_tcp = Some(node_at);
        let node = Node::open_as(node).await.unwrap();
        node.spawn_listeners().await.unwrap();
        let meter = leader0_wire::rpc::Meter::new(256 << 20);
        let own = meter.clone();
        let (_door, at) = door_to(node_at, PRODUCTS, |d| d.admitted = own).await;
        // (small values, the costliest: 100 KB of text, ~10 MB held)
        let send = |id: usize, small: usize, now: bool| {
            json!({"configuration": {"returnImmediately": now},
                "message": {"messageId": format!("m{id}"), "role": "ROLE_USER",
                    "parts": [{"text": "hi"}], "metadata": {"a": vec![json!({"": 0}); small]}}})
        };
        rpc(at, "SendMessage", send(100, 15_000, true)).await;
        assert_eq!(holds(&meter, 0).await, 0);
        let before = LIVE.load(Relaxed);
        let mut waits = vec![];
        for i in 0..WAITS {
            let ask = send(i, 15_000, false);
            waits.push(tokio::spawn(async move {
                rpc(at, "SendMessage", ask).await["task"]["id"]
                    .as_str()
                    .map(String::from)
            }));
            settled(&meter).await;
        }
        let (held, live) = (meter.held(), LIVE.load(Relaxed) - before);
        assert!(waits.iter().all(|w| !w.is_finished()), "each still waits");
        // (beside them: the node's and its client's copies of the events, as text)
        let beside = 16 << 20;
        assert!(live > 64 << 20, "the test holds enough to tell: {live}");
        assert!(live <= held + beside, "{live} bytes live, {held} of room");
        for i in 0..WAITS {
            let id = leader0_agents::a2a::task_id(&format!("m{i}"));
            rpc(at, "CancelTask", json!({ "id": id })).await;
        }
        for w in waits {
            assert!(w.await.unwrap().is_some());
        }
        assert_eq!(holds(&meter, 0).await, 0, "all of it given back");
        drop(node);
    }
}
