//! A node of one, as it ships, and what a client with its token, or with a tenant's key, may send: requests that read, with any
//! numbers and names, and bytes that are none. No request ends the node or has it stop answering
//! (a panic on any of its threads ends the target), and none shows a tenant's key what is another's.
#![no_main]
mod any;
use any::{Do, Num, One, Say, batch, body, name, say, step};
use arbitrary::Arbitrary;
use bytes::{Bytes, BytesMut};
use leader0_cell::mv::Move;
use leader0_cell::node::{Stop, run};
use leader0_cell::{op, tenants};
use leader0_wire::keys::digest;
use leader0_node::node::NodeConfig;
use leader0_wire::proto::{
    BatchId, Control, Frame, Kind, LogId, OWNER, OwnerReq, Subscribe, SubscribeMany, WireCursor,
    encode_append, encode_append_many, encode_owner,
};
use libfuzzer_sys::fuzz_target;
use std::cell::RefCell;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

type At = Vec<(u8, Num, Num)>;

#[derive(Debug, Arbitrary)]
enum Asks {
    Raw(u8, Vec<u8>),
    Append(u8, Vec<(u8, u8, Num, Num, u8)>),
    Read(u8, Num, u32),
    FetchLog(u8, u8, Num, Num, u32, bool, Option<Num>),
    Fetch(Vec<(u8, u8, Num, Num)>),
    ReadCursor(u8, At, u32, bool),
    Ends(u8),
    CursorAt(u8, Num),
    Commit(u8, At, Num),
    Position(u8),
    Latest(u8),
    ReadEvent(u8, u8, Num, Num),
    Delete(u8, Option<Num>),
    Floor(u8),
    Owned(u8),
    Streams(u8, u8, u32),
    Stored(u8),
    Claim(u8, Num),
    Own(u8, Num, Option<Num>, bool, bool, Num),
    OwnRead(u8, Num, Num, u32),
    OwnControl(u8, Num),
    Current(u8, Num, bool),
    Feed(u8, At),
    Feeds(Vec<u8>, Vec<u8>),
    /// A mover's: JSON after a 0, batches after a 1.
    Move(bool, Num, Do),
    Import(One),
    List(u8, u8, u16),
    Pull(Vec<(u8, Num, Num)>),
    Rows(u8, u8),
    Say(Say),
    Tenants,
    Scope(u8, u8, u8),
    ScopeOf(u8, u8, u8),
}

fn cursor(c: At) -> WireCursor {
    c.iter()
        .map(|c| (format!("w{}", c.0 % 3), c.1.n(), c.2.n()))
        .collect()
}

fn log(s: u8, w: u8, e: Num) -> LogId {
    LogId {
        stream: name(s),
        writer: format!("w{}", w % 3),
        epoch: e.n(),
    }
}

fn frame(a: Asks) -> Option<(Kind, Bytes)> {
    let control = |c: Control| Some((Kind::Control, serde_json::to_vec(&c).unwrap().into()));
    let owner = |r: OwnerReq, b: &[u8]| Some((Kind::Owner, encode_owner(&r, b)));
    let mover = |j: serde_json::Value| Some((Kind::Raft, format!("\0{j}").into()));
    match a {
        Asks::Raw(k, b) => {
            let kinds = [
                Kind::Append,
                Kind::AppendMany,
                Kind::Control,
                Kind::Owner,
                Kind::Subscribe,
                Kind::SubscribeMany,
                Kind::Raft,
                Kind::Hello,
                Kind::HashOnly,
            ];
            Some((kinds[k as usize % kinds.len()], b.into()))
        }
        Asks::Append(copies, all) => {
            let one = |a: &(u8, u8, Num, Num, u8)| {
                let b = batch(a.0, &format!("w{}", a.1 % 3), a.2, a.3, a.4)?;
                Some(encode_append(copies, &b))
            };
            let all: Vec<Bytes> = all.iter().filter_map(one).collect();
            match all.len() {
                1 => Some((Kind::Append, all[0].clone())),
                _ => Some((Kind::AppendMany, encode_append_many(&all))),
            }
        }
        Asks::Read(s, t, limit) => control(Control::Read {
            stream: name(s),
            from_time_us: t.n(),
            limit,
        }),
        Asks::FetchLog(s, w, e, from, max_bytes, times, end) => control(Control::FetchLog {
            log: log(s, w, e),
            from_seq: from.n(),
            max_bytes,
            times,
            end: end.map(Num::n),
        }),
        Asks::Fetch(ids) => control(Control::Fetch {
            ids: ids
                .iter()
                .map(|i| BatchId {
                    log: log(i.0, i.1, i.2),
                    first_seq: i.3.n(),
                })
                .collect(),
        }),
        Asks::ReadCursor(s, c, max_bytes, times) => control(Control::ReadCursor {
            stream: name(s),
            cursor: cursor(c),
            max_bytes,
            times,
        }),
        Asks::Ends(s) => control(Control::Ends { stream: name(s) }),
        Asks::CursorAt(s, t) => control(Control::CursorAt {
            settled: Default::default(),
            stream: name(s),
            time_ms: t.n(),
        }),
        Asks::Commit(s, c, generation) => control(Control::Commit {
            missed: Default::default(),
            group: "g".into(),
            stream: name(s),
            cursor: cursor(c),
            generation: generation.n(),
        }),
        Asks::Position(s) => control(Control::Position {
            group: "g".into(),
            stream: name(s),
        }),
        Asks::Latest(s) => control(Control::Latest { stream: name(s) }),
        Asks::ReadEvent(s, w, e, seq) => control(Control::ReadEvent {
            log: log(s, w, e),
            seq: seq.n(),
        }),
        Asks::Delete(s, None) => control(Control::Delete { stream: name(s) }),
        Asks::Delete(s, Some(e)) => control(Control::DeleteOwned {
            stream: name(s),
            epoch: e.n(),
        }),
        Asks::Floor(s) => control(Control::Floor { stream: name(s) }),
        Asks::Owned(s) => control(Control::Owned { stream: name(s) }),
        Asks::Streams(p, a, limit) => control(Control::Streams {
            prefix: name(p)[..1].into(),
            after: name(a),
            limit,
            local: false,
            have: None,
        }),
        Asks::Stored(p) => control(Control::Stored { prefix: name(p) }),
        Asks::Claim(s, e) => owner(
            OwnerReq::Claim {
                stream: name(s),
                epoch: e.n(),
            },
            &[],
        ),
        Asks::Own(s, e, expect, ckpt, told, first) => {
            let b = batch(s, OWNER, e, first, 0)?;
            let r = OwnerReq::Append {
                stream: name(s),
                epoch: e.n(),
                expect: expect.map(Num::n),
                ckpt,
                told,
            };
            owner(r, &b)
        }
        Asks::OwnRead(s, e, from, max_bytes) => owner(
            OwnerReq::Read {
                stream: name(s),
                epoch: e.n(),
                from: from.n(),
                max_bytes,
            },
            &[],
        ),
        Asks::OwnControl(s, e) => owner(
            OwnerReq::Control {
                stream: name(s),
                epoch: e.n(),
            },
            &[],
        ),
        Asks::Current(s, e, told) => owner(
            OwnerReq::Current {
                stream: name(s),
                epoch: e.n(),
                told,
            },
            &[],
        ),
        Asks::Feed(s, c) => {
            let s = Subscribe {
                stream: name(s),
                cursor: cursor(c),
            };
            Some((Kind::Subscribe, serde_json::to_vec(&s).unwrap().into()))
        }
        Asks::Feeds(add, remove) => {
            let of = |v: Vec<u8>| v.into_iter().map(name).collect();
            let s = SubscribeMany {
                add: of(add),
                remove: of(remove),
            };
            Some((Kind::SubscribeMany, serde_json::to_vec(&s).unwrap().into()))
        }
        Asks::Move(b, token, d) => {
            let tenant = if b { "b" } else { "a" };
            let m = Move {
                tenant: tenant.into(),
                prefixes: vec![format!("{tenant}/")],
                token: token.n(),
                step: step(d),
            };
            mover(serde_json::json!({ "step": m }))
        }
        Asks::Import(one) => match body(one)? {
            (op::Kind::Import, b) => Some((Kind::Raft, [&[1][..], &b].concat().into())),
            _ => None,
        },
        Asks::List(p, after, limit) => mover(serde_json::json!({
            "list": { "prefixes": [&name(p)[..1]], "after": name(after), "limit": limit },
        })),
        Asks::Pull(of) => {
            let of: Vec<_> = of.iter().map(|p| (name(p.0), (p.1.n(), p.2.n()))).collect();
            mover(serde_json::json!({ "pull": { "streams": of } }))
        }
        Asks::Rows(p, after) => mover(serde_json::json!({
            "rows": { "prefixes": [&name(p)[..1]], "after": name(after) },
        })),
        Asks::Say(s) => {
            let command = say(s);
            // (an id is a tenant's once, and the key of `KEY` is to open something)
            let ends = format!("{command:?}").contains("DeleteTenant { id: \"a\" }");
            (!ends).then(|| control(Control::Tenant { command }))?
        }
        Asks::Tenants => control(Control::Tenants),
        Asks::Scope(t, k, d) => control(Control::Scope {
            token: format!(
                "pk_{}_k{}_{}",
                ["a", "b", "_"][t as usize % 3],
                k % 3,
                d % 2
            ),
        }),
        Asks::ScopeOf(t, k, d) => control(Control::ScopeOf {
            tenant: ["a", "b", "_"][t as usize % 3].into(),
            key: format!("k{}", k % 3),
            digest: digest(&[b'0' + d % 2]),
        }),
    }
}

const OWN: &str = "own";
/// A key of tenant `a`, which no input takes back.
const KEY: &str = "pk_a_key_s";

static NODE: LazyLock<SocketAddr> = LazyLock::new(|| {
    let dir = tempfile::tempdir().unwrap().keep();
    let at = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut c = NodeConfig::single(0, "d", dir, OWN.into());
    c.audit = true;
    tenants::serve();
    c.listen_tcp = Some(at);
    (c.target_copies, c.segment_size) = (1, 1 << 20);
    (c.retention_bytes, c.retention_ms) = (Some(8 << 20), Some(604_800_000));
    std::thread::spawn(move || {
        let ended = run(c, Default::default(), || Stop::No, std::sync::Arc::new(|| None), None);
        panic!("the node ended: {ended:?}");
    });
    let mut own = dial(at, OWN);
    let first = serde_json::json!([
        { "op": "tenant", "command": say(Say::Make(0)) },
        { "op": "tenant", "command": leader0_wire::control::Command::IssueKey {
            tenant: "a".into(), key: "key".into(), digest: digest(b"s"), read: true, write: true, expires_ms: None,
        } },
        { "op": "scope", "token": KEY },
    ]);
    // (it leads once it has said a time or two that it does not)
    for _ in 0..500 {
        for c in first.as_array().unwrap() {
            let b = bytes(Kind::Control, 1, serde_json::to_vec(c).unwrap().into());
            assert!(asked(&mut own, &b, 1, &mut |_, b| {
                if b.windows(6).any(|w| w == b"prefix") {
                    READY.store(true, Relaxed);
                }
            }));
        }
        if READY.load(Relaxed) {
            return at;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("no key of the tenant's");
});

static READY: AtomicBool = AtomicBool::new(false);
thread_local!(static CONN: RefCell<[Option<TcpStream>; 2]> = const { RefCell::new([None, None]) });

fn dial(at: SocketAddr, token: &str) -> TcpStream {
    let hello = serde_json::json!({ "token": token }).to_string();
    for _ in 0..500 {
        if let Ok(mut c) = TcpStream::connect(at) {
            c.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            c.write_all(&bytes(Kind::Hello, 0, hello.into())).unwrap();
            return c;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("the node takes no connection");
}

fn bytes(kind: Kind, id: u64, body: Bytes) -> BytesMut {
    let mut b = BytesMut::new();
    Frame::new(kind, id, body).encode_into(&mut b);
    b
}

/// Sends `b`, and reads till the answer to `id`, all of it seen by `see`. False: the node closed the
/// connection.
fn asked(c: &mut TcpStream, b: &[u8], id: u64, see: &mut dyn FnMut(u8, &[u8])) -> bool {
    if c.write_all(b).is_err() {
        return false;
    }
    let mut body = vec![];
    loop {
        let mut h = [0; 13];
        match c.read_exact(&mut h) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => panic!("no answer"),
            Err(_) => return false,
        }
        let n = u32::from_le_bytes(h[..4].try_into().unwrap()) as usize;
        body.resize(n - 9, 0);
        if c.read_exact(&mut body).is_err() {
            return false;
        }
        see(h[4], &body);
        if h[5..13] == id.to_le_bytes() {
            return true;
        }
    }
}

fuzz_target!(|input: (bool, Vec<Asks>)| {
    let (key, all) = input;
    let at = *NODE;
    let token = if key { KEY } else { OWN };
    let mut see = |kind: u8, b: &[u8]| {
        let others = key && kind == Kind::Batches as u8 && b.windows(3).any(|w| w == b"b/s");
        assert!(!others, "a key of a tenant's was shown another's");
    };
    CONN.with_borrow_mut(|c| {
        let c = &mut c[key as usize];
        let mut b = BytesMut::new();
        for (i, a) in (1..).zip(all) {
            if let Some((kind, body)) = frame(a) {
                b.extend(bytes(kind, i, body));
            }
        }
        let last = serde_json::to_vec(&Control::Status).unwrap();
        let id = u64::MAX - 7;
        b.extend(bytes(Kind::Control, id, last.clone().into()));
        // (feeds stay with their connection: a new one now and then)
        if !asked(c.get_or_insert_with(|| dial(at, token)), &b, id, &mut see) || b.len() % 16 == 0 {
            let mut new = dial(at, token);
            assert!(
                asked(
                    &mut new,
                    &bytes(Kind::Control, id, last.into()),
                    id,
                    &mut see
                ),
                "it answers no more"
            );
            *c = Some(new);
        }
    });
});
