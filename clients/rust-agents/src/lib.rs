//! The Rust SDK's agent features, on `leader0-client`'s hooks:
//!
//! - Re-sent context stored once: a producer and a consumer that are both `set_extents` store an
//!   event as what it adds to what its writer log already holds ([`extents`]): `leader0-client`'s
//!   `Transform` and `Rebuild` hooks ([`ExtentsWriter`], [`ExtentsReader`]).
//! - Forks of owned streams ([`fork`], [`ClientExt::fork`]) and a node's read of one event of an
//!   extents stream ([`ClientExt::event`]).
//! - Agents ([`agent`]): mailboxes, request/reply, sessions and checkpoints, as conventions
//!   over the above.
#![forbid(unsafe_code)]

pub mod agent;
pub mod messages;

use anyhow::{Context, bail};
use bytes::Bytes;
use leader0_client::owned::{Owner, refusal};
use leader0_client::{Client, Consumer, Event, LogId, Producer, Rebuild, Result, Transform};
use leader0_wire::client::MeshClient;
use leader0_wire::proto::{Control, ControlResp, Kind, OwnerCode, OwnerReq, OwnerResp};
use leader0_wire::proto::{decode_owner, encode_owner};
use leader0_wire::rpc::RpcClient;
use std::sync::Arc;

pub use leader0_wire_agents::extents::{self, Extents};
pub use leader0_wire_agents::fork::{ForkRefused, fork_event, fork_resume};

/// About the most bytes of events an extents consumer rebuilds in one `poll` (and one event
/// whatever its size): `max_bytes` bounds the stored bytes a poll looks at, and an event stored
/// as a few bytes rebuilds to megabytes. Twice the largest read of stored bytes a node gives,
/// so a stream that shares nothing reads as fast as before.
pub const POLL_REBUILT_BYTES: usize = 16 << 20;

/// An extents producer's hook (`Producer::with_hook`): its writer log's encoder, when on.
#[derive(Default)]
pub struct ExtentsWriter(Option<extents::Encoder>);

impl ExtentsWriter {
    pub fn new(on: Option<Extents>) -> ExtentsWriter {
        ExtentsWriter(on.map(extents::Encoder::new))
    }
}

impl Transform for ExtentsWriter {
    #[inline]
    fn on(&self) -> bool {
        self.0.is_some()
    }

    #[inline]
    fn encode(&mut self, seq: u64, payload: &[u8]) -> anyhow::Result<Vec<u8>> {
        self.0.as_mut().context("extents off")?.encode(seq, payload)
    }
}

/// An extents consumer's hook (`Consumer::with_hook`): each writer log's arena and event in the
/// making, when on.
#[derive(Default)]
pub struct ExtentsReader(Option<extents::Readers>);

impl ExtentsReader {
    pub fn new(on: bool) -> ExtentsReader {
        ExtentsReader(on.then(Default::default))
    }
}

impl Rebuild for ExtentsReader {
    #[inline]
    fn on(&self) -> bool {
        self.0.is_some()
    }

    #[inline]
    fn room(&self) -> usize {
        POLL_REBUILT_BYTES
    }

    #[inline]
    fn batch(
        &mut self,
        log: &LogId,
        events: impl Iterator<Item = Event>,
        out: &mut Vec<Event>,
        room: &mut usize,
    ) -> Option<u64> {
        (self.0.as_mut()).and_then(|r| r.batch(log, events, out, room))
    }

    #[inline]
    fn resume(&self, log: &LogId) -> Option<u64> {
        self.0.as_ref().and_then(|r| r.resume(log))
    }

    #[inline]
    fn take_error(&mut self) -> Option<anyhow::Error> {
        self.0.as_mut().and_then(|r| r.take_error())
    }
}

/// An extents producer (`ExtentsWriter`).
pub trait ProducerExt {
    /// Stores each event as what it adds to what this producer's writer log already holds (an
    /// agent's request that repeats the conversation costs what is new in it): see
    /// [`extents`]. Every producer and consumer of the stream must agree; set it before the
    /// first `send`. It includes `set_chunked`. What it changes for the caller:
    ///
    /// - **No dedup ids and no `put`**: an event the broker drops or compacts away takes with
    ///   it bytes that later events name. Both are refused: the next `flush` reports it.
    /// - **After an append failed** (`flush` or `sync` returned its error) the producer sends
    ///   nothing more: what it encoded since names bytes the stream may not hold, and the
    ///   broker serves nothing of a writer log past a missing batch. Events sent since the
    ///   last `sync` that returned `Ok` are unknown, as without this mode; a new producer
    ///   (a new writer log, a new arena) sends them again.
    /// - **Memory**: the producer holds its arena, up to `Extents::arena_bytes` and one
    ///   event's new bytes, about 0.4 times that for its index, and its last event
    ///   (`extent_bytes`). `park` lets go of it.
    /// - **Retention**: a trim that cuts this writer log inside an arena leaves the rest of
    ///   that arena's events unreadable (readers pass over them): up to
    ///   `Extents::reset_events - 1` events past the trim.
    fn set_extents(&mut self, on: Option<Extents>);
    /// The bytes an extents producer holds for its writer log (0: none).
    fn extent_bytes(&self) -> usize;
    /// An extents producer lets go of its arena: its next event starts a new one. For a
    /// stream that has gone idle (a producer does not notice by itself).
    fn park(&mut self);
}

impl ProducerExt for Producer<ExtentsWriter> {
    fn set_extents(&mut self, on: Option<Extents>) {
        self.set_hook(ExtentsWriter::new(on));
    }

    fn extent_bytes(&self) -> usize {
        self.hook().0.as_ref().map_or(0, |e| e.bytes())
    }

    fn park(&mut self) {
        if let Some(e) = self.hook_mut().0.as_mut() {
            e.park();
        }
    }
}

/// An extents consumer (`ExtentsReader`).
pub trait ConsumerExt {
    /// Reads the events an extents producer stored (`ProducerExt::set_extents`): set it before
    /// the first `poll`. Wherever the consumer starts, it yields whole events: one in the
    /// middle of an arena first reads the log again from the arena's start (at most
    /// `Extents::reset_events` events, or `Extents::arena_bytes`), and `cursor` and `commit`
    /// give the position after the last event yielded, as without this mode. Events whose
    /// arena's start retention has trimmed are passed over (`passed_over` counts them); a
    /// damaged event, or one that is not of this mode, is an error of the next `poll`, and
    /// its log is read on from its next reset. It holds each writer log's arena and last
    /// event, at most about `extents::READER_BYTES` over the stream's logs.
    fn set_extents(&mut self, on: bool);
    /// Events an extents consumer passed over.
    fn passed_over(&self) -> u64;
}

impl ConsumerExt for Consumer<ExtentsReader> {
    fn set_extents(&mut self, on: bool) {
        self.set_hook(ExtentsReader::new(on));
    }

    fn passed_over(&self) -> u64 {
        self.hook().0.as_ref().map_or(0, |r| r.passed_over)
    }
}

/// A client's forks and its read of one event.
#[allow(async_fn_in_trait)]
pub trait ClientExt {
    /// Forks owned stream `from` at `at` to a new owned stream `to` ([`fork`]), taking `to`
    /// over at the clock's epoch if it copies: its owner, whose events go on at `at + 1`.
    /// None: `to` already is this fork whole (a retry after it finished), and its owner, if
    /// any, keeps it; take it over (`own`) to write.
    async fn fork(&self, from: &str, at: u64, to: &str) -> Result<Option<Owner>>;
    /// One event of an extents stream, rebuilt by a node: for a reader that does not hold
    /// the stream's arena (a debugger opening one request). `seq` is the event's sequence
    /// number as a consumer yields it. `None`: retention took the event, or the start of the
    /// arena it is stored against, on a node, and no node that answers holds it. An event over about 16 MiB, or one whose arena is over
    /// `extents::REBUILD_BYTES` stored or rebuilt, is refused: read it with a consumer.
    async fn event(
        &self,
        stream: &str,
        writer: &str,
        epoch: u64,
        seq: u64,
    ) -> Result<Option<Bytes>>;
}

impl ClientExt for Client {
    async fn fork(&self, from: &str, at: u64, to: &str) -> Result<Option<Owner>> {
        let epoch = leader0_client::epoch_nanos();
        Ok(fork(self, from, at, to, epoch).await?.0)
    }

    async fn event(
        &self,
        stream: &str,
        writer: &str,
        epoch: u64,
        seq: u64,
    ) -> Result<Option<Bytes>> {
        Ok(event(self, stream, writer, epoch, seq).await?)
    }
}

async fn event(
    client: &Client,
    stream: &str,
    writer: &str,
    epoch: u64,
    seq: u64,
) -> anyhow::Result<Option<Bytes>> {
    let log = LogId {
        stream: stream.into(),
        writer: writer.into(),
        epoch,
    };
    let body = Bytes::from(serde_json::to_vec(&Control::ReadEvent { log, seq })?);
    let of = || format!("{stream}/{writer} seq {seq}");
    let mc = client.mesh();
    let asked = mc.read_event(client.preferred(stream), body, mc.rpc_timeout);
    let f = RpcClient::answer(asked.await.with_context(of)?).with_context(of)?;
    match serde_json::from_slice(&f.body) {
        _ if f.kind == Kind::Batches => Ok(Some(f.body)),
        Ok(ControlResp::Event { gone: true }) => Ok(None),
        _ => bail!("{}: no node holds all of the event", of()),
    }
}

/// `fork(A, at, B)` (the model is `crates/models/src/fork.rs`):
/// a node copies owned stream `from`'s first `at` events into owned stream `to`, then the fork
/// event (`fork_event`) at `at`, and holds `to`'s owner at `epoch`: returned, its own events
/// go on at `at + 1`; with the bytes it copied. Idempotent on (`from`, `at`, `to`): a retry
/// after a crash goes on from where the copy got to; one after the fork finished returns None,
/// and takes nothing over. A refused fork (`ForkRefused`) takes nothing over.
pub async fn fork(
    client: &Client,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> Result<(Option<Owner>, u64)> {
    fork_on(client, client.preferred(to), from, at, to, epoch).await
}

/// `fork`, run by node `node` (the first from it that takes the dial): a test's, which picks
/// the node it kills or keeps.
#[doc(hidden)]
pub async fn fork_on(
    client: &Client,
    node: usize,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> Result<(Option<Owner>, u64)> {
    Ok(fork_(client.mesh().clone(), node, from, at, to, epoch).await?)
}

async fn fork_(
    mc: Arc<MeshClient>,
    start: usize,
    from: &str,
    at: u64,
    to: &str,
    epoch: u64,
) -> anyhow::Result<(Option<Owner>, u64)> {
    let req = OwnerReq::Fork {
        from: from.into(),
        at,
        to: to.into(),
        epoch,
    };
    let (node, f) = mc.once(start, Kind::Owner, encode_owner(&req, &[])).await?;
    let f = leader0_wire::rpc::RpcClient::answer(f)?;
    anyhow::ensure!(f.kind == Kind::Owner, "unexpected {:?}", f.kind);
    let (head, _): (OwnerResp, Bytes) = decode_owner(&f.body)?;
    Ok(match forked(head)? {
        None => (None, 0),
        Some((len, bytes)) => (Some(Owner::held(mc, node, to, epoch, len, None)), bytes),
    })
}

/// A fork's answer: none for a whole stream forked, else the new log's length and bytes.
fn forked(head: OwnerResp) -> anyhow::Result<Option<(u64, u64)>> {
    match refusal(fork_refusal(head)?)? {
        OwnerResp::Forked { whole: true, .. } => Ok(None),
        OwnerResp::Forked { len, bytes, .. } => Ok(Some((len, bytes))),
        r => bail!("unexpected {r:?}"),
    }
}

/// A fork's refusal as `ForkRefused`; any other answer as it is.
fn fork_refusal(r: OwnerResp) -> anyhow::Result<OwnerResp> {
    let OwnerResp::Refused { code, at, why } = &r else {
        return Ok(r);
    };
    let e = match code {
        OwnerCode::NotOwned => ForkRefused::NotOwned,
        OwnerCode::BeyondEnd => ForkRefused::BeyondEnd(*at),
        OwnerCode::Conflict => ForkRefused::Conflict,
        OwnerCode::Exists => ForkRefused::Exists,
        _ => return Ok(r),
    };
    Err(anyhow::Error::new(e).context(why.clone()))
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why: a fork's refusal is said as `ForkRefused` (the door answers each with its own
    /// status), whatever the node's words; any other answer is Core's to read.
    #[test]
    fn a_fork_s_refusals_read_as_fork_refused() {
        let refused = |code, at| OwnerResp::Refused {
            code,
            at,
            why: "w".into(),
        };
        let cases = [
            (OwnerCode::NotOwned, ForkRefused::NotOwned),
            (OwnerCode::BeyondEnd, ForkRefused::BeyondEnd(3)),
            (OwnerCode::Conflict, ForkRefused::Conflict),
            (OwnerCode::Exists, ForkRefused::Exists),
        ];
        for (code, want) in cases {
            let e: leader0_client::Error = fork_refusal(refused(code, 3)).unwrap_err().into();
            assert_eq!(e.downcast_ref::<ForkRefused>(), Some(&want));
        }
        let fenced = fork_refusal(refused(OwnerCode::Fenced, 9)).unwrap();
        let e = refusal(fenced).unwrap_err();
        assert!(e.downcast_ref::<ForkRefused>().is_none());
    }

    /// Why: a fork answers with the log it made, or none for a whole stream, and with
    /// nothing else: any other answer is an error, not a log of no length.
    #[test]
    fn a_fork_s_answer_is_its_log_or_none_and_nothing_else() {
        let f = |whole, len, bytes| OwnerResp::Forked {
            whole,
            epoch: 1,
            len,
            bytes,
        };
        assert_eq!(forked(f(true, 5, 9)).unwrap(), None);
        assert_eq!(forked(f(false, 5, 9)).unwrap(), Some((5, 9)));
        assert!(forked(OwnerResp::Stored { seq: 0 }).is_err());
    }

    /// Why: a plain producer's hook is off until set, and an extents one encodes what a reader
    /// of the mode reads back; a consumer's hook is off until set.
    #[test]
    fn an_extents_hook_is_off_until_set() {
        assert!(!ExtentsWriter::default().on() && !ExtentsReader::default().on());
        assert!(ExtentsWriter::default().encode(0, b"x").is_err());
        let mut w = ExtentsWriter::new(Some(Extents::default()));
        let stored = w.encode(0, b"hello").unwrap();
        assert!(w.on() && !stored.is_empty());
        let mut r = ExtentsReader::new(true);
        assert!(r.on() && r.room() == POLL_REBUILT_BYTES && r.take_error().is_none());
        assert_eq!(
            r.resume(&LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            }),
            None
        );
    }
}

/// The read of one event (`event`), against a reference: nodes that each answer it their way.
#[cfg(test)]
mod model_event {
    use super::*;
    use leader0_wire::proto::{Frame, PEER_PROTOCOL};
    use proptest::prelude::*;

    /// What a node says of the event.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Says {
        Holds,
        /// Its retention took it.
        Gone,
        Lacks,
        /// It holds it and cannot give it (larger than a frame, damaged).
        Refuses,
        /// It is down.
        Nothing,
    }

    async fn node(says: Says) -> String {
        slow_node(says, std::time::Duration::ZERO).await
    }

    /// A node that answers `after` it was asked.
    async fn slow_node(says: Says, after: std::time::Duration) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("tcp://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                if says == Says::Nothing {
                    continue;
                }
                tokio::spawn(async move {
                    let mut buf = bytes::BytesMut::new();
                    while let Ok(Some(f)) = leader0_wire::rpc::read_frame(&mut c, &mut buf).await {
                        let event = |gone| {
                            let r = serde_json::to_vec(&ControlResp::Event { gone }).unwrap();
                            (Kind::ControlResp, r.into())
                        };
                        let (kind, body) = match (f.kind, says) {
                            (Kind::Hello, _) => {
                                (Kind::Hello, PEER_PROTOCOL.to_le_bytes().to_vec().into())
                            }
                            (_, Says::Holds) => (Kind::Batches, "the event".into()),
                            (_, Says::Refuses) => (Kind::Error, "larger than a frame".into()),
                            (_, says) => event(says == Says::Gone),
                        };
                        if f.kind != Kind::Hello {
                            tokio::time::sleep(after).await;
                        }
                        let mut out = bytes::BytesMut::new();
                        Frame::new(kind, f.req_id, body).encode_into(&mut out);
                        if tokio::io::AsyncWriteExt::write_all(&mut c, &out)
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
        addr
    }

    /// Why: a node that takes a connection and answers nothing (frozen) says nothing of the
    /// event. With another that says it is gone, the reader hears so within its timeout; with
    /// the frozen node alone it is an error.
    #[tokio::test]
    async fn a_frozen_node_does_not_keep_a_reader_from_hearing_an_event_is_gone() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let frozen = format!("tcp://{}", l.local_addr().unwrap());
        let t = std::time::Duration::from_secs(6);
        let addrs = [frozen.clone(), node(Says::Gone).await];
        let client = Client::connect_with_timeout(&addrs, "tok", t).unwrap();
        let got = tokio::time::timeout(t, client.event("s", "w", 1, 0)).await;
        assert_eq!(got.expect("within the timeout").unwrap(), None);
        // two of them, asked first: what the third says ends the wait
        let addrs = [frozen.clone(), frozen.clone(), node(Says::Gone).await];
        let client = Client::connect_with_timeout(&addrs, "tok", t).unwrap();
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let body = serde_json::to_vec(&Control::ReadEvent { log, seq: 0 }).unwrap();
        let asked = client.mesh().read_event(0, body.into(), t * 2 / 3);
        let got = tokio::time::timeout(t, asked).await;
        assert_eq!(
            got.expect("within the timeout").unwrap().kind,
            Kind::ControlResp
        );
        let t = std::time::Duration::from_millis(200);
        let client = Client::connect_with_timeout(&[frozen], "tok", t).unwrap();
        client.event("s", "w", 1, 0).await.unwrap_err();
    }

    /// Why: a large event over a slow link, or one read from the object store, takes most of the
    /// timeout. The node that holds it is waited for as long as the caller can wait, whatever
    /// the others say; one that only lacks the event says nothing of it, so a caller that waits
    /// less (the gateway's door) does not stop at its answer.
    #[tokio::test]
    async fn a_slow_node_that_holds_an_event_is_waited_for() {
        let t = std::time::Duration::from_secs(6);
        let slow = || slow_node(Says::Holds, t * 4 / 5);
        let ask = |says, wait| async move {
            let addrs = [node(says).await, slow().await, node(says).await];
            let client = Client::connect_with_timeout(&addrs, "tok", t).unwrap();
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let body = serde_json::to_vec(&Control::ReadEvent { log, seq: 0 }).unwrap();
            client
                .mesh()
                .read_event(1, body.into(), wait)
                .await
                .unwrap()
        };
        let got = tokio::join!(
            ask(Says::Gone, t),
            ask(Says::Lacks, t),
            ask(Says::Lacks, t * 2 / 3),
            ask(Says::Gone, t * 2 / 3),
        );
        let event = |f: &Frame| f.kind == Kind::Batches;
        assert_eq!([event(&got.0), event(&got.1), event(&got.2)], [true; 3]);
        assert!(!event(&got.3), "a door's tenant would have given up");
    }

    /// Why: "gone" says that no node that answered holds the event. The one that holds it is
    /// down: the reader is told it is gone, not an error for as long as any node is down.
    #[tokio::test]
    async fn an_event_only_a_node_that_is_down_holds_reads_as_gone() {
        for says in [[Says::Gone, Says::Nothing], [Says::Nothing, Says::Gone]] {
            let addrs = [node(says[0]).await, node(says[1]).await];
            let client = Client::connect(&addrs, "tok").unwrap();
            let got = client.event("s", "w", 1, 0).await.unwrap();
            assert_eq!(got, None, "{says:?}");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Why: each node trims by its own clock and bytes, so one that says an event is gone
        /// says it of its own copy. The event is read if any node gives it, whichever is asked
        /// first; a node that holds it and refuses it is heard over one that trimmed it; it is
        /// gone if a node says so and no other says more, a node down or not.
        #[test]
        fn an_event_is_gone_only_if_no_node_says_more(
            says in prop::collection::vec(
                prop::sample::select(vec![
                    Says::Holds, Says::Gone, Says::Lacks, Says::Refuses, Says::Nothing,
                ]),
                1..5,
            ),
            stream in "[a-z]{3}",
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let got = rt.block_on(async {
                let mut addrs = vec![];
                for &s in &says {
                    addrs.push(node(s).await);
                }
                let client = Client::connect(&addrs, "tok").unwrap();
                client.event(&stream, "w", 1, 0).await
            });
            let any = |s| says.contains(&s);
            match got {
                Ok(Some(e)) => prop_assert!(any(Says::Holds) && e == "the event"),
                Ok(None) => prop_assert!(
                    any(Says::Gone) && !any(Says::Holds) && !any(Says::Refuses)
                ),
                Err(e) => {
                    let refused = format!("{e:#}").contains("larger than a frame");
                    prop_assert_eq!(refused, any(Says::Refuses), "{:#}", e);
                    prop_assert!(!any(Says::Holds) && (refused || !any(Says::Gone)), "{:#}", e);
                }
            }
        }
    }
}
