//! Agent conventions over plain streams: no broker protocol of their own.
//!
//! - **Mailbox**: an agent's inbox is the stream [`inbox`]; it reads it through its own reader
//!   group ([`Mailboxes::mailbox`]), so what is sent while it is offline waits for it.
//! - **Request/reply**: a [`Message`] carries a correlation id and the stream its reply goes
//!   to; [`Message::reply`] keeps the id, [`Replies::reply`] takes the reply with it. The id
//!   is also the event's dedup id, so a request (or reply) sent again is stored once. No
//!   timeout: the broker has no scheduled messages, so a requester bounds its own wait.
//! - **Session**: two streams, [`session`]'s input and output (under `<prefix>/agents/`, as
//!   every agent stream), each followed from a cursor.
//! - **Checkpoint**: [`Messages::checkpoint`] puts a reader's stream, cursor and state on a
//!   compacted stream under a key (the newest per key survives); [`Mailboxes::restore`] reads
//!   it back, and the reader goes on with `consumer_at(&cp.stream, cp.cursor)`.

use anyhow::{Context, Result};
use bytes::Bytes;
use leader0_client::{
    Client, Consumer, Cursor, Missed, Producer, Rebuild, Start, Transform, now_ms,
};
use leader0_wire::cursor::{WireMissed, cursor_from_wire, cursor_to_wire};
use leader0_wire::proto::WireCursor;

/// Agent `id`'s mailbox stream.
pub fn inbox(prefix: &str, id: &str) -> String {
    format!("{prefix}/agents/{id}/inbox")
}

/// Session `id`'s (input, output) streams: under `<prefix>/agents/`, as every agent stream, which
/// the HTTP door keeps raw.
pub fn session(prefix: &str, id: &str) -> (String, String) {
    let s = format!("{prefix}/agents/sessions/{id}");
    (format!("{s}/in"), format!("{s}/out"))
}

/// A request or a reply: its correlation id, the stream a reply goes to (empty: none), its body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub id: String,
    pub reply_to: String,
    pub body: Bytes,
}

/// A reader's place, as a checkpoint holds it: the stream it reads, its cursor, its state, and
/// the field of what it missed that a checkpoint of an earlier release filled (the SDK keeps no
/// such record now: written empty, and read as any checkpoint says it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub stream: String,
    pub cursor: Cursor,
    pub missed: Missed,
    pub state: Bytes,
}

/// An event's payload: a compact JSON head (never a raw newline), a newline, the body.
fn frame(head: Vec<u8>, body: &[u8]) -> Vec<u8> {
    [&head[..], b"\n", body].concat()
}

fn unframe(payload: &[u8]) -> Result<(&[u8], Bytes)> {
    let at = (payload.iter().position(|&b| b == b'\n')).context("not an agent message")?;
    Ok((&payload[..at], Bytes::copy_from_slice(&payload[at + 1..])))
}

impl Message {
    pub fn encode(&self) -> Vec<u8> {
        let head = serde_json::to_vec(&(&self.id, &self.reply_to)).expect("strings serialize");
        frame(head, &self.body)
    }

    pub fn decode(payload: &[u8]) -> leader0_client::Result<Message> {
        Ok(Self::decode_(payload)?)
    }

    fn decode_(payload: &[u8]) -> Result<Message> {
        let (head, body) = unframe(payload)?;
        let (id, reply_to) = serde_json::from_slice(head)?;
        Ok(Message { id, reply_to, body })
    }

    /// The reply to this request: its id, for its `reply_to` stream.
    pub fn reply(&self, body: impl Into<Bytes>) -> Message {
        let (id, reply_to, body) = (self.id.clone(), String::new(), body.into());
        Message { id, reply_to, body }
    }
}

impl Checkpoint {
    pub fn encode(&self) -> Vec<u8> {
        let wire = cursor_to_wire(&self.cursor, &self.stream);
        let head = serde_json::to_vec(&(&self.stream, wire, self.missed.to_wire()))
            .expect("a cursor serializes");
        frame(head, &self.state)
    }

    pub fn decode(payload: &[u8]) -> leader0_client::Result<Checkpoint> {
        Ok(Self::decode_(payload)?)
    }

    fn decode_(payload: &[u8]) -> Result<Checkpoint> {
        let (head, state) = unframe(payload)?;
        let (stream, wire, missed): (String, WireCursor, WireMissed) = serde_json::from_slice(head)
            .context("a checkpoint of another release: it does not say what its reader missed")?;
        let cursor = cursor_from_wire(wire, &stream);
        Ok(Checkpoint {
            stream,
            cursor,
            missed: Missed::from_wire(missed),
            state,
        })
    }
}

/// `restore` found no checkpoint on a stream that retention has taken part of: it was never
/// written, or it is one that retention took, and the stream cannot say which.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaybeTrimmed {
    pub stream: String,
    pub key: String,
}

impl std::fmt::Display for MaybeTrimmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "no checkpoint under {:?} on {}, and retention has taken part of the stream: the \
             checkpoint may be gone, or the agent new. Keep checkpoints on a stream whose \
             retention is longer than an agent is ever idle",
            self.key, self.stream
        )
    }
}

impl std::error::Error for MaybeTrimmed {}

/// A client's agent mailboxes and checkpoints.
#[allow(async_fn_in_trait)]
pub trait Mailboxes {
    /// Agent `id`'s mailbox, from where its group (`id`) committed, else its start.
    async fn mailbox(&self, prefix: &str, id: &str) -> leader0_client::Result<Consumer>;
    /// The newest checkpoint under `key` on `stream`, if any. An error that is a
    /// [`MaybeTrimmed`] (`downcast_ref`), not none, when there is none and retention has taken
    /// part of the stream, whoever wrote it: an agent that is known to be new starts from nothing
    /// on it, and any other would do its work twice.
    async fn restore(&self, stream: &str, key: &str) -> leader0_client::Result<Option<Checkpoint>>;
}

impl Mailboxes for Client {
    async fn mailbox(&self, prefix: &str, id: &str) -> leader0_client::Result<Consumer> {
        let start = Start::Committed {
            or: Box::new(Start::Beginning),
        };
        self.consumer(&inbox(prefix, id), id, start).await
    }

    // Limitation: reads every key of the stream; a keyed read if checkpoint streams grow large
    async fn restore(&self, stream: &str, key: &str) -> leader0_client::Result<Option<Checkpoint>> {
        let found = newest(self.latest(stream).await?, key)?;
        // (asked after the read: what retention took before it is said)
        let trimmed = found.is_none() && self.trimmed(stream).await?;
        restored(found, trimmed, stream, key)
    }
}

/// `found` as `restore` says it: none only of a stream that retention took nothing of.
fn restored(
    found: Option<Checkpoint>,
    trimmed: bool,
    stream: &str,
    key: &str,
) -> leader0_client::Result<Option<Checkpoint>> {
    if found.is_none() && trimmed {
        let (stream, key) = (stream.into(), key.into());
        return Err(leader0_client::Error::new(MaybeTrimmed { stream, key }));
    }
    Ok(found)
}

/// `key`'s checkpoint among a compacted stream's newest values.
fn newest(latest: Vec<(Vec<u8>, Bytes)>, key: &str) -> Result<Option<Checkpoint>> {
    let found = latest.into_iter().find(|(k, _)| k == key.as_bytes());
    found.map(|(_, v)| Checkpoint::decode_(&v)).transpose()
}

/// The reply with correlation id `id` among `events`, if one is.
fn matching(events: &[leader0_client::Event], id: &str) -> Result<Option<Message>> {
    for e in events {
        let m = Message::decode_(&e.payload).with_context(|| e.stream.clone())?;
        if m.id == id {
            return Ok(Some(m));
        }
    }
    Ok(None)
}

/// A producer's messages and checkpoints.
pub trait Messages {
    /// Buffers a message, its correlation id its dedup id (`sync` to have it acknowledged).
    fn message(&mut self, m: &Message);
    /// Buffers a checkpoint under `key`, on a compacted stream (`sync` to have it acknowledged).
    fn checkpoint(&mut self, key: &str, cp: &Checkpoint);
}

impl<T: Transform> Messages for Producer<T> {
    fn message(&mut self, m: &Message) {
        self.send(now_ms() * 1000, m.id.as_bytes(), &m.encode());
    }

    fn checkpoint(&mut self, key: &str, cp: &Checkpoint) {
        self.put(now_ms() * 1000, key.as_bytes(), &cp.encode());
    }
}

/// A consumer of replies.
#[allow(async_fn_in_trait)]
pub trait Replies {
    /// Reads on to the reply with correlation id `id`, passing over the events before it: one
    /// reply stream per requester, a request at a time (else decode and match yourself).
    async fn reply(&mut self, id: &str) -> leader0_client::Result<Message>;
}

impl<R: Rebuild> Replies for Consumer<R> {
    // Limitation: polls every 50 ms; follow with `Client::tail` if reply latency matters
    async fn reply(&mut self, id: &str) -> leader0_client::Result<Message> {
        loop {
            let events = self.poll(leader0_client::MAX_BATCH_BYTES as u32).await?;
            if let Some(m) = matching(&events, id)? {
                return Ok(m);
            }
            if events.is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use leader0_client::LogId;
    use proptest::prelude::*;

    fn event(payload: Vec<u8>) -> leader0_client::Event {
        let (stream, writer) = ("acme/r".into(), "w".into());
        let (epoch, seq, event_time_us) = (1, 0, 0);
        let payload = payload.into();
        leader0_client::Event {
            stream,
            writer,
            epoch,
            seq,
            event_time_us,
            payload,
        }
    }

    /// Why: an agent restarted from a stream that retention trimmed must not be told there was
    /// never a checkpoint: it would read its inbox again from the start and answer twice.
    #[test]
    fn no_checkpoint_is_said_only_of_a_stream_retention_took_nothing_of() {
        let cp = Checkpoint {
            stream: "s".into(),
            cursor: Default::default(),
            missed: Missed::default(),
            state: Bytes::from_static(b"x"),
        };
        assert!(restored(None, false, "c", "k").unwrap().is_none());
        assert!(
            restored(Some(cp.clone()), false, "c", "k")
                .unwrap()
                .is_some()
        );
        // (told apart from a node that does not answer: a caller that knows the agent is new goes on)
        let e = restored(None, true, "c", "k").unwrap_err();
        let (stream, key) = ("c".into(), "k".into());
        assert_eq!(e.downcast_ref(), Some(&MaybeTrimmed { stream, key }));
        assert!(e.to_string().contains("may be gone"), "{e}");
    }

    /// Why: an agent and a session are found by these names, by every SDK and operator.
    #[test]
    fn names() {
        assert_eq!(inbox("acme", "a1"), "acme/agents/a1/inbox");
        assert_eq!(
            session("acme", "s1"),
            (
                "acme/agents/sessions/s1/in".into(),
                "acme/agents/sessions/s1/out".into()
            )
        );
    }

    /// Why: a message is sent with its correlation id as its dedup id, so a request sent
    /// again is stored once; and stamped with the time it is sent. A checkpoint is put under
    /// its key, which compaction keeps the newest of.
    #[test]
    fn a_message_is_sent_under_its_id_and_a_checkpoint_under_its_key() {
        let mut p = Client::connect(&["tcp://127.0.0.1:1"], "tok")
            .unwrap()
            .producer("s", "w");
        let before = now_ms();
        let m = Message {
            id: "r-1".into(),
            reply_to: "acme/r".into(),
            body: Bytes::from_static(b"q"),
        };
        p.message(&m);
        let cp = Checkpoint {
            stream: "s".into(),
            cursor: Cursor::new(),
            missed: Missed::default(),
            state: Bytes::from_static(b"st"),
        };
        p.checkpoint("s1", &cp);
        let after = now_ms();
        let events = p.buffered();
        assert_eq!(events[0].1, leader0_client::dedup_key(b"r-1"));
        assert_eq!(Message::decode(&events[0].2).unwrap(), m);
        assert_eq!(events[1].1, b"s1");
        assert_eq!(Checkpoint::decode(&events[1].2).unwrap(), cp);
        for e in events {
            assert!(
                (before..=after).contains(&(e.0 / 1000)),
                "{} not in {before}..={after} ms",
                e.0
            );
        }
    }

    /// Why: a restart goes on from its own key's checkpoint, never another agent's; and a
    /// requester takes the reply with its id, passing over others, never a non-message.
    #[test]
    fn the_newest_checkpoint_and_the_reply_are_found_by_key_and_id() {
        let cp = |s: &str| Checkpoint {
            stream: s.into(),
            cursor: Cursor::new(),
            missed: Missed::default(),
            state: Bytes::new(),
        };
        let all = vec![
            (b"s0".to_vec(), cp("a").encode().into()),
            (b"s1".to_vec(), cp("b").encode().into()),
        ];
        assert_eq!(newest(all.clone(), "s1").unwrap(), Some(cp("b")));
        assert_eq!(newest(all, "s2").unwrap(), None);
        let m = |id: &str| Message {
            id: id.into(),
            reply_to: String::new(),
            body: Bytes::new(),
        };
        let evs = [event(m("r-1").encode()), event(m("r-2").encode())];
        assert_eq!(matching(&evs, "r-2").unwrap(), Some(m("r-2")));
        assert_eq!(matching(&evs, "r-3").unwrap(), None);
        assert!(matching(&[event(b"not a message".to_vec())], "r-1").is_err());
    }

    /// Why: a message is these bytes in every SDK: one that writes them otherwise does
    /// not interoperate, whatever an id holds: serde_json's escapes, the short ones and
    /// `\u00XX` in lower case for the other controls, and nothing else.
    #[test]
    fn a_message_is_these_bytes_in_every_sdk() {
        let m = |id: &str, reply_to: &str, body: &'static [u8]| Message {
            id: id.into(),
            reply_to: reply_to.into(),
            body: Bytes::from_static(body),
        };
        assert_eq!(
            m("r-1", "acme/r", b"q").encode(),
            b"[\"r-1\",\"acme/r\"]\nq"
        );
        let odd = "a\nb\"c\\d\u{1}\u{1f}\u{7f}/é\u{2028}🌍";
        let enc = m(odd, "", &[0, 10, 255]).encode();
        let head = &enc[..enc.iter().position(|&b| b == b'\n').unwrap()];
        let want = "[\"a\\nb\\\"c\\\\d\\u0001\\u001f\u{7f}/é\u{2028}🌍\",\"\"]";
        assert_eq!(std::str::from_utf8(head).unwrap(), want);
    }

    proptest! {
        /// Why: a request's id and reply stream are how its reply finds the requester; any
        /// string, a newline in it included, must come back as sent, and the body byte for byte.
        #[test]
        fn a_message_comes_back_as_sent(id in ".*", reply_to in ".*", body in prop::collection::vec(any::<u8>(), 0..64)) {
            let m = Message { id, reply_to, body: body.into() };
            prop_assert_eq!(Message::decode(&m.encode()).unwrap(), m.clone());
            prop_assert_eq!(&m.reply("x").id, &m.id);
        }

        /// Why: a reader restarted from a checkpoint must read on from exactly its cursor.
        #[test]
        fn a_checkpoint_comes_back_as_stored(
            logs in prop::collection::btree_map(("[a-z\n]{0,4}", any::<u64>()), any::<u64>(), 0..6),
            state in prop::collection::vec(any::<u8>(), 0..64),
        ) {
            let stream = "acme/agents/sessions/s/in".to_string();
            let cursor: Cursor = (logs.into_iter())
                .map(|((writer, epoch), s)| (LogId { stream: stream.clone(), writer, epoch }, s))
                .collect();
            let missed = (cursor_to_wire(&cursor, &stream).into_iter()).map(|(w, e, s)| (w, e, s / 2, vec![s]));
            let missed = Missed::from_wire(missed.collect());
            let cp = Checkpoint { stream, cursor, missed, state: state.into() };
            prop_assert_eq!(Checkpoint::decode(&cp.encode()).unwrap(), cp);
        }

        /// Why: an inbox takes any writer's events: one that is not a message, or one cut
        /// short in its head, is refused and never taken for another message.
        #[test]
        fn damage_is_refused(bytes in prop::collection::vec(any::<u8>(), 0..64), cut in 0usize..64) {
            let _ = (Message::decode(&bytes), Checkpoint::decode(&bytes));
            let m = Message { id: "r-1".into(), reply_to: "acme/r".into(), body: Bytes::from_static(b"{}") };
            let enc = m.encode();
            let head = enc.iter().position(|&b| b == b'\n').unwrap();
            let cut = cut % head;
            let damaged = [&enc[..cut], &enc[head..]].concat();
            prop_assert!(Message::decode(&damaged).is_err());
            prop_assert!(Message::decode(&enc[..cut]).is_err());
        }
    }
}
