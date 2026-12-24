//! Appendable messages (a model's answer as it is written): one event whose end is not known
//! yet, sent part by part as `chunks::tagged` runs on Core's producer (`Producer::set_open`,
//! `push_tagged`), and read back whole at its commit or part by part (`Consumer::set_parts`).

use leader0_client::{CHUNK_BYTES, Consumer, Producer, Rebuild, Transform};
use leader0_wire::chunks::{ABORT, tagged};

/// A producer's appendable messages.
pub trait Appendable {
    /// Begins an appendable message with its first part: one event whose end is not known
    /// yet, sent as it is written. `append` adds to it, `commit` ends it, `abort` drops it;
    /// nothing else is sent while it is open. A consumer that is `set_chunked` gets it whole
    /// at its commit, one that is `set_deltas` each part as it arrives. A chunked producer
    /// only, its hook off; no dedup id. Each part is buffered as any event: `flush` sends it.
    fn begin(&mut self, time_us: u64, part: &[u8]);
    /// Adds a part to the open message.
    fn append(&mut self, time_us: u64, part: &[u8]);
    /// Ends the open message with its last part (may be empty): readers get it whole.
    fn commit(&mut self, time_us: u64, part: &[u8]);
    /// Ends the open message without a commit: readers of whole events never see it, and
    /// readers of deltas are told.
    fn abort(&mut self, time_us: u64);
}

impl<T: Transform> Appendable for Producer<T> {
    fn begin(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, true, false, part)
    }

    fn append(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, false, false, part)
    }

    fn commit(&mut self, time_us: u64, part: &[u8]) {
        self.part(time_us, false, true, part)
    }

    fn abort(&mut self, time_us: u64) {
        match self.is_open() {
            true => self.push_tagged(time_us, vec![ABORT]),
            false => self.refuse_event("no message is open"),
        }
        self.set_open(false);
    }
}

/// A part of an appendable message, as `chunks::tagged`: `opens` begins it, `closes` commits it.
trait Part {
    fn part(&mut self, time_us: u64, opens: bool, closes: bool, part: &[u8]);
}

impl<T: Transform> Part for Producer<T> {
    fn part(&mut self, time_us: u64, opens: bool, closes: bool, part: &[u8]) {
        if !self.is_chunked() || self.hook().on() {
            return self
                .refuse_event("an appendable message takes a chunked producer, its hook off");
        }
        if self.is_open() == opens {
            return self.refuse_event(match opens {
                true => "a message is open: commit or abort it first",
                false => "no message is open",
            });
        }
        self.set_open(!closes);
        tagged(part, CHUNK_BYTES, opens, closes).for_each(|c| self.push_tagged(time_us, c));
    }
}

/// A consumer of appendable messages part by part.
pub trait Deltas {
    /// Reads appendable messages (`Appendable::begin`) part by part as they arrive: set it
    /// before the first `poll`. It includes `set_chunked`, and `poll` yields each stored event
    /// still tagged (`chunks::WHOLE`, `FIRST`, `MIDDLE`, `LAST` or `ABORT`, then its bytes)
    /// with the sequence of its message's first part: an event a chunked producer cut reads
    /// as a message committed, and a duplicate (its dedup id seen by the nodes or this one) as a
    /// message aborted. `cursor` and `commit` give the start of the message being
    /// read, so a consumer that resumes gets its parts again from the first.
    fn set_deltas(&mut self, on: bool);
}

impl<R: Rebuild> Deltas for Consumer<R> {
    fn set_deltas(&mut self, on: bool) {
        self.set_chunked(on);
        self.set_parts(on);
    }
}

/// Appendable messages on Core's producer and consumer (moved from leader0-client's tests):
/// whole at a commit, or part by part.
#[cfg(test)]
mod tests {
    use super::{Appendable, Deltas};
    use leader0_client::{CHUNK_BYTES, Client, Consumer, Event, Producer};
    use leader0_wire::chunks;
    use leader0_wire::proto::Batch;

    /// What a consumer in `mode` reads of what `p` buffered, as a node answers it, and its cursor
    /// on `p`'s log after.
    fn read_back(
        client: &Client,
        p: &Producer,
        mode: fn(&mut Consumer),
    ) -> (Vec<Event>, Option<u64>) {
        let evs: Vec<(u64, &[u8], &[u8])> = (p.buffered().iter())
            .map(|(t, k, v)| (*t, &k[..], &v[..]))
            .collect();
        let (log, end) = p.position();
        let first = end - p.buffered().len() as u64;
        let b = Batch::encode_keyed(log, first, &evs).unwrap();
        let mut body = (b.len() as u32).to_le_bytes().to_vec();
        body.extend_from_slice(&b);
        let mut c = client.consumer_at("s", Default::default());
        mode(&mut c);
        let got = c.take(body.into(), None).unwrap().unwrap();
        assert!(c.refused().is_none());
        (got, c.cursor().get(log).copied())
    }

    mod props_messages {
        use super::*;

        /// Why: an appendable message is what a producer of a model's answer sends as it is
        /// written: a reader of whole events gets it once, whole, at its commit, and nothing of
        /// one aborted; a reader of deltas gets each part as it was appended (a part over a chunk
        /// cut, and put back), with its message's sequence and how it ended.
        #[test]
        fn an_appendable_message_reads_back_whole_or_as_its_deltas() {
            let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
            let mut p = client.producer("s", "w");
            p.set_chunked(true);
            let big = vec![7u8; CHUNK_BYTES + 3];
            p.begin(1, b"Hel");
            p.append(2, b"lo, ");
            p.append(3, &big);
            p.commit(4, b"world");
            p.send(5, &[], b"an event");
            p.begin(6, b"never mind");
            p.abort(7);
            let start = p.position().1;
            p.begin(8, b"still writing");
            assert!(p.refused().is_none());
            let (whole, at) = read_back(&client, &p, |c| c.set_chunked(true));
            assert_eq!(
                at,
                Some(start),
                "a resumed reader starts at the open message"
            );
            let payloads: Vec<Vec<u8>> = whole.iter().map(|e| e.payload.to_vec()).collect();
            let message = [&b"Hello, "[..], &big, b"world"].concat();
            assert_eq!(payloads, [message.clone(), b"an event".to_vec()]);
            assert_eq!((whole[0].seq, whole[0].event_time_us), (0, 1));
            let (mut deltas, at) = read_back(&client, &p, |c| c.set_deltas(true));
            assert_eq!(at, Some(start));
            assert_eq!(
                deltas.pop().map(|e| (e.seq, e.payload.to_vec())),
                Some((start, b"\x01still writing".to_vec()))
            );
            let (mut shown, mut ends) = (std::collections::BTreeMap::<u64, Vec<u8>>::new(), vec![]);
            for e in &deltas {
                shown
                    .entry(e.seq)
                    .or_default()
                    .extend_from_slice(&e.payload[1..]);
                if e.payload[0] != chunks::FIRST && e.payload[0] != chunks::MIDDLE {
                    ends.push((e.seq, e.payload[0]));
                }
            }
            let seqs: Vec<u64> = shown.keys().copied().collect();
            assert_eq!(shown[&0], message);
            assert_eq!(&shown[&seqs[1]], b"an event");
            assert_eq!(&shown[&seqs[2]], b"never mind");
            let ended = [
                (0, chunks::LAST),
                (seqs[1], chunks::WHOLE),
                (seqs[2], chunks::ABORT),
            ];
            assert_eq!(ends, ended);
        }

        /// Why: one message is open at a time in a writer log, and nothing else goes while it is
        /// (an event between its parts would end it for every reader); a part with no message
        /// open, or on a producer whose streams are not chunked (or whose hook is on), would be read as
        /// something it is not. Each is refused, and the next `flush` says so.
        #[tokio::test]
        async fn a_part_out_of_place_is_refused_and_nothing_of_it_is_sent() {
            let client = Client::connect(&["tcp://127.0.0.1:1"], "tok").unwrap();
            let fresh = |chunked: bool| {
                let mut p = client.producer("s", "w");
                p.set_chunked(chunked);
                p
            };
            type Misuse = (&'static str, fn(&mut Producer));
            let misuse: [Misuse; 7] = [
                ("not chunked", |p| p.set_chunked(false)),
                ("append, none open", |p| p.append(0, b"x")),
                ("commit, none open", |p| p.commit(0, b"x")),
                ("abort, none open", |p| p.abort(0)),
                ("begin twice", |p| p.begin(0, b"x")),
                ("send while open", |p| p.send(0, &[], b"x")),
                ("put while open", |p| p.put(0, b"k", b"x")),
            ];
            for (i, (what, before)) in misuse.into_iter().enumerate() {
                let mut p = fresh(true);
                if i >= 4 {
                    p.begin(0, b"open");
                }
                let held = p.buffered().len();
                before(&mut p);
                if i < 1 {
                    p.begin(0, b"x");
                }
                assert_eq!(p.buffered().len(), held, "{what}: nothing more buffered");
                let e = p.flush().await.expect_err(what).to_string();
                assert!(e.contains("was not sent"), "{what}: {e}");
            }
        }
    }
}
