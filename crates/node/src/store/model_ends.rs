use super::model_release::{batch, log_it, open};
use super::*;
use proptest::prelude::*;

const S: &str = "s";
const LOGS: usize = 3;
/// The events of a log, two a batch.
const EVENTS: u64 = 12;

#[derive(Clone, Debug)]
enum Op {
    /// a batch of a log, at any sequence it has not had, comes to the node's log
    Write(usize, prop::sample::Index),
    /// a log is read as far as here: further, or less far (a batch contested), or to the
    /// middle of a batch
    End(usize, u64),
    /// what a log lacks below this batch is gone for good
    Gone(usize, u64),
    Absorb,
    /// the stream leaves RAM
    Doze,
    /// the live feed wakes, and a cursor reader reads on, until each is told there is no more
    Read,
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            8 => (0..LOGS, any::<prop::sample::Index>()).prop_map(|(l, i)| Op::Write(l, i)),
            3 => (0..LOGS, 0..=EVENTS).prop_map(|(l, n)| Op::End(l, n)),
            1 => (0..LOGS, 1..EVENTS / 2).prop_map(|(l, q)| Op::Gone(l, 2 * q)),
            1 => Just(Op::Absorb),
            1 => Just(Op::Doze),
            2 => Just(Op::Read),
        ],
        1..60,
    )
}

/// The batch of log `l` that begins at `seq`.
fn pair(l: usize, seq: u64) -> Batch {
    let log = batch(S, l as u64 + 1, 0).id.log;
    Batch::parse(Batch::encode(&log, seq, &[(seq, b"x"), (seq + 1, b"y")]).unwrap()).unwrap()
}

/// What the node has of a log: the batches held and those gone (by first sequence), its end.
#[derive(Default)]
struct Has {
    held: BTreeSet<u64>,
    gone: BTreeSet<u64>,
    end: u64,
}

impl Has {
    /// The batches a reader at `at` is due: each held one that follows on, below the end,
    /// past what is gone.
    fn due(&self, mut at: u64) -> Vec<u64> {
        let mut due = vec![];
        loop {
            match self.held.contains(&at) {
                true if at + 2 <= self.end => due.push(at),
                false if self.gone.contains(&at) => {}
                _ => return due,
            }
            at += 2;
        }
    }
}

/// A reader: its cursor, and where it is in each log.
#[derive(Default)]
struct Reader {
    cursor: Cursor,
    at: [u64; LOGS],
}

impl Reader {
    /// Reads until told there is no more, and checks what came against what was due.
    fn read(
        &mut self,
        has: &[Has; LOGS],
        mut next: impl FnMut(&Cursor) -> (Vec<bytes::Bytes>, Moved),
    ) -> Result<(), TestCaseError> {
        let mut got: [Vec<u64>; LOGS] = Default::default();
        loop {
            let (read, moved) = next(&self.cursor);
            if read.is_empty() {
                break;
            }
            self.cursor.extend(moved);
            for b in read {
                let id = Batch::parse(b).unwrap().id;
                got[id.log.epoch as usize - 1].push(id.first_seq);
            }
        }
        for (l, got) in got.into_iter().enumerate() {
            prop_assert_eq!(&got, &has[l].due(self.at[l]), "log {}", l + 1);
            self.at[l] = got.last().map_or(self.at[l], |q| q + 2);
        }
        Ok(())
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Why: a log is read as far as its end (`LocalNode::owner_ends`), and a node's batches
    /// come in any order, those past an end too. A reader told "no more" takes what it was
    /// given for all of it: every batch below its log's end that follows on from the ones
    /// before it, in order, and none past the end. So do a cursor's reads and a live feed's
    /// wakes (`news`), of one batch at a time or of many.
    #[test]
    fn a_reader_told_no_more_has_all_below_each_logs_end(
        ops in ops(),
        many in any::<bool>(),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, s) = open(&dir, true);
        let max = if many { 1 << 20 } else { 1 };
        let mut has: [Has; LOGS] = Default::default();
        let (mut reader, mut feed, mut news) =
            (Reader::default(), Reader::default(), News::default());
        for op in ops.into_iter().chain([Op::Read]) {
            match op {
                Op::Write(l, i) => {
                    let free: Vec<u64> = (0..EVENTS)
                        .step_by(2)
                        .filter(|q| !has[l].held.contains(q))
                        .collect();
                    if !free.is_empty() {
                        let seq = free[i.index(free.len())];
                        let b = pair(l, seq);
                        // (a batch the log forgot is not taken again)
                        if matches!(s.reserve(&b), Reserve::New) {
                            log_it(&mut log, &s, &b);
                            has[l].held.insert(seq);
                        } else {
                            prop_assert!(has[l].gone.contains(&seq));
                        }
                    }
                }
                Op::End(l, n) => has[l].end = n,
                Op::Gone(l, seq) => {
                    s.gone_below(&pair(l, 0).id.log, seq);
                    has[l].gone.extend((0..seq).step_by(2));
                }
                Op::Absorb => s.absorb(),
                Op::Doze => {
                    s.absorb();
                    s.checkpoint().unwrap();
                    s.evict(Dormancy { idle_ms: 0, budget: 0 }, 0);
                }
                Op::Read => {
                    let end = |l: &LogId| has[l.epoch as usize - 1].end;
                    reader.read(&has, |c| s.read_logs(S, c, max, None, &end).unwrap())?;
                    feed.read(&has, |c| {
                        let logs = s.news(S, c, &mut news);
                        s.read_logs(S, c, max, Some(&logs), &end).unwrap()
                    })?;
                }
            }
        }
    }
}

/// Why: what is below a log's end is read in the log's order, whatever order it was logged in.
/// A batch past the end is passed over, not the end of the log's read.
#[test]
fn a_read_goes_on_past_a_batch_beyond_its_logs_end() {
    let dir = tempfile::tempdir().unwrap();
    let (mut log, s) = open(&dir, false);
    for (epoch, seq) in [(1, 0), (2, 0), (2, 2), (2, 1)] {
        let b = batch(S, epoch, seq);
        assert!(matches!(s.reserve(&b), Reserve::New));
        log_it(&mut log, &s, &b);
    }
    let end = |l: &LogId| if l.epoch == 1 { 0 } else { 2 };
    let (got, moved) = s.read_logs(S, &Cursor::new(), 1 << 20, None, &end).unwrap();
    assert_eq!(got, [batch(S, 2, 0).bytes, batch(S, 2, 1).bytes]);
    assert_eq!(moved, [(batch(S, 2, 0).id.log, 2)]);
}
