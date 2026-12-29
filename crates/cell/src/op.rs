//! A group: what one round of the leader's loop puts in the log as one Raft entry. Its bytes are
//! made once and are the log's record, the peers' frame and the segment being filled.
//!
//! `u64 accept_ms | op*`, an op `u8 kind | u32 origin | u64 tag | u32 len | body`: `origin` and
//! `tag` name the request to the node that took it, which answers it as it applies it.
use bytes::Bytes;

pub const GROUP_HEAD: usize = 8;
pub const OP_HEAD: usize = 17;
/// The largest body: a batch (8 MiB) and an owner's head before it.
/// (a move's names a tenant and a stream)
pub const MAX_BODY: usize = leader0_wire::proto::MAX_BATCH_BYTES + 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// A client's batch.
    Append = 1,
    /// `u64 owner epoch (MAX: anyone's) | stream`.
    Delete = 2,
    /// A reader group's position, in JSON.
    Commit = 3,
    /// `u64 epoch | stream`.
    Claim = 4,
    /// `u64 expect (MAX: any) | u8 checkpoint | batch`: the batch of a stream's owner.
    Own = 5,
    /// Retention drops every entry below one, but for what streams keep (`table::Limits`), in JSON.
    /// (6 was one of a build before, with limits in bytes alone; 7 and 8 were a
    /// move's, by entries.)
    Drop = 9,
    /// A step of a tenant's move between cells (`mv::Move`), in JSON.
    Move = 10,
    /// Batches of a tenant that is moved here (`mv::import`).
    Import = 11,
    /// A command of the edition's (`edition::State`), whose bytes only it reads.
    Command = 12,
    /// `u64 first | u64 last`: an archive has all of those entries (`archive`).
    Stored = 13,
    /// `u64 epoch`: the cell was made again from one disk (`core::form_alone`), which may lack what
    /// writers of up to that epoch were told is stored.
    Again = 14,
    /// `u32 len | command | delete`: a delete that has a record, `len` bytes of `Command`, and is not done if
    /// that is refused. One op, so that nothing comes between them (`CellInTurn` in
    /// crates/models/src/cell_cut.rs).
    Recorded = 16,
    /// `u64 share | u8 kind`: in the place of an op of that kind that would have its tenant over its share
    /// (`share::Tail`), whose number (`Shares::number`) it says.
    Full = 17,
    /// `u8 kind | u64 ident | head`: in the place of an `Append` or `Own` whose identity the leader's log has
    /// past what is applied (`twice::Twice`): its ident, and its body up to the end of its batch's head
    /// (`Head::size`). It stores nothing, and is told what a copy would be, or that it is not known
    /// (`Table::same`; `CellTwice` in crates/models/src/cell_twice.rs).
    Same = 18,
}

impl Kind {
    pub(crate) fn of(b: u8) -> Option<Kind> {
        use Kind::*;
        [
            Append, Delete, Commit, Claim, Own, Drop, Move, Import, Command, Stored, Again,
            Recorded, Full, Same,
        ]
        .into_iter()
        .find(|&k| k as u8 == b)
    }
}

/// An op, and where its body is in its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Op {
    pub kind: Kind,
    pub origin: u32,
    pub tag: u64,
    pub at: usize,
    pub len: usize,
}

impl Op {
    /// The cell wrote it itself (`Core::note`), for no node's client: those have tags from 1 on.
    pub fn is_cell_s(&self) -> bool {
        (self.origin, self.tag) == (0, 0)
    }
}

pub fn put(out: &mut Vec<u8>, kind: Kind, origin: u32, tag: u64, body: &[&[u8]]) {
    let len: usize = body.iter().map(|b| b.len()).sum();
    debug_assert!(len <= MAX_BODY);
    out.push(kind as u8);
    out.extend(origin.to_le_bytes());
    out.extend(tag.to_le_bytes());
    out.extend((len as u32).to_le_bytes());
    body.iter().for_each(|b| out.extend_from_slice(b));
}

pub fn u32_at(b: &[u8], at: usize) -> Option<u32> {
    let b = b.get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

pub fn u64_at(b: &[u8], at: usize) -> Option<u64> {
    let b = b.get(at..at.checked_add(8)?)?;
    Some(u64::from_le_bytes([
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
    ]))
}

/// The op at `at`, or None if the bytes are not one.
pub fn op_at(b: &[u8], at: usize) -> Option<Op> {
    let kind = Kind::of(*b.get(at)?)?;
    let (origin, tag) = (u32_at(b, at + 1)?, u64_at(b, at + 5)?);
    let len = u32_at(b, at + 13)? as usize;
    let at = at + OP_HEAD;
    (len <= MAX_BODY && at.checked_add(len)? <= b.len()).then_some(Op {
        kind,
        origin,
        tag,
        at,
        len,
    })
}

/// Of a `Recorded` op of `b`, its record and its delete.
pub fn recorded(b: &[u8], o: &Op) -> Option<(std::ops::Range<usize>, Op)> {
    let len = u32_at(b, o.at)? as usize;
    let (from, end) = (o.at + 4, o.at + o.len);
    let at = from.checked_add(len).filter(|&at| at <= end)?;
    let delete = Op {
        kind: Kind::Delete,
        at,
        len: end - at,
        ..*o
    };
    Some((from..at, delete))
}

/// Of a `Same` op's body: the kind of what it stands for, the ident of that batch, and that body
/// up to the end of its batch's head.
pub fn same(body: &[u8]) -> Option<(Kind, u64, &[u8])> {
    let kind = Kind::of(*body.first()?).filter(|k| matches!(k, Kind::Append | Kind::Own))?;
    Some((kind, u64_at(body, 1)?, &body[9..]))
}

/// Every op of `b` from `at` on, or None if any byte of it is not one's.
pub fn ops(b: &[u8], mut at: usize) -> Option<Vec<Op>> {
    let mut out = vec![];
    while at < b.len() {
        let op = op_at(b, at)?;
        at = op.at + op.len;
        out.push(op);
    }
    Some(out)
}

/// What the table goes by of a batch, read off its head: the batch was parsed whole, its
/// checksum too, by the node that took it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head<'a> {
    pub stream: &'a str,
    pub writer: &'a str,
    pub epoch: u64,
    pub first: u64,
    pub count: u32,
}

impl<'a> Head<'a> {
    pub fn of(b: &'a [u8]) -> Option<Head<'a>> {
        fn name(b: &[u8], at: usize) -> Option<(&str, usize)> {
            let n = b.get(at..at + 2)?;
            let end = at + 2 + u16::from_le_bytes([n[0], n[1]]) as usize;
            Some((std::str::from_utf8(b.get(at + 2..end)?).ok()?, end))
        }
        let (stream, at) = name(b, 4)?;
        let (writer, at) = name(b, at)?;
        let (epoch, first) = (u64_at(b, at)?, u64_at(b, at + 8)?);
        let count = u32_at(b, at + 16)?;
        first.checked_add(count as u64)?;
        (count > 0).then_some(Head {
            stream,
            writer,
            epoch,
            first,
            count,
        })
    }

    pub fn end(&self) -> u64 {
        self.first + self.count as u64
    }

    /// How many bytes of its batch it was read from.
    pub fn size(&self) -> usize {
        4 + 2 + self.stream.len() + 2 + self.writer.len() + 20
    }
}

/// A batch's identity (`Batch::ident`). One that names another's (`dedup::Keys::without`; a client's
/// names none but its own, `names_another` is refused where it is taken) is read whole first, for
/// what is damaged is to have another one.
pub fn ident(batch: &Bytes) -> u64 {
    let own = || leader0_wire::proto::batch_ident(batch);
    match named(batch) {
        // (the same without this, but slower)
        Some(0) => own(),
        _ => leader0_wire::proto::Batch::parse(batch.clone()).map_or_else(|_| own(), |b| b.ident()),
    }
}

/// The identity that a batch says it has (0: its own).
fn named(batch: &[u8]) -> Option<u64> {
    let h = Head::of(batch)?;
    u64_at(batch, 4 + 2 + h.stream.len() + 2 + h.writer.len() + 20)
}

#[cfg(test)]
mod props {
    use super::*;
    use leader0_wire::proto::{Batch, LogId, MAX_BATCH_BYTES};
    use proptest::prelude::*;

    const KINDS: [Kind; 14] = [
        Kind::Append,
        Kind::Delete,
        Kind::Commit,
        Kind::Claim,
        Kind::Own,
        Kind::Drop,
        Kind::Move,
        Kind::Import,
        Kind::Command,
        Kind::Stored,
        Kind::Again,
        Kind::Recorded,
        Kind::Full,
        Kind::Same,
    ];

    /// Why: a length is off a disk or a peer, and one larger than any op's is damage, with the bytes
    /// there or not.
    #[test]
    fn an_op_larger_than_any_is_refused() {
        let mut b = vec![];
        put(
            &mut b,
            Kind::Import,
            1,
            1,
            &[&vec![0; MAX_BATCH_BYTES + 1024]],
        );
        assert!(op_at(&b, 0).is_some());
        let len = b[13..17].iter_mut();
        len.zip((MAX_BATCH_BYTES as u32 + 1025).to_le_bytes())
            .for_each(|(b, l)| *b = l);
        b.push(0);
        assert_eq!(op_at(&b, 0), None);
    }

    proptest! {
        /// Why: every node decides from these bytes, so all must read the same ops of them, and
        /// a group cut short must be refused whole and not half applied.
        #[test]
        fn a_group_reads_back_and_a_cut_one_is_refused(
            want in prop::collection::vec((0..KINDS.len(), any::<u32>(), any::<u64>(), prop::collection::vec(any::<u8>(), 0..40)), 1..8),
            cut in 1usize..16,
        ) {
            let mut b = 7u64.to_le_bytes().to_vec();
            for (k, o, t, body) in &want {
                let half = body.len() / 2;
                put(&mut b, KINDS[*k], *o, *t, &[&body[..half], &body[half..]]);
            }
            let got = ops(&b, GROUP_HEAD).unwrap();
            prop_assert_eq!(got.len(), want.len());
            for (g, (k, o, t, body)) in got.iter().zip(&want) {
                prop_assert_eq!((g.kind, g.origin, g.tag), (KINDS[*k], *o, *t));
                prop_assert_eq!(&b[g.at..g.at + g.len], &body[..]);
            }
            let last = got.last().unwrap();
            let cut = cut.min(OP_HEAD + last.len);
            if cut < OP_HEAD + last.len {
                prop_assert_eq!(ops(&b[..b.len() - cut], GROUP_HEAD), None);
            }
        }

        /// Why: a delete that is read as another op, or from the record's bytes on, is of no stream or of
        /// another.
        #[test]
        fn a_delete_reads_back_behind_its_record(
            record in prop::collection::vec(any::<u8>(), 0..40), delete in prop::collection::vec(any::<u8>(), 0..40),
            origin: u32, tag: u64,
        ) {
            let mut b = vec![7; 3];
            put(&mut b, Kind::Recorded, origin, tag, &[&(record.len() as u32).to_le_bytes(), &record, &delete]);
            let (r, d) = recorded(&b, &op_at(&b, 3).unwrap()).unwrap();
            prop_assert_eq!(&b[r], &record[..]);
            prop_assert_eq!(&b[d.at..d.at + d.len], &delete[..]);
            prop_assert_eq!((d.kind, d.origin, d.tag), (Kind::Delete, origin, tag));
        }

        #[test]
        fn any_bytes_are_ops_or_refused(b in prop::collection::vec(any::<u8>(), 0..80)) {
            for o in ops(&b, 0).unwrap_or_default() {
                prop_assert!(o.at + o.len <= b.len());
            }
            // (nor is a delete with its record more than its op)
            for at in 0..=b.len() {
                let o = Op { kind: Kind::Recorded, origin: 1, tag: 2, at, len: b.len() - at };
                if let Some((r, d)) = recorded(&b, &o) {
                    prop_assert!(r.start == at + 4 && r.end == d.at && d.at + d.len == b.len());
                }
            }
            let _ = Head::of(&b);
            if let Some((kind, _, head)) = same(&b) {
                prop_assert!(matches!(kind, Kind::Append | Kind::Own) && head.len() + 9 == b.len());
            }
        }

        /// Why: the table goes by `Head`, the clients by `Batch::parse`: they must say the same.
        #[test]
        fn a_head_is_what_parse_says(
            stream in "[a-z/]{1,20}", writer in "[a-z]{1,9}", epoch: u64, first in 0u64..1 << 60,
            events in prop::collection::vec((any::<u64>(), "[a-z]{0,9}"), 1..5), z: bool,
        ) {
            let log = LogId { stream, writer, epoch };
            let evs: Vec<(u64, &[u8])> = events.iter().map(|(t, p)| (*t, p.as_bytes())).collect();
            let b = match z {
                true => Batch::encode_compressed(&log, first, &evs.iter().map(|&(t, p)| (t, &[][..], p)).collect::<Vec<_>>()).unwrap(),
                false => Batch::encode(&log, first, &evs).unwrap(),
            };
            let (h, p) = (Head::of(&b).unwrap(), Batch::parse(b.clone()).unwrap());
            prop_assert_eq!((h.stream, h.writer), (&*p.id.log.stream, &*p.id.log.writer));
            prop_assert_eq!((h.epoch, h.first, h.count, h.end()), (p.id.log.epoch, p.id.first_seq, p.count, p.end_seq()));
            prop_assert_eq!((ident(&b), named(&b)), (p.ident(), Some(0)));
            prop_assert_eq!(Head::of(&b[..h.size()]), Some(h));
            prop_assert_eq!(Head::of(&b[..h.size() - 1]), None);
        }
    }
}

#[cfg(kani)]
mod proofs {
    /// A group's bytes come off the network and the disk: `op_at` never panics, and an op it
    /// reads is within them.
    #[kani::proof]
    fn an_op_is_within_its_bytes() {
        let b: [u8; 24] = kani::any();
        let (n, at): (usize, usize) = (kani::any(), kani::any());
        kani::assume(n <= b.len() && at <= b.len());
        if let Some(o) = super::op_at(&b[..n], at) {
            assert!(o.at + o.len <= n && o.at == at + super::OP_HEAD);
        }
    }

    #[kani::proof]
    // (`Kind::of` looks through fourteen)
    #[kani::unwind(15)]
    fn ops_are_within_their_bytes_and_end_them() {
        // (two ops at most: each is 17 bytes or more)
        let b: [u8; 38] = kani::any();
        let (n, at): (usize, usize) = (kani::any(), kani::any());
        kani::assume(n <= b.len() && at <= n);
        if let Some(v) = super::ops(&b[..n], at) {
            let end = v.iter().fold(at, |e, o| {
                assert!(o.at == e + super::OP_HEAD);
                o.at + o.len
            });
            assert!(end == n);
        }
    }

    /// A batch's head is a client's bytes: reading it never panics, and what it says is a batch
    /// of at least one event whose end is a number. Of names of one byte each: CBMC does not
    /// finish on lengths it does not know.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_head_read_is_of_a_batch_with_an_end() {
        let mut b: [u8; 30] = kani::any();
        (b[4], b[5], b[7], b[8]) = (1, 0, 1, 0);
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(h) = super::Head::of(&b[..n]) {
            assert!(h.count > 0 && h.first.checked_add(h.count as u64).is_some());
            assert!(h.size() <= n);
        }
    }

    /// A `Same` op's body is off the disk or a peer: reading it never panics, and what it reads is
    /// of an append or an owner's batch, within it.
    #[kani::proof]
    #[kani::unwind(15)]
    fn an_alias_reads_within_its_bytes() {
        let b: [u8; 12] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some((kind, _, head)) = super::same(&b[..n]) {
            assert!(matches!(kind, super::Kind::Append | super::Kind::Own));
            assert!(n >= 9 && head.len() == n - 9);
        }
    }
}
