//! Ops and names for the targets, whose numbers are near the ends of what they may be.
use arbitrary::Arbitrary;
use bytes::Bytes;
use leader0_cell::edition::Floor;
use leader0_cell::mv::{self, Move, Page, Row, RowLog, Step};
use leader0_cell::op::Kind;
use leader0_cell::table::{Keep, Limits, Own};
use leader0_wire::keys::digest;
use leader0_wire::control::{Class, Command, Level};
use leader0_wire::proto::{Batch, LogId, OWNER};

/// Numbers near none, near the last, and any.
#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum Num {
    Low(u8),
    High(u8),
    Any(u64),
}

impl Num {
    pub fn n(self) -> u64 {
        match self {
            Num::Low(n) => n as u64 % 8,
            Num::High(n) => u64::MAX - n as u64 % 8,
            Num::Any(n) => n,
        }
    }
}

#[derive(Debug, Arbitrary)]
pub struct Log {
    writer: u8,
    epoch: Num,
    start: Num,
    next: Num,
    last: (Num, Num),
    held: Vec<(Num, u32, Num, Num)>,
}

#[derive(Debug, Arbitrary)]
pub struct Stream {
    name: u8,
    floor: Num,
    newest: (Num, Num),
    aged: (Num, Num),
    forgot: bool,
    whole: bool,
    tier: bool,
    logs: Vec<Log>,
    own: Option<(Num, Vec<(Num, Num)>, Num, Option<Num>)>,
}

#[derive(Debug, Arbitrary)]
pub enum Do {
    Hold(Num, Num),
    Rows(
        Option<u8>,
        Option<u8>,
        Vec<Stream>,
        Vec<(u8, Num, Num, Num)>,
    ),
    Open,
    Fence,
    Close,
    Lift(bool),
    Retire,
}

#[derive(Debug, Arbitrary)]
pub enum One {
    Append(u8, u8, Num, Num, u8),
    /// An append that opens its stream kept whole (`op::Op::whole`).
    Whole(u8, u8, Num, Num, u8),
    Own(u8, Num, Num, Num, bool, u8),
    Delete(u8, Num),
    Claim(u8, Num),
    Commit(u8, u8, Num, Vec<(u8, Num, Num)>),
    Drop(Num, u32, Vec<(u8, Option<(Num, Num)>)>, Option<Num>),
    Stored(Num, Num),
    Again(Num),
    Move(u8, Num, Do),
    Import(u8, Num, u8, ([Num; 4], bool, bool), Vec<(bool, u8, Num, Num, u8)>),
    Say(Say),
    Cut,
}

/// A command of tenant `a` or `b`, or of none.
#[derive(Debug, Arbitrary)]
pub enum Say {
    Make(u8),
    End(u8),
    Issue(u8, u8, u8, bool, bool, Option<Num>),
    Revoke(u8, u8),
    Class(u8, Option<Num>, Option<Num>, Option<Num>, bool, bool),
    Archive(u8, bool),
    Suspend(Vec<u8>, Option<bool>, Num, bool),
    Drained(u8, Num),
    Deleted(u8),
    Logged(Num, Box<Say>),
    Restore(Vec<Say>),
}

pub fn say(s: Say) -> Command {
    let of = |t: u8| ["a", "b", "_"][t as usize % 3].to_string();
    match s {
        Say::Make(t) => Command::CreateTenant { id: of(t) },
        Say::End(t) => Command::DeleteTenant { id: of(t) },
        Say::Issue(t, k, d, read, write, ends) => Command::IssueKey {
            tenant: of(t),
            key: format!("k{}", k % 3),
            digest: digest(&[b'0' + d % 2]),
            read,
            write,
            expires_ms: ends.map(Num::n),
        },
        Say::Revoke(t, k) => Command::RevokeKey {
            tenant: of(t),
            key: format!("k{}", k % 3),
        },
        Say::Class(t, retention, rate, groups, extents, tier) => Command::SetClass {
            tenant: of(t),
            class: Class {
                retention_ms: retention.map(Num::n),
                append_bytes_per_s: rate.map(Num::n),
                position_groups_max: groups.map(Num::n),
                extents,
                tier,
                ..Class::default()
            },
        },
        Say::Archive(t, far) => Command::SetArchive {
            tenant: of(t),
            archive: far.then(|| "far".into()),
        },
        Say::Suspend(p, level, token, take) => Command::Suspend {
            prefixes: p.into_iter().map(name).collect(),
            level: level.map(|r| if r { Level::Reads } else { Level::Writes }),
            token: token.n(),
            take,
        },
        Say::Drained(t, seq) => Command::Drained {
            tenant: of(t),
            seq: seq.n(),
        },
        Say::Deleted(s) => Command::StreamDeleted { stream: name(s) },
        Say::Logged(at, c) => Command::Logged {
            at_ms: at.n(),
            command: Box::new(say(*c)),
        },
        Say::Restore(all) => Command::Restore {
            commands: all.into_iter().map(say).collect(),
        },
    }
}

/// Of two tenants' prefixes, `a/` and `b/`, or of none: a stream of theirs, or their audit stream.
pub fn name(n: u8) -> String {
    let of = ["a/", "b/", ""][n as usize % 3];
    match n / 3 % 4 {
        3 => format!("{of}_audit"),
        n => format!("{of}s{n}"),
    }
}

pub fn batch(stream: u8, writer: &str, epoch: Num, first: Num, events: u8) -> Option<Bytes> {
    let (stream, writer) = (name(stream), writer.into());
    let log = LogId {
        stream,
        writer,
        epoch: epoch.n(),
    };
    let events = vec![(1, &b"x"[..]); events as usize % 3 + 1];
    Batch::encode(&log, first.n(), &events).ok()
}

pub fn step(d: Do) -> Step {
    match d {
        Do::Hold(cell, born) => Step::Hold {
            src: (cell.n(), born.n()),
        },
        Do::Rows(after, upto, rows, positions) => {
            let row = |s: Stream| Row {
                name: name(s.name),
                floor: s.floor.n(),
                newest: (s.newest.0.n(), s.newest.1.n()),
                aged: Floor {
                    ms: s.aged.0.n(),
                    sure: s.aged.1.n(),
                },
                forgot: s.forgot,
                whole: s.whole,
                tier: s.tier,
                logs: (s.logs.into_iter())
                    .map(|l| RowLog {
                        writer: if l.writer % 4 == 0 {
                            OWNER.into()
                        } else {
                            format!("w{}", l.writer % 4)
                        },
                        epoch: l.epoch.n(),
                        start: l.start.n(),
                        next: l.next.n(),
                        last: (l.last.0.n(), l.last.1.n()),
                        held: l
                            .held
                            .iter()
                            .map(|h| (h.0.n(), h.1, h.2.n(), h.3.n()))
                            .collect(),
                    })
                    .collect(),
                own: s.own.map(|(epoch, runs, len, ckpt)| Own {
                    epoch: epoch.n(),
                    runs: runs.iter().map(|r| (r.0.n(), r.1.n())).collect(),
                    len: len.n(),
                    ckpt: ckpt.map(Num::n),
                }),
            };
            let at = |(s, g, n, ms): (u8, Num, Num, Num)| {
                (
                    ("g".into(), name(s)),
                    ((g.n(), vec![("w1".to_string(), 1, n.n())].into()), ms.n()),
                )
            };
            Step::Rows(Page {
                after: after.map(name).unwrap_or_default(),
                upto: upto.map(name),
                rows: rows.into_iter().map(row).collect(),
                positions: positions.into_iter().map(at).collect(),
                ..Page::default()
            })
        }
        Do::Open => Step::Open,
        Do::Fence => Step::Fence,
        Do::Close => Step::Close,
        Do::Lift(sure) => Step::Lift { sure },
        Do::Retire => Step::Retire,
    }
}

/// Whether `one` says that its stream is kept whole.
pub fn is_whole(one: &One) -> bool {
    matches!(one, One::Whole(..))
}

pub fn body(one: One) -> Option<(Kind, Vec<u8>)> {
    let head = |n: Num, s: u8| [&n.n().to_le_bytes()[..], name(s).as_bytes()].concat();
    Some(match one {
        One::Append(s, w, e, first, n) => (
            Kind::Append,
            batch(s, &format!("w{}", w % 3), e, first, n)?.to_vec(),
        ),
        One::Whole(s, w, e, first, n) => (
            Kind::Append,
            batch(s, &format!("w{}", w % 3), e, first, n)?.to_vec(),
        ),
        One::Own(s, e, expect, first, ckpt, n) => {
            let b = batch(s, OWNER, e, first, n)?;
            (
                Kind::Own,
                [&expect.n().to_le_bytes()[..], &[ckpt as u8], &b].concat(),
            )
        }
        One::Delete(s, by) => (Kind::Delete, head(by, s)),
        One::Claim(s, e) => (Kind::Claim, head(e, s)),
        One::Commit(g, s, generation, c) => {
            let c: Vec<_> = c
                .iter()
                .map(|c| (format!("w{}", c.0 % 3), c.1.n(), c.2.n()))
                .collect();
            let of = (format!("g{}", g % 2), name(s), generation.n(), c);
            (Kind::Commit, serde_json::to_vec(&of).ok()?)
        }
        One::Drop(to, halved, most, stored) => {
            let class = |s: u8| if s % 5 == 0 { "*".into() } else { name(s) };
            let keep = |(most, from_ms): (Num, Num)| Keep {
                most: most.n(),
                from_ms: from_ms.n(),
            };
            let most = (most.into_iter())
                .map(|m| (class(m.0), m.1.map(keep)))
                .collect();
            (
                Kind::Drop,
                serde_json::to_vec(&(
                    to.n(),
                    Limits {
                        halved,
                        most,
                        taken: stored.map(Num::n),
                        logs: None,
                    },
                ))
                .ok()?,
            )
        }
        One::Stored(first, last) => (
            Kind::Stored,
            [first, last].map(|n| n.n().to_le_bytes()).concat(),
        ),
        One::Again(epoch) => (Kind::Again, epoch.n().to_le_bytes().into()),
        One::Move(t, token, d) => {
            let of = ["a", "b"][t as usize % 2];
            let m = Move {
                tenant: of.into(),
                prefixes: vec![format!("{of}/")],
                token: token.n(),
                step: step(d),
            };
            (Kind::Move, serde_json::to_vec(&m).ok()?)
        }
        One::Import(t, token, s, (at, anew, whole), recs) => {
            let mut b = mv::import_head(token.n(), ["a", "b"][t as usize % 2]);
            let recs: Vec<_> = (recs.iter())
                .filter_map(|r| Some((r.0, batch(s, &format!("w{}", r.1 % 3), r.2, r.3, r.4)?)))
                .collect();
            let recs = recs.iter().map(|(held, b)| (*held, 1, 1, &b[..]));
            let at = at.map(Num::n);
            mv::put_chunk_as(
                &mut b,
                (&name(s), (at[0], at[1]), (at[2], at[3]), anew),
                whole,
                recs,
            );
            (Kind::Import, b)
        }
        One::Say(s) => {
            let b = serde_json::to_vec(&say(s)).ok()?;
            // (one in one in one, past what the parser takes: no node logs it)
            serde_json::from_slice::<Command>(&b).ok()?;
            (Kind::Command, b)
        }
        One::Cut => return None,
    })
}
