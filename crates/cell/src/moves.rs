//! What a node answers a mover (`mover`): `Kind::Raft` frames of a client with the cell's own token.
//! A frame's first byte says what the rest is: JSON (`Ask`, `Said`), or batches (`mv::import` to
//! the cell, `mv::chunks` from it).
//!
//! A step is an op of the log, answered once applied. What is read waits for the leader's word
//! (`Core::barrier`), so whichever node answers has every step that the mover knows of: rows read
//! once the fence was answered are the last (rule `after_fence`).
use crate::mv::{self, Mark, Move, Page, Pull, Row, Step, Upto, Why};
use crate::node::{End, Node};
use crate::op::{self, Kind as Op};
use crate::serve::{Ask as Parked, Got, Req, To, Who, names};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_wire::control::Suspension;
use leader0_wire::proto::{Batch, Kind, MAX_BATCH_BYTES};
use serde::{Deserialize, Serialize};

pub const JSON: u8 = 0;
pub const BATCHES: u8 = 1;
/// The most batches a pull answers with, unless one entry has more.
const PULL: usize = if cfg!(test) { 1 << 16 } else { 1 << 20 };
/// The most a page of rows is, unless one stream's is more.
const PAGE: usize = if cfg!(test) { 1 << 10 } else { 1 << 20 };

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ask {
    Step(Move),
    /// What is suspended within these prefixes, and of `also`.
    Held {
        prefixes: Vec<String>,
        also: Vec<String>,
    },
    /// What the cell knows of the tenant.
    Mark {
        tenant: String,
    },
    /// The first streams past the name `after`.
    List {
        prefixes: Vec<String>,
        after: String,
        limit: usize,
    },
    /// How far these are copied here.
    From {
        names: Vec<String>,
    },
    /// Batches of these past that, for a log that takes ops of `most` bytes.
    Pull {
        streams: Vec<(String, Upto)>,
        most: usize,
    },
    /// The rows past the name `after`, as many as go in a page, for such a log.
    Rows {
        prefixes: Vec<String>,
        after: String,
        most: usize,
    },
    /// How far this cell's log says anything of its clients', and how far its archive has it.
    Stored,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Said {
    /// What the cell knows of the tenant now.
    Step(Result<Mark, Why>),
    /// Which cell this is, what it knows, and the largest op that its log takes.
    Mark(u64, Option<Mark>, usize),
    /// Each with its run's token and level; `shorter`: a shorter prefix holds the tenant too.
    Held {
        of: Vec<(String, Suspension)>,
        shorter: bool,
    },
    /// Each stream with how far a whole copy of it is; none: that was the last.
    List(Vec<(String, Upto)>),
    From(Vec<Upto>),
    Rows(Page),
    /// The last entry of clients' or movers', and the last that the archive has; none: the cell has
    /// no archive.
    Stored(u64, Option<u64>),
}

impl Said {
    pub fn frame(&self) -> Got {
        let b = serde_json::to_vec(self).expect("names and numbers");
        Got::Frame(Kind::Raft, vec![vec![JSON].into(), b.into()])
    }
}

impl Node {
    pub fn mover(&mut self, to: To, body: Bytes) -> Result<()> {
        let end = self.conns.get(&to.0).map(|c| &c.end);
        ensure!(matches!(end, Some(End::Client)), "forbidden");
        let first = *body.first().context("an empty frame")?;
        let body = body.slice(1..);
        if first == BATCHES {
            // (whether one reads was looked at as its cell took it: here it would be gigabytes in one go)
            let (.., chunks) = mv::import(&body).context("not batches of a move")?;
            for r in chunks.iter().flat_map(|c| &c.recs) {
                let b = body.slice(r.at..r.at + r.batch.len());
                Batch::parse(b.clone())?;
                ensure!(op::ident(&b) == r.ident, "a batch of another identity");
            }
            return self.log_move(to, Op::Import, body, true);
        }
        ensure!(first == JSON, "not a mover's");
        match serde_json::from_slice(&body)? {
            Ask::Step(m) => {
                // (the cell itself: the table rules on it)
                let whole = m.tenant.is_empty() && m.prefixes == [""];
                if !whole {
                    names("tenant", &m.tenant)?;
                }
                for p in m.prefixes.iter().filter(|_| !whole) {
                    names("prefix", p)?;
                    let own = p.starts_with("__") || "__".starts_with(&**p);
                    ensure!(!own, "a stream of the node's");
                }
                // (it would fill what is for the streams of no tenant, and write nothing once it is here)
                if matches!(m.step, Step::Hold { .. }) && !whole {
                    for p in &m.prefixes {
                        let has = self.core.cfg.shares.covers(p);
                        ensure!(
                            has,
                            "{p} has no share of this cell's log: log_shares gives it one"
                        );
                    }
                }
                // (a full log can still let a tenant go, and say that its copy is not open)
                let grows = matches!(m.step, Step::Rows(_));
                self.log_move(to, Op::Move, serde_json::to_vec(&m)?.into(), grows)?;
            }
            r => self.park(None, Parked::Mover(r), to),
        }
        Ok(())
    }

    fn log_move(&mut self, to: To, kind: Op, body: Bytes, grows: bool) -> Result<()> {
        if grows {
            self.shut()?;
        }
        let most = self.core.most().min(MAX_BATCH_BYTES + 1024);
        ensure!(body.len() <= most, "larger than an entry of the log");
        self.inflight += body.len();
        let req = Req::Move(to, body.len());
        self.core.submit(kind, vec![], body, req, self.mono);
        Ok(())
    }

    /// A read of a mover's, once this node has all that was committed when it was asked.
    pub fn mover_read(&mut self, to: To, r: Ask) {
        let t = &self.core.table;
        // ponytail: a scan of every stream a page, as `Control::Streams`; a sorted set of names if
        // tenants of many streams are moved often
        let past = |prefixes: &[String], after: &str| {
            let all = t.streams.iter().map(|s| &*s.name);
            let read = t.positions(None).map(|(k, _)| &*k.1);
            let mut names: Vec<&str> = all
                .chain(read)
                .filter(|n| *n > after && mv::under(prefixes, n))
                .collect();
            names.sort_unstable();
            names.dedup();
            names
        };
        let said = match r {
            Ask::Step(_) => return, // (`mover` has it logged)
            Ask::Mark { tenant } => {
                let mut formed = self.core.say().formed;
                formed.sort_unstable();
                let b: Vec<u8> = formed.iter().flat_map(|n| n.to_le_bytes()).collect();
                let cell = xxhash_rust::xxh3::xxh3_64(&b);
                Said::Mark(cell, t.marks.all().get(&tenant).cloned(), self.core.most())
            }
            Ask::Held { prefixes, also } => {
                let on = t.edition.suspended();
                let names: std::collections::BTreeSet<&String> = (on.iter().chain(&also))
                    .filter(|p| mv::under(&prefixes, p))
                    .collect();
                let of = (names.into_iter())
                    .filter_map(|p| Some((p.clone(), t.edition.suspension(p)?)))
                    .collect();
                let shorter = |p: &String| {
                    (prefixes.iter()).any(|t| p.len() < t.len() && t.starts_with(&**p))
                };
                let shorter = on.iter().any(shorter);
                Said::Held { of, shorter }
            }
            Ask::List {
                prefixes,
                after,
                limit,
            } => {
                let names = past(&prefixes, &after).into_iter().take(limit);
                let newest = |n: &str| (n.to_string(), t.get(n).map_or((0, 0), mv::newest));
                Said::List(names.map(newest).collect())
            }
            Ask::Stored => {
                // (a node that has none says nothing of its cell: what was stored does)
                let has = self.archive.is_some() || t.left.stored > 0;
                let stored = has.then_some(t.left.stored);
                Said::Stored(t.left.written, stored)
            }
            Ask::From { names } => {
                let from = |n: &String| t.get(n).map_or((0, 0), |s| s.from);
                Said::From(names.iter().map(from).collect())
            }
            Ask::Pull { streams, most } => {
                // (a view of each)
                let mut names: Vec<&str> = streams.iter().map(|s| &*s.0).collect();
                names.sort_unstable();
                if names.windows(2).any(|w| w[0] == w[1]) {
                    return self.error(to, "a stream named twice in one pull");
                }
                let of = |(s, from): &(String, Upto)| Pull::of(t, s, *from);
                let all: Vec<Pull> = streams.iter().filter_map(of).collect();
                // (an import of it is one op of the target's, with a head besides, or one entry's of half
                // an op at the most)
                let most = PULL.min(most / 4);
                let run = move |segs: &_, store: &_| {
                    let b = mv::pull(&all, segs, store, most)?;
                    Ok(Got::Frame(Kind::Raft, vec![vec![BATCHES].into(), b.into()]))
                };
                return self.job(Who::Client(to, vec![]), PULL, Box::new(run));
            }
            Ask::Rows {
                prefixes,
                after,
                most,
            } => {
                let mut read = std::collections::BTreeMap::<&str, Vec<_>>::new();
                for (k, x) in t
                    .positions(None)
                    .filter(|x| *x.0.1 > *after && mv::under(&prefixes, &x.0.1))
                {
                    let of = read.entry(&k.1).or_default();
                    of.push((k.clone(), (x.0.clone(), t.counted(x.1, x.2))));
                }
                let (mut p, mut bytes, mut last) = (Page::of(t), 0, None);
                // (a page is one op of the target's)
                let most = PAGE.min(most / 4);
                for n in past(&prefixes, &after) {
                    let of = (
                        t.get(n).and_then(|s| Row::of(t, s)),
                        read.remove(n).unwrap_or_default(),
                    );
                    let more = serde_json::to_vec(&of).map_or(0, |b| b.len());
                    if bytes > 0 && bytes + more > most {
                        p.upto = last;
                        break;
                    }
                    (bytes, last) = (bytes + more, Some(n.to_string()));
                    p.rows.extend(of.0);
                    p.positions.extend(of.1);
                }
                p.after = after;
                Said::Rows(p)
            }
        };
        self.reply(to, said.frame());
    }

    /// Whoever has a feed of a stream that is not read here any more is cut off: it comes again,
    /// by then to the cell that has it, and says where it was. So is one whose tenant came here
    /// since, to a node that was behind: what was moved is not shown as it is applied, and what
    /// is written after it would be shown past a hole.
    pub fn cut_off(&mut self) {
        let marks = &self.core.table.marks;
        if self.marks == marks.changes {
            return;
        }
        self.marks = marks.changes;
        self.end_feeds();
        let marks = &self.core.table.marks;
        let stay = |row: u32| marks.stay(&self.core.table.streams[row as usize].name);
        let feeds = (self.feeds.values()).filter(|f| stay(f.row) != Some(f.stay));
        let of: std::collections::BTreeSet<usize> = feeds.map(|f| f.to.0).collect();
        for t in of {
            self.close(t, "a stream it reads is in another cell");
        }
    }
}
