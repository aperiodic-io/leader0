//! The mover: one command at a time (the directory's lock) that takes a tenant from one cell to
//! another, by asking their nodes (`moves::Ask`). It keeps nothing: a run that dies is run again
//! under a higher token, and finds what is done already. The rules are those of `CellMove`
//! (crates/models/src/cell_move.rs).
//!
//! Every ask can be sent twice, so one that is not answered is sent again, to the next node.
use crate::moves::{Ask, BATCHES, JSON, Said};
use crate::mv::{self, Mark, Move, Phase, Src, Step, Why};
use crate::node::now;
use crate::tls::{self, Duplex};
use anyhow::{Context, Result, bail, ensure};
use leader0_wire::control::{Command, Suspension};
use leader0_wire::proto::{Control, ControlResp, Hello, Kind, PEER_PROTOCOL};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

/// The streams looked at at once.
const NAMES: usize = if cfg!(test) { 3 } else { 1000 };
/// A pass of the copy that took no more bytes than this is the last before the fence.
const LITTLE: usize = if cfg!(test) { 1 << 16 } else { 1 << 20 };
/// Nor are there more of them, or any once two after each other copied no less than the one before
/// (one may be a burst's): a tenant that writes as fast as it is copied is fenced too, and waits
/// for the rest.
const PASSES: usize = 20;
/// The largest page of rows that is moved: an entry of the log is 8 MiB at most, or less if the
/// target's segments are small (then three quarters of that), and rows grow until the fence.
const ROWS_MOST: usize = if cfg!(test) { 16 << 10 } else { 6 << 20 };

/// A cell as the mover reaches it.
pub struct Cell {
    /// Each node's address: `tls://host:port`, or in the clear.
    pub nodes: Vec<String>,
    /// What those with TLS are dialled with.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// The cell's own.
    pub token: String,
    /// How long it may not answer before the run ends.
    pub patience: Duration,
    /// How long one node may take.
    pub wait: Duration,
    on: Option<Box<dyn Duplex>>,
    at: usize,
}

impl Cell {
    pub fn new(nodes: Vec<String>, token: String) -> Cell {
        Cell {
            nodes,
            tls: None,
            token,
            patience: Duration::from_secs(30),
            wait: Duration::from_secs(5),
            on: None,
            at: 0,
        }
    }

    fn dial(&self) -> Result<Box<dyn Duplex>> {
        let node = &self.nodes[self.at % self.nodes.len()];
        let tls = node.starts_with("tls://").then(|| {
            let cfg = self.tls.as_ref();
            tls::dials(cfg.context("no `ca` to check the cell by")?, node)
        });
        let tls = tls.transpose()?;
        let host = node.split_once("://").map_or(&node[..], |x| x.1);
        let at = host.to_socket_addrs()?.next().context("no address")?;
        let s = TcpStream::connect_timeout(&at, self.wait)?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(self.wait))?;
        s.set_write_timeout(Some(self.wait))?;
        let mut s = tls::blocking(s, tls);
        let hello = Hello {
            token: self.token.clone(),
            node_id: None,
            incarnation: None,
            protocol: Some(PEER_PROTOCOL),
        };
        sent(&mut s, Kind::Hello, &[&serde_json::to_vec(&hello)?])?;
        Ok(s)
    }

    /// The answer to one frame, from whichever node gives one.
    pub(crate) fn ask(&mut self, body: &[&[u8]]) -> Result<Vec<u8>> {
        self.ask_as(Kind::Raft, body)
    }

    /// A command about a tenant, as an operator's: what the cell refused it for, if it did.
    pub(crate) fn command(&mut self, command: Command) -> Result<Option<String>> {
        match self.control(&Control::Tenant { command })? {
            ControlResp::Tenant { refused } => Ok(refused),
            _ => bail!("not what was asked"),
        }
    }

    pub(crate) fn control(&mut self, c: &Control) -> Result<ControlResp> {
        let c = serde_json::to_vec(c)?;
        Ok(serde_json::from_slice(&self.ask_as(Kind::Control, &[&c])?)?)
    }

    fn ask_as(&mut self, kind: Kind, body: &[&[u8]]) -> Result<Vec<u8>> {
        ensure!(!self.nodes.is_empty(), "a cell of no nodes");
        let until = now() + self.patience;
        loop {
            let on = self.on.take().map_or_else(|| self.dial(), Ok);
            let got = on.and_then(|mut s| Ok((sent(&mut s, kind, body)?, s)));
            let e = match got {
                Ok((b, s)) => {
                    self.on = Some(s);
                    return Ok(b);
                }
                Err(e) => e,
            };
            if now() > until {
                let node = &self.nodes[self.at % self.nodes.len()];
                return Err(e.context(format!("no node of the cell answers, {node} the last")));
            }
            self.at += 1;
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub(crate) fn said(&mut self, a: &Ask) -> Result<Said> {
        let b = self.ask(&[&[JSON], &serde_json::to_vec(a)?])?;
        ensure!(b.first() == Some(&JSON), "not what was asked");
        Ok(serde_json::from_slice(&b[1..])?)
    }
}

/// Sends a frame on a connection with none on its way, and reads the answer.
fn sent(s: &mut dyn Duplex, kind: Kind, body: &[&[u8]]) -> Result<Vec<u8>> {
    let len: usize = body.iter().map(|b| b.len()).sum();
    let mut b = (len as u32 + 9).to_le_bytes().to_vec();
    b.push(kind as u8);
    b.extend(1u64.to_le_bytes());
    body.iter().for_each(|x| b.extend_from_slice(x));
    s.write_all(&b)?;
    s.flush()?;
    let mut h = [0; 13];
    s.read_exact(&mut h)?;
    let n = u32::from_le_bytes([h[0], h[1], h[2], h[3]]) as usize;
    ensure!(
        (9..=leader0_wire::proto::MAX_FRAME_BYTES + 9).contains(&n),
        "a frame of {n} bytes"
    );
    let mut b = vec![0; n - 9];
    s.read_exact(&mut b)?;
    if h[4] == Kind::Error as u8 {
        bail!("{}", String::from_utf8_lossy(&b));
    }
    Ok(b)
}

/// A run: one token, one tenant, the cell it is in and the one it goes to.
pub struct Mover<'a> {
    pub tenant: String,
    pub prefixes: Vec<String>,
    pub token: u64,
    pub src: Cell,
    pub dst: Cell,
    /// Told of each step before it is asked for; a run ends where it says no.
    pub told: &'a mut dyn FnMut(&str) -> Result<()>,
}

/// What a move did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Moved {
    /// The stay in the target that the move began.
    pub born: u64,
    pub bytes: usize,
    /// How long the tenant could write in neither cell: from the fence asked for to the target open.
    pub shut: Duration,
}

impl Mover<'_> {
    /// Whether the outcome of a command is what it should be.
    fn step(&mut self, src: bool, what: &str, step: Step) -> Result<Result<Mark, Why>> {
        (self.told)(what)?;
        let m = Move {
            tenant: self.tenant.clone(),
            prefixes: self.prefixes.clone(),
            token: self.token,
            step,
        };
        let cell = if src { &mut self.src } else { &mut self.dst };
        match cell.said(&Ask::Step(m)).with_context(|| what.to_string())? {
            Said::Step(m) => Ok(m),
            _ => bail!("not what was asked"),
        }
    }

    fn must(&mut self, src: bool, what: &str, step: Step) -> Result<Mark> {
        let m = self.step(src, what, step)?;
        m.map_err(|why| anyhow::anyhow!("{what}: refused: {}", words(why)))
    }

    fn mark(&mut self, src: bool, tenant: &str) -> Result<(u64, Option<Phase>, usize)> {
        (self.told)("mark")?;
        let tenant = tenant.to_string();
        let cell = if src { &mut self.src } else { &mut self.dst };
        match cell.said(&Ask::Mark { tenant })? {
            Said::Mark(cell, m, most) => Ok((cell, m.map(|m| m.phase), most)),
            _ => bail!("not what was asked"),
        }
    }

    /// Which stay of the tenant in the source it is.
    fn stay(&mut self) -> Result<Src> {
        let tenant = self.tenant.clone();
        let (cell, mut phase, _) = self.mark(true, &tenant)?;
        if phase.is_none() {
            // (`Marks::born`)
            phase = self
                .mark(true, "")?
                .1
                .filter(|p| matches!(p, Phase::Serves { .. }));
        }
        let born = match phase {
            None => 0,
            Some(Phase::Serves { born } | Phase::Fenced { born } | Phase::Closed { born }) => born,
            Some(Phase::Import { .. } | Phase::Gone) => {
                bail!("the tenant is not in the cell the directory has it in")
            }
        };
        Ok((cell, born))
    }

    /// Moves the tenant: once this returns the target serves it, and the source nothing of it.
    pub fn run(&mut self) -> Result<Moved> {
        // (a source that is retired already says nothing; the target was open before it was)
        let (_, phase, takes) = self.mark(false, &self.tenant.clone())?;
        if let Some(Phase::Serves { born }) = phase {
            return Ok(Moved {
                born,
                ..Moved::default()
            });
        }
        let src = self.stay()?;
        // (said before anything is done; looked at again after the fence)
        self.held(true, vec![])?;
        let held = self.must(false, "hold", Step::Hold { src })?;
        if let Phase::Serves { born } = held.phase {
            return Ok(Moved {
                born,
                ..Moved::default()
            });
        }
        // (what the target could not take is found out while the tenant writes)
        self.rows(takes, false)?;
        let (mut bytes, mut last, mut behind) = (0, usize::MAX, 0);
        for _ in 0..PASSES {
            let n = self.pass(takes)?;
            bytes += n;
            behind = if n >= last { behind + 1 } else { 0 };
            if n <= LITTLE || behind == 2 {
                break;
            }
            last = n;
        }
        let since = now();
        self.must(true, "fence", Step::Fence)?;
        // (rule `after_fence`)
        bytes += self.pass(takes)?;
        self.rows(takes, true)?;
        self.carry()?;
        // (rule `close`: from here it is in neither, and the move only goes forward)
        self.must(true, "close", Step::Close)?;
        self.must(false, "open", Step::Open)?;
        let shut = now() - since;
        let born = self.token;
        Ok(Moved { born, bytes, shut })
    }

    /// The source's suspensions within the tenant's prefixes, and of `also`.
    fn held(&mut self, src: bool, also: Vec<String>) -> Result<Vec<(String, Suspension)>> {
        (self.told)("held")?;
        let prefixes = self.prefixes.clone();
        let cell = if src { &mut self.src } else { &mut self.dst };
        let Said::Held { of, shorter } = cell.said(&Ask::Held { prefixes, also })? else {
            bail!("not what was asked");
        };
        // (rule `broader` of `CellHeld`: it would hold the other tenants of the target too)
        ensure!(
            !(src && shorter),
            "a shorter prefix that others have too holds the tenant: give a move up with \
             `--abort`, resume it, suspend the tenant's own, and move again"
        );
        Ok(of)
    }

    /// Has the target hold the tenant as the source does, lifted ones too (rules `carries`, `lifted`
    /// and `after_fence` of `CellHeld`: the source takes no more of it from the fence on).
    fn carry(&mut self) -> Result<()> {
        let there = self.held(false, vec![])?;
        let held = self.held(true, there.into_iter().map(|h| h.0).collect())?;
        match held.is_empty() {
            true => Ok(()),
            false => self.must(false, "carry", Step::Held(held)).map(drop),
        }
    }

    /// Every row of the source, for the target to take, or to see that it could: its log takes ops of
    /// `most` bytes.
    fn rows(&mut self, most: usize, take: bool) -> Result<()> {
        let mut after = String::new();
        loop {
            (self.told)("rows")?;
            let prefixes = self.prefixes.clone();
            let ask = serde_json::to_vec(&Ask::Rows {
                prefixes,
                after,
                most,
            })?;
            let got = self.src.ask(&[&[JSON], &ask])?;
            let Said::Rows(p) = serde_json::from_slice(got.get(1..).unwrap_or(&[]))? else {
                bail!("not what was asked");
            };
            let upto = p.upto.clone();
            if take {
                self.must(false, "take rows", Step::Rows(p))?;
            } else if got.len() > ROWS_MOST.min(most / 4 * 3) {
                // (a page larger than one is has one stream)
                let of = p.rows.first().map_or("", |r| &r.name);
                bail!("{of:?} has too many writers' logs, or readers' positions, to be moved");
            }
            match upto {
                Some(n) => after = n,
                None => return Ok(()),
            }
        }
    }

    /// Copies what every stream has now, and says how many bytes that was.
    fn pass(&mut self, most: usize) -> Result<usize> {
        let (mut after, mut bytes) = (String::new(), 0);
        loop {
            (self.told)("list")?;
            let ask = Ask::List {
                prefixes: self.prefixes.clone(),
                after: after.clone(),
                limit: NAMES,
            };
            let Said::List(all) = self.src.said(&ask)? else {
                bail!("not what was asked");
            };
            let Some((last, _)) = all.last() else {
                return Ok(bytes);
            };
            let last = last.clone();
            let (n, all) = self.copy(all, most)?;
            bytes += n;
            // (or some are listed again: a client deleted one since)
            if all {
                after = last;
            }
        }
    }

    /// Copies these streams, each at least as far as it comes with, or says that one has
    /// nothing there any more.
    fn copy(&mut self, all: Vec<(String, mv::Upto)>, most: usize) -> Result<(usize, bool)> {
        let mut bytes = 0;
        loop {
            let names: Vec<String> = all.iter().map(|x| x.0.clone()).collect();
            let Said::From(from) = self.dst.said(&Ask::From { names })? else {
                bail!("not what was asked");
            };
            ensure!(from.len() == all.len(), "not what was asked");
            let of = all.iter().zip(from);
            let behind = of.filter(|((_, newest), from)| from < newest);
            let mut want: Vec<_> = behind
                .map(|((n, to), from)| (n.clone(), from, *to))
                .collect();
            if want.is_empty() {
                return Ok((bytes, true));
            }
            while !want.is_empty() {
                (self.told)("pull")?;
                let streams = want.iter().map(|w| (w.0.clone(), w.1)).collect();
                let ask = serde_json::to_vec(&Ask::Pull { streams, most })?;
                let got = self.src.ask(&[&[JSON], &ask])?;
                ensure!(got.first() == Some(&BATCHES), "not what was asked");
                let chunks = mv::chunks(&got, 1).context("batches that do not read")?;
                if chunks.is_empty() {
                    // (deleted, or retention took them, since they were listed)
                    std::thread::sleep(Duration::from_millis(10));
                    return Ok((bytes, false));
                }
                (self.told)("import")?;
                let head = mv::import_head(self.token, &self.tenant);
                let said = self.dst.ask(&[&[BATCHES], &head, &got[1..]])?;
                match serde_json::from_slice(said.get(1..).unwrap_or(&[]))? {
                    Said::Step(Ok(_)) => {}
                    // (one sent twice was late: it is looked at how far the copy is)
                    Said::Step(Err(Why::Behind)) => break,
                    Said::Step(Err(why)) => bail!("import: refused: {}", words(why)),
                    _ => bail!("not what was asked"),
                }
                bytes += got.len();
                for c in &chunks {
                    if let Some(w) = want.iter_mut().find(|w| w.0 == c.stream) {
                        w.1 = c.to;
                    }
                }
                want.retain(|w| w.1 < w.2);
            }
        }
    }

    /// Gives the move up: the tenant stays in the source. Its copy is `forget`'s.
    pub fn back(&mut self) -> Result<()> {
        // (rule `asks_if_closed`: no run told the target to open before the source was closed, so
        // a target that is lost does not keep the tenant from its source)
        if let Err(why) = self.step(true, "lift", Step::Lift { sure: false })? {
            ensure!(why == Why::Phase, "lift: refused: {}", words(why));
            let src = self.stay()?;
            let held = self.must(false, "hold", Step::Hold { src })?;
            let open = matches!(held.phase, Phase::Serves { .. });
            ensure!(!open, "the target is open: the move only goes forward now");
            self.must(true, "lift", Step::Lift { sure: true })?;
        }
        Ok(())
    }

    /// Deletes the copy of a move that was given up. Left there, it is in nobody's way: a later
    /// move to that cell begins it anew.
    pub fn forget(&mut self) -> Result<()> {
        // (a target that took no hold has nothing of the move's, and what else it has is not ours)
        match self.mark(false, &self.tenant.clone())? {
            (_, None, _) => Ok(()),
            _ => self
                .must(false, "delete the copy", Step::Retire)
                .map(|_| ()),
        }
    }

    /// Deletes the tenant from the source, which it left. `whole`: the cell that was restored in
    /// the target's place with all of it, if one was (rule `whole`). Waits so long for the target's archive.
    pub fn retire(&mut self, whole: u64, wait: Duration) -> Result<()> {
        let (_, there, _) = self.mark(false, &self.tenant.clone())?;
        let mut open = matches!(there, Some(Phase::Serves { .. }));
        // (a restored cell has one mark for all that came with it)
        if there.is_none() && whole != 0 {
            let (cell, all, _) = self.mark(false, "")?;
            open = cell == whole && matches!(all, Some(Phase::Serves { .. }));
        }
        ensure!(open, "the tenant is not open in the cell it went to");
        // (a cell that was made again since has nothing of the tenant, and no mark of it)
        if self.mark(true, &self.tenant.clone())?.1.is_none()
            && !has(&mut self.src, &self.prefixes)?
        {
            return Ok(());
        }
        // (rule `uploaded`: till the target's archive has it, this is the only other copy)
        self.archived(wait)?;
        self.must(true, "retire", Step::Retire).map(|_| ())
    }

    /// Returns once the target's archive, if it has one, has all that the target has of its clients now.
    fn archived(&mut self, wait: Duration) -> Result<()> {
        let mut upto = None;
        let mut left = wait.as_millis() / 200;
        loop {
            (self.told)("stored")?;
            let Said::Stored(written, stored) = self.dst.said(&Ask::Stored)? else {
                bail!("not what was asked");
            };
            let upto = *upto.get_or_insert(written);
            match stored {
                None => return Ok(()),
                Some(s) if s >= upto => return Ok(()),
                Some(s) => ensure!(
                    left > 0,
                    "the cell it went to has not uploaded the tenant since it opened there (its \
                     archive has entry {s} of {upto}): run retire again once it has. A cell whose \
                     `object_store` was taken out uploads no more: give it one again, or keep the \
                     old copy"
                ),
            }
            std::thread::sleep(Duration::from_millis(200));
            left -= 1;
        }
    }

    /// Serves the tenant in the source again, which the target does not have (`self.dst`, which it
    /// went to, says so: rule `fenced`).
    pub fn reopen(&mut self) -> Result<()> {
        let (_, there, _) = self.mark(false, &self.tenant.clone())?;
        ensure!(
            matches!(there, Some(Phase::Import { .. } | Phase::Gone))
                && !has(&mut self.dst, &self.prefixes)?,
            "the cell it went to may serve the tenant (a restore that leaves it out says it does not)"
        );
        self.must(true, "reopen", Step::Lift { sure: true })
            .map(|_| ())
    }
}

/// Whether the cell has a stream of the prefixes.
pub(crate) fn has(cell: &mut Cell, prefixes: &[String]) -> Result<bool> {
    let ask = Ask::List {
        prefixes: prefixes.to_vec(),
        after: String::new(),
        limit: 1,
    };
    match cell.said(&ask)? {
        Said::List(all) => Ok(!all.is_empty()),
        _ => bail!("not what was asked"),
    }
}

pub(crate) fn words(why: Why) -> &'static str {
    match why {
        Why::Older => "a later run was here",
        Why::Phase => "the cell is not at that step",
        Why::Behind => "the copy is not whole",
        Why::InUse => "the cell has streams of those names already",
        Why::Prefixes => "the prefixes are not the tenant's in that cell",
        Why::Malformed => "malformed",
        Why::Full => "that cell takes no more suspensions",
    }
}
