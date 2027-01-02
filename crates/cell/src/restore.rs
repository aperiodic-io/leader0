//! `leader0-node restore`: what a lost cell's archive has, into a cell with nothing in it
//! (`CellRestore`). It is a move with no
//! source, of the tenant with no name whose one prefix is empty: `Hold`, the batches, the rows,
//! `Open`. A run that dies is run again, and sends what the cell does not have yet.
use crate::bucket::{self, State};
use crate::mover::Cell;
use crate::moves::{Ask, BATCHES, Said};
use crate::mv::{self, Move, Page, Phase, Row, Step};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use leader0_export::config::ObjectStoreConfig;
use leader0_export::proto::Batch;
use leader0_wire::control::{Command, Scope};
use leader0_wire::proto::{Control, ControlResp};
use std::collections::{BTreeMap, BTreeSet};

/// About what one entry of the log takes of batches, and the rows of one page.
// ponytail: a batch, or one stream's row, that is larger than the new cell takes in an entry stops a
// restore; the mover refuses such a row too
const CHUNK: usize = if cfg!(test) { 40 } else { 1 << 20 };
const ROWS: usize = if cfg!(test) { 3 } else { 500 };
const PAGE: usize = if cfg!(test) { 400 } else { CHUNK };
/// How many streams are asked about at once: all of a large cell's are past a frame.
const NAMES: usize = if cfg!(test) { 2 } else { 1000 };
/// About what one command about a tenant takes, which a cell refuses past `edition::MOST`.
const GIVES: usize = if cfg!(test) {
    1 << 10
} else {
    crate::edition::MOST / 2
};
const _: () = assert!(GIVES < crate::edition::MOST);
/// The restore's, so that a run again is the same one.
const TOKEN: u64 = 1;
const DAY_MS: u64 = 86_400_000;

/// What a restore did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Restored {
    /// Which cell it was restored into.
    pub cell: u64,
    /// It was done before this run.
    pub already: bool,
    pub streams: usize,
    pub batches: usize,
    pub tenants: usize,
    /// Tenants left out, by name.
    pub left: Vec<String>,
}

/// Restores `from` into `cell`, leaving out what `says` is elsewhere.
pub fn restore(from: &ObjectStoreConfig, cell: &mut Cell, says: &Says) -> Result<Restored> {
    let Says {
        typed,
        elsewhere,
        keep,
        homed,
        came,
        missing_start,
    } = says;
    let born = match mark(cell, "")? {
        Some(Phase::Serves { born }) => Some(born),
        _ => None,
    };
    let (state, batches) = bucket::read(from)?;
    // (an operator is to choose a part of the cell over none, and not be given it as the whole)
    ensure!(
        state.from <= 1 || *missing_start,
        "the archive begins at entry {}: what was stored before is not there (a rule of the bucket's \
         expired it, or the archive was not all under this prefix). `--missing-start` restores the \
         rest",
        state.from
    );
    // (what a cell stored while it was restored into is a part of another)
    ensure!(
        !matches!(
            state.marks.get("").map(|m| &m.phase),
            Some(Phase::Import { .. })
        ),
        "the archive is of a restore that never opened: restore from the archive that it read"
    );
    for t in typed {
        // (a name that was mistyped would leave the tenant that was meant to be served twice)
        ensure!(
            has_of(&state, t),
            "--leave {t}: the archive has nothing of a tenant of that name"
        );
    }
    let leave: Vec<String> = typed.iter().chain(elsewhere).cloned().collect();
    for (t, born) in came {
        // (moved here, and not all of it in the archive: where it was still has it)
        let whole = matches!(
            state.marks.get(t).map(|m| &m.phase),
            // (rule `same_stay`)
            Some(Phase::Serves { born: b }) if *born != 0 && b == born
        );
        ensure!(
            leave.contains(t) || whole,
            "{t} moved here and the archive does not have it whole: `--leave {t}`; what it had is \
             in the cell it left"
        );
    }
    let archive = state.clone();
    let (state, batches, left) = bucket::restorable(state, batches, &leave, keep)?;
    // (left out for what the archive says of it, it would be served by no cell)
    if let Some(t) = left
        .iter()
        .find(|t| homed.contains(t) && !leave.contains(t))
    {
        bail!(
            "the directory has {t} here, and the archive has it only half copied, or gone: with \
             `--leave {t}` the rest is restored and no cell serves {t}; keep the bucket, and ask \
             for help"
        );
    }
    // (the cell is open: what an earlier run restored stays, so this run is to be of the same
    // archive, and leaves out nothing that the cell serves)
    let out = stay(&archive);
    let already = born.is_some();
    ensure!(
        born.is_none_or(|b| b == out),
        "this cell was restored from another archive, which cannot be changed: run it from that \
         one, or empty its disks and restore again"
    );
    if already {
        for t in marked(&archive, &left, homed) {
            let mark = mark(cell, t)?;
            ensure!(
                mark.is_some_and(|m| !matches!(m, Phase::Serves { .. })),
                "this cell serves {t}, which the run that opened it did not leave out, and this one \
                 would (by `--leave`, or as the directory has it in another cell): run it as before, \
                 or empty its disks and restore again"
            );
        }
    }
    let (id, most) = cell_of(cell)?;
    let mut restored = Restored {
        already,
        left,
        cell: id,
        ..Restored::default()
    };
    if !already {
        // (a cell of small segments takes less than `CHUNK` in an entry; the rest of `most` is for
        // what goes around the batches)
        fill(cell, state.clone(), batches, &mut restored, out, most / 2)?;
        // (rule `before_open`: an open cell is not given any, nor by a run again)
        for c in &state.tenants {
            give(cell, c, crate::node::wall())
                .with_context(|| format!("tenant {}", c.tenant().unwrap_or_default()))?;
        }
        // (a build with no tenants serves no such question. With none in the archive, one that is made
        // meanwhile takes nobody's place: it is as if made once the cell is open)
        if !archive.tenants.is_empty() {
            counted(cell, &state.tenants)?;
        }
        restored.tenants = state.tenants.len();
        // (what was left out is another cell's: it is marked as a copy that never came, so that no
        // client writes it here, and a later move to this cell begins it anew)
        // ponytail: one entry, at most `most()` of left-out tenants' names and prefixes, or the
        // cell is not opened; a chain of entries under one hold, if a cell has that many
        let but = marked(&archive, &restored.left, homed).into_iter();
        let but = but.map(|t| (t.clone(), prefixes(&state, t))).collect();
        // (what was left out is the other cell's to suspend)
        let left: Vec<_> = (restored.left.iter())
            .flat_map(|t| prefixes(&state, t))
            .collect();
        let held = state.suspended.iter();
        let held = held.filter(|(p, _)| !left.iter().any(|q| p.starts_with(&**q)));
        let held = held.cloned().collect();
        step(cell, "", vec![String::new()], Step::OpenBut(but, held))?;
    }
    // (moved here by the directory, and not served by what an earlier run did: it is not whole)
    for (t, _) in &says.came {
        let served = matches!(mark(cell, t)?, None | Some(Phase::Serves { .. }));
        if !served && !restored.left.contains(t) {
            restored.left.push(t.clone());
        }
    }
    Ok(restored)
}

/// What an operator and the directory of cells say of the archive's tenants.
#[derive(Default)]
pub struct Says {
    /// Named with `--leave` and not in the directory: the archive is to have something of each.
    pub typed: Vec<String>,
    /// In other cells now.
    pub elsewhere: Vec<String>,
    /// On their way out, and to serve here.
    pub keep: Vec<String>,
    /// In this cell, by the directory.
    pub homed: Vec<String>,
    /// Of those, moved here and not retired where they were, each with the stay the move began.
    pub came: Vec<(String, u64)>,
    /// An archive that lacks its beginning is to be restored all the same.
    pub missing_start: bool,
}

/// A tenant's, as its mark has them.
fn prefixes(state: &State, tenant: &str) -> Vec<String> {
    match state.marks.get(tenant) {
        Some(m) => m.prefixes.clone(),
        None => vec![format!("{tenant}/"), format!("_route/{tenant}/")],
    }
}

/// Whether the archive has anything of the tenant.
fn has_of(state: &State, tenant: &str) -> bool {
    let has = |s: &str| {
        s.starts_with(&format!("{tenant}/")) || s.starts_with(&format!("_route/{tenant}/"))
    };
    state.marks.contains_key(tenant)
        || state.page.rows.iter().any(|r| has(&r.name))
        || state.page.positions.iter().any(|p| has(&p.0.1))
        || state.tenants.iter().any(|c| c.tenant() == Some(tenant))
}

/// A restored cell's stay: which archive filled it.
fn stay(archive: &State) -> u64 {
    let of = (&archive.marks, &archive.page.rows);
    xxhash_rust::xxh3::xxh3_64(&serde_json::to_vec(&of).expect("names and numbers")) | 1
}

/// Of the tenants left out, those that the cell is to mark: it may be asked for them.
fn marked<'a>(archive: &State, left: &'a [String], homed: &[String]) -> Vec<&'a String> {
    // (and no more: the directory's other tenants would have the entry grow past what one holds)
    let asked = |t: &&String| has_of(archive, t) || homed.contains(t);
    left.iter().filter(asked).collect()
}

/// Which cell this is, a new one for every one that is made, and the largest op its log takes.
fn cell_of(cell: &mut Cell) -> Result<(u64, usize)> {
    let tenant = String::new();
    match cell.said(&Ask::Mark { tenant })? {
        Said::Mark(id, _, most) => Ok((id, most)),
        _ => bail!("not what was asked"),
    }
}

fn mark(cell: &mut Cell, tenant: &str) -> Result<Option<Phase>> {
    let tenant = tenant.to_string();
    match cell.said(&Ask::Mark { tenant })? {
        Said::Mark(_, m, _) => Ok(m.map(|m| m.phase)),
        _ => bail!("not what was asked"),
    }
}

/// Everything of the archive that is restored, into a cell that it is not open in.
fn fill(
    cell: &mut Cell,
    state: State,
    batches: Vec<(Bytes, u64)>,
    restored: &mut Restored,
    out: u64,
    room: usize,
) -> Result<()> {
    // (a run that leaves out other tenants of the archive, or reads another, than the one before is a
    // new copy: the hold wipes what that one sent)
    let left = restored.left.iter().filter(|t| has_of(&state, t));
    let left: Vec<_> = left.collect();
    let of = serde_json::to_vec(&(left, &state.page.rows, &state.tenants, &state.suspended))?;
    step(
        cell,
        "",
        vec![String::new()],
        Step::Hold {
            src: (xxhash_rust::xxh3::xxh3_64(&of), out),
        },
    )?;
    // (once rows are in, the cell takes no batch: all were sent)
    let sent = matches!(mark(cell, "")?, Some(Phase::Import { rows, whole, .. })
        if whole || !rows.is_empty());
    if !sent {
        send(cell, &state, batches, restored, room)?;
    }
    // (a producer that began before now may have been told of batches the archive never had)
    let again = (crate::node::wall() + DAY_MS).saturating_mul(1_000_000);
    for page in pages(state.page, again, PAGE.min(room)) {
        step(cell, "", vec![String::new()], Step::Rows(page))?;
    }
    // (before it opens: the streams of a deleted tenant are here again, and its id is not to be had)
    for id in state.deleted {
        let pair = vec![
            Command::CreateTenant { id: id.clone() },
            Command::DeleteTenant { id: id.clone() },
        ];
        match cell.command(Command::Restore { commands: pair })? {
            // (by a run before this one)
            Some(why) if !why.contains("was deleted") => bail!("tenant {id}: refused: {why}"),
            _ => {}
        }
    }
    Ok(())
}

/// The commands in a tenant's one.
pub(crate) fn own(tenant: &Command) -> &[Command] {
    match tenant {
        Command::Restore { commands } => commands,
        _ => &[],
    }
}

/// A tenant's commands in parts, each to be taken as one: its create with its class and destination, for
/// those are not sent alone (rule `class_with_create` of `CellGive`), then its keys, one that was
/// revoked in the same part as its revocation.
fn cut(tenant: &Command) -> Vec<Vec<Command>> {
    let mut all: Vec<&Command> = own(tenant).iter().collect();
    let key = |c: &Command| matches!(c, Command::IssueKey { .. } | Command::RevokeKey { .. });
    all.sort_by_key(|c| key(c));
    let (mut out, mut bytes, mut open) = (vec![vec![]], 0, false);
    for (i, c) in all.iter().enumerate() {
        let size = serde_json::to_vec(c).map_or(0, |b| b.len());
        let issues = matches!(c, Command::IssueKey { .. });
        if bytes + size > GIVES && issues && !open {
            (bytes, _) = (0, out.push(vec![]));
        }
        // (a key that is not revoked at once is live, or is revoked after those: the rest is one part, of
        // no more keys than a tenant holds)
        open |= issues && !matches!(all.get(i + 1), Some(Command::RevokeKey { .. }));
        bytes += size;
        out.last_mut().expect("one").push((*c).clone());
    }
    out
}

/// The keys that it leaves live.
pub(crate) fn live(tenant: &Command) -> impl Iterator<Item = &Command> {
    let revoked: BTreeSet<&str> = (own(tenant).iter())
        .filter_map(|c| match c {
            Command::RevokeKey { key, .. } => Some(key.as_str()),
            _ => None,
        })
        .collect();
    own(tenant).iter().filter(
        move |c| matches!(c, Command::IssueKey { key, .. } if !revoked.contains(key.as_str())),
    )
}

/// Gives the cell a tenant of the archive's, of which a run before this one may have given it some
/// (`CellGive` in crates/models/src/cell_give.rs).
fn give(cell: &mut Cell, tenant: &Command, now_ms: u64) -> Result<()> {
    let mut there = false;
    for commands in cut(tenant) {
        match cell.command(Command::Restore { commands })? {
            None => {}
            // (rule `takes_there`: it was given all of that part, or none)
            Some(why) if why.contains("exists") => there = true,
            Some(why) => bail!(says_no(&why)),
        }
    }
    // (rule `same`. One with no live key now can't be asked about, and its class is not known to be the same)
    let asks = |c: &&Command| matches!(c, Command::IssueKey { expires_ms, .. } if expires_ms.is_none_or(|ms| ms > now_ms + 60_000));
    let one = live(tenant).find(asks).filter(|_| there);
    if let Some(Command::IssueKey {
        tenant: id,
        key,
        digest,
        read,
        write,
        ..
    }) = one
    {
        let class = own(tenant).iter().find_map(|c| match c {
            Command::SetClass { class, .. } => Some(*class),
            _ => None,
        });
        let want = Scope {
            prefix: format!("{id}/"),
            read: *read,
            write: *write,
            class: class.unwrap_or_default(),
        };
        let ask = Control::ScopeOf {
            tenant: id.clone(),
            key: key.clone(),
            digest: *digest,
        };
        let same =
            matches!(cell.control(&ask)?, ControlResp::Scope { scope: Some(s) } if s == want);
        ensure!(same, "it is there, and not as the archive has it. {MADE}");
    }
    Ok(())
}

fn says_no(why: &str) -> String {
    let full = match why.contains("state is full") {
        true => {
            ". With `audit` on, a record of each tenant waits there till the cell opens: empty its disks, \
             set `audit` to false in its configs, and restore again"
        }
        false => "",
    };
    format!("refused: {why}{full}")
}

const MADE: &str = "Somebody made tenants in the cell while it was restored into: empty its disks, and \
                    restore again before any is made";

/// Rule `counted`: the cell has these tenants and no others, each with as many keys.
fn counted(cell: &mut Cell, tenants: &[Command]) -> Result<()> {
    let ControlResp::Tenants { tenants: here } = cell.control(&Control::Tenants)? else {
        bail!("not what was asked");
    };
    let want: BTreeMap<&str, usize> = (tenants.iter())
        .map(|c| (c.tenant().unwrap_or_default(), live(c).count()))
        .collect();
    let have: BTreeMap<&str, usize> = here.iter().map(|(t, n)| (t.as_str(), *n)).collect();
    let mut all = want.keys().chain(have.keys());
    if let Some(t) = all.find(|t| want.get(*t) != have.get(*t)) {
        bail!("tenant {t} is not in the cell as the archive has it. {MADE}");
    }
    Ok(())
}

fn step(cell: &mut Cell, tenant: &str, prefixes: Vec<String>, step: Step) -> Result<()> {
    let m = Move {
        tenant: tenant.to_string(),
        prefixes,
        token: TOKEN,
        step,
    };
    match cell.said(&Ask::Step(m))? {
        Said::Step(Ok(_)) => Ok(()),
        Said::Step(Err(why)) => bail!("the cell refuses: {}", crate::mover::words(why)),
        _ => bail!("not what was asked"),
    }
}

/// A batch of a stream: whether it waits at a gap, when it was accepted, its identity, and itself.
type Placed = (bool, u64, u64, Bytes);

/// Each stream's batches that the rows have a place for: what readers saw, then what waits at a gap,
/// each by when it was accepted (the sort is stable: a writer's own stay in turn; writers that
/// share a millisecond may not be in the order readers saw them).
fn placed(rows: &[Row], batches: Vec<(Bytes, u64)>) -> Result<BTreeMap<String, Vec<Placed>>> {
    let rows: BTreeMap<&str, &Row> = rows.iter().map(|r| (r.name.as_str(), r)).collect();
    let mut of: BTreeMap<String, Vec<Placed>> = BTreeMap::new();
    for (b, ms) in batches {
        let parsed = Batch::parse(b.clone())?;
        let id = &parsed.id;
        let log = rows.get(&*id.log.stream).and_then(|r| {
            (r.logs.iter()).find(|l| *l.writer == *id.log.writer && l.epoch == id.log.epoch)
        });
        let Some(log) = log else { continue };
        // (past a gap and not in the row: the gap was given up, and it can never show)
        let waits = id.first_seq >= log.next;
        if id.first_seq < log.start || waits && !log.held.iter().any(|h| h.0 == id.first_seq) {
            continue;
        }
        let ident = crate::op::ident(&b);
        let of = of.entry(id.log.stream.to_string()).or_default();
        of.push((waits, ms, ident, b));
    }
    of.values_mut()
        .for_each(|all| all.sort_by_key(|x| (x.0, x.1)));
    Ok(of)
}

/// A stream's batches cut into entries, each with how far the copy was before it and is after it:
/// marks of this run, the last at least what the row asks for. None for a row that asks for nothing.
fn parts(all: &[Placed], newest: mv::Upto, chunk: usize) -> Vec<(mv::Upto, mv::Upto, &[Placed])> {
    let mut cut = vec![];
    let (mut at, mut bytes) = (0, 0);
    for (i, x) in all.iter().enumerate() {
        // (before it passes: a batch may be as large as the cell takes in one entry)
        if bytes + x.3.len() > chunk && i > at {
            cut.push(&all[at..i]);
            (at, bytes) = (i, 0);
        }
        bytes += x.3.len();
    }
    if at < all.len() || cut.is_empty() && newest > (0, 0) {
        cut.push(&all[at..]);
    }
    let (mut from, last) = ((0, 0), cut.len().saturating_sub(1));
    (cut.into_iter().enumerate())
        .map(|(i, part)| {
            let to = match i == last {
                true => newest.max((1, 0)),
                false => (0, i as u64 + 1),
            };
            (std::mem::replace(&mut from, to), to, part)
        })
        .collect()
}

/// Sends what the cell does not have yet of each stream's batches.
fn send(
    cell: &mut Cell,
    state: &State,
    batches: Vec<(Bytes, u64)>,
    restored: &mut Restored,
    room: usize,
) -> Result<()> {
    let mut of = placed(&state.page.rows, batches)?;
    let names: Vec<String> = state.page.rows.iter().map(|r| r.name.clone()).collect();
    let mut has = vec![];
    for some in names.chunks(NAMES) {
        let names = some.to_vec();
        let Said::From(of) = cell.said(&Ask::From { names })? else {
            bail!("not what was asked");
        };
        has.extend(of);
    }
    ensure!(has.len() == names.len(), "not what was asked");
    for ((name, row), has) in names.iter().zip(&state.page.rows).zip(has) {
        let all = of.remove(name).unwrap_or_default();
        let parts = parts(&all, row.newest, CHUNK.min(room));
        restored.streams += !parts.is_empty() as usize;
        restored.batches += all.len();
        for (from, to, part) in parts {
            if has >= to {
                continue;
            }
            let mut body = mv::import_head(TOKEN, "");
            let recs = part.iter().map(|x| (x.0, x.1, x.2, &x.3[..]));
            mv::put_chunk_as(&mut body, (name, from, to, false), row.whole, recs);
            let said = cell.ask(&[&[BATCHES], &body])?;
            match serde_json::from_slice(said.get(1..).unwrap_or(&[]))
                .context("not what was asked")?
            {
                Said::Step(Ok(_)) => {}
                Said::Step(Err(why)) => bail!("{name}: refused: {}", crate::mover::words(why)),
                _ => bail!("not what was asked"),
            }
        }
    }
    Ok(())
}

/// The rows and positions, by the streams' names, a page at a time.
fn pages(page: Page, again: u64, most: usize) -> Vec<Page> {
    let names: BTreeSet<&String> = (page.rows.iter().map(|r| &r.name))
        .chain(page.positions.iter().map(|p| &p.0.1))
        .collect();
    let names: Vec<&String> = names.into_iter().collect();
    let rows: BTreeMap<&str, &Row> = page.rows.iter().map(|r| (r.name.as_str(), r)).collect();
    let mut of: BTreeMap<&str, usize> = BTreeMap::new();
    for p in &page.positions {
        *of.entry(&p.0.1).or_default() += serde_json::to_vec(p).map_or(0, |b| b.len());
    }
    let mut ends: Vec<Option<String>> = vec![];
    let (mut count, mut bytes) = (0, 0);
    for (i, name) in names.iter().enumerate() {
        let row = rows.get(name.as_str());
        let size = row
            .and_then(|r| serde_json::to_vec(r).ok())
            .map_or(0, |b| b.len())
            + of.get(name.as_str()).copied().unwrap_or(0);
        if count > 0 && (count == ROWS || bytes + size > most) {
            ends.push(Some(names[i - 1].to_string()));
            (count, bytes) = (0, 0);
        }
        (count, bytes) = (count + 1, bytes + size);
    }
    ends.push(None);
    let mut after = String::new();
    ends.into_iter()
        .map(|upto| {
            let within = |n: &str| n > after.as_str() && upto.as_deref().is_none_or(|u| n <= u);
            let p = Page {
                after: after.clone(),
                rows: page
                    .rows
                    .iter()
                    .filter(|r| within(&r.name))
                    .cloned()
                    .collect(),
                positions: (page.positions.iter())
                    .filter(|p| within(&p.0.1))
                    .cloned()
                    .collect(),
                again: again.max(page.again),
                upto: upto.clone(),
            };
            after = upto.unwrap_or_default();
            p
        })
        .collect()
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::edition::{self, State as _};
    use crate::mv::{Phase, RowLog};
    use leader0_export::proto::LogId;
    use leader0_wire::control::Class;
    use leader0_wire::keys::digest;
    use leader0_wire::proto::ControlResp;
    use leader0_wire::proto::Kind;
    use proptest::prelude::*;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default, serde::Serialize)]
    struct Tenant {
        class: Option<Class>,
        archive: Option<String>,
        /// Each key's `IssueKey`, and whether it was revoked.
        keys: BTreeMap<String, (Command, bool)>,
    }

    /// An edition of the tests, with what a restore asks of one: tenants with keys and a class, whose
    /// ids are taken once.
    #[derive(Clone, Default)]
    struct Owners {
        of: BTreeMap<String, Tenant>,
        gone: BTreeSet<String>,
    }

    impl Owners {
        fn get(&mut self, id: &str) -> Result<&mut Tenant, String> {
            self.of.get_mut(id).ok_or_else(|| "no such tenant".into())
        }

        fn take(&mut self, c: &Command) -> Result<(), String> {
            match c {
                Command::CreateTenant { id } => {
                    if self.gone.contains(id) {
                        return Err(format!("tenant {id} was deleted"));
                    }
                    if self.of.contains_key(id) {
                        return Err("the tenant exists".into());
                    }
                    self.of.insert(id.clone(), Tenant::default());
                }
                Command::DeleteTenant { id } => {
                    self.of.remove(id).ok_or("no such tenant")?;
                    self.gone.insert(id.clone());
                }
                Command::IssueKey { tenant, key, .. } => {
                    let keys = &mut self.get(tenant)?.keys;
                    if keys.contains_key(key) {
                        return Err("the key exists".into());
                    }
                    keys.insert(key.clone(), (c.clone(), false));
                }
                Command::RevokeKey { tenant, key } => {
                    self.get(tenant)?.keys.get_mut(key).ok_or("no such key")?.1 = true;
                }
                Command::SetClass { class, .. } if class.tier => return Err("a tier class".into()),
                Command::SetClass { tenant, class } => self.get(tenant)?.class = Some(*class),
                Command::SetArchive { tenant, archive } => {
                    self.get(tenant)?.archive.clone_from(archive);
                }
                // (all of it, or none)
                Command::Restore { commands } => {
                    let mut then = self.clone();
                    commands.iter().try_for_each(|c| then.take(c))?;
                    *self = then;
                }
                _ => return Err("not of these tests".into()),
            }
            Ok(())
        }
    }

    impl edition::State for Owners {
        fn apply(&mut self, c: &[u8], _: (u64, u64)) -> Result<Result<(), String>> {
            if c.len() > edition::MOST {
                return Ok(Err("a command too large".into()));
            }
            Ok(self.take(&serde_json::from_slice(c)?))
        }

        fn save(&self) -> Vec<u8> {
            match self.of.is_empty() && self.gone.is_empty() {
                true => vec![],
                false => serde_json::to_vec(&(&self.of, &self.gone)).unwrap(),
            }
        }

        fn any(&self) -> &dyn std::any::Any {
            self
        }

        fn deleted(&self) -> Vec<String> {
            self.gone.iter().cloned().collect()
        }

        fn tenants(&self) -> Vec<Command> {
            let all = self.of.iter().map(|(id, t)| {
                let tenant = || id.clone();
                let mut commands = vec![Command::CreateTenant { id: tenant() }];
                commands.extend(t.class.map(|class| Command::SetClass {
                    tenant: tenant(),
                    class,
                }));
                commands.extend(t.archive.clone().map(|a| Command::SetArchive {
                    tenant: tenant(),
                    archive: Some(a),
                }));
                for (key, (issue, revoked)) in &t.keys {
                    commands.push(issue.clone());
                    commands.extend(revoked.then(|| Command::RevokeKey {
                        tenant: tenant(),
                        key: key.clone(),
                    }));
                }
                Command::Restore { commands }
            });
            all.collect()
        }

        fn answer(&self, c: &Control, now_ms: u64) -> Option<ControlResp> {
            Some(match c {
                Control::Tenants => ControlResp::Tenants {
                    tenants: (self.of.iter())
                        .map(|(id, t)| (id.clone(), t.keys.values().filter(|k| !k.1).count()))
                        .collect(),
                },
                Control::ScopeOf {
                    tenant,
                    key,
                    digest: given,
                } => {
                    let t = self.of.get(tenant);
                    let scope = t.and_then(|t| match t.keys.get(key)? {
                        (
                            Command::IssueKey {
                                digest,
                                read,
                                write,
                                expires_ms,
                                ..
                            },
                            false,
                        ) if digest == given && expires_ms.is_none_or(|ms| ms > now_ms) => {
                            Some(Scope {
                                prefix: format!("{tenant}/"),
                                read: *read,
                                write: *write,
                                class: t.class.unwrap_or_default(),
                            })
                        }
                        _ => None,
                    });
                    ControlResp::Scope { scope }
                }
                _ => return None,
            })
        }
    }

    /// What an operator may send of tenants, over few names, so that commands meet.
    fn command() -> impl Strategy<Value = Command> {
        let name = || prop::sample::select(&["a", "b", "c-1"][..]).prop_map(String::from);
        let key = || prop::sample::select(&["k", "l"][..]).prop_map(String::from);
        prop_oneof![
            3 => name().prop_map(|id| Command::CreateTenant { id }),
            1 => name().prop_map(|id| Command::DeleteTenant { id }),
            4 => (name(), key(), 0u8..2, any::<bool>()).prop_map(|(tenant, key, d, write)| {
                let digest = digest(&[d]);
                Command::IssueKey { tenant, key, digest, read: true, write, expires_ms: None }
            }),
            2 => (name(), key()).prop_map(|(tenant, key)| Command::RevokeKey { tenant, key }),
            2 => (name(), 1u64..9).prop_map(|(tenant, r)| Command::SetClass {
                tenant, class: Class { append_bytes_per_s: Some(r), ..Class::default() },
            }),
            1 => (name(), any::<bool>()).prop_map(|(tenant, a)| Command::SetArchive {
                tenant, archive: a.then(|| "far".into()),
            }),
        ]
    }

    fn batch(writer: &str, first: u64) -> Bytes {
        let log = LogId {
            stream: "s".into(),
            writer: writer.into(),
            epoch: 1,
        };
        Batch::encode(&log, first, &[(first, &b"e"[..])]).unwrap()
    }

    proptest! {
        /// Why: what the rows have no place for is what the lost cell had let go of. The rest is
        /// sent once each, what readers saw first, a writer's own in turn.
        #[test]
        fn a_row_places_what_it_still_has(
            ms in prop::collection::vec(0u64..5, 12),
            start in 0u64..4, next in 4u64..9, held in prop::collection::btree_set(9u64..12, 0..3),
        ) {
            let row = Row {
                forgot: false,
                whole: false,
                tier: false,
                name: "s".into(), floor: 0, newest: (9, 9), own: None,
                aged: Default::default(),
                logs: vec![RowLog {
                    writer: "w".into(), epoch: 1, start, next, last: (0, 0),
                    held: held.iter().map(|&f| (f, 1, 0, 0)).collect(),
                }],
            };
            // (a writer's later batches are no older; `v` has no log in the row)
            let mut times = ms.clone();
            times.sort_unstable();
            let mut all: Vec<_> = (0..12).map(|i| (batch("w", i), times[i as usize])).collect();
            all.push((batch("v", 0), 0));
            let got = placed(std::slice::from_ref(&row), all).unwrap().remove("s").unwrap_or_default();
            let firsts: Vec<(bool, u64)> = got.iter()
                .map(|x| (x.0, Batch::parse(x.3.clone()).unwrap().id.first_seq))
                .collect();
            let want: Vec<(bool, u64)> = (start..next).map(|f| (false, f))
                .chain(held.iter().map(|&f| (true, f))).collect();
            prop_assert_eq!(firsts, want);
            prop_assert!(got.iter().all(|x| x.2 == crate::op::ident(&x.3)));
        }

        /// Why: the cell takes a stream's entries in turn, each from where the last ended, and its
        /// row only once the copy is as far as the row says.
        #[test]
        fn a_streams_entries_follow_one_another_to_what_its_row_asks(
            n in 0usize..9, newest in (0u64..3, 0u64..3),
        ) {
            let all: Vec<Placed> = (0..n as u64).map(|i| (false, i, i, batch("w", i))).collect();
            let got = parts(&all, newest, CHUNK);
            let sent: Vec<u64> = got.iter().flat_map(|p| p.2).map(|x| x.1).collect();
            prop_assert_eq!(sent, (0..n as u64).collect::<Vec<_>>());
            let mut at = (0, 0);
            for (from, to, _) in &got {
                prop_assert_eq!(*from, at);
                prop_assert!(to > from);
                at = *to;
            }
            match got.is_empty() {
                true => prop_assert!(n == 0 && newest == (0, 0)),
                false => prop_assert!(at >= newest),
            }
        }

        /// Why: the cell takes rows a page at a time, each from where the last ended. Every row and
        /// position is in one, and every page says when a producer's gap is no longer refused.
        #[test]
        fn pages_hold_every_row_and_position_once(
            rows in prop::collection::btree_set(0u8..30, 0..12),
            read in prop::collection::btree_set(0u8..30, 0..8),
            was in 0u64..10, again in 0u64..10,
        ) {
            let row = |n: &u8| Row {
                forgot: false,
                whole: false,
                tier: false,
                name: format!("{n:02}"), floor: 0, newest: (0, 0), logs: vec![], own: None,
                aged: Default::default(),
            };
            let page = Page {
                rows: rows.iter().map(row).collect(),
                positions: (read.iter())
                    .map(|n| (("g".into(), format!("{n:02}")), Default::default()))
                    .collect(),
                again: was,
                ..Page::default()
            };
            let got = pages(page.clone(), again, PAGE);
            let mut after = String::new();
            for (i, p) in got.iter().enumerate() {
                prop_assert_eq!(&p.after, &after);
                prop_assert_eq!(p.upto.is_none(), i + 1 == got.len());
                prop_assert_eq!(p.again, was.max(again));
                let within = |n: &str| n > &*p.after && p.upto.as_deref().is_none_or(|u| n <= u);
                prop_assert!(p.rows.iter().all(|r| within(&r.name)));
                prop_assert!(p.positions.iter().all(|x| within(&x.0.1)));
                prop_assert!(p.rows.len() <= ROWS);
                after = p.upto.clone().unwrap_or_default();
            }
            let all: Vec<_> = got.iter().flat_map(|p| p.rows.clone()).collect();
            prop_assert_eq!(all, page.rows);
            let all: Vec<_> = got.iter().flat_map(|p| p.positions.clone()).collect();
            prop_assert_eq!(all, page.positions);
        }
    }

    proptest! {
        /// Why: an entry of the log is bounded, and the cell refuses one that is larger. A stream's
        /// batches are cut before they pass `CHUNK`, none is left over, and no entry is empty but
        /// the one that only says how far the row is.
        #[test]
        fn a_streams_entries_are_cut_at_the_chunk(
            lens in prop::collection::vec(1usize..60, 0..9), newest in (0u64..3, 0u64..3),
        ) {
            let all: Vec<Placed> = (lens.iter().enumerate())
                .map(|(i, &n)| (false, i as u64, 0, Bytes::from(vec![0; n])))
                .collect();
            let got = parts(&all, newest, CHUNK);
            prop_assert_eq!(got.is_empty(), lens.is_empty() && newest == (0, 0));
            prop_assert_eq!(got.iter().map(|p| p.2.len()).sum::<usize>(), lens.len());
            let size = |p: &[Placed]| p.iter().map(|x| x.3.len()).sum::<usize>();
            for (i, (_, _, part)) in got.iter().enumerate() {
                prop_assert!(!part.is_empty() || lens.is_empty());
                prop_assert!(size(part) <= CHUNK || part.len() == 1);
                if let Some(next) = got.get(i + 1) {
                    prop_assert!(size(part) + next.2[0].3.len() > CHUNK);
                }
            }
        }

        /// Why: a page of rows is one entry too. Rows of many writers make a page of few.
        #[test]
        fn a_page_is_cut_before_it_is_too_large(logs in prop::collection::vec(0usize..6, 1..9)) {
            let log = RowLog {
                writer: "w".into(), epoch: 1, start: 0, next: 1, last: (0, 0),
                held: Default::default(),
            };
            let page = Page {
                rows: (logs.iter().enumerate())
                    .map(|(i, &n)| Row {
                forgot: false,
                whole: false,
                tier: false,
                        name: format!("{i:02}"), floor: 0, newest: (0, 0), own: None,
                        aged: Default::default(),
                        logs: vec![log.clone(); n],
                    })
                    .collect(),
                ..Page::default()
            };
            let got = pages(page.clone(), 0, PAGE);
            for p in &got {
                let size: usize = p.rows.iter().map(|r| serde_json::to_vec(r).unwrap().len()).sum();
                prop_assert!(size <= PAGE || p.rows.len() == 1, "{size}");
            }
            let all: Vec<_> = got.iter().flat_map(|p| p.rows.clone()).collect();
            prop_assert_eq!(all, page.rows);
        }
    }

    /// A cell that a restore fills: its tenants, how far it is, and who makes one while it is copied.
    #[derive(Default)]
    struct Fake {
        tenants: Owners,
        phase: Option<Phase>,
        meanwhile: Vec<Command>,
        /// It answers what is not asked.
        odd: bool,
    }

    impl Fake {
        fn takes(&mut self, c: &Command) -> Option<String> {
            let c = serde_json::to_vec(c).unwrap();
            self.tenants.apply(&c, (1, 1)).unwrap().err()
        }

        fn step(&mut self, step: Step) {
            match step {
                Step::Hold { src } => {
                    let held = matches!(self.phase, Some(Phase::Import { src: s, .. }) if s == src);
                    // (`Table::wipe`)
                    if !held && self.phase.is_some() {
                        self.tenants = Owners::default();
                    }
                    self.phase = Some(Phase::Import {
                        src,
                        rows: String::new(),
                        whole: false,
                    });
                }
                Step::Rows(_) => {
                    for c in std::mem::take(&mut self.meanwhile) {
                        self.takes(&c);
                    }
                }
                Step::OpenBut(..) => {
                    self.phase = Some(Phase::Serves { born: 1 });
                }
                _ => {}
            }
        }
    }

    /// A node of `here`, which goes away once it has taken `most` commands more.
    fn serves(here: &Arc<Mutex<Fake>>, most: usize) -> Cell {
        use std::io::{Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = l.local_addr().unwrap().to_string();
        let here = here.clone();
        std::thread::spawn(move || {
            let mut s = l.accept().unwrap().0;
            let (mut len, mut taken) = ([0; 4], 0);
            while s.read_exact(&mut len).is_ok() {
                let mut f = vec![0; u32::from_le_bytes(len) as usize];
                s.read_exact(&mut f).unwrap();
                let mut here = here.lock().unwrap();
                let b = if f[9..].first() == Some(&crate::moves::JSON) {
                    let said = match serde_json::from_slice(&f[10..]).unwrap() {
                        Ask::Mark { .. } => Said::Mark(
                            0,
                            here.phase
                                .clone()
                                .map(|phase| mv::Mark { phase, ..served() }),
                            Default::default(),
                        ),
                        Ask::Step(m) => {
                            here.step(m.step);
                            Said::Step(Ok(served()))
                        }
                        _ => Said::From(vec![]),
                    };
                    [vec![crate::moves::JSON], serde_json::to_vec(&said).unwrap()].concat()
                } else {
                    let said = match serde_json::from_slice(&f[9..]) {
                        Ok(Control::Tenant { command }) => {
                            let refused = here.takes(&command);
                            taken += 1;
                            // (its answer is lost)
                            if taken > most {
                                return;
                            }
                            ControlResp::Tenant { refused }
                        }
                        Ok(_) if here.odd => ControlResp::Tenant { refused: None },
                        Ok(c) => here.tenants.answer(&c, 1).unwrap(),
                        // (the hello)
                        Err(_) => ControlResp::Tenants { tenants: vec![] },
                    };
                    serde_json::to_vec(&said).unwrap()
                };
                let mut out = (b.len() as u32 + 9).to_le_bytes().to_vec();
                out.extend(&f[..9]);
                out.extend(b);
                s.write_all(&out).unwrap();
            }
        });
        let mut cell = Cell::new(vec![at], "t".into());
        cell.patience = std::time::Duration::ZERO;
        cell
    }

    /// An archive of these tenants and nothing else.
    fn archive_of(tenants: Vec<Command>) -> (tempfile::TempDir, ObjectStoreConfig) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        let state = State {
            tenants,
            ..State::default()
        };
        std::fs::write(dir.path().join("run/1-5-0-1.state"), state.encode()).unwrap();
        let url = format!("file://{}", dir.path().display());
        let from = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        (dir, from)
    }

    fn all_of(commands: Vec<Command>) -> Owners {
        let mut t = Fake::default();
        for c in commands {
            t.takes(&c);
        }
        t.tenants
    }

    proptest! {
        /// Why: a tenant's clients go on with the keys they have, and one that was revoked opens nothing.
        /// So however often a restore dies, and is run again, leaving out others too, the cell opens
        /// with the tenants of the archive that are not left out, each as it was. Where somebody made
        /// others meanwhile, it says so and does not open; or opens with the archive's all the same.
        #[test]
        fn a_cell_opens_with_the_archives_tenants_or_does_not(
            was in prop::collection::vec(command(), 0..24),
            meanwhile in prop::collection::vec(command(), 0..3),
            runs in prop::collection::vec((0usize..8, any::<bool>()), 0..4),
            leaves in any::<bool>(),
        ) {
            let lost = all_of(was).tenants();
            let (_dir, from) = archive_of(lost.clone());
            let a = |c: &&Command| c.tenant() == Some("a");
            let says = |leaves: bool| Says {
                elsewhere: if leaves { vec!["a".into()] } else { vec![] },
                ..Says::default()
            };
            let made = !all_of(meanwhile.clone()).save().is_empty();
            let here = Arc::new(Mutex::new(Fake { meanwhile, ..Fake::default() }));
            let opened = |here: &Mutex<Fake>| matches!(here.lock().unwrap().phase, Some(Phase::Serves { .. }));
            let mut leaves = leaves;
            for (most, then) in runs {
                let _ = restore(&from, &mut serves(&here, most), &says(then));
                if opened(&here) {
                    leaves = then;
                    break;
                }
            }
            if !opened(&here) {
                let got = restore(&from, &mut serves(&here, usize::MAX), &says(leaves));
                prop_assert_eq!(got.is_ok(), opened(&here));
                prop_assert!(made || got.is_ok(), "{:?}", got);
            }
            if opened(&here) {
                let want: Vec<Command> = lost.iter().filter(|c| !(leaves && a(c))).cloned().collect();
                let got = here.lock().unwrap().tenants.tenants();
                let live = |t: &[Command]| -> Vec<Command> { t.iter().flat_map(live).cloned().collect() };
                prop_assert!(lost.is_empty() || live(&got) == live(&want), "{:?}", got);
                prop_assert!(made || got == want, "{:?}", got);
            }
        }

        /// Why: a cell refuses a command that is too large, and a tenant may have thousands of revoked keys.
        /// Its class is never sent without its create, which only a new tenant takes: sent late, it
        /// would undo what an operator set.
        #[test]
        fn a_tenants_commands_are_cut_where_each_part_can_be_taken_alone(
            revoked in 0usize..40, live in 0usize..20,
        ) {
            let id = || String::from("a");
            let issue = |n: usize| Command::IssueKey {
                tenant: id(), key: format!("k{n}"), digest: [255; 32], read: true, write: true, expires_ms: None,
            };
            let mut commands = vec![Command::CreateTenant { id: id() }];
            for n in 0..revoked {
                commands.extend([issue(n), Command::RevokeKey { tenant: id(), key: format!("k{n}") }]);
            }
            commands.extend((revoked..revoked + live).map(issue));
            commands.push(Command::SetClass { tenant: id(), class: Default::default() });
            let parts = cut(&Command::Restore { commands: commands.clone() });
            let made = matches!(&parts[0][..], [Command::CreateTenant { .. }, Command::SetClass { .. }, ..]);
            prop_assert!(made);
            let class = commands.pop().unwrap();
            commands.insert(1, class);
            prop_assert_eq!(parts.concat(), commands);
            for (i, p) in parts.iter().enumerate() {
                let len = serde_json::to_vec(p).unwrap().len();
                // (the last has the keys that are live together, in one)
                let more = if i + 1 == parts.len() { 300 * (live + 1) } else { 300 };
                prop_assert!(len < GIVES + more, "{}", len);
                let key = matches!(p[0], Command::IssueKey { .. });
                prop_assert!(i == 0 || key);
            }
            // (no cut too early: a part and the key that began the next were past a command's size)
            let size = |c: &Command| serde_json::to_vec(c).unwrap().len();
            for two in parts.windows(2) {
                prop_assert!(two[0].iter().map(size).sum::<usize>() + size(&two[1][0]) > GIVES);
            }
            // (the keys that are live are in one part, taken as one)
            let lives = |p: &&Vec<Command>| p.iter().any(|c| matches!(c,
                Command::IssueKey { key, .. } if key[1..].parse::<usize>().unwrap() >= revoked));
            prop_assert!(parts.iter().filter(lives).count() <= 1);
        }
    }

    fn served() -> mv::Mark {
        mv::Mark {
            prefixes: vec![String::new()],
            token: TOKEN,
            phase: Phase::Serves { born: 0 },
        }
    }

    /// Why: a cell takes no batch after rows, so a restore that was cut off there sends none when it is
    /// run again.
    #[test]
    fn a_run_again_after_rows_sends_no_batch() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        let row = Row {
            forgot: false,
            whole: false,
            tier: false,
            name: "s".into(),
            aged: Default::default(),
            floor: 0,
            newest: (1, 1),
            logs: vec![],
            own: None,
        };
        let state = State {
            page: Page {
                rows: vec![row],
                ..Page::default()
            },
            ..State::default()
        };
        std::fs::write(dir.path().join("run/1-5-0-1.state"), state.encode()).unwrap();
        let url = format!("file://{}", dir.path().display());
        let from = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        let mut mark = served();
        mark.phase = Phase::Import {
            src: (0, 0),
            rows: String::new(),
            whole: true,
        };
        let mut cell = answers(Err(mv::Why::Phase), Some(mark));
        restore(&from, &mut cell, &Says::default()).unwrap();
    }

    /// What `restore` says of an archive of one mark of the tenant "a", into an empty cell.
    fn refused(phase: Phase, says: Says) -> String {
        refused_into(None, phase, says)
    }

    fn refused_into(there: Option<mv::Mark>, phase: Phase, says: Says) -> String {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        let mark = mv::Mark {
            prefixes: vec!["a/".into()],
            token: 7,
            phase,
        };
        let state = State {
            marks: [("a".to_string(), mark)].into(),
            ..State::default()
        };
        std::fs::write(dir.path().join("run/1-5-0-1.state"), state.encode()).unwrap();
        let url = format!("file://{}", dir.path().display());
        let from = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        let mut cell = answers(Ok(served()), there);
        restore(&from, &mut cell, &says).map_or_else(|e| e.to_string(), |_| String::new())
    }

    /// The state that `refused_into` stores, its one mark in `phase`.
    fn of_a(phase: Phase) -> State {
        let mark = mv::Mark {
            prefixes: vec!["a/".into()],
            token: 7,
            phase,
        };
        State {
            marks: [("a".to_string(), mark)].into(),
            ..State::default()
        }
    }

    /// Why: somebody makes a tenant that the archive has while the cell is copied to. With another class or
    /// key the archive's would be lost and nobody told: its clients locked out, or its limits gone.
    #[test]
    fn a_tenant_made_meanwhile_is_not_taken_for_the_archives() {
        let create = || Command::CreateTenant { id: "a".into() };
        let issue = |digest| Command::IssueKey {
            tenant: "a".into(),
            key: "k".into(),
            digest: [digest; 32],
            read: true,
            write: true,
            expires_ms: None,
        };
        let class = Command::SetClass {
            tenant: "a".into(),
            class: leader0_wire::control::Class {
                append_bytes_per_s: Some(9),
                ..Default::default()
            },
        };
        let lost = all_of(vec![create(), issue(1), class.clone()]).tenants();
        let (_dir, from) = archive_of(lost);
        for (meanwhile, same) in [
            (vec![create()], false),
            (vec![create(), issue(2), class.clone()], false),
            (vec![create(), issue(1)], false),
            (vec![create(), issue(1), class], true),
            (vec![Command::CreateTenant { id: "b".into() }], false),
        ] {
            let here = Arc::new(Mutex::new(Fake {
                meanwhile: meanwhile.clone(),
                ..Fake::default()
            }));
            let got = restore(&from, &mut serves(&here, usize::MAX), &Says::default());
            assert_eq!(got.is_ok(), same, "{meanwhile:?}");
            let phase = here.lock().unwrap().phase.clone();
            assert_eq!(matches!(phase, Some(Phase::Serves { .. })), same);
            if let Err(e) = got {
                assert!(format!("{e:#}").contains("Somebody made tenants"), "{e:#}");
            }
        }
    }

    /// Why: a cell refuses what its configs or its room do not allow. An operator in an outage is to be
    /// told which tenant and why, of a full state how to go on, and the cell is not to open without it.
    #[test]
    fn a_tenant_that_the_cell_refuses_keeps_it_shut() {
        let tier = leader0_wire::control::Class {
            tier: true,
            ..Default::default()
        };
        let commands = vec![
            Command::CreateTenant { id: "a".into() },
            Command::SetClass {
                tenant: "a".into(),
                class: tier,
            },
        ];
        let (_dir, from) = archive_of(vec![Command::Restore { commands }]);
        let here = Arc::new(Mutex::new(Fake::default()));
        let got = restore(&from, &mut serves(&here, usize::MAX), &Says::default());
        let why = format!("{:#}", got.unwrap_err());
        assert!(why.contains("tenant a: refused: a tier class"), "{why}");
        let phase = here.lock().unwrap().phase.clone();
        assert!(matches!(phase, Some(Phase::Import { .. })));
        // (nor where it does not say whom it has)
        let (_dir, from) =
            archive_of(all_of(vec![Command::CreateTenant { id: "a".into() }]).tenants());
        let here = Arc::new(Mutex::new(Fake {
            odd: true,
            ..Fake::default()
        }));
        assert!(restore(&from, &mut serves(&here, usize::MAX), &Says::default()).is_err());
        let phase = here.lock().unwrap().phase.clone();
        assert!(matches!(phase, Some(Phase::Import { .. })));
        assert!(own(&Command::CreateTenant { id: "a".into() }).is_empty());
        assert!(says_no("the state is full: delete a tenant").contains("`audit` to false"));
    }

    /// Why: a tenant may have keys and no stream yet. Left out by name, it is one that the archive has,
    /// and another cell's: this one is to refuse it, and gets none of its keys.
    #[test]
    fn a_tenant_with_no_stream_can_be_left_out() {
        let made = |id: &str| Command::Restore {
            commands: vec![Command::CreateTenant { id: id.into() }],
        };
        let state = State {
            tenants: vec![made("a"), made("b")],
            ..State::default()
        };
        assert!(has_of(&state, "a") && !has_of(&state, "c"));
        // (a stream of its routes, or a reader's position of one of its streams, is the tenant's too)
        let row = |name: &str| Row {
            name: name.into(),
            aged: Default::default(),
            floor: 0,
            newest: (0, 0),
            logs: vec![],
            own: None,
            forgot: false,
            whole: false,
            tier: false,
        };
        let mut streams = State::default();
        streams.page.rows = vec![row("_route/c/x"), row("cc/x")];
        let kept = Default::default();
        streams.page.positions = vec![(("g".into(), "d/y".into()), (kept, 0))];
        assert!(has_of(&streams, "c") && has_of(&streams, "d"));
        assert!(!has_of(&streams, "x") && !has_of(&streams, "route"));
        let left = [String::from("a")];
        assert_eq!(marked(&state, &left, &[]), ["a"]);
        let (state, ..) = bucket::restorable(state, vec![], &left, &[]).unwrap();
        assert_eq!(state.tenants, [made("b")]);
    }

    /// Why: a stay is what was restored from: one of another archive is not completed from this.
    #[test]
    fn a_cell_opened_from_another_archive_is_not_completed() {
        let why = refused_into(Some(served()), Phase::Serves { born: 3 }, Says::default());
        assert!(why.contains("another archive"), "{why}");
    }

    /// Why: a tenant that the cell serves (it moved here since, or an earlier run restored it)
    /// reported as left out would be served elsewhere too.
    #[test]
    fn a_tenant_the_opened_cell_serves_is_not_left_out_after() {
        let phase = Phase::Serves { born: 3 };
        let mut there = served();
        there.phase = Phase::Serves {
            born: stay(&of_a(phase.clone())),
        };
        let says = Says {
            typed: vec!["a".into()],
            ..Says::default()
        };
        let why = refused_into(Some(there), phase, says);
        assert!(why.contains("this cell serves a"), "{why}");
    }

    /// Why: what is left out is marked in the one entry that opens the cell. With a mark for every
    /// tenant of a directory that entry would be too large, and the cell would never open.
    #[test]
    fn only_tenants_of_the_archive_or_of_this_cell_are_marked() {
        let archive = of_a(Phase::Gone);
        let mut left: Vec<String> = (0..10_000).map(|i| format!("elsewhere-{i}")).collect();
        left.extend(["a".into(), "came".into()]);
        assert_eq!(marked(&archive, &left, &["came".into()]), ["a", "came"]);
    }

    /// Why: a restored cell's stay is what a run that completes it, or records what is whole, is
    /// held to: the archive that filled it.
    #[test]
    fn a_restores_stay_is_its_archive() {
        let archive = |names: &[&str]| State {
            page: Page {
                rows: names
                    .iter()
                    .map(|name| Row {
                        forgot: false,
                        whole: false,
                        tier: false,
                        aged: Default::default(),
                        name: name.to_string(),
                        floor: 0,
                        newest: (0, 0),
                        logs: vec![],
                        own: None,
                    })
                    .collect(),
                ..Page::default()
            },
            ..State::default()
        };
        assert_eq!(stay(&archive(&["a/x"])), stay(&archive(&["a/x"])));
        // (never 0, which is a stay that nobody noted)
        for i in 0..16 {
            assert_eq!(stay(&archive(&[&format!("{i}/x")])) & 1, 1);
        }
        assert_ne!(stay(&archive(&["a/x"])), stay(&archive(&["a/x", "b/x"])));
    }

    /// Why: what a cell stored while it was being restored into is a part of another cell.
    #[test]
    fn an_archive_of_a_restore_that_never_opened_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        let mut mark = served();
        mark.phase = Phase::Import {
            src: (0, 0),
            rows: String::new(),
            whole: false,
        };
        let state = State {
            marks: [(String::new(), mark)].into(),
            ..State::default()
        };
        std::fs::write(dir.path().join("run/1-5-0-1.state"), state.encode()).unwrap();
        let url = format!("file://{}", dir.path().display());
        let from = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        let why = restore(&from, &mut answers(Ok(served()), None), &Says::default());
        assert!(why.unwrap_err().to_string().contains("never opened"));
    }

    /// Why: a tenant that moved here and is kept may be retired where it was, which deletes that
    /// copy. An open mark of an earlier stay says nothing of what came with this one.
    #[test]
    fn an_earlier_stays_mark_is_not_the_whole_tenant() {
        let says = |born| Says {
            homed: vec!["a".into()],
            came: vec![("a".into(), born)],
            ..Says::default()
        };
        assert_eq!(refused(Phase::Serves { born: 3 }, says(3)), "");
        // (a stay that nobody noted is no stay that the mark could be of)
        let why = refused(Phase::Serves { born: 3 }, says(0));
        assert!(why.contains("a moved here"), "{why}");
        let why = refused(Phase::Serves { born: 3 }, says(7));
        assert!(why.contains("a moved here"), "{why}");
    }

    /// Why: left out for a mark of the archive while the directory sends its clients here, a
    /// tenant would be served by no cell.
    #[test]
    fn a_tenant_the_directory_has_here_is_not_left_out_unsaid() {
        let phase = Phase::Import {
            src: (1, 1),
            rows: String::new(),
            whole: false,
        };
        let says = |typed: &[&str]| Says {
            homed: vec!["a".into()],
            elsewhere: typed.iter().map(|t| t.to_string()).collect(),
            ..Says::default()
        };
        let why = refused(phase.clone(), says(&[]));
        assert!(
            why.contains("`--leave a`") && why.contains("no cell serves a"),
            "{why}"
        );
        assert_eq!(refused(phase, says(&["a"])), "");
    }

    /// A cell of one node that says of each thing asked what `said` does.
    fn says(mut said: impl FnMut(Asked) -> Vec<u8> + Send + 'static) -> Cell {
        use std::io::{Read, Write};
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = l.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            let mut s = l.accept().unwrap().0;
            let mut len = [0; 4];
            while s.read_exact(&mut len).is_ok() {
                let mut f = vec![0; u32::from_le_bytes(len) as usize];
                s.read_exact(&mut f).unwrap();
                let body = &f[9..];
                let b = match body.first() {
                    _ if f[0] == Kind::Control as u8 => said(Asked::Command),
                    Some(&BATCHES) => said(Asked::Batches),
                    Some(&crate::moves::JSON) => {
                        said(Asked::Of(serde_json::from_slice(&body[1..]).unwrap()))
                    }
                    _ => vec![],
                };
                let mut out = (b.len() as u32 + 9).to_le_bytes().to_vec();
                out.extend(&f[..9]);
                out.extend(b);
                s.write_all(&out).unwrap();
            }
        });
        Cell::new(vec![at], "t".into())
    }

    enum Asked {
        Of(Ask),
        Batches,
        Command,
    }

    fn json(said: &Said) -> Vec<u8> {
        let mut b = vec![crate::moves::JSON];
        b.extend(serde_json::to_vec(said).unwrap());
        b
    }

    /// A cell that holds nothing: every chunk is answered with `answer`, every mark with `mark`,
    /// and a command is refused with `refused`.
    fn answering(
        answer: Result<mv::Mark, mv::Why>,
        mark: Option<mv::Mark>,
        refused: Option<&'static str>,
    ) -> Cell {
        says(move |asked| match asked {
            Asked::Command => serde_json::to_vec(&ControlResp::Tenant {
                refused: refused.map(String::from),
            })
            .unwrap(),
            Asked::Batches => json(&Said::Step(answer.clone())),
            Asked::Of(Ask::Mark { .. }) => json(&Said::Mark(0, mark.clone(), 1 << 22)),
            Asked::Of(Ask::Step(_)) => json(&Said::Step(Ok(served()))),
            Asked::Of(_) => json(&Said::From(vec![(0, 0)])),
        })
    }

    fn answers(answer: Result<mv::Mark, mv::Why>, mark: Option<mv::Mark>) -> Cell {
        answering(answer, mark, None)
    }

    /// Restores an archive of `state` into `cell`.
    fn restored(state: &State, cell: &mut Cell, says: &Says) -> Result<Restored> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("run")).unwrap();
        std::fs::write(dir.path().join("run/1-5-0-1.state"), state.encode()).unwrap();
        let url = format!("file://{}", dir.path().display());
        let from = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        restore(&from, cell, says)
    }

    /// Why: a tenant that moved here and that the cell does not serve after the run is recorded as
    /// not whole, or `retire` deletes the only good copy. It is named once.
    #[test]
    fn a_tenant_that_came_and_is_not_served_is_reported_left_out() {
        let state = of_a(Phase::Serves { born: 3 });
        let mut held = served();
        held.phase = Phase::Import {
            src: (0, 0),
            rows: String::new(),
            whole: true,
        };
        let says = |typed: &[&str]| Says {
            typed: typed.iter().map(|t| t.to_string()).collect(),
            came: vec![("a".into(), 3)],
            ..Says::default()
        };
        for typed in [&[][..], &["a"]] {
            let mut cell = answers(Ok(served()), Some(held.clone()));
            let got = restored(&state, &mut cell, &says(typed)).unwrap();
            assert_eq!(got.left, ["a"], "{typed:?}");
        }
    }

    /// Why: the ids of deleted tenants are taken again in the cell. A run before this one did it
    /// for some; any other refusal stops the run before the cell opens.
    #[test]
    fn a_deleted_tenants_id_is_taken_once() {
        let state = State {
            deleted: ["d".to_string()].into(),
            ..State::default()
        };
        let run = |refused| {
            let mut cell = answering(Ok(served()), None, refused);
            restored(&state, &mut cell, &Says::default()).map_err(|e| e.to_string())
        };
        assert!(run(None).is_ok());
        assert!(run(Some("tenant d was deleted")).is_ok());
        assert_eq!(
            run(Some("no room")).unwrap_err(),
            "tenant d: refused: no room"
        );
    }

    /// Why: `retire` deletes the copy that the tenant left. A mark in the target that does not
    /// serve it is not overruled by the restored cell's one mark, which serves it where the target
    /// has none of its own (and is the cell restored); a source with a mark is retired though it
    /// has no stream, and one with neither was made again since, and has nothing to retire.
    #[test]
    fn a_source_is_retired_only_for_a_tenant_that_is_open() {
        let run = |there: Option<Phase>, whole, src_marked: bool| {
            let mark = |phase| {
                Some(mv::Mark {
                    prefixes: vec!["t/".into()],
                    token: TOKEN,
                    phase,
                })
            };
            let steps = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let asked = steps.clone();
            let src = says(move |a| match a {
                Asked::Of(Ask::Mark { .. }) => {
                    let m = mark(Phase::Closed { born: 1 }).filter(|_| src_marked);
                    json(&Said::Mark(1, m, 1 << 22))
                }
                Asked::Of(Ask::Step(_)) => {
                    asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    json(&Said::Step(Ok(served())))
                }
                _ => json(&Said::List(vec![])),
            });
            let dst = says(move |a| match a {
                Asked::Of(Ask::Mark { tenant }) if tenant.is_empty() => {
                    json(&Said::Mark(9, mark(Phase::Serves { born: 1 }), 1 << 22))
                }
                Asked::Of(Ask::Mark { .. }) => {
                    json(&Said::Mark(9, there.clone().and_then(mark), 1 << 22))
                }
                _ => json(&Said::Stored(0, None)),
            });
            let mut told = |_: &str| Ok(());
            let mut m = crate::mover::Mover {
                tenant: "t".into(),
                prefixes: vec!["t/".into()],
                token: TOKEN,
                src,
                dst,
                told: &mut told,
            };
            let done = m.retire(whole, std::time::Duration::ZERO).is_ok();
            (done, steps.load(std::sync::atomic::Ordering::SeqCst))
        };
        let serves = Some(Phase::Serves { born: 1 });
        assert_eq!(run(serves.clone(), 0, true), (true, 1));
        let held = Phase::Import {
            src: (0, 0),
            rows: String::new(),
            whole: true,
        };
        assert_eq!(run(Some(held), 9, true), (false, 0));
        assert_eq!(run(None, 9, true), (true, 1));
        assert_eq!(run(None, 8, true), (false, 0));
        assert_eq!(run(None, 0, true), (false, 0));
        assert_eq!(run(serves, 0, false), (true, 0));
    }

    /// Why: a page is one entry of the log: it takes as many names as fit, the positions that are
    /// read of them counted.
    #[test]
    fn a_page_takes_what_fits_and_no_more() {
        let row = |name: &str, writer: usize| Row {
            forgot: false,
            whole: false,
            tier: false,
            name: name.into(),
            floor: 0,
            newest: (0, 0),
            own: None,
            aged: Default::default(),
            logs: vec![RowLog {
                writer: "w".repeat(writer),
                epoch: 1,
                start: 0,
                next: 1,
                last: (0, 0),
                held: Default::default(),
            }],
        };
        let size = |r: &Row| serde_json::to_vec(r).unwrap().len();
        let paged = |rows: Vec<Row>, positions| {
            let page = Page {
                rows,
                positions,
                ..Page::default()
            };
            pages(page, 0, PAGE).len()
        };
        // (two rows that fill a page to the byte are one, a byte more are two)
        let a = row("a", 1);
        let fill = 1 + PAGE - size(&a) - size(&row("b", 1));
        assert_eq!(paged(vec![a.clone(), row("b", fill)], vec![]), 1);
        assert_eq!(paged(vec![a.clone(), row("b", fill + 1)], vec![]), 2);
        // (a position of `a` takes the room that `b` had)
        let read = vec![(("g".to_string(), "a".to_string()), Default::default())];
        assert_eq!(paged(vec![a, row("b", fill)], read), 2);
    }

    /// Why: what a new cell takes in an entry is far more than a page here: the rows go in one, not
    /// an entry each. And a producer of before the restore is refused past a gap from now on.
    #[test]
    fn a_large_cell_takes_the_rows_in_a_page_that_says_until_when_a_gap_is_refused() {
        let row = |name: &str| Row {
            forgot: false,
            whole: false,
            tier: false,
            name: name.into(),
            aged: Default::default(),
            floor: 0,
            newest: (0, 0),
            logs: vec![],
            own: None,
        };
        let state = State {
            page: Page {
                rows: vec![row("a"), row("b")],
                ..Page::default()
            },
            ..State::default()
        };
        let pages = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let sent = pages.clone();
        let mut cell = says(move |asked| match asked {
            Asked::Of(Ask::Mark { .. }) => json(&Said::Mark(0, None, 1 << 22)),
            Asked::Of(Ask::Step(m)) => {
                if let Step::Rows(p) = m.step {
                    sent.lock().unwrap().push(p);
                }
                json(&Said::Step(Ok(served())))
            }
            _ => json(&Said::From(vec![(0, 0); 2])),
        });
        let before = crate::node::wall() * 1_000_000;
        restored(&state, &mut cell, &Says::default()).unwrap();
        let pages = pages.lock().unwrap();
        assert_eq!(pages.len(), 1, "{pages:?}");
        assert!(pages[0].again > before, "{pages:?}");
    }

    /// Why: an operator reads what was restored, and, of a refusal, which stream and why.
    #[test]
    fn a_restore_counts_what_it_sent_and_says_what_was_refused() {
        let row = |name: &str, newest| Row {
            forgot: false,
            whole: false,
            tier: false,
            name: name.into(),
            aged: Default::default(),
            floor: 0,
            newest,
            own: None,
            logs: vec![RowLog {
                writer: "w".into(),
                epoch: 1,
                start: 0,
                next: 2,
                last: (0, 0),
                held: Default::default(),
            }],
        };
        let state = State {
            page: Page {
                rows: vec![row("s", (0, 0))],
                ..Page::default()
            },
            ..State::default()
        };
        let batches = vec![(batch("w", 0), 0), (batch("w", 1), 1)];
        let run = |answer, restored: &mut Restored| {
            send(
                &mut answers(answer, None),
                &state,
                batches.clone(),
                restored,
                CHUNK,
            )
        };
        let mark = mv::Mark {
            prefixes: vec![String::new()],
            token: TOKEN,
            phase: Phase::Serves { born: 0 },
        };
        let mut got = Restored::default();
        run(Ok(mark), &mut got).unwrap();
        assert_eq!((got.streams, got.batches), (1, 2));
        let refused = run(Err(mv::Why::Phase), &mut Restored::default()).unwrap_err();
        assert_eq!(
            format!("{refused:#}"),
            "s: refused: the cell is not at that step"
        );
        // (a run again sends nothing of what the cell has already)
        let mut has = says(|asked| match asked {
            Asked::Of(Ask::From { names }) => json(&Said::From(vec![(1, 0); names.len()])),
            Asked::Batches => panic!("a part the cell has is sent again"),
            _ => vec![],
        });
        let mut got = Restored::default();
        send(&mut has, &state, batches.clone(), &mut got, CHUNK).unwrap();
        assert_eq!((got.streams, got.batches), (1, 2));
    }

    /// Why: a restore goes on from its hold only: a cell that refuses it, or answers another kind,
    /// has nothing of this run, and the run stops there, saying why.
    #[test]
    fn a_hold_that_the_cell_refuses_or_does_not_answer_stops_the_run() {
        for (answer, want) in [
            (
                Said::Step(Err(mv::Why::Older)),
                "the cell refuses: a later run was here",
            ),
            (Said::From(vec![]), "not what was asked"),
        ] {
            let mut cell = says(move |asked| match asked {
                Asked::Of(Ask::Step(_)) => json(&answer),
                _ => panic!("asked past its hold"),
            });
            let mut got = Restored::default();
            let e = fill(&mut cell, State::default(), vec![], &mut got, 0, CHUNK).unwrap_err();
            assert_eq!(format!("{e:#}"), want);
        }
    }

    /// Why: a node of this build answers each ask with its own kind. A cell that answers another
    /// (of another build) is not one a restore goes on with: each ask says so, never takes the
    /// answer for one it can read.
    #[test]
    fn each_ask_refuses_an_answer_of_another_kind() {
        let odd = |asked: Asked| match asked {
            Asked::Command => {
                serde_json::to_vec(&ControlResp::Suspended { refused: None }).unwrap()
            }
            Asked::Of(Ask::Mark { .. }) => json(&Said::From(vec![])),
            Asked::Of(_) | Asked::Batches => json(&Said::Mark(0, None, 1 << 22)),
        };
        let not = |e: anyhow::Error| assert_eq!(format!("{e:#}"), "not what was asked");
        let tenant = Command::CreateTenant { id: "a".into() };
        not(says(odd).command(tenant).unwrap_err());
        not(crate::mover::has(&mut says(odd), &["a/".into()]).unwrap_err());
        not(cell_of(&mut says(odd)).unwrap_err());
        not(mark(&mut says(odd), "a").unwrap_err());
        // (how far the cell has each stream, and what it said of a part sent)
        let row = Row {
            name: "s".into(),
            aged: Default::default(),
            floor: 0,
            newest: (0, 0),
            own: None,
            forgot: false,
            whole: false,
            tier: false,
            logs: vec![RowLog {
                writer: "w".into(),
                epoch: 1,
                start: 0,
                next: 1,
                last: (0, 0),
                held: Default::default(),
            }],
        };
        let state = State {
            page: Page {
                rows: vec![row],
                ..Page::default()
            },
            ..State::default()
        };
        let one = || vec![(batch("w", 0), 0)];
        let mut got = Restored::default();
        not(send(&mut says(odd), &state, one(), &mut got, CHUNK).unwrap_err());
        let sent = |asked: Asked| match asked {
            Asked::Of(Ask::From { names }) => json(&Said::From(vec![(0, 0); names.len()])),
            _ => json(&Said::From(vec![])),
        };
        not(send(&mut says(sent), &state, one(), &mut got, CHUNK).unwrap_err());
    }
}
