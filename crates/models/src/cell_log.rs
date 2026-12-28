//! One replicated log a cell (docs/proposals/cell.md; the engine is
//! `crates/cell`). Every write, delete, claim and retention drop of three nodes is an op of one
//! Raft log, and each node derives the rest from that order. The log is also where a batch's bytes
//! are, once. Five models, each with a switch a rule and a config that turns it off and must fail:
//!
//! - `Order`: how an entry gets its place, over crashes that lose what was not synced and disks
//!   that are lost whole. A request is read off the leader as it is, and an answer counts for ever
//!   once sent, a lost disk's too. A sync is one step, since the engine's loop writes in line:
//!   nothing it answers for changes while the write is under way (`Core::sync`). An engine that
//!   syncs beside its loop has to answer for what the write covered, never for what the log has
//!   by then: that breaks `OneOrder`, and is not modelled here.
//!   `OneOrder`: no two nodes commit different entries at one place. `NoLostAck`: an acknowledged
//!   write keeps its place. `NoPhantom`: so does one that was read. `Copies`: an ack for `c` copies
//!   is on `c` disks, or was on one lost since. `ReadsAcked`: a barrier's reader, and one told it
//!   is at the end, sees every write acknowledged before it.
//!   - `synced_only`: a node answers for entries once they are on its disk, the leader's own too.
//!   - `vote_synced`: and for a vote likewise.
//!   - `asks_synced`: a candidate's own vote is on its disk before it asks for others' (off: it may
//!     lead, forget the term in a crash, and lead it again).
//!   - `own_term`: a leader counts copies of its own term's entries alone (Raft §5.4.2).
//!   - `up_to_date`: a node votes for a log at least as new as its own.
//!   - `ack_committed`: a client is answered after the entry is applied (off: after the leader's
//!     own sync).
//!   - `ack_copies`: and once as many nodes answered as the client asked for.
//!   - `counts_new`: none of them a disk that the leader knows to be lost: its old id answered, and
//!     holds nothing (`Core::stands`).
//!   - `told_new`: nor one that a follower knows to be, which answers its own clients by how far
//!     the leader told it every member's disk has the log (`Core::copies`).
//!   - `barrier_quorum`: a barrier takes the leader's commit once a majority still follows it.
//!   - `barrier_term`: and once it has committed in its own term.
//!   - `read_committed`: a read sees applied entries alone.
//!   - `whole_tail`: a node tells a reader there is nothing more only when it has applied all of
//!     its log. An SDK reader is at the end when two nodes said so, one after the other, and an
//!     acknowledged write is in the log of one of any two, applied there or not.
//!   - `blank_silent`: nor does a node say so while its new id is no voter.
//!   - `first_barrier`: a node that starts shows a reader nothing till it has applied all that was
//!     committed when it asked the leader (off: all of its own log, and what it showed may have
//!     been on others' disks alone). `NotBack`: what a node showed, it shows ever after: a delete
//!     that was seen stays seen. Of one node: another may be behind it.
//!   - `new_name`: a node that lost its disk comes back under another Raft id, and votes only once
//!     an entry of the log has put that id in the old one's place.
//!   - `form_needs_all`: blank nodes form a new cell only when every node is blank.
//!   - `copy_behind`: a member takes another's files for its log only if its own log does not reach
//!     what they hold (off: whenever it has applied less: it drops entries it answered for).
//!   - `copy_own_vote`: it keeps its own vote when it does.
//! - `Decide`: what an entry does is decided as it is applied, from the entries before it, never
//!   where a request arrives. Two nodes take requests, each behind the order by any amount, and
//!   every request may be sent twice. An owner's batch is (its claim's epoch, a sequence number),
//!   and the numbers go on from one owner to the next. `OneContent`: a batch identity has one
//!   content, stored once, and an acknowledged one is there. `DeletedStays`, `OneOwner`: nothing
//!   of a deleted epoch or an earlier claim is taken after the delete or the claim. `NoGap`: a
//!   writer's batches, and a stream's owners' together, show in sequence. `AckedShows`: no
//!   acknowledged batch waits at a gap that nothing can fill any more. `LastAgain`: an owner that
//!   sends its last batch again is told it is stored, while its claim stands. (After a newer claim
//!   the same retry is refused as fenced, stored or not, and an older batch of the owner's as not
//!   the next: both are meant.)
//!   - `decide`, `fence`, `claim_older`: the identity, the delete's epoch floor and the claim are
//!     checked at apply (off: at the node that takes the request).
//!   - `claim_newer`: a batch under a claim that no entry before it made is refused.
//!   - `writer_newer`: a batch of a writer that has a newer epoch in the stream is refused.
//!   - `in_turn`: an owner's batch is refused unless it is the stream's next (off: held past a gap,
//!     it shows after the next owner's first, or never).
//!   - `last_again`: but for the last one, sent again.
//!   - `hold`: a batch past a gap of its writer shows once the gap is filled.
//!     `OneDelete`: an acknowledged batch is gone only by a delete that came after it.
//!   - `once`: a node gives a delete to a leader once; when the leader changes, whoever asked is told
//!     that it is not known (`Core::give`; off: the second takes what was written after the first,
//!     for a delete takes the newest epoch there is).
//!   - `in_line`: of what one connection sends, a delete is not logged after what came later (`Core::give`,
//!     which has a drop alone go before what waits for room; off: a delete takes an acknowledged batch
//!     that was sent after it).
//!   - `by_owner`: an owner's delete is refused after a newer claim (`Table::delete`).
//! - `Files`: snapshots of the table, retention, a node that takes a copy of another's files, and
//!   a reader's feed. A crash leaves what is on disk, and a restart replays the log after the
//!   newest snapshot. A snapshot is made off the loop, and there whole or not at all (a rename;
//!   its index, placed first, is removed at a start that finds no snapshot of it). Where a node
//!   ends an index's segment is its own affair: here any node seals at any entry, so no rule asks
//!   for the same cuts. An entry is applied from the node's own disk alone.
//!   `Held`: a node has every entry its table says is there, and all after its snapshot, after a
//!   crash too. `SameFiles`: two tables at one entry say the same. `NeverBack`: a node's log is
//!   never replaced by a shorter one. `NoSilentGap`: a reader is told of what it did not get.
//!   - `drop_by_log`: retention's drop is an entry (off: each node's own).
//!   - `drop_sealed`: a node unlinks what the drop in its newest snapshot on disk covers (off: the
//!     drop it applied, if a snapshot is past it: after a crash its table has entries it has not).
//!     It keeps the log after the snapshot too: a drop is of entries before its own.
//!   - `newer_only`: a node takes a copy only if it goes past its own log.
//!   - `sender_newest`: the sender's snapshot is still its newest once it knows where its log
//!     begins, or the copy is begun anew.
//!   - `no_holes`: and so if an entry after that place goes while it is sent.
//!   - `taker_still`: the taker does nothing else from its asking to its switch.
//!   - `whole_first`: its own files go only once the copy is whole on its disk.
//!   - `switch_again`: a switch that a crash cut short is finished before the node opens.
//!   - `say_gone`: a reader behind retention is told so.
//!   - `live_at_end`: a feed goes live where its reader has read all that is applied.
//!   - `overflow_reads`: a feed that overflows reads on from its reader's place.
//! - `Clock`: retention by age goes by the middle of the nodes' clocks, with one of them wrong. A leader
//!   knows the others' from what they say, as long as it runs. `Aged`: nothing goes before its time.
//!   `NotAhead`: a leader that has heard every clock stamps nothing in the future. `Goes`: what such a
//!   one stamped goes when it is due, whatever a guess before it said.
//!   - `drop_middle`: the leader does not drop by its own clock.
//!   - `stamp_middle`: nor says by its own when an entry was accepted.
//!   - `unheard_worst`: a clock not heard counts as any (off: the ones heard decide alone).
//!   - `runs_on`: a clock heard runs on, though its node says no more.
//!   - `counts_sleep`: and while the machine sleeps.
//!   - `forgets`: for some seconds; from then on it is as one not heard. (One clock goes wrong no sooner
//!     than that after another was put right.)
//!   - `stamp_afresh`: an entry's time is the clocks' alone, though the one before it says a later.
//!   - `drop_through`: an entry that is past its age takes all before it with it.
//! - `Keep`: what one stream keeps past the log's cap: its newest batches, as many as the last drop
//!   says. So the table says which they are, the same on every node, and no node looks for them
//!   first. Each node puts them in a file of its own before its log lets go of them, and may
//!   crash at any step. `Kept`: a node's table has what the stream keeps. `NoHole`: and every
//!   batch after the first that is seen. `Readable`: what the table shows is on the node's disk,
//!   from a restart's first entry on. `NoBack`: a batch that is gone, by retention or a delete,
//!   stays gone. `ReadsKept`: a read begun before the drop gets what is kept too. (Copying these
//!   batches forward as entries was built first and given up: a copy has a new place in the log,
//!   and what is dropped, and the order of what is read, go by place.)
//!   `AtMost`: and no stream shows more than its class lets it have, in the log or past it, nor
//!   a batch past its age.
//!   `Pinned`: an owner's newest checkpoint and what came after it outlive the class's limits.
//!   - `pin_since`: but not once the stream was in no class: what went then stays gone.
//!   - `raised_for_new`: a higher limit is for the entries after it; those before keep theirs.
//!   - `capped_in_log`: a stream's limit counts what the log still has of it too.
//!   - `floors_rise`: an age is a time that all before are gone from, and it never goes back,
//!     though a class is given a longer one.
//!   - `never_back`: clocks go back at a new leader. By a little, a batch's time is the latest of its
//!     entry's and those before it, or one that is gone may have an older one before it that is not.
//!   - `takes_back`: by more, the times before it were wrong, for a leader may have stamped by a clock far
//!     ahead (`Clock`'s `stamp_afresh`): each counts as no later than this one. `Goes`: what was written
//!     before a right time that is past its age is gone, whatever a clock ahead said before.
//!   - `over_floor`: but no time is before an age that a drop took already.
//!   - `no_further`: nor before what was said. `NotSoon`: what is not past its age by the true time is there.
//!   - `asks_most`: a leader that has not heard of most clocks says no time before the last: its own may be
//!     the one that is behind.
//!   - `in_order`: a batch of another cell's counts as no earlier than the one before it, for what came first
//!     may have come with a time far ahead (`NoHole`).
//!   - `no_time`: an entry that no clock gave a time says nothing of those before it.
//!   - `not_ahead`: a drop's age is none that its own entry is past already: a clock ahead would
//!     take what is written next. `Shown`: a batch just written is seen.
//!   - `unlink_by_snap`: the log lets go only of what the newest snapshot, and its file, cover.
//!   - `paired`: a restart reads the file made with its snapshot, not one made since.
//!   - `log_then_old`: a reader looks in the log first, then in the file.
//! - `Hole`: a writer with several batches on their way, which the log has in another order than its
//!   own, and retention, which goes by the log's. `Kept`: a batch that readers saw, and whose own
//!   entry retention left, is read. `Told`: where a reader is taken past a batch, the node says that
//!   the writer's log begins after it. `Lost`: a batch that is shown has its bytes in the log still.
//!   - `by_shown`: a batch goes with the entry that showed it (off: with its own. Then the one
//!     before it may stay).
//!   - `after_last`: a read gives what comes after the last batch that is gone, and that is where
//!     the log begins (off: all there is, with nothing said of what is not). With `by_shown` it never
//!     has to: what is gone is a beginning. It is a switch for the two engines before this one.
//!   - `forgets`: a batch that is due while it waits is forgotten. Its writer, who has no answer, sends
//!     it again, and the log goes on. So a batch waits till a drop takes its entry at most, and is there
//!     for its age after that.
//!   - `at_shown`: a batch is acknowledged once readers can see it, and (`again_too`) one that is sent
//!     again while it waits is not answered `Duplicate`. `Waits`: none that was acknowledged is let go
//!     of before readers could see it.

use crate::checker::{Case, CheckResult, Model, check_safety};

// ---- Order ----

const NODES: usize = 3;
const LOG: usize = 3;
const WRITES: usize = 2;
/// An entry: `term << 3 | what`, `what` a write (1, 2) or `SWAP + n`: node `n`'s new id is a voter.
const SWAP: u8 = 4;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Raft {
    term: u8,
    /// Whom it voted for in `term`, from 1.
    vote: u8,
    log: [u8; LOG],
    len: u8,
}

impl Raft {
    fn log(&self) -> &[u8] {
        &self.log[..self.len as usize]
    }

    fn push(&mut self, what: u8) {
        self.log[self.len as usize] = self.term << 3 | what;
        self.len += 1;
    }

    /// The place of the first entry that is `what`, from 1.
    fn place(&self, what: u8) -> Option<u8> {
        let at = self.log().iter().position(|e| e & 7 == what)?;
        Some(at as u8 + 1)
    }

    /// (the last entry's term, the length): what `up_to_date` compares.
    fn newness(&self) -> (u8, u8) {
        (self.log().last().map_or(0, |e| e >> 3), self.len)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Role {
    #[default]
    Follower,
    Candidate,
    Leader,
}

/// What a node's disk is to the cell.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
enum Name {
    /// It goes by the id the cell was formed with.
    #[default]
    Member,
    /// Blank: it knows of no cell yet, though one may have been formed with its id.
    Unformed,
    /// Its disk was lost: blank, by a new id.
    New,
    /// By its new id, and it took a copy of another's files.
    Copied,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct Node {
    mem: Raft,
    disk: Raft,
    commit: u8,
    role: Role,
    /// How much of its log it has from this term's leader.
    agreed: u8,
    /// A candidate's votes, by bit.
    votes: u8,
    /// A leader's: how much each node answered for, by the id the leader knows it by: what a
    /// disk that is lost since answered still counts, and a new id begins at nothing.
    matched: [u8; NODES],
    /// A follower's: how much every member's disk has, as the leader told it (with `copies` of
    /// all nodes alone: a majority's is the commit).
    full: u8,
    name: Name,
    /// It started, and has passed no barrier since.
    fresh: bool,
}

impl Node {
    /// It is of the cell: Raft runs on it.
    fn open(&self) -> bool {
        matches!(self.name, Name::Member | Name::Copied)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
struct OrderState {
    nodes: [Node; NODES],
    /// The entries committed, by any node.
    chosen: [u8; LOG],
    chosen_len: u8,
    /// The place each write was acknowledged at, and read at; 0 for not.
    acked: [u8; WRITES],
    seen: [u8; WRITES],
    /// The nodes that told a reader "nothing more" without a write acknowledged by then, by bit.
    said: [u8; WRITES],
    /// The nodes that showed a reader a write (or a delete), by bit.
    shown: [u8; WRITES],
    crashes: u8,
    wipes: u8,
    broke: Option<&'static str>,
}

struct Order {
    terms: u8,
    entries: u8,
    crashes: u8,
    wipes: u8,
    /// The copies each write's client asks for.
    copies: u8,
    reads: bool,
    /// Readers ask for the end (off where another invariant names a rule's harm better).
    ends: bool,
    /// The same nodes are read again and again.
    again: bool,
    /// The cell is not formed yet.
    blank: bool,
    synced_only: bool,
    vote_synced: bool,
    asks_synced: bool,
    own_term: bool,
    up_to_date: bool,
    ack_committed: bool,
    ack_copies: bool,
    counts_new: bool,
    told_new: bool,
    barrier_quorum: bool,
    barrier_term: bool,
    read_committed: bool,
    whole_tail: bool,
    blank_silent: bool,
    first_barrier: bool,
    new_name: bool,
    form_needs_all: bool,
    copy_behind: bool,
    copy_own_vote: bool,
}

const ORDER: Order = Order {
    terms: 2,
    entries: 2,
    crashes: 1,
    wipes: 0,
    copies: 2,
    reads: false,
    ends: true,
    again: false,
    blank: false,
    synced_only: true,
    vote_synced: true,
    asks_synced: true,
    own_term: true,
    up_to_date: true,
    ack_committed: true,
    ack_copies: true,
    counts_new: true,
    told_new: true,
    barrier_quorum: true,
    barrier_term: true,
    read_committed: true,
    whole_tail: true,
    blank_silent: true,
    first_barrier: true,
    new_name: true,
    form_needs_all: true,
    copy_behind: true,
    copy_own_vote: true,
};

impl OrderState {
    /// Whether node `x`'s configuration has node `s` by the id it goes by now.
    fn counts(&self, x: usize, s: usize) -> bool {
        let n = &self.nodes[x];
        let swapped = n.mem.log[..n.commit as usize]
            .iter()
            .any(|e| e & 7 == SWAP + s as u8);
        matches!(self.nodes[s].name, Name::Member | Name::Unformed) || swapped
    }

    /// Whether `x` can send to `s`: a member it knows, that knows its cell.
    fn reaches(&self, x: usize, s: usize) -> bool {
        self.nodes[s].open() && self.counts(x, s)
    }

    /// Node `n` has committed as far as `to`.
    fn commit(&mut self, n: usize, to: u8) {
        let me = &mut self.nodes[n];
        for i in me.commit..to {
            // (what the old id answered is not the new one's)
            if let Some(f) = (me.mem.log[i as usize] & 7).checked_sub(SWAP) {
                me.matched[f as usize] = 0;
            }
        }
        me.commit = me.commit.max(to);
        for i in 0..to as usize {
            let e = self.nodes[n].mem.log[i];
            if i >= self.chosen_len as usize {
                self.chosen[i] = e;
                self.chosen_len += 1;
            } else if self.chosen[i] != e {
                self.broke = Some("OneOrder");
            }
        }
    }

    /// The nodes in the order `p`.
    fn permuted(&self, p: [usize; NODES]) -> OrderState {
        // where each node goes
        let mut to = [0; NODES];
        for (new, &old) in p.iter().enumerate() {
            to[old] = new;
        }
        let entry = |e: u8| match e & 7 {
            w if w >= SWAP => (e & !7) | (SWAP + to[(w - SWAP) as usize] as u8),
            _ => e,
        };
        let raft = |r: Raft| Raft {
            vote: r
                .vote
                .checked_sub(1)
                .map_or(0, |v| to[v as usize] as u8 + 1),
            log: r.log.map(entry),
            ..r
        };
        OrderState {
            nodes: p.map(|old| {
                let n = self.nodes[old];
                Node {
                    mem: raft(n.mem),
                    disk: raft(n.disk),
                    votes: (0..NODES).fold(0, |m, i| m | (n.votes >> p[i] & 1) << i),
                    matched: p.map(|o| n.matched[o]),
                    ..n
                }
            }),
            chosen: self.chosen.map(entry),
            said: self
                .said
                .map(|m| (0..NODES).fold(0, |a, i| a | (m >> p[i] & 1) << i)),
            shown: self
                .shown
                .map(|m| (0..NODES).fold(0, |a, i| a | (m >> p[i] & 1) << i)),
            ..*self
        }
    }
}

/// Whether more than half of the nodes are such.
fn majority(of: impl Fn(usize) -> bool) -> bool {
    (0..NODES).filter(|&n| of(n)).count() > NODES / 2
}

/// How many of the first entries of two logs are the same.
fn same(a: &[u8], b: &[u8]) -> u8 {
    a.iter().zip(b).take_while(|(a, b)| a == b).count() as u8
}

impl Order {
    /// Campaign, Vote and Lead: `raft`'s own steps; the engine's part is to sync before it sends
    /// (`Ready::persisted_messages`).
    fn elect(&self, s: &OrderState, n: usize, out: &mut Vec<OrderState>) {
        let me = &s.nodes[n];
        if me.role != Role::Leader && me.mem.term < self.terms && s.reaches(n, n) {
            let mut ns = *s;
            let c = &mut ns.nodes[n];
            c.mem.term += 1;
            c.mem.vote = n as u8 + 1;
            (c.role, c.agreed) = (Role::Candidate, 0);
            c.votes = if self.asks_synced { 0 } else { 1 << n };
            out.push(ns);
        }
        let asks = !self.asks_synced || (me.disk.term, me.disk.vote) == (me.mem.term, me.mem.vote);
        if me.role != Role::Candidate || !asks {
            return;
        }
        for v in (0..NODES).filter(|&v| v != n && s.reaches(n, v)) {
            let voter = &s.nodes[v].mem;
            let free = voter.term < me.mem.term || (voter.term == me.mem.term && voter.vote == 0);
            if free && (!self.up_to_date || me.mem.newness() >= voter.newness()) {
                let mut ns = *s;
                let to = &mut ns.nodes[v];
                (to.mem.term, to.mem.vote) = (me.mem.term, n as u8 + 1);
                (to.role, to.agreed) = (Role::Follower, 0);
                if !self.vote_synced {
                    ns.nodes[n].votes |= 1 << v;
                }
                out.push(ns);
            }
        }
        if majority(|v| me.votes >> v & 1 == 1) {
            let mut ns = *s;
            let l = &mut ns.nodes[n];
            (l.role, l.votes, l.agreed) = (Role::Leader, 0, l.mem.len);
            l.matched = [0; NODES];
            // (all of it with `asks_synced`: the vote's sync took it there)
            l.matched[n] = same(l.mem.log(), l.disk.log());
            out.push(ns);
        }
    }

    /// Replicate: what the leader has reaches a node, which keeps what does not conflict.
    fn replicate(&self, s: &OrderState, l: usize, f: usize, out: &mut Vec<OrderState>) {
        let (lead, to) = (&s.nodes[l], &s.nodes[f]);
        if to.mem.term > lead.mem.term || (to.mem.term == lead.mem.term && to.role == Role::Leader)
        {
            return;
        }
        let mut ns = *s;
        let n = &mut ns.nodes[f];
        if n.mem.term < lead.mem.term {
            (n.mem.term, n.mem.vote) = (lead.mem.term, 0);
        }
        (n.role, n.votes, n.matched) = (Role::Follower, 0, [0; NODES]);
        let same = |i: usize| i >= n.mem.len as usize || n.mem.log[i] == lead.mem.log[i];
        if !(0..lead.mem.len as usize).all(same) || n.mem.len < lead.mem.len {
            (n.mem.log, n.mem.len) = (lead.mem.log, lead.mem.len);
        }
        n.agreed = lead.mem.len;
        n.full = match self.copies as usize == NODES {
            true => lead.matched.into_iter().min().unwrap_or(0),
            false => 0,
        };
        if !self.synced_only {
            ns.nodes[l].matched[f] = lead.mem.len;
        }
        ns.commit(f, lead.commit);
        out.push(ns);
    }

    /// Sync: a node's group commit, and then the answers it held back.
    fn sync(&self, s: &OrderState, n: usize, out: &mut Vec<OrderState>) {
        let mut ns = *s;
        ns.nodes[n].disk = ns.nodes[n].mem;
        let me = ns.nodes[n];
        for (o, to) in ns.nodes.iter_mut().enumerate() {
            if to.mem.term == me.mem.term && s.counts(o, n) {
                match to.role {
                    Role::Candidate if to.mem.vote == me.mem.vote => to.votes |= 1 << n,
                    Role::Leader => to.matched[n] = to.matched[n].max(me.agreed),
                    _ => (),
                }
            }
        }
        out.push(ns);
    }

    /// Node `n` acknowledges a write in its first `done` entries, by how much it takes each node's
    /// disk to `have`; and, if `news`, by which disks it knows to be lost.
    fn ack(
        &self,
        s: &OrderState,
        n: usize,
        done: u8,
        news: bool,
        have: [u8; NODES],
        out: &mut Vec<OrderState>,
    ) {
        let me = &s.nodes[n];
        let copies = |held: &dyn Fn(usize) -> bool| (0..NODES).filter(|&n| held(n)).count();
        for w in 0..WRITES {
            let place = me.mem.place(w as u8 + 1).filter(|&at| at <= done);
            let Some(at) = place.filter(|_| s.acked[w] == 0) else {
                continue;
            };
            let i = at as usize - 1;
            // (word of a new disk reached it, or did not yet)
            for told in [false, true] {
                let lost = |o: usize| !s.counts(n, o);
                let known = copies(&|o| have[o] >= at && !(news && told && lost(o)));
                if known < self.copies as usize && self.ack_copies && self.ack_committed {
                    continue;
                }
                let mut ns = *s;
                ns.acked[w] = at;
                // (or was, on a disk lost since it was told)
                let on = copies(&|o| {
                    s.nodes[o].disk.log().get(i) == Some(&me.mem.log[i]) || (lost(o) && !told)
                });
                // (a majority's worth is `NoLostAck`'s to say)
                if self.copies as usize == NODES && on < NODES {
                    ns.broke = Some("Copies");
                }
                out.push(ns);
            }
        }
    }

    fn lead(&self, s: &OrderState, l: usize, out: &mut Vec<OrderState>) {
        let lead = &s.nodes[l];
        for f in (0..NODES).filter(|&f| f != l && s.reaches(l, f)) {
            self.replicate(s, l, f, out);
        }
        // Propose
        if lead.mem.len < self.entries {
            let mut whats: Vec<u8> = (1..=WRITES as u8).collect();
            // Swap(f): once the new id has a copy (`Core::swap`; before it, it could not help
            // the cell on, and no more: no invariant here needs it)
            whats.extend((0..NODES).filter_map(|f| {
                let what = SWAP + f as u8;
                let ready = s.nodes[f].name == Name::Copied && !s.counts(l, f);
                (ready && lead.mem.place(what).is_none()).then_some(what)
            }));
            for what in whats {
                let mut ns = *s;
                let n = &mut ns.nodes[l];
                n.mem.push(what);
                n.agreed = n.mem.len;
                if !self.synced_only {
                    n.matched[l] = n.mem.len;
                }
                out.push(ns);
            }
        }
        // Commit
        for to in lead.commit + 1..=lead.mem.len {
            let own = lead.mem.log[to as usize - 1] >> 3 == lead.mem.term;
            if (own || !self.own_term) && majority(|n| lead.matched[n] >= to) {
                let mut ns = *s;
                ns.commit(l, to);
                out.push(ns);
            }
        }
        // Ack: `Applied::answer` of the engine
        let done = match self.ack_committed {
            true => lead.commit,
            false => lead.matched[l],
        };
        self.ack(s, l, done, self.counts_new, lead.matched, out);
        // Barrier
        let follows = |n| s.reaches(l, n) && s.nodes[n].mem.term <= lead.mem.term;
        let own = lead.commit > 0 && lead.mem.log[lead.commit as usize - 1] >> 3 == lead.mem.term;
        let current = (majority(follows) || !self.barrier_quorum) && (own || !self.barrier_term);
        let behind = (0..WRITES).any(|w| {
            let place = lead.mem.place(w as u8 + 1);
            s.acked[w] > 0 && !place.is_some_and(|at| at <= lead.commit)
        });
        // (an ack before the commit is no promise a barrier could keep: `NoLostAck` is that one's)
        if behind && self.ack_committed && current {
            out.push(OrderState {
                broke: Some("ReadsAcked"),
                ..*s
            });
        }
        // PassBarrier(n): `n` has applied what the leader said (`Node::caught`)
        for n in (0..NODES).filter(|&n| current && s.nodes[n].fresh && s.reaches(l, n)) {
            if self.first_barrier && s.nodes[n].commit >= lead.commit {
                let mut ns = *s;
                ns.nodes[n].fresh = false;
                out.push(ns);
            }
        }
    }

    /// Show(n): a read of what node `n` has applied, with a write and without one.
    fn show(&self, s: &OrderState, n: usize, out: &mut Vec<OrderState>) {
        let me = &s.nodes[n];
        let caught = match self.first_barrier {
            true => !me.fresh,
            false => me.commit == me.mem.len,
        };
        if !self.again || !caught || !me.open() {
            return;
        }
        // (of one write: the other is as good, and doubles the states)
        for w in 0..1 {
            let has = (me.mem.place(w as u8 + 1)).is_some_and(|at| at <= me.commit);
            let mut ns = *s;
            match has {
                true => ns.shown[w] |= 1 << n,
                false if s.shown[w] >> n & 1 == 1 => ns.broke = Some("NotBack"),
                false => continue,
            }
            out.push(ns);
        }
    }
}

impl Order {
    /// How a blank disk comes to be of a cell, and a node behind takes another's files.
    fn join(&self, s: &OrderState, out: &mut Vec<OrderState>) {
        let blank = s.nodes.iter().filter(|n| !n.open()).count();
        let cell = blank < NODES;
        for f in 0..NODES {
            let me = &s.nodes[f];
            // Form(f): on its own disk, of the three ids there are now (`Core::look`)
            if !me.open() && (!cell || (blank > NODES / 2 && !self.form_needs_all)) {
                let mut ns = *s;
                let news = ns.nodes.iter_mut().filter(|n| !n.open());
                news.for_each(|n| n.name = Name::Unformed);
                ns.nodes[f].name = Name::Member;
                out.push(ns);
            }
            // Join(f): it is told of the cell formed with its id
            if me.name == Name::Unformed && cell {
                let mut ns = *s;
                ns.nodes[f].name = Name::Member;
                out.push(ns);
            }
            // Copy(f, from): what another node applied, in place of its own log (`copy::receive`,
            // `copy::take`; `Files` has the steps): for a new id, or because the leader's log
            // no longer holds what comes after its own
            for from in (0..NODES).filter(|&o| o != f && s.nodes[o].open()) {
                let to = &s.nodes[from];
                let log = &to.mem.log[..to.commit as usize];
                let behind = match self.copy_behind {
                    true => same(me.mem.log(), log) < to.commit,
                    false => me.commit < to.commit,
                };
                let leads = to.role == Role::Leader && to.mem.term >= me.mem.term;
                let asked = me.open() && behind && leads && s.counts(from, f);
                if me.name != Name::New && !asked {
                    continue;
                }
                let mut raft = me.disk;
                let last = log.last().map_or(0, |e| e >> 3);
                if last > raft.term || !self.copy_own_vote {
                    (raft.term, raft.vote) = (raft.term.max(last), 0);
                }
                (raft.log, raft.len) = ([0; LOG], to.commit);
                raft.log[..log.len()].copy_from_slice(log);
                let mut ns = *s;
                ns.nodes[f] = Node {
                    mem: raft,
                    disk: raft,
                    commit: to.commit,
                    name: match me.name {
                        Name::New => Name::Copied,
                        name => name,
                    },
                    fresh: self.again,
                    ..Node::default()
                };
                out.push(ns);
            }
        }
    }
}

impl Model for Order {
    type State = OrderState;

    fn init(&self) -> Vec<OrderState> {
        let mut s = OrderState::default();
        if self.blank {
            s.nodes.iter_mut().for_each(|n| n.name = Name::Unformed);
        }
        vec![s]
    }

    fn next(&self, s: &OrderState, out: &mut Vec<OrderState>) {
        for n in 0..NODES {
            let me = &s.nodes[n];
            self.elect(s, n, out);
            self.sync(s, n, out);
            if me.role == Role::Leader {
                self.lead(s, n, out);
            } else if self.copies as usize == NODES {
                let done = me.commit.min(same(me.mem.log(), me.disk.log()));
                self.ack(s, n, done, self.told_new, [me.full; NODES], out);
            }
            if s.crashes < self.crashes {
                let mut ns = *s;
                ns.nodes[n] = Node {
                    mem: me.disk,
                    disk: me.disk,
                    name: me.name,
                    fresh: self.again,
                    ..Node::default()
                };
                ns.crashes += 1;
                out.push(ns);
            }
            // (not the last disk that holds a committed entry: no order survives that)
            let kept = (0..s.chosen_len as usize).all(|i| {
                let mut others = (0..NODES).filter(|&o| o != n);
                others.any(|o| s.nodes[o].disk.log().get(i) == Some(&s.chosen[i]))
            });
            // (nor the disk of a new id: a node loses one here)
            let first = matches!(me.name, Name::Member | Name::Unformed);
            if s.wipes < self.wipes && first && kept {
                let mut ns = *s;
                let cell = (0..NODES).any(|o| o != n && s.nodes[o].open());
                let name = match self.new_name {
                    true if cell => Name::New,
                    true => Name::Unformed,
                    false => Name::Member,
                };
                ns.nodes[n] = Node {
                    name,
                    fresh: self.again,
                    ..Node::default()
                };
                ns.wipes += 1;
                out.push(ns);
            }
            self.show(s, n, out);
            // Read(n)
            for w in (0..WRITES).filter(|&w| self.reads && s.seen[w] == 0) {
                let upto = if self.read_committed {
                    me.commit
                } else {
                    me.mem.len
                };
                if let Some(at) = me.mem.place(w as u8 + 1).filter(|&at| at <= upto) {
                    let mut ns = *s;
                    ns.seen[w] = at;
                    out.push(ns);
                }
            }
        }
        // End: a node tells a reader there is nothing more, and another did at any time before
        for n in (0..NODES).filter(|_| self.ends && self.ack_committed) {
            let me = &s.nodes[n];
            let says = (!self.whole_tail || me.commit == me.mem.len)
                && (!self.blank_silent || s.reaches(n, n));
            let applied = &me.mem.log[..me.commit as usize];
            for w in (0..WRITES).filter(|&w| says && s.acked[w] > 0 && s.said[w] >> n & 1 == 0) {
                if applied.iter().any(|e| e & 7 == w as u8 + 1) {
                    continue;
                }
                let mut ns = *s;
                ns.said[w] |= 1 << n;
                if s.said[w] != 0 {
                    ns.broke = Some("ReadsAcked");
                }
                out.push(ns);
            }
        }
        self.join(s, out);
    }

    fn canonicalize(&self, s: OrderState) -> OrderState {
        const ALL: [[usize; NODES]; 5] = [[0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];
        ALL.iter().map(|&p| s.permuted(p)).fold(s, OrderState::min)
    }

    fn check_inv(&self, s: &OrderState, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        for w in 0..WRITES {
            let is = |e: Option<&u8>| e.is_some_and(|e| e & 7 == w as u8 + 1);
            // another entry has its place, or no node has it any more
            let lost = |at: u8| {
                let i = at as usize - 1;
                (at <= s.chosen_len && !is(s.chosen.get(i)))
                    || !(s.nodes.iter()).any(|n| is(n.mem.log().get(i)) || is(n.disk.log().get(i)))
            };
            if s.acked[w] > 0 && lost(s.acked[w]) {
                return Err("NoLostAck");
            }
            if s.seen[w] > 0 && lost(s.seen[w]) {
                return Err("NoPhantom");
            }
        }
        Ok(())
    }
}

// ---- Decide ----

const TAKERS: usize = 2;
const ENTRIES: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Op {
    Append(Batch),
    /// The stream is deleted by the owner of this epoch, or by anyone (`ANY`): nothing up to the
    /// newest epoch there is as it is applied is taken any more.
    Delete(u8),
    /// The stream is this epoch's owner's.
    Claim(u8),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Batch {
    /// Its writer's, or with `own` the claim its owner has.
    epoch: u8,
    /// In its writer's epoch; an owner's goes on from the owner's before it.
    seq: u8,
    content: u8,
    own: bool,
}

const fn plain(epoch: u8, seq: u8, content: u8) -> Op {
    Op::Append(Batch {
        epoch,
        seq,
        content,
        own: false,
    })
}

const fn own(epoch: u8, seq: u8, content: u8) -> Op {
    Op::Append(Batch {
        epoch,
        seq,
        content,
        own: true,
    })
}

const ANY: u8 = u8::MAX;

/// A writer, another that has its name, a delete, and the writer after it.
const WRITER: &[Op] = &[
    plain(1, 1, 1),
    plain(1, 1, 2),
    plain(1, 2, 3),
    Op::Delete(ANY),
    plain(2, 1, 4),
];
/// What one connection sends: a batch, a delete, and what it writes next.
const LINE: &[Op] = &[
    plain(1, 1, 1),
    Op::Delete(ANY),
    plain(2, 1, 2),
    plain(2, 2, 3),
];
/// A writer that starts again, under its next epoch, with what it sent before still on its way.
const WRITER_AGAIN: &[Op] = &[plain(1, 1, 1), plain(1, 2, 2), plain(2, 1, 3)];
/// An owner (of epoch 1, whose claim is in the log), the next one's claim, and what that one
/// writes, from wherever it finds the end.
const OWNER: &[Op] = &[
    own(1, 1, 1),
    own(1, 2, 2),
    Op::Claim(2),
    own(2, 1, 3),
    own(2, 2, 4),
    own(2, 3, 5),
];

/// An owner, and a claim whose owner writes nothing.
const OWNER_GONE: &[Op] = &[own(1, 1, 1), own(1, 2, 2), Op::Claim(2)];

/// An owner's delete, on its way as the next owner claims the stream and writes.
const OWNER_DELETES: &[Op] = &[own(1, 1, 1), Op::Delete(1), Op::Claim(2), own(2, 1, 2)];

/// What the entries so far come to (`Table` of the engine): one node's state, whichever node.
#[derive(Clone, Default)]
struct Table {
    floor: u8,
    claim: u8,
    /// The batches in the order readers get them, and those past a gap.
    shown: Vec<Batch>,
    held: Vec<Batch>,
}

/// A log entry: the op, from 1; 0 for none.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct DecideState {
    log: [u8; ENTRIES],
    len: u8,
    applied: [u8; TAKERS],
    acked: u8,
}

#[derive(Clone, Copy)]
struct Rules {
    decide: bool,
    fence: bool,
    claim_older: bool,
    claim_newer: bool,
    writer_newer: bool,
    in_turn: bool,
    last_again: bool,
    hold: bool,
    once: bool,
    in_line: bool,
    by_owner: bool,
}

const RULES: Rules = Rules {
    decide: true,
    fence: true,
    claim_older: true,
    claim_newer: true,
    writer_newer: true,
    in_turn: true,
    last_again: true,
    hold: true,
    once: true,
    in_line: true,
    by_owner: true,
};

struct Decide {
    ops: &'static [Op],
    /// One connection sent them, in that order.
    line: bool,
    entries: u8,
    rules: Rules,
}

const DECIDE: Decide = Decide {
    ops: WRITER,
    line: false,
    entries: 4,
    rules: RULES,
};

impl Table {
    /// The sequence number the next batch after `b`'s kind has, if none waits past a gap.
    fn next(&self, b: Batch) -> u8 {
        let of = self.shown.iter().filter(|a| b.own || a.epoch == b.epoch);
        of.map(|a| a.seq).max().unwrap_or(0) + 1
    }

    /// Whether `op` is let by those of the rules that look at the epochs.
    fn lets(&self, op: Op, r: &Rules) -> bool {
        let Op::Append(b) = op else {
            return true;
        };
        let older = r.claim_older && b.own && b.epoch < self.claim;
        let newer = r.claim_newer && b.own && b.epoch > self.claim;
        // (`Table::plain`: the writer has a newer epoch in this stream. What of it is at a gap counts)
        let mut there = self.shown.iter().chain(&self.held);
        let past = r.writer_newer && !b.own && there.any(|a| a.epoch > b.epoch);
        !((r.fence && b.epoch < self.floor) || older || newer || past)
    }

    /// Applies `op`: whether it is taken, or is there already (`Table::plain`, `Table::own`).
    fn apply(&mut self, op: Op, r: &Rules) -> bool {
        if !self.lets(op, r) {
            return false;
        }
        match op {
            Op::Delete(by) if r.by_owner && by < self.claim => return false,
            Op::Delete(_) => {
                let there = self.shown.iter().chain(&self.held).map(|b| b.epoch);
                let newest = there.max().unwrap_or(0).max(self.claim);
                if newest > 0 {
                    self.floor = self.floor.max(newest + 1);
                }
                (self.claim, self.shown, self.held) = (0, vec![], vec![]);
            }
            Op::Claim(c) if c < self.floor || c <= self.claim => return false,
            Op::Claim(c) => self.claim = c,
            Op::Append(b) if b.own && r.last_again && self.shown.last() == Some(&b) => {}
            Op::Append(b) if b.own && b.seq < self.next(b) => return false,
            Op::Append(b) if b.own && r.in_turn && b.seq > self.next(b) => return false,
            Op::Append(b) => {
                let mut there = self.shown.iter().chain(&self.held);
                let at = there.find(|a| r.decide && (a.epoch, a.seq) == (b.epoch, b.seq));
                if let Some(a) = at {
                    return a.content == b.content;
                }
                self.held.push(b);
            }
        }
        let shows = |t: &Table| (t.held.iter()).position(|&b| !r.hold || b.seq <= t.next(b));
        while let Some(i) = shows(self) {
            let b = self.held.remove(i);
            self.shown.push(b);
        }
        true
    }
}

impl Decide {
    /// Whether a delete came after the first entry of op `o`: the first entry of that delete, not one
    /// of an owner that was one no more, nor one that its connection sent before `o`.
    fn taken(&self, s: &DecideState, o: usize) -> bool {
        let log = &s.log[..s.len as usize];
        let first = |o: usize| log.iter().position(|&e| e as usize == o + 1);
        log.iter().enumerate().any(|(at, &e)| {
            let claimed = log[..at]
                .iter()
                .filter_map(|&e| match self.ops[e as usize - 1] {
                    Op::Claim(c) => Some(c),
                    _ => None,
                });
            let stands = |by| by >= claimed.max().unwrap_or(0);
            matches!(self.ops[e as usize - 1], Op::Delete(by) if stands(by))
                && first(e as usize - 1) == Some(at)
                && first(o).is_some_and(|b| b < at)
                && (!self.line || e as usize > o)
        })
    }

    /// The table after `upto` entries, and whether `op` was let when it came last.
    fn fold(&self, s: &DecideState, upto: u8, op: usize) -> (Table, bool) {
        let (mut t, mut ok) = (Table::default(), false);
        if let Op::Append(b) = self.ops[0] {
            t.claim = b.epoch;
        }
        for &e in &s.log[..upto as usize] {
            let o = e as usize - 1;
            let taken = t.apply(self.ops[o], &self.rules);
            if o == op {
                ok = taken;
            }
        }
        (t, ok)
    }
}

impl Model for Decide {
    type State = DecideState;

    fn init(&self) -> Vec<DecideState> {
        vec![DecideState {
            log: [0; ENTRIES],
            len: 0,
            applied: [0; TAKERS],
            acked: 0,
        }]
    }

    fn next(&self, s: &DecideState, out: &mut Vec<DecideState>) {
        // (a rule that is off is gone by where the request arrives instead; but `claim_newer`
        // nowhere: a claim that a node behind the order has, the order has too)
        let here = Rules {
            fence: !self.rules.fence,
            claim_older: !self.rules.claim_older,
            claim_newer: false,
            writer_newer: !self.rules.writer_newer,
            ..self.rules
        };
        for n in 0..TAKERS {
            for (o, &op) in self.ops.iter().enumerate() {
                // Take(n, op): twice at most, a delete once (`Core::give`)
                let most = match op {
                    Op::Delete(_) if self.rules.once => 1,
                    _ => 2,
                };
                let sent = s.log[..s.len as usize].iter();
                let late = self.line
                    && self.rules.in_line
                    && matches!(op, Op::Delete(_))
                    && sent.clone().any(|&e| e as usize > o + 1);
                if !late
                    && s.len < self.entries
                    && sent.filter(|&&e| e as usize == o + 1).count() < most
                {
                    let t = self.fold(s, s.applied[n], o).0;
                    let new =
                        |b: Batch| !t.shown.iter().any(|a| (a.epoch, a.seq) == (b.epoch, b.seq));
                    let fresh = match op {
                        Op::Append(b) if !self.rules.decide => new(b),
                        _ => true,
                    };
                    if fresh && t.lets(op, &here) {
                        let mut ns = *s;
                        ns.log[s.len as usize] = o as u8 + 1;
                        ns.len += 1;
                        out.push(ns);
                    }
                }
                // Answer(n, op)
                if s.acked >> o & 1 == 0 && self.fold(s, s.applied[n], o).1 {
                    let mut ns = *s;
                    ns.acked |= 1 << o;
                    out.push(ns);
                }
            }
            if s.applied[n] < s.len {
                let mut ns = *s;
                ns.applied[n] += 1;
                out.push(ns);
            }
        }
    }

    fn canonicalize(&self, mut s: DecideState) -> DecideState {
        s.applied.sort_unstable();
        s
    }

    fn check_inv(&self, s: &DecideState, _: bool) -> Result<(), &'static str> {
        let t = self.fold(s, s.len, 0).0;
        for (i, b) in t.shown.iter().enumerate() {
            let before = &t.shown[..i];
            if !b.own && before.iter().any(|a| a.epoch > b.epoch) {
                return Err("OneWriter");
            }
            let stream = |a: &&Batch| b.own || a.epoch == b.epoch;
            if b.epoch < t.floor {
                return Err("DeletedStays");
            }
            if b.own && before.iter().any(|a| a.epoch > b.epoch) {
                return Err("OneOwner");
            }
            if before.iter().filter(stream).any(|a| a.seq == b.seq) {
                return Err("OneContent");
            }
            if b.seq > 1 && !before.iter().filter(stream).any(|a| a.seq == b.seq - 1) {
                return Err("NoGap");
            }
        }
        for (o, op) in self.ops.iter().enumerate() {
            let Op::Append(b) = *op else {
                continue;
            };
            // an acknowledged batch is there, or a delete that was to take it came after it
            let gone = !t.shown.contains(&b) && !t.held.contains(&b);
            if s.acked >> o & 1 == 1 && gone && !self.taken(s, o) {
                return Err("OneDelete");
            }
            // and what no delete's epoch is past is there
            let acked = s.acked >> o & 1 == 1 && b.epoch >= t.floor;
            if acked && !t.shown.contains(&b) && !t.held.contains(&b) {
                return Err("OneContent");
            }
            // and nothing can fill the gap before a batch of an owner that is one no more
            if acked && b.own && b.epoch < t.claim && t.held.contains(&b) {
                return Err("AckedShows");
            }
            // the last batch sent again, while its owner is one, is told it is stored
            let last = s.len > 0 && s.log[s.len as usize - 1] as usize == o + 1;
            let stands = b.own && b.epoch == t.claim && t.shown.last() == Some(&b);
            if last && stands && !self.fold(s, s.len, o).1 {
                return Err("LastAgain");
            }
        }
        // the claim's owner reads where the last one ended: nothing of the last is taken after
        let claimed = s.log[..s.len as usize]
            .iter()
            .position(|&e| self.ops[e as usize - 1] == Op::Claim(2));
        if let Some(at) = claimed {
            let old = |t: Table| {
                t.shown
                    .iter()
                    .chain(&t.held)
                    .filter(|b| b.epoch < 2)
                    .count()
            };
            if old(self.fold(s, at as u8 + 1, 0).0) != old(t) {
                return Err("OneOwner");
            }
        }
        Ok(())
    }
}

// ---- Files ----

const PLACES: usize = 6;

/// A node's files, and what it holds in memory of them.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Holder {
    /// In memory: the table is of the entries through this one, and says retention took those
    /// through `old` (`Core::applied`, `Table::oldest`).
    applied: u8,
    old: u8,
    /// In memory: the entry through which files are being made; 0 for none (`Core::sealing`).
    sealing: u8,
    /// On disk: the log's entries after `first`, through `end`.
    first: u8,
    end: u8,
    /// On disk: the newest snapshot is of the entries through this one, and its table's `old`.
    snap: u8,
    snap_old: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Stage {
    /// The sender's snapshot is open.
    Opened,
    /// And its indexes, and it knows where its log begins; the taker has some of it all.
    Sending,
    /// All of it is on the taker's disk, beside its own files (`new`).
    Whole,
    /// The taker's own files are gone.
    Cleared,
}

/// A copy on its way from the other node to node `to`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Copying {
    to: u8,
    stage: Stage,
    snap: u8,
    snap_old: u8,
    first: u8,
    /// What the sender had applied as it was asked.
    end: u8,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Reader {
    node: u8,
    /// It has every entry up to this one, or was told of it.
    at: u8,
    live: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct FilesState {
    /// The order: 0 for a write, else retention's drop of the entries through that one.
    log: [u8; PLACES],
    len: u8,
    nodes: [Holder; 2],
    copy: Option<Copying>,
    reader: Reader,
    crashes: u8,
    wipes: u8,
    broke: Option<&'static str>,
}

struct Files {
    places: u8,
    crashes: u8,
    wipes: u8,
    /// There is a reader.
    reads: bool,
    drop_by_log: bool,
    drop_sealed: bool,
    newer_only: bool,
    sender_newest: bool,
    no_holes: bool,
    taker_still: bool,
    whole_first: bool,
    switch_again: bool,
    say_gone: bool,
    live_at_end: bool,
    overflow_reads: bool,
}

const FILES: Files = Files {
    places: 4,
    crashes: 1,
    wipes: 1,
    reads: false,
    drop_by_log: true,
    drop_sealed: true,
    newer_only: true,
    sender_newest: true,
    no_holes: true,
    taker_still: true,
    whole_first: true,
    switch_again: true,
    say_gone: true,
    live_at_end: true,
    overflow_reads: true,
};

impl FilesState {
    /// Node `n` has no files of its own: a copy is being put in their place.
    fn closed(&self, n: usize) -> bool {
        (self.copy).is_some_and(|c| c.to as usize == n && c.stage == Stage::Cleared)
    }
}

impl Files {
    fn node(&self, s: &FilesState, n: usize, out: &mut Vec<FilesState>) {
        let me = s.nodes[n];
        let takes = s.copy.is_some_and(|c| c.to as usize == n);
        if !s.closed(n) && !(takes && self.taker_still) {
            self.run(s, n, out);
        }
        // Crash(n): what it has is what is on its disk
        if s.crashes < self.crashes {
            let mut ns = *s;
            if !s.closed(n) {
                (ns.nodes[n].applied, ns.nodes[n].old) = (me.snap, me.snap_old);
                ns.nodes[n].sealing = 0;
            }
            // (one cut short, at either end, is begun anew; a whole one is the taker's)
            let whole = |c: &Copying| match c.stage {
                Stage::Opened | Stage::Sending => false,
                Stage::Whole | Stage::Cleared => c.to as usize != n || self.switch_again,
            };
            ns.copy = s.copy.filter(whole);
            if s.reader.node as usize == n {
                ns.reader.live = false;
            }
            ns.crashes += 1;
            out.push(ns);
        }
        // Wipe(n)
        if s.wipes < self.wipes {
            let mut ns = *s;
            ns.nodes[n] = Holder::default();
            let kept = |c: &Copying| {
                c.to as usize != n && matches!(c.stage, Stage::Whole | Stage::Cleared)
            };
            ns.copy = s.copy.filter(kept);
            if s.reader.node as usize == n {
                (ns.reader.node, ns.reader.live) = (1 - n as u8, false);
            }
            ns.wipes += 1;
            out.push(ns);
        }
    }

    fn run(&self, s: &FilesState, n: usize, out: &mut Vec<FilesState>) {
        let (me, other) = (s.nodes[n], s.nodes[1 - n]);
        let mut put = |to: Holder| {
            let mut ns = *s;
            ns.nodes[n] = to;
            out.push(ns);
        };
        // Get(n): the next entry, on its disk (off: the other's log no longer has it)
        if me.end < s.len && other.first <= me.end {
            put(Holder {
                end: me.end + 1,
                ..me
            });
        }
        // Seal(n), Sealed(n): the snapshot is the one before it and the entries of the log since
        if me.sealing == 0 && me.applied > me.snap {
            put(Holder {
                sealing: me.applied,
                ..me
            });
        }
        if me.sealing > 0 {
            let since = &s.log[me.snap as usize..me.sealing as usize];
            let old = since.iter().copied().fold(me.snap_old, u8::max);
            put(Holder {
                snap: me.sealing,
                snap_old: old,
                sealing: 0,
                ..me
            });
        }
        // Unlink(n): `Wal::drop_to`, `Segs::drop_to` (off: what the table in memory says, if a
        // snapshot is past it)
        let to = match self.drop_sealed {
            true => me.snap_old,
            false => me.old.min(me.snap),
        };
        if to > me.first {
            put(Holder { first: to, ..me });
        }
        // (off: each node's own clock says what retention takes)
        if !self.drop_by_log && me.old < me.snap {
            put(Holder {
                old: me.old + 1,
                ..me
            });
        }
        // Apply(n): and to the reader's feed
        if me.applied == me.end {
            return;
        }
        let mut ns = *s;
        let to = &mut ns.nodes[n];
        to.applied += 1;
        to.old = to.old.max(s.log[me.applied as usize]);
        let r = s.reader;
        if r.live && r.node as usize == n {
            // Overflow(n), or the entry is in the feed
            let mut over = ns;
            over.reader.live = !self.overflow_reads;
            out.push(over);
            if r.at < me.applied {
                ns.broke = Some("NoSilentGap");
            }
            ns.reader.at = r.at.max(me.applied + 1);
        }
        out.push(ns);
    }

    /// The copy's steps: `copy::send` of the one, `copy::receive` and `copy::take` of the other.
    fn copy(&self, s: &FilesState, out: &mut Vec<FilesState>) {
        let Some(c) = s.copy else {
            // Open(to): Raft offers one to a node whose log ends before the leader's begins; here
            // to any that is behind the sender
            for to in 0..2 {
                let (me, from) = (s.nodes[to], s.nodes[1 - to]);
                if from.snap > 0 && (from.applied > me.end || !self.newer_only) {
                    let mut ns = *s;
                    ns.copy = Some(Copying {
                        to: to as u8,
                        stage: Stage::Opened,
                        snap: from.snap,
                        snap_old: from.snap_old,
                        first: 0,
                        end: from.applied,
                    });
                    if !self.whole_first {
                        ns.nodes[to] = Holder::default();
                    }
                    out.push(ns);
                }
            }
            return;
        };
        let (to, from) = (c.to as usize, s.nodes[1 - c.to as usize]);
        let mut ns = *s;
        ns.copy = match c.stage {
            // (its snapshot is not its newest any more, or an entry went: it is asked for again)
            Stage::Opened if self.sender_newest && from.snap != c.snap => None,
            Stage::Opened => Some(Copying {
                stage: Stage::Sending,
                first: from.first,
                ..c
            }),
            Stage::Sending if self.no_holes && from.first > c.first => None,
            Stage::Sending => Some(Copying {
                stage: Stage::Whole,
                first: from.first.max(c.first),
                ..c
            }),
            // (what it had is all in the copy, or it is taken back)
            Stage::Whole => {
                if s.nodes[to].end > c.end {
                    ns.broke = Some("NeverBack");
                }
                ns.nodes[to] = Holder::default();
                if s.reader.node == c.to {
                    ns.reader.live = false;
                }
                Some(Copying {
                    stage: Stage::Cleared,
                    ..c
                })
            }
            Stage::Cleared => {
                ns.nodes[to] = Holder {
                    applied: c.snap,
                    old: c.snap_old,
                    sealing: 0,
                    first: c.first,
                    end: c.end,
                    snap: c.snap,
                    snap_old: c.snap_old,
                };
                None
            }
        };
        out.push(ns);
    }

    /// The reader: Read, Gone, GoLive, and it moves to the other node.
    fn reader(&self, s: &FilesState, out: &mut Vec<FilesState>) {
        let (r, me) = (s.reader, s.nodes[s.reader.node as usize]);
        if !r.live && !s.closed(r.node as usize) {
            if r.at < me.old && self.say_gone {
                let mut ns = *s;
                ns.reader.at = me.old;
                out.push(ns);
            } else if r.at < me.applied {
                // (the next entry its files have)
                let at = r.at.max(me.first) + 1;
                let mut ns = *s;
                ns.reader.at = at;
                if at != r.at + 1 {
                    ns.broke = Some("NoSilentGap");
                }
                out.push(ns);
            }
            if r.at == me.applied || !self.live_at_end {
                let mut ns = *s;
                ns.reader.live = true;
                out.push(ns);
            }
        }
        let mut ns = *s;
        (ns.reader.node, ns.reader.live) = (1 - r.node, false);
        out.push(ns);
    }
}

impl Model for Files {
    type State = FilesState;

    fn init(&self) -> Vec<FilesState> {
        vec![FilesState {
            log: [0; PLACES],
            len: 0,
            nodes: [Holder::default(); 2],
            copy: None,
            reader: Reader {
                node: 0,
                at: 0,
                live: false,
            },
            crashes: 0,
            wipes: 0,
            broke: None,
        }]
    }

    fn next(&self, s: &FilesState, out: &mut Vec<FilesState>) {
        // Write, or Drop: of entries a node that may lead has in a snapshot (`Core::retain`)
        if s.len < self.places {
            let last = s.log[..s.len as usize].iter().max().copied().unwrap_or(0);
            let snap = s.nodes[0].snap.max(s.nodes[1].snap);
            let drops = (last + 1..=snap).filter(|_| self.drop_by_log);
            for what in std::iter::once(0).chain(drops) {
                let mut ns = *s;
                ns.log[s.len as usize] = what;
                ns.len += 1;
                out.push(ns);
            }
        }
        for n in 0..2 {
            self.node(s, n, out);
        }
        self.copy(s, out);
        if self.reads {
            self.reader(s, out);
        }
    }

    fn check_inv(&self, s: &FilesState, _: bool) -> Result<(), &'static str> {
        if let Some(broke) = s.broke {
            return Err(broke);
        }
        for n in (0..2).filter(|&n| !s.closed(n)) {
            let me = s.nodes[n];
            // its table's entries, and those a restart or a seal reads after its snapshot
            if me.first > me.old || me.first > me.snap || me.end < me.applied {
                return Err("Held");
            }
        }
        let [a, b] = s.nodes;
        let open = !s.closed(0) && !s.closed(1);
        if open
            && (a.applied == b.applied && a.old != b.old
                || a.snap == b.snap && a.snap_old != b.snap_old)
        {
            return Err("SameFiles");
        }
        Ok(())
    }

    fn check_step(&self, prev: &FilesState, next: &FilesState) -> Result<(), &'static str> {
        // (a disk's own entries go with the disk alone; what a switch takes back it says itself)
        let back = |n: usize| {
            let copied = next.closed(n) && !prev.closed(n);
            !copied && next.nodes[n].end < prev.nodes[n].end
        };
        let cut = |n: usize| prev.closed(n) && !next.closed(n) && next.nodes[n].end == 0;
        let lost = (0..2).any(|n| back(n) || cut(n));
        match next.wipes == prev.wipes && lost {
            true => Err("NeverBack"),
            false => Ok(()),
        }
    }
}

// ---- Keep ----

const LONG: usize = 7;
/// What a clock far ahead says, and by how much one is behind for it to be no more than two that differ.
const AHEAD: u8 = 20;
const SLACK: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Put {
    /// `late`: by a clock that is behind the last one's. `early`: by one that is far ahead.
    /// `ckpt`: an owner's checkpoint, in an owned stream. `alone`: by the clock, that is behind, of
    /// a leader that has not heard of most. `src`: when another cell took it, that it comes from (0: none).
    Write {
        late: bool,
        early: bool,
        ckpt: bool,
        alone: bool,
        src: u8,
    },
    Drop(Drop),
    Delete,
    /// An operator made the cell again from one disk: no clock said when (`core::form_alone`).
    Again,
}

/// Retention takes the entries below `to`, but a stream's newest `most` batches (of all it ever
/// has: what is written later takes the place of older ones), and every batch before `floor`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct Drop {
    to: u8,
    most: u8,
    halved: bool,
    floor: u8,
}

/// A read: what it is to give (a bit an entry), and what it did not find in the first of the
/// two places it looks in.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Reads {
    wants: u8,
    lacks: Option<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct KeepState {
    log: [Put; LONG],
    len: u8,
    /// A node: what it applied, and the entry its newest snapshot is of.
    applied: u8,
    snap: u8,
    /// Entries below it are off the node's log.
    first: u8,
    /// The batches in the node's own file for them (`old-N`), a bit each.
    old: u8,
    /// The file made for the next snapshot, and the entry that is to be of.
    next: Option<(u8, u8)>,
    read: Option<Reads>,
    crashes: u8,
    broke: bool,
}

struct Keep {
    places: u8,
    raised_for_new: bool,
    unlink_by_snap: bool,
    paired: bool,
    log_then_old: bool,
    /// Drops say an age too, and a clock may go back: a batch's time is its place, or three less.
    ages: bool,
    /// The stream has an owner, that writes checkpoints.
    owned: bool,
    /// What is kept past the log may be less by one than what the stream has (`Limits::halved`).
    halves: bool,
    capped_in_log: bool,
    floors_rise: bool,
    never_back: bool,
    takes_back: bool,
    over_floor: bool,
    /// One write may be by a clock far ahead.
    ahead: bool,
    /// A leader that has not heard of most clocks may write, and its own is behind.
    alone: bool,
    asks_most: bool,
    no_further: bool,
    /// Batches of another cell come, each of an early time or of one far ahead.
    moves: bool,
    in_order: bool,
    /// The cell is made again from one disk, once.
    forms: bool,
    no_time: bool,
    not_ahead: bool,
    pin: bool,
    pin_since: bool,
}

const KEEPS: Keep = Keep {
    places: 6,
    raised_for_new: true,
    unlink_by_snap: true,
    paired: true,
    log_then_old: true,
    ages: false,
    owned: false,
    halves: false,
    capped_in_log: true,
    floors_rise: true,
    never_back: true,
    takes_back: true,
    over_floor: true,
    ahead: false,
    alone: false,
    asks_most: true,
    no_further: true,
    moves: false,
    in_order: true,
    forms: false,
    no_time: true,
    not_ahead: true,
    pin: true,
    pin_since: true,
};

impl Drop {
    /// How many batches the stream has past the log, and in it: one that no class names has
    /// none there, and all here.
    fn past(&self) -> u8 {
        self.most.saturating_sub(self.halved as u8)
    }
    fn within(&self, capped: bool) -> u8 {
        if capped && self.most > 0 {
            self.most
        } else {
            u8::MAX
        }
    }
}

impl KeepState {
    /// What its leader's clock said as the entry at `at` was made.
    fn stamp(&self, at: u8) -> u8 {
        match self.log[at as usize - 1] {
            Put::Write { late: true, .. } | Put::Write { alone: true, .. } => at.saturating_sub(3),
            Put::Write { early: true, .. } => AHEAD,
            Put::Again => 0,
            _ => at,
        }
    }
}

fn bit(at: u8) -> u8 {
    1 << (at - 1)
}

impl Keep {
    /// The times of the first `n` entries as the table has them then, and the age that drops took
    /// (`Left::stamp`, `Left::drop`).
    fn times(&self, s: &KeepState, n: u8) -> ([u8; LONG], u8) {
        let (mut times, mut last, mut floor, mut prev) = ([0; LONG], 0, 0, 0);
        for at in 1..=n {
            let mut said = s.stamp(at);
            if self.asks_most && matches!(s.log[at as usize - 1], Put::Write { alone: true, .. }) {
                said = said.max(last);
            }
            if self.no_time && s.log[at as usize - 1] == Put::Again {
                said = last;
            }
            let mut ms = said;
            if self.never_back && said < last {
                ms = match self.takes_back && said + SLACK < last {
                    true if !self.no_further => floor,
                    true => said.max(if self.over_floor { floor } else { 0 }),
                    false => last,
                };
            }
            if self.takes_back {
                times[..at as usize]
                    .iter_mut()
                    .for_each(|t| *t = ms.min(*t));
            }
            (times[at as usize - 1], last) = (ms, ms);
            if let Put::Write { src, .. } = s.log[at as usize - 1] {
                if src > 0 {
                    // (`Table::copied`; one that came before may count as of an earlier time since)
                    let least = if prev > 0 && self.in_order {
                        times[prev - 1]
                    } else {
                        0
                    };
                    times[at as usize - 1] = src.max(least).min(ms);
                }
                prev = at as usize;
            }
            if let Put::Drop(d) = s.log[at as usize - 1] {
                let its = if self.not_ahead {
                    d.floor.min(ms)
                } else {
                    d.floor
                };
                floor = if self.floors_rise {
                    floor.max(its)
                } else {
                    its
                };
            }
        }
        (times, floor)
    }

    /// The table after the first `n` entries (`Table::apply`): the batches readers see, a bit
    /// each, and where retention took the log to.
    fn table(&self, s: &KeepState, n: u8) -> (u8, u8) {
        // (from which entry on which limits go, past the log and in it: `Left::limits`)
        let (mut all, mut oldest, mut limits) = (0u8, 1, vec![(0, u8::MAX, u8::MAX, true)]);
        let (times, floor) = self.times(s, n);
        let mut ckpt = u8::MAX;
        for (at, put) in (1..).zip(&s.log[..n as usize]) {
            match *put {
                Put::Write { ckpt: c, .. } => {
                    all |= bit(at);
                    ckpt = if c { at } else { ckpt };
                }
                Put::Delete => (all, ckpt) = (0, u8::MAX),
                Put::Again => {}
                Put::Drop(d) => {
                    oldest = oldest.max(d.to);
                    let (past, within) = (d.past(), d.within(self.capped_in_log));
                    let raised = (limits.last()).is_some_and(|l| past > l.1 || within > l.2);
                    if raised && self.raised_for_new {
                        limits.push((at, past, within, true));
                    } else if raised {
                        limits = vec![(0, past, within, true)];
                    }
                    for l in &mut limits {
                        (l.1, l.2) = (l.1.min(past), l.2.min(within));
                        l.3 = d.most > 0 && (l.3 || !self.pin_since);
                    }
                }
            }
        }
        let mut has = 0;
        for at in (1..=n).rev().filter(|&at| all & bit(at) != 0) {
            let newer = (all >> at).count_ones() as u8;
            let l = limits.iter().rfind(|l| l.0 <= at).unwrap_or(&limits[0]);
            let limit = if at >= oldest { l.2 } else { l.1 };
            if (self.pin && l.3 && at >= ckpt) || (newer < limit && times[at as usize - 1] >= floor)
            {
                has |= bit(at);
            }
        }
        (has, oldest)
    }

    /// The node's log and its own file have these batches.
    fn on_disk(s: &KeepState) -> u8 {
        !(bit(s.first) - 1) | s.old
    }
}

impl Model for Keep {
    type State = KeepState;

    fn init(&self) -> Vec<KeepState> {
        vec![KeepState {
            log: [Put::Write {
                late: false,
                early: false,
                ckpt: false,
                alone: false,
                src: 0,
            }; LONG],
            len: 0,
            applied: 0,
            snap: 0,
            first: 1,
            old: 0,
            next: None,
            read: None,
            crashes: 0,
            broke: false,
        }]
    }

    fn next(&self, s: &KeepState, out: &mut Vec<KeepState>) {
        let mut put = |p: Put| {
            if s.len < self.places {
                let mut ns = *s;
                ns.log[s.len as usize] = p;
                ns.len += 1;
                out.push(ns);
            }
        };
        let write = |late, early, ckpt| Put::Write {
            late,
            early,
            ckpt,
            alone: false,
            src: 0,
        };
        let more = |alone, src| Put::Write {
            late: false,
            early: false,
            ckpt: false,
            alone,
            src,
        };
        put(write(false, false, false));
        if self.owned {
            put(write(false, false, true));
        }
        if self.ages {
            put(write(true, false, false));
        }
        let early = |p: &Put| matches!(p, Put::Write { early: true, .. });
        if self.ahead && !s.log[..s.len as usize].iter().any(early) {
            put(write(false, true, false));
        }
        if self.alone {
            put(more(true, 0));
        }
        if self.moves {
            put(more(false, 1));
            put(more(false, AHEAD));
        }
        put(Put::Delete);
        if self.forms && !s.log[..s.len as usize].contains(&Put::Again) {
            put(Put::Again);
        }
        // (whoever leads, however old the table it goes by: `Core::retain`. One of less than was
        // dropped is as one of no more)
        let drops = s.log[..s.len as usize].iter();
        if drops.filter(|p| matches!(p, Put::Drop(_))).count() < 2 {
            for to in self.table(s, s.len).1..=s.len + 1 {
                for most in 0..3 {
                    let d = Drop {
                        to,
                        most,
                        ..Drop::default()
                    };
                    put(Put::Drop(d));
                    if self.halves && most > 0 {
                        put(Put::Drop(Drop { halved: true, ..d }));
                    }
                    // (the last is of a clock ahead of the entry's own)
                    for floor in (1..=s.len + 2).filter(|_| self.ages && most == 2) {
                        put(Put::Drop(Drop { floor, ..d }));
                    }
                }
            }
        }
        let (has, oldest) = self.table(s, s.applied);
        // Apply
        if s.applied < s.len {
            let mut ns = *s;
            ns.applied += 1;
            out.push(ns);
        }
        // Merge: what is kept of what the log lets go of next, in a file (`seg::seal`)
        if s.snap < s.applied && s.next.is_none() {
            let mut ns = *s;
            let old = has & (bit(oldest) - 1) & Self::on_disk(s);
            ns.next = Some((s.applied, old));
            if !self.paired {
                ns.old = old;
            }
            out.push(ns);
        }
        // Seal: the snapshot that names that file, and it is read from now on
        if let Some((upto, old)) = s.next {
            let mut ns = *s;
            (ns.snap, ns.old, ns.next) = (upto, old, None);
            out.push(ns);
        }
        // Unlink (`Core::begin`)
        let by = if self.unlink_by_snap {
            s.snap
        } else {
            s.applied
        };
        let gone = self.table(s, by).1;
        if gone > s.first {
            let mut ns = *s;
            ns.first = gone;
            out.push(ns);
        }
        // Crash
        if s.crashes < 1 {
            let mut ns = *s;
            (ns.applied, ns.next, ns.read, ns.crashes) = (s.snap, None, None, 1);
            out.push(ns);
        }
        // Read: a view of the table, then one place and then the other (`Batches::get`)
        let log = !(bit(s.first) - 1);
        let (one, two) = match self.log_then_old {
            true => (log, s.old),
            false => (s.old, log),
        };
        let mut ns = *s;
        ns.read = match s.read {
            None => Some(Reads {
                wants: has,
                lacks: None,
            }),
            Some(Reads { wants, lacks: None }) => Some(Reads {
                wants,
                lacks: Some(wants & !one),
            }),
            Some(Reads { lacks: Some(l), .. }) => {
                // (what retention or a delete took since, it need not give)
                ns.broke = l & !two & has != 0;
                None
            }
        };
        out.push(ns);
    }

    fn check_inv(&self, s: &KeepState, _: bool) -> Result<(), &'static str> {
        if s.broke {
            return Err("ReadsKept");
        }
        let has = self.table(s, s.applied).0;
        // (its last writes since a delete, and from the newest checkpoint on, if the stream was
        // in a class as that was written, and ever since)
        let (mut all, mut pinned, mut class, mut ckpt) = (0, 0, true, s.applied + 1);
        for (at, put) in (1..).zip(&s.log[..s.applied as usize]) {
            match put {
                Put::Write { ckpt: c, .. } => {
                    all |= bit(at);
                    ckpt = if *c { at } else { ckpt };
                    pinned = if *c {
                        bit(at) * class as u8
                    } else {
                        (pinned != 0) as u8 * (pinned | bit(at))
                    };
                }
                Put::Delete => (all, pinned, ckpt) = (0, 0, s.applied + 1),
                Put::Again => {}
                Put::Drop(d) => {
                    class = d.most > 0;
                    pinned *= class as u8;
                }
            }
        }
        let mut drops = s.log[..s.applied as usize].iter().filter_map(|p| match p {
            Put::Drop(d) => Some(*d),
            _ => None,
        });
        let (times, floor) = self.times(s, s.applied);
        let time = |at: u8| times[at as usize - 1];
        // (the least any drop let it keep, and the least age)
        let least = drops
            .clone()
            .map(|d| d.past() as usize)
            .min()
            .unwrap_or(LONG);
        let newest = (1..=s.applied).rev().filter(|&at| all & bit(at) != 0);
        let mut kept = newest.take(least).take_while(|&at| time(at) >= floor);
        if kept.any(|at| has & bit(at) == 0) {
            return Err("Kept");
        }
        // (the same by the true times, if no more than one clock was wrong at a time)
        let wrong = |p: &Put| matches!(p, Put::Write { late, src, .. } if *late || *src > 0);
        if !s.log[..s.applied as usize].iter().any(wrong) {
            let newest = (1..=s.applied).rev().filter(|&at| all & bit(at) != 0);
            // (what is written by a leader that has not heard of most is as old as what was before it)
            let alone = |at: &u8| matches!(s.log[*at as usize - 1], Put::Write { alone: true, .. });
            let since = |at: u8| (1..=at).rev().find(|at| !alone(at)).unwrap_or(0);
            let mut kept = newest.take(least).take_while(|&at| since(at) >= floor);
            if kept.any(|at| has & bit(at) == 0) {
                return Err("NotSoon");
            }
        }
        if pinned & !has != 0 {
            return Err("Pinned");
        }
        // (what comes after a checkpoint is not counted, though that one itself was let go of)
        let has_of_age = has & bit(ckpt).wrapping_sub(1);
        // (one that never was in a class shows all that its log has)
        let log = !(bit(self.table(s, s.applied).1) - 1);
        if drops.clone().all(|d| d.most == 0) && all & log & !has != 0 {
            return Err("Shown");
        }
        // (no more than the last drop says, wherever it is)
        if let Some(d) = drops.next_back() {
            let old = (1..=s.applied).any(|at| has_of_age & bit(at) != 0 && time(at) < floor);
            // (said without `Drop::within`, which the table goes by: 0 is a stream of no class)
            if d.most > 0 && has_of_age.count_ones() > d.most as u32 || old {
                return Err("AtMost");
            }
            // (the clocks were right at its place: all before was written by then)
            let right = |&at: &u8| s.stamp(at) == at && at + SLACK < floor;
            let due = (1..=s.applied).rev().find(right).unwrap_or(0);
            if has_of_age & ((1 << due) - 1) != 0 {
                return Err("Goes");
            }
            let new =
                s.applied > 0 && matches!(s.log[s.applied as usize - 1], Put::Write { src: 0, .. });
            if new && has & bit(s.applied) == 0 {
                return Err("Shown");
            }
        }
        // (every batch after the first that is seen is seen)
        if has != 0 && all & !(bit(has.trailing_zeros() as u8 + 1) - 1) != has {
            return Err("NoHole");
        }
        if has & !Self::on_disk(s) != 0 {
            return Err("Readable");
        }
        Ok(())
    }

    fn check_step(&self, prev: &KeepState, next: &KeepState) -> Result<(), &'static str> {
        let new = !(bit(prev.applied + 1) - 1);
        let (was, has) = (
            self.table(prev, prev.applied).0,
            self.table(next, next.applied).0,
        );
        // (a restart begins from the snapshot, and applies what it had again)
        if next.applied >= prev.applied && has & !new & !was != 0 {
            return Err("NoBack");
        }
        Ok(())
    }
}

// ---- Hole ----

const BATCHES: usize = 5;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
struct HoleState {
    /// By number, from 1: its place in the log (0: not there yet), and the place whose going takes
    /// it (0: it waits).
    place: [u8; BATCHES],
    due: [u8; BATCHES],
    len: u8,
    /// Retention took the places up to it.
    gone: u8,
    /// The batches that the writer was told are stored.
    acked: u8,
    /// How far a reader is that asks for page after page, and one that is sent what is applied.
    read: u8,
    live: u8,
    broke: Option<&'static str>,
}

struct Hole {
    by_shown: bool,
    after_last: bool,
    /// A batch that is due while it waits is forgotten: it may be sent again (`Table::forget`).
    forgets: bool,
    /// A batch is acknowledged once readers can see it, not once it is in the log;
    at_shown: bool,
    /// and so is one that is sent again while it waits.
    again_too: bool,
}

const HOLE: Hole = Hole {
    by_shown: true,
    after_last: true,
    forgets: true,
    at_shown: true,
    again_too: true,
};
/// The most entries of a log that a batch may be put in again.
const AGAIN: u8 = 8;

impl HoleState {
    /// The batches that readers saw (`Log::next`).
    fn end(&self) -> usize {
        self.due.iter().take_while(|&&d| d > 0).count()
    }
    fn there(&self, b: usize) -> bool {
        self.due[b] > self.gone
    }
    /// It was acknowledged, and no reader will ever see it.
    fn lost(&self, b: usize) -> bool {
        self.acked >> b & 1 > 0 && self.due[b] == 0 && self.place[b] == 0
    }
}

impl Hole {
    /// The first batch of a read, and what `Ends` says.
    fn begins(&self, s: &HoleState) -> usize {
        let mut all = 0..s.end();
        match self.after_last {
            true => all.rfind(|&b| !s.there(b)).map_or(0, |b| b + 1),
            false => all.find(|&b| s.there(b)).unwrap_or(s.end()),
        }
    }

    /// A reader that has all before `at` gets `b`.
    fn gets(&self, s: &mut HoleState, at: u8, b: usize) -> u8 {
        if b > at as usize && self.begins(s) < b {
            s.broke = Some("Told");
        }
        b as u8 + 1
    }
}

impl Model for Hole {
    type State = HoleState;

    fn init(&self) -> Vec<HoleState> {
        vec![HoleState::default()]
    }

    fn next(&self, s: &HoleState, out: &mut Vec<HoleState>) {
        // Apply(b), and all that waited for it is shown (`Table::take`)
        for b in (0..BATCHES).filter(|&b| s.place[b] == 0 && s.len < AGAIN) {
            let mut ns = *s;
            ns.len += 1;
            ns.place[b] = ns.len;
            ns.acked |= (!self.at_shown as u8) << b;
            for b in s.end()..BATCHES {
                if ns.place[b] == 0 {
                    break;
                }
                ns.due[b] = match self.by_shown {
                    true => ns.len,
                    false => ns.place[b],
                };
                ns.acked |= 1 << b;
                if ns.there(b) {
                    if ns.place[b] <= ns.gone {
                        ns.broke = Some("Lost");
                    }
                    let at = ns.live;
                    ns.live = self.gets(&mut ns, at, b);
                }
            }
            out.push(ns);
        }
        // Drop (`Table::forget`)
        if s.gone < s.len {
            let mut ns = *s;
            ns.gone += 1;
            let due = (s.end()..BATCHES).find(|&b| ns.place[b] == ns.gone);
            if let Some(b) = due.filter(|_| self.forgets) {
                ns.place[b] = 0;
            }
            out.push(ns);
        }
        // Again(b): a batch that waits is sent once more (`Table::plain` says `Duplicate`)
        for b in (s.end()..BATCHES).filter(|&b| s.place[b] > 0 && !self.again_too) {
            let mut ns = *s;
            ns.acked |= 1 << b;
            out.push(ns);
        }
        // Read
        let from = self.begins(s).max(s.read as usize);
        if let Some(b) = (from..s.end()).find(|&b| s.there(b)) {
            let mut ns = *s;
            ns.read = self.gets(&mut ns, s.read, b);
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &HoleState, _: bool) -> Result<(), &'static str> {
        if let Some(what) = s.broke {
            return Err(what);
        }
        if (0..BATCHES).any(|b| s.lost(b)) {
            return Err("Waits");
        }
        let read = |b| s.there(b) && self.begins(s) <= b;
        match (0..s.end()).any(|b| s.place[b] > s.gone && !read(b)) {
            true => Err("Kept"),
            false => Ok(()),
        }
    }
}

// ---- Clock ----

/// How long the log keeps an entry.
const AGE: i8 = 2;
/// How far a wrong clock is off.
const OFF: i8 = 3;

/// An entry, by the true time it was written at, what the leader said that was, and whether it had
/// not heard of every clock, so that it may have said a time to come.
type Aged = (i8, i8, bool);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct ClockState {
    /// The true time.
    now: i8,
    /// How far each node's clock is from it.
    off: [i8; 3],
    /// What each node that may lead (two do, one after another) was told of each clock: when, if
    /// that matters (`runs_on`), and how far off that was.
    heard: [[Option<(i8, i8)>; 3]; 2],
    log: [Option<Aged>; 2],
    broke: Option<&'static str>,
}

struct Clock {
    until: i8,
    drop_middle: bool,
    stamp_middle: bool,
    unheard_worst: bool,
    runs_on: bool,
    /// What a peer's clock is taken to be goes on while the machine sleeps.
    counts_sleep: bool,
    /// And no longer than some seconds.
    forgets: bool,
    /// An entry is stamped by the clocks alone, not by the stamp before it.
    stamp_afresh: bool,
    /// An old entry's stamp lets all before it go, whatever theirs say.
    drop_through: bool,
}

const CLOCK: Clock = Clock {
    until: 5,
    drop_middle: true,
    stamp_middle: true,
    unheard_worst: true,
    runs_on: true,
    counts_sleep: true,
    forgets: true,
    stamp_afresh: true,
    drop_through: true,
};

impl Clock {
    /// Between which times node `n` takes the true one to be (`Clocks::now`).
    fn bounds(&self, s: &ClockState, n: usize) -> (i8, i8) {
        let own = s.now + s.off[n];
        let of = |m: usize| match s.heard[n][m] {
            _ if m == n => Some(own),
            Some((at, off)) if !self.runs_on => Some(at + off),
            h => h.map(|(_, off)| s.now + off),
        };
        let middle = |unheard: i8| {
            let mut v: Vec<i8> = (0..3).map(|m| of(m).unwrap_or(unheard)).collect();
            if !self.unheard_worst {
                v = (0..3).filter_map(of).collect();
            }
            v.sort_unstable();
            v[(v.len() - 1) / 2]
        };
        let (low, high) = (middle(i8::MIN), middle(i8::MAX));
        (
            if self.drop_middle { low } else { own },
            if self.stamp_middle { high } else { own },
        )
    }
}

impl Model for Clock {
    type State = ClockState;

    fn init(&self) -> Vec<ClockState> {
        vec![ClockState {
            now: 0,
            off: [0; 3],
            heard: [[None; 3]; 2],
            log: [None; 2],
            broke: None,
        }]
    }

    fn next(&self, s: &ClockState, out: &mut Vec<ClockState>) {
        if s.now < self.until {
            let mut ns = *s;
            ns.now += 1;
            out.push(ns);
            // Sleep: every machine is suspended for that long (`mono` of node.rs)
            if !self.counts_sleep {
                let heard = ns.heard.iter_mut().flatten().flatten();
                heard.for_each(|h| h.1 -= 1);
                out.push(ns);
            }
        }
        for n in 0..3 {
            // Jump(n): one clock is wrong at a time, and that long after another was
            if (0..3).all(|m| m == n || s.off[m] == 0) {
                for off in [-OFF, 0, OFF].into_iter().filter(|&o| o != s.off[n]) {
                    let mut ns = *s;
                    ns.off[n] = off;
                    for h in ns.heard.iter_mut().filter(|_| self.forgets) {
                        let old = |m: usize| m != n && h[m].is_some_and(|w| w.1 != 0);
                        (0..3)
                            .filter(|&m| old(m))
                            .collect::<Vec<_>>()
                            .into_iter()
                            .for_each(|m| h[m] = None);
                    }
                    out.push(ns);
                }
            }
            if n == 2 {
                continue;
            }
            // Hear(n, m): `Said::clock`, first over every link, and twice a second
            for m in (0..3).filter(|&m| m != n) {
                let mut ns = *s;
                let at = if self.runs_on { 0 } else { s.now };
                ns.heard[n][m] = Some((at, s.off[m]));
                out.push(ns);
            }
            // Forget(n, m): it says no more (`clock::WORD`)
            for m in (0..3).filter(|&m| self.forgets && s.heard[n][m].is_some()) {
                let mut ns = *s;
                ns.heard[n][m] = None;
                out.push(ns);
            }
            // Restart(n)
            let mut ns = *s;
            ns.heard[n] = [None; 3];
            out.push(ns);
            // (a leader has heard of one other at least: it voted for it, over a link)
            let known = s.heard[n].iter().flatten().count();
            if known == 0 {
                continue;
            }
            let (low, high) = self.bounds(s, n);
            // Write(n) (`Core::give`)
            if let Some(i) = s.log.iter().position(|e| e.is_none()) {
                let last = s.log[..i].iter().flatten().map(|e| e.1).max();
                let mut ns = *s;
                let last = last.filter(|_| !self.stamp_afresh).unwrap_or(high);
                ns.log[i] = Some((s.now, high.max(last), known < 2));
                if known == 2 && ns.log[i].is_some_and(|e| e.1 > s.now) {
                    ns.broke = Some("NotAhead");
                }
                out.push(ns);
            }
            // Drop(n): all to the newest that is past its age (`Core::over`)
            let past = |e: &Aged| e.1 + AGE <= low;
            let old = match self.drop_through {
                true => s.log.iter().rposition(|e| e.as_ref().is_some_and(past)),
                false => s.log[0].as_ref().filter(|e| past(e)).map(|_| 0),
            };
            if let Some(to) = old {
                let mut ns = *s;
                ns.log = [s.log.get(to + 1).copied().flatten(), None];
                if s.log[..=to].iter().flatten().any(|e| s.now < e.0 + AGE) {
                    ns.broke = Some("Aged");
                }
                out.push(ns);
            }
            // (once a leader has heard of all, an entry whose time was no guess goes when it is due,
            // with all before it)
            let due = |e: &Aged| !e.2 && e.0 + AGE <= s.now;
            let last = s.log.iter().rposition(|e| e.as_ref().is_some_and(due));
            let runs = self.runs_on && self.counts_sleep;
            if known == 2 && runs && last.is_some_and(|i| old.is_none_or(|to| to < i)) {
                let mut ns = *s;
                ns.broke = Some("Goes");
                out.push(ns);
            }
        }
    }

    fn check_inv(&self, s: &ClockState, _: bool) -> Result<(), &'static str> {
        s.broke.map_or(Ok(()), Err)
    }
}

macro_rules! cases {
    ($($name:literal, $spec:literal, $expect:expr, $nightly:literal, $model:expr;)*) => {
        vec![$(Case {
            name: concat!("cell_log/", $name),
            spec: $spec,
            source_file: file!(),
            expect: $expect,
            nightly: $nightly,
            run: || -> CheckResult { check_safety(&$model) },
        }),*]
    };
}

#[rustfmt::skip]
pub fn cases() -> Vec<Case> {
    cases! {
        "MC_order", "CellOrder", None, false, ORDER;
        "MC_order_reads", "CellOrder", None, false, Order { reads: true, entries: 1, ..ORDER };
        "MC_order_copies", "CellOrder", None, false, Order { copies: 3, ..ORDER };
        "MC_order_copies_wipe", "CellOrder", None, false, Order { copies: 3, wipes: 1, crashes: 0, ..ORDER };
        "MC_order_terms", "CellOrder", None, false, Order { terms: 4, entries: 1, ends: false, ..ORDER };
        "MC_order_wipe", "CellOrder", None, false, Order { wipes: 1, crashes: 0, ..ORDER };
        "MC_order_wipe_crash", "CellOrder", None, false, Order { wipes: 1, ends: false, ..ORDER };
        "MC_order_wipes", "CellOrder", None, false, Order { wipes: 2, crashes: 0, ..ORDER };
        "MC_order_crashes", "CellOrder", None, false, Order { crashes: 2, ends: false, ..ORDER };
        "MC_order_form", "CellOrder", None, false, Order { blank: true, wipes: 2, crashes: 0, entries: 1, ..ORDER };
        "Nightly_order_terms3_crash", "CellOrder", None, true, Order { terms: 3, ..ORDER };
        "Nightly_order_wipes", "CellOrder", None, true, Order { wipes: 2, crashes: 0, entries: 3, ends: false, ..ORDER };
        "MC_order_unsynced_answer", "CellOrder", Some("NoLostAck"), false, Order { ends: false, synced_only: false, ack_copies: false, ..ORDER };
        "MC_order_unsynced_vote", "CellOrder", Some("OneOrder"), false, Order { vote_synced: false, ..ORDER };
        "MC_order_unsynced_ask", "CellOrder", Some("OneOrder"), false, Order { ends: false, asks_synced: false, ..ORDER };
        "MC_order_any_term", "CellOrder", Some("OneOrder"), false, Order { ends: false, own_term: false, terms: 4, entries: 1, ..ORDER };
        "MC_order_any_vote", "CellOrder", Some("OneOrder"), false, Order { ends: false, up_to_date: false, ..ORDER };
        "MC_order_ack_at_leader", "CellOrder", Some("NoLostAck"), false, Order { ack_committed: false, ..ORDER };
        "MC_order_ack_at_commit", "CellOrder", Some("Copies"), false, Order { ack_copies: false, copies: 3, ..ORDER };
        "MC_order_counts_lost", "CellOrder", Some("Copies"), false, Order { counts_new: false, copies: 3, wipes: 1, crashes: 0, entries: 1, ..ORDER };
        "MC_order_told_lost", "CellOrder", Some("Copies"), false, Order { told_new: false, copies: 3, wipes: 1, crashes: 0, entries: 1, ..ORDER };
        "MC_order_barrier_alone", "CellOrder", Some("ReadsAcked"), false, Order { ends: false, barrier_quorum: false, ..ORDER };
        "MC_order_again", "CellOrder", None, false, Order { again: true, ends: false, ..ORDER };
        "MC_order_again_wipe", "CellOrder", None, false, Order { again: true, ends: false, crashes: 0, wipes: 1, ..ORDER };
        "MC_order_again_own_log", "CellOrder", Some("NotBack"), false, Order { again: true, ends: false, first_barrier: false, ..ORDER };
        "MC_order_again_wipe_own_log", "CellOrder", Some("NotBack"), false, Order { again: true, ends: false, crashes: 0, wipes: 1, first_barrier: false, ..ORDER };
        "MC_order_barrier_early", "CellOrder", Some("ReadsAcked"), false, Order { ends: false, barrier_term: false, ..ORDER };
        "MC_order_any_tail", "CellOrder", Some("ReadsAcked"), false, Order { whole_tail: false, ..ORDER };
        "MC_order_blank_says", "CellOrder", Some("ReadsAcked"), false, Order { blank_silent: false, wipes: 1, crashes: 0, ..ORDER };
        "MC_order_read_all", "CellOrder", Some("NoPhantom"), false, Order { read_committed: false, reads: true, ..ORDER };
        "MC_order_old_name", "CellOrder", Some("OneOrder"), false, Order { ends: false, new_name: false, wipes: 1, crashes: 0, ..ORDER };
        "MC_order_two_form", "CellOrder", Some("OneOrder"), false, Order { ends: false, form_needs_all: false, wipes: 2, crashes: 0, ..ORDER };
        "MC_order_copy_any", "CellOrder", Some("NoLostAck"), false, Order { ends: false, copy_behind: false, ..ORDER };
        "MC_order_copy_vote", "CellOrder", Some("OneOrder"), false, Order { ends: false, copy_own_vote: false, ..ORDER };
        "MC_decide", "CellDecide", None, false, Decide { entries: 5, ..DECIDE };
        "MC_decide_owner", "CellDecide", None, false, Decide { ops: OWNER, entries: 5, ..DECIDE };
        "MC_decide_owner_deletes", "CellDecide", None, false, Decide { ops: OWNER_DELETES, entries: 5, ..DECIDE };
        "MC_decide_delete_twice", "CellDecide", Some("OneDelete"), false, Decide { rules: Rules { once: false, ..RULES }, ..DECIDE };
        "MC_decide_line", "CellDecide", None, false, Decide { ops: LINE, line: true, entries: 5, ..DECIDE };
        "MC_decide_line_passed", "CellDecide", Some("OneDelete"), false, Decide { ops: LINE, line: true, rules: Rules { in_line: false, ..RULES }, ..DECIDE };
        "MC_decide_old_owner_deletes", "CellDecide", Some("OneOwner"), false, Decide { ops: OWNER_DELETES, rules: Rules { by_owner: false, ..RULES }, ..DECIDE };
        "MC_decide_writer_again", "CellDecide", None, false, Decide { ops: WRITER_AGAIN, entries: 5, ..DECIDE };
        "MC_decide_old_writer_at_intake", "CellDecide", Some("OneWriter"), false, Decide { ops: WRITER_AGAIN, rules: Rules { writer_newer: false, ..RULES }, ..DECIDE };
        "MC_decide_at_intake", "CellDecide", Some("OneContent"), false, Decide { rules: Rules { decide: false, ..RULES }, ..DECIDE };
        "MC_decide_delete_at_intake", "CellDecide", Some("DeletedStays"), false, Decide { rules: Rules { fence: false, ..RULES }, ..DECIDE };
        "MC_decide_old_claim_at_intake", "CellDecide", Some("OneOwner"), false, Decide { ops: OWNER, rules: Rules { claim_older: false, ..RULES }, ..DECIDE };
        "MC_decide_new_claim_at_intake", "CellDecide", Some("OneOwner"), false, Decide { ops: OWNER, rules: Rules { claim_newer: false, ..RULES }, ..DECIDE };
        "MC_decide_owner_held", "CellDecide", Some("OneOwner"), false, Decide { ops: OWNER, rules: Rules { in_turn: false, ..RULES }, ..DECIDE };
        "MC_decide_owner_stuck", "CellDecide", Some("AckedShows"), false, Decide { ops: OWNER_GONE, rules: Rules { in_turn: false, ..RULES }, ..DECIDE };
        "MC_decide_last_refused", "CellDecide", Some("LastAgain"), false, Decide { ops: OWNER, rules: Rules { last_again: false, ..RULES }, ..DECIDE };
        "MC_decide_no_hold", "CellDecide", Some("NoGap"), false, Decide { rules: Rules { hold: false, ..RULES }, ..DECIDE };
        "MC_files", "CellFiles", None, false, FILES;
        "MC_files_reader", "CellFiles", None, false, Files { reads: true, wipes: 0, ..FILES };
        "Nightly_files", "CellFiles", None, true, Files { places: 5, ..FILES };
        "Nightly_files_crashes", "CellFiles", None, true, Files { crashes: 2, ..FILES };
        "Nightly_files_reader", "CellFiles", None, true, Files { reads: true, ..FILES };
        "MC_files_drop_by_clock", "CellFiles", Some("SameFiles"), false, Files { drop_by_log: false, ..FILES };
        "MC_files_drop_applied", "CellFiles", Some("Held"), false, Files { drop_sealed: false, ..FILES };
        "MC_files_any_copy", "CellFiles", Some("NeverBack"), false, Files { newer_only: false, ..FILES };
        "MC_files_sender_moves", "CellFiles", Some("Held"), false, Files { sender_newest: false, ..FILES };
        "MC_files_copy_holes", "CellFiles", Some("Held"), false, Files { no_holes: false, ..FILES };
        "MC_files_taker_runs", "CellFiles", Some("NeverBack"), false, Files { taker_still: false, ..FILES };
        "MC_files_copy_in_place", "CellFiles", Some("NeverBack"), false, Files { whole_first: false, ..FILES };
        "MC_files_half_switched", "CellFiles", Some("NeverBack"), false, Files { switch_again: false, ..FILES };
        "MC_files_silent", "CellFiles", Some("NoSilentGap"), false, Files { reads: true, say_gone: false, ..FILES };
        "MC_files_live_anywhere", "CellFiles", Some("NoSilentGap"), false, Files { reads: true, live_at_end: false, ..FILES };
        "MC_files_overflow", "CellFiles", Some("NoSilentGap"), false, Files { reads: true, overflow_reads: false, ..FILES };
        "MC_keep", "CellKeep", None, false, Keep { places: 5, ..KEEPS };
        "Nightly_keep", "CellKeep", None, true, KEEPS;
        "MC_keep_ages", "CellKeep", None, false, Keep { places: 4, ages: true, ..KEEPS };
        "Nightly_keep_ages", "CellKeep", None, true, Keep { places: 5, ages: true, ..KEEPS };
        "MC_keep_halves", "CellKeep", None, false, Keep { places: 5, halves: true, ..KEEPS };
        "MC_keep_owned", "CellKeep", None, false, Keep { places: 4, owned: true, ..KEEPS };
        "Nightly_keep_owned", "CellKeep", None, true, Keep { places: 5, owned: true, ..KEEPS };
        "MC_keep_no_pin", "CellKeep", Some("Pinned"), false, Keep { owned: true, pin: false, ..KEEPS };
        "MC_keep_pin_again", "CellKeep", Some("NoBack"), false, Keep { owned: true, pin_since: false, ..KEEPS };
        "MC_keep_uncapped", "CellKeep", Some("AtMost"), false, Keep { capped_in_log: false, ..KEEPS };
        "MC_keep_floor_falls", "CellKeep", Some("NoBack"), false, Keep { ages: true, floors_rise: false, ..KEEPS };
        "MC_keep_clock_back", "CellKeep", Some("Shown"), false, Keep { ages: true, never_back: false, ..KEEPS };
        "MC_keep_ahead", "CellKeep", None, false, Keep { places: 4, ages: true, ahead: true, ..KEEPS };
        "Nightly_keep_ahead", "CellKeep", None, true, Keep { places: 5, ages: true, ahead: true, ..KEEPS };
        "MC_keep_ahead_for_good", "CellKeep", Some("Goes"), false, Keep { ages: true, ahead: true, takes_back: false, ..KEEPS };
        "MC_keep_under_floor", "CellKeep", Some("Shown"), false, Keep { ages: true, over_floor: false, ..KEEPS };
        "MC_keep_alone", "CellKeep", None, false, Keep { places: 4, ages: true, ahead: true, alone: true, ..KEEPS };
        "MC_keep_moved", "CellKeep", None, false, Keep { places: 4, ages: true, moves: true, ..KEEPS };
        "MC_keep_too_far_back", "CellKeep", Some("NotSoon"), false, Keep { ages: true, ahead: true, no_further: false, ..KEEPS };
        "MC_keep_alone_goes_back", "CellKeep", Some("NotSoon"), false, Keep { ages: true, alone: true, asks_most: false, ..KEEPS };
        "MC_keep_moved_out_of_order", "CellKeep", Some("NoHole"), false, Keep { places: 4, ages: true, moves: true, in_order: false, ..KEEPS };
        "MC_keep_formed", "CellKeep", None, false, Keep { places: 4, ages: true, forms: true, ..KEEPS };
        "MC_keep_form_says_a_time", "CellKeep", Some("NotSoon"), false, Keep { ages: true, forms: true, no_time: false, ..KEEPS };
        "MC_keep_clock_ahead", "CellKeep", Some("Shown"), false, Keep { ages: true, not_ahead: false, ..KEEPS };
        "MC_keep_raised", "CellKeep", Some("NoBack"), false, Keep { raised_for_new: false, ..KEEPS };
        "MC_keep_drop_first", "CellKeep", Some("Readable"), false, Keep { unlink_by_snap: false, ..KEEPS };
        "MC_keep_one_file", "CellKeep", Some("Readable"), false, Keep { paired: false, ..KEEPS };
        "MC_keep_old_then_log", "CellKeep", Some("ReadsKept"), false, Keep { log_then_old: false, ..KEEPS };
        "MC_hole", "CellHole", None, false, HOLE;
        "MC_hole_as_it_was", "CellHole", Some("Told"), false, Hole { by_shown: false, after_last: false, forgets: false, ..HOLE };
        "MC_hole_hidden", "CellHole", Some("Kept"), false, Hole { by_shown: false, ..HOLE };
        "MC_hole_open", "CellHole", Some("Lost"), false, Hole { forgets: false, ..HOLE };
        "MC_hole_acks_at_once", "CellHole", Some("Waits"), false, Hole { at_shown: false, ..HOLE };
        "MC_hole_acks_again", "CellHole", Some("Waits"), false, Hole { again_too: false, ..HOLE };
        "MC_clock", "CellClock", None, false, CLOCK;
        "Nightly_clock", "CellClock", None, true, Clock { until: 7, ..CLOCK };
        "MC_clock_drop_by_own", "CellClock", Some("Aged"), false, Clock { drop_middle: false, ..CLOCK };
        "MC_clock_stamp_by_own", "CellClock", Some("NotAhead"), false, Clock { stamp_middle: false, ..CLOCK };
        "MC_clock_unheard_left_out", "CellClock", Some("Aged"), false, Clock { unheard_worst: false, ..CLOCK };
        "MC_clock_stands_still", "CellClock", Some("Aged"), false, Clock { runs_on: false, ..CLOCK };
        "MC_clock_sleeps", "CellClock", Some("Aged"), false, Clock { counts_sleep: false, ..CLOCK };
        "MC_clock_heard_for_ever", "CellClock", Some("NotAhead"), false, Clock { forgets: false, ..CLOCK };
        "MC_clock_stamp_after_last", "CellClock", Some("NotAhead"), false, Clock { stamp_afresh: false, ..CLOCK };
        "MC_clock_drop_in_turn", "CellClock", Some("Goes"), false, Clock { drop_through: false, ..CLOCK };
    }
}
