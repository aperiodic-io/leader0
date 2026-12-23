//! An owned stream's owner on a node: an SDK asks a node (`Kind::Owner`, `OwnerReq`) and the node
//! runs the owner for it, one call an operation. A node alone serves it here (`Local`); a cluster's
//! layer gives its own (`Ext::owner`), over the stream's nodes, and shares what is below: a fork's
//! lock and host, a node's batches read, an error's answer to the client, and `owned::decide`.

use crate::addon::Addon;
use crate::owned::decide;
use anyhow::{Context, Result};
use leader0_wire::proto::{Batch, Control, Frame, Kind, OwnerCode, OwnerResp, Refused};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Weak};

mod local;
pub use local::{Alone, Local};

/// What a fork's copier asks of the owners that serve it (`addon::Addon::fork`): the node alone
/// (`Alone`), or the stream's nodes (a cluster's owner). The copy is the addon's, the same on both.
pub trait ForkHost: Send + Sync {
    /// An owned stream's owner, as `takeover` gives it.
    type Owner: Send;
    /// Each copy of owned stream `stream` as its node answers, one that is no log of an
    /// owner's among them (`from_zero`).
    fn copies(&self, stream: &str) -> impl Future<Output = Result<Vec<Copy>>> + Send;
    /// The batches of owner log `epoch` of `stream` that copy `node` (`Copy::node`) holds from
    /// `seq`, below `end` (`Control::FetchLog`: what a node holds, read or not), about
    /// `max_bytes` of them.
    fn fetch_log(
        &self,
        node: usize,
        stream: &str,
        run: (u64, u64, u64),
        max_bytes: u32,
    ) -> impl Future<Output = Result<Vec<Batch>>> + Send;
    /// What a reader of this node reads (`c`, a read).
    fn read(&self, c: &Control) -> impl Future<Output = Result<Frame>> + Send;
    /// Takes `stream` over at `epoch`, above every owner before it.
    fn takeover(
        &self,
        stream: &str,
        epoch: u64,
    ) -> impl Future<Output = Result<Self::Owner>> + Send;
    /// Appends `events` (time in µs, payload) as one batch at the owner's next sequence
    /// number, which it returns.
    fn append(
        &self,
        o: &mut Self::Owner,
        events: &[(u64, &[u8])],
    ) -> impl Future<Output = Result<u64>> + Send;
    /// The sequence number the owner's next event takes.
    fn next_seq(&self, o: &Self::Owner) -> u64;
}

/// The streams forks copy into on this node, each locked while one does: a fork asked again
/// (its client gave up; the node goes on) waits for the one running.
#[derive(Default)]
#[doc(hidden)] // (a cluster's owners' too: `ext::Ext::owner`)
pub struct Copying(parking_lot::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>);

impl Copying {
    fn of(&self, to: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut forks = self.0.lock();
        forks.retain(|_, l| l.strong_count() > 0);
        let l = forks.get(to).and_then(Weak::upgrade);
        l.unwrap_or_else(|| {
            let l = Arc::new(tokio::sync::Mutex::new(()));
            forks.insert(to.into(), Arc::downgrade(&l));
            l
        })
    }

    /// `OwnerReq::Fork` by the addon on `host`: its answer, and the fork's owner if it copied.
    pub async fn fork<A: Addon, H: ForkHost>(
        &self,
        host: &H,
        (from, at): (&str, u64),
        (to, epoch): (&str, u64),
    ) -> Result<(OwnerResp, Option<H::Owner>)> {
        let lock = self.of(to);
        let _copying = lock.lock().await;
        let (o, bytes) = A::fork(host, from, at, to, epoch).await?;
        let (whole, epoch, len) = match &o {
            Some(o) => (false, epoch, host.next_seq(o)),
            None => (true, 0, at + 1),
        };
        let at = OwnerResp::Forked {
            whole,
            epoch,
            len,
            bytes,
        };
        Ok((at, o))
    }
}

/// A node's copy as it answered: its index, its runs, how far it holds them, its checkpoint.
#[derive(Clone, Debug)]
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub struct Copy {
    pub node: usize,
    pub log: Vec<(u64, u64)>,
    pub held: u64,
    pub ckpt: Option<u64>,
}

/// The copy an owner takes over from: the one whose log is of the newest owner, then the one
/// that holds it furthest (model rule `stamp_epoch`: by the epoch of the log a copy took, not
/// by its last entry's writer). The log's epoch is that of its last run starting at or below
/// what the copy holds (rule `rank_held`): a copy that took a newer owner's runs and holds
/// less than their inherited prefix (a catch-up whose source went) ranks by the run it holds
/// to, never above an older copy holding an acknowledged entry. (A node of this release hands
/// a promise's runs cut there already; one before it, whole.)
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn best(copies: &[Copy]) -> Option<&Copy> {
    decide::best(copies)
}

/// Whether a copy's runs are a log of the owner's: none, or the first from 0 (else `run_of`
/// finds no run below it). One that is not is passed over as malformed, never taken over.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn from_zero(log: &[(u64, u64)]) -> bool {
    decide::from_zero(log)
}

/// The epoch of the run that holds `seq`, and where that run ends.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn run_of(log: &[(u64, u64)], seq: u64) -> (u64, u64) {
    decide::run_of(log, seq)
}

/// A node's answer of batches (`Kind::Batches`: `u32` length, batch, each whole), or its
/// refusal in its own words.
#[doc(hidden)] // (an addon's fork: `addon::Addon::fork`)
pub fn batches(f: &leader0_wire::proto::Frame) -> Result<Vec<Batch>> {
    let body = &f.body;
    anyhow::ensure!(f.kind == Kind::Batches, "{}", String::from_utf8_lossy(body));
    let (mut out, mut at) = (vec![], 0);
    while at < body.len() {
        let n = body.get(at..at + 4).context("batches cut short")?;
        let n = u32::from_le_bytes(n.try_into().expect("4 bytes")) as usize;
        let end = (at + 4).checked_add(n).filter(|&e| e <= body.len());
        out.push(Batch::parse(
            body.slice(at + 4..end.context("batches cut short")?),
        )?);
        at = end.expect("checked");
    }
    Ok(out)
}

fn refusal(code: OwnerCode, at: u64, why: impl Into<String>) -> OwnerResp {
    OwnerResp::Refused {
        code,
        at,
        why: why.into(),
    }
}

/// What an owner's error `e` answers: a node's refusal at a majority (`Refused`) or a fork's
/// (`addon::Addon::fork_refused`) by its code; any other is an outcome not known.
#[doc(hidden)] // (a cluster's owners' too: `ext::Ext::owner`)
pub fn answer_of<A: Addon>(e: &anyhow::Error) -> OwnerResp {
    let why = format!("{e:#}");
    if let Some((code, at)) = A::fork_refused(e) {
        return refusal(code, at, why);
    }
    match e.downcast_ref::<Refused>() {
        Some(Refused::Fenced(f)) => refusal(OwnerCode::Fenced, *f, why),
        Some(Refused::Deleted(f)) => refusal(OwnerCode::Deleted, *f, why),
        Some(Refused::Malformed) => refusal(OwnerCode::Malformed, 0, why),
        // (the stream exists, as a plain writer's: no owner's to claim)
        Some(Refused::Written) => refusal(OwnerCode::Exists, 0, why),
        None => refusal(OwnerCode::Unknown, 0, why),
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use leader0_wire::proto::{MAX_BATCH_BYTES, MAX_EVENTS_PER_BATCH};

    /// Why: a promise's returned runs must start at zero to be a log an owner can rank
    /// (`Owner::takeover`, model `Promise`): a malformed copy is passed over, never adopted.
    #[test]
    fn a_copy_s_runs_start_at_zero_or_are_malformed() {
        assert!(from_zero(&[]));
        assert!(from_zero(&[(1, 0), (2, 3)]));
        assert!(!from_zero(&[(1, 2)]));
    }

    fn copy(node: usize, log: &[(u64, u64)], held: u64) -> Copy {
        Copy {
            node,
            log: log.to_vec(),
            held,
            ckpt: None,
        }
    }

    /// Why: figure 8 (the model's `MC_owned_last_entry_rank`): a copy that took a newer
    /// owner's log outranks one whose last entry is of a middle owner, whatever their
    /// lengths; between copies of one owner's log, the longer wins.
    #[test]
    fn the_best_copy_is_of_the_newest_owner_then_the_longest() {
        let a = copy(0, &[(1, 0), (3, 1)], 1);
        let b = copy(1, &[(2, 0)], 2);
        assert_eq!(best(&[a.clone(), b.clone()]).unwrap().node, 0);
        let c = copy(2, &[(1, 0), (3, 1)], 3);
        assert_eq!(best(&[a, b, c]).unwrap().node, 2);
    }

    /// Why: the model's `MC_owned_split_unheld_rank` (rule `rank_held`): a copy that took a
    /// newer owner's runs and holds less than their inherited prefix (a catch-up whose source
    /// went) ranks by the run it holds to, below an older copy holding an acknowledged entry
    /// of that prefix (as a node before this release hands it, its runs whole); once it holds
    /// to the newer run's start, it ranks by it.
    #[test]
    fn a_copy_short_of_its_newer_run_ranks_by_the_run_it_holds_to() {
        let short = copy(0, &[(1, 0), (2, 2)], 1);
        let older = copy(1, &[(1, 0)], 2);
        assert_eq!(best(&[short.clone(), older.clone()]).unwrap().node, 1);
        let filled = copy(2, &[(1, 0), (2, 2)], 2);
        assert_eq!(best(&[short, older, filled]).unwrap().node, 2);
    }

    /// Why (the model's `MC_owned_checkpoint_deleted_handed`): a node that missed a delete
    /// hands over the deleted log's checkpoint at 0, where the stream created again holds
    /// another owner's event; the claim takes it, and reads no checkpoint there, or the
    /// deleted stream's. A checkpoint counts only where its copy's log is the owner's.
    #[test]
    fn a_takeover_takes_no_checkpoint_off_its_log() {
        let ck = |mut c: Copy, k| {
            c.ckpt = Some(k);
            c
        };
        let missed = ck(copy(2, &[(1, 0), (4, 1)], 1), 0);
        let new = copy(1, &[(5, 0)], 1);
        let log = decide::runs(&new, 7);
        assert!(decide::handed(&[new.clone(), missed.clone()], &log, 1).is_none());
        // (one on the log, the latest of those below its length)
        let on = ck(copy(0, &[(5, 0)], 2), 1);
        let log = decide::runs(&on, 7);
        let got = decide::handed(&[missed, ck(new, 0), on.clone()], &log, 2).unwrap();
        assert_eq!((got.node, got.ckpt), (0, Some(1)));
        // (none at the log's length: past what the owner knows acknowledged)
        let past = ck(copy(1, &[(5, 0), (7, 2)], 3), 2);
        assert_eq!(decide::handed(&[on, past], &log, 2).unwrap().node, 0);
    }

    /// Why: what the owner fetches of its log, to read it or to catch a node up, ends where
    /// the log is acknowledged (`len`): its own run has no end, and a batch past `len` is one
    /// an append that failed left on a node, which `read` returned as the log's (the Go
    /// owner's review). Older runs end where the next starts.
    #[test]
    fn a_fetch_ends_where_the_log_is_acknowledged() {
        let log = [(1, 0), (2, 4), (5, 6)];
        assert_eq!(decide::fetch_bound(&log, 9, 7).unwrap(), (5, 9));
        assert_eq!(decide::fetch_bound(&log, 9, 4).unwrap(), (2, 6));
        assert_eq!(decide::fetch_bound(&log, 5, 4).unwrap(), (2, 5));
    }

    /// Why: the owner's log is the copy's as far as the copy holds it, then its own: a run
    /// past where the copy holds is a loser's, and would put its entries on the log.
    #[test]
    fn the_log_taken_is_cut_where_the_copy_holds_it() {
        assert_eq!(
            decide::runs(&copy(0, &[(1, 0), (2, 4)], 3), 5),
            vec![(1, 0), (5, 3)]
        );
        assert_eq!(
            decide::runs(&copy(0, &[(1, 0), (2, 4)], 6), 5),
            vec![(1, 0), (2, 4), (5, 6)]
        );
        assert_eq!(decide::runs(&copy(0, &[], 0), 5), vec![(5, 0)]);
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 4), (2, 6));
        assert_eq!(run_of(&[(1, 0), (2, 4), (5, 6)], 9), (5, u64::MAX));
    }

    #[test]
    fn a_read_is_cut_exactly_at_the_wire_batch_limits() {
        let room = MAX_BATCH_BYTES as u64 - 4096;
        let ev = u64::from(MAX_EVENTS_PER_BATCH);
        // the first batch is taken whole, however large
        assert!(!decide::overfull(0, 0, room * 3, ev * 3));
        // bytes: the last that fits, one past it
        assert!(!decide::overfull(room - 10, 1, 10, 1));
        assert!(decide::overfull(room - 10, 1, 11, 1));
        // events: the last that fits, one past it
        assert!(!decide::overfull(1, ev - 1, 1, 1));
        assert!(decide::overfull(1, ev - 1, 1, 2));
        // sums, not products
        assert!(decide::overfull(room / 2 + 1, 1, room / 2, 1));
        assert!(!decide::overfull(3, ev / 2, 3, ev / 2));
    }

    /// Why (mutants): two forks into one stream take turns on one lock while either has it, and
    /// a stream no fork copies into any more leaves nothing behind.
    #[test]
    fn forks_into_one_stream_share_a_lock_until_neither_runs() {
        let c = Copying::default();
        let one = c.of("b");
        assert!(Arc::ptr_eq(&one, &c.of("b")), "a lock of its own");
        assert!(!Arc::ptr_eq(&one, &c.of("c")));
        assert_eq!(c.of("d").try_lock().map(|_| c.0.lock().len()).ok(), Some(2));
        drop(one);
        let _d = c.of("d");
        assert_eq!(c.0.lock().keys().collect::<Vec<_>>(), ["d"]);
    }
}

#[cfg(test)]
mod props_batches {
    use super::*;
    use crate::node::LocalNode;
    use bytes::Bytes;
    use leader0_wire::proto::{LogId, OWNER, OwnerReq, encode_owner};
    use proptest::prelude::*;

    proptest! {
        /// Why: an owner reads a peer's batches (a fetch of its log, a fork's read): each whole
        /// with its length before it, and a body cut anywhere, or of another kind (the peer's
        /// refusal), is an error, never a panic or a batch read short.
        #[test]
        fn a_node_s_batches_read_back_and_a_cut_body_is_refused(
            n in 0usize..4, cut in any::<prop::sample::Index>(),
        ) {
            let log = LogId { stream: "s".into(), writer: OWNER.into(), epoch: 1 };
            let (mut body, mut want, mut ends) = (vec![], vec![], vec![0]);
            for k in 0..n as u64 {
                let b = Batch::encode(&log, k, &[(k, b"x")]).unwrap();
                body.extend_from_slice(&(b.len() as u32).to_le_bytes());
                body.extend_from_slice(&b);
                want.push(k);
                ends.push(body.len());
            }
            let f = |b: &[u8], kind| Frame::new(kind, 1, Bytes::copy_from_slice(b));
            let got = batches(&f(&body, Kind::Batches)).unwrap();
            prop_assert_eq!(got.iter().map(|b| b.id.first_seq).collect::<Vec<_>>(), want);
            // (cut at a batch's end: the whole ones before it; anywhere else: refused)
            let k = cut.index(body.len() + 1);
            let got = batches(&f(&body[..k], Kind::Batches));
            match ends.iter().position(|&e| e == k) {
                Some(i) => prop_assert_eq!(got.unwrap().len(), i),
                None => prop_assert!(got.is_err()),
            }
            // (a length that frames bytes that are no batch)
            prop_assert!(batches(&f(&[3, 0, 0, 0, 1, 2, 3], Kind::Batches)).is_err());
            let e = batches(&f(b"refused", Kind::Error)).unwrap_err();
            prop_assert!(e.to_string().contains("refused"));
        }
    }

    /// Why: what an owner's error answers its client: a node's refusal at a majority by its
    /// code (the SDKs say `Refused` of it), anything else an outcome not known.
    #[test]
    fn an_owner_s_error_answers_its_code() {
        let code = |e: anyhow::Error| match answer_of::<crate::addon::NoAddon>(&e) {
            OwnerResp::Refused { code, at, .. } => (code, at),
            r => panic!("{r:?}"),
        };
        assert_eq!(code(Refused::Fenced(4).into()), (OwnerCode::Fenced, 4));
        assert_eq!(code(Refused::Deleted(5).into()), (OwnerCode::Deleted, 5));
        assert_eq!(code(Refused::Malformed.into()), (OwnerCode::Malformed, 0));
        // (a stream a plain writer wrote: no owner's to claim)
        assert_eq!(code(Refused::Written.into()), (OwnerCode::Exists, 0));
        assert_eq!(code(anyhow::anyhow!("lost")), (OwnerCode::Unknown, 0));
    }

    /// Why: a peer's owner's `Own` with its batch in binary is a node's request: from a client
    /// it is refused (it would write past the owner), and only a `Control::Own` is one.
    #[tokio::test]
    async fn an_owner_s_batch_to_a_peer_is_a_peer_s_alone() {
        let d = tempfile::tempdir().unwrap();
        let mut c = crate::node::NodeConfig::single(1, "a", d.path().into(), "tok".into());
        c.target_copies = 1;
        let n = LocalNode::open(c).await.unwrap();
        let own = Control::Own {
            stream: "s".into(),
            epoch: 1,
            log: vec![(1, 0)],
            batch: None,
            gone: 0,
            acked: 0,
            ckpt: None,
            handed: false,
        };
        let frame = |own| Frame::new(Kind::Owner, 1, encode_owner(&OwnerReq::Peer { own }, b""));
        let peer = crate::node::Ident::Peer(2, 0);
        let e = n
            .handle(frame(own.clone()), crate::node::Ident::Client)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("non-peer"), "{e:#}");
        let e = n.handle(frame(Control::Status), peer).await.unwrap_err();
        assert!(e.to_string().contains("Control::Own"), "{e:#}");
    }
}
