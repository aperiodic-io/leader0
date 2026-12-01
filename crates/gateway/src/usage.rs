//! The usage ledger (docs/SERVICE-PLAN.md §4, "Metering"): what each tenant appended and read
//! through this gateway, written every interval as one record to the tenant's ledger stream
//! (`ledger`) in the cluster itself, and what it stores, sampled from the nodes
//! (`Control::Stored`). A record is appended under the batch identity rule, so a retry of it
//! is stored once; an interval whose record the gateway could not store, or that it died
//! before writing, is lost, in the tenant's favour. What a tenant used over a period is the
//! sum of its records (`total`): a function of the ledger, the same whenever it is asked.

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

/// The ledger streams' prefix. No request of either door names a stream under it, and no
/// tenant's token is given a prefix that reaches it (`precog_node::keys::reaches_ledger`).
pub use precog_node::keys::LEDGER;

/// The ledger stream of the tenant whose streams are under `prefix`.
pub fn ledger(prefix: &str) -> String {
    format!("{LEDGER}{prefix}")
}

/// What a tenant did since the last record, through either door (the frames door adds to
/// the same one: `crate::frames::Ledgers`).
pub use crate::frames::Metered as Counts;

/// Events sent to a reader: their bytes as it got them.
pub fn read(c: &Counts, events: &[precog_client::Event]) {
    let bytes: usize = events.iter().map(|e| e.payload.len()).sum();
    c.read_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
}

/// What the nodes said a tenant stores (`Control::Stored`), summed over the `nodes` that
/// answered of `of`: each of a stream's copies is counted, so a tenant's stored bytes are
/// `bytes` over its class's copies when every node answered.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stored {
    pub bytes: u64,
    pub streams: u64,
    pub nodes: u32,
    pub of: u32,
}

/// The ledger's record format. 1 (a record without `v`, before #168, refused by
/// `Record::decode`): `appended_bytes` is the requests' bodies, with no wire bytes of their
/// own. 2: `appended_bytes` logical, `appended_wire_bytes` wire.
pub const RECORD_VERSION: u32 = 2;

/// A record without `v` is of format 1, which `Record::decode` refuses by name.
fn version_1() -> u32 {
    1
}

/// One record of a ledger: what the tenant did in `[from_ms, to_ms)` through one gateway.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    #[serde(default = "version_1")]
    pub v: u32,
    pub from_ms: u64,
    pub to_ms: u64,
    #[serde(default)]
    pub requests: u64,
    #[serde(default)]
    pub appended_events: u64,
    #[serde(default)]
    pub appended_bytes: u64,
    #[serde(default)]
    pub read_bytes: u64,
    #[serde(default)]
    pub appended_wire_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored: Option<Stored>,
}

impl Default for Record {
    fn default() -> Record {
        Record {
            v: RECORD_VERSION,
            from_ms: 0,
            to_ms: 0,
            requests: 0,
            appended_events: 0,
            appended_bytes: 0,
            read_bytes: 0,
            appended_wire_bytes: 0,
            stored: None,
        }
    }
}

impl Record {
    /// A record of a ledger, as a gateway wrote it: of `RECORD_VERSION`, another refused.
    pub fn decode(b: &[u8]) -> anyhow::Result<Record> {
        serde_json::from_slice::<Record>(b)?.checked()
    }

    fn checked(self) -> anyhow::Result<Record> {
        anyhow::ensure!(
            self.v == RECORD_VERSION,
            "a usage record of format {}: this gateway reads format {RECORD_VERSION}",
            self.v
        );
        Ok(self)
    }

    /// The counts since the last record, taken (they start again from 0); None if there is
    /// nothing to record.
    pub fn take(c: &Counts, from_ms: u64, to_ms: u64, stored: Option<Stored>) -> Option<Record> {
        let take = |n: &AtomicU64| n.swap(0, Ordering::Relaxed);
        let r = Record {
            from_ms,
            to_ms,
            requests: take(&c.requests),
            appended_events: take(&c.appended_events),
            appended_bytes: take(&c.appended_bytes),
            read_bytes: take(&c.read_bytes),
            appended_wire_bytes: take(&c.appended_wire_bytes),
            stored,
            ..Default::default()
        };
        let nothing = Record {
            from_ms,
            to_ms,
            ..Default::default()
        };
        (r != nothing).then_some(r)
    }
}

/// What a tenant used over a period: the sums of its records, and the last sample of what it
/// stores.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Usage {
    pub requests: u64,
    pub appended_events: u64,
    pub appended_bytes: u64,
    pub read_bytes: u64,
    /// The bytes the appends' requests carried (`appended_bytes` is what they hold).
    pub appended_wire_bytes: u64,
    /// The newest sample in the period, and when it was taken.
    pub stored: Option<Stored>,
    pub stored_at_ms: u64,
}

impl Usage {
    /// `r` counted, if its interval ends in `[from_ms, to_ms)`: each record counts in
    /// exactly one of two periods that meet, whatever order the gateways' records come in.
    /// Of two samples taken at the same instant (two gateways' records), the one more nodes
    /// answered, then the one of more bytes: any order of the records gives the same.
    pub fn add(&mut self, r: &Record, from_ms: u64, to_ms: u64) {
        if r.to_ms < from_ms || r.to_ms >= to_ms {
            return;
        }
        self.requests += r.requests;
        self.appended_events += r.appended_events;
        self.appended_bytes += r.appended_bytes;
        self.read_bytes += r.read_bytes;
        self.appended_wire_bytes += r.appended_wire_bytes;
        // (a sample by when, whether every node answered, how many did, and the rest of it:
        // the larger of two is kept, and two that rank alike are the same sample)
        let rank = |at: u64, s: Stored| (at, s.nodes == s.of, s.nodes, s.bytes, s.streams, s.of);
        let had = self.stored.map(|s| rank(self.stored_at_ms, s));
        if let Some((at, _, nodes, bytes, streams, of)) =
            had.max(r.stored.map(|s| rank(r.to_ms, s)))
        {
            let s = Stored {
                bytes,
                streams,
                nodes,
                of,
            };
            (self.stored, self.stored_at_ms) = (Some(s), at);
        }
    }
}

impl Usage {
    /// `add` of a record as a ledger holds it. One outside the period counts nothing in it,
    /// whatever its format; one inside it of another format is refused (`Record::decode`).
    pub fn add_bytes(&mut self, b: &[u8], from_ms: u64, to_ms: u64) -> anyhow::Result<()> {
        let r: Record = serde_json::from_slice(b)?;
        if (from_ms..to_ms).contains(&r.to_ms) {
            self.add(&r.checked()?, from_ms, to_ms);
        }
        Ok(())
    }
}

/// The usage of the records whose interval ends in `[from_ms, to_ms)` (`Usage::add`).
pub fn total(records: impl IntoIterator<Item = Record>, from_ms: u64, to_ms: u64) -> Usage {
    let mut u = Usage::default();
    for r in records {
        u.add(&r, from_ms, to_ms);
    }
    u
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn record() -> impl Strategy<Value = Record> {
        let sample = prop::option::of((0u64..1000, 1u32..=3));
        (0u64..100, 0u64..5, 0u64..1000, sample).prop_map(|(to_ms, n, bytes, stored)| Record {
            v: RECORD_VERSION,
            appended_wire_bytes: bytes / 3,
            from_ms: to_ms.saturating_sub(10),
            to_ms,
            requests: n + 1,
            appended_events: n,
            appended_bytes: bytes,
            read_bytes: bytes / 2,
            stored: stored.map(|(bytes, nodes)| Stored {
                bytes,
                streams: 1,
                nodes,
                of: 3,
            }),
        })
    }

    /// Why: a record of format 1 (no `v`: `appended_bytes` its requests' wire bytes) was
    /// written only before #168, by no release kept since. Read as format 2, an invoice would
    /// count its appends' wire bytes as none; it is refused, naming its format.
    #[test]
    fn a_record_of_format_1_is_refused_naming_its_format() {
        let r = Record::default();
        let b = serde_json::to_vec(&r).unwrap();
        assert_eq!(Record::decode(&b).unwrap(), r);
        for old in [
            &br#"{"from_ms":0,"to_ms":1}"#[..],
            br#"{"v":1,"from_ms":0,"to_ms":1}"#,
        ] {
            let e = Record::decode(old).unwrap_err().to_string();
            assert!(
                e.contains("format 1") && e.contains("reads format 2"),
                "{e}"
            );
        }
    }

    /// Why: a ledger is read whole for any period (`Http::usage`). A record of format 1 outside
    /// the period asked for costs that period nothing, so it must not refuse it: only one
    /// inside it is refused, naming its format.
    #[test]
    fn a_record_of_format_1_refuses_only_the_periods_it_is_in() {
        let new = serde_json::to_vec(&Record {
            to_ms: 50,
            requests: 2,
            ..Default::default()
        })
        .unwrap();
        let old = br#"{"from_ms":0,"to_ms":10,"requests":1}"#;
        let mut u = Usage::default();
        u.add_bytes(old, 20, 100).unwrap();
        u.add_bytes(&new, 20, 100).unwrap();
        assert_eq!(u.requests, 2);
        let e = Usage::default()
            .add_bytes(old, 0, 100)
            .unwrap_err()
            .to_string();
        assert!(e.contains("format 1"), "{e}");
    }

    proptest! {
        /// Why: an invoice is a period's usage. Two periods that meet must count every
        /// record once between them, in whatever order the ledger is read (several gateways
        /// write it), and a period asked twice must be the same.
        #[test]
        fn periods_that_meet_count_every_record_once_in_any_order(
            records in prop::collection::vec(record(), 0..40), cut in 0u64..110, seed: u64,
        ) {
            let all = total(records.clone(), 0, u64::MAX);
            let (a, b) = (total(records.clone(), 0, cut), total(records.clone(), cut, u64::MAX));
            prop_assert_eq!(a.requests + b.requests, all.requests);
            prop_assert_eq!(a.appended_events + b.appended_events, all.appended_events);
            prop_assert_eq!(a.appended_bytes + b.appended_bytes, all.appended_bytes);
            prop_assert_eq!(a.read_bytes + b.read_bytes, all.read_bytes);
            prop_assert_eq!(a.appended_wire_bytes + b.appended_wire_bytes, all.appended_wire_bytes);
            let sum = |f: fn(&Record) -> u64| records.iter().map(f).sum::<u64>();
            prop_assert_eq!(all.requests, sum(|r| r.requests));
            prop_assert_eq!(all.appended_bytes, sum(|r| r.appended_bytes));
            prop_assert_eq!(all.appended_wire_bytes, sum(|r| r.appended_wire_bytes));
            // the newest sample, and in the second period if it has one
            let newest = records.iter().filter(|r| r.stored.is_some()).map(|r| r.to_ms).max();
            prop_assert_eq!(all.stored.map(|_| all.stored_at_ms), newest);
            prop_assert_eq!(b.stored.is_some(), newest.is_some_and(|t| t >= cut));
            let mut shuffled = records.clone();
            let n = shuffled.len().max(1);
            shuffled.rotate_left(seed as usize % n);
            shuffled.reverse();
            // the whole of it, in any order: of two samples at the same instant, the one of
            // more nodes, and then of more bytes, is the newest
            let again = total(shuffled, 0, u64::MAX);
            prop_assert_eq!(&again, &all);
        }
    }

    /// Why: an invoice must not depend on which gateway's record is read first. Two records
    /// that end at the same millisecond with samples of 30 bytes from three nodes and 20 from
    /// two gave 20 or 30 by the order they were read in (the audit of 2026-11-27, finding 6).
    #[test]
    fn of_two_samples_at_one_instant_the_one_more_nodes_answered_is_taken_in_either_order() {
        let at = |bytes, nodes| Record {
            from_ms: 0,
            to_ms: 10,
            stored: Some(Stored {
                bytes,
                streams: 1,
                nodes,
                of: 3,
            }),
            ..Default::default()
        };
        for records in [[at(30, 3), at(20, 2)], [at(20, 2), at(30, 3)]] {
            assert_eq!(total(records, 0, 100).stored.map(|s| s.bytes), Some(30));
        }
    }

    /// Why: a record is read back by a later release, and a record of an interval in which
    /// nothing was sampled says nothing of what is stored.
    #[test]
    fn a_record_reads_back_and_one_with_nothing_in_it_is_not_written() {
        let c = Counts::default();
        assert_eq!(Record::take(&c, 0, 10, None), None);
        c.appended_bytes.store(7, Ordering::Relaxed);
        c.appended_events.store(1, Ordering::Relaxed);
        c.requests.store(2, Ordering::Relaxed);
        c.read_bytes.store(3, Ordering::Relaxed);
        let r = Record::take(&c, 0, 10, None).unwrap();
        assert_eq!(
            (
                r.requests,
                r.appended_events,
                r.appended_bytes,
                r.read_bytes
            ),
            (2, 1, 7, 3)
        );
        assert_eq!(Record::take(&c, 10, 20, None), None, "taken");
        let json = serde_json::to_string(&r).unwrap();
        assert!(!json.contains("stored"), "{json}");
        assert_eq!(serde_json::from_str::<Record>(&json).unwrap(), r);
        let sample = Stored {
            bytes: 9,
            streams: 1,
            nodes: 2,
            of: 3,
        };
        let s = Record::take(&c, 10, 20, Some(sample)).unwrap();
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(
            serde_json::from_str::<Record>(&json).unwrap().stored,
            Some(sample)
        );
        assert_eq!(ledger("acme/"), "_usage/acme/");
        // one of this format says both
        c.appended_bytes.store(90, Ordering::Relaxed);
        c.appended_wire_bytes.store(12, Ordering::Relaxed);
        let new = Record::take(&c, 20, 30, None).unwrap();
        let json = serde_json::to_string(&new).unwrap();
        assert!(json.contains(r#""v":2"#), "{json}");
        let u = total([Record::decode(json.as_bytes()).unwrap()], 0, 100);
        assert_eq!((u.appended_bytes, u.appended_wire_bytes), (90, 12));
    }
}
