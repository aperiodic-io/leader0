//! The gateway's Kafka door (`Config::listen_kafka`, off unless given): Core's listener
//! (`leader0_kafka`, docs/KAFKA-COMPATIBILITY.md) with the gateway's tenancy as its
//! admission (`TenantAdmission`).

use crate::admit::{self, Held};
use crate::frames::Shared;
use leader0_kafka::admit::{Admission, Grant, Refused, Use};
use leader0_wire::keys::constant_time_eq;
use leader0_wire::serve::TokenConfig;
use std::sync::Arc;

/// Who signs in at the Kafka door, and how much it may do: the gateway's tenancy, the same one
/// the other doors hold (`Shared`): one rate, one ledger and one key lease a tenant, whichever
/// door it comes through.
pub struct TenantAdmission {
    pub shared: Shared,
}

/// A tenant's grant at the Kafka door: its topics under its first prefix, with its rights, and
/// with `Config::forward_tokens` the token or key it signed in with, which its requests reach
/// the nodes with. None for an open prefix (not ending in `/` or `.`): its topics' streams
/// (`{prefix}kafka/...`) would be another prefix's.
fn grant(
    cfg: &TokenConfig,
    held: Arc<dyn Held>,
    token: Option<&str>,
) -> Option<Grant<Arc<dyn Held>>> {
    let prefix = &cfg.prefixes[0];
    if !prefix.ends_with(['/', '.']) {
        tracing::warn!("kafka: prefix {prefix:?} is open (end it in / or .): not signed in");
        return None;
    }
    Some(Grant {
        prefix: prefix.clone(),
        read: cfg.read,
        write: cfg.write,
        tenant: held,
        token: token.map(String::from),
    })
}

/// The tenancy's refusal as the listener's.
fn refused(r: admit::Refused) -> Refused {
    match r {
        admit::Refused::Quota(why) => Refused::Quota(why),
        admit::Refused::Rate => Refused::Rate,
    }
}

impl Admission for TenantAdmission {
    type Tenant = Arc<dyn Held>;

    /// A tenant's token of the config (every one compared to its end, as at the other doors:
    /// a miss takes as long as a hit), else a key the nodes take now (`Admit::key`, asked again
    /// every `frames::KEY_TTL`). A key no node could say anything of signs nothing in.
    async fn sign_in(&self, token: &str) -> Option<Grant<Arc<dyn Held>>> {
        let mut found = None;
        for (cfg, held) in &self.shared.tenants {
            if constant_time_eq(token.as_bytes(), cfg.token.as_bytes()) {
                found = Some((cfg, held));
            }
        }
        let forwarded = self.shared.forwards().then_some(token);
        if let Some((cfg, held)) = found {
            return grant(cfg, held.clone(), forwarded);
        }
        match self.shared.admit.key(token).await {
            Ok(g) => g.and_then(|(cfg, held)| grant(&cfg, held, forwarded)),
            Err(e) => {
                tracing::warn!("kafka: a key no node could say anything of: {e:#}");
                None
            }
        }
    }

    /// The same lookup, before each request: a revoked key's connection closes at its next.
    async fn recheck(&self, token: &str) -> Option<Grant<Arc<dyn Held>>> {
        self.sign_in(token).await
    }

    async fn admit(&self, held: &Arc<dyn Held>, stream: &str, bytes: u64) -> Result<(), Refused> {
        held.admit(stream, bytes).await.map_err(refused)
    }

    /// A ListOffsets by timestamp's scan: before it (0 bytes) what the tenant owes is waited
    /// for, past the longest wait refused; after it, the bytes it read are the tenant's in its
    /// usage and against its rate, charged in turn however long the turn (several scans let in
    /// together each owe theirs).
    async fn seek(&self, held: &Arc<dyn Held>, bytes: u64) -> Result<(), Refused> {
        if bytes == 0 {
            return held.rate(0).await.map_err(refused);
        }
        held.meter(admit::Use::ReadBytes, bytes);
        // Limitation: the limiter takes no charge past its longest wait, so this waits for a turn
        // at it, a task a connection (at most `max_conns`); a limiter that takes a debt outright
        // would answer at once
        while held.rate(bytes).await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        Ok(())
    }

    fn used(&self, held: &Arc<dyn Held>, what: Use, n: u64) {
        let what = match what {
            Use::Requests => admit::Use::Requests,
            Use::AppendedEvents => admit::Use::AppendedEvents,
            Use::AppendedWireBytes => {
                // (the bytes appended too, as every door counts them: a record set is what a
                // consumer fetches back)
                held.meter(admit::Use::AppendedBytes, n);
                admit::Use::AppendedWireBytes
            }
            Use::ReadBytes => admit::Use::ReadBytes,
        };
        held.meter(what, n);
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::admit::testing::{Counted, Room};
    use crate::admit::{Admit, Use as GwUse};
    use proptest::prelude::*;

    fn token(token: &str, prefixes: Vec<String>, read: bool, write: bool) -> TokenConfig {
        TokenConfig {
            token: token.into(),
            prefixes,
            read,
            write,
            append_bytes_per_s: None,
        }
    }

    fn door(counted: &Arc<Counted>, tokens: &[TokenConfig]) -> TenantAdmission {
        let client = leader0_client::Client::connect(&["tcp://127.0.0.1:1"], "nodes").unwrap();
        let admit = counted.clone() as Arc<dyn Admit>;
        let shared = Shared::new(client, "nodes", tokens, admit).unwrap();
        TenantAdmission { shared }
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    }

    fn scope<T>(g: Option<Grant<T>>) -> Option<(String, bool, bool)> {
        g.map(|g| (g.prefix, g.read, g.write))
    }

    /// Why: a scan's bytes are owed once it has read them. Several scans let in together (each
    /// found the tenant owing nothing) are each charged, in turn, however long the turn: one
    /// refused charge would make the next scans free, and every byte read is the tenant's in
    /// its usage.
    #[test]
    fn every_scan_is_charged_what_it_read_however_many_ran_at_once() {
        let counted = Counted::new();
        let door = door(&counted, &[]);
        let rt = rt();
        let mib = 1 << 20;
        let held = counted.held("scans/", Some(("scans".into(), mib)));
        // (both let in before either is charged)
        assert_eq!(rt.block_on(door.seek(&held, 0)), Ok(()));
        assert_eq!(rt.block_on(door.seek(&held, 0)), Ok(()));
        let started = crate::clock::now();
        assert_eq!(rt.block_on(door.seek(&held, 2 * mib)), Ok(()));
        // (the second owes past the longest wait behind the first: it waits its turn)
        assert_eq!(rt.block_on(door.seek(&held, 2 * mib)), Ok(()));
        assert!(crate::clock::elapsed(started) < std::time::Duration::from_secs(5));
        let read = counted.used("scans/", GwUse::ReadBytes);
        assert_eq!(read, 4 * mib, "both scans' bytes are read");
        assert_eq!(
            rt.block_on(door.seek(&held, 0)),
            Err(Refused::Rate),
            "and owed"
        );
    }

    proptest! {
        /// Why: a Kafka client signs in as a tenant of the config with that tenant's token, to
        /// its first prefix and with its rights, at sign-in and at every recheck; any other
        /// password that is no key the nodes take (one byte off, a prefix of it) is refused.
        #[test]
        fn a_configs_token_signs_in_to_its_first_prefix_and_no_other_does(
            toks in proptest::collection::btree_set("[a-z0-9]{1,12}", 1..4),
            other in "[a-z0-9]{0,12}",
            read in any::<bool>(),
            write in any::<bool>(),
        ) {
            let toks: Vec<String> = toks.into_iter().collect();
            let cfgs: Vec<TokenConfig> = toks.iter().map(|t| {
                token(t, vec![format!("{t}/"), "shared/".into()], read, write)
            }).collect();
            let door = door(&Counted::new(), &cfgs);
            let rt = rt();
            for t in &toks {
                let want = Some((format!("{t}/"), read, write));
                prop_assert_eq!(scope(rt.block_on(door.sign_in(t))), want.clone());
                prop_assert_eq!(scope(rt.block_on(door.recheck(t))), want);
            }
            if !toks.contains(&other) {
                prop_assert!(rt.block_on(door.sign_in(&other)).is_none());
                prop_assert!(rt.block_on(door.recheck(&other)).is_none());
            }
        }

        /// Why: with `forward_tokens` a Kafka client's requests reach the nodes with the token
        /// or key it signed in with (`Grant::token`), so the nodes check, count and limit it
        /// themselves, as at the other doors; without, with the gateway's `node_token`.
        #[test]
        fn a_grant_names_the_token_it_signed_in_with_when_forwarding(
            forward in any::<bool>(),
            tenant in "[a-z]{1,8}",
            secret in "[a-z0-9]{8,16}",
        ) {
            let counted = Counted::new();
            let cfg = serde_json::json!({
                "listen_kafka": "127.0.0.1:0", "forward_tokens": forward,
                "nodes": ["tcp://127.0.0.1:1"], "node_token": "nodes",
                "tokens": [{"token": "tok", "prefixes": ["acme/"]}],
            });
            let cfg: crate::Config = serde_json::from_value(cfg).unwrap();
            let shared = Shared::open(&cfg, |_| counted.clone() as Arc<dyn Admit>).unwrap();
            let door = TenantAdmission { shared };
            let key = format!("pk_{tenant}_k1_{secret}");
            counted.grant(&key, &format!("{tenant}/"), Room::None);
            let rt = rt();
            for t in ["tok", key.as_str()] {
                let token = rt.block_on(door.sign_in(t)).unwrap().token;
                prop_assert_eq!(token, forward.then(|| t.to_string()));
                let token = rt.block_on(door.recheck(t)).unwrap().token;
                prop_assert_eq!(token, forward.then(|| t.to_string()));
            }
        }

        /// Why: a key is good at the Kafka door only while the nodes take it. Revoked, the
        /// recheck before the connection's next request finds no grant, and the listener closes
        /// the connection (`Admission::recheck`); a key the nodes never gave signs nothing in.
        #[test]
        fn a_revoked_keys_recheck_finds_nothing(tenant in "[a-z]{1,8}", secret in "[a-z0-9]{8,16}") {
            let counted = Counted::new();
            let key = format!("pk_{tenant}_k1_{secret}");
            let door = door(&counted, &[]);
            let rt = rt();
            prop_assert!(rt.block_on(door.sign_in(&key)).is_none());
            counted.grant(&key, &format!("{tenant}/"), Room::None);
            let want = Some((format!("{tenant}/"), true, true));
            prop_assert_eq!(scope(rt.block_on(door.sign_in(&key))), want.clone());
            prop_assert_eq!(scope(rt.block_on(door.recheck(&key))), want);
            counted.revoke(&key);
            prop_assert!(rt.block_on(door.recheck(&key)).is_none());
            prop_assert!(rt.block_on(door.sign_in(&key)).is_none());
        }

        /// Why: with no node to say whether a key is good, nothing is allowed on a guess: the
        /// key signs nothing in, and a connection signed in with it closes at its next request;
        /// a config's token, which asks no node, still signs in.
        #[test]
        fn a_key_no_node_can_check_signs_nothing_in(tenant in "[a-z]{1,8}", secret in "[a-z0-9]{8,16}") {
            let unsaid = Counted::unsaid();
            let door = door(&unsaid, &[token("tok", vec!["acme/".into()], true, true)]);
            let rt = rt();
            let key = format!("pk_{tenant}_k1_{secret}");
            prop_assert!(rt.block_on(door.sign_in(&key)).is_none());
            prop_assert!(rt.block_on(door.recheck(&key)).is_none());
            let want = Some(("acme/".to_string(), true, true));
            prop_assert_eq!(scope(rt.block_on(door.recheck("tok"))), want);
        }

        /// Why: a topic is the stream `{prefix}kafka/...`, written with the nodes' token. Under
        /// an open prefix (`acme`, not `acme/`) it would be another tenant's (`acmekafka/`'s), so
        /// a token or key of an open prefix signs nothing in at the Kafka door (Core's listener
        /// refuses one in its config the same way, `Config::check`).
        #[test]
        fn an_open_prefix_signs_nothing_in(name in "[a-z]{1,8}", end in prop_oneof![Just(""), Just("-"), Just("x")]) {
            let counted = Counted::new();
            let open = format!("{name}{end}");
            let door = door(&counted, &[
                token("tok-open", vec![open.clone()], true, true),
                token("tok-dot", vec![format!("{name}.")], true, true),
            ]);
            let rt = rt();
            prop_assert!(rt.block_on(door.sign_in("tok-open")).is_none());
            prop_assert!(rt.block_on(door.recheck("tok-open")).is_none());
            prop_assert!(rt.block_on(door.sign_in("tok-dot")).is_some());
            let key = format!("pk_{name}_k1_secret123");
            counted.grant(&key, &open, Room::None);
            prop_assert!(rt.block_on(door.sign_in(&key)).is_none());
        }

        /// Why: what the Kafka door appends is the tenant's, as through the other doors: within
        /// its quota (else `Quota`, which the client is answered `POLICY_VIOLATION`) and its
        /// rate (`Rate`), and counted in its ledger, each count where the other doors put it.
        #[test]
        fn the_door_admits_and_meters_as_the_tenancy_says(bytes in 1u64..1 << 20, n in 1u64..1000) {
            let counted = Counted::new();
            let door = door(&counted, &[]);
            let rt = rt();
            let free = counted.quota(Room::None);
            prop_assert_eq!(rt.block_on(door.admit(&free, "a/kafka/t/0", bytes)), Ok(()));
            let full = counted.quota(Room::Full);
            let refused = rt.block_on(door.admit(&full, "a/kafka/t/0", bytes));
            prop_assert!(matches!(refused, Err(Refused::Quota(_))), "{:?}", refused);
            let slow = counted.held("slow/", Some(("slow".into(), 1)));
            // (the first goes ahead, and owes days at a byte a second: the next would wait them)
            let big = (bytes + 1) << 20;
            prop_assert_eq!(rt.block_on(door.admit(&slow, "slow/kafka/t/0", big)), Ok(()));
            let refused = rt.block_on(door.admit(&slow, "slow/kafka/t/0", big));
            prop_assert_eq!(refused, Err(Refused::Rate));
            for (what, at) in [
                (Use::Requests, GwUse::Requests),
                (Use::AppendedEvents, GwUse::AppendedEvents),
                (Use::AppendedWireBytes, GwUse::AppendedWireBytes),
                (Use::ReadBytes, GwUse::ReadBytes),
            ] {
                door.used(&free, what, n);
                prop_assert_eq!(counted.used_by(&free, at), n);
            }
            // (and the bytes appended, as every door counts them: a record set is what a
            // consumer fetches back)
            prop_assert_eq!(counted.used_by(&free, GwUse::AppendedBytes), n);
            // a timestamp lookup's scan: what it read against the rate, and as read; before the
            // next scan (0 bytes) what the tenant owes is waited for, past the longest wait
            // refused
            prop_assert_eq!(rt.block_on(door.seek(&free, 0)), Ok(()));
            prop_assert_eq!(rt.block_on(door.seek(&free, bytes)), Ok(()));
            prop_assert_eq!(counted.used_by(&free, GwUse::ReadBytes), n + bytes);
            let slow = counted.held("seeker/", Some(("seeker".into(), 1)));
            prop_assert_eq!(rt.block_on(door.seek(&slow, 0)), Ok(()));
            prop_assert_eq!(rt.block_on(door.seek(&slow, (bytes + 1) << 20)), Ok(()));
            prop_assert_eq!(rt.block_on(door.seek(&slow, 0)), Err(Refused::Rate));
        }
    }
}
