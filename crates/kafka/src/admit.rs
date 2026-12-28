//! Who may use the listener, and how much (`Admission`): the one thing the listener asks of an
//! edition. Core's is `Operator`, one token the operator configures for one topic prefix, with
//! nothing to meter or refuse. An edition with tenants implements the trait over its own keys
//! (a key lease that a revocation ends, a tenant's quotas and rate) and gives the listener that
//! type: `Door<A>` is generic over it, so each call is a direct one that `Operator`'s no-ops
//! compile out of, never through a `dyn`.

use leader0_wire::keys::constant_time_eq;
use std::future::Future;

/// What a signed-in token may do: its topics' prefix (each `(topic, partition)` is the owned
/// stream `{prefix}kafka/{topic}/{partition}`), whether it reads and writes, and the edition's
/// own handle on its tenant (`Admission::Tenant`), which `admit` and `used` are given back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grant<T> {
    pub prefix: String,
    pub read: bool,
    pub write: bool,
    pub tenant: T,
    /// The token or key the listener reaches the nodes with for this grant's requests, so that
    /// the nodes check, count and limit its tenant themselves. None: the listener's own
    /// `node_token`.
    pub token: Option<String>,
}

/// Why `admit` refuses: the tenant is at a quota (a partition is answered `POLICY_VIOLATION`),
/// or over its rate past the longest wait (`REQUEST_TIMED_OUT`: the client tries again).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    Quota(String),
    Rate,
}

/// What a tenant used, for an edition that keeps a ledger (`Admission::used`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Use {
    Requests,
    /// Records acknowledged as stored, and the bytes of the record sets that carried them.
    AppendedEvents,
    AppendedWireBytes,
    /// The bytes of the record batches sent to consumers.
    ReadBytes,
}

/// Who may use the listener, and how much.
pub trait Admission: Send + Sync + 'static {
    /// The edition's handle on a signed-in tenant. Core's: none.
    type Tenant: Send + Sync + 'static;

    /// The grant `token` (a SASL/PLAIN password) signs in to. None: refused.
    fn sign_in(&self, token: &str) -> impl Future<Output = Option<Grant<Self::Tenant>>> + Send;

    /// The grant a signed-in connection's `token` holds now, asked before each of its
    /// requests: a revoked token's connection closes at its next request, and one whose
    /// grant changed is served by the new one. None: the connection is closed.
    fn recheck(&self, token: &str) -> impl Future<Output = Option<Grant<Self::Tenant>>> + Send;

    /// Admits `bytes` more to `stream`: within the tenant's quotas, and its rate (it waits its
    /// turn first).
    fn admit(
        &self,
        tenant: &Self::Tenant,
        stream: &str,
        bytes: u64,
    ) -> impl Future<Output = Result<(), Refused>> + Send;

    /// Adds `n` to what the tenant used. None kept by default.
    fn used(&self, _tenant: &Self::Tenant, _what: Use, _n: u64) {}

    /// Charges a lookup that reads without sending what it reads (a ListOffsets by timestamp
    /// scans its partition from the start) against the tenant's rate alone. It is asked twice,
    /// holding nothing: before the scan with 0 bytes (it waits for what the tenant owes; refused,
    /// nothing is scanned), and after it with the bytes the scan read (charged, so that the
    /// tenant's next request waits for them). None by default.
    fn seek(
        &self,
        _tenant: &Self::Tenant,
        _bytes: u64,
    ) -> impl Future<Output = Result<(), Refused>> + Send {
        async { Ok(()) }
    }
}

/// Core's admission: the operator's one token, for one prefix, reading and writing, with no
/// quota, rate or ledger. Its recheck is its sign-in: the token is the config's for the
/// process's life.
#[derive(Clone, Debug)]
pub struct Operator {
    pub token: String,
    pub prefix: String,
}

impl Admission for Operator {
    type Tenant = ();

    async fn sign_in(&self, token: &str) -> Option<Grant<()>> {
        constant_time_eq(token.as_bytes(), self.token.as_bytes()).then(|| Grant {
            prefix: self.prefix.clone(),
            read: true,
            write: true,
            tenant: (),
            token: None,
        })
    }

    async fn recheck(&self, token: &str) -> Option<Grant<()>> {
        self.sign_in(token).await
    }

    async fn admit(&self, _: &(), _: &str, _: u64) -> Result<(), Refused> {
        Ok(())
    }
}

#[cfg(test)]
mod props_admit {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: the operator's token is the only password the listener takes. Any other,
        /// one byte off or a prefix of it, is refused at sign-in and at every recheck.
        #[test]
        fn only_the_operators_token_signs_in(token in "[a-z0-9]{1,24}", other in "[a-z0-9]{0,24}") {
            let op = Operator { token: token.clone(), prefix: "acme/".into() };
            let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let want = Grant { prefix: "acme/".into(), read: true, write: true, tenant: (), token: None };
            prop_assert_eq!(rt.block_on(op.sign_in(&token)), Some(want.clone()));
            prop_assert_eq!(rt.block_on(op.recheck(&token)), Some(want));
            prop_assert_eq!(rt.block_on(op.admit(&(), "acme/kafka/t/0", 1 << 20)), Ok(()));
            // (and no seek is charged: the operator's token is held to no rate)
            prop_assert_eq!(rt.block_on(op.seek(&(), 1 << 30)), Ok(()));
            op.used(&(), Use::Requests, 1);
            if other != token {
                prop_assert_eq!(rt.block_on(op.sign_in(&other)), None);
                prop_assert_eq!(rt.block_on(op.recheck(&other)), None);
            }
        }
    }
}
