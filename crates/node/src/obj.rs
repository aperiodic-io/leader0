//! The object-store layer the packs (`packs.rs`) and the archive (`archive.rs`) share: a
//! store's calls, each with its owner's deadline, and the envelope and log-run codecs of
//! their objects.

use crate::proto::{Batch, LogId};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use std::sync::Arc;

/// A store, and its calls each given up at the owner's deadline (and a test's faults): the
/// packs' (`Packs`) and an archive destination's (`archive::Dest`).
#[allow(async_fn_in_trait)] // (implemented in this workspace only: no caller needs its bounds)
pub trait Bucket: Sync {
    fn store(&self) -> &Arc<dyn ObjectStore>;

    /// One call to the store (`what`: "GET", "PUT"...), given up at the deadline.
    fn call<T: Send>(
        &self,
        what: &str,
        f: impl Future<Output = object_store::Result<T>> + Send,
    ) -> impl Future<Output = object_store::Result<T>> + Send;

    /// The object at `path`, whole; None: the store holds none. Nothing larger than `max`
    /// bytes is read into memory.
    async fn get_object(&self, path: &Path, max: u64) -> Result<Option<(ObjectMeta, Bytes)>> {
        let got = match self.call("GET", self.store().get(path)).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            got => got?,
        };
        let size = got.meta.size;
        ensure!(
            size <= max,
            "{path}: {size} bytes, over the {max} it can be"
        );
        let meta = got.meta.clone();
        Ok(Some((meta, self.call("GET", got.bytes()).await?)))
    }

    async fn put_object(
        &self,
        path: &Path,
        bytes: Bytes,
        mode: PutMode,
    ) -> object_store::Result<()> {
        let opts = PutOptions {
            mode,
            ..Default::default()
        };
        let put = self.store().put_opts(path, bytes.into(), opts);
        self.call("PUT", put).await.map(|_| ())
    }

    /// Removes the object at `path`; one already gone is gone.
    async fn delete_object(&self, path: &Path) -> Result<()> {
        match self.call("DELETE", self.store().delete(path)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// All the store holds under `dir`. The deadline is a page's, not the listing's: a
    /// store that holds much is listed as long as each page comes.
    async fn list_objects(&self, dir: &Path) -> object_store::Result<Vec<ObjectMeta>> {
        let (mut pages, mut all) = (self.store().list(Some(dir)), vec![]);
        while let Some(m) = self.call("LIST", pages.try_next()).await? {
            all.push(m);
        }
        Ok(all)
    }
}

/// An object: its magic, its format's version, its body, then a CRC-32C of all before it.
pub fn seal(magic: &[u8; 4], version: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 9);
    out.extend_from_slice(magic);
    out.push(version);
    out.extend_from_slice(body);
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// The body of the object `b` is, or why it is none: damaged, another kind, another version.
pub fn unseal<'a>(magic: &[u8; 4], version: u8, b: &'a [u8]) -> Result<&'a [u8]> {
    ensure!(b.len() >= 9, "an object of {} bytes", b.len());
    let (body, crc) = b.split_at(b.len() - 4);
    ensure!(
        crc32c::crc32c(body) == u32::from_le_bytes(crc.try_into()?),
        "checksum mismatch"
    );
    ensure!(&body[..4] == magic, "not the object its name says");
    ensure!(
        body[4] == version,
        "version {}: this node reads {version}",
        body[4]
    );
    Ok(&body[5..])
}

pub fn take<'a>(c: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (a, rest) = c.split_at_checked(n).context("truncated")?;
    *c = rest;
    Ok(a)
}
pub fn take_u64(c: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(take(c, 8)?.try_into()?))
}
fn take_name(c: &mut &[u8]) -> Result<String> {
    let len = u16::from_le_bytes(take(c, 2)?.try_into()?);
    Ok(std::str::from_utf8(take(c, len as usize)?)?.to_string())
}

/// The log an object says it is of: its stream's and writer's names, and its epoch.
pub fn take_log(c: &mut &[u8]) -> Result<LogId> {
    Ok(LogId {
        stream: take_name(c)?,
        writer: take_name(c)?,
        epoch: take_u64(c)?,
    })
}

/// Each batch with its length (`take_batches` reads them).
pub fn put_batches(out: &mut Vec<u8>, batches: &[Bytes]) {
    for b in batches {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    }
}

/// Batches, each with its sequences.
pub type Batches = Vec<(std::ops::Range<u64>, Bytes)>;

/// The rest of `c`, a slice of `whole`, as batches of `log` from sequence `from` on, each
/// parsed (its own CRC) and following the one before without a gap: each with its
/// sequences, and where the last ends.
pub fn take_batches(
    c: &mut &[u8],
    whole: &Bytes,
    log: &LogId,
    from: u64,
) -> Result<(Batches, u64)> {
    let (mut at, mut batches) = (from, vec![]);
    while !c.is_empty() {
        let len = u32::from_le_bytes(take(c, 4)?.try_into()?);
        let batch = Batch::parse(whole.slice_ref(take(c, len as usize)?))?;
        ensure!(
            batch.id.log == *log && batch.id.first_seq == at,
            "a batch of {:?} at {at}",
            batch.id
        );
        let end = batch.end_seq();
        batches.push((at..end, batch.bytes));
        at = end;
    }
    Ok((batches, at))
}

/// The envelope: what `seal` wrote is what `unseal` reads, and nothing else is.
#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Why: every object of the packs and the archive is in this envelope, read by
        /// another node from a store that may hand back anything. Its body comes back, an
        /// empty one too, and a byte flipped or cut, another kind or another version is
        /// refused.
        #[test]
        fn an_envelope_round_trips_and_damage_is_refused(body in prop::collection::vec(any::<u8>(), 0..40), version: u8) {
            let sealed = seal(b"TEST", version, &body);
            prop_assert_eq!(unseal(b"TEST", version, &sealed).unwrap(), &body[..]);
            prop_assert!(unseal(b"TSET", version, &sealed).is_err());
            prop_assert!(unseal(b"TEST", version.wrapping_add(1), &sealed).is_err());
            for i in 0..sealed.len() {
                let mut d = sealed.clone();
                d[i] ^= 0x41;
                prop_assert!(unseal(b"TEST", version, &d).is_err(), "byte {} flipped", i);
                prop_assert!(unseal(b"TEST", version, &sealed[..i]).is_err(), "cut at {}", i);
            }
        }
    }
}
