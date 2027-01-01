//! The node's TLS, by the config of today's node (`NodeConfig::tls`): what its listener serves, and
//! what it dials its peers with. A peer that is dialled is known by its certificate (of the cell's CA,
//! for the host its address names), and one that dials by the peers' token, as every client is.
use anyhow::{Context, Result, ensure};
use leader0_export::config::NodeConfig;
use leader0_wire::serve::TlsConfig;
use leader0_wire::transport::{Addr, acceptor};
use parking_lot::Mutex;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, ClientConnection, Connection, RootCertStore};
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

pub struct Tls {
    serves: Arc<ServerConfig>,
    dials: Option<Arc<ClientConfig>>,
    files: [PathBuf; 2],
    /// The files' times when last tried, and when each certificate of `cert` ends, as last read from
    /// a pair that loads; and of `ca`, as read at the start, which is when it is loaded.
    shown: Mutex<(Stamp, Vec<i64>)>,
    ca: Vec<i64>,
}

/// Every peer is dialled as this node serves: with TLS and the CA to check it by, or without.
pub fn check(cfg: &NodeConfig) -> Result<()> {
    for p in &cfg.peers {
        let a: Addr = p.addr.parse()?;
        ensure!(
            a.is_tls() == cfg.tls.is_some(),
            "peer {} is {a}, and this node {}: both use TLS or neither",
            p.id,
            match cfg.tls {
                Some(_) => "serves TLS",
                None => "has no `tls`",
            }
        );
    }
    let ca = cfg.tls.as_ref().is_none_or(|t| t.ca.is_some());
    ensure!(
        ca || cfg.peers.is_empty(),
        "`tls.ca` is needed to dial peers"
    );
    Ok(())
}

/// What a node that the CA in this file vouches for is dialled with.
pub fn trusts(ca: &Path) -> Result<ClientConfig> {
    let named = || ca.display().to_string();
    let mut roots = RootCertStore::empty();
    for c in CertificateDer::pem_file_iter(ca).with_context(named)? {
        roots.add(c.with_context(named)?)?;
    }
    ensure!(!roots.is_empty(), "no certificate in {}", named());
    let ring = Arc::new(rustls::crypto::ring::default_provider());
    Ok(ClientConfig::builder_with_provider(ring)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

impl Tls {
    pub fn open(c: &TlsConfig) -> Result<Tls> {
        Ok(Tls {
            // (it reads the files again when they change)
            serves: acceptor(&c.cert, &c.key)?.config().clone(),
            dials: c.ca.as_deref().map(trusts).transpose()?.map(Arc::new),
            files: [c.cert.clone(), c.key.clone()],
            shown: Mutex::new((stamp(&[c.cert.clone(), c.key.clone()]), ends(&c.cert))),
            ca: c.ca.as_deref().map(ends).unwrap_or_default(),
        })
    }

    /// Each certificate this node has loaded and when it ends, in unix seconds, by the file of the
    /// config (`cert` or `ca`) and its place in it.
    pub fn expiries(&self) -> Vec<(&'static str, usize, i64)> {
        let mut shown = self.shown.lock();
        // (as the listener reads them again: once a file changed, and only a pair that loads takes
        // the old one's place)
        let now = stamp(&self.files);
        if shown.0 != now {
            shown.0 = now;
            if acceptor(&self.files[0], &self.files[1]).is_ok() {
                shown.1 = ends(&self.files[0]);
            }
        }
        let of = |file: &'static str, all: &[i64]| {
            (all.iter().enumerate())
                .map(|(i, &at)| (file, i, at))
                .collect::<Vec<_>>()
        };
        [of("cert", &shown.1), of("ca", &self.ca)].concat()
    }

    pub fn serves(&self) -> Result<Box<Connection>> {
        let mut c = ServerConnection::new(self.serves.clone())?;
        c.set_buffer_limit(None); // (`Wire` bounds what it gives it)
        Ok(Box::new(c.into()))
    }

    /// To dial `addr` (`tls://host:port`) with.
    pub fn dials(&self, addr: &str) -> Result<Box<Connection>> {
        dials(self.dials.as_ref().context("no `tls.ca`")?, addr)
    }
}

/// To dial `addr` (`tls://host:port`) with, by `cfg`.
pub fn dials(cfg: &Arc<ClientConfig>, addr: &str) -> Result<Box<Connection>> {
    let at = addr.strip_prefix("tls://").context("no tls:// address")?;
    let host = at.rsplit_once(':').map_or(at, |x| x.0);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let mut c = ClientConnection::new(cfg.clone(), ServerName::try_from(host.to_string())?)?;
    c.set_buffer_limit(None);
    Ok(Box::new(c.into()))
}

/// When the certificate and key files were last written (None: not there).
type Stamp = [Option<SystemTime>; 2];

fn stamp(files: &[PathBuf; 2]) -> Stamp {
    files
        .each_ref()
        .map(|p| std::fs::metadata(p).and_then(|m| m.modified()).ok())
}

/// When each certificate of a PEM file ends. One that does not say so is left out: rustls has
/// taken the file, so there is none such.
fn ends(file: &Path) -> Vec<i64> {
    let all = CertificateDer::pem_file_iter(file).into_iter().flatten();
    all.filter_map(|c| not_after(&c.ok()?)).collect()
}

/// The next value of some DER: its tag, what is in it, and what follows it.
fn der(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, b) = b.split_first()?;
    let (&first, mut b) = b.split_first()?;
    let mut n = usize::from(first);
    if first >= 0x80 {
        let (long, rest) = b.split_at_checked(n - 0x80)?;
        (long.len() <= 4).then_some(())?;
        n = long.iter().fold(0, |n, &x| n << 8 | usize::from(x));
        b = rest;
    }
    let (inside, rest) = b.split_at_checked(n)?;
    Some((tag, inside, rest))
}

/// `notAfter` of an X.509 certificate (RFC 5280 4.1), in unix seconds.
fn not_after(cert: &[u8]) -> Option<i64> {
    let (_, tbs, _) = der(der(cert)?.1)?;
    let (tag, _, mut b) = der(tbs)?;
    // (`[0]`, the version, is left out of a certificate of version 1: then that was the serial)
    if tag == 0xa0 {
        b = der(b)?.2;
    }
    // the signature's algorithm, the issuer, then the validity
    let validity = der(der(der(b)?.2)?.2)?.1;
    let (tag, time, _) = der(der(validity)?.2)?;
    let digits = time.strip_suffix(b"Z")?;
    digits.iter().all(u8::is_ascii_digit).then_some(())?;
    let text = std::str::from_utf8(digits).ok()?;
    let at = |from: usize, n: usize| text.get(from..from + n)?.parse::<i64>().ok();
    let (year, from) = match (tag, text.len()) {
        (0x17, 12) => (at(0, 2).map(|y| y + if y < 50 { 2000 } else { 1900 })?, 2),
        (0x18, 14) => (at(0, 4)?, 4),
        _ => return None,
    };
    let [month, day, hour, min, sec] = [0, 2, 4, 6, 8].map(|i| at(from + i, 2));
    // days since 1970 (H. Hinnant's `days_from_civil`: the year starts in March)
    let month = month?;
    let y = year - i64::from(month <= 2);
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day? - 1;
    let days =
        y * 365 + y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400) + of_year - 719_468;
    Some(days * 86_400 + hour? * 3600 + min? * 60 + sec?)
}

pub trait Duplex: Read + Write + Send {}
impl<T: Read + Write + Send> Duplex for T {}

/// A socket off the loop, that blocks: over `tls`, as far as that got, or in the clear.
pub fn blocking(s: TcpStream, tls: Option<Box<Connection>>) -> Box<dyn Duplex> {
    match tls.map(|t| *t) {
        None => Box::new(s),
        Some(Connection::Client(c)) => Box::new(StreamOwned::new(c, s)),
        Some(Connection::Server(c)) => Box::new(StreamOwned::new(c, s)),
    }
}

#[cfg(test)]
pub mod model {
    use super::*;

    /// A CA, and what it issued to a node on this machine, in files as an operator has them.
    pub fn files(dir: &Path) -> TlsConfig {
        files_of(dir, vec!["127.0.0.1".into()])
    }
    pub fn files_of(dir: &Path, names: Vec<String>) -> TlsConfig {
        issued(dir, names, 0).0
    }
    /// And as many more pairs of a certificate and its key, of the same CA, to put in their place.
    pub fn issued(dir: &Path, names: Vec<String>, more: usize) -> (TlsConfig, Vec<[String; 2]>) {
        let mut p = rcgen::CertificateParams::new(vec![]).unwrap();
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca = p.self_signed(&ca_key).unwrap();
        let one = || {
            let key = rcgen::KeyPair::generate().unwrap();
            let p = rcgen::CertificateParams::new(names.clone()).unwrap();
            let cert = p.signed_by(&key, &ca, &ca_key).unwrap();
            [cert.pem(), key.serialize_pem()]
        };
        let put = |n: &str, b: String| {
            std::fs::write(dir.join(n), b).unwrap();
            dir.join(n)
        };
        let [cert, key] = one();
        let c = TlsConfig {
            cert: put("node.pem", cert),
            key: put("node.key", key),
            ca: Some(put("ca.pem", ca.pem())),
        };
        (c, (0..more).map(|_| one()).collect())
    }

    proptest::proptest! {
        /// Why: an operator is paged by it. The date read is the date the certificate was made
        /// with, in both of DER's time forms (before and from 2050), and no bytes make it panic.
        #[test]
        fn a_certificates_end_is_the_one_it_was_made_with(
            year in 1970i32..2200, month in 1u8..13, day in 1u8..29,
            noise in proptest::collection::vec(proptest::num::u8::ANY, 0..64),
            cut in 0usize..1000, secs in 0u64..86_400,
        ) {
            let mut p = rcgen::CertificateParams::new(vec![]).unwrap();
            p.not_after = rcgen::date_time_ymd(year, month, day) + std::time::Duration::from_secs(secs);
            let key = rcgen::KeyPair::generate().unwrap();
            let end = p.not_after.unix_timestamp();
            let der = p.self_signed(&key).unwrap().der().to_vec();
            proptest::prop_assert_eq!(not_after(&der), Some(end));
            let cut = cut.min(der.len());
            not_after(&der[..cut]);
            not_after(&[&der[..cut], &noise].concat());
            not_after(&noise);
        }
    }

    #[test]
    fn a_utc_time_of_year_50_is_1950() {
        let mut p = rcgen::CertificateParams::new(vec![]).unwrap();
        p.not_after = rcgen::date_time_ymd(1950, 6, 1);
        let end = p.not_after.unix_timestamp();
        let key = rcgen::KeyPair::generate().unwrap();
        let mut der = p.self_signed(&key).unwrap().der().to_vec();
        assert_eq!(not_after(&der), Some(end));
        // (and what is neither of DER's two forms of a time is none)
        let at = der
            .windows(8)
            .rposition(|b| b == b"\x17\x0d500601")
            .unwrap();
        der[at] = 0x16;
        assert_eq!(not_after(&der), None);
    }

    /// Why: a node is asked every few seconds, on the thread that serves: it opens the files only
    /// once one of them changed, as the listener does.
    #[test]
    fn the_certificate_is_read_again_only_once_its_files_change() {
        let d = tempfile::tempdir().unwrap();
        let c = files(d.path());
        let t = Tls::open(&c).unwrap();
        let ends = |t: &Tls| t.expiries()[0].2;
        let first = ends(&t);
        // another pair in their place, as if nothing had touched them
        let touched = |p: &Path| std::fs::metadata(p).unwrap().modified().unwrap();
        let was = [touched(&c.cert), touched(&c.key)];
        let mut p = rcgen::CertificateParams::new(vec![]).unwrap();
        p.not_after = rcgen::date_time_ymd(2031, 1, 1);
        let new = p.not_after.unix_timestamp();
        let key = rcgen::KeyPair::generate().unwrap();
        std::fs::write(&c.cert, p.self_signed(&key).unwrap().pem()).unwrap();
        std::fs::write(&c.key, key.serialize_pem()).unwrap();
        let set = |p: &Path, to| {
            let f = std::fs::File::options().write(true).open(p).unwrap();
            f.set_modified(to).unwrap();
        };
        set(&c.cert, was[0]);
        set(&c.key, was[1]);
        assert_eq!(ends(&t), first);
        set(&c.cert, was[0] + std::time::Duration::from_secs(1));
        assert_eq!(ends(&t), new);
    }

    pub fn pair() -> (tempfile::TempDir, Tls) {
        let d = tempfile::tempdir().unwrap();
        let t = Tls::open(&files(d.path())).unwrap();
        (d, t)
    }

    /// One that makes no connection.
    pub fn broken() -> Tls {
        let mut t = pair().1;
        Arc::make_mut(&mut t.serves).max_fragment_size = Some(1);
        t
    }

    /// Why: a node sends its peers' token to whoever it dials. It must be the host it means to
    /// reach, by the cell's own CA, before the token goes.
    #[test]
    fn a_peer_is_dialled_only_by_its_name_and_its_ca() {
        let (_a, ours) = pair();
        let (_b, theirs) = pair();
        let good = |dials: &Tls, addr: &str| {
            let (mut c, mut s) = (dials.dials(addr).unwrap(), ours.serves().unwrap());
            let go = |x: &mut Connection, y: &mut Connection| {
                let mut b = vec![];
                while x.wants_write() {
                    x.write_tls(&mut b).unwrap();
                }
                let mut b = &b[..];
                while !b.is_empty() {
                    y.read_tls(&mut b).unwrap();
                    if y.process_new_packets().is_err() {
                        return false;
                    }
                }
                true
            };
            for _ in 0..4 {
                if !go(&mut c, &mut s) || !go(&mut s, &mut c) {
                    return false;
                }
            }
            !c.is_handshaking() && !s.is_handshaking()
        };
        assert!(good(&ours, "tls://127.0.0.1:7000"));
        assert!(!good(&ours, "tls://127.0.0.2:7000"));
        assert!(!good(&ours, "tls://node-1.cell:7000"));
        assert!(!good(&theirs, "tls://127.0.0.1:7000"));
        assert!(ours.dials("tcp://127.0.0.1:7000").is_err());
        assert!(ours.dials("tls://[::1]:7000").is_ok());
    }

    /// Why: half a cell in the clear is one whose tokens and batches are read on the way.
    #[test]
    fn a_config_of_both_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let peer = |addr: &str| leader0_export::config::PeerConfig {
            group: None,
            id: 1,
            domain: "b".into(),
            addr: addr.into(),
        };
        let mut c = NodeConfig::single(0, "a", d.path().into(), "t".into());
        assert!(check(&c).is_ok());
        c.peers = vec![peer("tls://127.0.0.1:1")];
        assert!(check(&c).is_err());
        c.tls = Some(files(d.path()));
        assert!(check(&c).is_ok());
        c.tls.as_mut().unwrap().ca = None;
        assert!(check(&c).is_err());
        c.peers = vec![peer("tcp://127.0.0.1:1")];
        c.tls = Some(files(d.path()));
        assert!(check(&c).is_err());
    }
}
