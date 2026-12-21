//! Small Delta protocol subsets adapted from `delta-kernel-rs` (Apache-2.0, Copyright Delta Lake
//! contributors): Hadoop URI path encoding and log-file naming. The rest of the Delta reader
//! stays in `export.rs`; Delta Kernel's engine/Arrow layers are not linked into the node.
use std::borrow::Cow;

/// Whether the Hadoop URI path encoding writes `b` as `%XX`: `%`, space, the ASCII characters
/// illegal in a URI path, controls, and every byte of a non-ASCII character.
fn encoded(b: u8) -> bool {
    !(0x20..0x7f).contains(&b)
        || matches!(
            b,
            b' ' | b'"'
                | b'#'
                | b'%'
                | b'<'
                | b'>'
                | b'?'
                | b'['
                | b'\\'
                | b']'
                | b'^'
                | b'`'
                | b'{'
                | b'|'
                | b'}'
        )
}

/// URI percent-encodes a path component as Hadoop's `Path.toUri().toString()` does.
pub(crate) fn uri_encode_path(path: &str) -> Cow<'_, str> {
    if !path.bytes().any(encoded) {
        return Cow::Borrowed(path);
    }
    let mut out = String::with_capacity(path.len() + 8);
    for b in path.bytes() {
        match encoded(b) {
            true => out.push_str(&format!("%{b:02X}")),
            false => out.push(b as char),
        }
    }
    Cow::Owned(out)
}

/// Percent-decodes a URI path component back into its raw form; `None` if not UTF-8. A `%` not
/// followed by two hex digits stands for itself.
pub(crate) fn uri_decode_path(path: &str) -> Option<Cow<'_, str>> {
    if !path.contains('%') {
        return Some(Cow::Borrowed(path));
    }
    let b = path.as_bytes();
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match (
            b[i],
            b.get(i + 1).and_then(|&c| hex(c)),
            b.get(i + 2).and_then(|&c| hex(c)),
        ) {
            (b'%', Some(h), Some(l)) => {
                out.push(h << 4 | l);
                i += 3;
            }
            (c, _, _) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok().map(Cow::Owned)
}

/// A recognized file under `_delta_log/`. Staged commits live in `_staged_commits/`; everything
/// else is a published file directly under `_delta_log/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LogFile {
    Commit(u64),
    ClassicCheckpoint(u64),
    UuidCheckpoint(u64),
    MultipartCheckpoint(u64),
    Crc(u64),
    StagedCommit(u64),
    CompactedCommit(u64, u64),
}

/// The 20-digit decimal version at the start of a Delta log file name.
fn version20(s: &str) -> Option<u64> {
    version20_bytes(s.as_bytes())
}

fn version20_bytes(s: &[u8]) -> Option<u64> {
    if s.len() != 20 {
        return None;
    }
    s.iter().try_fold(0u64, |n, &b| {
        if !b.is_ascii_digit() {
            return None;
        }
        n.checked_mul(10)?.checked_add(u64::from(b - b'0'))
    })
}

fn uuid(s: &str) -> bool {
    let groups = [8, 4, 4, 4, 12];
    let mut rest = s;
    for (i, &n) in groups.iter().enumerate() {
        let Some((part, tail)) = rest.split_at_checked(n) else {
            return false;
        };
        if !part.bytes().all(|b| b.is_ascii_hexdigit()) {
            return false;
        }
        if i + 1 < groups.len() {
            let Some(t) = tail.strip_prefix('-') else {
                return false;
            };
            rest = t;
        } else {
            rest = tail;
        }
    }
    rest.is_empty()
}

/// Recognizes a path relative to `_delta_log/` that this node can read or must refuse. Unknown
/// names (notes, temporary files, non-Delta files, nested paths outside `_staged_commits/`) are
/// `None`. Matches the naming grammar of Delta Kernel's `ParsedLogPath`: 20-digit versions,
/// classic and UUID checkpoints (`parquet` or `json`), multi-part checkpoints, CRC, compacted
/// commits, and staged commits under `_staged_commits/<version>.<uuid>.json`.
pub(crate) fn parse_log_path(rel: &str) -> Option<LogFile> {
    if let Some(name) = rel.strip_prefix("_staged_commits/") {
        let rest = name.strip_suffix(".json")?;
        let (v, id) = rest.split_once('.')?;
        let v = version20(v)?;
        return uuid(id).then_some(LogFile::StagedCommit(v));
    }
    if rel.contains('/') {
        return None;
    }
    if let Some(rest) = rel.strip_suffix(".json") {
        if let Some(v) = version20(rest) {
            return Some(LogFile::Commit(v));
        }
        // Log compaction: <start>.<end>.compacted.json
        if let Some((start, end)) = rest.split_once('.')
            && let Some(end) = end.strip_suffix(".compacted")
            && let (Some(a), Some(b)) = (version20(start), version20(end))
        {
            return Some(LogFile::CompactedCommit(a, b));
        }
        // UUID checkpoint's JSON naming scheme (a V2 checkpoint action in JSON).
        if let Some((v, tail)) = rest.split_once(".checkpoint.")
            && let Some(v) = version20(v)
            && uuid(tail)
        {
            return Some(LogFile::UuidCheckpoint(v));
        }
        return None;
    }
    if let Some(rest) = rel.strip_suffix(".crc")
        && let Some(v) = version20(rest)
    {
        return Some(LogFile::Crc(v));
    }
    if let Some(rest) = rel.strip_suffix(".parquet") {
        if let Some(v) = rest.strip_suffix(".checkpoint").and_then(version20) {
            return Some(LogFile::ClassicCheckpoint(v));
        }
        if let Some((v, tail)) = rest.split_once(".checkpoint.")
            && let Some(v) = version20(v)
        {
            if let Some((part, parts)) = tail.split_once('.') {
                let numeric =
                    |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
                if numeric(part, 10)
                    && numeric(parts, 10)
                    && let (Ok(part), Ok(parts)) = (part.parse::<u64>(), parts.parse::<u64>())
                    && part > 0
                    && part <= parts
                {
                    return Some(LogFile::MultipartCheckpoint(v));
                }
                return None;
            }
            if uuid(tail) {
                return Some(LogFile::UuidCheckpoint(v));
            }
        }
        return None;
    }
    None
}

#[cfg(test)]
mod props {
    use super::*;

    #[test]
    fn every_ascii_byte_encodes_or_passes_as_hadoop_does() {
        let must = b" \"#%<>?[\\]^`{|}";
        for byte in 0..=0x7fu8 {
            let input = String::from(byte as char);
            let got = uri_encode_path(&input);
            if must.contains(&byte) || byte <= 0x1f || byte == 0x7f {
                assert_eq!(got, format!("%{byte:02X}"), "byte 0x{byte:02X}");
            } else {
                assert_eq!(got, input);
            }
        }
    }

    #[test]
    fn paths_round_trip_and_invalid_utf8_is_refused() {
        for s in [
            "",
            "a/b=c",
            "M%C3%BCnchen",
            "US%2FEast",
            "space here",
            "Serbia%25",
        ] {
            let enc = uri_encode_path(s);
            assert_eq!(uri_decode_path(&enc).as_deref(), Some(s));
        }
        assert_eq!(uri_encode_path("US/East"), "US/East");
        assert_eq!(uri_encode_path("hello world"), "hello%20world");
        assert_eq!(uri_decode_path("%FF"), None);
        assert_eq!(uri_decode_path("%"), Some("%".into()));
        let owned = String::from("plain/path");
        assert!(matches!(uri_encode_path(&owned), Cow::Borrowed(_)));
    }

    #[test]
    fn log_file_names_and_refusals() {
        use LogFile::*;
        let id = "3a0d65cd-4056-49b8-937b-95f9e3ee90e5";
        let cases = [
            ("00000000000000000010.json".to_string(), Some(Commit(10))),
            (
                "18446744073709551615.json".to_string(),
                Some(Commit(u64::MAX)),
            ),
            ("18446744073709551616.json".to_string(), None),
            ("00000000000000000010.crc".to_string(), Some(Crc(10))),
            (
                "00000000000000000010.checkpoint.parquet".to_string(),
                Some(ClassicCheckpoint(10)),
            ),
            (
                format!("00000000000000000010.checkpoint.{id}.parquet"),
                Some(UuidCheckpoint(10)),
            ),
            (
                format!("00000000000000000010.checkpoint.{id}.json"),
                Some(UuidCheckpoint(10)),
            ),
            (format!("00000000000000000010.{id}.json"), None),
            (
                format!("_staged_commits/00000000000000000010.{id}.json"),
                Some(StagedCommit(10)),
            ),
            (
                format!("_staged_commits/00000000000000000010.{id}.json.bak"),
                None,
            ),
            (format!("_staged_commits/not-a-uuid.{id}.json"), None),
            (
                "00000000000000000010.00000000000000000011.compacted.json".to_string(),
                Some(CompactedCommit(10, 11)),
            ),
            (
                "00000000000000000010.checkpoint.0000000001.0000000002.parquet".to_string(),
                Some(MultipartCheckpoint(10)),
            ),
            (
                "00000000000000000010.checkpoint.0000000000.0000000002.parquet".to_string(),
                None,
            ),
            (
                "00000000000000000010.checkpoint.0000000003.0000000002.parquet".to_string(),
                None,
            ),
            (
                "00000000000000000010.checkpoint.1.2.parquet".to_string(),
                None,
            ),
            (
                "00000000000000000010.checkpoint.not-a-uuid.parquet".to_string(),
                None,
            ),
            // (a uuid of the right groups without its dashes, and one cut short)
            (
                "00000000000000000010.checkpoint.3a0d65cd_4056-49b8-937b-95f9e3ee90e5.parquet"
                    .to_string(),
                None,
            ),
            (
                "00000000000000000010.checkpoint.3a0d65cd-4056-49b8-937b-95f9e3ee90.parquet"
                    .to_string(),
                None,
            ),
            ("00000000000000000010.json.bak".to_string(), None),
            ("00000000000000000010".to_string(), None),
            ("000000000000000000010.json".to_string(), None),
            ("0000000000000000001x.json".to_string(), None),
            ("+0000000000000000001.json".to_string(), None),
            ("99999999999999999999.json".to_string(), None),
            (
                "00000000000000000010.00000000000000000011.compacted.json.extra".to_string(),
                None,
            ),
            ("00000000000000000010.checkpoint..parquet".to_string(), None),
            ("_last_checkpoint".to_string(), None),
            ("subdir/x.json".to_string(), None),
        ];
        for (name, want) in cases {
            assert_eq!(parse_log_path(&name), want, "{name}");
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(21)]
    fn version20_bytes_never_panics_and_reads_the_exact_version() {
        let b: [u8; 20] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let want = if n == b.len() && b.iter().all(|b| b.is_ascii_digit()) {
            let v = b.iter().fold(0u128, |n, &b| n * 10 + u128::from(b - b'0'));
            (v <= u128::from(u64::MAX)).then_some(v as u64)
        } else {
            None
        };
        assert!(version20_bytes(&b[..n]) == want);
    }
}
