//! Deletes followed to every copy (features/delete.feature; docs/ARCHITECTURE.md, "Deletes
//! followed to every copy"): within the bound an operator configures, nothing of a deleted
//! stream is left in any file of a node that is up, or in the object store (the archive and the
//! cold tier).

use crate::*;

/// The live chunks the object store holds of `stream`'s logs, by log.
pub fn stored(
    w: &Mesh,
    stream: &str,
) -> std::collections::BTreeMap<LogId, Vec<super::archive::Packed>> {
    let mut all = super::archive::chunks_in(&super::archive::store(w));
    all.retain(|log, _| log.stream == stream);
    all
}

/// The first bytes of each batch the writers of `stream` appended (its header: the stream,
/// the writer, its epoch, the batch's first sequence), as the batch is stored wherever it is.
pub fn markers(w: &Mesh, stream: &str) -> Vec<Vec<u8>> {
    let mut out = vec![];
    for ws in w.writers.iter().filter(|ws| ws.stream == stream) {
        let log = LogId {
            stream: ws.stream.clone(),
            writer: ws.name.clone(),
            epoch: ws.epoch,
        };
        for seq in 0..ws.acked {
            let p = payload(&ws.name, seq, ws.size);
            let b = Batch::encode(&log, seq, &[(seq, &p[..])]).unwrap();
            out.push(b[..4 + 2 + stream.len() + 2 + ws.name.len() + 16].to_vec());
        }
    }
    assert!(!out.is_empty(), "no writer appended to stream {stream:?}");
    out
}

/// How many of `markers` some file under `dir` holds.
pub fn held(dir: &Path, markers: &[Vec<u8>]) -> usize {
    let mut found = vec![false; markers.len()];
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(e.path());
                continue;
            }
            let Ok(b) = std::fs::read(e.path()) else {
                continue;
            };
            let b = unpacked(&e.path(), b);
            // (each marker begins with the batch's magic: look only where it is)
            let magic = &markers[0][..4];
            for at in (0..b.len().saturating_sub(3)).filter(|&i| &b[i..i + 4] == magic) {
                for (k, m) in markers.iter().enumerate() {
                    found[k] |= b[at..].starts_with(m);
                }
            }
        }
    }
    found.iter().filter(|f| **f).count()
}

/// An archive's pack as its batches, decoded (its chunks are put compressed); any other file
/// as it is.
pub fn unpacked(path: &Path, b: Vec<u8>) -> Vec<u8> {
    use leader0_export::archive::{Entry, decode_chunk, pack_index};
    if !path.components().any(|c| c.as_os_str() == "pack") {
        return b;
    }
    let Ok(index) = pack_index(&b, b.len() as u64) else {
        return b;
    };
    let mut out = vec![];
    for (log, entry) in index {
        if let Entry::Chunk {
            from, to, off, len, ..
        } = entry
        {
            let chunk = b
                .get(off as usize..(off + len) as usize)
                .unwrap_or_default();
            if let Ok(c) = decode_chunk(chunk, &log, from, to) {
                c.batches.iter().for_each(|x| out.extend_from_slice(x));
            }
        }
    }
    out
}

/// The directories a step names: each node's that is up, one node's, or the archive's.
pub fn dirs(w: &Mesh, of: &str) -> Vec<(String, PathBuf)> {
    match of {
        "the archive" => vec![(of.into(), super::archive::store(w))],
        _ => (super::archive::up(w).into_iter())
            .map(|i| (format!("node {i}"), w.root().join(format!("n{i}"))))
            .collect(),
    }
}
