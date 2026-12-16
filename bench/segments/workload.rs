use leader0_wire::proto::{Batch, LogId};

pub fn minute(id: &LogId, i: u64, m: u64) -> anyhow::Result<bytes::Bytes> {
    let mut payloads = [[b'x'; 200]; 600];
    let events: Vec<_> = payloads
        .iter_mut()
        .enumerate()
        .map(|(j, p)| {
            let n = (id.epoch - 1 + m) * 600 + j as u64;
            p[..32].copy_from_slice(blake3::hash(&(n * 1000 + i % 1000).to_le_bytes()).as_bytes());
            (1_800_000_000_000_000 + n * 100_000, p.as_slice())
        })
        .collect();
    Batch::encode(id, m * 600, &events)
}
