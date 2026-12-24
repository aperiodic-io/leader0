//! Parquet's split block Bloom filter: which values a column chunk may hold.

use crate::thrift::put_struct;
use xxhash_rust::xxh64::xxh64;

const SALT: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];
/// How often a filter says a value may be there that is not, at most.
const FALSE_POSITIVES: f64 = 0.05;
/// The least a filter has, one block, and the most.
const BYTES: std::ops::RangeInclusive<usize> = 32..=128 << 20;

/// A filter's blocks, each of eight words with a bit a value.
pub struct Bloom(Vec<[u32; 8]>);

impl Bloom {
    /// A filter for `values` different values at most.
    pub fn new(values: usize) -> Bloom {
        // (bits = -k n / ln(1 - fpp^(1/k)), k = 8 hashes)
        let bits = -8.0 * values as f64 / (1.0 - FALSE_POSITIVES.powf(1.0 / 8.0)).ln();
        let bytes = (bits as usize / 8).clamp(*BYTES.start(), *BYTES.end());
        Bloom(vec![[0; 8]; bytes.next_power_of_two() / 32])
    }

    pub fn insert(&mut self, value: &[u8]) {
        let hash = xxh64(value, 0);
        let block = ((hash >> 32) * self.0.len() as u64) >> 32;
        for (word, salt) in self.0[block as usize].iter_mut().zip(SALT) {
            *word |= 1 << ((hash as u32).wrapping_mul(salt) >> 27);
        }
    }

    /// Its header and blocks, appended to `out`: halved first while it still keeps to its
    /// `FALSE_POSITIVES`, for values fewer than it was made for.
    pub fn put(mut self, out: &mut Vec<u8>) {
        let set: u64 = (self.0.iter().flatten())
            .map(|w| u64::from(w.count_ones()))
            .sum();
        let mut clear = 1.0 - set as f64 / (self.0.len() as f64 * 256.0);
        while self.0.len() > 1 && (1.0 - clear * clear).powi(8) <= FALSE_POSITIVES {
            clear *= clear;
            // (two neighbours are one: a value's block is its hash's highest bits)
            for i in 0..self.0.len() / 2 {
                self.0[i] = std::array::from_fn(|w| self.0[2 * i][w] | self.0[2 * i + 1][w]);
            }
            self.0.truncate(self.0.len() / 2);
        }
        put_struct(out, |h| {
            h.i32(1, (self.0.len() * 32) as i32);
            // (split blocks, xxHash, not compressed)
            for union in 2..=4 {
                h.fields(union, |u| u.fields(1, |_| ()));
            }
        });
        for word in self.0.iter().flatten() {
            out.extend_from_slice(&word.to_le_bytes());
        }
    }
}
