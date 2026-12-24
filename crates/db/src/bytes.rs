//! Numbers and byte strings as the store's files hold them.

/// LEB128: seven bits a byte, low first.
pub fn put(b: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        b.push(x as u8 | 0x80);
        x >>= 7;
    }
    b.push(x as u8);
}

/// A reader of what `put` and its callers wrote; None where the bytes end or are not of it.
pub struct R<'a>(pub &'a [u8]);

impl<'a> R<'a> {
    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n)?;
        self.0 = b;
        Some(a)
    }

    pub fn num(&mut self) -> Option<u64> {
        let (mut x, mut i) = (0, 0);
        loop {
            let (&b, rest) = self.0.split_first()?;
            self.0 = rest;
            // (the tenth byte holds one bit; a last byte of 0 is a longer form of a number)
            if i == 9 && b > 1 || i > 0 && b == 0 {
                return None;
            }
            x |= u64::from(b & 0x7f) << (7 * i);
            if b < 0x80 {
                return Some(x);
            }
            i += 1;
        }
    }

    pub fn len(&mut self) -> Option<usize> {
        usize::try_from(self.num()?).ok()
    }

    pub fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    pub fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    pub fn pair(&mut self) -> Option<(u64, u64)> {
        Some((self.u64()?, self.u64()?))
    }
}

/// A row's value's length as the files hold it: one more, and 0 for a removal.
pub fn value_len(v: Option<&[u8]>) -> u64 {
    v.map_or(0, |v| v.len() as u64 + 1)
}
