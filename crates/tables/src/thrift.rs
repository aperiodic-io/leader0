//! Thrift's compact protocol, as Parquet's headers and footer are written in it.

/// The types a field or a list's element is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    True = 1,
    False = 2,
    I16 = 4,
    I32 = 5,
    I64 = 6,
    Binary = 8,
    List = 9,
    Struct = 12,
}

/// Their codes, as they are read (a bool's type is its value).
pub const TRUE: u8 = Type::True as u8;
pub const FALSE: u8 = Type::False as u8;
pub const I32: u8 = Type::I32 as u8;
pub const I64: u8 = Type::I64 as u8;
pub const BINARY: u8 = Type::Binary as u8;
pub const LIST: u8 = Type::List as u8;
pub const STRUCT: u8 = Type::Struct as u8;

/// An unsigned varint: seven bits a byte, the lowest first.
pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// The fields of one struct, written in ascending order of their ids.
pub struct Fields<'a> {
    out: &'a mut Vec<u8>,
    last: i16,
}

/// A struct as its fields are written by `fields`, and its end.
pub fn put_struct(out: &mut Vec<u8>, fields: impl FnOnce(&mut Fields<'_>)) {
    fields(&mut Fields { out, last: 0 });
    out.push(0);
}

impl Fields<'_> {
    fn head(&mut self, id: i16, t: Type) {
        let delta = id - self.last;
        debug_assert!((1..=15).contains(&delta), "a field out of its order");
        self.out.push((delta as u8) << 4 | t as u8);
        self.last = id;
    }

    pub fn bool(&mut self, id: i16, v: bool) {
        self.head(id, if v { Type::True } else { Type::False });
    }

    pub fn i16(&mut self, id: i16, v: i16) {
        self.head(id, Type::I16);
        put_varint(self.out, zigzag(v.into()));
    }

    pub fn i32(&mut self, id: i16, v: i32) {
        self.head(id, Type::I32);
        put_varint(self.out, zigzag(v.into()));
    }

    pub fn i64(&mut self, id: i16, v: i64) {
        self.head(id, Type::I64);
        put_varint(self.out, zigzag(v));
    }

    pub fn binary(&mut self, id: i16, v: &[u8]) {
        self.head(id, Type::Binary);
        put_varint(self.out, v.len() as u64);
        self.out.extend_from_slice(v);
    }

    pub fn fields(&mut self, id: i16, fields: impl FnOnce(&mut Fields<'_>)) {
        self.head(id, Type::Struct);
        put_struct(self.out, fields);
    }

    /// A list of `t`, each of `items` written by `put`.
    fn list<T>(
        &mut self,
        id: i16,
        t: Type,
        items: impl ExactSizeIterator<Item = T>,
        mut put: impl FnMut(&mut Vec<u8>, T),
    ) {
        self.head(id, Type::List);
        let n = items.len();
        if n < 15 {
            self.out.push((n as u8) << 4 | t as u8);
        } else {
            self.out.push(0xf0 | t as u8);
            put_varint(self.out, n as u64);
        }
        for i in items {
            put(self.out, i);
        }
    }

    pub fn i32s(&mut self, id: i16, items: impl ExactSizeIterator<Item = i32>) {
        self.list(id, Type::I32, items, |out, v| {
            put_varint(out, zigzag(v.into()));
        });
    }

    pub fn binaries<'b>(&mut self, id: i16, items: impl ExactSizeIterator<Item = &'b [u8]>) {
        self.list(id, Type::Binary, items, |out, v| {
            put_varint(out, v.len() as u64);
            out.extend_from_slice(v);
        });
    }

    pub fn structs<T>(
        &mut self,
        id: i16,
        items: impl ExactSizeIterator<Item = T>,
        mut fields: impl FnMut(&mut Fields<'_>, T),
    ) {
        self.list(id, Type::Struct, items, |out, v| {
            put_struct(out, |f| fields(f, v));
        });
    }
}

/// Bytes in the compact protocol, as they are read: from anyone, so nothing is taken that is
/// not there, and no length is believed. (None: they are not such a thing.)
#[derive(Clone, Copy, Debug)]
pub struct Reader<'a> {
    bytes: &'a [u8],
}

/// How deep what is passed over may nest: Parquet's own structs nest under ten.
const DEPTH: usize = 16;

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Reader<'a> {
        Reader { bytes }
    }

    /// What is left of them.
    pub fn rest(&self) -> &'a [u8] {
        self.bytes
    }

    fn byte(&mut self) -> Option<u8> {
        let (&b, rest) = self.bytes.split_first()?;
        self.bytes = rest;
        Some(b)
    }

    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.bytes.split_at_checked(n)?;
        self.bytes = rest;
        Some(taken)
    }

    pub fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }

    pub fn i64(&mut self) -> Option<i64> {
        let v = self.varint()?;
        Some((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    pub fn i32(&mut self) -> Option<i32> {
        i32::try_from(self.i64()?).ok()
    }

    /// A length or a count, an i32 or an i64 that is not negative.
    pub fn size(&mut self) -> Option<usize> {
        usize::try_from(self.i64()?).ok()
    }

    pub fn binary(&mut self) -> Option<&'a [u8]> {
        let n = usize::try_from(self.varint()?).ok()?;
        self.take(n)
    }

    pub fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.binary()?).ok()
    }

    /// The head of the next field after field `last`: its id and its type's code; `Some(None)`
    /// at its struct's end.
    fn head(&mut self, last: i16) -> Option<Option<(i16, u8)>> {
        let head = self.byte()?;
        let (delta, t) = (head >> 4, head & 0x0f);
        if t == 0 {
            return Some(None);
        }
        let id = match delta {
            0 => i16::try_from(self.i64()?).ok()?,
            d => last.checked_add(d.into())?,
        };
        Some(Some((id, t)))
    }

    /// A struct's fields, each its id and type to `each`, which reads the ones it knows and
    /// says so: the others are passed over.
    pub fn fields(
        &mut self,
        mut each: impl FnMut(&mut Self, i16, u8) -> Option<bool>,
    ) -> Option<()> {
        let mut last = 0;
        while let Some((id, t)) = self.head(last)? {
            if !each(self, id, t)? {
                self.skip(t, DEPTH)?;
            }
            last = id;
        }
        Some(())
    }

    /// A list's elements: their type and how many.
    fn list(&mut self) -> Option<(u8, usize)> {
        let head = self.byte()?;
        let n = match head >> 4 {
            15 => usize::try_from(self.varint()?).ok()?,
            n => n.into(),
        };
        Some((head & 0x0f, n))
    }

    /// A list of structs, each read by `each`.
    pub fn structs(&mut self, mut each: impl FnMut(&mut Self) -> Option<()>) -> Option<()> {
        let (t, n) = self.list()?;
        // (an empty one may say it is of anything)
        (n == 0 || t == STRUCT).then_some(())?;
        (0..n).try_for_each(|_| each(self))
    }

    /// A value of type `t`, passed over. (Each element of a list takes a byte at least, so a
    /// count that lies ends with them.)
    fn skip(&mut self, t: u8, depth: usize) -> Option<()> {
        let depth = depth.checked_sub(1)?;
        match t {
            // (a bool is its field's type)
            1 | 2 => {}
            3 => drop(self.byte()?),
            4..=6 => drop(self.varint()?),
            7 => drop(self.take(8)?),
            8 => drop(self.binary()?),
            9 | 10 => {
                let (t, n) = self.list()?;
                for _ in 0..n {
                    // (but in a list it is a byte)
                    match t {
                        1 | 2 => drop(self.byte()?),
                        t => self.skip(t, depth)?,
                    }
                }
            }
            12 => {
                let mut last = 0;
                while let Some((id, t)) = self.head(last)? {
                    self.skip(t, depth)?;
                    last = id;
                }
            }
            // (maps: nothing of Parquet's has one)
            _ => return None,
        }
        Some(())
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// What a struct's walk reads of any bytes up to 11: a field's head, a number and a string
    /// each end within them.
    #[kani::proof]
    #[kani::unwind(12)]
    fn any_field_number_and_string_end_within_their_bytes() {
        let b: [u8; 11] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        let of = || Reader::new(&b[..len]);
        let mut r = of();
        let _ = r.head(kani::any());
        assert!(r.rest().len() <= len);
        let mut r = of();
        if let Some(x) = r.binary() {
            assert!(x.len() + r.rest().len() < len);
        }
        let mut r = of();
        if r.i64().is_some() {
            assert!(r.rest().len() < len);
        }
    }

    /// A struct of any 3 bytes, passed over: no panic, and it ends.
    #[kani::proof]
    #[kani::unwind(7)]
    fn any_struct_is_passed_over_or_refused() {
        let b: [u8; 3] = kani::any();
        let mut r = Reader::new(&b);
        if r.skip(STRUCT, 2).is_some() {
            assert!(r.rest().len() < b.len());
        }
    }
}
