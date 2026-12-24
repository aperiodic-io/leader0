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

/// An unsigned varint: seven bits a byte, the lowest first.
pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn zigzag(v: i64) -> u64 {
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
