//! A Parquet file's schema: its fields, and the leaves they are stored as.

use crate::thrift::Fields;

/// How a leaf's values are stored (Parquet's `Type`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Physical {
    Bool = 0,
    Int = 1,
    Long = 2,
    Double = 5,
    Bytes = 6,
}

/// What a field holds.
#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    Bool,
    Int,
    Long,
    Double,
    Bytes,
    /// UTF-8 text.
    Text,
    Group(Vec<Field>),
    /// A map of text to text, a value of which may be null.
    Map,
    /// A list of text, whose elements may be null if `nulls`.
    List {
        nulls: bool,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    pub name: String,
    pub kind: Kind,
    pub optional: bool,
    /// Its field id, for a table that names its columns by one (Iceberg).
    pub id: Option<i32>,
}

impl Field {
    pub fn required(name: &str, kind: Kind) -> Field {
        Field {
            name: name.into(),
            kind,
            optional: false,
            id: None,
        }
    }

    pub fn optional(name: &str, kind: Kind) -> Field {
        Field {
            optional: true,
            ..Field::required(name, kind)
        }
    }

    pub fn id(self, id: i32) -> Field {
        Field {
            id: Some(id),
            ..self
        }
    }
}

/// A leaf of a schema: a column of the file.
#[derive(Clone, Debug, PartialEq)]
pub struct Leaf {
    pub path: Vec<String>,
    pub physical: Physical,
    pub text: bool,
    /// The definition level of a value that is there, and the repetition level of one that is
    /// not its row's first.
    pub def: u8,
    pub rep: u8,
}

#[derive(Clone, Copy)]
enum Repetition {
    Required = 0,
    Optional = 1,
    Repeated = 2,
}

/// What a group or a leaf says it is, past how it is stored: `ConvertedType`, `LogicalType`.
#[derive(Clone, Copy)]
enum Logical {
    Text,
    Map,
    List,
}

/// One element of the schema as the footer lists them, a group's before its members'.
pub(crate) struct Element {
    name: String,
    physical: Option<Physical>,
    repetition: Option<Repetition>,
    children: usize,
    logical: Option<Logical>,
    id: Option<i32>,
}

impl Element {
    pub(crate) fn put(&self, f: &mut Fields<'_>) {
        if let Some(p) = self.physical {
            f.i32(1, p as i32);
        }
        if let Some(r) = self.repetition {
            f.i32(3, r as i32);
        }
        f.binary(4, self.name.as_bytes());
        if self.physical.is_none() {
            f.i32(5, self.children as i32);
        }
        // (UTF8, MAP, LIST; STRING, MAP, LIST)
        let logical = self.logical.map(|l| match l {
            Logical::Text => (0, 1),
            Logical::Map => (1, 2),
            Logical::List => (3, 3),
        });
        if let Some((converted, _)) = logical {
            f.i32(6, converted);
        }
        if let Some(id) = self.id {
            f.i32(9, id);
        }
        if let Some((_, union)) = logical {
            f.fields(10, |u| u.fields(union, |_| ()));
        }
    }
}

/// A file's schema: its elements and its leaves, in their order.
pub struct Schema {
    pub(crate) elements: Vec<Element>,
    pub(crate) leaves: Vec<Leaf>,
}

impl Schema {
    pub fn new(name: &str, fields: &[Field]) -> Schema {
        let mut s = Schema {
            elements: vec![Element {
                name: name.into(),
                physical: None,
                repetition: None,
                children: fields.len(),
                logical: None,
                id: None,
            }],
            leaves: vec![],
        };
        for f in fields {
            s.field(f, &mut vec![], 0);
        }
        s
    }

    pub fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }

    fn field(&mut self, f: &Field, path: &mut Vec<String>, def: u8) {
        let def = def + u8::from(f.optional);
        let repetition = if f.optional {
            Repetition::Optional
        } else {
            Repetition::Required
        };
        let physical = match &f.kind {
            Kind::Bool => Some(Physical::Bool),
            Kind::Int => Some(Physical::Int),
            Kind::Long => Some(Physical::Long),
            Kind::Double => Some(Physical::Double),
            Kind::Bytes | Kind::Text => Some(Physical::Bytes),
            Kind::Group(_) | Kind::Map | Kind::List { .. } => None,
        };
        let (children, logical) = match &f.kind {
            Kind::Group(members) => (members.len(), None),
            Kind::Map => (1, Some(Logical::Map)),
            Kind::List { .. } => (1, Some(Logical::List)),
            Kind::Text => (0, Some(Logical::Text)),
            _ => (0, None),
        };
        self.elements.push(Element {
            name: f.name.clone(),
            physical,
            repetition: Some(repetition),
            children,
            logical,
            id: f.id,
        });
        path.push(f.name.clone());
        match &f.kind {
            Kind::Group(members) => {
                for m in members {
                    self.field(m, path, def);
                }
            }
            Kind::Map => self.repeated("key_value", &[("key", false), ("value", true)], path, def),
            Kind::List { nulls } => self.repeated("list", &[("element", *nulls)], path, def),
            _ => self.leaves.extend(physical.map(|physical| Leaf {
                path: path.clone(),
                physical,
                text: f.kind == Kind::Text,
                def,
                rep: 0,
            })),
        }
        path.pop();
    }

    /// The repeated group of a map or a list, of text (each its name, and whether it is
    /// optional).
    fn repeated(&mut self, name: &str, members: &[(&str, bool)], path: &mut Vec<String>, def: u8) {
        self.elements.push(Element {
            name: name.into(),
            physical: None,
            repetition: Some(Repetition::Repeated),
            children: members.len(),
            logical: None,
            id: None,
        });
        path.push(name.into());
        for &(name, optional) in members {
            let at = self.leaves.len();
            let f = Field {
                optional,
                ..Field::required(name, Kind::Text)
            };
            self.field(&f, path, def + 1);
            self.leaves[at].rep = 1;
        }
        path.pop();
    }
}
