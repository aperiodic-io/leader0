//! An object's name: `/`-separated parts, percent-encoded as `object_store` 0.14 did, so that
//! a store written before this crate is read by the same names.

use std::borrow::Cow;

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Path {
    raw: String,
}

/// One part of a name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PathPart<'a> {
    raw: Cow<'a, str>,
}

/// `%XX` as the byte it names; a `%` that starts none stays.
pub(crate) fn percent_decode(s: &[u8]) -> Vec<u8> {
    let nibble = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let (mut out, mut i) = (Vec::with_capacity(s.len()), 0);
    while i < s.len() {
        if s[i] == b'%'
            && let Some(h) = s.get(i + 1).copied().and_then(nibble)
            && let Some(l) = s.get(i + 2).copied().and_then(nibble)
        {
            out.push(h * 16 + l);
            i += 3;
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    out
}

/// Whether a byte of a part is written `%XX`.
fn encoded(b: u8) -> bool {
    !(0x20..0x7f).contains(&b) || b"/\\{^}%`]\">[~<#|*?".contains(&b)
}

fn encode(s: &str) -> Cow<'_, str> {
    if s == "." {
        return "%2E".into();
    }
    if s == ".." {
        return "%2E%2E".into();
    }
    if !s.bytes().any(encoded) {
        return s.into();
    }
    let mut out = String::with_capacity(s.len() + 8);
    for &b in s.as_bytes() {
        if encoded(b) {
            out.push('%');
            out.push_str(&format!("{b:02X}"));
        } else {
            out.push(b as char);
        }
    }
    out.into()
}

impl<'a> From<&'a str> for PathPart<'a> {
    fn from(s: &'a str) -> Self {
        PathPart { raw: encode(s) }
    }
}

impl From<String> for PathPart<'static> {
    fn from(s: String) -> Self {
        PathPart {
            raw: encode(&s).into_owned().into(),
        }
    }
}

impl<'a> From<&'a String> for PathPart<'a> {
    fn from(s: &'a String) -> Self {
        PathPart { raw: encode(s) }
    }
}

impl AsRef<str> for PathPart<'_> {
    fn as_ref(&self) -> &str {
        &self.raw
    }
}

impl Path {
    /// `path` as it is: one `/` at either end dropped, an empty part, `.`, `..` or a control
    /// character refused.
    pub fn parse(path: impl AsRef<str>) -> Result<Path, crate::Error> {
        let p = path.as_ref();
        let s = p.strip_prefix('/').unwrap_or(p);
        if s.is_empty() {
            return Ok(Path::default());
        }
        let s = s.strip_suffix('/').unwrap_or(s);
        let bad = |part: &str| {
            part.is_empty()
                || part == "."
                || part == ".."
                || part.chars().any(|c| c.is_ascii_control())
        };
        if s.split('/').any(bad) {
            return Err(crate::Error::InvalidPath { path: p.into() });
        }
        Ok(Path { raw: s.into() })
    }

    /// A URL's path, percent-decoded, then parsed.
    pub fn from_url_path(path: &str) -> Result<Path, crate::Error> {
        let bytes = percent_decode(path.as_bytes());
        match String::from_utf8(bytes) {
            Ok(s) => Path::parse(s),
            Err(_) => Err(crate::Error::InvalidPath { path: path.into() }),
        }
    }

    /// `part` under this name. (An empty one leaves a `/` at the end, as `object_store` did:
    /// a name is what was written.)
    pub fn join<'a>(mut self, part: impl Into<PathPart<'a>>) -> Path {
        if !self.raw.is_empty() {
            self.raw.push('/');
        }
        self.raw.push_str(&part.into().raw);
        self
    }

    /// `raw`, a part as another name holds it.
    pub(crate) fn join_raw(mut self, raw: &str) -> Path {
        self.push(raw);
        self
    }

    fn push(&mut self, raw: &str) {
        if raw.is_empty() {
            return;
        }
        if !self.raw.is_empty() {
            self.raw.push('/');
        }
        self.raw.push_str(raw);
    }

    pub fn parts(&self) -> impl Iterator<Item = PathPart<'_>> {
        (self.raw.split_terminator('/')).map(|s| PathPart { raw: s.into() })
    }

    /// The parts after `prefix`'s; None: it is not under `prefix`.
    pub fn prefix_match(&self, prefix: &Path) -> Option<impl Iterator<Item = PathPart<'_>>> {
        let mut rest = self.raw.strip_prefix(&prefix.raw)?;
        if !rest.is_empty() && !prefix.raw.is_empty() {
            rest = rest.strip_prefix('/')?;
        }
        Some((rest.split_terminator('/')).map(|s| PathPart { raw: s.into() }))
    }

    pub fn filename(&self) -> Option<&str> {
        match self.raw.is_empty() {
            true => None,
            false => self.raw.rsplit('/').next(),
        }
    }
}

impl<'a, I: Into<PathPart<'a>>> FromIterator<I> for Path {
    fn from_iter<T: IntoIterator<Item = I>>(parts: T) -> Self {
        let mut p = Path::default();
        for part in parts {
            p.push(&part.into().raw);
        }
        p
    }
}

impl From<&str> for Path {
    fn from(s: &str) -> Self {
        Path::from_iter(s.split('/'))
    }
}

impl From<String> for Path {
    fn from(s: String) -> Self {
        Path::from(s.as_str())
    }
}

impl AsRef<str> for Path {
    fn as_ref(&self) -> &str {
        &self.raw
    }
}

impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.raw.fmt(f)
    }
}
