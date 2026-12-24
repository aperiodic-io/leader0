//! The URLs this crate takes: a store's (`s3://bucket/dir`, `file:///dir`, `memory:///dir`)
//! and an S3 endpoint's (`http[s]://host[:port][/base]`). Not a general URL parser.

pub fn percent_decode(s: &[u8]) -> Vec<u8> {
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

/// `scheme://authority/path`: the parts as written (no query, fragment or user).
#[derive(Debug, PartialEq, Eq)]
pub struct Url<'a> {
    pub scheme: &'a str,
    pub authority: &'a str,
    pub path: &'a str,
}

pub fn parse(url: &str) -> Option<Url<'_>> {
    let (scheme, rest) = url.split_once("://")?;
    let ok = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.');
    if scheme.is_empty() || !scheme.chars().all(ok) {
        return None;
    }
    if rest.contains(['?', '#']) || rest.chars().any(|c| c.is_ascii_control() || c == ' ') {
        return None;
    }
    let at = rest.find('/').unwrap_or(rest.len());
    let (authority, path) = rest.split_at(at);
    if authority.contains('@') {
        return None;
    }
    Some(Url {
        scheme,
        authority,
        path,
    })
}
