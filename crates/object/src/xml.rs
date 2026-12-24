//! The XML an S3 answers with (a list, an error): elements and text. No attributes are read,
//! and no DTD, comment or CDATA is taken.

/// The leaves of `doc`: each element with text and no element inside, as its path
/// (`ListBucketResult/Contents/Key`) and its text; and every element's end (`None`).
pub fn walk(doc: &str, mut visit: impl FnMut(&str, Option<String>)) -> Option<()> {
    let (mut at, mut open, mut path) = (doc.trim_start(), 0usize, String::new());
    let mut roots = 0;
    if let Some(rest) = at.strip_prefix("<?xml") {
        at = rest.split_once("?>")?.1;
    }
    let mut leaf = false;
    loop {
        let (text, rest) = match at.split_once('<') {
            Some(x) => x,
            None => return (open == 0 && roots == 1 && at.trim().is_empty()).then_some(()),
        };
        let (tag, rest) = rest.split_once('>')?;
        at = rest;
        if let Some(name) = tag.strip_prefix('/') {
            let here = path.rsplit('/').next()?;
            if open == 0 || name.trim_end() != here {
                return None;
            }
            if leaf {
                visit(&path, Some(unescape(text)?));
            } else {
                if !text.trim().is_empty() {
                    return None;
                }
                visit(&path, None);
            }
            path.truncate(path.rfind('/').unwrap_or(0));
            open -= 1;
            leaf = false;
        } else {
            if !text.trim().is_empty() {
                return None;
            }
            let empty = tag.ends_with('/');
            let tag = tag.strip_suffix('/').unwrap_or(tag);
            let name = tag.split_ascii_whitespace().next()?;
            if name.starts_with(['!', '?']) || name.contains('/') || open >= 8 {
                return None;
            }
            roots += usize::from(open == 0);
            let len = path.len();
            if open > 0 {
                path.push('/');
            }
            path.push_str(name);
            if empty {
                visit(&path, Some(String::new()));
                path.truncate(len);
                leaf = false;
            } else {
                open += 1;
                leaf = true;
            }
        }
    }
}

fn unescape(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some((before, after)) = rest.split_once('&') {
        out.push_str(before);
        let (name, after) = after.split_once(';')?;
        out.push(match name {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            n => {
                let n = n.strip_prefix('#')?;
                let code = match n.strip_prefix('x') {
                    Some(h) => u32::from_str_radix(h, 16).ok()?,
                    None => n.parse().ok()?,
                };
                char::from_u32(code)?
            }
        });
        rest = after;
    }
    out.push_str(rest);
    Some(out)
}
