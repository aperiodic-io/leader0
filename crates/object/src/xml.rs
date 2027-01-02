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
                let (digits, radix) = match n.strip_prefix('x') {
                    Some(h) => (h, 16),
                    None => (n, 10),
                };
                // (`from_str_radix` takes a sign; a reference has none)
                if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
                let code = u32::from_str_radix(digits, radix).ok()?;
                char::from_u32(code)?
            }
        });
        rest = after;
    }
    out.push_str(rest);
    Some(out)
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn leaves(doc: &str) -> Option<Vec<(String, Option<String>)>> {
        let mut all = vec![];
        walk(doc, |p, v| all.push((p.to_string(), v)))?;
        Some(all)
    }

    fn escaped(text: &str, numeric: bool) -> String {
        (text.chars())
            .map(|c| match c {
                c if numeric => format!("&#x{:x};", c as u32),
                '&' => "&amp;".into(),
                '<' => "&lt;".into(),
                '>' => "&gt;".into(),
                '"' => "&quot;".into(),
                '\'' => "&apos;".into(),
                c => c.to_string(),
            })
            .collect()
    }

    proptest! {
        /// Why: a key or a message may hold any character; a list read wrong loses objects.
        #[test]
        fn a_leaf_s_text_is_read_back(text in any::<String>(), numeric in any::<bool>()) {
            let doc = format!(
                "<?xml version=\"1.0\"?>\n<A xmlns=\"x\">\n <B><C>{}</C></B><D/></A>\n",
                escaped(&text, numeric)
            );
            prop_assert_eq!(leaves(&doc), Some(vec![
                ("A/B/C".to_string(), Some(text.clone())),
                ("A/B".to_string(), None),
                ("A/D".to_string(), Some(String::new())),
                ("A".to_string(), None),
            ]));
        }

        /// Why: a document cut short is never taken for the whole of one.
        #[test]
        fn a_document_cut_short_is_refused(text in "[a-z<>&;/]{0,12}", cut in any::<prop::sample::Index>()) {
            let doc = format!("<A><B>{}</B></A>", escaped(&text, false));
            prop_assert_eq!(leaves(&doc[..cut.index(doc.len())]), None);
        }

        #[test]
        fn anything_is_read_or_refused(doc in any::<String>()) {
            let _ = leaves(&doc);
        }
    }

    /// Why: what is not the XML a store answers with is refused, not read in part.
    #[test]
    fn what_is_not_taken_is_refused() {
        for doc in [
            "<A><!-- c --></A>",
            "<!DOCTYPE a><A/>",
            "<A><!x></!x></A>",
            "<A><?x></?x></A>",
            "<A><![CDATA[x]]></A>",
            "<A></B>",
            "</A>",
            "<A/><B/>",
            "<A>x<B/></A>",
            "<A><B/>x</A>",
            "x<A/>",
            "<A/>x",
            "<A>&nope;</A>",
            "<A>&#x+41;</A>",
            "<A>&#+65;</A>",
            "<A>&#xd800;</A>",
            "<A>&amp</A>",
            "<a><a><a><a><a><a><a><a><a/></a></a></a></a></a></a></a></a>",
            "",
        ] {
            assert_eq!(leaves(doc), None, "{doc}");
        }
    }
}
