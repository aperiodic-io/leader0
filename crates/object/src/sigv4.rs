//! AWS Signature Version 4: the signing calls ring's HMAC and SHA-256, nothing else.

/// The hex of `b`.
pub fn hex(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        s.push(char::from_digit((x >> 4) as u32, 16).expect("a nibble"));
        s.push(char::from_digit((x & 15) as u32, 16).expect("a nibble"));
    }
    s
}

pub fn sha256_hex(b: &[u8]) -> String {
    hex(ring::digest::digest(&ring::digest::SHA256, b).as_ref())
}

/// `s` as a URI component: all but `A-Za-z0-9-._~` as `%XX`, and `/` kept if `slash`.
pub fn uri_encode(s: &str, slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if c.is_ascii_alphanumeric()
            || matches!(c, b'-' | b'.' | b'_' | b'~')
            || (c == b'/' && slash)
        {
            out.push(c as char);
        } else {
            out.push('%');
            out.push_str(&hex(&[c]).to_ascii_uppercase());
        }
    }
    out
}

/// The query string as sent and signed: names and values encoded, sorted.
pub fn query_string(query: &[(&str, &str)]) -> String {
    let mut q: Vec<(String, String)> = (query.iter())
        .map(|(k, v)| (uri_encode(k, false), uri_encode(v, false)))
        .collect();
    q.sort();
    let q: Vec<String> = q.into_iter().map(|(k, v)| format!("{k}={v}")).collect();
    q.join("&")
}

/// What is signed.
pub struct Request<'a> {
    pub method: &'a str,
    /// Encoded once, as sent.
    pub path: &'a str,
    /// As `query_string` gives it.
    pub query: &'a str,
    /// Every header to sign, names in lower case.
    pub headers: &'a [(&'a str, &'a str)],
    pub payload_sha256: &'a str,
}

/// The `Authorization` header of `r` at `date` (`YYYYMMDDTHHMMSSZ`).
pub fn authorization(
    r: &Request,
    date: &str,
    region: &str,
    service: &str,
    key_id: &str,
    secret: &str,
) -> String {
    let mut headers = r.headers.to_vec();
    headers.sort_by_key(|h| h.0);
    let names: Vec<&str> = headers.iter().map(|h| h.0).collect();
    let names = names.join(";");
    let mut canonical = format!("{}\n{}\n{}\n", r.method, r.path, r.query);
    for (name, value) in &headers {
        canonical.push_str(name);
        canonical.push(':');
        canonical.push_str(value.trim());
        canonical.push('\n');
    }
    canonical.push('\n');
    canonical.push_str(&names);
    canonical.push('\n');
    canonical.push_str(r.payload_sha256);
    let day = date.get(..8).unwrap_or(date);
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let mut key = hmac(format!("AWS4{secret}").as_bytes(), day.as_bytes());
    for part in [region, service, "aws4_request"] {
        key = hmac(key.as_ref(), part.as_bytes());
    }
    let signature = hex(hmac(key.as_ref(), to_sign.as_bytes()).as_ref());
    format!(
        "AWS4-HMAC-SHA256 Credential={key_id}/{scope}, SignedHeaders={names}, Signature={signature}"
    )
}

fn hmac(key: &[u8], data: &[u8]) -> ring::hmac::Tag {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    ring::hmac::sign(&key, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "AKIAIOSFODNN7EXAMPLE";
    const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const DATE: &str = "20130524T000000Z";
    const HOST: &str = "examplebucket.s3.amazonaws.com";

    fn signature(r: &Request) -> String {
        let a = authorization(r, DATE, "us-east-1", "s3", ID, SECRET);
        a.rsplit_once("Signature=")
            .map_or(a.clone(), |x| x.1.into())
    }

    /// Why: a signature off by one byte stops every call to the store. These are the four
    /// examples of AWS's "Signature Calculations for the Authorization Header".
    #[test]
    fn aws_s3_published_vectors() {
        let get = Request {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &[
                ("host", HOST),
                ("range", "bytes=0-9"),
                ("x-amz-content-sha256", EMPTY),
                ("x-amz-date", DATE),
            ],
            payload_sha256: EMPTY,
        };
        assert_eq!(
            signature(&get),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
        let body = sha256_hex(b"Welcome to Amazon S3.");
        let put = Request {
            method: "PUT",
            path: &format!("/{}", uri_encode("test$file.text", true)),
            query: "",
            headers: &[
                ("date", "Fri, 24 May 2013 00:00:00 GMT"),
                ("host", HOST),
                ("x-amz-content-sha256", &body),
                ("x-amz-date", DATE),
                ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
            ],
            payload_sha256: &body,
        };
        assert_eq!(
            signature(&put),
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
        let plain = [
            ("host", HOST),
            ("x-amz-content-sha256", EMPTY),
            ("x-amz-date", DATE),
        ];
        for (query, want) in [
            (
                query_string(&[("lifecycle", "")]),
                "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
            ),
            (
                query_string(&[("prefix", "J"), ("max-keys", "2")]),
                "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
            ),
        ] {
            let r = Request {
                method: "GET",
                path: "/",
                query: &query,
                headers: &plain,
                payload_sha256: EMPTY,
            };
            assert_eq!(signature(&r), want, "{query}");
        }
    }
}
