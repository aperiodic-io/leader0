//! What each destination is sent of a span (docs/TRACE-ROUTER.md): a tenant's routes
//! match spans by their attributes, keep a trace or drop it whole by its id (head
//! sampling), and redact at delivery, so the route stream keeps the span as it was sent.

use anyhow::{Context, Result, bail, ensure};
use leader0_otlp::{Span, Value};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

/// A tenant's route: the spans it `match`es (every attribute it names, the span's or its
/// resource's, equal to its value or one of its values), the share of traces it keeps
/// (`sample`), how it redacts them, and the destinations it sends them `to`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Route {
    #[serde(rename = "match", default)]
    pub matches: BTreeMap<String, serde_json::Value>,
    pub to: Vec<String>,
    #[serde(default = "all")]
    pub sample: f64,
    #[serde(default)]
    pub redact: Redact,
}

fn all() -> f64 {
    1.0
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Redact {
    /// `drop`: the messages in and out, system instructions and tool definitions go, from
    /// the span and its events (`CONTENT`).
    #[serde(default)]
    pub content: Content,
    /// Attributes that go, from the span, its events, its links and its resource.
    #[serde(default)]
    pub attributes: Vec<String>,
    /// What is masked in every string the span holds: a regular expression, or `email` or
    /// `credit_card`.
    #[serde(default)]
    pub patterns: Vec<String>,
    /// How: `[REDACTED]` (`mask`), or a keyed hash of what matched (`hash`, with `key`, a
    /// secret's name: the same text hashes the same, so joins still work).
    #[serde(default)]
    pub with: With,
    #[serde(default)]
    pub key: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Content {
    #[default]
    Keep,
    Drop,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum With {
    #[default]
    Mask,
    Hash,
}

/// The attributes that hold a call's content (the GenAI semantic conventions' opt-in ones,
/// and the older shapes backends still read), and the prefixes of their indexed forms.
pub const CONTENT: [&str; 6] = [
    "gen_ai.input.messages",
    "gen_ai.output.messages",
    "gen_ai.system_instructions",
    "gen_ai.tool.definitions",
    "gen_ai.prompt",
    "gen_ai.completion",
];

/// An event's attributes that hold content (the message, choice and operation-details events).
pub const EVENT_CONTENT: [&str; 4] = ["content", "message", "body", "gen_ai.event.content"];

pub const MASK: &str = "[REDACTED]";

/// The built-in patterns.
pub fn pattern(p: &str) -> &str {
    match p {
        "email" => r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
        "credit_card" => r"\b\d(?:[ -]?\d){12,18}\b",
        p => p,
    }
}

/// A destination's whole redaction for a span: what every route that sent it there asks, the
/// strictest of each.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Plan {
    pub drop_content: bool,
    pub attributes: BTreeSet<String>,
    pub patterns: BTreeSet<String>,
    /// The hash's key, when every route that redacts by pattern hashes (else masked).
    pub hash_key: Option<String>,
}

/// Whether a trace is kept at `rate` (head sampling: its id's random part, its last 8 bytes
/// as W3C's, against the rate, so every route, destination and gateway keeps or drops it
/// whole, and a lower rate keeps a subset of a higher one's).
pub fn kept(trace: &[u8; 16], rate: f64) -> bool {
    let x = u64::from_be_bytes(trace[8..].try_into().expect("8 bytes"));
    rate >= 1.0 || (x as f64) < rate * 2f64.powi(64)
}

/// Whether `span` has every attribute `route` matches on (its own, else its resource's).
pub fn matches(route: &Route, span: &Span) -> bool {
    route.matches.iter().all(|(k, want)| {
        let mut kv = span.attributes.iter().chain(span.resource.iter());
        let Some((_, got)) = kv.find(|(key, _)| key == k) else {
            return false;
        };
        let one = |w: &serde_json::Value| match (got, w) {
            (Value::Str(a), serde_json::Value::String(b)) => a == b,
            (Value::Int(a), serde_json::Value::Number(b)) => b.as_i64() == Some(*a),
            (Value::Double(a), serde_json::Value::Number(b)) => b.as_f64() == Some(*a),
            (Value::Bool(a), serde_json::Value::Bool(b)) => a == b,
            _ => false,
        };
        match want {
            serde_json::Value::Array(any) => any.iter().any(one),
            w => one(w),
        }
    })
}

/// What `dest` is sent of `span` under `routes`: None if no route sends it there (or each
/// that would sampled it out); with no routes, every span to every destination as it was
/// sent.
pub fn plan(routes: &[Route], dest: &str, span: &Span) -> Option<Plan> {
    if routes.is_empty() {
        return Some(Plan::default());
    }
    let sending = (routes.iter())
        .filter(|r| r.to.iter().any(|t| t == dest))
        .filter(|r| kept(&span.trace_id, r.sample) && matches(r, span));
    let (mut plan, mut sent, mut hash) = (Plan::default(), false, None::<Option<&String>>);
    for r in sending {
        sent = true;
        plan.drop_content |= r.redact.content == Content::Drop;
        plan.attributes.extend(r.redact.attributes.iter().cloned());
        plan.patterns.extend(r.redact.patterns.iter().cloned());
        if !r.redact.patterns.is_empty() {
            // (masked if any route that redacts by pattern masks: the strictest)
            let this = (r.redact.with == With::Hash)
                .then_some(r.redact.key.as_ref())
                .flatten();
            hash = Some(match hash {
                None => this,
                Some(was) => was.and(this),
            });
        }
    }
    plan.hash_key = hash.flatten().cloned();
    sent.then_some(plan)
}

/// `span` redacted by `plan`, with `key` the hash's key if it hashes.
// Limitation: the plan's patterns compiled at each span; kept compiled per route if a
// profile says so
pub fn apply(plan: &Plan, key: Option<&[u8]>, mut span: Span) -> Span {
    let content = |k: &str| {
        CONTENT
            .iter()
            .any(|c| k == *c || k.strip_prefix(c).is_some_and(|r| r.starts_with('.')))
    };
    let named = |k: &str| plan.attributes.contains(k);
    let gone = |k: &str| named(k) || (plan.drop_content && content(k));
    span.attributes.retain(|(k, _)| !gone(k));
    for e in &mut span.events {
        let event_content = |k: &str| plan.drop_content && EVENT_CONTENT.contains(&k);
        e.attributes.retain(|(k, _)| !gone(k) && !event_content(k));
    }
    for l in &mut span.links {
        l.attributes.retain(|(k, _)| !named(k));
    }
    let mut resource: Vec<(String, Value)> = span.resource.iter().cloned().collect();
    resource.retain(|(k, _)| !named(k));
    if !plan.patterns.is_empty() {
        // (one by one, as `check` compiled them: joined, two that each fit regex's size limit
        // may not)
        let res: Vec<regex::Regex> = (plan.patterns.iter())
            .map(|p| regex::Regex::new(pattern(p)).expect("checked at start"))
            .collect();
        let key = plan.hash_key.as_ref().and(key);
        let hide = |t: &str| -> String {
            let mut t = t.to_string();
            for re in &res {
                t = (re.replace_all(&t, |m: &regex::Captures| match key {
                    None => MASK.to_string(),
                    Some(k) => hashed(k, &m[0]),
                }))
                .into_owned();
            }
            t
        };
        fn walk(v: &mut Value, hide: &dyn Fn(&str) -> String) {
            match v {
                Value::Str(s) => *s = hide(s),
                Value::Array(a) => a.iter_mut().for_each(|v| walk(v, hide)),
                Value::Map(m) => m.iter_mut().for_each(|(_, v)| walk(v, hide)),
                _ => {}
            }
        }
        let kvs = (span.attributes.iter_mut().chain(resource.iter_mut()))
            .chain(span.events.iter_mut().flat_map(|e| e.attributes.iter_mut()))
            .chain(span.links.iter_mut().flat_map(|l| l.attributes.iter_mut()));
        kvs.for_each(|(_, v)| walk(v, &hide));
        span.name = hide(&span.name);
        span.status_message = hide(&span.status_message);
        for e in &mut span.events {
            e.name = hide(&e.name);
        }
    }
    span.resource = resource.into();
    span
}

/// `text` as `[hash:...]`: its HMAC-SHA256 under `key`, its first 8 bytes in the letters a to p
/// (no digit or `@`, so no built-in pattern matches it again).
fn hashed(key: &[u8], text: &str) -> String {
    let tag = ring::hmac::sign(
        &ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key),
        text.as_bytes(),
    );
    let letters: String = (tag.as_ref()[..8].iter())
        .flat_map(|b| [b >> 4, b & 15])
        .map(|n| (b'a' + n) as char)
        .collect();
    format!("[hash:{letters}]")
}

/// A tenant's routes checked: destinations it has, rates in [0, 1], patterns that compile,
/// a hash's key one of its secrets.
pub fn check(prefix: &str, routes: &[Route], dests: &BTreeSet<&String>) -> Result<()> {
    for (i, r) in routes.iter().enumerate() {
        let at = format!("router.prefixes.{prefix}.routes[{i}]");
        for t in &r.to {
            ensure!(
                dests.contains(t),
                "{at}.to: {t:?} is none of its destinations"
            );
        }
        ensure!((0.0..=1.0).contains(&r.sample), "{at}.sample: from 0 to 1");
        for (k, v) in &r.matches {
            let scalar = |v: &serde_json::Value| v.is_string() || v.is_number() || v.is_boolean();
            let ok = match v {
                serde_json::Value::Array(a) => !a.is_empty() && a.iter().all(scalar),
                v => scalar(v),
            };
            ensure!(ok, "{at}.match.{k}: a value, or a list of values");
        }
        for p in &r.redact.patterns {
            regex::Regex::new(pattern(p)).with_context(|| format!("{at}.redact.patterns"))?;
        }
        if r.redact.with == With::Hash {
            let Some(key) = &r.redact.key else {
                bail!("{at}.redact: `with: hash` needs `key`, a secret's name");
            };
            let mine = key.strip_prefix(prefix).is_some_and(|k| k.starts_with('/'));
            ensure!(mine, "{at}.redact.key: {key:?} is not this prefix's secret");
        }
    }
    Ok(())
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    fn s(v: &str) -> Value {
        Value::Str(v.into())
    }

    fn route(m: serde_json::Value, to: &[&str], sample: f64) -> Route {
        Route {
            matches: serde_json::from_value(m).unwrap(),
            to: to.iter().map(|t| t.to_string()).collect(),
            sample,
            redact: Redact::default(),
        }
    }

    fn span(attrs: Vec<(String, Value)>, resource: Vec<(String, Value)>) -> Span {
        Span {
            trace_id: [7; 16],
            attributes: attrs,
            resource: resource.into(),
            ..Span::default()
        }
    }

    /// The matcher spelled out: each key's value, the span's own else its resource's, equal
    /// to the route's value or one of its list's.
    fn reference(m: &BTreeMap<String, serde_json::Value>, sp: &Span) -> bool {
        m.iter().all(|(k, want)| {
            let got = (sp.attributes.iter().chain(sp.resource.iter()))
                .find(|(key, _)| key == k)
                .map(|(_, v)| v);
            let one = |w: &serde_json::Value| match (got, w) {
                (Some(Value::Str(a)), serde_json::Value::String(b)) => a == b,
                (Some(Value::Int(a)), serde_json::Value::Number(b)) => b.as_i64() == Some(*a),
                (Some(Value::Bool(a)), serde_json::Value::Bool(b)) => a == b,
                (Some(Value::Double(a)), serde_json::Value::Number(b)) => b.as_f64() == Some(*a),
                _ => false,
            };
            match want {
                serde_json::Value::Array(any) => any.iter().any(one),
                w => one(w),
            }
        })
    }

    fn value() -> impl Strategy<Value = Value> {
        prop_oneof![
            "[ab]{1,2}".prop_map(Value::Str),
            (0i64..3).prop_map(Value::Int),
            any::<bool>().prop_map(Value::Bool),
            (0i32..3).prop_map(|d| Value::Double(f64::from(d) / 2.0)),
        ]
    }

    fn json(v: &Value) -> serde_json::Value {
        match v {
            Value::Str(s) => s.clone().into(),
            Value::Int(i) => (*i).into(),
            Value::Bool(b) => (*b).into(),
            Value::Double(d) => (*d).into(),
            _ => unreachable!(),
        }
    }

    proptest! {
        /// Why: a route sends what an operator would read its `match` to say,
        /// no more: a span's own attribute, else its resource's (`service.name`), equal to the
        /// value or one of a list's, every key.
        #[test]
        fn a_route_matches_what_its_attributes_say(
            attrs in proptest::collection::vec(("k[123]", value()), 0..4),
            resource in proptest::collection::vec(("k[123]", value()), 0..3),
            m in proptest::collection::vec(("k[123]", proptest::collection::vec(value(), 1..3)), 0..3),
        ) {
            let sp = span(attrs, resource);
            let m: serde_json::Map<String, serde_json::Value> = m.iter().map(|(k, vs)| {
                let v = match &vs[..] {
                    [one] => json(one),
                    many => serde_json::Value::Array(many.iter().map(json).collect()),
                };
                (k.clone(), v)
            }).collect();
            let r = route(serde_json::Value::Object(m), &["d"], 1.0);
            prop_assert_eq!(matches(&r, &sp), reference(&r.matches, &sp));
        }

        /// Why: a trace is kept or dropped whole, the same in every route,
        /// destination and gateway, so a destination never gets half a trace; a lower rate
        /// keeps a subset of what a higher one keeps; 0 keeps none, 1 all.
        #[test]
        fn a_trace_is_kept_whole_and_a_lower_rate_keeps_a_subset(
            trace: [u8; 16], other: [u8; 8], a in 0.0f64..=1.0, b in 0.0f64..=1.0,
        ) {
            let (lo, hi) = if a < b { (a, b) } else { (b, a) };
            prop_assert!(!kept(&trace, lo) || kept(&trace, hi));
            prop_assert!(kept(&trace, 1.0));
            prop_assert!(!kept(&trace, 0.0));
            prop_assert!(!kept(&[0; 16], 0.0), "0 keeps none, the lowest id too");
            // (its spans share its id: the rest of a span is nothing to the decision)
            let same = { let mut t = trace; t[..8].copy_from_slice(&other); t };
            prop_assert_eq!(kept(&trace, a), kept(&same, a));
        }
    }

    /// Why: about `rate` of traces are kept (a share, not none or all),
    /// by the id's random part, its last 8 bytes (W3C's): ids whose first bytes are a time
    /// (X-Ray's) are sampled as well, not kept or dropped by the second.
    #[test]
    fn about_the_rate_of_traces_is_kept() {
        let n = 20_000;
        let kept_of = |rate| {
            (0..n)
                .filter(|i: &u32| {
                    let mut t = [0u8; 16];
                    t[..4].copy_from_slice(&0x6789_abcd_u32.to_be_bytes()); // (one second)
                    t[8..].copy_from_slice(
                        &u64::from(*i)
                            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                            .to_be_bytes(),
                    );
                    kept(&t, rate)
                })
                .count() as f64
                / f64::from(n)
        };
        for rate in [0.1, 0.25, 0.5, 0.9] {
            assert!(
                (kept_of(rate) - rate).abs() < 0.02,
                "{rate}: {}",
                kept_of(rate)
            );
        }
    }

    /// Why: a span goes to the union of the destinations of every route it
    /// matches and keeps, each once, with the strictest redaction of those routes; with no
    /// routes, everything everywhere as sent; a destination no route names gets none.
    #[test]
    fn a_destination_gets_what_its_routes_send_redacted_by_the_strictest() {
        let sp = span(vec![("service.name".into(), s("checkout"))], vec![]);
        let mut a = route(
            serde_json::json!({"service.name": "checkout"}),
            &["x", "y"],
            1.0,
        );
        a.redact = Redact {
            attributes: vec!["user.email".into()],
            patterns: vec!["email".into()],
            with: With::Hash,
            key: Some("acme/k".into()),
            ..Redact::default()
        };
        let mut b = route(serde_json::json!({}), &["x"], 1.0);
        b.redact = Redact {
            content: Content::Drop,
            attributes: vec!["enduser.id".into()],
            patterns: vec!["email".into()],
            ..Redact::default()
        };
        let c = route(serde_json::json!({"service.name": "other"}), &["z"], 1.0);
        let routes = [a, b, c];
        let x = plan(&routes, "x", &sp).unwrap();
        assert!(x.drop_content);
        assert_eq!(
            x.attributes,
            ["enduser.id".to_string(), "user.email".into()].into()
        );
        assert_eq!(x.hash_key, None, "masked: one route masks");
        let y = plan(&routes, "y", &sp).unwrap();
        assert!(!y.drop_content);
        assert_eq!(y.hash_key.as_deref(), Some("acme/k"));
        assert_eq!(plan(&routes, "z", &sp), None);
        assert_eq!(plan(&[], "z", &sp), Some(Plan::default()));
        // (sampled out by its one route: none; kept by another: sent)
        let none = route(serde_json::json!({}), &["x"], 0.0);
        assert_eq!(plan(std::slice::from_ref(&none), "x", &sp), None);
        let both = [none, route(serde_json::json!({}), &["x"], 1.0)];
        assert_eq!(plan(&both, "x", &sp), Some(Plan::default()));
    }

    fn text() -> impl Strategy<Value = String> {
        prop_oneof![
            "[a-z ]{0,8}",
            "[a-z]{1,6}@[a-z]{1,6}\\.(com|io)",
            "4111[ -]?1111[ -]?1111[ -]?1111",
            "[a-z ]{0,4}[a-z]{1,4}@x\\.org[a-z ]{0,4}",
        ]
    }

    fn strings(sp: &Span) -> Vec<String> {
        fn of(v: &Value, out: &mut Vec<String>) {
            match v {
                Value::Str(s) => out.push(s.clone()),
                Value::Array(a) => a.iter().for_each(|v| of(v, out)),
                Value::Map(m) => m.iter().for_each(|(_, v)| of(v, out)),
                _ => {}
            }
        }
        let mut out = vec![sp.name.clone(), sp.status_message.clone()];
        let kvs = (sp.attributes.iter().chain(sp.resource.iter()))
            .chain(sp.events.iter().flat_map(|e| e.attributes.iter()))
            .chain(sp.links.iter().flat_map(|l| l.attributes.iter()));
        kvs.for_each(|(_, v)| of(v, &mut out));
        out
    }

    proptest! {
        /// Why: a destination that must not get a tenant's users' addresses
        /// or card numbers gets none, wherever in the span they are (its attributes, nested
        /// values, its events', links' and resource's, its name and status), and redacting
        /// again changes nothing; listed attributes go everywhere and content goes from the
        /// span and its events; what was not asked for stays. A hash is the same for the same
        /// text and key, so joins still work, and another key's is another.
        #[test]
        fn redaction_leaves_no_match_is_idempotent_and_takes_only_what_it_says(
            texts in proptest::collection::vec(text(), 6),
            hash in any::<bool>(),
            drop_content in any::<bool>(),
        ) {
            let kv = |k: &str, t: &str| (k.to_string(), s(t));
            let mut sp = span(
                vec![
                    kv("note", &texts[0]),
                    ("nested".into(), Value::Array(vec![Value::Map(vec![kv("x", &texts[1])])])),
                    kv("user.email", &texts[2]),
                    kv("gen_ai.input.messages", &texts[3]),
                    kv("gen_ai.prompt.0.content", &texts[3]),
                    ("n".into(), Value::Int(4111)),
                ],
                vec![kv("host.owner", &texts[4]), kv("user.email", "a@b.io")],
            );
            sp.name = texts[5].clone();
            sp.status_message = texts[0].clone();
            sp.events = vec![leader0_otlp::Event { time_ns: 1, name: "gen_ai.choice".into(),
                attributes: vec![kv("message", &texts[1]), kv("index", "0")] }];
            sp.links = vec![leader0_otlp::Link { attributes: vec![kv("user.email", &texts[2])], ..Default::default() }];
            let p = Plan {
                drop_content,
                attributes: ["user.email".to_string()].into(),
                patterns: ["email".to_string(), "credit_card".to_string()].into(),
                hash_key: hash.then(|| "acme/k".into()),
            };
            let key = hash.then_some(&b"k1"[..]);
            let out = apply(&p, key, sp.clone());
            let res: Vec<regex::Regex> = p.patterns.iter().map(|p| regex::Regex::new(pattern(p)).unwrap()).collect();
            for t in strings(&out) {
                prop_assert!(res.iter().all(|r| !r.is_match(&t)), "{t:?} left");
            }
            prop_assert_eq!(&apply(&p, key, out.clone()), &out, "idempotent");
            let keys = |kv: &[(String, Value)]| kv.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>();
            prop_assert!(!keys(&out.attributes).contains(&"user.email".into()));
            prop_assert!(!keys(&out.resource).contains(&"user.email".into()));
            prop_assert!(out.links[0].attributes.is_empty());
            let content = keys(&out.attributes).iter().any(|k| k.starts_with("gen_ai.input") || k.starts_with("gen_ai.prompt"));
            prop_assert_eq!(content, !drop_content);
            prop_assert_eq!(keys(&out.events[0].attributes).contains(&"message".into()), !drop_content);
            prop_assert!(keys(&out.events[0].attributes).contains(&"index".into()));
            prop_assert!(keys(&out.attributes).contains(&"note".into()) && keys(&out.attributes).contains(&"n".into()));
            prop_assert_eq!(&out.attributes.iter().find(|(k, _)| k == "n").unwrap().1, &Value::Int(4111));
            // (the same text, the same hash; another key, another)
            if hash {
                let again = apply(&p, key, sp.clone());
                prop_assert_eq!(&again, &out);
                if texts[0].contains('@') {
                    let other = apply(&p, Some(b"k2"), sp.clone());
                    prop_assert_ne!(&other.attributes[0], &out.attributes[0]);
                }
            }
        }
    }

    /// Why: the routes' patterns are checked one by one at start, so they are
    /// applied one by one: joined, two that each fit regex's size limit can overflow it, and
    /// the worker panicked at its first span, its shard stopped for good.
    #[test]
    fn patterns_that_each_fit_are_applied_however_many() {
        let (a, b) = (r"\w{200}".to_string(), r"x\w{200}".to_string());
        let routes: Vec<Route> = serde_json::from_value(serde_json::json!([
            {"to": ["d"], "redact": {"patterns": [a, b]}}]))
        .unwrap();
        let d = "d".to_string();
        check("acme", &routes, &[&d].into()).unwrap();
        let plan = plan(&routes, "d", &span(vec![], vec![])).unwrap();
        let long = "y".repeat(250);
        let sp = span(vec![("k".into(), s(&long))], vec![]);
        let out = apply(&plan, None, sp);
        assert_eq!(out.attributes[0].1, s(&format!("{MASK}{}", "y".repeat(50))));
    }

    /// Why: a hash is HMAC-SHA256 under the tenant's key, a value an auditor can
    /// compute again (a known vector), in letters no built-in pattern matches.
    #[test]
    fn a_hash_is_the_text_s_hmac_under_the_key() {
        assert_eq!(hashed(b"k1", "a@b.io"), "[hash:hnmkegmomgnhaihh]");
    }

    /// Why: routes that would fail at a send, or reach another tenant's secret, are
    /// refused when the gateway starts.
    #[test]
    fn routes_are_refused_at_start_for_what_would_not_hold() {
        let x = "x".to_string();
        let dests: BTreeSet<&String> = [&x].into();
        let r = |j: serde_json::Value| -> Vec<Route> {
            serde_json::from_value(serde_json::json!([j])).unwrap()
        };
        assert!(check("acme", &r(serde_json::json!({"to": ["x"]})), &dests).is_ok());
        let hash = serde_json::json!({"to": ["x"], "redact": {"patterns": ["email"], "with": "hash", "key": "acme/k"}});
        let list = serde_json::json!({"to": ["x"], "match": {"k": ["a", 1, true]}});
        assert!(check("acme", &r(list), &dests).is_ok());
        assert!(check("acme", &r(hash), &dests).is_ok());
        for bad in [
            serde_json::json!({"to": ["y"]}),
            serde_json::json!({"to": ["x"], "sample": 1.5}),
            serde_json::json!({"to": ["x"], "sample": -0.1}),
            serde_json::json!({"to": ["x"], "redact": {"patterns": ["("]}}),
            serde_json::json!({"to": ["x"], "redact": {"with": "hash"}}),
            serde_json::json!({"to": ["x"], "redact": {"with": "hash", "key": "bolt/k"}}),
            serde_json::json!({"to": ["x"], "match": {"k": {"a": 1}}}),
            serde_json::json!({"to": ["x"], "match": {"k": []}}),
            serde_json::json!({"to": ["x"], "match": {"k": [["a"]]}}),
        ] {
            assert!(check("acme", &r(bad.clone()), &dests).is_err(), "{bad}");
        }
    }
}
