use super::*;
use proptest::prelude::*;

/// Why: the bound is a half, and a node at it is not warned: the sizing rule an operator
/// is given (twice what the streams may retain) must not itself draw the warning.
#[test]
fn a_node_at_twice_what_its_streams_retain_is_not_warned() {
    let with = |stream: u64| {
        let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
        c.retention_bytes = Some(1_000);
        let s = StreamConfig {
            retention_bytes: Some(stream),
            ..Default::default()
        };
        c.streams.insert("s".into(), s);
        c.retained_share_warning()
    };
    assert_eq!(with(500), None);
    assert!(with(501).is_some_and(|w| w.contains("50% of the node's cap")));
}

proptest! {
    /// Why: a node whose cap takes more segments than the write gate leaves the log refuses
    /// every write once it holds them, and its cap drops none: it says so at its start, and a
    /// node whose cap drops segments before then does not.
    #[test]
    fn a_node_whose_cap_the_gate_closes_before_is_warned(
        segment in 5u64..64,
        segments in 1_290u64..1_310,
        rest in 0u64..4096,
    ) {
        let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
        c.segment_size = segment << 10;
        prop_assert_eq!(c.segments_warning(), None, "no cap");
        let holds = c.segment_size - 4096;
        c.retention_bytes = Some(segments * holds + rest % holds);
        let w = c.segments_warning();
        prop_assert_eq!(w.is_some(), segments + 2 > 1_300, "{:?}", w);
        let says = format!("{} segments", segments + 2);
        prop_assert!(w.is_none_or(|w| w.contains(&says)));
    }

    /// Why: what streams retain of a dropped segment is written again, so the share of
    /// the node's cap they may retain says how much a node at its cap rewrites (issue
    /// an earlier change: 8 GB copied for a 1 GB log at a share of 0.9). The share an operator is
    /// warned by must be that of the streams the cleaner copies for: those with a byte
    /// cap of their own, not compacted ones, and none without a node cap.
    #[test]
    fn the_share_of_the_cap_streams_may_retain_counts_the_streams_copied_forward(
        caps in prop::collection::vec((prop::option::of(0u64..2_000), any::<bool>()), 0..6),
        node in prop::option::of(1u64..4_000),
    ) {
        let mut c = NodeConfig::single(0, "a", "/tmp/x".into(), "t".into());
        c.retention_bytes = node;
        let mut sum = 0;
        for (i, &(retention_bytes, compacted)) in caps.iter().enumerate() {
            let s = StreamConfig { retention_bytes, compacted, ..Default::default() };
            c.streams.insert(format!("s{i}"), s);
            sum += retention_bytes.filter(|_| !compacted).unwrap_or(0);
        }
        let share = node.map(|n| sum as f64 / n as f64);
        prop_assert_eq!(c.retained_share(), share);
        let warned = c.retained_share_warning();
        prop_assert_eq!(warned.is_some(), share.is_some_and(|s| s > 0.5), "{:?}", warned);
        if let (Some(w), Some(s)) = (warned, share) {
            let pct = format!("{}% of the node's cap", (s * 100.0).round());
            prop_assert!(w.contains(&pct), "{}", w);
        }
    }
}

proptest! {
    /// Why: every part of the node (the passes, the cleaner, the reads) asks one function
    /// which retention a stream has. Against the rule spelled out: its own entry, else the
    /// class with the longest prefix it starts with, else none.
    #[test]
    fn a_stream_s_config_is_its_own_entry_else_its_longest_class(
        keys in prop::collection::btree_set("[a_/]{0,3}\\*?", 0..8),
        name in "[a_/]{0,5}\\*?",
    ) {
        let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        for (i, k) in keys.iter().enumerate() {
            let own = StreamConfig { retention_bytes: Some(i as u64), ..Default::default() };
            c.streams.insert(k.clone(), own);
        }
        let class = keys
            .iter()
            .filter(|k| k.ends_with('*') && name.starts_with(&k[..k.len() - 1]))
            .filter(|_| !name.starts_with("__"))
            .max_by_key(|k| k.len());
        let want = keys.get(&name).or(class);
        let got = c.stream(&name).map(|(k, s)| (k.to_string(), s.retention_bytes));
        let at = |k: &String| keys.iter().position(|x| x == k).map(|i| i as u64);
        prop_assert_eq!(got, want.map(|k| (k.clone(), at(k))));
    }
}

proptest! {
    /// Why: what keeps a stream (its retention, its copies, the series its readers' lag is
    /// counted under) is decided once (`classed`), so the appends, the passes, the
    /// listing and the scrape cannot disagree: the config's own entry, else its longest
    /// class, else its tenant's class in the control plane, under `<tenant>/*`. A stream's
    /// own entry is no class: its readers keep series of their own; every class, the
    /// config's or a tenant's, is one series however many streams it covers.
    #[test]
    fn a_stream_is_kept_by_the_config_first_then_its_tenant_s_class(
        keys in prop::collection::btree_set("[a_/]{0,3}\\*?", 0..8),
        name in "[a_/]{0,5}",
        tenant in prop::option::of(0u64..100),
    ) {
        let mut c = NodeConfig::single(0, "a", "unused".into(), "tok".into());
        for (i, k) in keys.iter().enumerate() {
            let own = StreamConfig { retention_bytes: Some(i as u64), ..Default::default() };
            c.streams.insert(k.clone(), own);
        }
        let of_tenant = || tenant.map(|t| StreamConfig { retention_ms: Some(t), ..Default::default() });
        let got = classed(&c, &name, of_tenant);
        match c.stream(&name) {
            Some((k, own)) => {
                let (key, kept) = got.clone().unwrap();
                prop_assert_eq!((key, kept.retention_bytes), (ClassKey::Config(k), own.retention_bytes));
                prop_assert_eq!(key.label(&name), Some(k.to_string()));
                prop_assert_eq!(key.is_class(), k.ends_with('*'));
            }
            None => {
                let (key, kept) = got.clone().unzip();
                prop_assert_eq!(kept.and_then(|k| k.retention_ms), tenant);
                prop_assert_eq!(key, tenant.map(|_| ClassKey::Tenant));
                if let Some(key) = key {
                    let want = name.find('/').map(|at| format!("{}*", &name[..=at]));
                    prop_assert_eq!(key.label(&name), want);
                    prop_assert!(key.is_class());
                }
            }
        }
    }
}

proptest! {
    /// Why: a stream named in `streams` by itself is configured as its operator wrote it, even
    /// where a class (`prefix*`) also matches it; without its own entry, the longest such class
    /// says what it is.
    #[test]
    fn a_stream_s_own_entry_comes_before_any_class(name in "[a-z]{1,8}", cut in 0usize..9) {
        let prefix = &name[..cut.min(name.len())];
        let mut streams = std::collections::BTreeMap::new();
        streams.insert(format!("{prefix}*"), 2u8);
        streams.insert("*".to_string(), 3u8);
        streams.insert(name.clone(), 1u8);
        prop_assert_eq!(class_of(&streams, &name), Some((name.as_str(), &1)));
        streams.remove(&name);
        let class = format!("{prefix}*");
        let want = if prefix.is_empty() { 3 } else { 2 };
        prop_assert_eq!(class_of(&streams, &name), Some((class.as_str(), &want)));
    }
}
