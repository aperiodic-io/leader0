//! The client against a real S3 server, run by hand:
//! `LEADER0_S3_ENDPOINT=http://127.0.0.1:9000 LEADER0_S3_BUCKET=b AWS_ACCESS_KEY_ID=...
//! AWS_SECRET_ACCESS_KEY=... cargo test -p leader0-object --test server -- --ignored`

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use leader0_object::path::Path;
use leader0_object::{Error, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "needs a server: LEADER0_S3_ENDPOINT"]
async fn a_server_keeps_every_promise_the_nodes_rely_on() {
    let var = |n: &str| std::env::var(n).expect(n);
    let options = BTreeMap::from([
        ("aws_endpoint".to_string(), var("LEADER0_S3_ENDPOINT")),
        ("aws_allow_http".to_string(), "true".to_string()),
    ]);
    let url = format!(
        "s3://{}/run-{}",
        var("LEADER0_S3_BUCKET"),
        std::process::id()
    );
    let env = std::env::vars().filter(|(k, _)| k.starts_with("AWS_"));
    let (store, prefix) = leader0_object::open(&url, env, &options).unwrap();
    let put = async |path: &Path, body: &'static str, mode| {
        let opts = PutOptions { mode };
        store.put_opts(path, Bytes::from(body), opts).await
    };

    // create-only
    let a = prefix.clone().join("a");
    put(&a, "first", PutMode::Create).await.unwrap();
    let again = put(&a, "second", PutMode::Create).await;
    assert!(
        matches!(again, Err(Error::AlreadyExists { .. })),
        "{again:?}"
    );

    // over a given ETag
    let got = store.get(&a).await.unwrap();
    let of = UpdateVersion {
        e_tag: got.meta.e_tag.clone(),
        version: None,
    };
    assert_eq!(got.meta.size, 5);
    assert_eq!(got.bytes().await.unwrap(), "first");
    put(&a, "third!", PutMode::Update(of.clone()))
        .await
        .unwrap();
    let stale = put(&a, "fourth", PutMode::Update(of.clone())).await;
    assert!(
        matches!(stale, Err(Error::Precondition { .. })),
        "{stale:?}"
    );
    let gone = prefix.clone().join("never");
    let missing = put(&gone, "x", PutMode::Update(of)).await;
    assert!(
        matches!(missing, Err(Error::Precondition { .. })),
        "{missing:?}"
    );

    // ranges, cut at the end alone
    assert_eq!(store.get_range(&a, 1..4).await.unwrap(), "hir");
    assert_eq!(store.get_range(&a, 4..100).await.unwrap(), "d!");
    assert!(store.get_range(&a, 6..7).await.is_err());

    // names that must be encoded to be signed
    for odd in [
        "sp ace",
        "pl+us=eq&amp",
        "é<x>",
        "per%cent",
        "q?#*~",
        "colon:at@'(),;!$",
    ] {
        let p = prefix.clone().join("odd").join(odd);
        put(&p, "odd", PutMode::Create).await.unwrap();
        assert_eq!(
            store.get(&p).await.unwrap().bytes().await.unwrap(),
            "odd",
            "{p}"
        );
        let listed: Vec<_> = store.list(Some(&p)).try_collect().await.unwrap();
        assert!(listed.is_empty(), "{p}: a name is not under itself");
    }
    let odd = prefix.clone().join("odd");
    let listed: Vec<_> = store.list(Some(&odd)).try_collect().await.unwrap();
    assert_eq!(listed.len(), 6);

    // a list of more than a page
    let many = prefix.clone().join("many");
    let names: Vec<Path> = (0..1100)
        .map(|i| many.clone().join(format!("{i:05}")))
        .collect();
    futures::stream::iter(&names)
        .map(|p| store.put(p, Bytes::from_static(b"m")))
        .buffer_unordered(32)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let listed: Vec<_> = store.list(Some(&many)).try_collect().await.unwrap();
    assert_eq!(listed.len(), 1100);
    assert!(
        listed
            .iter()
            .zip(&names)
            .all(|(m, p)| m.location == *p && m.size == 1)
    );
    let after: Vec<_> = (store.list_with_offset(Some(&many), &names[1097]))
        .try_collect()
        .await
        .unwrap();
    assert_eq!(after.len(), 2);
    let top = store.list_with_delimiter(Some(&prefix)).await.unwrap();
    assert_eq!(top.common_prefixes, [many.clone(), odd]);
    assert_eq!(top.objects.len(), 1);

    // delete, and what is gone
    store.delete(&a).await.unwrap();
    let got = store.get(&a).await.map(|g| g.meta);
    assert!(matches!(got, Err(Error::NotFound { .. })), "{got:?}");
}
