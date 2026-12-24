//! The object store a Leader0 node keeps its packs, archive and exports in, by the names the
//! node's code calls it (crates take this one as `object_store`). They are the `object_store`
//! library's until this crate has its own (docs/proposals/dependency-rewrites.md, brief 3).

#![forbid(unsafe_code)]

pub use object_store::*;

use path::Path;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The store at `url` and the prefix within it, with `options` over the `AWS_*` variables `env`.
/// A file store answers a PUT once the object and its directories are on disk, as a remote one
/// does.
pub fn open(
    url: &str,
    env: impl IntoIterator<Item = (String, String)>,
    options: &BTreeMap<String, String>,
) -> Result<(Arc<dyn ObjectStore>, Path)> {
    // (an https store's TLS is rustls on ring, as the node's own: results/packs.md)
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let parsed: reqwest::Url = url.parse().map_err(|e| Error::Generic {
        store: "object store",
        source: Box::new(e),
    })?;
    // the environment's credentials and region, as the SDKs read them
    let env = env.into_iter().map(|(k, v)| (k.to_ascii_lowercase(), v));
    let (store, prefix) = parse_url_opts(&parsed, env.chain(options.clone()))?;
    // (`parse_url_opts` makes a file store that syncs nothing)
    let store: Arc<dyn ObjectStore> = match parsed.scheme() {
        "file" => Arc::new(local::LocalFileSystem::new().with_fsync(true)),
        _ => store.into(),
    };
    Ok((store, prefix))
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        /// Why: the nodes' objects go under the prefix an operator wrote after the store, and a
        /// file store must sync what it answers for ("Ack means durable").
        #[test]
        fn a_store_keeps_what_is_put_under_the_url_s_prefix(
            parts in prop::collection::vec("[a-z0-9]{1,8}", 1..4),
            body in prop::collection::vec(any::<u8>(), 0..64),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let under = parts.join("/");
            let urls = [
                format!("memory:///{under}"),
                format!("file://{}/{under}", dir.path().display()),
            ];
            let run = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            for url in urls {
                let (store, prefix) = open(&url, [], &BTreeMap::new()).unwrap();
                prop_assert!(prefix.as_ref().ends_with(&under), "{prefix}");
                if url.starts_with("file:") {
                    let debug = format!("{store:?}");
                    prop_assert!(debug.contains("fsync: true"), "{}", debug);
                }
                let name = prefix.join("x");
                let got = run.block_on(async {
                    store.put(&name, body.clone().into()).await?;
                    store.get(&name).await?.bytes().await
                });
                prop_assert_eq!(&got.unwrap()[..], &body[..]);
            }
        }

        /// Why: an operator's option is the last word over an `AWS_*` variable of the node's
        /// environment, and a URL that names no store stops the node at its start.
        #[test]
        fn an_option_wins_over_the_environment_and_a_bad_url_is_refused(
            region in "[a-z]{2}-[a-z]{4,8}-[1-9]",
        ) {
            let env = [("AWS_ENDPOINT".to_string(), "not a url".to_string())];
            let options = BTreeMap::from([
                ("aws_endpoint".to_string(), "https://s3.example".to_string()),
                ("aws_region".to_string(), region),
            ]);
            let (store, prefix) = open("s3://bucket/a", env.clone(), &options).unwrap();
            prop_assert_eq!(prefix.as_ref(), "a");
            let debug = format!("{store:?}");
            prop_assert!(debug.contains("https://s3.example"), "{}", debug);
            prop_assert!(open("not a url", env, &options).is_err());
        }
    }
}
