//! `packs-s3-server <root dir> <port> <access key> <secret key>`: a bucket is a directory of
//! the root. Lab code (see Cargo.toml).
//!
//! A scenario's faults, each once, by a file in the root: `tear-next-pack-put`, the next PUT
//! of a pack (the old engine's, or a cell's run's object but its state) is stored cut to half
//! its bytes and answered as written (a torn PUT); `lose-next-pack-put`, it is stored whole and
//! answered 500 (its answer lost); `cut-next-pack-put`, it is stored whole and the connection
//! closed with no answer (the answer cut).
use hyper::service::Service;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use std::path::PathBuf;
use std::sync::Arc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    anyhow::ensure!(
        a.len() == 5,
        "usage: packs-s3-server <root dir> <port> <access key> <secret key>"
    );
    let root = PathBuf::from(&a[1]);
    let fs = s3s_fs::FileSystem::new(&a[1]).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let mut b = s3s::service::S3ServiceBuilder::new(fs);
    b.set_auth(s3s::auth::SimpleAuth::from_single(
        a[3].as_str(),
        a[4].as_str(),
    ));
    let service = b.build();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", a[2].parse()?)).await?;
    let http = Builder::new(TokioExecutor::new());
    // (s3s-fs looks whether an object is there and only then writes it: two create-only PUTs
    // of one name would both be answered as written, which S3 never does)
    let one = Arc::new(tokio::sync::Mutex::new(()));
    loop {
        let (socket, _) = listener.accept().await?;
        socket.set_nodelay(true)?;
        let (service, root, one) = (service.clone(), root.clone(), one.clone());
        let faulty =
            hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let (service, root, one) = (service.clone(), root.clone(), one.clone());
                // (a task of its own: a client that goes away leaves no write running unlocked)
                let answer = tokio::spawn(async move {
                    let headers = req.headers();
                    let conditional =
                        headers.contains_key("if-none-match") || headers.contains_key("if-match");
                    let _one = match conditional {
                        true => Some(one.lock().await),
                        false => None,
                    };
                    // (the old engine's packs are under `pack/`; a cell's are its runs' objects,
                    // `run.../<first>-<last>-<node>-<run>.<scope>.<n>`, all but its `.state`)
                    let path = req.uri().path();
                    let run = |p: &str| p == "run" || p.starts_with("run_");
                    let cell = path.split('/').any(run) && !path.ends_with(".state");
                    let pack =
                        req.method() == hyper::Method::PUT && (path.contains("/pack/") || cell);
                    let fault = ["tear-next-pack-put", "lose-next-pack-put", "cut-next-pack-put"]
                        .into_iter()
                        .find(|f| pack && std::fs::remove_file(root.join(f)).is_ok());
                    let file = root.join(req.uri().path().trim_start_matches('/'));
                    let resp = Service::call(&service, req)
                        .await
                        .map_err(|e| std::io::Error::other(format!("{e:?}")))?;
                    match fault {
                        Some("tear-next-pack-put") if resp.status().is_success() => {
                            let f = std::fs::OpenOptions::new().write(true).open(&file)?;
                            f.set_len(f.metadata()?.len() / 2)?;
                        }
                        // (an error of the service: hyper closes the connection, answering nothing)
                        Some("cut-next-pack-put") => {
                            return Err(std::io::Error::other("the answer cut"));
                        }
                        Some(_) => {
                            let lost = hyper::Response::builder().status(500);
                            return Ok(lost.body(s3s::Body::empty()).unwrap());
                        }
                        None => {}
                    }
                    Ok::<_, std::io::Error>(resp)
                });
                async move { answer.await.map_err(std::io::Error::other)? }
            });
        let conn = http
            .serve_connection(TokioIo::new(socket), faulty)
            .into_owned();
        tokio::spawn(async move {
            let _ = conn.await;
        });
    }
}
