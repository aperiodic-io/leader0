//! `leader0-gateway-community dev` (features/dev.feature): the developer's one command, run as they run
//! it, in a directory of its own, and reached with `curl` and what it printed.

use super::*;
use clients::{blocks, ran};

/// The developer's run: a directory for it (it runs in `run`, its output beside), the port its door was given, and what the
/// last start printed (the URL and the key) or, if it refused, said.
#[derive(Debug, Default)]
pub struct Dev {
    cwd: Option<tempfile::TempDir>,
    args: Vec<String>,
    url: String,
    key: String,
    before: String,
    banner: String,
    refused: Option<String>,
    /// The node the running `dev` started.
    node: u32,
}

/// The processes whose parent is `pid`.
fn children(pid: u32) -> Vec<u32> {
    let parent = |stat: String| -> Option<u32> {
        stat.rsplit_once(')')?
            .1
            .split_whitespace()
            .nth(1)?
            .parse()
            .ok()
    };
    let all = std::fs::read_dir("/proc").unwrap().filter_map(|e| {
        let child: u32 = e.ok()?.file_name().to_str()?.parse().ok()?;
        let stat = std::fs::read_to_string(format!("/proc/{child}/stat")).ok()?;
        (parent(stat) == Some(pid)).then_some(child)
    });
    all.collect()
}

/// Whether `pid` runs: not gone, and not a zombie waiting to be reaped.
fn running(pid: u32) -> bool {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    (stat.rsplit_once(')')).is_some_and(|(_, s)| !s.trim_start().starts_with('Z'))
}

async fn gone(pid: u32) {
    assert_ne!(pid, 0, "dev started no node");
    let deadline = Instant::now() + Duration::from_secs(10);
    while running(pid) {
        assert!(Instant::now() < deadline, "node {pid} still runs");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Starts `leader0-gateway-community dev` in the run's directory, and waits until it printed its
/// key or ended.
async fn start_dev(w: &mut Mesh) {
    let root = w.ext.get::<Dev>().cwd.as_ref().unwrap().path();
    let (cwd, out, err) = (root.join("run"), root.join("out"), root.join("err"));
    use std::os::unix::process::CommandExt;
    let child = Command::new(gateway_bin())
        // (its own group, as in a terminal, where Ctrl-C reaches the whole foreground group)
        .process_group(0)
        .arg("dev")
        .args(&w.ext.get::<Dev>().args)
        .current_dir(&cwd)
        .env("RUST_LOG", "warn,leader0_node=info")
        .env("RUST_BACKTRACE", "0")
        .stdout(std::fs::File::create(&out).unwrap())
        .stderr(std::fs::File::create(&err).unwrap())
        .spawn()
        .expect("spawn leader0-gateway-community dev");
    let dev = child.id();
    *w.gateway.lock().unwrap() = Some(child);
    let deadline = Instant::now() + Duration::from_secs(30);
    let printed = || std::fs::read_to_string(&out).unwrap();
    w.ext.get::<Dev>().refused = None;
    loop {
        let text = printed();
        let line =
            |var: &str| (text.lines()).find_map(|l| l.strip_prefix(&format!("export {var}=")));
        if let (Some(url), Some(key)) = (line("LEADER0_URL"), line("LEADER0_KEY")) {
            (w.ext.get::<Dev>().url, w.ext.get::<Dev>().key) = (url.into(), key.into());
            w.ext.get::<Dev>().banner = text.clone();
            w.ext.get::<Dev>().node = children(dev).first().copied().unwrap_or(0);
            return;
        }
        let ended = (w.gateway.lock().unwrap().as_mut()).map(|c| c.try_wait().unwrap());
        if ended.flatten().is_some() {
            w.ext.get::<Dev>().refused = Some(std::fs::read_to_string(&err).unwrap());
            return;
        }
        assert!(
            Instant::now() < deadline,
            "leader0-gateway-community dev printed {text}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[when(
    regex = r#"^the developer runs "leader0-gateway-community dev( --listen| --node-bin \S+)?"(?: on address ([\d.]+))? in an empty directory$"#
)]
async fn runs(w: &mut Mesh, more: String, ip: String) {
    let port = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
    let ip = if ip.is_empty() {
        "127.0.0.1".into()
    } else {
        ip
    };
    w.ext.get::<Dev>().args = vec!["--http".into(), format!("{ip}:{port}")];
    let more = more.split_whitespace().map(String::from);
    w.ext.get::<Dev>().args.extend(more);
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("run")).unwrap();
    w.ext.get::<Dev>().cwd = Some(root);
    start_dev(w).await;
}

#[when(
    regex = r#"^the developer's "leader0-gateway-community dev" is killed and run again in the same directory$"#
)]
async fn killed_and_run_again(w: &mut Mesh) {
    if let Some(mut c) = w.gateway.lock().unwrap().take() {
        c.kill().unwrap();
        c.wait().unwrap();
    }
    w.ext.get::<Dev>().before = std::mem::take(&mut w.ext.get::<Dev>().key);
    let old = w.ext.get::<Dev>().node;
    start_dev(w).await;
    w.ext.get::<Killed>().0 = old;
}

/// The node of the run that was killed.
#[derive(Debug, Default)]
struct Killed(u32);

#[then("the node the killed run started is gone")]
async fn killed_node_gone(w: &mut Mesh) {
    let pid = w.ext.get::<Killed>().0;
    gone(pid).await;
}

#[when("the developer presses Ctrl-C")]
async fn interrupts(w: &mut Mesh) {
    let pid = w.gateway.lock().unwrap().as_ref().unwrap().id();
    let sent = Command::new("kill")
        .args(["-INT", "--", &format!("-{pid}")])
        .status();
    assert!(sent.unwrap().success());
}

#[when("the developer's node is killed")]
async fn node_killed(w: &mut Mesh) {
    let pid = w.ext.get::<Dev>().node;
    assert_ne!(pid, 0, "dev started no node");
    let sent = Command::new("kill").args(["-9", &pid.to_string()]).status();
    assert!(sent.unwrap().success());
}

async fn ended(w: &mut Mesh) -> i32 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = (w.gateway.lock().unwrap().as_mut()).and_then(|c| c.try_wait().unwrap());
        if let Some(status) = status {
            return status.code().expect("it exited, not killed");
        }
        assert!(Instant::now() < deadline, "dev still runs");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[then(regex = r"^dev ends with status (\d+), and its node is gone$")]
async fn ends_with_node(w: &mut Mesh, status: i32) {
    assert_eq!(ended(w).await, status);
    let node = w.ext.get::<Dev>().node;
    gone(node).await;
}

#[then(regex = r#"^the node's log says "(.+)"$"#)]
async fn node_logged(w: &mut Mesh, said: String) {
    let cwd = w.ext.get::<Dev>().cwd.as_ref().unwrap().path().join("run");
    let log = std::fs::read_to_string(cwd.join(".leader0/node.log")).unwrap();
    assert!(log.contains(&said), "{log}");
}

#[then(regex = r#"^dev ends with status (\d+), saying "(.+)"$"#)]
async fn ends_saying(w: &mut Mesh, status: i32, said: String) {
    assert_eq!(ended(w).await, status);
    let err = w.ext.get::<Dev>().cwd.as_ref().unwrap().path().join("err");
    let err = std::fs::read_to_string(err).unwrap();
    assert!(err.contains(&said), "{err}");
}

#[when(r#"the developer runs "leader0-gateway-community dev" again in the same directory"#)]
async fn runs_again(w: &mut Mesh) {
    start_dev(w).await;
}

#[then(
    regex = r#"^it prints the door's URL on a loopback address, a key for the streams under "([\w/]+)" and the viewer's link$"#
)]
async fn prints(w: &mut Mesh, prefix: String) {
    let d = &w.ext.get::<Dev>();
    assert_eq!(d.refused, None);
    assert_eq!(
        format!("--http {}", d.url.strip_prefix("http://").unwrap()),
        d.args.join(" ")
    );
    assert!(d.key.starts_with("dev_"), "{}", d.banner);
    assert!(
        d.banner.contains(&format!("streams under {prefix}")),
        "{}",
        d.banner
    );
    assert!(d.banner.contains(&format!("{}/ui", d.url)), "{}", d.banner);
}

#[then("it prints the same key as before")]
async fn same_key(w: &mut Mesh) {
    let dev = w.ext.get::<Dev>();
    assert_eq!(dev.refused, None);
    assert_eq!(dev.key, dev.before);
}

#[then(regex = r#"^it refuses to start, saying "(.+)", having written nothing$"#)]
async fn refuses(w: &mut Mesh, said: String) {
    let why = w.ext.get::<Dev>().refused.clone().expect("it ended");
    assert!(why.contains(&said), "{why}");
    let cwd = w.ext.get::<Dev>().cwd.as_ref().unwrap().path().join("run");
    assert_eq!(std::fs::read_dir(cwd).unwrap().count(), 0);
}

#[then("nothing listens on the port")]
async fn nothing_listens(w: &mut Mesh) {
    let port = w.ext.get::<Dev>().args[1].rsplit(':').next().unwrap();
    assert!(std::net::TcpStream::connect(format!("127.0.0.1:{port}")).is_err());
}

/// `curl` with the printed URL and key in the environment, as the quickstart's blocks run.
fn sh(w: &Mesh, script: &str) -> Command {
    let dev = w.ext.peek::<Dev>().expect("a run");
    let mut c = Command::new("sh");
    c.args(["-e", "-c", script])
        .env("LEADER0_URL", &dev.url)
        .env("LEADER0_KEY", &dev.key);
    c
}

/// docs/QUICKSTART.md is the test: every `sh`, `js` and `python` block of it that talks to the
/// door is run as it is printed, in the page's order, with what the run printed in the
/// environment and the SDKs where the page says (`node_modules`, `PYTHONPATH`). Each succeeds and
/// prints what the page says of it. One that follows a stream must still be running once it has
/// printed the session, and is then ended.
#[then("every block of the quickstart runs as it is printed, against what it printed")]
async fn quickstart(w: &mut Mesh) {
    let page = std::fs::read_to_string(format!("{}/docs/QUICKSTART.md", clients::REPO)).unwrap();
    let dir = w.ext.get::<Dev>().cwd.as_ref().unwrap().path().join("sdk");
    std::fs::create_dir_all(&dir).unwrap();
    clients::npm_link(&dir);
    let path = std::env::var("PATH").unwrap_or_default();
    let path = format!("{}:{path}", clients::bin_dir().display());
    let mut kinds = vec![];
    for (kind, text) in blocks(&page) {
        // (what starts a gateway is not a block of its client's)
        if !["sh", "js", "python"].contains(&&*kind) || text.starts_with("cargo ") {
            continue;
        }
        let mut dir = dir.clone();
        let script = match &*kind {
            "sh" => text.clone(),
            _ => {
                let file = format!("quickstart.{}", if kind == "js" { "mjs" } else { "py" });
                // (LangGraph's is run where its packages are)
                if kind == "js" && text.contains("Leader0Saver(") {
                    dir = clients::npm_ci("langgraph").into();
                }
                std::fs::write(dir.join(&file), &text).unwrap();
                let program = if kind == "js" { "node" } else { "python3" };
                format!("exec {program} {file}")
            }
        };
        let mut c = sh(w, &script);
        c.current_dir(&dir).env("PATH", &path).env(
            "PYTHONPATH",
            format!("{}/clients/python/src", clients::REPO),
        );
        // what it prints, by what it does
        let says: &[&str] = match &text {
            t if t.contains(".journal(") => &["recorded", "replayed", "Lisbon"],
            t if t.contains("Leader0Session(") => &[
                "popped {'role': 'assistant', 'content': 'hi'}",
                "history [{'role': 'user', 'content': 'hello'}]",
            ],
            t if kind == "js" && t.contains("Leader0SessionStore(") => {
                &["the latest is this one: true", "[ 'hello', 'hi' ]"]
            }
            t if t.contains("Leader0SessionStore(") => {
                &["the latest is this one: True", "['hello', 'hi']"]
            }
            t if kind == "js" && t.contains("Leader0Saver(") => {
                &["waits for: deploy", "[ 'deploy', 'approved: yes' ]"]
            }
            t if t.contains("Leader0Saver(") => {
                &["waits for: deploy", "['deploy', 'approved: yes']"]
            }
            t if t.contains("leader0 fork") => &["\"next_seq\":2"],
            t if kind == "js" && t.contains(".fork(") => &["forked, next 4"],
            t if t.contains(".fork(") => &["forked, next 3"],
            t if t.contains(".claim(") => &["claimed at", "first event 0 next 2"],
            t if t.contains("-X POST") => &["\"seq\":0"],
            t if t.contains("leader0 append") => &["hello from curl", "hello from the CLI"],
            t if kind == "js" && t.contains(".append(") => &["tail", "hello from TypeScript"],
            t if kind == "python" && t.contains(".append(") => &["tail", "hello from Python"],
            _ => &["hello from curl"],
        };
        let follows = kind == "sh" && (text.contains("/tail\"") || text.contains("leader0 tail"));
        let (ok, out, err) = match follows {
            false => ran(c),
            true => followed(c, &dir.join("tail.out"), says).await,
        };
        assert!(ok, "the quickstart's block\n{text}\nfailed: {err}\n{out}");
        assert!(
            says.iter().all(|s| out.contains(s)),
            "{text}\nprinted {out}"
        );
        assert!(!out.contains("never asked"), "{text}\nprinted {out}");
        kinds.push(kind);
    }
    let of = |k: &str| kinds.iter().filter(|kind| *kind == k).count();
    let ran = [of("sh"), of("js"), of("python")];
    assert_eq!(ran, [6, 6, 7], "the page's blocks: {kinds:?}");
}

/// The page is the test: its `sh` blocks run in one shell, in order, with what the run printed
/// in the environment, and print what the page's `text` blocks say, in order.
#[then(
    regex = r"^the sh blocks of docs/([\w-]+\.md) run as they are printed, and print what the page says$"
)]
async fn page_runs(w: &mut Mesh, page: String) {
    let page = std::fs::read_to_string(format!("{}/docs/{page}", clients::REPO)).unwrap();
    let of = |want: &str| -> Vec<String> {
        let all = blocks(&page).into_iter().filter(|(kind, _)| kind == want);
        all.map(|(_, text)| text.trim().to_string()).collect()
    };
    let (sh_blocks, says) = (of("sh"), of("text"));
    assert!(!sh_blocks.is_empty() && sh_blocks.len() == says.len());
    let (ok, out, err) = ran(sh(w, &sh_blocks.join("\n")));
    assert!(ok, "{err}\n{out}");
    assert_eq!(out.trim(), says.join("\n"));
}

/// Runs `c`, which follows a stream, until it printed all of `says` (and is running still) or
/// 20 s passed, then ends it and what it started: as `ran`.
async fn followed(mut c: Command, out: &std::path::Path, says: &[&str]) -> (bool, String, String) {
    use std::os::unix::process::CommandExt;
    c.stdout(std::fs::File::create(out).unwrap())
        .process_group(0);
    let mut child = c.spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let printed = || std::fs::read_to_string(out).unwrap();
    while !says.iter().all(|s| printed().contains(s)) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let open = child.try_wait().unwrap().is_none();
    let group = format!("-{}", child.id());
    let _ = Command::new("kill").args(["-9", "--", &group]).status();
    let _ = child.wait();
    (open, printed(), "it ended by itself".into())
}

#[when(
    regex = r#"^a client with no SDK appends (\d+) events to stream "([\w/-]+)" with the printed key$"#
)]
#[then(
    regex = r#"^a client with no SDK appends (\d+) events to stream "([\w/-]+)" with the printed key$"#
)]
async fn appends(w: &mut Mesh, n: usize, stream: String) {
    assert_eq!(w.ext.get::<Dev>().refused, None);
    for i in 0..n {
        let script = format!(
            r#"curl -sSf -X POST "$LEADER0_URL/v1/streams/{stream}/events" -H "Authorization: Bearer $LEADER0_KEY" --data-binary 'event {i}'"#
        );
        let (ok, out, err) = ran(sh(w, &script));
        assert!(ok, "{out}{err}");
    }
}

#[then(
    regex = r#"^a client with no SDK reads the (\d+) events from stream "([\w/-]+)" with the printed key$"#
)]
async fn reads(w: &mut Mesh, n: usize, stream: String) {
    let script = format!(
        r#"curl -sSf "$LEADER0_URL/v1/streams/{stream}/events" -H "Authorization: Bearer $LEADER0_KEY""#
    );
    let (ok, out, err) = ran(sh(w, &script));
    assert!(ok, "{out}{err}");
    let page: serde_json::Value = serde_json::from_str(&out).unwrap();
    let got: Vec<&str> = (page["events"].as_array().unwrap().iter())
        .map(|e| e["text"].as_str().unwrap())
        .collect();
    let want: Vec<String> = (0..n).map(|i| format!("event {i}")).collect();
    assert_eq!(got, want);
}

#[then(
    regex = r#"^the HTTP door answers (\d+) to a read of stream "([\w/-]+)" with the printed key$"#
)]
async fn answers(w: &mut Mesh, status: String, stream: String) {
    let script = format!(
        r#"curl -sS -o /dev/null -w '%{{http_code}}' "$LEADER0_URL/v1/streams/{stream}/events" -H "Authorization: Bearer $LEADER0_KEY""#
    );
    let (ok, out, err) = ran(sh(w, &script));
    assert!(ok, "{err}");
    assert_eq!(out, status);
}
