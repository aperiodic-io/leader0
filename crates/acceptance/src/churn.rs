//! A reader's cursor across writer starts (features/cursor.feature): a producer that starts
//! again and again, as one that crash-loops does, and a reader of its stream throughout.

use super::*;
use leader0_wire::proto::MAX_CURSOR_LOGS;

/// The reader of a scenario's churning writer, what was sent and read, and the polls refused.
#[derive(Default)]
pub struct Churn {
    pub reader: Option<leader0_client::Consumer>,
    pub sent: Vec<String>,
    pub read: Vec<String>,
    pub refused: Vec<String>,
}

impl std::fmt::Debug for Churn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (sent, read) = (self.sent.len(), self.read.len());
        write!(
            f,
            "churn: {sent} sent, {read} read, {} refused",
            self.refused.len()
        )
    }
}

impl Churn {
    /// Polls until caught up; a refused poll is noted, and polled again.
    pub async fn drain(&mut self) {
        let c = self.reader.as_mut().unwrap();
        for _ in 0..100_000 {
            match c.poll(1 << 20).await {
                Ok(evs) if evs.is_empty() => return,
                Ok(evs) => (self.read).extend(evs.iter().map(|e| text(&e.payload))),
                Err(e) => self.refused.push(format!("{e:#}")),
            }
            if self.refused.len() > 10 {
                return;
            }
        }
    }
}

pub fn text(b: &[u8]) -> String {
    String::from_utf8(b.to_vec()).unwrap()
}

/// Sends one event as a new start of `writer`: a producer of its own, a new writer log.
pub async fn start_once(w: &Mesh, stream: &str, writer: &str, id: &str) {
    let mut p = sdk(w).producer(stream, writer);
    p.send(0, b"", id.as_bytes());
    p.sync().await.unwrap();
}

impl Churn {
    /// `start_once`, the reader reading along every second while it waits: a send held up
    /// for longer than the stream keeps its events (a loaded runner after a node's restart:
    /// 21 events sent before one such wait went with retention, unread) is no reader stalled.
    pub async fn start_reading(&mut self, w: &Mesh, stream: &str, writer: &str) {
        let id = format!("start-{}", self.sent.len());
        {
            let send = start_once(w, stream, writer, &id);
            tokio::pin!(send);
            loop {
                tokio::select! {
                    () = &mut send => break,
                    () = tokio::time::sleep(Duration::from_secs(1)) => self.drain().await,
                }
            }
        }
        self.sent.push(id);
    }
}

#[when(
    regex = r#"^writer "([\w-]+)" of stream "([\w/-]+)" starts (\d+) times, an event each start, while a reader of group "(\w+)" reads along$"#
)]
pub async fn churn(w: &mut Mesh, writer: String, stream: String, n: usize, group: String) {
    let mut ch = std::mem::take(&mut w.churn);
    if ch.reader.is_none() {
        let c = sdk(w);
        let c = c.consumer(&stream, &group, leader0_client::Start::Beginning);
        ch.reader = Some(c.await.unwrap());
    }
    for _ in 0..n {
        ch.start_reading(w, &stream, &writer).await;
        if ch.sent.len().is_multiple_of(64) {
            ch.drain().await;
        }
    }
    ch.drain().await;
    w.churn = ch;
}

#[when(
    regex = r#"^(\d+) writers "([\w-]+)-N" of stream "([\w/-]+)" send an event each, a new name each, while a reader of group "(\w+)" reads along$"#
)]
pub async fn churn_writers(w: &mut Mesh, n: usize, prefix: String, stream: String, group: String) {
    let mut ch = std::mem::take(&mut w.churn);
    if ch.reader.is_none() {
        let c = sdk(w);
        let c = c.consumer(&stream, &group, leader0_client::Start::Beginning);
        ch.reader = Some(c.await.unwrap());
    }
    for _ in 0..n {
        let writer = format!("{prefix}-{}", ch.sent.len());
        // (200 a second at most: a position names every writer retention has not taken, about
        // the last 11 s of them, and past `MAX_CURSOR_LOGS` the reader holds while retention
        // takes what it has not read)
        let paced = tokio::time::sleep(Duration::from_millis(5));
        ch.start_reading(w, &stream, &writer).await;
        paced.await;
        if ch.sent.len().is_multiple_of(64) {
            ch.drain().await;
        }
    }
    ch.drain().await;
    w.churn = ch;
}

/// The writers of `prefix` in `from..=to` the reader's position still names.
pub fn named(ch: &Churn, prefix: &str, from: usize, to: usize) -> usize {
    let c = ch.reader.as_ref().unwrap().cursor();
    let n = |w: &str| {
        w.strip_prefix(prefix)?
            .strip_prefix('-')?
            .parse::<usize>()
            .ok()
    };
    (c.keys().filter_map(|l| n(&l.writer)))
        .filter(|n| (from..=to).contains(n))
        .count()
}

#[when(
    regex = r#"^writers "([\w-]+)-N" of stream "([\w/-]+)" go on sending, a new name each, until the reader's position names none of them for N from (\d+) to (\d+)$"#
)]
pub async fn churn_until_unnamed(
    w: &mut Mesh,
    prefix: String,
    stream: String,
    from: usize,
    to: usize,
) {
    // (a fold comes as the position grows; retention takes those writers' logs in its time)
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut ch = std::mem::take(&mut w.churn);
    while named(&ch, &prefix, from, to) > 0 {
        let left = named(&ch, &prefix, from, to);
        assert!(Instant::now() < deadline, "{left} of them still named");
        let writer = format!("{prefix}-{}", ch.sent.len());
        ch.start_reading(w, &stream, &writer).await;
        ch.drain().await;
        // (100 a second at most: more than 4,096 within the stream's retention, as a fast disk
        // takes them, is a position past what a node reads from, however it folds)
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    w.churn = ch;
}

#[then(regex = r"^no poll of the reader was refused, and it read each start's event once$")]
pub async fn churn_read(w: &mut Mesh) {
    let ch = &mut w.churn;
    assert_eq!(ch.refused, Vec::<String>::new());
    let (mut read, mut sent) = (ch.read.clone(), ch.sent.clone());
    read.sort();
    sent.sort();
    assert_eq!(read, sent);
}

#[when(regex = r"^the reader commits$")]
pub async fn churn_commit(w: &mut Mesh) {
    // (on a fast disk more writers send within the stream's retention than a position names: a
    // node refuses the commit till a poll folds those retention took since, as a reader that goes
    // on polling does)
    let read = w.churn.read.len();
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(e) = w.churn.reader.as_ref().unwrap().commit().await {
        assert!(Instant::now() < deadline, "{e:#}");
        tokio::time::sleep(Duration::from_millis(100)).await;
        w.churn.drain().await;
    }
    // (nothing was sent meanwhile: a fold that forgot a live log would bring its events again)
    assert_eq!(w.churn.read.len(), read, "read again as it folded");
}

#[then(
    regex = r#"^an event writer "([\w-]+)" of stream "([\w/-]+)" sends as a new start is read by the reader, and by a reader of group "(\w+)" resumed from its commit$"#
)]
pub async fn churn_after(w: &mut Mesh, writer: String, stream: String, group: String) {
    start_once(w, &stream, &writer, "after").await;
    w.churn.read.clear();
    w.churn.drain().await;
    assert_eq!(w.churn.read, ["after"]);
    assert_eq!(w.churn.refused, Vec::<String>::new());
    let or = Box::new(leader0_client::Start::End);
    let start = leader0_client::Start::Committed { or };
    let mut resumed = Churn {
        reader: Some(sdk(w).consumer(&stream, &group, start).await.unwrap()),
        ..Default::default()
    };
    resumed.drain().await;
    assert_eq!(resumed.read, ["after"]);
    assert_eq!(resumed.refused, Vec::<String>::new());
}

#[then(
    regex = r#"^a reader of stream "([\w/-]+)" from where it ended before the fold, past what a node takes, reads nothing while node (\d+) is killed, and reads an event writer "([\w-]+)" sent meanwhile once the node is started$"#
)]
pub async fn churn_kept(w: &mut Mesh, stream: String, i: usize, writer: String) {
    // (every log at its end, as a reader that kept its position before this release does)
    let kept = sdk(w).end(&stream).await.unwrap();
    assert!(kept.len() > MAX_CURSOR_LOGS, "{} logs", kept.len());
    w.kill(i);
    start_once(w, &stream, &writer, "meanwhile").await;
    let mut c = sdk(w).consumer_at(&stream, kept);
    // a fold asks every node of the stream: none while one is down, and a cursor over the
    // cap is not sent, as every node would refuse it: the poll gets nothing (the CursorBound model,
    // Hold)
    let held = c.poll(1 << 20).await;
    assert!(
        held.as_ref().is_ok_and(|evs| evs.is_empty()),
        "read past the cap with a node down: {held:?}"
    );
    assert!(
        c.cursor().len() > MAX_CURSOR_LOGS,
        "{} logs",
        c.cursor().len()
    );
    w.start(i);
    w.wait_ready(i).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut read = vec![];
    while read.is_empty() {
        assert!(Instant::now() < deadline, "not read once the node is back");
        tokio::time::sleep(Duration::from_millis(200)).await;
        if let Ok(evs) = c.poll(1 << 20).await {
            read.extend(evs.iter().map(|e| text(&e.payload)));
        }
    }
    assert_eq!(read, ["meanwhile"]);
    assert!(c.cursor().len() < 8, "{} logs", c.cursor().len());
}

/// An event of `writer`'s `epoch` at `seq`, durable on `copies` nodes.
async fn one_event(w: &Mesh, stream: &str, writer: &str, epoch: u64, seq: u64, copies: u8) {
    let mut p = Writer::new(w.client(), stream, writer, epoch, 0, copies);
    p.next_seq = seq;
    let id = format!("{writer}-{epoch}-{seq}");
    p.append(&[(0, id.as_bytes())]).await.unwrap();
}

#[when(
    regex = r#"^group "(\w+)" of tenant "(\w+)" reads and commits an event each of writer "([\w-]+)" and (\d+) others of stream "([\w/-]+)"$"#
)]
pub async fn long_position(
    w: &mut Mesh,
    group: String,
    tenant: String,
    writer: String,
    others: usize,
    stream: String,
) {
    // (as many logs as a reader folds at, before its first poll once it is resumed)
    assert!(others >= MAX_CURSOR_LOGS / 4);
    one_event(w, &stream, &writer, 1, 0, w.n as u8).await;
    for i in 0..others {
        one_event(w, &stream, &format!("other-{i}"), 1, 0, w.n as u8).await;
    }
    let client = sdk_of(w, &tenant);
    let c = client.consumer(&stream, &group, leader0_client::Start::Beginning);
    let mut ch = Churn {
        reader: Some(c.await.unwrap()),
        ..Default::default()
    };
    ch.drain().await;
    assert_eq!((ch.read.len(), ch.refused), (others + 1, vec![]));
    let c = ch.reader.unwrap();
    assert_eq!(c.cursor().len(), others + 1);
    c.commit().await.unwrap();
}

#[when(
    regex = r#"^writer "([\w-]+)" of stream "([\w/-]+)" sends a second event, which (\d+) nodes take$"#
)]
pub async fn second_event(w: &mut Mesh, writer: String, stream: String, copies: u8) {
    one_event(w, &stream, &writer, 1, 1, copies).await;
}

#[when(
    regex = r#"^writer "([\w-]+)" of stream "([\w/-]+)" starts again and sends an event, which (\d+) nodes take$"#
)]
pub async fn starts_again(w: &mut Mesh, writer: String, stream: String, copies: u8) {
    one_event(w, &stream, &writer, 2, 0, copies).await;
}

#[then(
    regex = r#"^group "(\w+)" of tenant "(\w+)", resumed, reads writer "([\w-]+)"'s second event of stream "([\w/-]+)" and the one after its start$"#
)]
pub async fn resumed_reads_both(
    w: &mut Mesh,
    group: String,
    tenant: String,
    writer: String,
    stream: String,
) {
    let client = sdk_of(w, &tenant);
    let start = leader0_client::Start::Committed {
        or: Box::new(leader0_client::Start::Beginning),
    };
    let c = client.consumer(&stream, &group, start);
    let mut ch = Churn {
        reader: Some(c.await.unwrap()),
        ..Default::default()
    };
    ch.drain().await;
    ch.read.sort();
    let want = [format!("{writer}-1-1"), format!("{writer}-2-0")];
    assert_eq!((ch.read, ch.refused), (want.to_vec(), vec![]));
}
