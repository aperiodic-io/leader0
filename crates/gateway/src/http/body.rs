//! A request's body, and the room, rate and admission it takes.

use super::*;

impl Http {
    /// The body of `req`, of the `len` bytes it said (`content_length`), with room for it among
    /// the requests in flight (`admitted`), within `body_timeout`: room for the whole length,
    /// taken at once when the first part of the body comes, not when its head does. A client
    /// that says a length and sends nothing holds no room (crates/models `DoorRoom`, rule
    /// `FirstPart`: taken at the head, it held the whole room for its `body_timeout`, and a
    /// request behind it waited as long, `MC_door_room_room_for_length`), and a body that has
    /// begun never waits for room holding some (taken part by part, two bodies that fit one at a
    /// time each held part and waited for the rest, `MC_door_room_per_part`). Told to come back
    /// (503) if no room came in time, 408 if the body did not. `more`: room the request needs
    /// once its body is in (what a gzip body may inflate to), taken in the same admission: taken
    /// after, holding the body's, two such requests each waited for the other's
    /// (`MC_door_room_extra_after`).
    /// Limitation: a body waiting for room holds its first part uncounted (connections times one
    /// of hyper's reads at most); taken before the first read if that ever matters.
    /// Limitation: a sender that sends a part and stalls holds the whole length until
    /// `body_timeout`, as a head did before; the node's half of the room for bodies on their way
    /// (`Meter::unread`) if they ever starve the rest.
    pub async fn body(
        &self,
        req: Request<Incoming>,
        len: usize,
        more: usize,
    ) -> Result<(Bytes, Option<OwnedSemaphorePermit>), Refusal> {
        use http_body_util::BodyExt;
        let waiting_room = std::sync::atomic::AtomicBool::new(false);
        let read = async {
            let mut body = http_body_util::Limited::new(req.into_body(), len);
            let (mut got, mut room) = (bytes::BytesMut::new(), None);
            while let Some(frame) = body.frame().await {
                // (trailers: passed over)
                let part = frame?.into_data().unwrap_or_default();
                // room for the whole length at the first part, at once: a body that has begun
                // never waits for room holding some (`MC_door_room_per_part`), and one that
                // never begins holds none (`admit` takes the whole budget at most)
                if room.is_none() && !part.is_empty() {
                    waiting_room.store(true, Ordering::Relaxed);
                    room = self.admitted.admit(len.saturating_add(more)).await;
                    waiting_room.store(false, Ordering::Relaxed);
                }
                got.extend_from_slice(&part);
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((got.freeze(), room))
        };
        match tokio::time::timeout(self.body_timeout, read).await {
            Ok(Ok(b)) => Ok(b),
            // (a body of no length said, chunked, past the most it was let have)
            Ok(Err(e)) if e.is::<http_body_util::LengthLimitError>() => refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("a body past {len} bytes"),
            ),
            Ok(Err(_)) => refuse(
                StatusCode::BAD_REQUEST,
                "the body is not as long as it said",
            ),
            Err(_) if waiting_room.load(Ordering::Relaxed) => refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "no room for the request among those in flight: try again",
            ),
            Err(_) => refuse(StatusCode::REQUEST_TIMEOUT, "the body did not come"),
        }
    }

    /// The body of a request that says its length (`content_length`), `most` bytes at most
    /// (413, told as `what`'s: "an MCP request is at most …"), read as `body` reads it, and the
    /// room it holds: the caller keeps it until it has answered (given back with the
    /// body, any number of requests parsed at once). The room is for `factor` times the length
    /// (`JSON_FACTOR`: what a body parsed as JSON may come to), and none whose room would be
    /// past the whole budget is let in (413).
    pub async fn body_of(
        &self,
        req: Request<Incoming>,
        what: &str,
        most: usize,
        factor: usize,
    ) -> Result<(Bytes, Option<OwnedSemaphorePermit>), Refusal> {
        let len = content_length(&req)?;
        let most = most.min(self.most_held(factor));
        if len > most {
            let why = format!("{what} is at most {most} bytes");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        self.body(req, len, len * (factor.max(1) - 1)).await
    }

    /// Gives back all of `room` but `keep` bytes: a request holds the room of what its body
    /// parses to while it holds that (while it parses; a message or a task's arguments, until
    /// they are stored), and its body's own through the rest of it, so one that waits is not a
    /// tenant's hold on the door.
    pub fn shrink(room: &mut Option<OwnedSemaphorePermit>, keep: usize) {
        if let Some(p) = room {
            let surplus = p.num_permits().saturating_sub(keep);
            drop(p.split(surplus));
        }
    }

    /// Makes `room` `want` bytes (the whole budget at most, as any admission): what is over is
    /// given back, and what is short is taken if there is some now, else 503. It never waits:
    /// waiting while it holds the rest, two requests would each wait for the other
    /// (`MC_door_room_extra_after`).
    pub fn resize(
        &self,
        room: &mut Option<OwnedSemaphorePermit>,
        want: usize,
    ) -> Result<(), Refusal> {
        let want = want.min(self.admitted.limit());
        let held = room.as_ref().map_or(0, |r| r.num_permits());
        if want <= held {
            Self::shrink(room, want);
            return Ok(());
        }
        let Some(mut all) = self.admitted.try_admit(want - held) else {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "no room for the request among those in flight: try again",
            );
        };
        if let Some(had) = room.take() {
            all.merge(had);
        }
        *room = Some(all);
        Ok(())
    }

    /// The most bytes a body of `factor` times its length held may be: what its room is, at
    /// most the whole budget (`Config::inflight_bytes`).
    pub fn most_held(&self, factor: usize) -> usize {
        self.budget / factor.max(1)
    }

    /// Room for a request of `len` bytes among those in flight (`Config::inflight_bytes`),
    /// within `body_timeout`: one behind a door full of others is told to come back.
    pub async fn room(&self, len: usize) -> Result<Option<OwnedSemaphorePermit>, Refusal> {
        match tokio::time::timeout(self.body_timeout, self.admitted.admit(len)).await {
            Ok(room) => Ok(room),
            Err(_) => refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "no room for the request among those in flight: try again",
            ),
        }
    }

    /// Stores `body` as one event by the stream's writer, metered as `tenant`'s append: where.
    /// Once more, by a new writer (a new log, a new arena), if the cluster refused it: a node
    /// closes a writer log gone idle (`StreamConfig::extents`), and a stream deleted under its
    /// writer takes nothing of it. Never after an outcome that is not known: the event may be
    /// stored, and a new writer's copy of it would be a second event.
    pub(super) async fn put(
        &self,
        tenant: &Tenant,
        stream: &str,
        dedup: Option<&[u8]>,
        body: &[u8],
    ) -> Result<serde_json::Value, Refusal> {
        if raw_stream(stream) && looks_encoded(body) {
            let why = "an agent stream's event is raw: these bytes begin as an encoded event's";
            return refuse(StatusCode::BAD_REQUEST, why);
        }
        let at = self.put_unmetered(stream, dedup, body).await?;
        metered(tenant, body.len(), body.len());
        Ok(at)
    }

    /// `put`, metered to no tenant.
    pub(super) async fn put_unmetered(
        &self,
        stream: &str,
        dedup: Option<&[u8]>,
        body: &[u8],
    ) -> Result<serde_json::Value, Refusal> {
        let now_us = leader0_client::now_ms() * 1000;
        let mut stored = self.store(stream, now_us, dedup, body).await;
        if matches!(&stored, Err(e) if e.downcast_ref::<Refused>().is_some()) {
            stored = self.store(stream, now_us, dedup, body).await;
        }
        stored.or_else(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")))
    }

    /// Whether `tenant` may store `bytes` more to `stream`: within its quotas (a tenant at
    /// one stores no more, and reads and deletes as before), and its rate (it waits its turn,
    /// or is refused past the longest wait).
    pub async fn admit(&self, tenant: &Tenant, stream: &str, bytes: u64) -> Result<(), Refusal> {
        match tenant.held.admit(stream, bytes).await {
            Ok(()) => Ok(()),
            Err(admit::Refused::Quota(why)) => refuse(StatusCode::INSUFFICIENT_STORAGE, why),
            Err(admit::Refused::Rate) => refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "over the append rate: try again",
            ),
        }
    }

    /// `bytes` of `tenant`'s rate: it waits its turn, or is refused past the longest wait.
    pub(super) async fn rate(&self, tenant: &Tenant, bytes: u64) -> Result<(), Refusal> {
        match tenant.held.rate(bytes).await {
            Ok(()) => Ok(()),
            Err(_) => refuse(
                StatusCode::TOO_MANY_REQUESTS,
                "over the append rate: try again",
            ),
        }
    }
}

#[cfg(test)]
mod model_body {
    use super::*;
    use crate::testkit::ask_with;
    use std::time::Duration;

    /// A product whose `POST /hold` reads its body as `body_of` does for JSON, and answers
    /// after 600 ms.
    struct Hold;
    impl Adapter for Hold {
        fn take(
            &self,
            door: &Arc<Http>,
            req: Request<Incoming>,
        ) -> Result<Answer, Request<Incoming>> {
            let shrinks = req.uri().path() == "/shrink";
            if req.uri().path() != "/hold" && !shrinks {
                return Err(req);
            }
            let door = door.clone();
            Ok(Box::pin(async move {
                let (body, mut room) = door.body_of(req, "a body", 1 << 20, JSON_FACTOR).await?;
                if shrinks {
                    Http::shrink(&mut room, body.len());
                }
                tokio::time::sleep(Duration::from_millis(600)).await;
                Ok(crate::http::json(
                    StatusCode::OK,
                    serde_json::json!({ "len": body.len() }),
                ))
            }))
        }
    }

    /// Why: a body parsed as JSON is held as `JSON_FACTOR` times its length until it is
    /// answered. With room for 1 MiB: a body at the most that fits (`budget / factor`) is served and
    /// a byte more is 413; a body that holds nearly all the room holds it while it is
    /// answered, and another is told to come back (503), then served.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_json_body_holds_its_factor_times_its_length_until_it_is_answered() {
        let (door, at) = crate::testkit::door_to(
            "127.0.0.1:1".parse().unwrap(),
            |_| Ok(vec![Arc::new(Hold)]),
            |d| {
                (d.admitted, d.budget) = (Meter::new(1 << 20), 1 << 20);
                d.body_timeout = Duration::from_millis(200);
            },
        )
        .await;
        assert_eq!(door.most_held(JSON_FACTOR), 8192);
        assert_eq!(door.most_held(1), 1 << 20);
        let post = |len: usize| async move {
            ask_with(at, "POST", "/hold", "acme", "", &vec![b'x'; len])
                .await
                .0
        };
        assert_eq!(post(8192).await, 200);
        assert_eq!(post(8193).await, 413);
        let first = tokio::spawn(post(8000));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(door.admitted.held(), 8000 * JSON_FACTOR);
        assert_eq!(post(8000).await, 503);
        assert_eq!(first.await.unwrap(), 200);
        assert_eq!(door.admitted.held(), 0);
        assert_eq!(post(8000).await, 200);
        // (parsed and shrunk, it holds its body's own: another is served beside it)
        let own = |len: usize| async move {
            ask_with(at, "POST", "/shrink", "acme", "", &vec![b'x'; len])
                .await
                .0
        };
        let first = tokio::spawn(own(8000));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(door.admitted.held(), 8000);
        assert_eq!(own(8000).await, 200);
        assert_eq!(first.await.unwrap(), 200);
        assert_eq!(door.admitted.held(), 0);
    }
}
