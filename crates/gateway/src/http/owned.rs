//! Owned streams: claims, an owner's appends, control events and forks.

use super::*;

/// The bytes a node's fork copies in one append (`leader0_node::owner`'s): the room a fork
/// holds at the door while it runs.
const FORK_BATCH_BYTES: usize = 256 << 10;

/// What a node of a stream says of its copy of it (`ControlResp::Copy`): its owner's log, the
/// stream's delete floor, and the lists of the stream's nodes it goes by, masks of node ids.
pub(super) struct CopySaid {
    pub node: u32,
    /// The highest epoch it promised an owner (0: none).
    pub fence: u64,
    pub log: Vec<(u64, u64)>,
    pub floor: u64,
    pub lists: Vec<u32>,
}

/// Whether no writer's append to the stream whose copies `said` this can be taken again: a
/// majority of its `nodes` answered, and of each list they name (a stream that moves has two),
/// so one that a delete reached is among them; and one holds an owner's log no older than the
/// highest floor, or every node of the stream and its lists promised an owner since that
/// floor. The second is a claim with no event yet, which leaves no log on a cluster's nodes.
/// A promise on some of them is no such sign: a claim that failed leaves it, and the others
/// take writers' batches (OwnedWriter rules `owned_log`, `live_log` and `owner_refuses_write`,
/// OwnedCopies rule `joint`, as a claim reads its promises: `owned_above`, `enough`).
pub(super) fn owned_by(said: &[CopySaid], nodes: usize) -> bool {
    let id = |c: &CopySaid| 1u32.checked_shl(c.node).unwrap_or(0);
    let from = said.iter().fold(0, |m, c| m | id(c));
    let lists = || said.iter().flat_map(|c| &c.lists);
    let enough =
        said.len() * 2 > nodes && lists().all(|&l| (from & l).count_ones() * 2 > l.count_ones());
    let floor = said.iter().map(|c| c.floor).max().unwrap_or(0);
    let logged = |c: &CopySaid| !c.log.is_empty() && c.log.iter().all(|r| r.0 >= floor);
    // (as a node refuses a writer's batch: `plain_write_refused`)
    let promised = |c: &CopySaid| c.fence > 0 && c.fence >= floor;
    let every = said.len() >= nodes && lists().all(|&l| from & l == l);
    enough && (said.iter().any(logged) || every && said.iter().all(promised))
}

impl Http {
    /// Takes `stream` over at a new epoch, as its owner on the client's behalf, and holds the
    /// owner for the client's appends (`owned_append`), within the tenant's scope, quotas and
    /// rate (`CLAIM_BYTES` of it) and its share of the door's owners (`Owners`): the epoch and
    /// the next sequence number.
    pub async fn claim_as(
        &self,
        tenant: &Tenant,
        stream: &str,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        // (an agent stream has many writers, and an owner's events skip `put`'s look: none owns it)
        if raw_stream(stream) {
            return refuse(
                StatusCode::BAD_REQUEST,
                "an agent stream (under agents/) is owned by no one",
            );
        }
        self.admit(tenant, stream, CLAIM_BYTES).await?;
        let owner = self
            .client
            .own(stream)
            .await
            .map_err(|e| owner_refusal(&e))?;
        // the stream's checkpoint and its last word, if a handoff: a claim resumes from
        // them; one that does not read is not known (503), and the claim is not held
        let ckpt = (owner.read_checkpoint().await).map_err(|e| owner_refusal(&e))?;
        let handoff = (owner.last_handoff().await).map_err(|e| owner_refusal(&e))?;
        let mut claim = self.hold_claim(tenant, stream, owner)?;
        claim["checkpoint"] = match ckpt {
            Some((seq, state)) => serde_json::json!({ "seq": seq, "state": state }),
            None => serde_json::Value::Null,
        };
        claim["last_handoff"] = match handoff {
            Some((seq, from, to, note)) => {
                serde_json::json!({ "seq": seq, "from": from, "to": to, "note": note })
            }
            None => serde_json::Value::Null,
        };
        Ok(claim)
    }

    /// `POST /v1/streams/<s>/checkpoint` (`checkpoint`; the body: the owner's state, JSON) or
    /// `/handoff` (the body: `{"to", "note"}`): an owner's control event, appended as an
    /// owner's event is, by the owner of the claim of `Leader0-Owner-Epoch` (with
    /// `Leader0-Expect-Seq` if any): where it was stored. A handoff fences no one.
    pub(super) async fn control_event(
        &self,
        tenant: &Tenant,
        stream: &str,
        req: Request<Incoming>,
        checkpoint: bool,
    ) -> Result<Response<Body>, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        let number = |name: &str| {
            let v = req
                .headers()
                .get(name)
                .map(|v| v.to_str().ok()?.parse::<u64>().ok());
            v.map(|n| n.ok_or(()))
        };
        let (Some(Ok(epoch)), Ok(expect)) = (
            number("leader0-owner-epoch"),
            number("leader0-expect-seq").transpose(),
        ) else {
            let why = "a control event is an owner's: Leader0-Owner-Epoch (and Leader0-Expect-Seq) numbers";
            return refuse(StatusCode::BAD_REQUEST, why);
        };
        let len = content_length(&req)?;
        // (before any of it is read: a body past it makes an event past it)
        if len > most_owned(stream) {
            let why = format!("an owner's event is at most {} bytes", most_owned(stream));
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        self.admit(tenant, stream, len as u64).await?;
        let (body, mut room) = self.body(req, len, len * (JSON_FACTOR - 1)).await?;
        let Ok(v) = serde_json::from_slice::<serde_json::Value>(&body) else {
            return refuse(StatusCode::BAD_REQUEST, "a control event's body is JSON");
        };
        let e = match (checkpoint, v["to"].as_str(), v["note"].as_str()) {
            (true, ..) => ControlEvent::Checkpoint { state: v },
            (false, Some(to), note) => ControlEvent::Handoff {
                from: epoch,
                to: to.into(),
                note: note.unwrap_or_default().into(),
            },
            (false, None, _) => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    r#"a handoff is {"to", "note"}: to whom"#,
                );
            }
        };
        // (parsed: what is held now is the body's own)
        Http::shrink(&mut room, body.len());
        let time_us = leader0_client::now_ms() * 1000;
        let at = self.owned_event(stream, epoch, expect, time_us, &e).await?;
        Ok(appended(tenant, at, body.len()))
    }

    /// The epoch of this door's owner of `stream`, if it holds one: a claim's that has not
    /// failed (A2A's writes go on as it).
    pub fn held_epoch(&self, stream: &str) -> Option<u64> {
        self.owners.lock().epoch_of(stream)
    }

    /// Holds `owner` of `stream`, the tenant's claim's, for the client's appends: its epoch
    /// and next sequence number, or 409 `fenced` if a newer claim is known.
    fn hold_claim(
        &self,
        tenant: &Tenant,
        stream: &str,
        owner: Owner,
    ) -> Result<serde_json::Value, Refusal> {
        let (epoch, next_seq) = (owner.epoch(), owner.len());
        let held = Held { owner, arena: None };
        // (two claims at once: the older one is superseded)
        let tenant = &tenant.cfg.prefixes[0];
        let claimed = self.owners.lock().claimed(tenant, stream, epoch, held);
        claimed.map_err(fenced)?;
        Ok(serde_json::json!({ "epoch": epoch, "next_seq": next_seq }))
    }

    /// Appends `body` as one event to `stream` as its owner of the claim of `epoch`, on
    /// `tenant`'s behalf, as the append route does with `Leader0-Owner-Epoch` (and
    /// `Leader0-Expect-Seq`: `expect`): within its scope, quotas and rate, and the room for
    /// requests (`room_held`: its caller holds room for it already, a post's body for its
    /// events, and takes none again: holding the body's while it waited for an event's, two
    /// posts each waited for the other's, `MC_door_room_extra_after`), and metered as its
    /// append. Where it was stored.
    pub async fn owned_as(
        &self,
        tenant: &Tenant,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        body: &[u8],
        room_held: bool,
    ) -> Result<serde_json::Value, Refusal> {
        scoped(tenant.cfg.writes(stream), stream)?;
        self.admit(tenant, stream, body.len() as u64).await?;
        let _room = match room_held {
            true => None,
            false => self.room(body.len()).await?,
        };
        let time_us = leader0_client::now_ms() * 1000;
        let (at, logical) =
            (self.owned_append(stream, epoch, expect, false, time_us, body)).await?;
        metered(tenant, logical, body.len());
        Ok(at)
    }

    /// Appends `body` to an AG-UI thread's `stream` (`agui::post`) as its owner: the one this
    /// door holds, else a claim of it (`claim_as`). Where it was stored.
    ///
    /// Another door may have claimed the thread since (its posts went there): this door's
    /// owner is then fenced, or refuses an offset by its own stale count. It claims the thread
    /// back once, and checks the offset again against the claim, or (fenced, with no offset)
    /// answers 409 `fenced` with the thread's next offset: the takeover may have adopted the
    /// post (it reached some nodes), so it is not sent again (`MC_agui_bare_resend`). An offset
    /// sent again is safe: an adopted copy is refused `seq_mismatch` (`resend_expect` in
    /// `crates/models/src/agui.rs`).
    /// Limitation: two doors posting to one thread take it over from each other at every post;
    /// a thread's posts through one door (a route by thread) if agents post through many.
    pub(crate) async fn thread_append(
        &self,
        tenant: &Tenant,
        stream: &str,
        expect: Option<u64>,
        body: &[u8],
        room_held: bool,
    ) -> Result<serde_json::Value, Refusal> {
        let claim = async || {
            let claimed = self.claim_as(tenant, stream).await?;
            let at = |k: &str| claimed[k].as_u64().expect("a claim's epoch and next_seq");
            Ok::<_, Refusal>((at("epoch"), at("next_seq")))
        };
        let held = self.owners.lock().epoch_of(stream);
        let epoch = match held {
            Some(epoch) => epoch,
            None => claim().await?.0,
        };
        let done = (self.owned_as(tenant, stream, epoch, expect, body, room_held)).await;
        let Err(Refusal(StatusCode::CONFLICT, why)) = &done else {
            return done;
        };
        let why = why["code"].as_str().unwrap_or("");
        let stale = why == code::SEQ_MISMATCH && held.is_some();
        // (its node restarted, and stored nothing of the post: sent again, it is stored once)
        let lost = why == code::RECLAIM;
        if !stale && !lost && why != code::FENCED {
            return done;
        }
        let (epoch, next_seq) = claim().await?;
        if expect.is_none() && !lost {
            return Err(refuse_as(
                StatusCode::CONFLICT,
                code::FENCED,
                "another door took the thread over during this post, and may hold it: \
                 post with Leader0-Expect-Seq to have a post sent again stored once",
                serde_json::json!({ "next_seq": next_seq }),
            ));
        }
        (self.owned_as(tenant, stream, epoch, expect, body, room_held)).await
    }

    /// The epoch this door holds `stream` at (its entry, not `Owners::epoch_of`), for tests.
    #[cfg(test)]
    pub(crate) fn epoch_held(&self, stream: &str) -> Option<u64> {
        self.owners.lock().entry(stream).map(|(e, _)| e)
    }

    /// The fork route (`POST /v1/streams/<A>/fork {"at": n, "to": B}`): its body, then
    /// `fork_as`.
    pub(super) async fn fork(
        &self,
        tenant: &Tenant,
        from: &str,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Refusal> {
        let body = http_body_util::Limited::new(req.into_body(), 64 << 10).collect();
        let body = match tokio::time::timeout(self.body_timeout, body).await {
            Ok(Ok(b)) => b.to_bytes(),
            Ok(Err(_)) => return refuse(StatusCode::BAD_REQUEST, "a fork's body is small JSON"),
            Err(_) => return refuse(StatusCode::REQUEST_TIMEOUT, "the body did not come"),
        };
        let asked: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let (Some(at), Some(to)) = (asked["at"].as_u64(), asked["to"].as_str()) else {
            return refuse(
                StatusCode::BAD_REQUEST,
                r#"a fork is {"at": <events>, "to": "<stream>"}"#,
            );
        };
        Ok(json(
            StatusCode::OK,
            self.fork_as(tenant, from, at, to).await?,
        ))
    }

    /// Forks owned stream `from` at `at` to `to` on `tenant`'s behalf
    /// (docs/FORKS.md; `leader0_client_agents::fork`, the model
    /// `crates/models/src/fork.rs`): B, which the tenant may write, of A, which it may read
    /// (one tenant's: 403 otherwise), takes A's first `at` events and then the fork event,
    /// each batch within the tenant's quotas and rate, the door's room for requests, and
    /// metered as its appends, the whole within `FORK_TIMEOUT`. The door holds B's owner for
    /// the client as a claim's (`hold_claim`): the epoch and the next sequence number; or
    /// `{"whole": true}` if B already is this fork, whose owner keeps it (claim it to write).
    /// 409: `not_owned` (a plain A), `beyond_end` (beside `len`, how far A's nodes hold it),
    /// `conflict` (B is a fork of A at another point), `exists` (B is no fork of A).
    pub async fn fork_as(
        &self,
        tenant: &Tenant,
        from: &str,
        at: u64,
        to: &str,
    ) -> Result<serde_json::Value, Refusal> {
        let Some(to) = named(to.into()) else {
            return refuse(StatusCode::BAD_REQUEST, "not a stream's name to fork to");
        };
        scoped(
            tenant.cfg.reads(from) && tenant.cfg.writes(&to),
            &format!("{from} to {to}"),
        )?;
        self.admit(tenant, &to, CLAIM_BYTES).await?;
        // (the door's room for requests, a batch of the copy's while the node copies: 503 while
        // other requests hold it all, as an append)
        let _room = self.room(FORK_BATCH_BYTES).await?;
        // the clock the door's claims are taken at (`Client::own`): a fork is above one before it
        let epoch = leader0_client::epoch_nanos();
        let fork = leader0_client_agents::fork(&self.client, from, at, &to, epoch);
        let Ok(forked) = tokio::time::timeout(self.fork_timeout, fork).await else {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "the fork did not finish in time: ask again, and it goes on",
            );
        };
        let owner = forked.map_err(|e| {
            let why = format!("{e:#}");
            let null = serde_json::Value::Null;
            match e.downcast_ref::<ForkRefused>() {
                Some(ForkRefused::NotOwned) => {
                    refuse_as(StatusCode::CONFLICT, code::NOT_OWNED, why, null)
                }
                Some(ForkRefused::BeyondEnd(len)) => refuse_as(
                    StatusCode::CONFLICT,
                    code::BEYOND_END,
                    why,
                    serde_json::json!({ "len": len }),
                ),
                Some(ForkRefused::Conflict) => {
                    refuse_as(StatusCode::CONFLICT, code::CONFLICT, why, null)
                }
                Some(ForkRefused::Exists) => {
                    refuse_as(StatusCode::CONFLICT, code::EXISTS, why, null)
                }
                None => owner_refusal(&e),
            }
        })?;
        // what it copied metered as an append (the node copies it, after the claim's admission)
        // Limitation: metered after, not admitted batch by batch; admit each batch at the node if
        // forks must keep to a tenant's rate
        let (owner, bytes) = owner;
        if let Some(o) = &owner {
            tenant.meter(Use::AppendedEvents, o.len());
            tenant.meter(Use::AppendedBytes, bytes);
            tenant.meter(Use::AppendedWireBytes, bytes);
        }
        match owner {
            Some(owner) => self.hold_claim(tenant, &to, owner),
            None => Ok(serde_json::json!({ "whole": true })),
        }
    }

    /// The owner this door holds for the claim of `stream` at `epoch`, once no other request
    /// holds it (`Owners`).
    async fn hold(
        &self,
        stream: &str,
        epoch: u64,
    ) -> Result<tokio::sync::OwnedMutexGuard<Held>, Refusal> {
        let held = match self.owners.lock().get(stream, epoch) {
            Found::Held(h) => h,
            Found::Fenced(newer) => return Err(fenced(newer)),
            Found::Reclaim => return Err(reclaim()),
        };
        let h = held.lock_owned().await;
        // (behind an append whose outcome is not known: its owner appends nothing more)
        if h.owner.is_poisoned() {
            drop(h);
            self.owners.lock().failed(stream, epoch, epoch);
            return Err(reclaim());
        }
        Ok(h)
    }

    /// An owner's read (`Leader0-Owner-Epoch`): its claim's log from sequence number `from`,
    /// about `max_bytes` of it, by the owner this door holds (`Owner::read`: the log as the
    /// owner took it over and appended, each event at its number, up to what is acknowledged;
    /// no superseded owner's), and the sequence number the next event takes; and the bytes
    /// of the events given, metered as the tenant's read.
    pub async fn owned_read(
        &self,
        stream: &str,
        epoch: u64,
        from: u64,
        max_bytes: u32,
    ) -> Result<(serde_json::Value, u64), Refusal> {
        let h = self.hold(stream, epoch).await?;
        match h.owner.read(from, max_bytes).await {
            Ok(events) => {
                let page = serde_json::json!({
                    "events": (events.iter())
                        .map(|(seq, body)| with_body(serde_json::json!({ "seq": seq }), body))
                        .collect::<Vec<_>>(),
                    "next_seq": h.owner.len(),
                });
                Ok((page, events.iter().map(|e| e.1.len() as u64).sum()))
            }
            Err(e) => {
                drop(h);
                let floor = self.client.deleted_below(stream).await;
                let r = read_refusal(&e, floor, epoch);
                // (fenced, or held by its node no more: let go of, as a failed append's owner is)
                if r.0 == StatusCode::CONFLICT {
                    self.let_go(stream, epoch, &e);
                }
                Err(r)
            }
        }
    }

    /// An owner's append (`Leader0-Owner-Epoch`), by the owner this door holds for the claim
    /// of that epoch (`Owners`). The body is one event: as it came, or with `encoded` one the
    /// client encoded for its claim's owner log, checked as an encoded append's is. Where it
    /// was stored, and the event's length as a reader gets it back.
    pub(super) async fn owned_append(
        &self,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        encoded: bool,
        time_us: u64,
        body: &[u8],
    ) -> Result<(serde_json::Value, usize), Refusal> {
        let mut h = self.hold(stream, epoch).await?;
        let seq = h.owner.len();
        expected(seq, expect)?;
        if body.len() > most_owned(stream) {
            let most = most_owned(stream);
            let why = format!("an owner's event is at most {most} bytes");
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        // stored raw, as every owner stores its events (the SDKs' too), so that one reader
        // reads an owned stream whoever wrote it: an encoded event is decoded here, against
        // the arena of the client's encoded events since its last reset
        let arena = h.arena.take();
        let stored = match encoded {
            false => body.to_vec(),
            true => {
                let logical = match leader0_wire_agents::extents::check(body, seq) {
                    Ok(len) => len,
                    Err(why) => {
                        return refuse(
                            StatusCode::BAD_REQUEST,
                            format!("not an encoded event: {why}"),
                        );
                    }
                };
                if logical > most_owned(stream) {
                    let why = format!(
                        "an owner's event is at most {} bytes, decoded",
                        most_owned(stream)
                    );
                    return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
                }
                let (back, recipe) =
                    leader0_wire_agents::extents::header(body).expect("as `check` read it");
                let arena = match back {
                    0 => Some((Default::default(), seq)),
                    _ => arena.filter(|a| seq.checked_sub(back) == Some(a.1)),
                };
                let Some((mut dec, base)) = arena else {
                    let why = "an encoded event whose arena this door does not hold (it starts at a plain event, before one, or before the claim): send a reset";
                    return refuse(StatusCode::BAD_REQUEST, why);
                };
                match dec.decode(recipe) {
                    Ok(event) => {
                        h.arena = Some((dec, base));
                        event
                    }
                    Err(why) => {
                        return refuse(
                            StatusCode::BAD_REQUEST,
                            format!("not an encoded event: {why:#}"),
                        );
                    }
                }
            }
        };
        let logical = stored.len();
        let r = h.owner.append(&[(time_us, &stored)]).await;
        self.owner_answer(h, stream, epoch, r, logical).await
    }

    /// An owner's control event (`control_event`), as `owned_append` appends an event.
    async fn owned_event(
        &self,
        stream: &str,
        epoch: u64,
        expect: Option<u64>,
        time_us: u64,
        e: &ControlEvent,
    ) -> Result<(serde_json::Value, usize), Refusal> {
        let mut h = self.hold(stream, epoch).await?;
        expected(h.owner.len(), expect)?;
        let logical = e.encode().len();
        if logical > most_owned(stream) {
            let why = format!("an owner's event is at most {} bytes", most_owned(stream));
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, why);
        }
        // (an encoded events' arena ends at an event that is not one)
        h.arena = None;
        let r = h.owner.append_control(time_us, e).await;
        self.owner_answer(h, stream, epoch, r, logical).await
    }

    /// What an owner's append of `logical` bytes that came to `r` answers: where it was stored,
    /// once the nodes heard it is acknowledged (`Owner::telling`, best effort): a reader that
    /// asks next, of any node, reads it (the append tells them only in the background);
    /// or the refusal, and the claim is not held (refused, or not known: the client claims
    /// again). (The owner is let go of before the wait: a node that does not answer holds up no
    /// other request of the stream.)
    async fn owner_answer(
        &self,
        h: tokio::sync::OwnedMutexGuard<Held>,
        stream: &str,
        epoch: u64,
        r: leader0_client::Result<u64>,
        logical: usize,
    ) -> Result<(serde_json::Value, usize), Refusal> {
        match r {
            Ok(seq) => {
                let telling = h.owner.telling();
                drop(h);
                telling.await;
                let at = serde_json::json!({ "epoch": epoch, "seq": seq, "next_seq": seq + 1 });
                Ok((at, logical))
            }
            Err(e) => {
                drop(h);
                self.let_go(stream, epoch, &e);
                Err(owner_refusal(&e))
            }
        }
    }

    /// Holds the owner of `stream` at `epoch` no more: it failed with `e`.
    fn let_go(&self, stream: &str, epoch: u64, e: &leader0_client::Error) {
        let fence = match e.downcast_ref::<OwnerRefused>() {
            Some(OwnerRefused::Fenced(newer)) => *newer,
            _ => epoch,
        };
        self.owners.lock().failed(stream, epoch, fence);
    }

    /// Whether `stream` has an owner, so that no other writer's append to it is ever taken
    /// (`owned_by`, of what its nodes answer). Asking writes nothing and fences no one. False if
    /// too few nodes say within two seconds: the append's own refusal stands.
    // Limitation: a stream of an owned class that no one claimed has no owner, though its nodes
    // take no writer's append either; ask them their class if OTLP is sent to such streams
    pub async fn has_owner(&self, stream: &str) -> bool {
        use futures_util::{StreamExt, stream::FuturesUnordered};
        use leader0_wire::proto::{Control, ControlResp};
        let c = Control::Owned {
            stream: stream.into(),
        };
        let mesh = self.client.mesh();
        let asked = async {
            // (its nodes by their ids: one reached by two addresses is asked once)
            let Ok(its) = mesh.nodes_of(stream, 0).await else {
                return false;
            };
            let ask = |&(at, node)| {
                let answer = mesh.control(at, &c);
                async move { (node, answer.await) }
            };
            let mut asks: FuturesUnordered<_> = its.iter().map(ask).collect();
            let mut said = vec![];
            while let Some((node, answer)) = asks.next().await {
                if let Ok(ControlResp::Copy {
                    fence,
                    log,
                    floor,
                    lists,
                    ..
                }) = answer
                {
                    said.push(CopySaid {
                        node,
                        fence,
                        log,
                        floor,
                        lists,
                    });
                    if owned_by(&said, its.len()) {
                        return true;
                    }
                }
            }
            false
        };
        let asked = tokio::time::timeout(std::time::Duration::from_secs(2), asked).await;
        asked.unwrap_or(false)
    }

    /// Sends one event by the stream's writer: where it is stored. A writer whose append
    /// failed is dropped (an extents producer sends nothing after one).
    /// `dedup`: a raw stream's event's dedup id (`Leader0-Dedup-Id`), as the Rust SDK's
    /// producers send one.
    pub(super) async fn store(
        &self,
        stream: &str,
        now_us: u64,
        dedup: Option<&[u8]>,
        body: &[u8],
    ) -> leader0_client::Result<serde_json::Value> {
        let w = self.free_writer(stream).await;
        let mut g = w.lock().await;
        g.used = crate::clock::tokio_now();
        let (log, seq) = g.producer.position();
        let at = serde_json::json!({ "writer": log.writer, "epoch": log.epoch, "seq": seq });
        g.producer.send(now_us, dedup.unwrap_or_default(), body);
        let sent = g.producer.sync().await;
        (g.used, _) = (crate::clock::tokio_now(), g.count());
        drop(g);
        self.shed();
        if sent.is_err() {
            let mut writers = self.writers.lock();
            if writers.get(stream).is_some_and(|x| Arc::ptr_eq(x, &w)) {
                writers.remove(stream);
            }
        }
        sent.map(|()| at)
    }
}
