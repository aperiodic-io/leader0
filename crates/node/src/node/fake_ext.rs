use super::*;

#[derive(Default)]
pub(crate) struct Fake {
    /// A token's rate: the wait `admit_rate` gives (ns), or none, refused.
    pub wait: Option<u64>,
    /// Every stream waits for the tenants' classes (`class_unknown`).
    pub unknown: bool,
    /// What a key may do (`scope`).
    pub scope: Option<Scope>,
    /// A restore from a peer succeeds.
    pub restores: bool,
    /// The replicates it was given: whether each was fenced, and from whom.
    pub replicated: parking_lot::Mutex<Vec<(bool, (u32, u64))>>,
    /// Streams the other nodes hold (`streams`): put after this node's page.
    pub elsewhere: Vec<String>,
    /// Streams another node carries a feed of (`passes_on`).
    pub carried: Vec<String>,
    /// The relays of a feed of several streams opened (`relay_many`), and the changes each
    /// was sent.
    pub relays: Arc<parking_lot::Mutex<Vec<Vec<SubscribeMany>>>>,
    /// A relay ends its part at its first change, saying this.
    pub relay_ends: Option<String>,
    /// Appends are stored on this node (`store_local`), else acknowledged and dropped.
    pub stores_on: parking_lot::Mutex<Option<std::sync::Weak<LocalNode>>>,
    /// The node has not settled, and does in its next `look`, once this batch is repaired
    /// (`unsettled`; its store is `stores_on`).
    pub settles_with: parking_lot::Mutex<Option<Bytes>>,
    /// It had settled, and takes a list in that `look`, by which it settles.
    pub relists: bool,
    /// The node takes in its next `look` a list by which it holds no stream (`holds`).
    pub drops: bool,
    /// New to every stream (`unsettled`), and takes such a list after that `look`, once it was asked
    /// one of the two.
    pub drops_late: bool,
    pub asked: std::sync::atomic::AtomicBool,
    /// How often the node asked its peers' lists (`look`).
    pub looks: std::sync::atomic::AtomicUsize,
    /// The cluster runs the owners (`owner`): each request answered with this, as encoded.
    pub owner: Option<Bytes>,
    /// What of the streams under `a/` is suspended (`suspended`).
    pub suspended: parking_lot::Mutex<Option<leader0_wire::control::Suspension>>,
}

impl Fake {
    /// Whether it took the list of `drops_late`.
    fn dropped_late(&self) -> bool {
        self.looks.load(Ordering::Relaxed) > 0 && self.asked.swap(true, Ordering::Relaxed)
    }

    /// `self` as the node's cluster, which it holds as long as the returned handle.
    pub(crate) fn attach(self, node: &LocalNode) -> Arc<Fake> {
        let f = Arc::new(self);
        let x: Arc<dyn ext::Ext> = f.clone();
        node.ext.set(Arc::downgrade(&x)).expect("one cluster");
        f
    }
}

fn ok() -> Ack {
    Ack {
        status: AckStatus::Ok,
        copies: 1,
        nodes: vec![0],
        crc: 0,
    }
}

impl ext::Ext for Fake {
    fn look(self: Arc<Self>) -> BoxFuture<'static, bool> {
        self.looks.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let repaired = self.settles_with.lock().clone();
            if let Some(b) = repaired {
                self.clone().append(1, b, None).await;
                *self.settles_with.lock() = None;
            }
            true
        })
    }
    fn unsettled(&self, _: &str) -> bool {
        match self.drops_late {
            true => !self.dropped_late(),
            false => !self.relists && self.settles_with.lock().is_some(),
        }
    }
    fn list_key(&self) -> (u64, u64) {
        (self.settles_with.lock().is_none() as u64, 0)
    }
    fn domain(&self) -> String {
        "a".into()
    }
    fn holds(&self, _: &str) -> bool {
        match self.drops_late {
            true => !self.dropped_late(),
            false => !self.drops || self.looks.load(Ordering::Relaxed) == 0,
        }
    }
    fn owner(self: Arc<Self>, _: &OwnerReq, _: &Bytes) -> Option<BoxFuture<'static, Bytes>> {
        let answer = self.owner.clone()?;
        Some(Box::pin(async move { answer }))
    }
    fn majority(&self) -> u8 {
        1
    }
    fn append(self: Arc<Self>, _: u8, b: Bytes, _: Option<Batch>) -> BoxFuture<'static, Ack> {
        Box::pin(async move {
            let node = self
                .stores_on
                .lock()
                .as_ref()
                .and_then(std::sync::Weak::upgrade);
            if let Some(node) = node {
                let stored = node.store_local(&Batch::parse(b).unwrap(), false).await;
                assert!(matches!(stored, Ok(Local::Stored | Local::Duplicate)));
            }
            ok()
        })
    }
    fn streams(
        self: Arc<Self>,
        _: (String, String, u32),
    ) -> BoxFuture<'static, Result<(Vec<String>, bool)>> {
        let names = self.elsewhere.clone();
        Box::pin(async move { Ok((names, false)) })
    }
    fn durable(&self, _: &Batch) {}
    fn retained(&self) {}
    fn class(&self, _: &str) -> Option<StreamConfig> {
        None
    }
    fn class_unknown(&self, _: &str) -> bool {
        self.unknown
    }
    fn suspended(&self, stream: &str) -> Option<leader0_wire::control::Suspension> {
        (*self.suspended.lock()).filter(|_| stream.starts_with("a/"))
    }
    fn passes_on(&self, _: Ident, stream: &str) -> bool {
        self.carried.iter().any(|c| c == stream)
    }
    fn peer_holds(&self, _: u32, _: &str) -> bool {
        true
    }
    fn forward(
        self: Arc<Self>,
        _: String,
        _: Kind,
        _: Bytes,
        _: bool,
    ) -> BoxFuture<'static, Result<Frame>> {
        Box::pin(async { bail!("no other node") })
    }
    fn relay_feed(
        self: Arc<Self>,
        _: String,
        _: Frame,
        _: Ident,
        _: Out,
    ) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    fn relay_many(
        self: Arc<Self>,
        _: u64,
        _: Ident,
        _: Out,
        mut changes: mpsc::Receiver<SubscribeMany>,
    ) -> BoxFuture<'static, Option<String>> {
        let (relays, ends) = (self.relays.clone(), self.relay_ends.clone());
        let i = {
            let mut r = relays.lock();
            r.push(vec![]);
            r.len() - 1
        };
        Box::pin(async move {
            while let Some(c) = changes.recv().await {
                relays.lock()[i].push(c);
                if ends.is_some() {
                    return ends;
                }
            }
            None
        })
    }
    fn key(&self, _: &str) -> Option<Ident> {
        None
    }
    fn scope(&self, _: &Presented) -> Option<Scope> {
        self.scope.clone()
    }
    fn admit_rate(self: Arc<Self>, _: String, _: u64, _: u64) -> BoxFuture<'static, Option<u64>> {
        Box::pin(async move { self.wait })
    }
    fn replicate(
        self: Arc<Self>,
        _: Bytes,
        fenced: bool,
        from: (u32, u64),
        _: Option<u64>,
    ) -> BoxFuture<'static, Ack> {
        self.replicated.lock().push((fenced, from));
        Box::pin(async { ok() })
    }
    fn raft(self: Arc<Self>, _: u32, _: Bytes) -> BoxFuture<'static, Result<Bytes>> {
        Box::pin(async { bail!("no control plane") })
    }
    fn control(self: Arc<Self>, _: Control, _: Ident) -> BoxFuture<'static, Result<ControlResp>> {
        Box::pin(async { bail!("no control plane") })
    }
    fn restore(self: Arc<Self>, _: BatchId, _: u64) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            anyhow::ensure!(self.restores, "no peer holds it");
            Ok(())
        })
    }
    fn replaced(&self, _: &LogId, _: u64) {}
    fn metrics(&self, _: &mut String) {}
    fn peer_metrics(&self, _: &mut String) {}
    fn oldest_deleted(&self) -> Option<u64> {
        None
    }
}
