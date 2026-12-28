//! Killed at every store operation, in a store that a dead process reaches no more.

use super::*;

/// A store that a process killed after `left` operations reaches no more: the last one is
/// performed or not, `lands`, and nobody reads its answer.
pub(super) struct Dying {
    pub(super) inner: Arc<dyn Store>,
    pub(super) left: AtomicI64,
    pub(super) lands: bool,
}

impl Dying {
    async fn alive<T>(&self, op: impl Future<Output = T>) -> T {
        match self.left.fetch_sub(1, Ordering::SeqCst) {
            2.. => op.await,
            left => {
                if left == 1 && self.lands {
                    op.await;
                }
                std::future::pending().await
            }
        }
    }
}

impl Store for Dying {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    fn open(&self) -> futures_util::future::BoxFuture<'_, s::Result<()>> {
        self.inner.open()
    }
    fn create<'a>(&'a self, k: &'a str, b: Bytes, e: Option<u32>) -> StoreFuture<'a, Create> {
        Box::pin(self.alive(self.inner.create(k, b, e)))
    }
    fn cas<'a>(
        &'a self,
        k: &'a str,
        b: Bytes,
        etag: &'a str,
        e: Option<u32>,
    ) -> StoreFuture<'a, Cas> {
        Box::pin(self.alive(self.inner.cas(k, b, etag, e)))
    }
    fn check_expiry<'a>(
        &'a self,
        days: &'a [u32],
    ) -> futures_util::future::BoxFuture<'a, s::Result<()>> {
        self.inner.check_expiry(days)
    }
    fn get<'a>(&'a self, k: &'a str) -> StoreFuture<'a, Option<Object>> {
        Box::pin(self.alive(self.inner.get(k)))
    }
    fn list<'a>(
        &'a self,
        p: &'a str,
        after: Option<&'a str>,
        max: u32,
        wait: Option<ListWait>,
    ) -> StoreFuture<'a, Listing> {
        Box::pin(self.alive(self.inner.list(p, after, max, wait)))
    }
    fn delete<'a>(&'a self, k: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(self.alive(self.inner.delete(k)))
    }
}

/// The commands whose outcome a history of `chain` holds.
async fn recorded(sub: &s::Substantial, chain: &str) -> BTreeSet<String> {
    let changes = sub.run(scout(), chain).changes(None).await.unwrap();
    let events = changes.items.into_iter().filter_map(|c| match c {
        Change::Event(e) if e.kind == "step" => e.data["args"][0].as_str().map(str::to_owned),
        _ => None,
    });
    events.collect()
}

/// The run goes on by messages sent beforehand, so that one worker takes it to its end, or as far
/// as it lives. True once a worker ended it before it was to die.
async fn killed(after: i64, lands: bool) -> bool {
    let store = Arc::new(MemoryStore::open(&format!("killed-{after}-{lands}")).unwrap());
    let sub = internal::create(store.clone()).await.unwrap();
    let ran = Ran::default();
    let source = SEARCH.replace("c:sleep(minutes(5))", "c:sleep(0.001)");
    let flow = |ran: &Ran| kit(ran).workflow("search", "search.luau", &source);
    let quick = s::Workflow::new("scout", |c: s::Context, input: Value| async move {
        match input["ask"].as_str() {
            Some("slow") => c.receive::<Value>("answer").await,
            Some("long") => Ok(json!("at last")),
            _ => {
                let turn = c.chain().split('.').nth(1).unwrap_or_default().to_owned();
                Ok(json!(format!("fast {turn}")))
            }
        }
    });
    let run = sub.start(&flow(&ran), json!({ "turns": 2 }));
    let run = run.id("r").await.unwrap();
    for turn in 1..=2 {
        run.send("word", format!("word {turn}")).await.unwrap();
    }
    let served = |sub: &s::Substantial, ran: &Ran| {
        script(sub, vec![flow(ran), quick.clone()]).set("continue_as_new_after", "0")
    };
    let dying = Arc::new(Dying {
        inner: store.clone(),
        left: AtomicI64::new(after),
        lands,
    });
    let first = internal::open_store(dying.clone()).await;
    // Its opening is not what dies here.
    let doomed = match first {
        Ok(doomed) => doomed,
        Err(e) => panic!("{e}"),
    };
    let worker = served(&doomed, &ran).start().unwrap();
    let ended = tokio::select! {
        ended = run.result() => { assert_eq!(ended.unwrap(), expected(2)); true }
        () = async {
            while dying.left.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
            // What it did besides the store, a step in flight, goes no further either.
            tokio::time::sleep(Duration::from_millis(5)).await;
        } => false,
    };
    std::mem::forget(worker);
    let (before, again) = (recorded(&sub, "r").await, Ran::default());
    // Past the lease of the dead worker.
    let ahead = Arc::new(AtomicI64::new(120_000));
    let builder = served(&sub, &again);
    let second = internal::shifted(builder, ahead).start().unwrap();
    let result = run.result().timeout(LONG).await;
    assert_eq!(result.unwrap(), expected(2), "killed after {after}");
    let again: BTreeSet<String> = again.lock().unwrap().iter().cloned().collect();
    let twice: Vec<&String> = again.intersection(&before).collect();
    assert!(
        twice.is_empty(),
        "killed after {after}: {twice:?} ran again"
    );
    second.shutdown().await.unwrap();
    ended
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killed_at_any_store_operation_it_ends_the_same_and_repeats_no_recorded_step() {
    // The opening takes a few operations, then the run some hundreds: every one in turn, by
    // batches, until a worker lives long enough to end it.
    for lands in [true, false] {
        let mut after = 30;
        loop {
            let batch = (after..after + 24).map(|n| tokio::spawn(killed(n, lands)));
            let ended = futures_util::future::try_join_all(batch).await.unwrap();
            if ended.iter().all(|ended| *ended) {
                break;
            }
            after += 24;
            assert!(after < 2_000, "no worker ends the run");
        }
        assert!(
            after > 100,
            "{after} operations are too few to be the run's"
        );
    }
}
