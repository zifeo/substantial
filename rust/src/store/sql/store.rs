//! What the SQLite and the Postgres stores share: an object is a row naming its ETag, and its
//! bytes cut in parts, of which a write stores those that changed.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::error::Result;
use crate::settings::StoreRetry;
use crate::store::kept::{Kept, PART_BYTES, changed};
use crate::store::retry::{self, Failed, Fault};
use crate::store::waiting::{Watch, page_etag};
use crate::store::{
    Capabilities, Cas, Create, DAY_MS, ListWait, Listing, MAX_WAIT_SECONDS, Object, Store,
    StoreFailure, StoreFuture, check_all_days, check_days,
};

/// The version of the tables this adapter reads and writes.
const TABLES_VERSION: i64 = 1;
pub(super) const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(60);
/// No key holds this code point, so every key under a prefix sorts before the prefix and it.
const LAST: char = '\u{10ffff}';

/// The statements of a file of `sql/`, by name.
pub(super) fn statements(text: &'static str) -> HashMap<&'static str, String> {
    let mut found = HashMap::<_, String>::new();
    let mut name = None;
    for line in text.lines() {
        if let Some(next) = line.strip_prefix("-- name: ") {
            name = Some(next);
        } else if let Some(name) = name
            && !line.starts_with("--")
        {
            let statement = found.entry(name).or_default();
            statement.push_str(line);
            statement.push('\n');
        }
    }
    for statement in found.values_mut() {
        *statement = statement.trim().to_owned();
    }
    found
}

/// Refuses the tables of another version.
pub(super) fn check_version(place: &str, version: i64) -> Result<(), String> {
    // § xe9hw90a2.b@91yrq
    if version == TABLES_VERSION {
        return Ok(());
    }
    Err(format!(
        "{place} has tables of version {version}, and this version of Substantial reads version \
         {TABLES_VERSION}"
    ))
}

/// What a write stores of a value: parts of it by number, and how many the whole has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parts {
    pub(super) changed: Vec<(usize, Bytes)>,
    pub(super) count: usize,
}

/// A key of a listing, its ETag, and whether it expires.
pub struct Listed {
    pub(super) key: String,
    pub(super) etag: String,
    pub(super) expires: bool,
}

/// One attempt of each operation of a SQL store, which a dialect performs as one transaction.
pub trait Database: Send + Sync + 'static {
    /// Connects and checks the database.
    fn connect(self: &Arc<Self>) -> impl Future<Output = Result<(), Failed>> + Send;

    /// Writes the value under `etag`, whether it did: over the ETag `named`, whose value has the
    /// parts left out, or a missing key for `None`, with every part.
    fn write(
        self: &Arc<Self>,
        key: &str,
        parts: Parts,
        etag: &str,
        expiry: Option<u32>,
        named: Option<&str>,
    ) -> impl Future<Output = Result<bool, Failed>> + Send;

    /// `resolving` marks the get that resolves an ambiguous write.
    fn get(
        self: &Arc<Self>,
        key: &str,
        resolving: bool,
    ) -> impl Future<Output = Result<Option<Object>, Failed>> + Send;

    fn page(
        self: &Arc<Self>,
        prefix: &str,
        after: &str,
        below: &str,
        most: u64,
    ) -> impl Future<Output = Result<Vec<Listed>, Failed>> + Send;

    fn delete(self: &Arc<Self>, key: &str) -> impl Future<Output = Result<(), Failed>> + Send;

    /// Removes one expired key, whether it found one.
    fn sweep_one(self: &Arc<Self>) -> impl Future<Output = Result<bool, Failed>> + Send;

    /// A wait woken once a key under `prefix` changes, from now on.
    fn watch<'a>(
        self: &'a Arc<Self>,
        prefix: &str,
    ) -> impl Future<Output = Result<Watch<'a>, Failed>> + Send;

    /// Ends the tasks that hold the database, once its store is dropped.
    fn stop(&self);
}

/// When the last sweep began, and its task.
type Sweep = Mutex<Option<(Instant, JoinHandle<()>)>>;

/// The operations of a store over a `Database`.
pub struct SqlStore<D: Database> {
    pub(super) database: Arc<D>,
    retry: StoreRetry,
    kept: Mutex<Kept>,
    sweep: Sweep,
}

impl<D: Database> Drop for SqlStore<D> {
    fn drop(&mut self) {
        if let Some((_, sweeping)) = self.sweep.lock().expect("never poisoned").take() {
            sweeping.abort();
        }
        self.database.stop();
    }
}

async fn sweep<D: Database>(database: &Arc<D>) -> Result<(), Failed> {
    // § xkscr444q.b@xvr8r
    while database.sweep_one().await? {}
    Ok(())
}

impl<D: Database> SqlStore<D> {
    pub(super) fn new(database: D, retry: StoreRetry) -> Result<Self> {
        retry.validate()?;
        Ok(Self {
            database: Arc::new(database),
            retry,
            kept: Mutex::default(),
            sweep: Sweep::default(),
        })
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().expect("never poisoned")
    }

    /// Writes the value, and answers its new ETag if it did.
    async fn put(
        &self,
        key: &str,
        data: &Bytes,
        expiry: Option<u32>,
        named: Option<&str>,
    ) -> Result<Option<String>, Fault> {
        // § one kaatapbd5@0f5t8
        let etag = hex::encode(rand::random::<[u8; 16]>());
        // § one ksfa1x0et@sk147
        let over = named.and_then(|named| self.kept().get(key, named));
        // § one d4bn4dmmm@6c4wj
        let parts = Parts {
            changed: (changed(data, over.as_deref()).into_iter())
                .map(|(n, part)| (n, data.slice_ref(part)))
                .collect(),
            count: data.len().div_ceil(PART_BYTES).max(1),
        };
        if !(self.database.write(key, parts, &etag, expiry, named).await).map_err(Failed::fault)? {
            self.kept().forget(key);
            return Ok(None);
        }
        self.kept().wrote(key, &etag, data, expiry);
        Ok(Some(etag))
    }

    /// Starts a sweep at open and then daily.
    fn sweep_when_due(&self) {
        // § xkscr444q@ygeez
        let mut last = self.sweep.lock().expect("never poisoned");
        if (last.as_ref()).is_some_and(|(at, _)| at.elapsed() < Duration::from_millis(DAY_MS)) {
            return;
        }
        let database = self.database.clone();
        let sweeping = tokio::spawn(async move {
            if let Err(e) = sweep(&database).await {
                tracing::warn!("the sweep of a SQL store failed: {}", e.fault());
            }
        });
        *last = Some((Instant::now(), sweeping));
    }

    /// Removes the expired keys now; for the tests.
    #[doc(hidden)]
    pub async fn sweep_now(&self) -> Result<(), StoreFailure> {
        let swept = sweep(&self.database).await;
        swept.map_err(|e| StoreFailure::new(e.fault().to_string()))
    }

    async fn list_once(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        max_keys: u32,
        wait: Option<&ListWait>,
    ) -> Result<Listing, Fault> {
        let after = start_after.unwrap_or("");
        let below = format!("{prefix}{LAST}");
        let max_keys = max_keys as usize;
        let Some(wait) = wait else {
            let page = (self
                .database
                .page(prefix, after, &below, max_keys as u64)
                .await)
                .map_err(Failed::fault)?;
            return Ok(Listing {
                keys: page.into_iter().map(|listed| listed.key).collect(),
                ..Listing::default()
            });
        };
        if wait.seconds > MAX_WAIT_SECONDS {
            return Err(Fault::Permanent(format!(
                "a waiting listing waits 0 to {MAX_WAIT_SECONDS} s, not {}",
                wait.seconds
            )));
        }
        let deadline = Instant::now() + Duration::from_secs(wait.seconds.into());
        loop {
            // Watching before listing: a key landing after the page wakes the wait.
            let watch = match wait.seconds {
                0 => None,
                _ => Some(self.database.watch(prefix).await.map_err(Failed::fault)?),
            };
            let most = max_keys as u64 + 1;
            let page = self.database.page(prefix, after, &below, most).await;
            let mut page = page.map_err(Failed::fault)?;
            let more = page.len() > max_keys;
            page.truncate(max_keys);
            // § h66mjjpt2@ta7b3
            let live = wait.ending && page.iter().any(|l| l.key == prefix && !l.expires);
            let etags = (page.iter()).map(|l| (l.key.as_str(), Some(l.etag.as_bytes())));
            let etag = Some(page_etag(etags, more));
            let changed = etag != wait.etag && !live;
            let listing = Listing {
                keys: page.into_iter().map(|listed| listed.key).collect(),
                etag,
                ..Listing::default()
            };
            let Some(watch) = watch else {
                return Ok(listing);
            };
            if changed
                || tokio::time::timeout_at(deadline, watch.woken())
                    .await
                    .is_err()
            {
                return Ok(listing);
            }
        }
    }

    async fn read_back(&self, key: &str) -> Result<Option<Object>, Fault> {
        (self.database.get(key, true).await).map_err(Failed::fault)
    }
}

impl<D: Database> Store for SqlStore<D> {
    fn capabilities(&self) -> Capabilities {
        Capabilities { wait: true }
    }

    fn open(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            retry::open(self.retry, || self.database.connect()).await?;
            self.sweep_when_due();
            Ok(())
        })
    }

    fn create<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        expiry: Option<u32>,
    ) -> StoreFuture<'a, Create> {
        Box::pin(async move {
            check_days(expiry).map_err(StoreFailure::new)?;
            self.sweep_when_due();
            let create = async || {
                Ok(match self.put(key, &bytes, expiry, None).await? {
                    Some(etag) => Create::Created { etag },
                    None => Create::Exists,
                })
            };
            let read = || self.read_back(key);
            retry::create(self.retry, &bytes, create, read, tokio::time::sleep).await
        })
    }

    fn cas<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a str,
        expiry: Option<u32>,
    ) -> StoreFuture<'a, Cas> {
        Box::pin(async move {
            check_days(expiry).map_err(StoreFailure::new)?;
            self.sweep_when_due();
            let cas = async || {
                Ok(match self.put(key, &bytes, expiry, Some(etag)).await? {
                    Some(etag) => Cas::Written { etag },
                    None => Cas::Mismatch,
                })
            };
            let read = || self.read_back(key);
            retry::cas(self.retry, &bytes, etag, cas, read, tokio::time::sleep).await
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Object>> {
        Box::pin(async move {
            self.sweep_when_due();
            let get = async || (self.database.get(key, false).await).map_err(Failed::fault);
            retry::with_retry(self.retry, get, tokio::time::sleep).await
        })
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
        max_keys: u32,
        wait: Option<ListWait>,
    ) -> StoreFuture<'a, Listing> {
        Box::pin(async move {
            self.sweep_when_due();
            let list = || self.list_once(prefix, start_after, max_keys, wait.as_ref());
            retry::with_retry(self.retry, list, tokio::time::sleep).await
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            self.sweep_when_due();
            self.kept().forget(key);
            let delete = async || (self.database.delete(key).await).map_err(Failed::fault);
            retry::with_retry(self.retry, delete, tokio::time::sleep).await
        })
    }

    fn check_expiry<'a>(&'a self, days: &'a [u32]) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { check_all_days(days) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::STORE_RETRY;

    /// A database that takes every write but those naming `refused`, and records what each sends.
    #[derive(Default)]
    struct Recording {
        sent: Mutex<Vec<Parts>>,
    }

    const REFUSED: &str = "refused";

    impl Database for Recording {
        async fn connect(self: &Arc<Self>) -> Result<(), Failed> {
            Ok(())
        }

        async fn write(
            self: &Arc<Self>,
            _: &str,
            parts: Parts,
            _: &str,
            _: Option<u32>,
            named: Option<&str>,
        ) -> Result<bool, Failed> {
            self.sent.lock().unwrap().push(parts);
            Ok(named != Some(REFUSED))
        }

        async fn get(self: &Arc<Self>, _: &str, _: bool) -> Result<Option<Object>, Failed> {
            Ok(None)
        }

        async fn page(
            self: &Arc<Self>,
            _: &str,
            _: &str,
            _: &str,
            _: u64,
        ) -> Result<Vec<Listed>, Failed> {
            Ok(Vec::new())
        }

        async fn delete(self: &Arc<Self>, _: &str) -> Result<(), Failed> {
            Ok(())
        }

        async fn sweep_one(self: &Arc<Self>) -> Result<bool, Failed> {
            Ok(false)
        }

        async fn watch<'a>(self: &'a Arc<Self>, _: &str) -> Result<Watch<'a>, Failed> {
            Err(Fault::Permanent("no listing waits here".into()).into())
        }

        fn stop(&self) {}
    }

    #[tokio::test]
    async fn a_cas_over_the_stores_own_write_sends_the_parts_that_differ() {
        let store = SqlStore::new(Recording::default(), STORE_RETRY).unwrap();
        let sent = || {
            let sent = store.database.sent.lock().unwrap();
            let parts = sent.last().unwrap();
            let numbers = parts.changed.iter().map(|(n, _)| *n);
            (numbers.collect::<Vec<_>>(), parts.count)
        };
        let all = |n: usize| ((0..n).collect::<Vec<_>>(), n);
        let write = async |data: &Bytes, named: &str, expiry| match store
            .cas("runs/h", data.clone(), named, expiry)
            .await
            .unwrap()
        {
            Cas::Written { etag } => etag,
            Cas::Mismatch => panic!("taken"),
        };
        let first: Bytes = (0..10_240).map(|i| i as u8).collect();
        let mut grown = first.to_vec();
        grown[5000] = b'!';
        grown.extend(b"tail");
        let grown = Bytes::from(grown);
        let created = store.create("runs/h", first.clone(), None).await.unwrap();
        let Create::Created { etag: created } = created else {
            panic!("taken")
        };
        assert_eq!(sent(), all(10));
        let named = write(&grown, &created, None).await;
        assert_eq!(sent(), (vec![4, 10], 11));
        assert_ne!(named, created, "a new ETag for each write");
        let named = write(&grown, &named, None).await;
        assert_eq!(sent(), (vec![], 11));
        let named = write(&first.slice(..1500), &named, None).await;
        assert_eq!(sent(), (vec![1], 2));
        write(&first, &created, None).await;
        assert_eq!(sent(), all(10), "over a value that is not the last written");
        let named = write(&first, &named, Some(1)).await;
        let named = write(&grown, &named, None).await;
        assert_eq!(sent(), all(11), "a value that expires is not kept");
        let refused = store.cas("runs/h", first.clone(), REFUSED, None).await;
        assert_eq!(refused, Ok(Cas::Mismatch));
        let named = write(&first, &named, None).await;
        assert_eq!(sent(), all(10), "forgotten once another store wrote");
        store.delete("runs/h").await.unwrap();
        write(&first, &named, None).await;
        assert_eq!(sent(), all(10), "forgotten once deleted");
        write(&Bytes::new(), &named, None).await;
        assert_eq!(sent(), (vec![0], 1), "an empty value has one part");
    }
}
