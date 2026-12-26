//! Store adapters and the store contract (I-26).

pub(crate) mod attempts;
#[cfg(feature = "s3")]
mod b3;
mod credentials;
mod fs;
#[cfg(any(feature = "redis", feature = "sqlite", feature = "postgres"))]
pub(crate) mod kept;
mod memory;
mod names;
mod redis;
pub(crate) mod retry;
#[cfg(feature = "s3")]
mod s3;
mod sql;
#[cfg(any(feature = "redis", feature = "sqlite", feature = "postgres"))]
mod waiting;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;

pub use credentials::{Credentials, Keys, Password};
pub use fs::FsStore;
pub use memory::{Clock, MemoryStore};
#[cfg(feature = "redis")]
pub use redis::RedisStore;
pub use redis::{RedisLocation, Topology};
#[cfg(feature = "s3")]
pub use s3::{S3Location, S3Store};
pub use sql::PostgresLocation;
#[cfg(feature = "postgres")]
pub use sql::PostgresStore;
#[cfg(feature = "sqlite")]
pub use sql::SqliteStore;

use crate::error::{Error, Result};
use crate::proto::boundary::v1::{self as b, op_result, store_op};
use crate::settings::StoreRetry;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capabilities {
    pub wait: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Create {
    /// With the ETag of the value written, which a later `cas` names.
    Created {
        etag: String,
    },
    Exists,
}

/// A key's value and its ETag, which a later `cas` names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub bytes: Bytes,
    pub etag: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cas {
    Written {
        etag: String,
    },
    /// The key's value is not the one named, or there is none.
    Mismatch,
}

/// The longest expiry a write may carry, 100 years of days.
pub const EXPIRY_MAX_DAYS: u32 = 36_500;
pub const DAY_MS: u64 = 86_400_000;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Listing {
    pub keys: Vec<String>,
    pub etag: Option<String>,
    /// The values the answer carried, by key, as a `get` of each would read them: only for a
    /// listing that asked for them (`ListWait::inline`), on a store that can, and never all of
    /// them for sure.
    pub inline: BTreeMap<String, Object>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListWait {
    pub etag: Option<String>,
    pub seconds: u32,
    /// Asks the answer to carry the values of the keys it lists, which a store that cannot leaves
    /// out.
    pub inline: bool,
    /// Of a listing of one key, its prefix: waits for its end, a write that gave it an expiry or
    /// its removal, rather than for any write. A store that cannot tell answers at any write.
    pub ending: bool,
}

/// The longest a waiting listing is held.
pub(crate) const MAX_WAIT_SECONDS: u32 = 20;

/// What a listing of a key alone answered: its etag, and the key's value when the answer carried
/// it.
pub(crate) struct Changed {
    pub(crate) etag: String,
    pub(crate) value: Option<Object>,
}

/// The etag of a listing of `key` alone, waited on until it differs from `etag` or for
/// `MAX_WAIT_SECONDS`, and answered at once without one, with the key's value when the store
/// inlined it. The etag changes with each rewrite of the key, which the wait sees; `ending`, the
/// listing asks to wait for the key's end: a wait on a chain's head sees its end as it lands, and
/// each commit before it on a store that cannot tell them apart, in one request per
/// `MAX_WAIT_SECONDS`.
pub(crate) async fn listing_changed(
    store: &dyn Store,
    key: &str,
    etag: Option<String>,
    ending: bool,
) -> Result<Changed, StoreFailure> {
    let seconds = if etag.is_some() { MAX_WAIT_SECONDS } else { 0 };
    let wait = ListWait {
        etag,
        seconds,
        inline: true,
        ending,
    };
    let mut page = store.list(key, None, 1, Some(wait)).await?;
    let etag = page
        .etag
        .ok_or_else(|| StoreFailure::new("a waiting listing answered without a listing etag"))?;
    Ok(Changed {
        etag,
        value: page.inline.remove(key),
    })
}

/// The store failed after the adapter's own retries.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("store failure: {message}")]
pub struct StoreFailure {
    pub message: String,
}

impl StoreFailure {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, StoreFailure>> + Send + 'a>>;

/// The six operations of the store contract, the only ones Substantial performs on a store: the
/// expiry in whole days is part of every write.
///
/// The futures are boxed so that a store can be chosen at run time (`Arc<dyn Store>`), which
/// `async fn` in a trait does not allow.
pub trait Store: Send + Sync {
    // § karttrcdb@rh87w
    fn capabilities(&self) -> Capabilities;
    /// Connects, failing with `ConfigError` on a store the adapter cannot use; the operations
    /// connect too when it was not called.
    fn open(&self) -> BoxFuture<'_, Result<()>>;
    /// Atomic and exclusive: of concurrent creates of a key, exactly one gets `Created`.
    fn create<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        expiry: Option<u32>,
    ) -> StoreFuture<'a, Create>;
    /// Replaces the value whose ETag is `etag`, atomically with every other operation on `key`.
    // § one kkad6aqxp@97fk4
    fn cas<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a str,
        expiry: Option<u32>,
    ) -> StoreFuture<'a, Cas>;
    fn get<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Option<Object>>;
    /// Keys under `prefix` and after `start_after`, in byte order of the full key, at most `max_keys`.
    fn list<'a>(
        &'a self,
        prefix: &'a str,
        start_after: Option<&'a str>,
        max_keys: u32,
        wait: Option<ListWait>,
    ) -> StoreFuture<'a, Listing>;
    /// Removes a key; deleting a missing key succeeds.
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()>;
    /// Fails with `ConfigError` unless the store expires a key written with each of `days`.
    fn check_expiry<'a>(&'a self, days: &'a [u32]) -> BoxFuture<'a, Result<()>>;
}

/// Refuses an expiry outside 1 to `EXPIRY_MAX_DAYS` days, which no store could keep.
pub(crate) fn check_days(expiry: Option<u32>) -> Result<(), String> {
    // § r4rsq6spn.c@zbsq1
    match expiry {
        Some(d) if d == 0 || d > EXPIRY_MAX_DAYS => Err(format!(
            "an expiry of {d} days is outside 1 to {EXPIRY_MAX_DAYS}"
        )),
        _ => Ok(()),
    }
}

/// `check_days` for every expiry of `days`, as `ConfigError`.
pub(crate) fn check_all_days(days: &[u32]) -> Result<()> {
    days.iter()
        .try_for_each(|d| check_days(Some(*d)))
        .map_err(Error::ConfigError)
}

/// The ETag of the stores that make their own: the hex of the first 16 bytes of the SHA-256 of
/// the value.
pub(crate) fn digest_etag(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(&Sha256::digest(bytes)[..16])
}

/// Opens the adapter a URL names (I-16); the scheme alone picks it, nothing is detected.
// § x2qrbh9jk@3qdhs
pub fn open(url: &str, credentials: &Credentials, retry: StoreRetry) -> Result<Arc<dyn Store>> {
    // § e9ern38bz@ehp43
    retry.validate()?;
    if let Some(ns) = url.strip_prefix("memory://") {
        refuse_query(url, ns)?;
        credentials.refuse(url)?;
        return Ok(Arc::new(MemoryStore::open(ns)?));
    }
    if let Some(rest) = url.strip_prefix("file:") {
        let path = rest.strip_prefix("//").unwrap_or(rest);
        refuse_query(url, path)?;
        if path.starts_with('~') {
            return Err(Error::ConfigError(format!(
                "{url:?}: give an absolute or relative path, ~ is not expanded"
            )));
        }
        credentials.refuse(url)?;
        return Ok(Arc::new(FsStore::open(path, retry)?));
    }
    let schemes = ["s3://", "s3+http://", "b3://", "b3+http://"];
    if schemes.iter().any(|scheme| url.starts_with(scheme)) {
        return open_s3(url, credentials, retry);
    }
    if redis::SCHEMES
        .iter()
        .any(|(scheme, ..)| url.starts_with(&format!("{scheme}://")))
    {
        return redis::open(url, credentials, retry);
    }
    if url.starts_with("sqlite:") {
        return sql::open_sqlite(url, credentials, retry);
    }
    if url.starts_with("postgres://") {
        return sql::open_postgres(url, credentials, retry);
    }
    if url.starts_with("mysql://") {
        return Err(Error::ConfigError(format!(
            "mysql:// stores are not available in this host yet; {SUPPORTED}"
        )));
    }
    // § e9ern38bz.a@tw61h
    Err(Error::ConfigError(format!(
        "unknown scheme in {url:?}; {SUPPORTED}"
    )))
    // § end e9ern38bz.a
}

#[cfg(feature = "s3")]
fn open_s3(url: &str, credentials: &Credentials, retry: StoreRetry) -> Result<Arc<dyn Store>> {
    let location = S3Location::parse(url)?;
    Ok(Arc::new(S3Store::open(location, credentials, retry)?))
}

#[cfg(not(feature = "s3"))]
fn open_s3(url: &str, _: &Credentials, _: StoreRetry) -> Result<Arc<dyn Store>> {
    Err(Error::ConfigError(format!(
        "{url:?}: substantial was built without the s3 feature, which s3:// and b3:// stores \
         need; it is a default feature"
    )))
}

const SUPPORTED: &str = "the supported schemes are memory://, file:, s3://, s3+http://, b3://, \
     b3+http://, redis://, rediss://, redis+sentinel://, rediss+sentinel://, redis+cluster://, \
     rediss+cluster://, sqlite: and postgres://";

fn refuse_query(url: &str, rest: &str) -> Result<()> {
    // § e9ern38bz.b@9y53p
    if rest.contains('?') {
        return Err(Error::ConfigError(format!(
            "{url:?} takes no query parameters"
        )));
    }
    if rest.is_empty() {
        return Err(Error::ConfigError(format!("{url:?} names no namespace")));
    }
    Ok(())
}

/// Performs one `StoreOp` of the core and answers with its `OpResult`.
pub(crate) async fn perform(store: &dyn Store, op: b::StoreOp) -> b::OpResult {
    // § zemxe46k3.a@xx0ka
    let (result, attempts) = attempts::measured(perform_once(store, op)).await;
    b::OpResult {
        result: Some(result),
        attempts,
    }
}

async fn perform_once(store: &dyn Store, op: b::StoreOp) -> op_result::Result {
    let failed =
        |e: StoreFailure| op_result::Result::Failed(b::StoreFailure { message: e.message });
    let empty = b::Empty {};
    match op.op {
        Some(store_op::Op::Create(c)) => {
            match store.create(&c.key, c.bytes.into(), c.expiry_days).await {
                Ok(Create::Created { etag }) => {
                    op_result::Result::Created(op_result::Written { etag })
                }
                Ok(Create::Exists) => op_result::Result::Exists(empty),
                Err(e) => failed(e),
            }
        }
        Some(store_op::Op::Cas(c)) => {
            match store
                .cas(&c.key, c.bytes.into(), &c.etag, c.expiry_days)
                .await
            {
                Ok(Cas::Written { etag }) => {
                    op_result::Result::Written(op_result::Written { etag })
                }
                Ok(Cas::Mismatch) => op_result::Result::Mismatch(empty),
                Err(e) => failed(e),
            }
        }
        Some(store_op::Op::Get(key)) => match store.get(&key).await {
            Ok(Some(object)) => op_result::Result::Object(op_result::Object {
                bytes: object.bytes.to_vec(),
                etag: object.etag,
            }),
            Ok(None) => op_result::Result::Missing(empty),
            Err(e) => failed(e),
        },
        Some(store_op::Op::List(l)) => {
            let wait = l.wait.map(|w| ListWait {
                etag: w.etag,
                seconds: w.seconds,
                inline: false,
                ending: false,
            });
            match store
                .list(&l.prefix, l.start_after.as_deref(), l.max_keys, wait)
                .await
            {
                Ok(listing) => op_result::Result::Listing(op_result::Listing {
                    keys: listing.keys,
                    etag: listing.etag,
                }),
                Err(e) => failed(e),
            }
        }
        Some(store_op::Op::Delete(key)) => match store.delete(&key).await {
            Ok(()) => op_result::Result::Deleted(empty),
            Err(e) => failed(e),
        },
        None => failed(StoreFailure::new("empty store op from the core")),
    }
}

/// Keeps the keys of a sorted run that lie under `prefix` and after `start_after`, up to `max_keys`.
pub(crate) fn in_range<'a>(
    keys: impl Iterator<Item = &'a String>,
    prefix: &str,
    start_after: Option<&str>,
    max_keys: u32,
) -> Vec<String> {
    // § dfd6vt90h.b@vntz7
    keys.filter(|k| k.starts_with(prefix) && start_after.is_none_or(|s| k.as_str() > s))
        .take(max_keys as usize)
        .cloned()
        .collect()
}

pub(crate) fn refuse_wait(wait: &Option<ListWait>) -> Result<(), StoreFailure> {
    match wait {
        Some(_) => Err(StoreFailure::new("this store cannot wait on a listing")),
        None => Ok(()),
    }
}
