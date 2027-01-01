//! Atomic transitions on a named business key. See docs/entities.md.
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::Substantial;
use crate::names::{check_key, check_name};
use crate::store::{Cas, Create, Object, StoreFailure};
use crate::{Error, Result};

const HOT: usize = 32;
const VALUE: usize = 1 << 20;
const RECEIPT: usize = 65536;

const DAY: i64 = 86_400_000;

/// Idle and retention in whole days. Retention also bounds retries.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Lifetime {
    idle: Option<u32>,
    retention: Option<u32>,
}
impl Lifetime {
    pub const STANDARD: Self = Self {
        idle: Some(30),
        retention: Some(30),
    };
    pub const EPHEMERAL: Self = Self {
        idle: Some(1),
        retention: Some(1),
    };
    pub const PERSISTENT: Self = Self {
        idle: None,
        retention: Some(30),
    };
    pub const FOREVER: Self = Self {
        idle: None,
        retention: None,
    };

    /// Days to keep a workflow's result after it ends.
    pub fn retention(self) -> Option<u32> {
        self.retention
    }

    /// Bound one durable wait by inactivity and, optionally, a fixed deadline.
    pub async fn receive<T: DeserializeOwned + 'static>(
        self,
        context: &crate::Context,
        name: &str,
        deadline: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<T> {
        // § c30h88akm@jh07m
        let mut timeout = self
            .idle
            .map(|n| std::time::Duration::from_secs(u64::from(n) * 86400));
        if let Some(at) = deadline {
            let remaining = (at - context.now().await?)
                .to_std()
                .ok()
                .filter(|d| !d.is_zero())
                .ok_or(Error::WaitTimeout { blocked: None })?;
            timeout = Some(timeout.map_or(remaining, |idle| idle.min(remaining)));
        }
        let receive = context.receive(name);
        match timeout {
            Some(d) => receive.timeout(d).await,
            None => receive.await,
        }
    }

    pub fn new(idle: Option<u32>, retention: u32) -> Result<Self> {
        // § a8nspca1x@a5m75
        if !(1..=36500).contains(&retention)
            || idle.is_some_and(|n| n == 0 || n > 36500 - retention)
        {
            return Err(Error::InvalidArgument(
                "idle plus retention must fit in 36500 days".into(),
            ));
        }
        Ok(Self {
            idle,
            retention: Some(retention),
        })
    }
    fn expiry(self) -> Option<u32> {
        // § wbcq2mqag@jcf0y
        self.idle.zip(self.retention).map(|(a, b)| a + b)
    }
    fn check_window(self, id: &str, now: i64) -> Result<()> {
        // § hq7qdncxv@t9r12
        let Some(days) = self.retention else {
            return Ok(());
        };
        let at = id
            .split_once('/')
            .and_then(|(t, nonce)| {
                if nonce.is_empty()
                    || t.len() > 16
                    || (t.len() > 1 && t.starts_with('0'))
                    || !t.bytes().all(|b| b.is_ascii_digit())
                {
                    return None;
                }
                t.parse::<i64>().ok().filter(|t| *t <= now)
            })
            .ok_or_else(|| Error::InvalidArgument("expected a dated entity request ID".into()))?;
        // § one yds1jy3mw.a@v89t7
        if now.saturating_sub(at) >= i64::from(days) * DAY {
            return Err(Error::RequestExpired);
        }
        Ok(())
    }
}

/// Create once and save with the operation, including across process restarts.
pub fn entity_request_id() -> String {
    // § hq7qdncxv@mkxgj
    let ms = crate::time::now().ms;
    format!("{ms}/{}", crate::plan::ulid(ms))
}

#[derive(Debug)]
pub struct EntitySnapshot<S> {
    pub revision: u64,
    pub value: S,
    pub closed: bool,
}

/// A family of keys sharing one state type and a pure initial state factory.
pub struct Entity<S> {
    lifetime: Lifetime,
    name: String,
    initial: Arc<dyn Fn() -> S + Send + Sync>,
}

/// Define a family. All hosts using this name must agree on the state and commands.
pub fn entity<S>(
    name: &str,
    lifetime: Lifetime,
    initial: impl Fn() -> S + Send + Sync + 'static,
) -> Result<Entity<S>> {
    check_key("entity name", name)?;
    if let Some(n) = lifetime.retention {
        Lifetime::new(lifetime.idle, n)?;
    } else if lifetime.idle.is_some() {
        return Err(Error::InvalidArgument("idle requires retention".into()));
    }
    Ok(Entity {
        lifetime,
        name: name.to_owned(),
        initial: Arc::new(initial),
    })
}

/// A client bound to one business key.
#[derive(Clone)]
pub struct EntityRef<S> {
    sub: Substantial,
    prefix: String,
    head: String,
    initial: Arc<dyn Fn() -> S + Send + Sync>,
    id: Option<String>,
    expected: Option<u64>,
    lifetime: Lifetime,
    cache: Arc<Mutex<Option<(u64, Object)>>>,
    checked: Arc<tokio::sync::OnceCell<()>>,
}

impl Substantial {
    /// Create a retry ID using this client's clock, including in tests.
    pub fn entity_request_id(&self) -> String {
        // § hq7qdncxv@zjt3q
        let now = self.now().ms;
        format!("{now}/{}", self.ulid(now))
    }

    /// Bind a business key without touching the store.
    pub fn entity<S>(&self, definition: &Entity<S>, key: &str) -> Result<EntityRef<S>> {
        // § wsaa51a3v@1dtxa
        check_key("entity key", key)?;
        let prefix = format!("entities/v1/n-{}/k-{key}", definition.name);
        Ok(EntityRef {
            sub: self.clone(),
            head: format!("{prefix}/head"),
            prefix,
            initial: definition.initial.clone(),
            id: None,
            expected: None,
            lifetime: definition.lifetime,
            cache: Arc::default(),
            checked: Arc::default(),
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected: Option<u64>,
    id: String,
    command: String,
    input: Value,
    result: Value,
}

#[derive(Serialize, Deserialize)]
struct Head {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lifetime: Option<Lifetime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    updated: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    closed: bool,
    revision: u64,
    state: Value,
    recent: Vec<Receipt>,
}

fn encoded<T: Serialize + ?Sized>(value: &T, limit: usize) -> Result<Vec<u8>> {
    crate::shared::json::check(value, true).map_err(Error::InvalidArgument)?;
    let bytes =
        serde_jcs::strict::to_vec(&value).map_err(|e| Error::InvalidArgument(e.to_string()))?;
    if bytes.len() > limit {
        return Err(Error::InvalidArgument(format!(
            "entity value exceeds {limit} bytes"
        )));
    }
    Ok(bytes)
}

// serde_json accepts 127 nested containers including the head and receipt wrappers.
fn check_entity_depth(value: &Value, left: u8) -> Result<()> {
    let Some(next) = left.checked_sub(1) else {
        return if value.is_array() || value.is_object() {
            Err(Error::InvalidArgument(
                "entity value nested too deeply".into(),
            ))
        } else {
            Ok(())
        };
    };
    match value {
        Value::Object(m) => m.values().try_for_each(|v| check_entity_depth(v, next)),
        Value::Array(a) => a.iter().try_for_each(|v| check_entity_depth(v, next)),
        _ => Ok(()),
    }
}

fn record<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| Error::LayoutError("invalid entity record".into()))
}

fn store_error(error: StoreFailure) -> Error {
    Error::StoreError(error.message)
}

impl<S: Serialize + DeserializeOwned> EntityRef<S> {
    /// Supply the same ID on every retry, including after restarting the client.
    pub fn with_id(&self, id: &str) -> Result<Self> {
        if id.is_empty() {
            return Err(Error::InvalidArgument(
                "expected a nonempty request ID".into(),
            ));
        }
        Ok(Self {
            sub: self.sub.clone(),
            prefix: self.prefix.clone(),
            head: self.head.clone(),
            initial: self.initial.clone(),
            id: Some(id.into()),
            expected: self.expected,
            lifetime: self.lifetime,
            cache: self.cache.clone(),
            checked: self.checked.clone(),
        })
    }

    /// Apply only to this revision, even if another writer intervenes.
    pub fn if_revision(&self, expected: u64) -> Result<Self> {
        if expected > (1 << 53) - 1 {
            return Err(Error::InvalidArgument("invalid entity revision".into()));
        }
        Ok(Self {
            sub: self.sub.clone(),
            prefix: self.prefix.clone(),
            head: self.head.clone(),
            initial: self.initial.clone(),
            id: self.id.clone(),
            expected: Some(expected),
            lifetime: self.lifetime,
            cache: self.cache.clone(),
            checked: self.checked.clone(),
        })
    }
    fn idle(&self, h: &Head, now: i64) -> bool {
        // § wbcq2mqag@00k1e
        self.lifetime
            .idle
            .zip(h.updated)
            .is_some_and(|(n, t)| now.saturating_sub(t) >= i64::from(n) * DAY)
    }

    async fn ensure_expiry(&self) -> Result<()> {
        if let Some(n) = self.lifetime.retention {
            self.checked
                .get_or_try_init(|| async {
                    let mut required = vec![n];
                    required.extend(self.lifetime.expiry());
                    self.sub.0.store.check_expiry(&required).await
                })
                .await?;
        }
        Ok(())
    }

    /// Fence writers that began before the idle deadline before reporting closure.
    async fn seal_idle(&self, h: &mut Head, etag: Option<&str>) -> Result<bool> {
        // § wbcq2mqag@jsrv4
        if !h.closed
            && self.idle(h, self.sub.now().ms)
            && let Some(tag) = etag
        {
            self.ensure_expiry().await?;
            h.closed = true;
            if let (Some(at), Some(days)) = (h.updated, self.lifetime.idle) {
                h.updated = Some(at.saturating_add(i64::from(days) * DAY));
            }
            let bytes = encoded(h, 4 << 20)?;
            let sealed = self
                .sub
                .0
                .store
                .cas(&self.head, bytes.into(), tag, self.lifetime.retention)
                .await
                .map_err(store_error)?;
            return Ok(matches!(sealed, Cas::Written { .. }));
        }
        Ok(true)
    }

    pub async fn snapshot(&self) -> Result<EntitySnapshot<S>> {
        // § vdxb2d0qh@capeg
        for _ in 0..64 {
            let (mut h, etag) = self.read(None).await?;
            // § sk2fjszdq@keca9
            if self.seal_idle(&mut h, etag.as_deref()).await? {
                return Ok(EntitySnapshot {
                    closed: h.closed,
                    revision: h.revision,
                    value: serde_json::from_value(h.state)?,
                });
            }
        }
        Err(Error::StoreError(
            "entity contention, retry snapshot".into(),
        ))
    }
    pub async fn close(&self) -> Result<()> {
        self.apply_command("$close", (), |_, _| Ok(())).await
    }
    async fn read(&self, expected: Option<u64>) -> Result<(Head, Option<String>)> {
        // § vdxb2d0qh@ayadb
        let hint = self
            .cache
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(rev, _)| Some(*rev) == expected)
            .map(|(_, obj)| obj.clone());
        let obj = if hint.is_some() {
            hint
        } else {
            self.sub
                .0
                .store
                .get(&self.head)
                .await
                .map_err(store_error)?
        };
        let initial = || -> Result<Head> {
            Ok(Head {
                revision: 0,
                lifetime: None,
                closed: false,
                updated: None,
                state: serde_json::from_slice(&encoded(&(self.initial)(), VALUE)?)?,
                recent: vec![],
            })
        };
        let Some(obj) = obj else {
            return Ok((initial()?, None));
        };
        // § end vdxb2d0qh
        let h: Head = record(&obj.bytes)?;
        if h.revision == 0
            || h.revision > (1 << 53) - 1
            || h.recent.len() as u64 != h.revision.min(HOT as u64)
            || h.recent
                .iter()
                .enumerate()
                .any(|(i, r)| h.recent[..i].iter().any(|other| other.id == r.id))
        {
            return Err(Error::LayoutError("invalid entity record".into()));
        }
        // § wbcq2mqag@52x0z
        if h.lifetime.unwrap_or(Lifetime::FOREVER) != self.lifetime {
            return Err(Error::InvalidArgument("entity lifetime mismatch".into()));
        }
        if self.lifetime.retention.is_some() && h.updated.is_none() {
            return Err(Error::LayoutError("invalid entity timestamp".into()));
        }
        let keep = if h.closed {
            self.lifetime.retention
        } else {
            self.lifetime.expiry()
        };
        if let (Some(at), Some(days)) = (h.updated, keep)
            && self.sub.now().ms.saturating_sub(at) >= i64::from(days) * DAY
        {
            // Keep the old ETag until collection so replacement still requires CAS.
            return Ok((initial()?, Some(obj.etag)));
        }
        if self.lifetime == Lifetime::FOREVER {
            *self.cache.lock().unwrap() = Some((h.revision, obj.clone()))
        }
        Ok((h, Some(obj.etag)))
    }

    /// Project one committed snapshot. A query never creates the entity.
    pub async fn query<R>(&self, read: impl FnOnce(&S) -> R) -> Result<R> {
        // § vdxb2d0qh@rfk39
        let (h, _) = self.read(None).await?;
        // § one sk2fjszdq@zw36s
        Ok(read(&serde_json::from_value(h.state)?))
    }

    /// Apply a synchronous, side-effect-free command. Its calculation may be repeated
    /// on contention. A returned error commits nothing.
    pub async fn command<I: Serialize, R: Serialize + DeserializeOwned>(
        &self,
        name: &str,
        input: I,
        apply: impl Fn(&mut S, &I) -> Result<R>,
    ) -> Result<R> {
        check_name("entity method", name)?;
        self.apply_command(name, input, apply).await
    }
    async fn apply_command<I: Serialize, R: Serialize + DeserializeOwned>(
        &self,
        name: &str,
        input: I,
        apply: impl Fn(&mut S, &I) -> Result<R>,
    ) -> Result<R> {
        let token = self
            .id
            .clone()
            .unwrap_or_else(|| self.sub.entity_request_id());
        self.lifetime.check_window(&token, self.sub.now().ms)?;
        let days = self.lifetime.retention;
        self.ensure_expiry().await?;
        let id = hex::encode(Sha256::digest(&token));
        let arg = encoded(&input, RECEIPT)?;
        for attempt in 0..64 {
            // § y8tgynm7h@vn318
            let (mut h, etag) = self
                .read(if attempt == 0 { self.expected } else { None })
                .await?;
            if !self.seal_idle(&mut h, etag.as_deref()).await? {
                continue;
            }
            let mut previous = h.recent.iter().find(|r| r.id == id);
            let archived: Receipt;
            if previous.is_none()
                && h.revision > HOT as u64
                && let Some(obj) = self
                    .sub
                    .0
                    .store
                    .get(&format!("{}/r-{id}", self.prefix))
                    .await
                    .map_err(store_error)?
            {
                archived = record(&obj.bytes)?;
                if archived.id != id {
                    return Err(Error::LayoutError("invalid entity receipt".into()));
                }
                previous = Some(&archived);
            }
            // § sk2fjszdq@wcy8v
            // § one ew6qe0x4m.a@8ah3t
            // silcrow:follow
            Lifetime::check_window(self.lifetime, &token, self.sub.now().ms)?;
            // § ew6qe0x4m@a4sf8
            if let Some(r) = previous {
                // § yds1jy3mw@g2teq
                // § one yds1jy3mw.b@xfx6q
                if r.expected != self.expected {
                    return Err(Error::InvalidArgument(
                        "request ID already used with another revision".into(),
                    ));
                }
                if r.command != name || encoded(&r.input, RECEIPT)? != arg {
                    return Err(Error::InvalidArgument(
                        "request ID already used for another command or input".into(),
                    ));
                }
                return Ok(serde_json::from_value(r.result.clone())?);
            }
            if let Some(expected) = self.expected
                && h.revision != expected
            {
                return Err(Error::RevisionConflict {
                    expected,
                    actual: h.revision,
                });
            }
            // § end ew6qe0x4m
            if h.closed {
                return Err(Error::EntityClosed);
            }
            h.closed = name == "$close";
            // § end sk2fjszdq
            let mut state = serde_json::from_value(h.state)?;
            let result = match apply(&mut state, &input).and_then(|v| encoded(&v, RECEIPT)) {
                Err(error) if attempt == 0 && self.expected.is_some() && days.is_none() => {
                    if self.read(None).await?.1 != etag {
                        continue;
                    }
                    return Err(error);
                }
                other => other?,
            };
            let reply = serde_json::from_slice(&result)?;
            // § one ew6qe0x4m@hwx32
            let receipt = Receipt {
                expected: self.expected,
                id: id.clone(),
                command: name.into(),
                input: serde_json::from_slice(&arg)?,
                result: serde_json::from_slice(&result)?,
            };
            encoded(&receipt, RECEIPT)?;
            h.state = serde_json::from_slice(&encoded(&state, VALUE)?)?;
            check_entity_depth(&h.state, 126)?;
            check_entity_depth(&receipt.input, 124)?;
            check_entity_depth(&receipt.result, 124)?;
            if h.recent.len() == HOT {
                // Archive only previously committed replies, before evicting them.
                let old = h.recent.remove(0);
                check_key("request ID", &old.id)?;
                self.sub
                    .0
                    .store
                    .create(
                        &format!("{}/r-{}", self.prefix, old.id),
                        encoded(&old, RECEIPT)?.into(),
                        days,
                    )
                    .await
                    .map_err(store_error)?;
            }
            h.recent.push(receipt);
            // § wbcq2mqag@4bcps
            h.revision += 1;
            if h.revision >= 1 << 53 {
                return Err(Error::InvalidArgument("entity revision exhausted".into()));
            }
            if days.is_some() {
                let now = self.sub.now().ms;
                if self.idle(&h, now) {
                    continue;
                }
                self.lifetime.check_window(&token, now)?;
                h.lifetime = Some(self.lifetime);
                h.updated = Some(now);
            }
            let bytes: bytes::Bytes = encoded(&h, 4 << 20)?.into();
            let ttl = if h.closed {
                days
            } else {
                self.lifetime.expiry()
            };
            let store = &self.sub.0.store;
            // § end wbcq2mqag
            // § end y8tgynm7h
            // § one wbcq2mqag@njata, y8tgynm7h@rbrw4
            let written = match etag {
                None => match store
                    .create(&self.head, bytes.clone(), ttl)
                    .await
                    .map_err(store_error)?
                {
                    Create::Created { etag } => Some(etag),
                    Create::Exists => None,
                },
                Some(tag) => match store
                    .cas(&self.head, bytes.clone(), &tag, ttl)
                    .await
                    .map_err(store_error)?
                {
                    Cas::Written { etag } => Some(etag),
                    Cas::Mismatch => None,
                },
            };
            // § one wbcq2mqag@qf5pj, y8tgynm7h@dn0rf
            if let Some(etag) = written {
                if days.is_none() {
                    *self.cache.lock().unwrap() = Some((h.revision, Object { bytes, etag }))
                }
                return Ok(reply);
            }
            *self.cache.lock().unwrap() = None;
        }
        Err(Error::StoreError(
            "entity contention, retry with the same request ID".into(),
        ))
    }
}
