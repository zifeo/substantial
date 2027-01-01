//! Atomic transitions on a named business key. See docs/entities.md.
use std::sync::Arc;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::Substantial;
use crate::names::{check_key, check_name};
use crate::store::{Cas, Create, StoreFailure};
use crate::{Error, Result};

const HOT: usize = 32;
const VALUE: usize = 1 << 20;
const RECEIPT: usize = 65536;

/// A family of keys sharing one state type and a pure initial state factory.
pub struct Entity<S> {
    name: String,
    initial: Arc<dyn Fn() -> S + Send + Sync>,
}

/// Define a family. All hosts using this name must agree on the state and commands.
pub fn entity<S>(name: &str, initial: impl Fn() -> S + Send + Sync + 'static) -> Result<Entity<S>> {
    check_key("entity name", name)?;
    Ok(Entity {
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
}

impl Substantial {
    /// Bind a business key without touching the store.
    pub fn entity<S>(&self, definition: &Entity<S>, key: &str) -> Result<EntityRef<S>> {
        // § wsaa51a3v@8hf2p
        check_key("entity key", key)?;
        let prefix = format!("entities/v1/n-{}/k-{key}", definition.name);
        Ok(EntityRef {
            sub: self.clone(),
            head: format!("{prefix}/head"),
            prefix,
            initial: definition.initial.clone(),
            id: None,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    id: String,
    command: String,
    input: Value,
    result: Value,
}

#[derive(Serialize, Deserialize)]
struct Head {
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
        })
    }

    async fn read(&self) -> Result<(Head, Option<String>)> {
        let obj = self
            .sub
            .0
            .store
            .get(&self.head)
            .await
            .map_err(store_error)?;
        let Some(obj) = obj else {
            return Ok((
                Head {
                    revision: 0,
                    state: serde_json::from_slice(&encoded(&(self.initial)(), VALUE)?)?,
                    recent: vec![],
                },
                None,
            ));
        };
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
        Ok((h, Some(obj.etag)))
    }

    /// Project one committed snapshot. A query never creates the entity.
    pub async fn query<R>(&self, read: impl FnOnce(&S) -> R) -> Result<R> {
        // § vdxb2d0qh@8fap1
        let (h, _) = self.read().await?;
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
        let id = self
            .id
            .clone()
            .unwrap_or_else(|| self.sub.ulid(self.sub.now().ms));
        let id = hex::encode(Sha256::digest(id));
        let arg = encoded(&input, RECEIPT)?;
        for _ in 0..64 {
            // § y8tgynm7h@a1e68
            let (mut h, etag) = self.read().await?;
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
            if let Some(r) = previous {
                // § yds1jy3mw@egnxd
                if r.command != name || encoded(&r.input, RECEIPT)? != arg {
                    return Err(Error::InvalidArgument(
                        "request ID already used for another command or input".into(),
                    ));
                }
                return Ok(serde_json::from_value(r.result.clone())?);
            }
            let mut state = serde_json::from_value(h.state)?;
            let result = encoded(&apply(&mut state, &input)?, RECEIPT)?;
            let reply = serde_json::from_slice(&result)?;
            let receipt = Receipt {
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
                        None,
                    )
                    .await
                    .map_err(store_error)?;
            }
            h.recent.push(receipt);
            h.revision += 1;
            let bytes = encoded(&h, 4 << 20)?.into();
            let won = match etag {
                None => matches!(
                    self.sub
                        .0
                        .store
                        .create(&self.head, bytes, None)
                        .await
                        .map_err(store_error)?,
                    Create::Created { .. }
                ),
                Some(tag) => matches!(
                    self.sub
                        .0
                        .store
                        .cas(&self.head, bytes, &tag, None)
                        .await
                        .map_err(store_error)?,
                    Cas::Written { .. }
                ),
            };
            if won {
                return Ok(reply);
            }
        }
        Err(Error::StoreError(
            "entity contention, retry with the same request ID".into(),
        ))
    }
}
