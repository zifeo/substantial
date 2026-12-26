//! The Postgres adapter, over tokio-postgres.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinHandle;
use tokio_postgres::Row;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;

use super::PostgresLocation;
use super::connect::{Connection, Connector, Failure, Lease, Pool, SQL, describe, refused};
use super::store::{ATTEMPT_TIMEOUT, Database, Listed, Parts, SqlStore, check_version};
use crate::error::Result;
use crate::settings::StoreRetry;
use crate::store::Object;
use crate::store::credentials::Credentials;
use crate::store::retry::{Failed, Fault};
use crate::store::waiting::{CONNECT_TIMEOUT, Subscription, Watch};

/// A subscription is checked this often.
const PING_EVERY: Duration = Duration::from_secs(10);
/// Postgres refuses a payload of 8000 bytes or more.
const PAYLOAD_BYTES: usize = 7999;

/// `postgres://`: the objects of the namespace `<ns>` are the rows of that `ns` in the tables of
/// the schema `substantial`. `store_retry` is the only retry.
pub type PostgresStore = SqlStore<Postgres>;

pub struct Postgres {
    connector: Connector,
    pool: Pool,
    /// Set once the tables were found or made, and checked.
    tables: OnceCell<()>,
    subscription: Subscription,
    retry: StoreRetry,
    told: Mutex<Told>,
}

/// The keys written whose listings are not notified yet, and the task that notifies them.
#[derive(Default)]
struct Told {
    keys: BTreeSet<String>,
    telling: Option<JoinHandle<()>>,
}

type Args = Vec<Box<dyn ToSql + Send + Sync>>;

impl SqlStore<Postgres> {
    pub fn open(
        location: PostgresLocation,
        credentials: &Credentials,
        retry: StoreRetry,
    ) -> Result<Self> {
        let auth = credentials.postgres()?;
        let digest = hex::encode(Sha256::digest(&location.namespace));
        let database = Postgres {
            // One connection listens.
            // § one x2qrbh9jk.b@zq91d
            pool: Pool::new(location.connections - 1),
            connector: Connector::new(location, auth)?,
            tables: OnceCell::new(),
            subscription: Subscription::new(format!("substantial_{}", &digest[..32])),
            retry,
            told: Mutex::default(),
        };
        SqlStore::new(database, retry)
    }
}

/// Creates the tables where they are missing, and checks their version.
async fn prepare(conn: &mut Connection, place: &str) -> Result<(), Failure> {
    // § xe9hw90a2@bxa8t
    let made = async {
        if !conn.flag("exists", &[]).await? {
            let tx = conn.client.transaction().await?;
            tx.batch_execute(&SQL["lock"]).await?;
            let exists: bool = tx.query_one(&SQL["exists"], &[]).await?.try_get(0)?;
            if !exists {
                tx.batch_execute(&SQL["schema"]).await?;
            }
            tx.commit().await?;
        }
        let version: i32 = conn.query("version", &[]).await?[0].try_get(0)?;
        Ok::<_, tokio_postgres::Error>(version)
    };
    match made.await {
        Ok(version) => check_version(place, version.into()).map_err(Failure::Config),
        // § one xe9hw90a2.a@p3n0e
        Err(e) if e.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) => {
            Err(Failure::Config(format!(
                "{place} has no tables this role may use ({}). Run these statements as a role \
                 that may create them, then grant this role USAGE on the schema and SELECT, \
                 INSERT, UPDATE and DELETE on its tables:\n{}",
                describe(&e),
                SQL["schema"]
            )))
        }
        Err(e) => Err(Failure::Postgres(e)),
    }
}

impl Postgres {
    fn place(&self) -> &str {
        &self.connector.place
    }

    fn namespace(&self) -> &str {
        &self.connector.location.namespace
    }

    /// A write that failed once sent is `Ambiguous`, as its commit may stand, and anything else
    /// `Transient`, a refusal excepted.
    fn classify(&self, what: &str, write: bool, failure: Failure) -> Failed {
        let e = match failure {
            Failure::Fault(fault) => return Failed::Fault(fault),
            // Of a server that passed the checks at open, it is a failover in progress.
            Failure::Config(m) if self.tables.initialized() => {
                return Fault::Transient(format!("{what}: {m}")).into();
            }
            Failure::Config(m) => return Failed::Config(m),
            Failure::Provider(m) => return Fault::Permanent(format!("{what}: {m}")).into(),
            Failure::Postgres(e) => e,
        };
        let text = format!("{what}: {}", describe(&e));
        match () {
            () if refused(&e) => Fault::Permanent(text),
            () if write => Fault::Ambiguous(text),
            () => Fault::Transient(text),
        }
        .into()
    }

    async fn within<T>(
        &self,
        what: &str,
        write: bool,
        op: impl Future<Output = Result<T, Failure>>,
    ) -> Result<T, Failed> {
        match tokio::time::timeout(ATTEMPT_TIMEOUT, op).await {
            Ok(done) => done.map_err(|e| self.classify(what, write, e)),
            Err(_) => {
                let text = format!("{what}: no answer within {} s", ATTEMPT_TIMEOUT.as_secs());
                Err(match write {
                    true => Fault::Ambiguous(text),
                    false => Fault::Transient(text),
                }
                .into())
            }
        }
    }

    /// A connection to a database whose tables were checked.
    async fn lease(&self, what: &str) -> Result<Lease, Failed> {
        let lease = async {
            let mut lease = self.pool.lease(&self.connector).await?;
            let prepare = prepare(&mut lease.conn, self.place());
            self.tables.get_or_try_init(|| prepare).await?;
            Ok(lease)
        };
        self.within(what, false, lease).await
    }

    /// The rows the statement `name` answers to a read.
    async fn read(
        &self,
        what: &str,
        name: &'static str,
        args: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Failed> {
        let mut lease = self.lease(what).await?;
        let read = async { Ok(lease.conn.query(name, args).await?) };
        let rows = self.within(what, false, read).await?;
        self.pool.keep(lease);
        Ok(rows)
    }

    /// The rows the write `name` answers, once its commit waited for the standby to the end.
    async fn replicated(
        &self,
        conn: &mut Connection,
        name: &'static str,
        args: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Failure> {
        if !self.connector.location.standby {
            return Ok(conn.query(name, args).await?);
        }
        // § fzk991nvt.d@j755c
        conn.warning();
        let rows = conn.query(name, args).await?;
        if !conn.flag("synchronous", &[]).await? {
            let why = format!("{} names no synchronous standby any more", self.place());
            return Err(Fault::Ambiguous(why).into());
        }
        if let Some(warning) = conn.warning() {
            let why = format!(
                "{} stopped waiting for its standby: {warning}",
                self.place()
            );
            return Err(Fault::Ambiguous(why).into());
        }
        Ok(rows)
    }

    /// Returns once the standby has every commit `conn` saw.
    async fn fence(&self, conn: &mut Connection) -> Result<(), Failure> {
        // § fzk991nvt.c@ffjgw
        if self.connector.location.standby {
            // silcrow:follow
            self.replicated(conn, "fence", &[]).await?;
        }
        Ok(())
    }

    /// A write of `key` in the statement `name`, so one transaction, whether it changed it.
    async fn change(
        self: &Arc<Self>,
        name: &'static str,
        key: &str,
        args: Args,
    ) -> Result<bool, Failed> {
        let what = format!("{name} {key}");
        let mut lease = self.lease(&what).await?;
        let (postgres, key) = (self.clone(), key.to_owned());
        // A task of its own: a write sent may commit once its caller is gone, and the listings
        // that wait on its key are told after it did.
        let writing = tokio::spawn(async move {
            // § fzk991nvt@j2gsv
            let write = async {
                let namespace = postgres.namespace();
                let mut all: Vec<&(dyn ToSql + Sync)> = vec![&namespace, &key];
                all.extend(args.iter().map(|arg| &**arg as &(dyn ToSql + Sync)));
                // silcrow:follow
                let rows = Postgres::replicated(&postgres, &mut lease.conn, name, &all).await?;
                let changed: bool = rows[0].try_get(0)?;
                if !changed {
                    // It wrote nothing, so waited for nothing, and what it found may be a write
                    // whose own wait was cut short.
                    // silcrow:follow
                    Postgres::fence(&postgres, &mut lease.conn).await?;
                }
                Ok(changed)
            };
            let done = postgres.within(&what, true, write).await;
            // § end fzk991nvt
            if done.is_ok() {
                postgres.pool.keep(lease);
            }
            // An ambiguous one may have committed.
            if matches!(done, Ok(true) | Err(Failed::Fault(Fault::Ambiguous(_)))) {
                postgres.tell(key);
            }
            done
        });
        match writing.await {
            Ok(done) => done,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(Fault::Ambiguous(format!("the write was stopped: {e}")).into()),
        }
    }

    /// Notifies the listings that wait on `key`, with the keys written while it notified the last
    /// ones.
    fn tell(self: &Arc<Self>, key: String) {
        let mut told = self.told.lock().expect("never poisoned");
        told.keys.insert(key);
        if told.telling.as_ref().is_none_or(JoinHandle::is_finished) {
            told.telling = Some(tokio::spawn(notify(self.clone())));
        }
    }

    async fn notify(&self, payloads: Vec<String>) -> Result<(), Failed> {
        let args: [&(dyn ToSql + Sync); 2] = [&self.subscription.channel, &payloads];
        self.read("notify", "notify", &args).await?;
        Ok(())
    }

    /// Listens on the namespace's channel until the connection is lost, with why it was. The
    /// listings may wait once a notification came back: a pooler that shares a session between
    /// clients takes the `LISTEN` and delivers nothing.
    async fn listen(&self) -> Result<std::convert::Infallible, Failed> {
        let (heard, mut hears) = unbounded_channel();
        let subscribe = async {
            let conn = self.connector.connect(Some(heard)).await?;
            let listen = format!("LISTEN \"{}\"", self.subscription.channel);
            conn.client.batch_execute(&listen).await?;
            Ok(conn)
        };
        let conn = match tokio::time::timeout(2 * CONNECT_TIMEOUT, subscribe).await {
            Ok(subscribed) => subscribed.map_err(|e| match e {
                Failure::Config(m) => Failed::Config(m),
                e => self.classify("listen", false, e),
            })?,
            Err(_) => return Err(Fault::Transient("no answer to LISTEN".into()).into()),
        };
        self.notify(vec![String::new()]).await?;
        let lost = || Failed::from(Fault::Transient("the listening connection was lost".into()));
        let Ok(first) = tokio::time::timeout(CONNECT_TIMEOUT, hears.recv()).await else {
            // § wg77e5gqn.b@77nr1
            return Err(Failed::Config(format!(
                "{} delivered no notification in {} s: a pooler that shares a session between \
                 clients, as PgBouncer in transaction mode, cannot; pool by session, or connect \
                 to Postgres itself",
                self.place(),
                CONNECT_TIMEOUT.as_secs()
            )));
        };
        first.ok_or_else(lost)?;
        self.subscription.subscribed();
        // § wg77e5gqn.a@x7cat
        loop {
            match tokio::time::timeout(PING_EVERY, hears.recv()).await {
                Ok(Some(payload)) => {
                    for key in payload.split('\n') {
                        self.subscription.waiters.wake(Some(key));
                    }
                }
                Ok(None) => return Err(lost()),
                Err(_) => {
                    let ping = tokio::time::timeout(PING_EVERY, conn.client.check_connection());
                    if !matches!(ping.await, Ok(Ok(()))) {
                        return Err(lost());
                    }
                }
            }
        }
    }
}

/// Notifies the keys told, those told meanwhile together, until none is left.
async fn notify(postgres: Arc<Postgres>) {
    // § wg77e5gqn@8xx57
    loop {
        let keys = {
            let mut told = postgres.told.lock().expect("never poisoned");
            if told.keys.is_empty() {
                told.telling = None;
                return;
            }
            std::mem::take(&mut told.keys)
        };
        // silcrow:follow
        if let Err(e) = Postgres::notify(&postgres, payloads(&keys)).await {
            // The listings waiting on them list again at the end of their wait.
            tracing::debug!("{keys:?} not notified: {}", e.fault());
        }
    }
}

/// `keys` one per line, in as few payloads as Postgres takes.
fn payloads(keys: &BTreeSet<String>) -> Vec<String> {
    let mut payloads: Vec<String> = Vec::new();
    for key in keys {
        match payloads.last_mut() {
            Some(payload) if payload.len() + 1 + key.len() <= PAYLOAD_BYTES => {
                payload.push('\n');
                payload.push_str(key);
            }
            _ => payloads.push(key.clone()),
        }
    }
    payloads
}

/// A part of a value as a `bytea`.
#[derive(Debug)]
struct Part(Bytes);

impl ToSql for Part {
    fn to_sql(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        self.0.as_ref().to_sql(ty, out)
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        <&[u8] as ToSql>::accepts(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

fn number(n: usize) -> i32 {
    i32::try_from(n).expect("a value of less than 2 TiB")
}

impl Database for Postgres {
    async fn connect(self: &Arc<Self>) -> Result<(), Failed> {
        let lease = self.lease("connect").await?;
        self.pool.keep(lease);
        self.watch("").await?;
        Ok(())
    }

    async fn write(
        self: &Arc<Self>,
        key: &str,
        parts: Parts,
        etag: &str,
        expiry: Option<u32>,
        named: Option<&str>,
    ) -> Result<bool, Failed> {
        let (numbers, data): (Vec<i32>, Vec<Part>) = (parts.changed.into_iter())
            .map(|(n, part)| (number(n), Part(part)))
            .unzip();
        let mut args: Args = vec![Box::new(etag.to_owned()), Box::new(expiry.map(i64::from))];
        let Some(named) = named else {
            args.push(Box::new(data));
            return self.change("create", key, args).await;
        };
        args.push(Box::new(numbers));
        args.push(Box::new(data));
        args.push(Box::new(number(parts.count)));
        args.push(Box::new(named.to_owned()));
        self.change("cas", key, args).await
    }

    async fn get(self: &Arc<Self>, key: &str, resolving: bool) -> Result<Option<Object>, Failed> {
        let what = format!("get {key}");
        let mut lease = self.lease(&what).await?;
        let read = async {
            let found = lease.conn.query("get", &[&self.namespace(), &key]).await?;
            if resolving {
                self.fence(&mut lease.conn).await?;
            }
            let Some(row) = found.first() else {
                return Ok(None);
            };
            Ok(Some(Object {
                etag: row.try_get("etag")?,
                bytes: Bytes::from(row.try_get::<_, Vec<u8>>("data")?),
            }))
        };
        let object = self.within(&what, false, read).await?;
        self.pool.keep(lease);
        Ok(object)
    }

    async fn page(
        self: &Arc<Self>,
        prefix: &str,
        after: &str,
        below: &str,
        most: u64,
    ) -> Result<Vec<Listed>, Failed> {
        let what = format!("list {prefix}");
        let most = i64::try_from(most).expect("one more than a u32");
        let args: [&(dyn ToSql + Sync); 5] = [&self.namespace(), &prefix, &after, &below, &most];
        let rows = self.read(&what, "list", &args).await?;
        let listed = rows.iter().map(|row| {
            Ok(Listed {
                key: row.try_get(0)?,
                etag: row.try_get(1)?,
                expires: row.try_get(2)?,
            })
        });
        let listed: Result<_, tokio_postgres::Error> = listed.collect();
        listed.map_err(|e| self.classify(&what, false, e.into()))
    }

    async fn delete(self: &Arc<Self>, key: &str) -> Result<(), Failed> {
        self.change("delete", key, Args::new()).await?;
        Ok(())
    }

    async fn sweep_one(self: &Arc<Self>) -> Result<bool, Failed> {
        let rows = self.read("sweep", "sweep", &[&self.namespace()]).await?;
        (rows[0].try_get(0)).map_err(|e| self.classify("sweep", false, e.into()))
    }

    async fn watch<'a>(self: &'a Arc<Self>, prefix: &str) -> Result<Watch<'a>, Failed> {
        let keep = || {
            let postgres = self.clone();
            tokio::spawn(async move {
                let listen = async || match postgres.listen().await {
                    Ok(never) => match never {},
                    Err(lost) => lost,
                };
                postgres.subscription.keep(postgres.retry, listen).await
            })
        };
        self.subscription.watch(prefix, keep).await
    }

    fn stop(&self) {
        self.subscription.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_notification_holds_as_many_keys_as_postgres_takes() {
        let keys: BTreeSet<String> = (0..500).map(|i| format!("runs/{i:0100}")).collect();
        let payloads = payloads(&keys);
        let told: Vec<&str> = payloads.iter().flat_map(|p| p.split('\n')).collect();
        assert_eq!(told, keys.iter().collect::<Vec<_>>());
        assert_eq!(payloads.len(), 7);
        assert!(payloads.iter().all(|p| p.len() < 8000));
    }

    #[test]
    fn every_statement_is_shipped() {
        for name in [
            "schema",
            "exists",
            "lock",
            "version",
            "session",
            "create",
            "cas",
            "get",
            "list",
            "delete",
            "sweep",
            "fence",
            "synchronous",
            "notify",
        ] {
            let statement = &SQL[name];
            assert!(!statement.is_empty() && !statement.contains("--"), "{name}");
        }
    }
}
