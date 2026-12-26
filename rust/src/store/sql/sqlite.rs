//! The SQLite adapter, over rusqlite and the SQLite it builds in: the store of one machine.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex, mpsc};
use std::time::Duration;

use bytes::Bytes;
use rusqlite::{Connection, ErrorCode, OpenFlags, TransactionBehavior, params};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::store::{ATTEMPT_TIMEOUT, Database, Listed, Parts, SqlStore, check_version, statements};
use crate::error::{Error, Result};
use crate::settings::StoreRetry;
use crate::store::memory::{Clock, wall_clock};
use crate::store::retry::{Failed, Fault};
use crate::store::waiting::{CONNECT_TIMEOUT, Waiters, Watch};
use crate::store::{DAY_MS, Object};

// `sql` is a symlink to the repository's single copy: cargo package follows it, so the published
// crate carries the statements themselves.
static SQL: LazyLock<HashMap<&str, String>> = LazyLock::new(|| {
    statements(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/sql/sqlite.sql"
    )))
});
const TABLES: [&str; 3] = ["version", "objects", "parts"];
/// The database is the namespace.
const NS: &str = "";
/// How often a write tries again while another process holds the lock.
const BUSY_EVERY: Duration = Duration::from_millis(5);
/// How often a listing that waits looks for the writes of other processes.
const CHANGED_EVERY: Duration = Duration::from_millis(20);

type Job = Box<dyn FnOnce(&mut Option<Connection>) + Send>;

/// `sqlite:<path>`: the database file is the namespace. One connection, in a thread of its own,
/// serves the store; a write that finds the lock taken leaves the thread and tries again.
pub type SqliteStore = SqlStore<Sqlite>;

pub struct Sqlite {
    path: String,
    clock: Clock,
    /// What the thread does in turn: it ends, and closes its connection, once this is dropped.
    jobs: mpsc::Sender<Job>,
    waiters: Arc<Waiters>,
    /// The `data_version` last read.
    seen: Mutex<Option<i64>>,
    /// The task that looks for the writes of other processes while a listing waits.
    looking: Mutex<Option<JoinHandle<()>>>,
}

impl SqlStore<Sqlite> {
    pub fn open(path: &str, retry: StoreRetry) -> Result<Self> {
        Self::with_clock(path, retry, wall_clock())
    }

    /// The store at `path`, its expiries judged by `clock`, in ms since the epoch.
    #[doc(hidden)]
    pub fn with_clock(path: &str, retry: StoreRetry, clock: Clock) -> Result<Self> {
        let (jobs, todo) = mpsc::channel::<Job>();
        std::thread::Builder::new()
            .name("substantial-sqlite".into())
            .spawn(move || {
                let mut db = None;
                for job in todo {
                    job(&mut db);
                }
            })
            .map_err(|e| Error::StoreError(format!("no thread for {path}: {e}")))?;
        let database = Sqlite {
            path: path.to_owned(),
            clock,
            jobs,
            waiters: Arc::default(),
            seen: Mutex::default(),
            looking: Mutex::default(),
        };
        SqlStore::new(database, retry)
    }
}

/// An error of a read, or of a write before its transaction began.
fn fault(e: &rusqlite::Error, what: &str) -> Fault {
    let text = format!("{what}: {e}");
    match e.sqlite_error_code() {
        Some(ErrorCode::CannotOpen | ErrorCode::ReadOnly | ErrorCode::NotADatabase) => {
            Fault::Permanent(text)
        }
        _ => Fault::Transient(text),
    }
}

fn connect(path: &str) -> Result<Connection, Failed> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    // The SQLite built in reads any name starting with `file:` as a URI, whatever the flags.
    let file = match path.starts_with("file:") {
        true => format!("./{path}"),
        false => path.to_owned(),
    };
    let mut db = Connection::open_with_flags(file, flags)
        .map_err(|e| Failed::Config(format!("cannot open {path}: {e}")))?;
    prepare(&mut db, path).map_err(|failed| match failed {
        Unprepared::Failed(failed) => failed,
        Unprepared::Sqlite(e) => match e.sqlite_error_code() {
            Some(ErrorCode::NotADatabase | ErrorCode::DatabaseCorrupt) => {
                Failed::Config(format!("{path} is not a SQLite database: {e}"))
            }
            _ => match fault(&e, &format!("open {path}")) {
                Fault::Permanent(m) => Failed::Config(m),
                fault => fault.into(),
            },
        },
    })?;
    Ok(db)
}

enum Unprepared {
    Failed(Failed),
    Sqlite(rusqlite::Error),
}

impl From<rusqlite::Error> for Unprepared {
    fn from(e: rusqlite::Error) -> Self {
        Unprepared::Sqlite(e)
    }
}

/// Sets the connection to sync each commit, and creates its tables or checks them.
fn prepare(db: &mut Connection, path: &str) -> Result<(), Unprepared> {
    let config = |m: String| Unprepared::Failed(Failed::Config(m));
    db.busy_timeout(CONNECT_TIMEOUT)?;
    // § nw02xt8fk@37zvm
    let mode: String = db.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if mode != "wal" {
        return Err(config(format!(
            "{path} has no write-ahead log, its journal is {mode}"
        )));
    }
    db.execute_batch("PRAGMA synchronous = FULL")?;
    // § one nw02xt8fk.b@z2e50
    db.execute_batch("PRAGMA fullfsync = ON")?;
    db.execute_batch("PRAGMA foreign_keys = ON")?;
    // § end nw02xt8fk
    // § xe9hw90a2@tebgr
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let tables = (tx.prepare(&SQL["tables"])?)
        .query_map([], |row| row.get(0))?
        .collect::<Result<HashSet<String>, _>>()?;
    if tables.is_empty() {
        tx.execute_batch(&SQL["schema"])?;
    } else if !TABLES.iter().all(|table| tables.contains(*table)) {
        return Err(config(format!(
            "{path} holds other tables: name a file of its own"
        )));
    }
    let version = tx.query_row(&SQL["version"], [], |row| row.get(0))?;
    check_version(path, version).map_err(config)?;
    tx.commit()?;
    // § end xe9hw90a2
    // A write that finds the lock taken waits for it off the thread.
    db.busy_timeout(Duration::ZERO)?;
    Ok(())
}

impl Sqlite {
    /// `f` on the connection, once the thread has done what came before.
    pub(super) async fn on_thread<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, Fault> + Send + 'static,
    ) -> Result<T, Failed> {
        let (answer, answered) = oneshot::channel();
        let path = self.path.clone();
        let job = Box::new(move |held: &mut Option<Connection>| {
            if answer.is_closed() {
                return;
            }
            let done = match held {
                Some(db) => f(db).map_err(Failed::from),
                None => connect(&path).and_then(|db| Ok(f(held.insert(db))?)),
            };
            let _ = answer.send(done);
        });
        let gone = || Fault::Permanent(format!("the thread of {} is gone", self.path));
        self.jobs.send(job).map_err(|_| gone())?;
        answered.await.map_err(|_| gone())?
    }

    /// `f` in one transaction, once no other process holds the write lock; whether it changed
    /// `key`, whose listings it wakes.
    async fn transact<F>(&self, key: Option<&str>, f: F) -> Result<bool, Failed>
    where
        F: Fn(&Connection) -> rusqlite::Result<bool> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        // § nw02xt8fk.a@j1xdm
        let deadline = Instant::now() + ATTEMPT_TIMEOUT;
        loop {
            let (f, path, key) = (f.clone(), self.path.clone(), key.map(str::to_owned));
            let waiters = self.waiters.clone();
            // `None` when another connection holds the lock: nothing was done.
            let done = self.on_thread(move |db| {
                let tx = match db.transaction_with_behavior(TransactionBehavior::Immediate) {
                    Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                        return Ok(None);
                    }
                    begun => begun.map_err(|e| fault(&e, &path))?,
                };
                let changed = f(&tx)
                    .and_then(|changed| tx.commit().map(|()| changed))
                    .map_err(|e| Fault::Ambiguous(format!("{path}: {e}")))?;
                // § one gb6a2evtg@bsd9h
                if changed && key.is_some() {
                    // From the thread: a caller dropped meanwhile would not do it.
                    waiters.wake(key.as_deref());
                }
                Ok(Some(changed))
            });
            if let Some(changed) = done.await? {
                return Ok(changed);
            }
            if Instant::now() >= deadline {
                let why = format!("{}: another process holds its lock", self.path);
                return Err(Fault::Transient(why).into());
            }
            tokio::time::sleep(BUSY_EVERY).await;
        }
    }

    /// Wakes the listings if another connection wrote since the last look.
    async fn look(&self) -> Result<(), Failed> {
        let path = self.path.clone();
        let read = self.on_thread(move |db| {
            db.query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
                .map_err(|e| fault(&e, &path))
        });
        let version = Some(read.await?);
        let mut seen = self.seen.lock().expect("never poisoned");
        if *seen != version {
            *seen = version;
            self.waiters.wake(None);
        }
        Ok(())
    }
}

/// Looks for the writes of other processes until no listing waits.
async fn keep_looking(sqlite: Arc<Sqlite>) {
    // § gb6a2evtg@82ca6
    loop {
        tokio::time::sleep(CHANGED_EVERY).await;
        {
            // Under the lock a listing takes once registered, so one that comes now starts the
            // next task.
            let mut looking = sqlite.looking.lock().expect("never poisoned");
            if sqlite.waiters.is_empty() {
                *looking = None;
                return;
            }
        }
        if let Err(e) = sqlite.look().await {
            tracing::debug!("data_version not read: {}", e.fault());
        }
    }
}

fn count(n: usize) -> i64 {
    i64::try_from(n).expect("a value fits in memory")
}

impl Database for Sqlite {
    async fn connect(self: &Arc<Self>) -> Result<(), Failed> {
        self.on_thread(|_| Ok(())).await
    }

    async fn write(
        self: &Arc<Self>,
        key: &str,
        parts: Parts,
        etag: &str,
        expiry: Option<u32>,
        named: Option<&str>,
    ) -> Result<bool, Failed> {
        // § fzg7hw4g5@k7q33
        let (clock, at) = (self.clock.clone(), key.to_owned());
        let (etag, named) = (etag.to_owned(), named.map(str::to_owned));
        let write = move |db: &Connection| {
            let now = clock();
            let expires = expiry.map(|days| now + (u64::from(days) * DAY_MS) as i64);
            let wrote = match &named {
                None => (db.prepare_cached(&SQL["create"])?)
                    .execute(params![NS, at, etag, expires, now])?,
                // § one kaatapbd5@fmndp
                Some(named) => (db.prepare_cached(&SQL["cas"])?)
                    .execute(params![NS, at, etag, expires, now, named])?,
            };
            if wrote == 0 {
                return Ok(false);
            }
            // § one d4bn4dmmm@vwaa4
            for (n, part) in &parts.changed {
                (db.prepare_cached(&SQL["part"])?).execute(params![
                    NS,
                    at,
                    count(*n),
                    part.as_ref()
                ])?;
            }
            (db.prepare_cached(&SQL["cut"])?).execute(params![NS, at, count(parts.count)])?;
            Ok(true)
        };
        // silcrow:follow
        self.transact(Some(key), write).await
    }

    async fn get(self: &Arc<Self>, key: &str, _: bool) -> Result<Option<Object>, Failed> {
        // § d4bn4dmmm.a@v6kmc
        let (now, key, path) = ((self.clock)(), key.to_owned(), self.path.clone());
        let read = move |db: &mut Connection| {
            let mut statement = db.prepare_cached(&SQL["get"])?;
            let mut rows = statement.query(params![NS, key, now])?;
            let mut found: Option<(String, Vec<u8>)> = None;
            while let Some(row) = rows.next()? {
                let part = row.get_ref(1)?.as_blob()?;
                match &mut found {
                    Some((_, data)) => data.extend_from_slice(part),
                    None => found = Some((row.get(0)?, part.to_vec())),
                }
            }
            Ok(found.map(|(etag, data)| Object {
                bytes: Bytes::from(data),
                etag,
            }))
        };
        self.on_thread(move |db| read(db).map_err(|e| fault(&e, &path)))
            .await
    }

    async fn page(
        self: &Arc<Self>,
        prefix: &str,
        after: &str,
        below: &str,
        most: u64,
    ) -> Result<Vec<Listed>, Failed> {
        let (now, path) = ((self.clock)(), self.path.clone());
        let row = [prefix, after, below].map(str::to_owned);
        let list = move |db: &mut Connection| {
            let [prefix, after, below] = row;
            let most = i64::try_from(most).expect("one more than a u32");
            (db.prepare_cached(&SQL["list"])?)
                .query_map(params![NS, prefix, after, below, most, now], |row| {
                    Ok(Listed {
                        key: row.get(0)?,
                        etag: row.get(1)?,
                        expires: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        };
        self.on_thread(move |db| list(db).map_err(|e| fault(&e, &path)))
            .await
    }

    async fn delete(self: &Arc<Self>, key: &str) -> Result<(), Failed> {
        let at = key.to_owned();
        let delete = move |db: &Connection| {
            Ok((db.prepare_cached(&SQL["delete"])?).execute(params![NS, at])? > 0)
        };
        self.transact(Some(key), delete).await?;
        Ok(())
    }

    async fn sweep_one(self: &Arc<Self>) -> Result<bool, Failed> {
        let clock = self.clock.clone();
        let sweep = move |db: &Connection| {
            Ok((db.prepare_cached(&SQL["sweep"])?).execute(params![NS, clock()])? > 0)
        };
        self.transact(None, sweep).await
    }

    async fn watch<'a>(self: &'a Arc<Self>, prefix: &str) -> Result<Watch<'a>, Failed> {
        // Read before the caller lists, so a write landing after its page is a change.
        self.look().await?;
        let watch = self.waiters.watch(prefix);
        let mut looking = self.looking.lock().expect("never poisoned");
        if looking.as_ref().is_none_or(JoinHandle::is_finished) {
            *looking = Some(tokio::spawn(keep_looking(self.clone())));
        }
        drop(looking);
        Ok(watch)
    }

    fn stop(&self) {
        if let Some(looking) = self.looking.lock().expect("never poisoned").take() {
            looking.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::STORE_RETRY;
    use crate::store::{Cas, Create, Store};

    fn store() -> (SqliteStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.db");
        let store = SqliteStore::open(path.to_str().unwrap(), STORE_RETRY).unwrap();
        (store, dir)
    }

    #[tokio::test]
    async fn a_write_stores_the_parts_that_differ() {
        let (store, _dir) = store();
        let first: Bytes = (0..10_240).map(|i| i as u8).collect();
        let created = store.create("runs/h", first.clone(), None).await;
        let Ok(Create::Created { etag }) = created else {
            panic!("a fresh key")
        };
        let mut grown = first.to_vec();
        grown[5000] = b'!';
        grown.extend(b"tail");
        // Of another store, whose write holds every part, so the database compares them.
        let other = SqliteStore::open(&store.database.path, STORE_RETRY).unwrap();
        let changes = async || {
            let read = other.database.on_thread(|db| Ok(db.total_changes()));
            read.await.unwrap()
        };
        other.open().await.unwrap();
        let before = changes().await;
        let written = other.cas("runs/h", grown.clone().into(), &etag, None).await;
        assert!(matches!(written, Ok(Cas::Written { .. })));
        assert_eq!(changes().await - before, 3, "the object and two parts");
        assert_eq!(store.get("runs/h").await.unwrap().unwrap().bytes, grown);
    }

    #[tokio::test]
    async fn each_commit_is_synced() {
        let (store, _dir) = store();
        for (name, expected) in [("synchronous", 2), ("fullfsync", 1), ("foreign_keys", 1)] {
            let read = store.database.on_thread(move |db| {
                let row = db.query_row(&format!("PRAGMA {name}"), [], |row| row.get::<_, i64>(0));
                Ok(row.unwrap())
            });
            assert_eq!(read.await.unwrap(), expected, "{name}");
        }
        let mode = store.database.on_thread(|db| {
            let row = db.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0));
            Ok(row.unwrap())
        });
        assert_eq!(mode.await.unwrap(), "wal");
    }

    #[tokio::test]
    async fn no_task_looks_for_writes_once_no_listing_waits() {
        let (store, _dir) = store();
        let watch = store.database.watch("due/").await.unwrap();
        assert!(store.database.looking.lock().unwrap().is_some());
        drop(watch);
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        while store.database.looking.lock().unwrap().is_some() {
            assert!(Instant::now() < deadline, "still looking");
            tokio::time::sleep(CHANGED_EVERY).await;
        }
    }
}
