//! Connections of the Postgres adapter: its statements, its user, its pool and the checks of each
//! session.

use std::collections::HashMap;
use std::error::Error as _;
use std::future::poll_fn;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{AsyncMessage, Client, NoTls, Row, Statement};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::PostgresLocation;
use super::store::statements;
use crate::error::{Error, Result};
use crate::store::credentials::PostgresAuth;
use crate::store::retry::Fault;
use crate::store::waiting::CONNECT_TIMEOUT;

// `sql` is a symlink to the repository's single copy: cargo package follows it, so the published
// crate carries the statements themselves.
pub(super) static SQL: LazyLock<HashMap<&str, String>> = LazyLock::new(|| {
    statements(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/sql/postgres.sql"
    )))
});
/// A connection idle this long is closed, as one a firewall forgot would only answer a timeout.
const IDLE: Duration = Duration::from_secs(300);

/// How an operation of the adapter failed, before it is classified as a fault of its attempt.
pub(super) enum Failure {
    Fault(Fault),
    /// A server the adapter cannot use: `ConfigError` at open.
    Config(String),
    /// The credentials provider failed.
    Provider(String),
    Postgres(tokio_postgres::Error),
}

impl From<tokio_postgres::Error> for Failure {
    fn from(e: tokio_postgres::Error) -> Self {
        Failure::Postgres(e)
    }
}

impl From<Fault> for Failure {
    fn from(f: Fault) -> Self {
        Failure::Fault(f)
    }
}

/// A refused user, permission or database: trying again cannot help.
pub(super) fn refused(e: &tokio_postgres::Error) -> bool {
    e.code().is_some_and(|code| {
        [
            SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
            SqlState::INVALID_PASSWORD,
            SqlState::INSUFFICIENT_PRIVILEGE,
            SqlState::INVALID_CATALOG_NAME,
        ]
        .contains(code)
    })
}

/// The server's error with its code, or the client's with its causes, which it does not show.
pub(super) fn describe(e: &tokio_postgres::Error) -> String {
    if let Some(db) = e.as_db_error() {
        return format!("{db} ({})", db.code().code());
    }
    let mut text = e.to_string();
    let mut cause = e.source();
    while let Some(e) = cause {
        text = format!("{text}: {e}");
        cause = e.source();
    }
    text
}

/// The task that reads a connection, which closes with it.
struct Driver(JoinHandle<()>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Reads `connection` until it closes, keeping the first warning of its server and sending the
/// payloads it is notified of.
fn drive<S, T>(
    mut connection: tokio_postgres::Connection<S, T>,
    warning: Arc<Mutex<Option<String>>>,
    heard: Option<UnboundedSender<String>>,
) -> Driver
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    Driver(tokio::spawn(async move {
        loop {
            match poll_fn(|cx| connection.poll_message(cx)).await {
                // A message is handed over before the answer it came ahead of.
                Some(Ok(AsyncMessage::Notice(notice))) => {
                    if notice.code().code().starts_with("01") {
                        let mut warning = warning.lock().expect("never poisoned");
                        warning.get_or_insert_with(|| notice.to_string());
                    }
                }
                Some(Ok(AsyncMessage::Notification(told))) => {
                    if let Some(heard) = &heard {
                        let _ = heard.send(told.payload().to_owned());
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    tracing::debug!("a Postgres connection was lost: {}", describe(&e));
                    return;
                }
                None => return,
            }
        }
    }))
}

/// A connection, its session checked. Dropped, it closes at once, whatever it was doing.
pub(super) struct Connection {
    pub(super) client: Client,
    statements: HashMap<&'static str, Statement>,
    warning: Arc<Mutex<Option<String>>>,
    used: Instant,
    _driver: Driver,
}

impl Connection {
    /// The rows of the statement of `sql/postgres.sql` named `name`.
    pub(super) async fn query(
        &mut self,
        name: &'static str,
        args: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, tokio_postgres::Error> {
        let statement = match self.statements.get(name) {
            Some(statement) => statement.clone(),
            None => {
                let statement = self.client.prepare(&SQL[name]).await?;
                self.statements.insert(name, statement.clone());
                statement
            }
        };
        self.client.query(&statement, args).await
    }

    /// The one value the statement `name` answers.
    pub(super) async fn flag(
        &mut self,
        name: &'static str,
        args: &[&(dyn ToSql + Sync)],
    ) -> Result<bool, tokio_postgres::Error> {
        self.query(name, args).await?[0].try_get(0)
    }

    /// The first warning of the server since this was last asked.
    pub(super) fn warning(&self) -> Option<String> {
        self.warning.lock().expect("never poisoned").take()
    }
}

/// Opens checked connections to a server.
pub(super) struct Connector {
    pub(super) location: PostgresLocation,
    /// The server and the database, as the errors name them.
    pub(super) place: String,
    auth: PostgresAuth,
    tls: Option<MakeRustlsConnect>,
}

/// TLS that verifies a server against the certificate authorities of the operating system, as the
/// Redis stores do.
fn tls() -> Result<MakeRustlsConnect> {
    let found = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(found.certs);
    if roots.is_empty() {
        return Err(Error::ConfigError(format!(
            "tls=on finds no certificate authority on this machine: {:?}",
            found.errors
        )));
    }
    // Named, as rustls panics when it must choose: an application may bring none, or two.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs has the default versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

async fn within<T>(
    what: &str,
    f: impl Future<Output = Result<T, tokio_postgres::Error>>,
) -> Result<T, Failure> {
    match tokio::time::timeout(CONNECT_TIMEOUT, f).await {
        Ok(done) => Ok(done?),
        Err(_) => {
            let why = format!("no {what} within {} s", CONNECT_TIMEOUT.as_secs());
            Err(Fault::Transient(why).into())
        }
    }
}

impl Connector {
    pub(super) fn new(location: PostgresLocation, auth: PostgresAuth) -> Result<Self> {
        Ok(Connector {
            place: format!("{}:{}/{}", location.host, location.port, location.database),
            tls: location.tls.then(tls).transpose()?,
            location,
            auth,
        })
    }

    /// A session checked to keep what it acknowledges; `heard` takes what it is notified of.
    pub(super) async fn connect(
        &self,
        heard: Option<UnboundedSender<String>>,
    ) -> Result<Connection, Failure> {
        let (password, username) = match &self.auth {
            PostgresAuth::Static { password, username } => (password.clone(), username.clone()),
            PostgresAuth::Provided(refresh) => refresh.fresh().await.map_err(Failure::Provider)?,
        };
        let Some(username) = username else {
            let why = "the Password of a Postgres store needs a username";
            return Err(Failure::Config(why.into()));
        };
        let mut config = tokio_postgres::Config::new();
        config
            .host(&self.location.host)
            .port(self.location.port)
            .dbname(&self.location.database)
            .user(username)
            .password(password);
        let warning = Arc::<Mutex<_>>::default();
        let kept = warning.clone();
        let opened = async {
            Ok(match &self.tls {
                None => {
                    let (client, connection) =
                        config.ssl_mode(SslMode::Disable).connect(NoTls).await?;
                    (client, drive(connection, kept, heard))
                }
                Some(tls) => {
                    let (client, connection) = config
                        .ssl_mode(SslMode::Require)
                        .connect(tls.clone())
                        .await?;
                    (client, drive(connection, kept, heard))
                }
            })
        };
        let (client, driver) = within("connection", opened).await?;
        // Not as startup parameters, which a pooler refuses.
        // § fzk991nvt.a@w41r9
        let session = client.query_typed_one(&SQL["session"], &[]);
        let session = within("session", session).await?;
        // § end fzk991nvt.a
        // § fzk991nvt.b@wrdy0
        let place = &self.place;
        if !session.try_get::<_, bool>("fsync")? {
            return Err(Failure::Config(format!(
                "{place} runs with fsync off, so a crash loses writes"
            )));
        }
        if !session.try_get::<_, bool>("utf8")? {
            return Err(Failure::Config(format!(
                "{place} has the encoding of another database than UTF-8, which keys need: create \
                 it with ENCODING 'UTF8'"
            )));
        }
        if session.try_get("standby")? {
            return Err(Failure::Config(format!(
                "{place} is a standby: name its primary"
            )));
        }
        if self.location.standby && !session.try_get::<_, bool>("synchronous")? {
            return Err(Failure::Config(format!(
                "{place} names no synchronous standby: set synchronous_standby_names, or \
                 standby=none in the URL"
            )));
        }
        // § end fzk991nvt.b
        Ok(Connection {
            client,
            statements: HashMap::new(),
            warning,
            used: Instant::now(),
            _driver: driver,
        })
    }
}

/// The connections of a store but the one that listens.
pub(super) struct Pool {
    idle: Mutex<Vec<Connection>>,
    permits: Arc<Semaphore>,
}

/// A connection taken for one operation, given back by `Pool::keep` once the operation succeeded:
/// one that failed, timed out or was dropped meanwhile is closed, as its answer may still come.
pub(super) struct Lease {
    pub(super) conn: Connection,
    permit: OwnedSemaphorePermit,
}

impl Pool {
    pub(super) fn new(most: u32) -> Self {
        Pool {
            idle: Mutex::default(),
            permits: Arc::new(Semaphore::new(most as usize)),
        }
    }

    /// The connection used last, or a new one, once fewer than the most are taken.
    pub(super) async fn lease(&self, connector: &Connector) -> Result<Lease, Failure> {
        let permits = self.permits.clone();
        let permit = permits.acquire_owned().await.expect("never closed");
        let idle = {
            let mut idle = self.idle.lock().expect("never poisoned");
            idle.retain(|conn| conn.used.elapsed() < IDLE && !conn.client.is_closed());
            idle.pop()
        };
        let conn = match idle {
            Some(conn) => conn,
            None => connector.connect(None).await?,
        };
        Ok(Lease { conn, permit })
    }

    pub(super) fn keep(&self, lease: Lease) {
        let Lease { mut conn, permit } = lease;
        conn.used = Instant::now();
        self.idle.lock().expect("never poisoned").push(conn);
        // After the connection is back: whoever waits for it opens no other.
        drop(permit);
    }
}
