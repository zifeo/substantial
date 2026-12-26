//! SQL store URLs; the adapters need the `sqlite` and the `postgres` features.

#[cfg(feature = "postgres")]
mod connect;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
mod store;

use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(feature = "postgres")]
pub use postgres::PostgresStore;
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteStore;

use super::redis::{decimal, valid_namespace};
use super::{Credentials, Store};
use crate::error::{Error, Result};
use crate::settings::StoreRetry;

const PARAMETERS: [&str; 3] = ["tls", "standby", "connections"];

/// The parts of a Postgres URL, every one required (I-16): the server, the database, the
/// namespace, whether the connection is encrypted, whether a synchronous standby holds each write
/// before it is acknowledged, and the most connections the store opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresLocation {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub namespace: String,
    pub tls: bool,
    pub standby: bool,
    pub connections: u32,
}

impl PostgresLocation {
    pub fn parse(url: &str) -> Result<Self> {
        // § e5qjazjc1.b@t7esw
        let invalid = |why: &str| Error::ConfigError(format!("{url:?}: {why}"));
        let rest = url
            .strip_prefix("postgres://")
            .ok_or_else(|| invalid("not a Postgres URL, postgres://"))?;
        if rest.contains('#') {
            return Err(invalid("a store URL takes no fragment"));
        }
        let (rest, query_text) = rest.split_once('?').unwrap_or((rest, ""));
        let (netloc, path) = rest.split_once('/').unwrap_or((rest, ""));
        if netloc.contains('@') {
            return Err(invalid("credentials go in `credentials`, not in the URL"));
        }
        let (host, port) =
            server(netloc).ok_or_else(|| invalid(&format!("{netloc:?} is not host:port")))?;
        let (database, namespace) = path.split_once('/').unwrap_or((path, ""));
        if database.contains('/') || !valid_namespace(database) {
            return Err(invalid("names no database, or one outside [A-Za-z0-9._-]"));
        }
        if !valid_namespace(namespace) {
            return Err(invalid(
                "names no namespace, or one outside [A-Za-z0-9._-] and /",
            ));
        }
        let mut query = BTreeMap::new();
        for (name, value) in url::form_urlencoded::parse(query_text.as_bytes()) {
            if query.contains_key(name.as_ref()) {
                return Err(invalid(&format!("{name} is given twice")));
            }
            if !PARAMETERS.contains(&name.as_ref()) {
                return Err(invalid(&format!("unknown query parameter {name}")));
            }
            query.insert(name.into_owned(), value.into_owned());
        }
        let given = |name: &str| {
            query
                .get(name)
                .ok_or_else(|| invalid(&format!("the query parameter {name} is required")))
        };
        let either = |name: &str, yes: &str, no: &str| match given(name)? {
            value if value == yes => Ok(true),
            value if value == no => Ok(false),
            other => Err(invalid(&format!("{name} is {yes} or {no}, not {other:?}"))),
        };
        let tls = either("tls", "on", "off")?;
        let standby = either("standby", "sync", "none")?;
        let connections = given("connections")?;
        // One listens for the keys written, so the others need one more.
        let connections = digits(connections).filter(|n| *n >= 2).ok_or_else(|| {
            invalid(&format!(
                "connections is a number from 2, not {connections:?}"
            ))
        })?;
        Ok(Self {
            host,
            port,
            database: database.to_owned(),
            namespace: namespace.to_owned(),
            tls,
            standby,
            connections,
        })
    }
}

/// A number of at most five digits, as every host reads it.
fn digits(text: &str) -> Option<u32> {
    decimal(text).filter(|_| text.len() <= 5)
}

fn server(netloc: &str) -> Option<(String, u16)> {
    let (host, port) = netloc.rsplit_once(':')?;
    let port = u16::try_from(digits(port)?).ok().filter(|port| *port > 0)?;
    let host = host.strip_prefix('[').unwrap_or(host);
    let host = host.strip_suffix(']').unwrap_or(host);
    (!host.is_empty()).then(|| (host.to_owned(), port))
}

/// The file an `sqlite:` URL names.
fn sqlite_path(url: &str) -> Result<&str> {
    // § e5qjazjc1.a@r8tm0
    let invalid = |why: &str| Err(Error::ConfigError(format!("{url:?}{why}")));
    let path = url.strip_prefix("sqlite:").unwrap_or(url);
    let path = path.strip_prefix("//").unwrap_or(path);
    if path.contains('?') {
        return invalid(" takes no query parameters");
    }
    if path.is_empty() {
        return invalid(" names no file");
    }
    if path.starts_with('~') {
        return invalid(": give an absolute or relative path, ~ is not expanded");
    }
    if path.starts_with(':') {
        return invalid(" names no file: a store in memory is memory://<ns>");
    }
    Ok(path)
}

#[cfg_attr(
    any(feature = "sqlite", feature = "postgres"),
    allow(dead_code, reason = "only a build without one of them names it")
)]
fn missing(url: &str, feature: &str) -> Error {
    Error::ConfigError(format!(
        "{url:?} needs the {feature} feature of substantial, which \
         `cargo add substantial --features {feature}` enables"
    ))
}

/// Opens the adapter of an `sqlite:` URL, or names the feature it needs.
pub(crate) fn open_sqlite(
    url: &str,
    credentials: &Credentials,
    retry: StoreRetry,
) -> Result<Arc<dyn Store>> {
    let path = sqlite_path(url)?;
    // § e5qjazjc1.c@2m6kk
    // silcrow:follow
    Credentials::refuse(credentials, url)?;
    // § end e5qjazjc1.c
    #[cfg(feature = "sqlite")]
    {
        Ok(Arc::new(SqliteStore::open(path, retry)?))
    }
    #[cfg(not(feature = "sqlite"))]
    {
        let _ = (path, retry);
        Err(missing(url, "sqlite"))
    }
}

/// Opens the adapter of a `postgres://` URL, or names the feature it needs.
pub(crate) fn open_postgres(
    url: &str,
    credentials: &Credentials,
    retry: StoreRetry,
) -> Result<Arc<dyn Store>> {
    let location = PostgresLocation::parse(url)?;
    #[cfg(feature = "postgres")]
    {
        Ok(Arc::new(PostgresStore::open(location, credentials, retry)?))
    }
    #[cfg(not(feature = "postgres"))]
    {
        let _ = (location, credentials, retry);
        Err(missing(url, "postgres"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OK: &str = "postgres://h:1/db/ns?tls=on&standby=sync&connections=2";

    #[test]
    fn a_postgres_url_names_every_part() {
        let at = PostgresLocation::parse(OK).unwrap();
        let expected = PostgresLocation {
            host: "h".into(),
            port: 1,
            database: "db".into(),
            namespace: "ns".into(),
            tls: true,
            standby: true,
            connections: 2,
        };
        assert_eq!(at, expected);
        let other = "postgres://[::1]:65535/a.b/c/d?connections=00300&standby=none&tls=off";
        let at = PostgresLocation::parse(other).unwrap();
        assert_eq!(
            (at.host.as_str(), at.port, at.connections),
            ("::1", 65535, 300)
        );
        assert_eq!(
            (at.database.as_str(), at.namespace.as_str()),
            ("a.b", "c/d")
        );
        assert!(!at.tls && !at.standby);
        for (wrong, why) in [
            (OK.replace("h:1", "h"), "host:port"),
            (OK.replace("h:1", ":1"), "host:port"),
            (OK.replace("h:1", "h:0"), "host:port"),
            (OK.replace("h:1", "h:65536"), "host:port"),
            (OK.replace("h:1", "h:000001"), "host:port"),
            (OK.replace("h:1", "u:p@h:1"), "credentials"),
            (OK.replace("/db/ns", ""), "database"),
            (OK.replace("/ns", ""), "namespace"),
            (OK.replace("/ns", "/n s"), "namespace"),
            (OK.replace("&standby=sync", ""), "standby is required"),
            (OK.replace("sync", "async"), "sync or none"),
            (OK.replace("tls=on", "tls=yes"), "on or off"),
            (OK.replace("connections=2", "connections=1"), "from 2"),
            (OK.replace("connections=2", "connections="), "from 2"),
            (format!("{OK}&db=1"), "unknown query parameter db"),
            (format!("{OK}&tls=on"), "given twice"),
            (format!("{OK}#x"), "fragment"),
            (OK.replace("postgres", "postgresql"), "not a Postgres URL"),
        ] {
            let Err(Error::ConfigError(m)) = PostgresLocation::parse(&wrong) else {
                panic!("{wrong} is refused");
            };
            assert!(m.contains(why), "{wrong}: {m}");
        }
    }

    #[test]
    fn an_sqlite_url_names_a_file() {
        for (url, path) in [
            ("sqlite:x.db", "x.db"),
            ("sqlite:/a/x.db", "/a/x.db"),
            ("sqlite:///a/x.db", "/a/x.db"),
        ] {
            assert_eq!(sqlite_path(url).unwrap(), path);
        }
        for (wrong, why) in [
            ("sqlite:", "names no file"),
            ("sqlite://", "names no file"),
            ("sqlite:x.db?mode=ro", "no query parameters"),
            ("sqlite:~/x.db", "~ is not expanded"),
            ("sqlite::memory:", "memory://<ns>"),
        ] {
            let Err(Error::ConfigError(m)) = sqlite_path(wrong) else {
                panic!("{wrong} is refused");
            };
            assert!(m.contains(why), "{wrong}: {m}");
        }
    }
}
