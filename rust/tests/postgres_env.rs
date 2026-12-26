//! `Credentials::Env` reaches the Postgres store of the tests through the process's environment.
//! Its own test binary, as the only test that sets `PGUSER` and `PGPASSWORD`: the other Postgres
//! tests give them explicitly.

mod common;

use common::{failover_lock, postgres_url, setting};
use substantial::{Credentials, Error, Substantial};

#[tokio::test]
async fn env_credentials_read_the_user_and_its_password() {
    let _shared = failover_lock(false);
    let url = postgres_url();
    let login = ["PGPASSWORD", "PGUSER"].map(|name| (name, setting(name)));
    // SAFETY: the only test of this binary, set before any other thread reads the environment.
    unsafe {
        login
            .iter()
            .for_each(|(name, _)| std::env::remove_var(name))
    };
    for (name, value) in &login {
        match Substantial::create(&url)
            .credentials(Credentials::Env)
            .await
        {
            Err(Error::ConfigError(m)) => assert_eq!(m, format!("{name} is not set")),
            other => panic!("{:?}", other.map(|_| ())),
        }
        // SAFETY: as above, and nothing the refused store started reads it.
        unsafe { std::env::set_var(name, value) };
    }
    drop(
        Substantial::create(&url)
            .credentials(Credentials::Env)
            .await
            .unwrap(),
    );
    Substantial::open(&url)
        .credentials(Credentials::Env)
        .await
        .unwrap();
}
