//! The notifications behind the waiting listings of the Redis store.

use std::sync::Arc;
use std::time::Duration;

use ::redis::{PushKind, Value};

use super::connect::Failure;
use super::store::Shared;
use crate::store::retry::{Failed, Fault};
use crate::store::waiting::{CONNECT_TIMEOUT, Subscription, Watch};

/// A subscription silent this long gets a PING; one silent twice as long is lost.
const PING_EVERY: Duration = Duration::from_secs(10);

/// The store's subscription to the channel of its namespace, where every create and delete
/// publishes its key.
pub(super) struct Notifications {
    subscription: Subscription,
    sharded: bool,
}

impl Notifications {
    pub(super) fn new(channel: String, sharded: bool) -> Self {
        Notifications {
            subscription: Subscription::new(channel),
            sharded,
        }
    }

    /// A wait woken once a key under `prefix` is created or deleted, or the subscription is lost,
    /// from now on.
    pub(super) async fn watch<'a>(
        &'a self,
        shared: &Arc<Shared>,
        prefix: &str,
    ) -> Result<Watch<'a>, Fault> {
        let keep = || tokio::spawn(run(shared.clone()));
        (self.subscription.watch(prefix, keep).await).map_err(Failed::fault)
    }

    pub(super) fn stop(&self) {
        self.subscription.stop();
    }

    /// Listens on one subscription until it is lost, with why it was lost.
    async fn listen(&self, shared: &Shared) -> Failure {
        let primary = match tokio::time::timeout(2 * CONNECT_TIMEOUT, shared.primary()).await {
            Ok(Ok(primary)) => primary,
            Ok(Err(e)) => return e,
            Err(_) => {
                let why = format!("no primary within {} s", 2 * CONNECT_TIMEOUT.as_secs());
                return Fault::Transient(why).into();
            }
        };
        let lost = self.subscribed(shared, &primary).await;
        shared.lost(&primary);
        lost
    }

    async fn subscribed(&self, shared: &Shared, primary: &super::connect::Primary) -> Failure {
        let (push, mut pushed) = tokio::sync::mpsc::unbounded_channel();
        let connector = &shared.connector;
        let opened = tokio::time::timeout(
            CONNECT_TIMEOUT,
            connector.connection(
                &primary.host,
                primary.port,
                connector.location.db,
                true,
                Some(push),
            ),
        )
        .await;
        let mut conn = match opened {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => return e,
            Err(_) => {
                return Fault::Transient("no connection within 5 s".into()).into();
            }
        };
        let command = if self.sharded {
            "SSUBSCRIBE"
        } else {
            "SUBSCRIBE"
        };
        let subscribe = ::redis::cmd(command)
            .arg(&self.subscription.channel)
            .to_owned();
        let reply =
            tokio::time::timeout(CONNECT_TIMEOUT, subscribe.query_async::<Value>(&mut conn)).await;
        match reply {
            Ok(Ok(Value::Push { .. })) => {}
            Ok(Ok(other)) => {
                let why = format!("{command} {} answered {other:?}", self.subscription.channel);
                return Fault::Transient(why).into();
            }
            Ok(Err(e)) => return e.into(),
            Err(_) => {
                let why = format!(
                    "{command} {} answered nothing in 5 s",
                    self.subscription.channel
                );
                return Fault::Transient(why).into();
            }
        }
        self.subscription.subscribed();
        loop {
            let message = match tokio::time::timeout(PING_EVERY, pushed.recv()).await {
                Ok(message) => message,
                Err(_) => {
                    let ping = ::redis::cmd("PING").to_owned();
                    match tokio::time::timeout(PING_EVERY, ping.query_async::<Value>(&mut conn))
                        .await
                    {
                        Ok(Ok(_)) => continue,
                        Ok(Err(e)) => return e.into(),
                        Err(_) => {
                            let why = format!(
                                "the subscription answered no PING in {} s",
                                PING_EVERY.as_secs()
                            );
                            return Fault::Transient(why).into();
                        }
                    }
                }
            };
            let Some(message) = message else {
                return Fault::Transient("the connection closed".into()).into();
            };
            match message.kind {
                PushKind::Message | PushKind::SMessage => {
                    let key = message
                        .data
                        .get(1)
                        .and_then(|k| ::redis::from_redis_value_ref::<String>(k).ok());
                    self.subscription.waiters.wake(key.as_deref());
                }
                // Confirmations reach the push sender too.
                PushKind::Subscribe | PushKind::SSubscribe => {}
                PushKind::Disconnection => {
                    return Fault::Transient("the connection closed".into()).into();
                }
                // An unsubscribe the server sent, as when the slot moved to another node.
                other => {
                    let why = format!("the subscription ended with {other} {:?}", message.data);
                    return Fault::Transient(why).into();
                }
            }
        }
    }
}

/// Subscribes, and subscribes again once lost, until the store is dropped.
async fn run(shared: Arc<Shared>) {
    let notifications = &shared.notifications;
    // A server the adapter cannot use may be a failover in progress, so none ends the attempts.
    let listen = async || match notifications.listen(&shared).await {
        Failure::Fault(fault) => Failed::Fault(fault),
        Failure::Config(m) | Failure::Provider(m) => Fault::Transient(m).into(),
        Failure::Redis(e) => Fault::Transient(e.to_string()).into(),
    };
    notifications.subscription.keep(shared.retry, listen).await
}
