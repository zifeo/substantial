//! The listings that wait, shared by the stores that can tell one when a key changed.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

/// The longest a connection to a store takes.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The listings waiting, by the prefix they list.
#[derive(Default)]
pub(crate) struct Waiters {
    waiting: Mutex<HashMap<u64, (String, Arc<Notify>)>>,
    next: AtomicU64,
}

/// A wait registered under a prefix, removed when dropped.
pub struct Watch<'a> {
    waiters: &'a Waiters,
    id: u64,
    notify: Arc<Notify>,
}

impl Watch<'_> {
    /// Returns once a key under the prefix changed, or may have, since the watch was made.
    pub(crate) async fn woken(&self) {
        self.notify.notified().await
    }
}

impl Drop for Watch<'_> {
    fn drop(&mut self) {
        let mut waiting = self.waiters.waiting.lock().expect("never poisoned");
        waiting.remove(&self.id);
    }
}

impl Waiters {
    /// A wait woken once a key under `prefix` changes, from now on.
    pub(crate) fn watch(&self, prefix: &str) -> Watch<'_> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let notify = Arc::new(Notify::new());
        self.waiting
            .lock()
            .expect("never poisoned")
            .insert(id, (prefix.to_owned(), notify.clone()));
        Watch {
            waiters: self,
            id,
            notify,
        }
    }

    #[cfg(feature = "sqlite")]
    pub(crate) fn is_empty(&self) -> bool {
        self.waiting.lock().expect("never poisoned").is_empty()
    }

    /// Wakes the listings `key` concerns, or every one for `None`.
    pub(crate) fn wake(&self, key: Option<&str>) {
        for (prefix, notify) in self.waiting.lock().expect("never poisoned").values() {
            if key.is_none_or(|k| k.starts_with(prefix.as_str())) {
                notify.notify_one();
            }
        }
    }
}

/// The etag of a waiting listing's page: its keys, their ETags, and whether more follow, so a page
/// changes when a key under it is added, removed or rewritten; as every host computes it.
pub(crate) fn page_etag<'a>(
    page: impl IntoIterator<Item = (&'a str, Option<&'a [u8]>)>,
    more: bool,
) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for (key, etag) in page {
        for part in [key.as_bytes(), etag.unwrap_or_default()] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
    }
    digest.update([u8::from(more)]);
    hex::encode(digest.finalize())[..16].to_owned()
}

#[cfg(any(feature = "redis", feature = "postgres"))]
pub(crate) use subscription::Subscription;

#[cfg(any(feature = "redis", feature = "postgres"))]
mod subscription {
    use std::future::Future;
    use std::sync::Mutex;

    use tokio::sync::watch;
    use tokio::task::JoinHandle;

    use super::{CONNECT_TIMEOUT, Waiters, Watch};
    use crate::settings::StoreRetry;
    use crate::store::retry::{Failed, Fault};

    #[derive(Clone)]
    enum State {
        Unsubscribed,
        Subscribed,
        Refused(String),
    }

    /// The store's one subscription to the keys written in its namespace, demultiplexed to the
    /// listings that wait.
    ///
    /// A lost subscription wakes every listing waiting on it, so each lists again once subscribed
    /// anew: no notification is missed between a listing's page and its wait.
    pub(crate) struct Subscription {
        pub(crate) channel: String,
        pub(crate) waiters: Waiters,
        state: watch::Sender<State>,
        error: Mutex<String>,
        task: Mutex<Option<JoinHandle<()>>>,
    }

    impl Subscription {
        pub(crate) fn new(channel: String) -> Self {
            Subscription {
                channel,
                waiters: Waiters::default(),
                state: watch::Sender::new(State::Unsubscribed),
                error: Mutex::new("not subscribed yet".into()),
                task: Mutex::default(),
            }
        }

        /// A wait woken once a key under `prefix` changes, or the subscription is lost, from now
        /// on. `keep` starts the task that keeps the subscription, which the first wait does.
        pub(crate) async fn watch(
            &self,
            prefix: &str,
            keep: impl FnOnce() -> JoinHandle<()>,
        ) -> Result<Watch<'_>, Failed> {
            self.task
                .lock()
                .expect("never poisoned")
                .get_or_insert_with(keep);
            // Registered before the subscription is known ready, so a loss in between wakes it.
            let watch = self.waiters.watch(prefix);
            let mut state = self.state.subscribe();
            let known = state.wait_for(|state| !matches!(state, State::Unsubscribed));
            let Ok(known) = tokio::time::timeout(2 * CONNECT_TIMEOUT, known).await else {
                let error = self.error.lock().expect("never poisoned").clone();
                return Err(Fault::Transient(format!(
                    "no subscription to {}: {error}",
                    self.channel
                ))
                .into());
            };
            match &*known.expect("its sender is in self") {
                State::Refused(why) => Err(Failed::Config(why.clone())),
                _ => Ok(watch),
            }
        }

        /// Lets the listings wait, called by `listen` once subscribed.
        pub(crate) fn subscribed(&self) {
            self.state.send_replace(State::Subscribed);
        }

        /// Subscribes with `listen`, and again once lost, until a store that never had a
        /// subscription refuses one. `listen` calls `subscribed`, wakes the waiters of the keys it
        /// hears of, and answers why the subscription was lost.
        pub(crate) async fn keep<F, Fut>(&self, retry: StoreRetry, listen: F)
        where
            F: Fn() -> Fut,
            Fut: Future<Output = Failed>,
        {
            let mut delay = retry.initial;
            let mut subscribed_once = false;
            loop {
                let lost = listen().await;
                let subscribed = matches!(*self.state.borrow(), State::Subscribed);
                subscribed_once |= subscribed;
                let error = match lost {
                    // Of a store that once subscribed, it says where a failover is, not what the
                    // store is.
                    Failed::Config(m) if !subscribed_once => {
                        self.state.send_replace(State::Refused(m));
                        return;
                    }
                    Failed::Config(m) => m,
                    Failed::Fault(fault) => fault.to_string(),
                };
                tracing::debug!("subscription to {} lost: {error}", self.channel);
                *self.error.lock().expect("never poisoned") = error;
                self.state.send_replace(State::Unsubscribed);
                self.waiters.wake(None);
                if subscribed {
                    delay = retry.initial;
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(retry.max);
            }
        }

        pub(crate) fn stop(&self) {
            if let Some(task) = self.task.lock().expect("never poisoned").take() {
                task.abort();
            }
        }
    }
}

#[cfg(all(test, any(feature = "sqlite", feature = "postgres")))]
mod tests {
    #[cfg(feature = "postgres")]
    use super::*;

    #[test]
    fn etags_are_the_hosts_shared_digest() {
        use super::page_etag;
        // Python's `_page_etag(["runs/a", "runs/b"], [b"0123", None], True)`.
        let page = [("runs/a", Some(&b"0123"[..])), ("runs/b", None)];
        assert_eq!(page_etag(page, true), "ea4628c48d64bf4d");
        assert_ne!(page_etag(page, true), page_etag(page, false));
        assert_ne!(
            page_etag([("ab", None)], false),
            page_etag([("a", None), ("b", None)], false)
        );
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(start_paused = true)]
    async fn a_refusal_counts_only_before_the_first_subscription() {
        use crate::settings::STORE_RETRY;
        use crate::store::retry::{Failed, Fault};

        let asked = Arc::new(AtomicU64::new(0));
        let subscription = Arc::new(Subscription::new("c".into()));
        let keep = {
            let (asked, subscription) = (asked.clone(), subscription.clone());
            async move {
                let listen = async || match asked.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        subscription.subscribed();
                        // Until the wait below has read the state.
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        Failed::from(Fault::Transient("lost".into()))
                    }
                    1 => Failed::Config("a standby".into()),
                    _ => {
                        subscription.subscribed();
                        std::future::pending().await
                    }
                };
                subscription.keep(STORE_RETRY, listen).await
            }
        };
        let watch = subscription.watch("k", || tokio::spawn(keep)).await;
        let lost = watch.unwrap_or_else(|_| panic!("subscribed"));
        lost.woken().await;
        let again = || unreachable!("one task keeps the subscription");
        assert!(subscription.watch("k", again).await.is_ok());
        assert_eq!(asked.load(Ordering::SeqCst), 3, "after a refusal");
        subscription.stop();

        let subscription = Arc::new(Subscription::new("c".into()));
        let kept = subscription.clone();
        let keep = async move {
            let refused = async || Failed::Config("a pooler".into());
            kept.keep(STORE_RETRY, refused).await
        };
        let first = subscription.watch("k", || tokio::spawn(keep)).await;
        assert!(matches!(first, Err(Failed::Config(m)) if m == "a pooler"));
        let second = subscription.watch("k", || unreachable!()).await;
        assert!(matches!(second, Err(Failed::Config(m)) if m == "a pooler"));
    }
}
