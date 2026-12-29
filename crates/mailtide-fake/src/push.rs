//! Debounced push webhook notifier for external mailbox mutations.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::task::AbortHandle;

/// Debounces and posts `{emailAddress, historyId}` notifications to a configured webhook URL.
#[derive(Clone, Debug)]
pub(crate) struct PushNotifier {
    url: Option<String>,
    debounce: Duration,
    client: Option<reqwest::Client>,
    pending: Arc<Mutex<BTreeMap<String, u64>>>,
    tasks: Arc<Mutex<BTreeMap<u64, AbortHandle>>>,
    next_gen: Arc<AtomicU64>,
}

impl PushNotifier {
    /// Build a notifier posting to `url` (or a no-op if `None`).
    pub(crate) fn new(url: Option<String>, debounce: Duration) -> Self {
        let client = url.as_ref().map(|_| {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .connect_timeout(Duration::from_secs(2))
                .build()
                .expect("reqwest client")
        });
        Self {
            url,
            debounce,
            client,
            pending: Arc::new(Mutex::new(BTreeMap::new())),
            tasks: Arc::new(Mutex::new(BTreeMap::new())),
            next_gen: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Configured webhook URL, if any.
    pub(crate) fn url(&self) -> Option<&str> {
        self.url.as_deref()
    }

    /// Schedule a debounced notification for `(email, history_id)`.
    pub(crate) fn notify(&self, email: String, history_id: u64) {
        let (Some(url), Some(client)) = (self.url.clone(), self.client.clone()) else {
            return;
        };
        let should_spawn = {
            let mut map = self.pending.lock().expect("pending lock");
            match map.entry(email.clone()) {
                Entry::Occupied(mut occ) => {
                    let h = occ.get_mut();
                    *h = (*h).max(history_id);
                    false
                }
                Entry::Vacant(vac) => {
                    vac.insert(history_id);
                    true
                }
            }
        };
        if !should_spawn {
            return;
        }
        let pending = Arc::clone(&self.pending);
        let tasks = Arc::clone(&self.tasks);
        let debounce = self.debounce;
        let generation = self.next_gen.fetch_add(1, Ordering::Relaxed) + 1;

        let mut task_map = self.tasks.lock().expect("push tasks lock");
        let handle = tokio::spawn(async move {
            tokio::time::sleep(debounce).await;
            let latest = {
                let mut map = pending.lock().expect("pending lock");
                map.remove(&email)
            };
            if let Some(hid) = latest {
                let payload = json!({
                    "emailAddress": email,
                    "historyId": hid.to_string(),
                })
                .to_string();
                let _ = client
                    .post(&url)
                    .header("content-type", "application/json")
                    .body(payload)
                    .send()
                    .await;
            }
            let mut map = tasks.lock().expect("push tasks lock");
            map.remove(&generation);
        });
        task_map.insert(generation, handle.abort_handle());
    }

    /// Immediately fire a push webhook (used by explicit `/_control/accounts/{email}/push`).
    pub(crate) async fn push_now(&self, email: &str, history_id: u64) -> Result<u16, String> {
        let (Some(url), Some(client)) = (self.url.as_deref(), self.client.as_ref()) else {
            return Err("no push_url configured on fake server".to_owned());
        };
        let payload = json!({
            "emailAddress": email,
            "historyId": history_id.to_string(),
        })
        .to_string();
        let resp = client
            .post(url)
            .header("content-type", "application/json")
            .body(payload)
            .send()
            .await
            .map_err(|e| format!("push request failed: {e}"))?;
        Ok(resp.status().as_u16())
    }

    /// Cancel all pending debounced push tasks (called on shutdown / drop).
    pub(crate) fn abort_all(&self) {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pending.clear();
        let mut tasks = self
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, handle) in std::mem::take(&mut *tasks) {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt as _;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    #[test]
    fn none_push_url_skips_client_construction() {
        let notifier = PushNotifier::new(None, Duration::from_millis(50));
        assert!(notifier.client.is_none());
        assert!(notifier.url().is_none());
    }

    #[tokio::test]
    async fn notify_keeps_monotonic_max_history_id() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let received = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let delivered = Arc::new(tokio::sync::Notify::new());
        let recv_clone = Arc::clone(&received);
        let delivered_clone = Arc::clone(&delivered);
        let srv = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let recv = Arc::clone(&recv_clone);
                    let done = Arc::clone(&delivered_clone);
                    async move {
                        let body = req.into_body().collect().await.expect("body").to_bytes();
                        let val: serde_json::Value = serde_json::from_slice(&body).expect("json");
                        recv.lock().expect("lock").push(val);
                        done.notify_one();
                        Ok::<_, std::io::Error>(http::Response::new(http_body_util::Full::new(
                            bytes::Bytes::from_static(b"ok"),
                        )))
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            }
        });

        let notifier = PushNotifier::new(Some(format!("http://{addr}")), Duration::from_millis(15));
        // Out-of-order updates: 25 followed by 12 must NOT regress to 12.
        notifier.notify("alice@example.com".to_owned(), 25);
        notifier.notify("alice@example.com".to_owned(), 12);
        notifier.notify("alice@example.com".to_owned(), 19);

        tokio::time::timeout(Duration::from_secs(2), delivered.notified())
            .await
            .expect("push webhook delivered");
        let payloads = received.lock().expect("lock").clone();
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0]["emailAddress"], "alice@example.com");
        assert_eq!(payloads[0]["historyId"], "25");
        srv.abort();
    }

    #[tokio::test]
    async fn abort_all_cancels_pending_push() {
        let notifier = PushNotifier::new(
            Some("http://127.0.0.1:9".to_owned()),
            Duration::from_secs(60),
        );
        notifier.notify("alice@example.com".to_owned(), 7);
        assert_eq!(notifier.tasks.lock().expect("lock").len(), 1);
        notifier.abort_all();
        assert!(notifier.pending.lock().expect("lock").is_empty());
        assert!(notifier.tasks.lock().expect("lock").is_empty());
    }
}
