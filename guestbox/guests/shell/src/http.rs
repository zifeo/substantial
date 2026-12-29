//! `curl` and `wget`: the shell writes the request, and the embedder's call `http` makes it.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bashkit::{HttpResponse, HttpTransport, HttpTransportError, HttpTransportRequest};
use serde_json::{Value, json};
use tokio::sync::oneshot::{Sender, channel};

use crate::Failure;

/// The name of the call, which a script has the network by.
pub const CALL: &str = "http";

type Answer = Result<Value, Failure>;

/// The requests that no call was made for yet, each with where its answer goes. Commands in the
/// background make several at once, and a turn of the shell asks for one.
#[derive(Clone, Default)]
pub struct Http(Arc<Mutex<VecDeque<(Value, Sender<Answer>)>>>);

impl Http {
    fn asked(&self) -> MutexGuard<'_, VecDeque<(Value, Sender<Answer>)>> {
        self.0.lock().expect("one thread")
    }

    pub fn next(&self) -> Option<(Value, Sender<Answer>)> {
        self.asked().pop_front()
    }

    /// Forgets the requests of a script that ended.
    pub fn clear(&self) {
        self.asked().clear();
    }
}

/// Bytes as a text, or as `{ "base64": ".." }` where they are none.
pub fn crossing(bytes: &[u8]) -> Value {
    match str::from_utf8(bytes) {
        Ok(text) => text.into(),
        Err(_) => json!({ "base64": STANDARD.encode(bytes) }),
    }
}

/// The bytes that `crossing` wrote, `None` for any other value.
pub fn crossed(given: &Value) -> Option<Vec<u8>> {
    match given {
        Value::String(text) => Some(text.clone().into_bytes()),
        Value::Object(fields) if fields.len() == 1 => {
            STANDARD.decode(fields.get("base64")?.as_str()?).ok()
        }
        _ => None,
    }
}

fn response(given: &Value) -> Option<HttpResponse> {
    let headers = match given.get("headers") {
        None => Vec::new(),
        Some(given) => {
            let header =
                |(name, value): (&String, &Value)| Some((name.clone(), value.as_str()?.to_owned()));
            given
                .as_object()?
                .iter()
                .map(header)
                .collect::<Option<_>>()?
        }
    };
    let body = match given.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(body) => crossed(body)?,
    };
    Some(HttpResponse {
        status: given.get("status")?.as_u64()?.try_into().ok()?,
        headers,
        body,
    })
}

// § one hkmgvk9k6@21hvb
#[async_trait::async_trait]
impl HttpTransport for Http {
    async fn execute(
        &self,
        request: HttpTransportRequest,
    ) -> Result<HttpResponse, HttpTransportError> {
        let (answer, answered) = channel();
        let request = json!({
            "method": request.method.as_str(),
            "url": request.url,
            "headers": request.headers,
            "body": request.body.map(|body| crossing(&body)),
        });
        self.asked().push_back((request, answer));
        let answer = answered
            .await
            .map_err(|_| HttpTransportError::Transport("the script ended".into()))?;
        match answer {
            Ok(given) => response(&given).ok_or_else(|| {
                HttpTransportError::Transport("the embedder's answer is no response".into())
            }),
            Err(Failure { message }) => Err(HttpTransportError::Denied(message)),
        }
    }
}
