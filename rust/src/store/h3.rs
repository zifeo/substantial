//! Waiting listings: a `ListObjectsV2` carrying the wait headers, answered with the
//! listing ETag of its page, and with the bodies of its small objects when it asks for them.

use std::sync::{Arc, Mutex};

use aws_sdk_s3::client::customize::CustomizableOperation;
use aws_sdk_s3::config::interceptors::{
    AfterDeserializationInterceptorContextRef, BeforeDeserializationInterceptorContextRef,
};
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::BoxError;
use aws_sdk_s3::operation::list_objects_v2::builders::ListObjectsV2FluentBuilder;
use aws_sdk_s3::operation::list_objects_v2::{ListObjectsV2Error, ListObjectsV2Output};
use base64::Engine;
use bytes::Bytes;

use super::retry::Fault;
use super::s3::PAGE;
use super::{ListWait, Object, Store, StoreFailure};

const WAIT_SECONDS: &str = "x-herald-wait-seconds";
const WAIT_ETAG: &str = "x-herald-wait-etag";
const LISTING_ETAG: &str = "x-herald-listing-etag";
const INLINE_BYTES: &str = "x-herald-inline-bytes";
const INLINE_COUNT: &str = "x-herald-inline-count";
/// The longest an h3 server holds a listing.
const MAX_WAIT_SECONDS: u32 = 20;
/// The largest object an h3 server inlines in a listing.
const MAX_INLINE_BYTES: u32 = 65_536;

type List =
    CustomizableOperation<ListObjectsV2Output, ListObjectsV2Error, ListObjectsV2FluentBuilder>;

/// The listing ETag of the answer and its inline count, read from its headers since the SDK's
/// output drops them, and its document when it carries bodies, which the SDK's output drops too.
#[derive(Clone, Debug, Default)]
pub(super) struct Answer(Arc<Mutex<Answered>>);

#[derive(Debug, Default)]
struct Answered {
    /// The listing asked for bodies: a count the server sends unasked is not read.
    asked: bool,
    etag: Option<String>,
    inline_count: Option<String>,
    document: Option<Bytes>,
}

impl Answer {
    pub(super) fn etag(&self) -> Result<String, Fault> {
        self.0
            .lock()
            .expect("never poisoned")
            .etag
            .clone()
            .ok_or_else(|| {
                Fault::Permanent(format!(
                    "a waiting listing was answered without {LISTING_ETAG}: \
                 the h3:// URL names a server whose listings cannot wait"
                ))
            })
    }

    /// The bodies the answer carried, by full key, each with the ETag its entry lists, which is
    /// the one a GetObject of that version answers.
    pub(super) fn inlined(
        &self,
        out: &ListObjectsV2Output,
    ) -> Result<Vec<(String, Object)>, Fault> {
        // § yqchtxhbj@0q1nt
        let answered = self.0.lock().expect("never poisoned");
        // A server without the extension answers the listing alone.
        // § one yqchtxhbj.a@vtf5g
        let Some(count) = &answered.inline_count else {
            return Ok(Vec::new());
        };
        let document = answered.document.as_deref().unwrap_or_default();
        let entries = bodies(document, out.contents().len())?;
        let mut inlined = Vec::new();
        for (object, body) in out.contents().iter().zip(entries) {
            let Some(body) = body else { continue };
            let key = object.key().unwrap_or_default();
            let etag = object.e_tag().ok_or_else(|| {
                Fault::Permanent(format!("listed {key:?} with a body and no ETag"))
            })?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(body)
                .map_err(|e| Fault::Permanent(format!("the body listed of {key:?}: {e}")))?;
            let etag = etag.to_owned();
            inlined.push((
                key.to_owned(),
                Object {
                    bytes: bytes.into(),
                    etag,
                },
            ));
        }
        if inlined.len().to_string() != *count {
            // § yqchtxhbj.a@hacaa
            return Err(Fault::Permanent(format!(
                "a listing answered {INLINE_COUNT} {count} with {} bodies",
                inlined.len()
            )));
        }
        Ok(inlined)
    }
}

/// The text of each body element of a listing's `entries` `<Contents>`, in their order, an empty
/// element written either way. A key is escaped in the document, so `</Contents>` closes an
/// entry and nothing else.
fn bodies(document: &[u8], entries: usize) -> Result<Vec<Option<&[u8]>>, Fault> {
    const END: &[u8] = b"</Contents>";
    const OPEN: &[u8] = b"<HeraldBody";
    const CLOSE: &[u8] = b"</HeraldBody>";
    let find = |hay: &[u8], needle: &[u8]| hay.windows(needle.len()).position(|w| w == needle);
    let mut found = Vec::with_capacity(entries);
    let mut rest = document;
    while let Some(end) = find(rest, END) {
        let entry = &rest[..end];
        let body = match find(entry, OPEN) {
            Some(open) => {
                let unclosed =
                    || Fault::Permanent("a listing's document holds an unclosed body".into());
                let tag = &entry[open + OPEN.len()..];
                let gt = find(tag, b">").ok_or_else(unclosed)?;
                if tag[..gt].ends_with(b"/") {
                    Some(&tag[..0])
                } else {
                    let body = &tag[gt + 1..];
                    Some(&body[..find(body, CLOSE).ok_or_else(unclosed)?])
                }
            }
            None => None,
        };
        found.push(body);
        rest = &rest[end + END.len()..];
    }
    if found.len() != entries {
        return Err(Fault::Permanent(format!(
            "a listing's document holds {} entries, its page {entries}",
            found.len()
        )));
    }
    Ok(found)
}

impl Intercept for Answer {
    fn name(&self) -> &'static str {
        "ListingEtag"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let headers = context.response().headers();
        let mut answered = self.0.lock().expect("never poisoned");
        answered.etag = headers.get(LISTING_ETAG).map(str::to_owned);
        if answered.asked {
            answered.inline_count = headers.get(INLINE_COUNT).map(str::to_owned);
        }
        Ok(())
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let mut answered = self.0.lock().expect("never poisoned");
        if answered.inline_count.is_some() {
            // Read whole before it was deserialized, as the answer of any operation that streams
            // nothing.
            let document = context.response().body().bytes().unwrap_or_default();
            answered.document = Some(Bytes::copy_from_slice(document));
        }
        Ok(())
    }
}

/// Adds the wait headers to a listing, and asks for the bodies of its objects of at most
/// `MAX_INLINE_BYTES` when `inline`. `mutate_request` runs before signing, so SigV4 covers them.
pub(super) fn wait(
    list: List,
    max_keys: u32,
    wait: &ListWait,
    inline: bool,
) -> Result<(List, Answer), Fault> {
    // The listing ETag covers one page, so a waiting listing is never continued.
    if max_keys > PAGE {
        return Err(Fault::Permanent(format!(
            "a waiting listing takes at most {PAGE} keys, not {max_keys}"
        )));
    }
    if wait.seconds > MAX_WAIT_SECONDS {
        return Err(Fault::Permanent(format!(
            "a waiting listing waits at most {MAX_WAIT_SECONDS} s, not {} s",
            wait.seconds
        )));
    }
    if let Some(etag) = &wait.etag
        && !etag.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(Fault::Permanent(format!(
            "the listing etag {etag:?} cannot be sent in {WAIT_ETAG}"
        )));
    }
    let (seconds, etag) = (wait.seconds.to_string(), wait.etag.clone());
    let answer = Answer(Arc::new(Mutex::new(Answered {
        asked: inline,
        ..Answered::default()
    })));
    let list = list
        .mutate_request(move |request| {
            let headers = request.headers_mut();
            headers.insert(WAIT_SECONDS, seconds.clone());
            if let Some(etag) = &etag {
                headers.insert(WAIT_ETAG, etag.clone());
            }
            if inline {
                // § yqchtxhbj@7zjam
                headers.insert(INLINE_BYTES, MAX_INLINE_BYTES.to_string());
            }
        })
        .interceptor(answer.clone());
    Ok((list, answer))
}

/// What a listing of a key alone answered: its etag, and the key's value when the answer carried
/// it.
pub(crate) struct Changed {
    pub(crate) etag: String,
    pub(crate) value: Option<Object>,
}

/// The etag of a listing of `key` alone, waited on until it differs from `etag` or for
/// `MAX_WAIT_SECONDS`, and answered at once without one, with the key's value when the store
/// inlined it. A rewrite of the key changes the etag, so a wait on a chain's head sees each commit
/// as it lands, in one request per `MAX_WAIT_SECONDS` meanwhile.
pub(crate) async fn listing_changed(
    store: &dyn Store,
    key: &str,
    etag: Option<String>,
) -> Result<Changed, StoreFailure> {
    let seconds = if etag.is_some() { MAX_WAIT_SECONDS } else { 0 };
    let wait = ListWait {
        etag,
        seconds,
        inline: true,
    };
    let mut page = store.list(key, None, 1, Some(wait)).await?;
    let etag = page.etag.ok_or_else(|| {
        StoreFailure::new(format!("a waiting listing answered without {LISTING_ETAG}"))
    })?;
    Ok(Changed {
        etag,
        value: page.inline.remove(key),
    })
}
