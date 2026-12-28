//! What the host and the Wasm SDK do alike, written once: the SDK, which cannot depend on the host,
//! links this folder as its own.

pub(crate) mod cost;
pub(crate) mod json;

use std::time::Duration;

use crate::error::{Error, Result};

pub const fn seconds(n: u64) -> Duration {
    Duration::from_secs(n)
}

pub const fn minutes(n: u64) -> Duration {
    Duration::from_secs(n * 60)
}

pub const fn hours(n: u64) -> Duration {
    Duration::from_secs(n * 3600)
}

pub const fn days(n: u64) -> Duration {
    Duration::from_secs(n * 86_400)
}

/// The milliseconds of a duration the code gives, taken to the microsecond. One past u64 is past
/// the longest a call carries, so it saturates to a value the scheduler refuses with
/// `InvalidArgument`.
pub(crate) fn call_millis(d: Duration) -> Result<u64> {
    let micros = (d.as_nanos() + 500) / 1000;
    // § b60bm4szk.a@cn7ps
    if !micros.is_multiple_of(1000) {
        return Err(Error::InvalidArgument(format!(
            "a duration is a whole number of milliseconds, not {d:?}"
        )));
    }
    Ok(u64::try_from(micros / 1000).unwrap_or(u64::MAX))
}

/// An error that fails a step at once, attempts left or not.
#[derive(Debug)]
pub struct Permanent(pub Box<dyn std::error::Error + Send + Sync>);

impl Permanent {
    pub fn new(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self(e.into())
    }
}

impl std::fmt::Display for Permanent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for Permanent {}

/// The message of the error an attempt failed with, and whether it is final, a `Permanent`.
pub(crate) fn failed<E>(e: E) -> (String, bool)
where
    E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
{
    // § one epxcjcz4s.a@160sa
    // An `anyhow::Error` turned into a box hides the error it wraps from `downcast_ref`.
    let wrapped = (&e as &dyn std::any::Any)
        .downcast_ref::<anyhow::Error>()
        .is_some_and(|e| e.is::<Permanent>());
    let e = e.into();
    (e.to_string(), wrapped || e.is::<Permanent>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duration_is_taken_to_the_microsecond() {
        assert_eq!(call_millis(Duration::from_secs_f64(1.1)).unwrap(), 1100);
        assert_eq!(
            call_millis(Duration::from_nanos(1_100_000_400)).unwrap(),
            1100
        );
        for fraction in [
            Duration::from_micros(1600),
            Duration::from_micros(400),
            Duration::from_nanos(1_100_000_600),
        ] {
            let Err(Error::InvalidArgument(m)) = call_millis(fraction) else {
                panic!("{fraction:?} is refused")
            };
            assert_eq!(
                m,
                format!("a duration is a whole number of milliseconds, not {fraction:?}")
            );
        }
    }
}
