use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::{Error, Result};
use crate::proto::layout::v1::Time;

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

pub(crate) fn now() -> Time {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before 1970")
        .as_millis();
    Time { ms: ms as i64 }
}

pub(crate) fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).expect("duration fits in u64 milliseconds")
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

/// How far `at` lies ahead of `now`, zero when it has passed.
pub(crate) fn until(at: &Time, now: &Time) -> Duration {
    Duration::from_millis(u64::try_from(at.ms - now.ms).unwrap_or(0))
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
