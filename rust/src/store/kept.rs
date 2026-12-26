//! The values a store wrote last, so that the next write of a key sends only what changed.

use std::collections::{BTreeMap, HashMap};

use bytes::Bytes;

/// A value is compared, and sent, by parts of this size.
pub(crate) const PART_BYTES: usize = 1024;
/// The most bytes of values a store keeps.
const KEPT_BYTES: usize = 64 << 20;

/// The parts of a value by number, one empty part for an empty value, without those `over` holds.
pub(crate) fn changed<'a>(data: &'a [u8], over: Option<&[u8]>) -> Vec<(usize, &'a [u8])> {
    let count = data.len().div_ceil(PART_BYTES).max(1);
    (0..count)
        .map(|n| (n, part(data, n)))
        .filter(|(n, bytes)| over.is_none_or(|over| part(over, *n) != *bytes))
        .collect()
}

/// What `changed` answers as ranges, each at its offset, those that touch joined.
#[cfg(feature = "redis")]
pub(crate) fn ranges<'a>(data: &'a [u8], over: &[u8]) -> Vec<(usize, &'a [u8])> {
    let mut found: Vec<(usize, &[u8])> = Vec::new();
    for (n, part) in changed(data, Some(over)) {
        let at = n * PART_BYTES;
        match found.last_mut() {
            Some((from, range)) if *from + range.len() == at => {
                *range = &data[*from..at + part.len()];
            }
            _ => found.push((at, part)),
        }
    }
    found
}

fn part(data: &[u8], n: usize) -> &[u8] {
    let from = (n * PART_BYTES).min(data.len());
    &data[from..(from + PART_BYTES).min(data.len())]
}

struct Value {
    etag: String,
    data: Bytes,
    /// Its place in `order`.
    turn: u64,
}

/// The last values a store wrote, each under its ETag: an ETag names one value for good, so one
/// kept is never wrong, only of no use once another write replaced it.
pub(crate) struct Kept {
    values: HashMap<String, Value>,
    /// The keys by when they were written, the oldest first.
    order: BTreeMap<u64, String>,
    turn: u64,
    bytes: usize,
    most: usize,
}

impl Default for Kept {
    fn default() -> Self {
        Self::within(KEPT_BYTES)
    }
}

impl Kept {
    fn within(most: usize) -> Self {
        Self {
            values: HashMap::new(),
            order: BTreeMap::new(),
            turn: 0,
            bytes: 0,
            most,
        }
    }

    pub(crate) fn get(&self, key: &str, etag: &str) -> Option<Bytes> {
        let kept = self.values.get(key)?;
        (kept.etag == etag).then(|| kept.data.clone())
    }

    pub(crate) fn wrote(&mut self, key: &str, etag: &str, data: &Bytes, expiry: Option<u32>) {
        self.forget(key);
        // A value that expires is a run's last, and one of a single part is sent whole anyway.
        if expiry.is_some() || data.len() <= PART_BYTES {
            return;
        }
        self.turn += 1;
        self.bytes += data.len();
        self.order.insert(self.turn, key.to_owned());
        let value = Value {
            etag: etag.to_owned(),
            data: data.clone(),
            turn: self.turn,
        };
        self.values.insert(key.to_owned(), value);
        // § one ksfa1x0et.a@767an
        while self.bytes > self.most {
            let (_, oldest) = self.order.pop_first().expect("bytes are kept");
            let dropped = self.values.remove(&oldest).expect("a key in order is kept");
            self.bytes -= dropped.data.len();
        }
    }

    pub(crate) fn forget(&mut self, key: &str) {
        if let Some(kept) = self.values.remove(key) {
            self.order.remove(&kept.turn);
            self.bytes -= kept.data.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_compared_by_parts() {
        let old = vec![7; 2500];
        let mut new = old.clone();
        new[1100] = 8;
        new.extend([9; 100]);
        assert_eq!(
            changed(&new, Some(&old)),
            [(1, &new[1024..2048]), (2, &new[2048..])]
        );
        assert_eq!(changed(&old, Some(&old)), []);
        assert_eq!(changed(&old, None).len(), 3);
        assert_eq!(changed(&old[..2000], Some(&old)), [(1, &old[1024..2000])]);
        assert_eq!(changed(&[], None), [(0, &[][..])]);
        assert_eq!(changed(&new[..2048], Some(&old)).len(), 1);
    }

    #[test]
    #[cfg(feature = "redis")]
    fn ranges_that_touch_are_joined() {
        let old = vec![7; 5000];
        let mut new = old.clone();
        for at in [0, 3000, 3100, 5000 - 1] {
            new[at] = 8;
        }
        let expected = [
            (0, &new[..1024]),
            (2048, &new[2048..4096]),
            (4096, &new[4096..]),
        ];
        let joined = [expected[0], (2048, &new[2048..])];
        assert_ne!(ranges(&new, &old), expected);
        assert_eq!(ranges(&new, &old), joined);
        assert_eq!(ranges(&old, &old), []);
    }

    #[test]
    fn a_store_keeps_a_bounded_size_of_the_values_it_wrote() {
        let mut kept = Kept::within(10_000);
        let value = |n: usize| Bytes::from(vec![0; n]);
        kept.wrote("a", "1", &value(6000), None);
        kept.wrote("b", "1", &value(4000), None);
        kept.wrote("a", "2", &value(5000), None);
        assert!(kept.get("a", "1").is_none() && kept.get("a", "2").is_some());
        kept.wrote("c", "1", &value(2000), None);
        assert!(kept.get("b", "1").is_none(), "the one written longest ago");
        assert!(kept.get("a", "2").is_some() && kept.get("c", "1").is_some());
        assert_eq!(kept.bytes, 7000);
        kept.wrote("c", "2", &value(2000), Some(1));
        kept.wrote("d", "1", &value(PART_BYTES), None);
        assert!(kept.get("c", "2").is_none() && kept.get("d", "1").is_none());
        kept.wrote("e", "1", &value(10_001), None);
        assert_eq!((kept.bytes, kept.values.len(), kept.order.len()), (0, 0, 0));
    }
}
