//! What a run cost and its limits, as in the Rust host.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Store requests by kind, their total, and amounts by currency in nano-units.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meters {
    pub create: u64,
    pub cas: u64,
    pub get: u64,
    pub list: u64,
    pub delete: u64,
    pub requests: u64,
    #[serde(with = "decimal")]
    pub amounts: BTreeMap<String, u64>,
}

/// The chain's cost so far: its own store requests (`store`), its children's totals
/// (`children`) and its steps' charges by step name (`steps`); the top-level fields are the
/// total of the three. In JSON, as the core gives it, amounts are decimal strings.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cost {
    pub create: u64,
    pub cas: u64,
    pub get: u64,
    pub list: u64,
    pub delete: u64,
    pub requests: u64,
    #[serde(with = "decimal")]
    pub amounts: BTreeMap<String, u64>,
    pub store: Meters,
    pub children: Meters,
    #[serde(with = "steps")]
    pub steps: BTreeMap<String, BTreeMap<String, u64>>,
}

/// Amounts as decimal strings, as they may pass 2^53.
mod decimal {
    // § .:hzh3dr6yh@nbpbe
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        amounts: &BTreeMap<String, u64>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_map(amounts.iter().map(|(c, n)| (c, n.to_string())))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<String, u64>, D::Error> {
        let text = BTreeMap::<String, String>::deserialize(d)?;
        text.into_iter()
            .map(|(currency, n)| {
                let nano = n.parse().map_err(serde::de::Error::custom)?;
                Ok((currency, nano))
            })
            .collect()
    }
}

mod steps {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    struct Amounts(#[serde(with = "super::decimal")] BTreeMap<String, u64>);

    pub(super) fn serialize<S: Serializer>(
        steps: &BTreeMap<String, BTreeMap<String, u64>>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_map(steps.iter().map(|(step, a)| (step, Amounts(a.clone()))))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<BTreeMap<String, BTreeMap<String, u64>>, D::Error> {
        let steps = BTreeMap::<String, Amounts>::deserialize(d)?;
        Ok(steps.into_iter().map(|(step, a)| (step, a.0)).collect())
    }
}

/// Limits on a run's cost, by meter: `create`, `cas`, `get`, `list`, `delete`, `requests`, or a
/// currency code (`USD`), each limit at most `i64::MAX`.
///
/// ```
/// # extern crate substantial_wasm_sdk as substantial;
/// let budget = substantial::Budget::from([("requests", 1000), ("USD", 2_000_000_000)]);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Budget(pub(crate) BTreeMap<String, u64>);

impl<K: Into<String>, const N: usize> From<[(K, u64); N]> for Budget {
    fn from(limits: [(K, u64); N]) -> Self {
        limits.into_iter().collect()
    }
}

impl<K: Into<String>> FromIterator<(K, u64)> for Budget {
    fn from_iter<I: IntoIterator<Item = (K, u64)>>(limits: I) -> Self {
        Budget(limits.into_iter().map(|(m, l)| (m.into(), l)).collect())
    }
}
