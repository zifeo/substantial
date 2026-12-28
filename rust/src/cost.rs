//! What runs cost: the store's prices, the chain's cost as `c.cost()` returns it, and budgets.

use crate::error::{Error, Result};
use crate::proto::boundary::v1 as b;
use crate::proto::layout::v1 as layout;
use crate::shared::cost::Budget;

/// The largest amount or limit, as the core counts them.
const MAX: u64 = i64::MAX as u64;

/// What the store charges: integer nano-units of `currency` per 1,000 requests of each kind
/// (`create` and `cas` are S3's PUT class, `get` its GET class, `list` its LIST class). A request
/// costs its share rounded up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prices {
    pub currency: String,
    pub create: u64,
    pub cas: u64,
    pub get: u64,
    pub list: u64,
    pub delete: u64,
}

impl Prices {
    /// A shipped price table: `aws-s3-standard-us-east-1-2026-11-09`.
    pub fn named(name: &str) -> Result<Prices> {
        match name {
            // Source: https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json,
            // price list version 20261109154310 (published 2026-11-09), read 2026-11-15: S3
            // Standard, US East (N. Virginia), "$0.005 per 1,000 PUT, COPY, POST, or LIST
            // requests", "$0.004 per 10,000 GET and all other requests"; DELETE is free
            // (https://aws.amazon.com/s3/pricing/, "DELETE and CANCEL requests are free").
            "aws-s3-standard-us-east-1-2026-11-09" => Ok(Prices {
                currency: "USD".into(),
                create: 5_000_000,
                cas: 5_000_000,
                get: 400_000,
                list: 5_000_000,
                delete: 0,
            }),
            _ => Err(Error::ConfigError(format!("no price table named {name:?}"))),
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if !is_currency(&self.currency) {
            return Err(Error::ConfigError(format!(
                "prices: the currency {:?} is not three uppercase ASCII letters",
                self.currency
            )));
        }
        let fields = [
            ("create", self.create),
            ("cas", self.cas),
            ("get", self.get),
            ("list", self.list),
            ("delete", self.delete),
        ];
        if let Some((kind, price)) = fields.iter().find(|(_, p)| *p > MAX) {
            return Err(Error::ConfigError(format!(
                "prices: {kind} is {price}, over the limit of {MAX}"
            )));
        }
        Ok(())
    }

    /// What `attempts` requests of the store operation `op` cost.
    pub(crate) fn of(&self, op: &str, attempts: u32) -> Amount {
        // § vg9yp9xsf@khxbn
        let per_1000 = match op {
            "create" => self.create,
            "cas" => self.cas,
            "get" => self.get,
            "list" => self.list,
            "delete" => self.delete,
            other => unreachable!("no store operation {other}"),
        };
        Amount {
            currency: self.currency.clone(),
            nano: per_1000.div_ceil(1000) * u64::from(attempts),
        }
    }

    pub(crate) fn to_proto(&self) -> b::Prices {
        b::Prices {
            currency: self.currency.clone(),
            create: self.create,
            get: self.get,
            list: self.list,
            delete: self.delete,
            cas: self.cas,
        }
    }
}

fn is_currency(code: &str) -> bool {
    code.len() == 3 && code.bytes().all(|c| c.is_ascii_uppercase())
}

/// An integer amount of nano-units of a currency.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Amount {
    pub currency: String,
    pub nano: u64,
}

impl Budget {
    /// Its limits as the core takes them, sorted by meter; `InvalidArgument` for a malformed
    /// meter or limit.
    pub(crate) fn to_proto(&self) -> Result<layout::Budget> {
        let request = ["create", "cas", "get", "list", "delete", "requests"];
        let mut limits = Vec::new();
        for (meter, limit) in &self.0 {
            if !request.contains(&meter.as_str()) && !is_currency(meter) {
                return Err(Error::InvalidArgument(format!(
                    "the budget meter {meter:?} is none of create, cas, get, list, delete, \
                     requests or a currency of three uppercase letters"
                )));
            }
            if *limit > MAX {
                return Err(Error::InvalidArgument(format!(
                    "the budget limit of {meter} is {limit}, over the limit of {MAX}"
                )));
            }
            limits.push(layout::Limit {
                meter: meter.clone(),
                limit: *limit,
            });
        }
        Ok(layout::Budget { limits })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cost;

    #[test]
    fn the_named_table_and_its_shares() {
        let p = Prices::named("aws-s3-standard-us-east-1-2026-11-09").unwrap();
        assert_eq!(p.of("create", 2).nano, 10_000);
        assert_eq!(p.of("get", 1).nano, 400);
        assert_eq!(p.of("delete", 3).nano, 0);
        let odd = Prices {
            get: 1001,
            ..p.clone()
        };
        assert_eq!(odd.of("get", 1).nano, 2, "a share rounds up");
        assert!(matches!(Prices::named("zero"), Err(Error::ConfigError(_))));
    }

    #[test]
    fn costs_read_the_core_json() {
        let json = r#"{"create": 1, "cas": 1, "get": 2, "list": 3, "delete": 0, "requests": 7,
            "amounts": {"USD": "9007199254740993"},
            "store": {"create": 1, "cas": 1, "get": 2, "list": 3, "delete": 0, "requests": 7, "amounts": {}},
            "steps": {"pay": {"USD": "5"}},
            "children": {"create": 0, "cas": 0, "get": 0, "list": 0, "delete": 0, "requests": 0, "amounts": {}}}"#;
        let cost: Cost = serde_json::from_str(json).unwrap();
        assert_eq!(cost.amounts["USD"], 9_007_199_254_740_993);
        assert_eq!(cost.steps["pay"]["USD"], 5);
        assert_eq!(cost.store.requests, 7);
        let again: Cost = serde_json::from_slice(&serde_json::to_vec(&cost).unwrap()).unwrap();
        assert_eq!(again, cost);
    }
}
