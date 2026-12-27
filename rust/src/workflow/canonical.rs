//! Values of the code as JSON, and inputs as canonical JSON (RFC 8785). serde_json writes a NaN
//! or an infinity inside a value as `null`; an integer past 2^53 - 1 is rounded by every
//! JavaScript reader: both are refused here first.

use std::fmt;

use serde::Serialize;
use serde::ser;

use crate::error::{Error, Result};

/// The JSON of a value of the code, a NaN, an infinity or an integer past 2^53 - 1 in it refused
/// rather than written as `null` or read rounded.
pub(crate) fn to_json<T: ?Sized + Serialize>(value: &T) -> serde_json::Result<Vec<u8>> {
    value
        .serialize(Check { canonical: false })
        .map_err(<serde_json::Error as ser::Error>::custom)?;
    serde_json::to_vec(value)
}

/// As [`to_json`], for a value given to a call: a message, a published value. A refused one
/// raises `InvalidArgument`, as in every host.
pub(crate) fn argument_json<T: ?Sized + Serialize>(value: &T, what: &str) -> Result<Vec<u8>> {
    // § one z6zyx22ss.c@hp3jg
    to_json(value).map_err(|e| Error::InvalidArgument(format!("{what} is not JSON: {e}")))
}

/// The canonical JSON of an input: an object, or `{}` for `()` and `None`.
pub(crate) fn input_object(input: impl Serialize) -> Result<Vec<u8>> {
    let not_json =
        |e: &dyn fmt::Display| Error::InvalidArgument(format!("the input is not JSON: {e}"));
    // § aaev3rs1q@43947
    let check = Check { canonical: true };
    input.serialize(check).map_err(|e| not_json(&e))?;
    // Strict: with `serde_json/arbitrary_precision`, `Check` sees an integer as a string.
    let bytes = serde_jcs::strict::to_vec(&input).map_err(|e| not_json(&e))?;
    // § end aaev3rs1q
    match bytes.as_slice() {
        // § e1dc4dar4.a@06b1t
        b"null" => Ok(b"{}".to_vec()),
        [b'{', ..] => Ok(bytes),
        other => Err(Error::InvalidArgument(format!(
            "an input is a JSON object, not {}",
            String::from_utf8_lossy(other)
        ))),
    }
}

#[derive(Debug)]
struct Refused(String);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

impl ser::Error for Refused {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

type Checked = std::result::Result<(), Refused>;

const SAFE: u128 = (1 << 53) - 1;

fn integer(magnitude: u128, shown: impl fmt::Display) -> Checked {
    // § one aaev3rs1q.a@rjx9g, z6zyx22ss.e@hyp2p
    if magnitude > SAFE {
        return Err(Refused(format!(
            "{shown} is past 2^53 - 1, the largest integer a JSON number holds exactly"
        )));
    }
    Ok(())
}

/// From here on canonical JSON writes a double with an exponent, which every host reads as one.
const EXPONENT: f64 = 1e21;

fn float(value: f64, canonical: bool) -> Checked {
    // § one aaev3rs1q.a@2jz6b, z6zyx22ss.d@rrms7
    if !value.is_finite() {
        return Err(Refused(format!("{value} is not a JSON number")));
    }
    // § one aaev3rs1q.d@jxazc
    if canonical && value.abs() > SAFE as f64 && value.abs() < EXPONENT {
        return Err(Refused(format!(
            "{value:e} is written as an integer past 2^53 - 1, which no host writes again"
        )));
    }
    Ok(())
}

/// Visits every number of a value, writing nothing.
#[derive(Clone, Copy)]
struct Check {
    /// Whether the value is written as canonical JSON.
    canonical: bool,
}

macro_rules! fine {
    ($($method:ident($type:ty)),*) => {
        $(fn $method(self, _: $type) -> Checked { Ok(()) })*
    };
}

macro_rules! signed {
    ($($method:ident($type:ty)),*) => {
        $(fn $method(self, v: $type) -> Checked { integer(i128::from(v).unsigned_abs(), v) })*
    };
}

macro_rules! unsigned {
    ($($method:ident($type:ty)),*) => {
        $(fn $method(self, v: $type) -> Checked { integer(u128::from(v), v) })*
    };
}

impl ser::Serializer for Check {
    type Ok = ();
    type Error = Refused;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fine!(
        serialize_bool(bool),
        serialize_char(char),
        serialize_str(&str),
        serialize_bytes(&[u8])
    );
    signed!(
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_i128(i128)
    );
    unsigned!(
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_u128(u128)
    );

    fn serialize_f32(self, v: f32) -> Checked {
        float(f64::from(v), self.canonical)
    }
    fn serialize_f64(self, v: f64) -> Checked {
        float(v, self.canonical)
    }
    fn serialize_none(self) -> Checked {
        Ok(())
    }
    fn serialize_some<T: ?Sized + Serialize>(self, v: &T) -> Checked {
        v.serialize(self)
    }
    fn serialize_unit(self) -> Checked {
        Ok(())
    }
    fn serialize_unit_struct(self, _: &'static str) -> Checked {
        Ok(())
    }
    fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Checked {
        Ok(())
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(self, _: &'static str, v: &T) -> Checked {
        v.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        v: &T,
    ) -> Checked {
        v.serialize(self)
    }
    fn serialize_seq(self, _: Option<usize>) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_tuple(self, _: usize) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_tuple_struct(
        self,
        _: &'static str,
        _: usize,
    ) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_map(self, _: Option<usize>) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> std::result::Result<Self, Refused> {
        Ok(self)
    }
}

impl ser::SerializeSeq for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}

impl ser::SerializeTuple for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}

impl ser::SerializeTupleStruct for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}

impl ser::SerializeTupleVariant for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}

// A key becomes a JSON string, whatever its type: only values are numbers.
impl ser::SerializeMap for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, _: &T) -> Checked {
        Ok(())
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}

impl ser::SerializeStruct for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, _: &'static str, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}

impl ser::SerializeStructVariant for Check {
    type Ok = ();
    type Error = Refused;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, _: &'static str, v: &T) -> Checked {
        v.serialize(*self)
    }
    fn end(self) -> Checked {
        Ok(())
    }
}
