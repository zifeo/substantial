//! The numbers of a value that JSON holds exactly. serde_json writes a NaN or an infinity inside a
//! value as `null`; an integer past 2^53 - 1 is rounded by every JavaScript reader.

use std::fmt;

use serde::{Serialize, ser};

/// Why JSON does not hold `value` as it is, if so; `canonical` for a value written as canonical JSON.
pub(crate) fn check<T: ?Sized + Serialize>(value: &T, canonical: bool) -> Result<(), String> {
    value
        .serialize(Check {
            canonical,
            encoded: false,
        })
        .map_err(|e| e.0)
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

type Checked = Result<(), Refused>;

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

/// Numbers in already encoded JSON. Parsing a whole fragment as a Value first would round
/// integers beyond u64 to doubles, and lose earlier values of repeated keys.
fn encoded_numbers(text: &str, canonical: bool) -> Checked {
    let mut bytes = text.bytes().enumerate().peekable();
    while let Some((start, byte)) = bytes.next() {
        match byte {
            b'"' => {
                while let Some((_, byte)) = bytes.next() {
                    match byte {
                        b'"' => break,
                        b'\\' => {
                            bytes.next();
                        }
                        _ => {}
                    }
                }
            }
            b'-' | b'0'..=b'9' => {
                while bytes
                    .next_if(|(_, b)| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-'))
                    .is_some()
                {}
                let end = bytes.peek().map_or(text.len(), |&(i, _)| i);
                let number = &text[start..end];
                if number.contains(['.', 'e', 'E']) {
                    let value = number
                        .parse()
                        .map_err(|_| Refused(format!("{number} is not a JSON number")))?;
                    float(value, canonical)?;
                } else {
                    let digits = number.strip_prefix('-').unwrap_or(number);
                    integer(digits.parse().unwrap_or(u128::MAX), number)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Visits every number of a value, writing nothing.
#[derive(Clone, Copy)]
struct Check {
    /// Whether the value is written as canonical JSON.
    canonical: bool,
    /// A RawValue or an arbitrary-precision Number sends its JSON as a string field.
    encoded: bool,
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

    fn serialize_str(self, v: &str) -> Checked {
        // § one z6zyx22ss.e@rmv9e, z6zyx22ss.d@9jkez, aaev3rs1q.a@d70s1, aaev3rs1q.d@axgmp
        if self.encoded {
            encoded_numbers(v, self.canonical)?;
        }
        Ok(())
    }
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
    fn serialize_seq(self, _: Option<usize>) -> Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_tuple(self, _: usize) -> Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self, Refused> {
        Ok(self)
    }
    fn serialize_struct(self, name: &'static str, _: usize) -> Result<Self, Refused> {
        // serde_json recognizes these struct names, regardless of the field names of ordinary
        // objects. The application's dependency graph can enable either feature.
        // § one z6zyx22ss.e@faxrx, z6zyx22ss.d@2w0aj, aaev3rs1q.a@ngpff, aaev3rs1q.d@qs73f
        Ok(Self {
            encoded: matches!(
                name,
                "$serde_json::private::RawValue" | "$serde_json::private::Number"
            ),
            ..self
        })
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Refused> {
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
