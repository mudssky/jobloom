//! Check the actual JSON text, without normalizing whitespace, object
//! order, escapes or decimal spelling. Duplicate names are compared after
//! unescaping, before serde_json::Value could collapse them.
use super::MAX_RESULT_BYTES;
use crate::invalid;
use serde::{
    de::{self, DeserializeSeed, Visitor},
    ser::{self, Serialize},
};
use std::{borrow::Cow, collections::HashSet};

const MAX_DEPTH: usize = 16;
const MAX_INTEGER: u64 = 9_007_199_254_740_991;

// serde_json classifies lexical -0 as a float. Normalize only this exact
// integer token for decoding. Never touch strings or retained wire bytes.
fn integer_zero(raw: &str) -> Cow<'_, str> {
    if !raw.contains("-0") {
        return Cow::Borrowed(raw);
    }
    let mut quoted = false;
    let mut escape = false;
    let mut normalized = raw.as_bytes().to_vec();
    for (i, b) in raw.bytes().enumerate() {
        if escape {
            escape = false;
        } else if quoted && b == b'\\' {
            escape = true;
        } else if b == b'"' {
            quoted = !quoted;
        } else if !quoted
            && b == b'-'
            && raw.as_bytes().get(i + 1) == Some(&b'0')
            && raw
                .as_bytes()
                .get(i + 2)
                .is_none_or(|c| c.is_ascii_whitespace() || b",]}".contains(c))
        {
            normalized[i] = b' ';
        }
    }
    Cow::Owned(String::from_utf8(normalized).expect("only ASCII minus replaced"))
}

pub(super) fn decode<T: Serialize + de::DeserializeOwned>(raw: &str) -> crate::Result<T> {
    let checked = checked(raw).map_err(|_| super::conflict())?;
    let value: T = serde_json::from_str(&checked).map_err(|_| super::conflict())?;
    // Derived Deserialize may silently ignore unknown fields. Compare the
    // represented data, not object order or escaping. This check is only
    // for typed reads; commit idempotency still requires exact bytes.
    let data =
        |text: &str| serde_json::from_str::<serde_json::Value>(text).map_err(|_| super::conflict());
    if data(&encode(&value).map_err(|_| super::conflict())?)? != data(&checked)? {
        return Err(super::conflict());
    }
    Ok(value)
}

pub(super) fn check(raw: &str) -> crate::Result<()> {
    checked(raw).map(|_| ())
}

fn checked(raw: &str) -> crate::Result<Cow<'_, str>> {
    let bad = || invalid("invalid step result");
    if raw.len() > MAX_RESULT_BYTES {
        return Err(bad());
    }
    let normalized = integer_zero(raw);
    let mut decoder = serde_json::Deserializer::from_str(&normalized);
    Node(0)
        .deserialize(&mut decoder)
        .and_then(|_| decoder.end())
        .map_err(|_| bad())?;
    Ok(normalized)
}

struct Node(usize);

impl<'de> DeserializeSeed<'de> for Node {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        if self.0 > MAX_DEPTH {
            return Err(de::Error::custom("step too deep"));
        }
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Node {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("portable step JSON")
    }
    fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
        while seq.next_element_seed(Node(self.0 + 1))?.is_some() {}
        Ok(())
    }
    fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        let mut names = HashSet::new();
        while let Some(name) = map.next_key::<String>()? {
            if !names.insert(name) {
                return Err(de::Error::custom("duplicate name"));
            }
            map.next_value_seed(Node(self.0 + 1))?;
        }
        Ok(())
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<(), E> {
        self.visit_u64(value.unsigned_abs())
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<(), E> {
        if value > MAX_INTEGER {
            return Err(de::Error::custom("unsafe integer"));
        }
        Ok(())
    }
}

// serde_json normally turns NaN and infinity into null, including inside
// Options, structs and arrays. Wrap nested values before that lossy boundary.
// Keep the actual JSON formatting and escaping in serde_json.
pub(super) fn encode<T: Serialize>(value: &T) -> crate::Result<String> {
    let mut buf = [0u8; MAX_RESULT_BYTES];
    let mut remaining = &mut buf[..];
    serde_json::to_writer(&mut remaining, &Portable(value, 0))
        .map_err(|_| invalid("invalid step result"))?;
    let used = MAX_RESULT_BYTES - remaining.len();
    let raw = std::str::from_utf8(&buf[..used]).map_err(|_| invalid("invalid step result"))?;
    check(raw)?;
    Ok(raw.into())
}

struct Portable<'a, T: ?Sized>(&'a T, usize);

impl<T: ?Sized + Serialize> Serialize for Portable<'_, T> {
    fn serialize<S: ser::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Transparent wrappers (Option, newtype) don't add JSON depth, but
        // still bound recursive Serialize implementations before stack overflow.
        if self.1 > 64 {
            return Err(ser::Error::custom("recursive step value"));
        }
        self.0.serialize(Checked(serializer, self.1 + 1))
    }
}

struct Checked<S>(S, usize);

macro_rules! scalar {
    ($($method:ident: $ty:ty),*) => {$(
        fn $method(self, value: $ty) -> Result<Self::Ok, Self::Error> {
            self.0.$method(value)
        }
    )*}
}

macro_rules! compound {
    ($($method:ident($($arg:ident: $ty:ty),*) -> $kind:ident);*) => {$(
        fn $method(self, $($arg: $ty),*) -> Result<Self::$kind, Self::Error> {
            Ok(Checked(self.0.$method($($arg),*)?, self.1))
        }
    )*}
}

impl<S: ser::Serializer> ser::Serializer for Checked<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Checked<S::SerializeSeq>;
    type SerializeTuple = Checked<S::SerializeTuple>;
    type SerializeTupleStruct = Checked<S::SerializeTupleStruct>;
    type SerializeTupleVariant = Checked<S::SerializeTupleVariant>;
    type SerializeMap = Checked<S::SerializeMap>;
    type SerializeStruct = Checked<S::SerializeStruct>;
    type SerializeStructVariant = Checked<S::SerializeStructVariant>;

    scalar!(serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64,
        serialize_i128: i128, serialize_u8: u8, serialize_u16: u16, serialize_u32: u32,
        serialize_u64: u64, serialize_u128: u128, serialize_bool: bool, serialize_char: char,
        serialize_str: &str, serialize_bytes: &[u8], serialize_unit_struct: &'static str);
    fn serialize_f32(self, _: f32) -> Result<Self::Ok, Self::Error> {
        Err(ser::Error::custom("step numbers must be integers"))
    }
    fn serialize_f64(self, _: f64) -> Result<Self::Ok, Self::Error> {
        Err(ser::Error::custom("step numbers must be integers"))
    }
    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_none()
    }
    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_unit()
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_some(&Portable(value, self.1))
    }
    fn serialize_unit_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        self.0.serialize_unit_variant(name, index, variant)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.0
            .serialize_newtype_struct(name, &Portable(value, self.1))
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.0
            .serialize_newtype_variant(name, index, variant, &Portable(value, self.1))
    }
    compound!(
        serialize_seq(len: Option<usize>) -> SerializeSeq;
        serialize_tuple(len: usize) -> SerializeTuple;
        serialize_tuple_struct(name: &'static str, len: usize) -> SerializeTupleStruct;
        serialize_tuple_variant(name: &'static str, index: u32, variant: &'static str, len: usize) -> SerializeTupleVariant;
        serialize_map(len: Option<usize>) -> SerializeMap;
        serialize_struct(name: &'static str, len: usize) -> SerializeStruct;
        serialize_struct_variant(name: &'static str, index: u32, variant: &'static str, len: usize) -> SerializeStructVariant
    );
}

macro_rules! fields {
    ($kind:ident, $($method:ident($($name:ident),*)),*) => {
        impl<S: ser::$kind> ser::$kind for Checked<S> {
            type Ok = S::Ok;
            type Error = S::Error;
            $(fn $method<T: ?Sized + Serialize>(&mut self, $($name: &'static str,)* value: &T) -> Result<(), Self::Error> {
                self.0.$method($($name,)* &Portable(value, self.1))
            })*
            fn end(self) -> Result<Self::Ok, Self::Error> { self.0.end() }
        }
    }
}
fields!(SerializeSeq, serialize_element());
fields!(SerializeTuple, serialize_element());
fields!(SerializeTupleStruct, serialize_field());
fields!(SerializeTupleVariant, serialize_field());
// JSON's map serializer otherwise coerces numeric and boolean keys to
// strings. Use a value serializer for the key alone to forbid coercion.
impl<S: ser::SerializeMap> ser::SerializeMap for Checked<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        let Ok(serde_json::Value::String(key)) = serde_json::to_value(Portable(key, self.1)) else {
            return Err(ser::Error::custom("step keys must be strings"));
        };
        self.0.serialize_key(&key)
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.0.serialize_value(&Portable(value, self.1))
    }
    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.0.end()
    }
}
fields!(SerializeStruct, serialize_field(key));
fields!(SerializeStructVariant, serialize_field(key));

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[test]
    fn only_integer_negative_zero_is_portable() {
        assert_eq!(decode::<i64>("-0").unwrap(), 0);
        let raw = r#"{"-0": [-0,0,"-0","\"-0","\\-0"]}"#;
        let decoded = decode::<serde_json::Value>(raw).unwrap();
        assert_eq!(decoded, serde_json::json!({"-0":[0,0,"-0","\"-0","\\-0"]}));
        for raw in ["-0.0", "-0e0", "-0e-0", "1e-0", "00", "--0", "[-0.0]"] {
            assert!(check(raw).is_err());
        }
    }

    #[test]
    fn scalar_coercions_are_rejected_before_storage() {
        use std::collections::BTreeMap;
        assert!(encode(&BTreeMap::from([(7, true)])).is_err());
        assert!(encode(&BTreeMap::from([("number", Some(f32::INFINITY))])).is_err());
        assert_eq!(
            encode(&BTreeMap::from([("7", true)])).unwrap(),
            r#"{"7":true}"#
        );
    }

    #[test]
    fn typed_decoding_cannot_drop_data() {
        #[derive(Serialize, Deserialize)]
        struct Record {
            number: i64,
        }
        let raw = r#"{"number":1,"extra":"unreviewed"}"#;
        assert_eq!(
            decode::<Record>(raw).err().unwrap().code(),
            "invalid_state_transition"
        );
        assert_eq!(decode::<Record>(r#"{ "number" : 2 }"#).unwrap().number, 2);
    }
}
