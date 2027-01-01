//! Check the actual JSON text, without normalizing whitespace, object
//! order, escapes or decimal spelling. Duplicate names are compared after
//! unescaping, before serde_json::Value could collapse them.
use super::MAX_RESULT_BYTES;
use crate::invalid;
use serde::{
    de::{self, DeserializeSeed, Visitor},
    ser::{self, Serialize},
};
use serde_json::Value;
use std::any::{Any, TypeId};
use std::borrow::Cow;

const MAX_DEPTH: usize = 16;
const MAX_INTEGER: u64 = 9_007_199_254_740_991;

// A host can enable serde_json's arbitrary_precision feature for the whole
// dependency graph. It presents fractions and oversized integers as maps.
// Check number tokens before that boundary, and normalize only a literal -0
// for decoding. The JSON parser still checks syntax and the retained bytes
// are never rewritten.
fn integer_tokens(raw: &str) -> crate::Result<Cow<'_, str>> {
    let mut normalized = Cow::Borrowed(raw);
    let bytes = raw.as_bytes();
    let mut quoted = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if quoted => i += 1,
            b'"' => quoted = !quoted,
            b'-' | b'0'..=b'9' if !quoted => {
                let start = i;
                i += 1;
                while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    i += 1;
                }
                let token = &raw[start..i];
                if bytes.get(i).is_some_and(|b| b".eE".contains(b))
                    || !token
                        .parse::<i64>()
                        .is_ok_and(|n| n.unsigned_abs() <= MAX_INTEGER)
                {
                    return Err(invalid("invalid step result"));
                }
                if token == "-0" {
                    normalized.to_mut().replace_range(start..start + 1, " ");
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    Ok(normalized)
}

pub(super) fn decode<T: Serialize + de::DeserializeOwned + 'static>(raw: &str) -> crate::Result<T> {
    let original = checked(raw).map_err(|_| super::conflict())?;
    // Value's own Deserialize treats certain object names as raw JSON
    // directives. The visitor already built the exact tree; don't parse it
    // again through that lossy path, even for a nested object.
    if TypeId::of::<T>() == TypeId::of::<Value>() {
        let data: Box<dyn Any> = Box::new(original);
        return data
            .downcast::<T>()
            .map(|v| *v)
            .map_err(|_| super::conflict());
    }
    let value = T::deserialize(&original).map_err(|_| super::conflict())?;
    // Derived deserializers may silently drop fields. Compare literal trees,
    // not two copies that went through the same typed deserializer.
    if encoded(&value).map_err(|_| super::conflict())?.1 != original {
        return Err(super::conflict());
    }
    Ok(value)
}

pub(super) fn check(raw: &str) -> crate::Result<()> {
    checked(raw).map(|_| ())
}

fn checked(raw: &str) -> crate::Result<Value> {
    let bad = || invalid("invalid step result");
    if raw.len() > MAX_RESULT_BYTES {
        return Err(bad());
    }
    let normalized = integer_tokens(raw)?;
    let mut decoder = serde_json::Deserializer::from_str(&normalized);
    let value = Node(0).deserialize(&mut decoder).map_err(|_| bad())?;
    decoder.end().map_err(|_| bad())?;
    Ok(value)
}

struct Node(usize);

impl<'de> DeserializeSeed<'de> for Node {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, de: D) -> Result<Value, D::Error> {
        if self.0 > MAX_DEPTH {
            return Err(de::Error::custom("step too deep"));
        }
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Node {
    type Value = Value;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("portable step JSON")
    }
    fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> Result<Value, S::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(Node(self.0 + 1))? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
        let mut fields = serde_json::Map::new();
        while let Some(name) = map.next_key::<String>()? {
            let value = map.next_value_seed(Node(self.0 + 1))?;
            if fields.insert(name, value).is_some() {
                return Err(de::Error::custom("duplicate name"));
            }
        }
        Ok(Value::Object(fields))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_str<E: de::Error>(self, text: &str) -> Result<Value, E> {
        Ok(text.into())
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }
}

// serde_json normally turns NaN and infinity into null, including inside
// Options, structs and arrays. Wrap nested values before that lossy boundary.
// Keep the actual JSON formatting and escaping in serde_json.
pub(super) fn encode<T: Serialize>(value: &T) -> crate::Result<String> {
    encoded(value).map(|(raw, _)| raw)
}

fn encoded<T: Serialize>(value: &T) -> crate::Result<(String, Value)> {
    let mut buf = [0u8; MAX_RESULT_BYTES];
    let mut remaining = &mut buf[..];
    serde_json::to_writer(&mut remaining, &Portable(value, 0))
        .map_err(|_| invalid("invalid step result"))?;
    let used = MAX_RESULT_BYTES - remaining.len();
    let raw = std::str::from_utf8(&buf[..used]).map_err(|_| invalid("invalid step result"))?;
    Ok((raw.into(), checked(raw)?))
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
    fn serializer_private_names_remain_literal_object_keys() {
        let raw = r#"{"$serde_json::private::RawValue":"42"}"#;
        let value = decode::<serde_json::Value>(raw).unwrap();
        assert_eq!(value["$serde_json::private::RawValue"], "42");
        assert_eq!(encode(&value).unwrap(), raw);
        let nested = r#"[{"$serde_json::private::RawValue":"null"},{"$serde_json::private::RawValue":"not JSON"}]"#;
        assert_eq!(
            encode(&decode::<serde_json::Value>(nested).unwrap()).unwrap(),
            nested
        );
        assert!(decode::<i64>(raw).is_err());
        let literal_number = r#"{"$serde_json::private::Number":"1.5"}"#;
        assert_eq!(
            encode(&decode::<Value>(literal_number).unwrap()).unwrap(),
            literal_number
        );
        for numeric in [
            "1.5",
            "-0.0",
            "1e0",
            "18446744073709551616",
            "[-9223372036854775809]",
        ] {
            assert!(check(numeric).is_err(), "{numeric}");
        }

        #[derive(Serialize, Deserialize)]
        struct Typed {
            field: serde_json::Value,
        }
        // A typed deserializer which cannot retain the object must fail,
        // not compare two equally lossy interpretations of the same value.
        let wrapped = format!(r#"{{"field":{raw}}}"#);
        if let Ok(record) = decode::<Typed>(&wrapped) {
            assert_eq!(record.field, value);
        }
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
