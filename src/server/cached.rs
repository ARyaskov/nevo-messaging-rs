//! Rebuild response correlation fields without round-tripping wire strings
//! through the application's BigInt and literal-string conversions.

use std::fmt;

use bytes::Bytes;
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::codec::Codec;
use crate::error::{Error, Result};
use crate::idempotency::IdempotencyEntry;
use crate::wire::{Meta, Response};

pub(super) fn reply(
    entry: IdempotencyEntry,
    codec: Codec,
    uuid: &str,
    method: &str,
    meta: &Meta,
) -> Result<Bytes> {
    // Read existing stores in their original codec, including pre-upgrade entries.
    let stored: Response<Value> = match entry.codec {
        Codec::Json => {
            serde_json::from_slice(&entry.payload).map_err(|e| Error::parse(e.to_string()))?
        }
        #[cfg(feature = "msgpack")]
        Codec::MsgPack => {
            rmp_serde::from_slice(&entry.payload).map_err(|e| Error::parse(e.to_string()))?
        }
    };
    if stored.params.error.is_some() {
        return Err(Error::internal("Invalid cached success response"));
    }
    let response = Response::success(uuid, method, Raw(stored.params.result))
        .with_meta(Some(meta.without_credentials()));
    codec.encode(&response)
}

struct Raw(Value);

impl Serialize for Raw {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        ser.serialize_newtype_struct(crate::wire::RAW_RESULT, &self.0)
    }
}

// Preserve MessagePack binary values, numeric types, map keys and order.
// A JSON value tree would reject binary data and stringify map keys.
enum Value {
    Null,
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    String(String),
    Binary(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Null => ser.serialize_unit(),
            Self::Bool(v) => ser.serialize_bool(*v),
            Self::Signed(v) => ser.serialize_i64(*v),
            Self::Unsigned(v) => ser.serialize_u64(*v),
            Self::Float(v) => ser.serialize_f64(*v),
            Self::String(v) => ser.serialize_str(v),
            Self::Binary(v) => ser.serialize_bytes(v),
            Self::Array(v) => ser.collect_seq(v),
            Self::Map(v) => ser.collect_map(v.iter().map(|(k, v)| (k, v))),
        }
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(de: D) -> std::result::Result<Self, D::Error> {
        de.deserialize_any(ReadValue)
    }
}

struct ReadValue;

impl<'de> Visitor<'de> for ReadValue {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a cached wire value")
    }
    fn visit_unit<E>(self) -> std::result::Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E>(self, v: bool) -> std::result::Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> std::result::Result<Value, E> {
        Ok(Value::Signed(v))
    }
    fn visit_u64<E>(self, v: u64) -> std::result::Result<Value, E> {
        Ok(Value::Unsigned(v))
    }
    fn visit_f64<E>(self, v: f64) -> std::result::Result<Value, E> {
        Ok(Value::Float(v))
    }
    fn visit_str<E>(self, v: &str) -> std::result::Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }
    fn visit_bytes<E>(self, v: &[u8]) -> std::result::Result<Value, E> {
        Ok(Value::Binary(v.to_owned()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(v) = seq.next_element()? {
            values.push(v);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(v) = map.next_entry()? {
            values.push(v);
        }
        Ok(Value::Map(values))
    }
}
