//! Validate while decoding so no duplicate object member is overwritten.

use serde_core::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::fmt;

use super::{Schema, Type, schema::lookup};

impl Schema {
    /// Decode exactly one JSON document, rejecting duplicate members at every depth.
    ///
    /// # Errors
    /// Invalid JSON or any violation of the schema yields an invalid schema error.
    pub fn parse(&self, bytes: &[u8]) -> crate::Result<Value> {
        let mut reader = serde_json::Deserializer::from_slice(bytes);
        let value = Read(&self.root, false)
            .deserialize(&mut reader)
            .map_err(|_| crate::Error::InvalidSchema)?;
        reader.end().map_err(|_| crate::Error::InvalidSchema)?;
        Ok(value)
    }
}

struct Read<'a>(&'a Type, bool);

impl Read<'_> {
    fn scalar<E: Error>(&self, value: Value) -> Result<Value, E> {
        self.0
            .coerce(value, self.1)
            .ok_or_else(|| E::custom("invalid scalar"))
    }
}

impl<'de> DeserializeSeed<'de> for Read<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Read<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a typed document field")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let Type::Object(fields) = self.0 else {
            return Err(A::Error::custom("unexpected object"));
        };
        let mut object = Map::new();
        while let Some(name) = map.next_key::<String>()? {
            let field = lookup(fields, &name).ok_or_else(|| A::Error::custom("unknown field"))?;
            if object.contains_key(&name) {
                return Err(A::Error::custom("duplicate field"));
            }
            object.insert(
                name,
                map.next_value_seed(Read(&field.kind, field.nullable))?,
            );
        }
        if fields
            .iter()
            .any(|field| !field.optional && !object.contains_key(&field.name))
        {
            return Err(A::Error::custom("missing required field"));
        }
        Ok(Value::Object(object))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let Type::Array(item) = self.0 else {
            return Err(A::Error::custom("unexpected array"));
        };
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(Read(item, false))? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_unit<E: Error>(self) -> Result<Value, E> {
        self.scalar(Value::Null)
    }

    fn visit_bool<E: Error>(self, value: bool) -> Result<Value, E> {
        self.scalar(value.into())
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<Value, E> {
        self.scalar(value.into())
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<Value, E> {
        self.scalar(value.into())
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<Value, E> {
        self.scalar(value.into())
    }

    fn visit_f64<E: Error>(self, value: f64) -> Result<Value, E> {
        self.scalar(value.into())
    }
}
