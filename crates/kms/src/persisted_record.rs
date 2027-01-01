// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Map-only deserialization for persisted records that tolerate and report unknown fields.

// Each field supplies its visitor variant and its exact wire name. Fields are required unless
// a default is given. A newtype adapter applies the existing time codec to a present value.
macro_rules! deserialize_record {
    (
        $record:ident, $expected:literal, $expected_field:literal, $observe:ident {
            $($variant:ident => $field:ident $(via $adapter:ty)? $(= $default:expr)?,)+
        }
    ) => {
        impl<'de> serde::Deserialize<'de> for $record {
            fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                use $crate::persisted_observability::{BoundedUnknownFieldName, UnknownFieldSummary};
                use serde::de::{self, IgnoredAny, MapAccess, Visitor};
                use std::fmt;

                enum Field {
                    $($variant,)+
                    Unknown(BoundedUnknownFieldName),
                }

                impl<'de> serde::Deserialize<'de> for Field {
                    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
                    where
                        D: serde::Deserializer<'de>,
                    {
                        struct FieldVisitor;

                        impl Visitor<'_> for FieldVisitor {
                            type Value = Field;

                            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                                formatter.write_str($expected_field)
                            }

                            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Field, E> {
                                Ok(match value {
                                    $(stringify!($field) => Field::$variant,)+
                                    _ => Field::Unknown(BoundedUnknownFieldName::new(value)),
                                })
                            }
                        }

                        deserializer.deserialize_identifier(FieldVisitor)
                    }
                }

                struct RecordVisitor;

                impl<'de> Visitor<'de> for RecordVisitor {
                    type Value = $record;

                    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                        formatter.write_str($expected)
                    }

                    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Self::Value, A::Error> {
                        $(let mut $field = None;)+
                        let mut unknown_fields = UnknownFieldSummary::default();
                        while let Some(field) = map.next_key()? {
                            match field {
                                $(Field::$variant => {
                                    if $field.is_some() {
                                        return Err(de::Error::duplicate_field(stringify!($field)));
                                    }
                                    $field = Some($crate::persisted_record::deserialize_record!(@read map $(via $adapter)?));
                                })+
                                Field::Unknown(field) => {
                                    let _: IgnoredAny = map.next_value()?;
                                    unknown_fields.observe(field);
                                }
                            }
                        }

                        let record = $record {
                            $($field: match $field {
                                Some(value) => value,
                                None => $crate::persisted_record::deserialize_record!(@missing $field $(= $default)?),
                            },)+
                        };
                        unknown_fields.$observe();
                        Ok(record)
                    }
                }

                const FIELDS: &[&str] = &[$(stringify!($field),)+];
                deserializer.deserialize_struct(stringify!($record), FIELDS, RecordVisitor)
            }
        }
    };
    (@read $map:ident) => { $map.next_value()? };
    (@read $map:ident via $adapter:ty) => { $map.next_value::<$adapter>()?.0 };
    (@missing $field:ident) => { return Err(serde::de::Error::missing_field(stringify!($field))) };
    (@missing $field:ident = $default:expr) => { $default };
}

pub(crate) use deserialize_record;
