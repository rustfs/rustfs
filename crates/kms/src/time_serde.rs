use jiff::{Timestamp, ZonedDateTime, tz::TimeZone};
use serde::{Deserialize, Deserializer, Serializer};

#[derive(Deserialize)]
pub(crate) struct ZonedValue(#[serde(with = "zoned")] pub(crate) ZonedDateTime);

#[derive(Deserialize)]
pub(crate) struct OptionalZonedValue(#[serde(with = "option_zoned")] pub(crate) Option<ZonedDateTime>);

pub(crate) mod zoned {
    use super::*;

    pub(crate) fn serialize<S>(value: &ZonedDateTime, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&value.to_string())
    }

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<ZonedDateTime, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        parse_zoned_compat(&value).map_err(serde::de::Error::custom)
    }
}

pub(crate) mod option_zoned {
    use super::*;

    pub(crate) fn serialize<S>(value: &Option<ZonedDateTime>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(value) => serializer.serialize_some(&value.to_string()),
            None => serializer.serialize_none(),
        }
    }

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<Option<ZonedDateTime>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Option::<String>::deserialize(deserializer)?;
        value
            .map(|value| parse_zoned_compat(&value).map_err(serde::de::Error::custom))
            .transpose()
    }
}

fn parse_zoned_compat(value: &str) -> Result<ZonedDateTime, String> {
    if let Ok(zoned) = value.parse::<ZonedDateTime>() {
        return Ok(zoned);
    }

    let timestamp = value
        .parse::<Timestamp>()
        .map_err(|err| format!("failed to parse legacy timestamp '{value}': {err}"))?;
    Ok(timestamp.to_zoned_datetime(TimeZone::UTC))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_zoned_compat_accepts_current_zoned_format() {
        let zoned = parse_zoned_compat("2024-01-01T00:00:00+00:00[UTC]").expect("current format should parse");
        assert_eq!(zoned.time_zone().iana_name(), Some("UTC"));
    }

    #[test]
    fn parse_zoned_compat_accepts_legacy_rfc3339_format() {
        let zoned = parse_zoned_compat("2024-01-01T00:00:00+00:00").expect("legacy format should parse");
        assert_eq!(zoned.time_zone().iana_name(), Some("UTC"));
    }
}
