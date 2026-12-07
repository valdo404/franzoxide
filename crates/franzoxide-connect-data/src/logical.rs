//! Kafka Connect logical types: `Decimal`, `Date`, `Time` and `Timestamp`.
//!
//! As in Java's serialized form, values keep their physical representation:
//! `Decimal` is a big-endian two's complement unscaled integer (`BYTES` with a
//! `scale` parameter), `Date` is days since epoch (`INT32`), `Time` is
//! milliseconds since midnight (`INT32`) and `Timestamp` is epoch millis (`INT64`).

use num_bigint::BigInt;

use crate::{DataError, Result, Schema, SchemaBuilder, SchemaRef, SchemaType, Value};

pub const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
pub const DECIMAL_SCALE: &str = "scale";
pub const DATE: &str = "org.apache.kafka.connect.data.Date";
pub const TIME: &str = "org.apache.kafka.connect.data.Time";
pub const TIMESTAMP: &str = "org.apache.kafka.connect.data.Timestamp";

pub const MILLIS_PER_DAY: i64 = 24 * 60 * 60 * 1000;

/// `Decimal.builder(scale)`.
pub fn decimal_builder(scale: i32) -> SchemaBuilder {
    SchemaBuilder::new(SchemaType::Bytes)
        .name(DECIMAL)
        .version(1)
        .parameter(DECIMAL_SCALE, scale.to_string())
}

pub fn decimal_schema(scale: i32) -> SchemaRef {
    decimal_builder(scale).build()
}

pub fn date_builder() -> SchemaBuilder {
    SchemaBuilder::new(SchemaType::Int32).name(DATE).version(1)
}

pub fn time_builder() -> SchemaBuilder {
    SchemaBuilder::new(SchemaType::Int32).name(TIME).version(1)
}

pub fn timestamp_builder() -> SchemaBuilder {
    SchemaBuilder::new(SchemaType::Int64)
        .name(TIMESTAMP)
        .version(1)
}

/// Whether the schema is one of the logical types handled here.
pub fn logical_name(schema: &Schema) -> Option<&str> {
    match schema.name.as_deref() {
        Some(n @ (DECIMAL | DATE | TIME | TIMESTAMP)) => Some(n),
        _ => None,
    }
}

/// Scale of a decimal schema.
pub fn decimal_scale(schema: &Schema) -> Result<i32> {
    schema
        .parameters
        .get(DECIMAL_SCALE)
        .ok_or_else(|| DataError::invalid("invalid Decimal schema: scale parameter not found"))?
        .parse()
        .map_err(|_| DataError::invalid("invalid Decimal schema: scale is not an integer"))
}

/// A decimal value: unscaled integer and scale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decimal {
    pub unscaled: BigInt,
    pub scale: i32,
}

impl Decimal {
    /// Decodes `Decimal.toLogical`.
    pub fn from_bytes(bytes: &[u8], scale: i32) -> Self {
        Decimal {
            unscaled: BigInt::from_signed_bytes_be(bytes),
            scale,
        }
    }

    /// Encodes `Decimal.fromLogical`.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.unscaled.to_signed_bytes_be()
    }

    /// Parses a plain decimal string ("-12.345"), with the given target scale.
    pub fn parse(s: &str, scale: i32) -> Result<Self> {
        let s = s.trim();
        let (neg, digits) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
        if int_part.is_empty() && frac_part.is_empty()
            || !int_part
                .chars()
                .chain(frac_part.chars())
                .all(|c| c.is_ascii_digit())
        {
            return Err(DataError::invalid(format!("invalid decimal `{s}`")));
        }
        let mut frac = frac_part.to_owned();
        let scale_u = scale.max(0) as usize;
        if frac.len() > scale_u {
            frac.truncate(scale_u);
        }
        while frac.len() < scale_u {
            frac.push('0');
        }
        let all = format!(
            "{}{}",
            if int_part.is_empty() { "0" } else { int_part },
            frac
        );
        let mut unscaled: BigInt = all
            .parse()
            .map_err(|_| DataError::invalid(format!("invalid decimal `{s}`")))?;
        if neg {
            unscaled = -unscaled;
        }
        Ok(Decimal { unscaled, scale })
    }

    /// Converts to f64 (lossy).
    pub fn to_f64(&self) -> f64 {
        self.to_plain_string().parse().unwrap_or(f64::NAN)
    }

    /// `BigDecimal.toPlainString()`.
    pub fn to_plain_string(&self) -> String {
        let neg = self.unscaled.sign() == num_bigint::Sign::Minus;
        let digits = self.unscaled.magnitude().to_string();
        let mut out = String::new();
        if neg {
            out.push('-');
        }
        if self.scale <= 0 {
            out.push_str(&digits);
            if digits != "0" {
                out.extend(std::iter::repeat_n('0', (-self.scale) as usize));
            }
            return out;
        }
        let scale = self.scale as usize;
        if digits.len() > scale {
            let (i, f) = digits.split_at(digits.len() - scale);
            out.push_str(i);
            out.push('.');
            out.push_str(f);
        } else {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', scale - digits.len()));
            out.push_str(&digits);
        }
        out
    }
}

/// Converts a `Date` value (days) to a chrono date.
pub fn date_to_naive(days: i32) -> Option<chrono::NaiveDate> {
    chrono::DateTime::from_timestamp_millis(days as i64 * MILLIS_PER_DAY).map(|d| d.date_naive())
}

/// Builds a `Value` for a Date logical type from a chrono date.
pub fn date_value(date: chrono::NaiveDate) -> Value {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
    Value::Int32((date - epoch).num_days() as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_round_trip() {
        let d = Decimal::parse("-12.345", 3).unwrap();
        assert_eq!(d.to_plain_string(), "-12.345");
        let bytes = d.to_bytes();
        assert_eq!(Decimal::from_bytes(&bytes, 3), d);
        assert_eq!(Decimal::parse("0.5", 3).unwrap().to_plain_string(), "0.500");
        assert_eq!(Decimal::from_bytes(&[0x01], 2).to_plain_string(), "0.01");
        // 1234 = 0x04D2
        assert_eq!(
            Decimal::from_bytes(&[0x04, 0xD2], 1).to_plain_string(),
            "123.4"
        );
    }

    #[test]
    fn date_conversion() {
        let d = chrono::NaiveDate::from_ymd_opt(2024, 2, 29).unwrap();
        let Value::Int32(days) = date_value(d) else {
            panic!()
        };
        assert_eq!(date_to_naive(days), Some(d));
    }
}
