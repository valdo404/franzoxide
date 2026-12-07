//! Java date patterns (`SimpleDateFormat`, `java.time.DateTimeFormatter`,
//! Joda-Time `DateTimeFormat`) translated once to chrono format strings,
//! then used to format and parse timestamps.
//!
//! Kafka Connect configurations carry such patterns: `TimestampConverter`
//! and `TimestampRouter` SMTs, `path.format` of the storage partitioners...
//!
//! ```
//! use franzoxide_datefmt::JavaDateFormat;
//!
//! let f = JavaDateFormat::new("'year'=YYYY/'month'=MM/'day'=dd").unwrap();
//! assert_eq!(f.format_millis(0, &chrono::Utc), "year=1970/month=01/day=01");
//! assert_eq!(f.chrono_pattern(), "year=%Y/month=%m/day=%d");
//! ```

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone};

/// Errors of this crate.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DateFormatError {
    /// The pattern uses a letter with no chrono equivalent.
    #[error("{0}")]
    Pattern(String),
    /// A string does not match the pattern.
    #[error("{0}")]
    Parse(String),
}

pub type Result<T> = std::result::Result<T, DateFormatError>;

/// A compiled Java date pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JavaDateFormat {
    pattern: String,
    chrono: String,
}

impl JavaDateFormat {
    /// Translates a Java/Joda pattern such as `yyyy-MM-dd'T'HH:mm:ss.SSSZ`.
    pub fn new(pattern: &str) -> Result<Self> {
        let mut out = String::new();
        let chars: Vec<char> = pattern.chars().collect();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            if c == '\'' {
                // Quoted literal; '' is an escaped quote.
                if chars.get(i + 1) == Some(&'\'') {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                i += 1;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if chars.get(i + 1) == Some(&'\'') {
                            out.push('\'');
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    push_literal(&mut out, chars[i]);
                    i += 1;
                }
                i += 1;
                continue;
            }
            if !c.is_ascii_alphabetic() {
                push_literal(&mut out, c);
                i += 1;
                continue;
            }
            let mut n = 1;
            while chars.get(i + n) == Some(&c) {
                n += 1;
            }
            let spec = match (c, n) {
                ('y' | 'Y' | 'u', 2) => "%y",
                ('y' | 'Y' | 'u', _) => "%Y",
                ('M', 1) => "%-m",
                ('M', 2) => "%m",
                ('M', 3) => "%b",
                ('M', _) => "%B",
                ('w', _) => "%V",
                ('D', _) => "%j",
                ('d', 1) => "%-d",
                ('d', _) => "%d",
                ('E', 1..=3) => "%a",
                ('E', _) => "%A",
                ('a', _) => "%p",
                ('H', 1) => "%-H",
                ('H', _) => "%H",
                ('k', _) => "%H",
                ('h', 1) => "%-I",
                ('h', _) => "%I",
                ('m', 1) => "%-M",
                ('m', _) => "%M",
                ('s', 1) => "%-S",
                ('s', _) => "%S",
                ('S', 1) => "%1f",
                ('S', 2) => "%2f",
                ('S', 3) => "%3f",
                ('S', 6) => "%6f",
                ('S', _) => "%9f",
                ('z', _) => "%Z",
                ('Z', _) => "%z",
                ('X', 1) => "%#z",
                ('X', _) => "%:z",
                _ => {
                    return Err(DateFormatError::Pattern(format!(
                        "unsupported pattern letter `{c}` in date format `{pattern}`"
                    )));
                }
            };
            out.push_str(spec);
            i += n;
        }
        Ok(JavaDateFormat {
            pattern: pattern.to_owned(),
            chrono: out,
        })
    }

    /// The Java pattern.
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// The equivalent chrono format string.
    pub fn chrono_pattern(&self) -> &str {
        &self.chrono
    }

    /// Formats epoch millis in a time zone.
    pub fn format_millis<Tz: TimeZone>(&self, millis: i64, tz: &Tz) -> String
    where
        Tz::Offset: std::fmt::Display,
    {
        let dt = DateTime::from_timestamp_millis(millis)
            .unwrap_or_default()
            .with_timezone(tz);
        dt.format(&self.chrono).to_string()
    }

    /// Parses a string to epoch millis in UTC (date-only patterns allowed).
    pub fn parse_millis(&self, s: &str) -> Result<i64> {
        if let Ok(dt) = DateTime::parse_from_str(s, &self.chrono) {
            return Ok(dt.timestamp_millis());
        }
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, &self.chrono) {
            return Ok(dt.and_utc().timestamp_millis());
        }
        if let Ok(d) = NaiveDate::parse_from_str(s, &self.chrono) {
            return Ok(d
                .and_hms_opt(0, 0, 0)
                .expect("midnight")
                .and_utc()
                .timestamp_millis());
        }
        Err(DateFormatError::Parse(format!(
            "Could not parse timestamp: value ({s}) does not match pattern ({})",
            self.pattern
        )))
    }
}

fn push_literal(out: &mut String, c: char) {
    if c == '%' {
        out.push_str("%%");
    } else {
        out.push(c);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_and_quotes() {
        assert_eq!(
            JavaDateFormat::new("'it''s' yyyy '%'")
                .unwrap()
                .chrono_pattern(),
            "it's %Y %%"
        );
        assert_eq!(JavaDateFormat::new("''").unwrap().chrono_pattern(), "'");
        assert!(matches!(
            JavaDateFormat::new("yyyy QQ"),
            Err(DateFormatError::Pattern(_))
        ));
    }

    #[test]
    fn translates_java_patterns() {
        let f = JavaDateFormat::new("'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH").unwrap();
        assert_eq!(
            f.format_millis(1_700_000_000_000, &chrono::Utc),
            "year=2023/month=11/day=14/hour=22"
        );
        let f = JavaDateFormat::new("yyyyMMdd").unwrap();
        assert_eq!(f.format_millis(0, &chrono::Utc), "19700101");
        let f = JavaDateFormat::new("yyyy-MM-dd'T'HH:mm:ss.SSS").unwrap();
        assert_eq!(
            f.parse_millis("2023-11-14T22:13:20.000").unwrap(),
            1_700_000_000_000
        );
        assert_eq!(
            f.format_millis(1_700_000_000_123, &chrono_tz::Europe::Paris),
            "2023-11-14T23:13:20.123"
        );
    }
}
