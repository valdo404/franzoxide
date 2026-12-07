//! Partitioners of `kafka-connect-storage-common`: the encoded partition is
//! the directory between `<topics.dir>/<topic>` and the object name.

use chrono::{DateTime, Offset, TimeZone, Utc};
use chrono_tz::Tz;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, Value, logical};
use franzoxide_datefmt::JavaDateFormat;
use franzoxide_plugin_sdk::{ConnectError, ConnectResult};

use crate::config::{
    PARTITION_DURATION, PARTITION_FIELD, PATH_FORMAT, TIMESTAMP_EXTRACTOR, TIMESTAMP_FIELD,
    TIMEZONE,
};

const PREFIX: &str = "io.confluent.connect.storage.partitioner.";
const HOURLY_FORMAT: &str = "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH";
const DAILY_FORMAT: &str = "'year'=YYYY/'month'=MM/'day'=dd";

/// Where a record's timestamp comes from (`timestamp.extractor`).
#[derive(Debug, Clone)]
pub enum TimestampExtractor {
    Wallclock,
    Record,
    RecordField(Vec<String>),
}

#[derive(Debug, Clone)]
pub enum Partitioner {
    Default,
    Field(Vec<String>),
    Time {
        format: JavaDateFormat,
        duration_ms: i64,
        timezone: Tz,
        extractor: TimestampExtractor,
    },
}

fn err(m: impl Into<String>) -> ConnectError {
    ConnectError::new(m).with_class("org.apache.kafka.common.config.ConfigException")
}

impl Partitioner {
    pub fn configure(class: &str, config: &ConfigMap) -> ConnectResult<Self> {
        let simple = class.strip_prefix(PREFIX).unwrap_or(class);
        let time = |format: &str, duration: i64| -> ConnectResult<Partitioner> {
            let tz_name = config
                .get_non_blank(TIMEZONE)
                .ok_or_else(|| err(format!("{TIMEZONE} is required by time based partitioners")))?;
            let timezone: Tz = tz_name
                .parse()
                .map_err(|e| err(format!("invalid {TIMEZONE} {tz_name}: {e}")))?;
            let extractor = match config.get_string_or(TIMESTAMP_EXTRACTOR, "Wallclock") {
                "Wallclock" => TimestampExtractor::Wallclock,
                "Record" => TimestampExtractor::Record,
                "RecordField" => TimestampExtractor::RecordField(
                    config
                        .get_string_or(TIMESTAMP_FIELD, "timestamp")
                        .split('.')
                        .map(str::to_owned)
                        .collect(),
                ),
                other => return Err(err(format!("unsupported {TIMESTAMP_EXTRACTOR} {other}"))),
            };
            if duration <= 0 {
                return Err(err(format!("{PARTITION_DURATION} must be positive")));
            }
            Ok(Partitioner::Time {
                format: JavaDateFormat::new(format).map_err(|e| err(e.to_string()))?,
                duration_ms: duration,
                timezone,
                extractor,
            })
        };
        match simple {
            "DefaultPartitioner" => Ok(Partitioner::Default),
            "FieldPartitioner" => {
                let fields = config.get_list(PARTITION_FIELD);
                if fields.is_empty() {
                    return Err(err(format!(
                        "{PARTITION_FIELD} is required by the FieldPartitioner"
                    )));
                }
                Ok(Partitioner::Field(fields))
            }
            "TimeBasedPartitioner" => {
                let format = config
                    .get_non_blank(PATH_FORMAT)
                    .ok_or_else(|| err(format!("{PATH_FORMAT} is required")))?;
                let duration = config
                    .get_i64(PARTITION_DURATION, -1)
                    .map_err(|e| err(e.to_string()))?;
                time(format, duration)
            }
            "HourlyPartitioner" => time(HOURLY_FORMAT, 3_600_000),
            "DailyPartitioner" => time(DAILY_FORMAT, 86_400_000),
            other => Err(err(format!("unsupported partitioner {other}"))),
        }
    }

    /// The record's timestamp as seen by this partitioner (also used for
    /// `rotate.interval.ms`); `None` for non time based partitioners.
    pub fn timestamp(&self, record: &ConnectRecord, now_ms: i64) -> ConnectResult<Option<i64>> {
        let Partitioner::Time { extractor, .. } = self else {
            return Ok(None);
        };
        Ok(Some(match extractor {
            TimestampExtractor::Wallclock => now_ms,
            TimestampExtractor::Record => record.timestamp.ok_or_else(|| {
                ConnectError::new(format!(
                    "record {}-{}@{} has no timestamp",
                    record.topic,
                    record.kafka_partition.unwrap_or(-1),
                    record.kafka_offset
                ))
            })?,
            TimestampExtractor::RecordField(path) => {
                let v = field(&record.value, path).ok_or_else(|| {
                    ConnectError::new(format!("timestamp field {} not found", path.join(".")))
                })?;
                match v {
                    Value::Int64(t) => *t,
                    Value::Int32(t) => i64::from(*t),
                    Value::String(s) => DateTime::parse_from_rfc3339(s)
                        .map(|d| d.timestamp_millis())
                        .or_else(|_| s.parse::<i64>())
                        .map_err(|_| ConnectError::new(format!("unparseable timestamp {s}")))?,
                    other => {
                        return Err(ConnectError::new(format!(
                            "unsupported timestamp field type {}",
                            other.type_name()
                        )));
                    }
                }
            }
        }))
    }

    /// The encoded partition of a record.
    pub fn encode(&self, record: &ConnectRecord, timestamp: Option<i64>) -> ConnectResult<String> {
        match self {
            Partitioner::Default => Ok(format!(
                "partition={}",
                record.kafka_partition.unwrap_or_default()
            )),
            Partitioner::Field(fields) => {
                let mut parts = Vec::with_capacity(fields.len());
                for f in fields {
                    let path: Vec<String> = f.split('.').map(str::to_owned).collect();
                    let v = field(&record.value, &path).ok_or_else(|| {
                        ConnectError::new(format!("partition field {f} not found in record"))
                    })?;
                    let s = match v {
                        Value::String(s) => s.clone(),
                        Value::Int8(i) => i.to_string(),
                        Value::Int16(i) => i.to_string(),
                        Value::Int32(i) => i.to_string(),
                        Value::Int64(i) => i.to_string(),
                        Value::Boolean(b) => b.to_string(),
                        other => {
                            return Err(ConnectError::new(format!(
                                "partition field {f} has unsupported type {}",
                                other.type_name()
                            )));
                        }
                    };
                    parts.push(format!("{f}={s}"));
                }
                Ok(parts.join("/"))
            }
            Partitioner::Time {
                format,
                duration_ms,
                timezone,
                ..
            } => {
                let ts = timestamp.ok_or_else(|| ConnectError::new("missing timestamp"))?;
                Ok(format.format_millis(bucket(ts, *duration_ms, timezone), timezone))
            }
        }
    }
}

/// Start of the time partition holding `ts`, aligned in the time zone
/// (`TimeBasedPartitioner.getPartition`).
fn bucket(ts: i64, duration: i64, tz: &Tz) -> i64 {
    let offset = Utc
        .timestamp_millis_opt(ts)
        .single()
        .map(|d| {
            i64::from(
                tz.offset_from_utc_datetime(&d.naive_utc())
                    .fix()
                    .local_minus_utc(),
            ) * 1000
        })
        .unwrap_or(0);
    let local = ts + offset;
    local.div_euclid(duration) * duration - offset
}

/// A field of a struct or map value, by path.
fn field<'a>(value: &'a Value, path: &[String]) -> Option<&'a Value> {
    let mut v = value;
    for p in path {
        v = match v {
            Value::Struct(s) => s.get(p).ok()?,
            Value::Map(_) => v.map_get(p)?,
            _ => return None,
        };
    }
    // Logical timestamps are stored as their physical value already.
    let _ = logical::TIMESTAMP;
    Some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(partition: i32, value: Value, timestamp: Option<i64>) -> ConnectRecord {
        let mut r = ConnectRecord::new("t", value);
        r.kafka_partition = Some(partition);
        r.timestamp = timestamp;
        r
    }

    #[test]
    fn default_and_field() {
        let r = record(
            3,
            Value::string_map([("region", Value::String("eu".into()))]),
            None,
        );
        assert_eq!(
            Partitioner::Default.encode(&r, None).unwrap(),
            "partition=3"
        );
        let p = Partitioner::Field(vec!["region".into()]);
        assert_eq!(p.encode(&r, None).unwrap(), "region=eu");
    }

    #[test]
    fn hourly_in_a_time_zone() {
        let mut c = ConfigMap::new();
        c.insert(TIMEZONE, "Europe/Paris");
        c.insert(TIMESTAMP_EXTRACTOR, "Record");
        let p = Partitioner::configure(
            "io.confluent.connect.storage.partitioner.HourlyPartitioner",
            &c,
        )
        .unwrap();
        // 2024-01-15T23:30:00Z is 00:30 on the 16th in Paris.
        let r = record(0, Value::Null, Some(1_705_361_400_000));
        let ts = p.timestamp(&r, 0).unwrap();
        assert_eq!(
            p.encode(&r, ts).unwrap(),
            "year=2024/month=01/day=16/hour=00"
        );
    }

    #[test]
    fn daily_buckets_align_on_local_midnight() {
        let tz: Tz = "America/New_York".parse().unwrap();
        // 2024-01-15T03:00:00Z is still the 14th in New York.
        let b = bucket(1_705_287_600_000, 86_400_000, &tz);
        let d = tz.timestamp_millis_opt(b).unwrap();
        assert_eq!(d.format("%Y-%m-%d %H:%M").to_string(), "2024-01-14 00:00");
    }
}
