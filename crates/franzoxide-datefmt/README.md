# franzoxide-datefmt

Java date patterns for [chrono](https://docs.rs/chrono): `SimpleDateFormat`,
`java.time.DateTimeFormatter` and Joda-Time `DateTimeFormat` patterns are
translated once to chrono format strings, then used to format and parse
timestamps.

Kafka Connect configurations are full of such patterns: the
`TimestampConverter` and `TimestampRouter` SMTs, the `path.format` of the
storage partitioners (S3, GCS, HDFS sinks)...

```rust
use franzoxide_datefmt::JavaDateFormat;

let f = JavaDateFormat::new("'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH")?;
assert_eq!(f.chrono_pattern(), "year=%Y/month=%m/day=%d/hour=%H");
assert_eq!(f.format_millis(1_700_000_000_000, &chrono::Utc), "year=2023/month=11/day=14/hour=22");

let iso = JavaDateFormat::new("yyyy-MM-dd'T'HH:mm:ss.SSS")?;
assert_eq!(iso.parse_millis("2023-11-14T22:13:20.000")?, 1_700_000_000_000);
```

Supported letters: `y Y u` (year), `M` (month, numeric or text), `w`, `D`,
`d`, `E`, `a`, `H k h`, `m`, `s`, `S` (fraction), `z Z X` (zones). Quoted
literals (`'T'`, `''`) are honoured. Other letters are rejected with
`DateFormatError::Pattern`.
