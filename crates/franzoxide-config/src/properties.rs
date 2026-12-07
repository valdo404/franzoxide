//! `java.util.Properties#load` compatible parser and writer.

use std::collections::BTreeMap;

/// Parses properties text with the exact rules of `Properties.load(Reader)`:
/// `#`/`!` comments, `=`/`:`/whitespace separators, backslash line
/// continuations and `\t \n \r \f \uXXXX` escapes. Later keys win.
pub fn parse(input: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut lines = input.split('\n').map(|l| l.strip_suffix('\r').unwrap_or(l));
    while let Some(line) = lines.next() {
        let trimmed = line.trim_start_matches([' ', '\t', '\x0c']);
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('!') {
            continue;
        }
        // Join continuation lines: an odd number of trailing backslashes.
        let mut logical = String::from(trimmed);
        while ends_with_odd_backslashes(&logical) {
            logical.pop();
            match lines.next() {
                Some(next) => logical.push_str(next.trim_start_matches([' ', '\t', '\x0c'])),
                None => break,
            }
        }
        let (key, value) = split_key_value(&logical);
        out.insert(unescape(key), unescape(value));
    }
    out
}

fn ends_with_odd_backslashes(s: &str) -> bool {
    s.chars().rev().take_while(|&c| c == '\\').count() % 2 == 1
}

fn split_key_value(line: &str) -> (&str, &str) {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut escaped = false;
    while i < bytes.len() {
        let c = bytes[i];
        if escaped {
            escaped = false;
        } else if c == b'\\' {
            escaped = true;
        } else if matches!(c, b'=' | b':' | b' ' | b'\t' | b'\x0c') {
            break;
        }
        i += 1;
    }
    let key = &line[..i];
    let mut rest = &line[i..];
    rest = rest.trim_start_matches([' ', '\t', '\x0c']);
    if let Some(r) = rest.strip_prefix(['=', ':']) {
        rest = r.trim_start_matches([' ', '\t', '\x0c']);
    }
    (key, rest)
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\x0c'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                match u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    Some(ch) => out.push(ch),
                    None => out.push_str(&hex),
                }
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}

/// Serializes properties (sorted keys), escaping like `Properties.store`.
pub fn write(props: &BTreeMap<String, String>) -> String {
    fn esc(s: &str, is_key: bool) -> String {
        let mut out = String::new();
        for (i, c) in s.chars().enumerate() {
            match c {
                '\\' => out.push_str("\\\\"),
                '\t' => out.push_str("\\t"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\x0c' => out.push_str("\\f"),
                ' ' if is_key || i == 0 => out.push_str("\\ "),
                '=' | ':' | '#' | '!' => {
                    out.push('\\');
                    out.push(c);
                }
                c => out.push(c),
            }
        }
        out
    }
    props
        .iter()
        .map(|(k, v)| format!("{}={}\n", esc(k, true), esc(v, false)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_java_properties() {
        let text = r#"
# comment
! other comment
bootstrap.servers=kafka:9092
group.id = connect-cluster
key.converter: org.apache.kafka.connect.json.JsonConverter
spaced value with spaces
plugin.path=/usr/share/java,\
    /opt/connectors
escaped\=key=a\tbA
empty=
"#;
        let p = parse(text);
        assert_eq!(p["bootstrap.servers"], "kafka:9092");
        assert_eq!(p["group.id"], "connect-cluster");
        assert_eq!(
            p["key.converter"],
            "org.apache.kafka.connect.json.JsonConverter"
        );
        assert_eq!(p["spaced"], "value with spaces");
        assert_eq!(p["plugin.path"], "/usr/share/java,/opt/connectors");
        assert_eq!(p["escaped=key"], "a\tbA");
        assert_eq!(p["empty"], "");
    }

    #[test]
    fn write_then_parse_round_trips() {
        let mut m = BTreeMap::new();
        m.insert("a key".to_owned(), " lead=x:y\n".to_owned());
        m.insert("b".to_owned(), "c\\d".to_owned());
        assert_eq!(parse(&write(&m)), m);
    }
}
