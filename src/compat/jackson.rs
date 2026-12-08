//! Byte-compatible re-implementation of Jackson's `DefaultPrettyPrinter`, which is
//! what Spark's REST API uses (`SerializationFeature.INDENT_OUTPUT`).
//!
//! Rules (Jackson 2.x defaults):
//! * objects: `{` newline, two spaces per *object* nesting level, `"k" : v`,
//!   `,` + newline between entries, empty object is `{ }`
//! * arrays are inline: `[ a, b ]`, empty array is `[ ]`; arrays do not add indentation
//! * doubles are printed with `java.lang.Double.toString`; NaN/Infinity are quoted
//! * strings escape `"`, `\` and control characters only (non-ASCII is written raw)

use serde_json::Value;

use super::javafmt::java_double_to_string;

pub fn to_string_pretty(v: &Value) -> String {
    let mut out = String::with_capacity(256);
    write_value(&mut out, v, 0);
    out
}

fn indent(out: &mut String, level: usize) {
    out.push('\n');
    for _ in 0..level {
        out.push_str("  ");
    }
}

fn write_value(out: &mut String, v: &Value, level: usize) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.push_str(itoa::Buffer::new().format(i));
            } else if let Some(u) = n.as_u64() {
                out.push_str(itoa::Buffer::new().format(u));
            } else {
                let f = n.as_f64().unwrap_or(f64::NAN);
                out.push_str(&java_double_to_string(f));
            }
        }
        Value::String(s) => write_str(out, s),
        Value::Array(items) => {
            if items.is_empty() {
                out.push_str("[ ]");
                return;
            }
            out.push_str("[ ");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_value(out, item, level);
            }
            out.push_str(" ]");
        }
        Value::Object(map) => {
            if map.is_empty() {
                out.push_str("{ }");
                return;
            }
            out.push('{');
            let mut first = true;
            for (k, val) in map {
                if !first {
                    out.push(',');
                }
                first = false;
                indent(out, level + 1);
                write_str(out, k);
                out.push_str(" : ");
                write_value(out, val, level + 1);
            }
            indent(out, level);
            out.push('}');
        }
    }
}

/// Jackson writes non-finite doubles as quoted strings. serde_json cannot hold
/// NaN in a `Number`, so callers encode them as `Value::String("NaN")`, which
/// prints identically.
pub fn write_str(out: &mut String, s: &str) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                let b = c as u32 as usize;
                out.push_str("\\u00");
                out.push(HEX[b >> 4] as char);
                out.push(HEX[b & 0xF] as char);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_jackson_layout() {
        let v = json!([{"id": "driver", "a": [], "b": {}, "c": [1, 2], "d": {"x": 1.0}}]);
        let s = to_string_pretty(&v);
        assert_eq!(
            s,
            "[ {\n  \"id\" : \"driver\",\n  \"a\" : [ ],\n  \"b\" : { },\n  \"c\" : [ 1, 2 ],\n  \"d\" : {\n    \"x\" : 1.0\n  }\n} ]"
        );
    }

    #[test]
    fn nested_arrays_inline() {
        let v = json!({"p": [["a", "b"], ["c", "d"]]});
        assert_eq!(to_string_pretty(&v), "{\n  \"p\" : [ [ \"a\", \"b\" ], [ \"c\", \"d\" ] ]\n}");
    }
}
