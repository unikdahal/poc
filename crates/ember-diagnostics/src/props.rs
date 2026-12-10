//! Spark configuration as recorded in the application's environment.

use std::collections::HashMap;

use ember_core::status::store::AppStore;

#[derive(Debug, Clone, Default)]
pub struct Props(pub HashMap<String, String>);

impl Props {
    pub fn of(store: &AppStore) -> Props {
        let mut m = HashMap::new();
        if let Some(env) = &store.environment {
            for (k, v) in &env.spark_properties {
                m.insert(k.clone(), v.clone());
            }
        }
        Props(m)
    }

    pub fn get(&self, k: &str) -> Option<&str> {
        self.0.get(k).map(|s| s.as_str())
    }

    pub fn bool_or(&self, k: &str, d: bool) -> bool {
        self.get(k).map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(d)
    }

    pub fn i64_or(&self, k: &str, d: i64) -> i64 {
        self.get(k).and_then(|v| v.trim().parse().ok()).unwrap_or(d)
    }

    /// Size property in bytes; bare numbers use `default_unit` like Spark's
    /// `ConfigBuilder.bytesConf` (e.g. "4g", "512m", "1024").
    pub fn bytes_or(&self, k: &str, default_unit: u64, d: Option<u64>) -> Option<u64> {
        match self.get(k) {
            Some(v) => parse_bytes(v, default_unit).or(d),
            None => d,
        }
    }

    pub fn display(&self, k: &str) -> String {
        self.get(k).map(|s| s.to_string()).unwrap_or_else(|| "(default)".into())
    }
}

pub fn parse_bytes(v: &str, default_unit: u64) -> Option<u64> {
    let s = v.trim().to_ascii_lowercase();
    if s.starts_with('-') {
        return None;
    }
    let idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let n: u64 = s[..idx].parse().ok()?;
    let mult: u64 = match s[idx..].trim() {
        "" => default_unit,
        "b" => 1,
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        "g" | "gb" | "gib" => 1 << 30,
        "t" | "tb" | "tib" => 1 << 40,
        _ => return None,
    };
    Some(n * mult)
}

/// `spark.sql.autoBroadcastJoinThreshold` in bytes; None when disabled (-1).
pub fn broadcast_threshold(p: &Props) -> Option<u64> {
    match p.get("spark.sql.autoBroadcastJoinThreshold") {
        None => Some(10 << 20),
        Some(v) if v.trim().starts_with('-') => None,
        Some(v) => parse_bytes(v, 1),
    }
}

pub fn fmt_bytes(b: f64) -> String {
    let units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b;
    let mut i = 0;
    while v.abs() >= 1024.0 && i < units.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 { format!("{v:.0} B") } else { format!("{v:.1} {}", units[i]) }
}

pub fn fmt_ms(ms: f64) -> String {
    if ms < 1000.0 {
        format!("{ms:.0} ms")
    } else if ms < 60_000.0 {
        format!("{:.1} s", ms / 1000.0)
    } else if ms < 3_600_000.0 {
        format!("{:.1} min", ms / 60_000.0)
    } else {
        format!("{:.2} h", ms / 3_600_000.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sizes() {
        assert_eq!(parse_bytes("4g", 1 << 20), Some(4 << 30));
        assert_eq!(parse_bytes("512", 1 << 20), Some(512 << 20));
        assert_eq!(parse_bytes("-1", 1), None);
        assert_eq!(parse_bytes("10MB", 1), Some(10 << 20));
    }
}
