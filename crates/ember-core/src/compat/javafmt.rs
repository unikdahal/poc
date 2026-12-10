//! Java/Scala formatting routines that Spark output depends on.

/// Decompose a finite, non-zero f64 into its shortest round-tripping decimal
/// digits and the decimal exponent `e` such that value = 0.d1d2d3... * 10^e.
fn shortest_digits(v: f64) -> (Vec<u8>, i32) {
    let mut buf = ryu::Buffer::new();
    let s = buf.format_finite(v.abs());
    // ryu output: "1.5", "1e16", "1.234e-7", "0.001", "123.0"
    let (mant, exp) = match s.find('e') {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().unwrap()),
        None => (s, 0),
    };
    let (int_part, frac_part) = match mant.find('.') {
        Some(i) => (&mant[..i], &mant[i + 1..]),
        None => (mant, ""),
    };
    let mut digits: Vec<u8> = int_part.bytes().chain(frac_part.bytes()).map(|b| b - b'0').collect();
    let mut point = int_part.len() as i32 + exp; // position of decimal point
    // strip leading zeros
    while digits.len() > 1 && digits[0] == 0 {
        digits.remove(0);
        point -= 1;
    }
    while digits.len() > 1 && *digits.last().unwrap() == 0 {
        digits.pop();
    }
    (digits, point)
}

/// `java.lang.Double.toString(double)` (JDK 19+ shortest-repr algorithm).
pub fn java_double_to_string(v: f64) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if v == 0.0 {
        return if v.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let (digits, point) = shortest_digits(v);
    let mut out = String::new();
    if v < 0.0 {
        out.push('-');
    }
    let abs = v.abs();
    if (1e-3..1e7).contains(&abs) {
        if point <= 0 {
            out.push_str("0.");
            for _ in 0..(-point) {
                out.push('0');
            }
            for d in &digits {
                out.push((b'0' + d) as char);
            }
        } else {
            let p = point as usize;
            for i in 0..p.max(digits.len()) {
                if i == p {
                    out.push('.');
                }
                out.push((b'0' + digits.get(i).copied().unwrap_or(0)) as char);
            }
            if digits.len() <= p {
                out.push_str(".0");
            }
        }
    } else {
        // computerized scientific notation d.dddE[-]n
        out.push((b'0' + digits[0]) as char);
        out.push('.');
        if digits.len() == 1 {
            out.push('0');
        } else {
            for d in &digits[1..] {
                out.push((b'0' + d) as char);
            }
        }
        out.push('E');
        out.push_str(&(point - 1).to_string());
    }
    out
}

/// `String.format(Locale.US, "%.{prec}f", v)`. Java's Formatter takes the
/// shortest decimal representation of the double and rounds it HALF_UP, which
/// differs from Rust's exact-binary rounding (e.g. 0.25 -> "0.3").
pub fn java_format_fixed(v: f64, prec: usize) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    let neg = v.is_sign_negative() && v != 0.0;
    let (mut digits, mut point) = if v == 0.0 { (vec![0u8], 1) } else { shortest_digits(v) };
    // digits represent 0.d1d2.. * 10^point. Keep `point + prec` digits.
    let keep = point + prec as i32;
    if keep < 0 {
        digits = vec![0];
        point = 1;
    } else if (keep as usize) < digits.len() {
        let round_up = digits[keep as usize] >= 5;
        digits.truncate(keep as usize);
        if round_up {
            let mut i = digits.len();
            loop {
                if i == 0 {
                    digits.insert(0, 1);
                    point += 1;
                    break;
                }
                i -= 1;
                if digits[i] == 9 {
                    digits[i] = 0;
                } else {
                    digits[i] += 1;
                    break;
                }
            }
        }
        if digits.is_empty() {
            digits = vec![0];
            point = 1;
        }
    }
    let mut int_part = String::new();
    let mut frac_part = String::new();
    if point <= 0 {
        int_part.push('0');
        for _ in 0..(-point) {
            frac_part.push('0');
        }
        for d in &digits {
            frac_part.push((b'0' + d) as char);
        }
    } else {
        for i in 0..point as usize {
            int_part.push((b'0' + digits.get(i).copied().unwrap_or(0)) as char);
        }
        for d in digits.iter().skip(point as usize) {
            frac_part.push((b'0' + d) as char);
        }
    }
    while frac_part.len() < prec {
        frac_part.push('0');
    }
    frac_part.truncate(prec);
    let all_zero = int_part.bytes().all(|b| b == b'0') && frac_part.bytes().all(|b| b == b'0');
    let mut out = String::new();
    if neg && !all_zero {
        out.push('-');
    }
    out.push_str(&int_part);
    if prec > 0 {
        out.push('.');
        out.push_str(&frac_part);
    }
    out
}

/// `(float) a / b` as Java computes it, widened back to double the way
/// `Formatter` does for a `Float` argument (via Float.toString digits).
pub fn java_float_div(a: i64, b: i64) -> f64 {
    // java.util.Formatter widens a Float argument to double ((double) f),
    // so 14950/1000f = 14.949999809.. formats as "14.9", not "15.0".
    (a as f32 / b as f32) as f64
}

const SI_SIZES: [i64; 7] = [1 << 60, 1 << 50, 1 << 40, 1 << 30, 1 << 20, 1 << 10, 1];
const SI_SUFFIXES: [&str; 7] = ["EiB", "PiB", "TiB", "GiB", "MiB", "KiB", "B"];

/// `org.apache.spark.util.Utils.bytesToString(Long)`
pub fn bytes_to_string(size: i64) -> String {
    let mut i = 0;
    while i < SI_SIZES.len() - 1 && (size as i128) < 2 * SI_SIZES[i] as i128 {
        i += 1;
    }
    format!("{} {}", java_format_fixed(size as f64 / SI_SIZES[i] as f64, 1), SI_SUFFIXES[i])
}

/// `org.apache.spark.util.Utils.msDurationToString`
pub fn ms_duration_to_string(ms: i64) -> String {
    let second = 1000;
    let minute = 60 * second;
    let hour = 60 * minute;
    if ms < second {
        format!("{ms} ms")
    } else if ms < minute {
        format!("{} s", java_format_fixed(java_float_div(ms, second), 1))
    } else if ms < hour {
        format!("{} m", java_format_fixed(java_float_div(ms, minute), 1))
    } else {
        format!("{} h", java_format_fixed(java_float_div(ms, hour), 2))
    }
}

/// `org.apache.spark.ui.UIUtils.formatDuration`
pub fn ui_format_duration(milliseconds: i64) -> String {
    if milliseconds < 100 {
        return format!("{milliseconds} ms");
    }
    let seconds = milliseconds as f64 / 1000.0;
    if seconds < 1.0 {
        return format!("{} s", java_format_fixed(seconds, 1));
    }
    if seconds < 60.0 {
        return format!("{} s", java_format_fixed(seconds, 0));
    }
    let minutes = seconds / 60.0;
    if minutes < 10.0 {
        return format!("{} min", java_format_fixed(minutes, 1));
    } else if minutes < 60.0 {
        return format!("{} min", java_format_fixed(minutes, 0));
    }
    let hours = minutes / 60.0;
    format!("{} h", java_format_fixed(hours, 1))
}

/// `NumberFormat.getIntegerInstance(Locale.US).format(long)`
pub fn group_thousands(v: i64) -> String {
    let s = v.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    if v < 0 {
        format!("-{out}")
    } else {
        out
    }
}

/// `NumberFormat.getNumberInstance(Locale.US).format(double)`: grouping,
/// at most 3 fraction digits, HALF_EVEN rounding on the exact decimal value.
pub fn number_format_decimal(v: f64) -> String {
    let scaled = v * 1000.0;
    let r = scaled.round_ties_even();
    // HALF_EVEN applies to the exact binary value; v*1000 is exact enough for
    // the tenths produced by Spark's average metrics.
    let neg = r < 0.0;
    let r = r.abs() as i64;
    let int = r / 1000;
    let mut frac = format!("{:03}", r % 1000);
    while frac.ends_with('0') {
        frac.pop();
    }
    let mut out = group_thousands(int);
    if !frac.is_empty() {
        out.push('.');
        out.push_str(&frac);
    }
    if neg && (int != 0 || !frac.is_empty()) {
        out.insert(0, '-');
    }
    out
}

/// `new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'GMT'")` in GMT.
pub fn iso_gmt(ms: i64) -> String {
    let dt = chrono::DateTime::from_timestamp_millis(ms).unwrap_or_default();
    dt.format("%Y-%m-%dT%H:%M:%S%.3fGMT").to_string()
}

/// `UIUtils.formatDate`: "yyyy/MM/dd HH:mm:ss" in the server's local time zone.
pub fn ui_format_date(ms: i64) -> String {
    use chrono::TimeZone;
    match chrono::Local.timestamp_millis_opt(ms) {
        chrono::LocalResult::Single(d) => d.format("%Y/%m/%d %H:%M:%S").to_string(),
        _ => String::new(),
    }
}

/// Java `String.hashCode()` (over UTF-16 code units).
pub fn java_string_hash(s: &str) -> i32 {
    let mut h: i32 = 0;
    for u in s.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(u as i32);
    }
    h
}

#[cfg(test)]
mod tests {
    #[test]
    fn float_widening_matches_java() {
        // values checked against JDK 21 String.format("%.1f", (float)m/1000f)
        for (m, want) in [(14950, "14.9 s"), (1050, "1.0 s"), (2350, "2.3 s"), (1250, "1.3 s"), (61500, "1.0 m"), (99950, "1.7 m")] {
            assert_eq!(super::ms_duration_to_string(m), want, "{m}");
        }
    }

    use super::*;

    #[test]
    fn doubles() {
        assert_eq!(java_double_to_string(0.0), "0.0");
        assert_eq!(java_double_to_string(1.0), "1.0");
        assert_eq!(java_double_to_string(0.25), "0.25");
        assert_eq!(java_double_to_string(123456.5), "123456.5");
        assert_eq!(java_double_to_string(1.0e7), "1.0E7");
        assert_eq!(java_double_to_string(3.4e10), "3.4E10");
        assert_eq!(java_double_to_string(0.001), "0.001");
        assert_eq!(java_double_to_string(0.0001), "1.0E-4");
        assert_eq!(java_double_to_string(9999999.0), "9999999.0");
        assert_eq!(java_double_to_string(4.55501414E8), "4.55501414E8");
    }

    #[test]
    fn fixed() {
        assert_eq!(java_format_fixed(0.25, 1), "0.3");
        assert_eq!(java_format_fixed(1.05, 1), "1.1");
        assert_eq!(java_format_fixed(2.0, 1), "2.0");
        assert_eq!(java_format_fixed(9.96, 1), "10.0");
        assert_eq!(java_format_fixed(0.04, 1), "0.0");
        assert_eq!(java_format_fixed(1234.5678, 2), "1234.57");
        assert_eq!(java_format_fixed(0.5, 0), "1");
    }

    #[test]
    fn sizes() {
        assert_eq!(bytes_to_string(0), "0.0 B");
        assert_eq!(bytes_to_string(2047), "2047.0 B");
        assert_eq!(bytes_to_string(2048), "2.0 KiB");
        assert_eq!(bytes_to_string(5 * 1024 * 1024 + 1), "5.0 MiB");
        assert_eq!(ms_duration_to_string(999), "999 ms");
        assert_eq!(ms_duration_to_string(1500), "1.5 s");
        assert_eq!(group_thousands(1234567), "1,234,567");
        assert_eq!(number_format_decimal(12.5), "12.5");
        assert_eq!(number_format_decimal(1234.0), "1,234");
    }

    #[test]
    fn dates() {
        assert_eq!(iso_gmt(-1), "1969-12-31T23:59:59.999GMT");
        assert_eq!(iso_gmt(1796745511079), "2026-12-08T15:58:31.079GMT");
    }
}
