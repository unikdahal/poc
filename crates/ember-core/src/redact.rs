//! Spark's `Utils.redact`: a property whose key or value matches
//! `spark.redaction.regex` keeps its key and loses its value. Every place
//! Ember shows or stores configuration goes through this: the REST API, the
//! classic UI, the SQL warehouse and run diffs.

/// Spark's `Utils.REDACTION_REPLACEMENT_TEXT`.
pub const REDACTED: &str = "*********(redacted)";

#[derive(Debug, Clone, Default)]
pub struct Redactor(Option<regex::Regex>);

impl Redactor {
    pub fn new(re: Option<regex::Regex>) -> Redactor {
        Redactor(re)
    }

    /// Whether this property's value must be hidden.
    pub fn hides(&self, key: &str, value: &str) -> bool {
        self.0.as_ref().is_some_and(|r| r.is_match(key) || r.is_match(value))
    }

    pub fn value<'a>(&self, key: &str, value: &'a str) -> &'a str {
        if self.hides(key, value) { REDACTED } else { value }
    }

    pub fn pairs(&self, kvs: &[(String, String)]) -> Vec<(String, String)> {
        kvs.iter().map(|(k, v)| (k.clone(), self.value(k, v).to_string())).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hides_by_key_or_value() {
        let r = Redactor::new(regex::Regex::new("(?i)secret|password|token|access[.]?key").ok());
        assert_eq!(r.value("spark.hadoop.fs.s3a.secret.key", "abc"), REDACTED);
        assert_eq!(r.value("spark.jdbc.url", "jdbc:x?password=p"), REDACTED);
        assert_eq!(r.value("spark.executor.memory", "4g"), "4g");
        assert_eq!(Redactor::default().value("password", "x"), "x");
    }
}
