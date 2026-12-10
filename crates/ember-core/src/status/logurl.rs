//! `spark.history.custom.executor.log.url`: Spark's `ExecutorLogUrlHandler`.
//!
//! The pattern's `{{NAME}}` placeholders are filled from the executor's
//! attributes (YARN sets CONTAINER_ID, NM_HOST, ...; on Kubernetes and
//! standalone, `SPARK_EXECUTOR_ATTRIBUTE_<NAME>` environment variables on the
//! executor become attributes). `{{FILE_NAME}}` yields one URL per file in
//! the `LOG_FILES` attribute. If an attribute is missing, the original URLs
//! are kept, as in Spark.

use std::collections::BTreeSet;
use std::sync::LazyLock;

use regex::Regex;

use super::model::SMap;

static PLACEHOLDER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\{\{([A-Za-z0-9_\-]+)\}\}").unwrap());

pub fn apply_pattern(logs: &SMap<String, String>, attributes: &SMap<String, String>, pattern: &str) -> SMap<String, String> {
    let all: BTreeSet<&str> = PLACEHOLDER.captures_iter(pattern).map(|c| c.get(1).unwrap().as_str()).collect();
    let needed: Vec<&str> = all.iter().copied().filter(|p| *p != "FILE_NAME").collect();
    let has = |k: &str| attributes.get(&k.to_string()).is_some();
    if needed.iter().any(|p| *p == "LOG_FILES" || !has(p)) {
        tracing::debug!("custom executor log URL: attributes missing for {needed:?}; keeping the original URLs");
        return logs.clone();
    }
    if all.contains("FILE_NAME") && !has("LOG_FILES") {
        tracing::debug!("custom executor log URL uses {{{{FILE_NAME}}}} but the executor has no LOG_FILES attribute");
        return logs.clone();
    }
    let url = needed.iter().fold(pattern.to_string(), |u, p| u.replace(&format!("{{{{{p}}}}}"), attributes.get(&p.to_string()).unwrap()));
    if all.contains("FILE_NAME") {
        let files = attributes.get(&"LOG_FILES".to_string()).unwrap();
        SMap::from_vec(files.split(',').map(|f| (f.to_string(), url.replace("{{FILE_NAME}}", f))).collect())
    } else {
        SMap::from_vec(vec![("log".to_string(), url)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(kv: &[(&str, &str)]) -> SMap<String, String> {
        SMap::from_vec(kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())
    }

    #[test]
    fn spark_cases() {
        let logs = m(&[("stdout", "http://nm:8042/stdout"), ("stderr", "http://nm:8042/stderr")]);
        let attrs = m(&[("CLUSTER_ID", "c1"), ("CONTAINER_ID", "container_1"), ("LOG_FILES", "stdout,stderr")]);
        let one = apply_pattern(&logs, &attrs, "http://logs/{{CLUSTER_ID}}/{{CONTAINER_ID}}");
        assert_eq!(one.entries, vec![("log".to_string(), "http://logs/c1/container_1".to_string())]);
        let files = apply_pattern(&logs, &attrs, "http://logs/{{CONTAINER_ID}}/{{FILE_NAME}}");
        assert_eq!(files.get(&"stderr".to_string()).unwrap(), "http://logs/container_1/stderr");
        assert_eq!(files.len(), 2);
        // a missing attribute keeps what the app logged
        assert_eq!(apply_pattern(&logs, &attrs, "http://logs/{{NM_HOST}}").entries, logs.entries);
        assert_eq!(apply_pattern(&logs, &m(&[("CONTAINER_ID", "x")]), "http://l/{{CONTAINER_ID}}/{{FILE_NAME}}").entries, logs.entries);
        // no placeholders: one fixed link
        assert_eq!(apply_pattern(&logs, &attrs, "http://grafana/explore").entries, vec![("log".to_string(), "http://grafana/explore".to_string())]);
    }
}
