//! Configuration, read the same way the Spark history server reads it:
//! `spark-defaults.conf` (or `--properties-file`), then `-Dkey=value` entries in
//! `SPARK_HISTORY_OPTS`, then `--conf key=value` / `-Dkey=value` arguments.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

/// The Spark version this server reports for `/api/v1/version` and whose
/// behaviour it reproduces.
pub const SPARK_VERSION: &str = "4.0.1";

#[derive(Debug, Clone)]
pub struct Conf {
    pub props: HashMap<String, String>,
}

impl Conf {
    pub fn load(args: &[String]) -> anyhow::Result<Conf> {
        let mut props = HashMap::new();
        let mut props_file: Option<PathBuf> = None;
        let mut ember_toml: Option<PathBuf> = std::env::var("EMBER_CONFIG").ok().map(PathBuf::from);
        let mut cli: Vec<(String, String)> = vec![];
        let mut i = 0;
        while i < args.len() {
            let a = &args[i];
            if a == "--config" && i + 1 < args.len() {
                ember_toml = Some(PathBuf::from(&args[i + 1]));
                i += 2;
                continue;
            }
            if a == "--properties-file" && i + 1 < args.len() {
                props_file = Some(PathBuf::from(&args[i + 1]));
                i += 2;
                continue;
            }
            if a == "--conf" && i + 1 < args.len() {
                if let Some((k, v)) = args[i + 1].split_once('=') {
                    cli.push((k.to_string(), v.to_string()));
                }
                i += 2;
                continue;
            }
            if let Some(kv) = a.strip_prefix("-D") {
                if let Some((k, v)) = kv.split_once('=') {
                    cli.push((k.to_string(), v.to_string()));
                }
            }
            i += 1;
        }
        let file = props_file.or_else(|| {
            let dir = std::env::var("SPARK_CONF_DIR")
                .ok()
                .map(PathBuf::from)
                .or_else(|| std::env::var("SPARK_HOME").ok().map(|h| PathBuf::from(h).join("conf")))?;
            let f = dir.join("spark-defaults.conf");
            f.exists().then_some(f)
        });
        if let Some(f) = file {
            let text = std::fs::read_to_string(&f)?;
            for line in text.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let mut parts = line.splitn(2, |c: char| c.is_whitespace() || c == '=');
                if let (Some(k), Some(v)) = (parts.next(), parts.next()) {
                    if k.starts_with("spark.") || k.starts_with("ember.") {
                        props.insert(k.trim().to_string(), v.trim().to_string());
                    }
                }
            }
        }
        // ember.toml (explicit, else ./ember.toml if present)
        let toml_path = ember_toml.or_else(|| {
            let p = PathBuf::from("ember.toml");
            p.exists().then_some(p)
        });
        if let Some(p) = toml_path {
            let text = std::fs::read_to_string(&p)?;
            let table: toml::Table = text.parse().map_err(|e| anyhow::anyhow!("{}: {e}", p.display()))?;
            let mut flat = vec![];
            flatten_toml("", &toml::Value::Table(table), &mut flat);
            for (k, v) in flat {
                props.insert(alias(&k), v);
            }
        }
        if let Ok(opts) = std::env::var("SPARK_HISTORY_OPTS") {
            for tok in shell_split(&opts) {
                if let Some(kv) = tok.strip_prefix("-D") {
                    if let Some((k, v)) = kv.split_once('=') {
                        props.insert(k.to_string(), v.to_string());
                    }
                }
            }
        }
        for (env, key) in [
            ("EMBER_LOG_DIR", "spark.history.fs.logDirectory"),
            ("EMBER_PORT", "spark.history.ui.port"),
            ("EMBER_HOST", "spark.history.ui.host"),
            ("EMBER_DATA_DIR", "ember.data.dir"),
            ("EMBER_POLL_INTERVAL", "spark.history.fs.update.interval"),
        ] {
            if let Ok(v) = std::env::var(env) {
                props.insert(key.to_string(), v);
            }
        }
        for (k, v) in cli {
            props.insert(alias(&k), v);
        }
        Ok(Conf { props })
    }

    /// `(suffix, value)` for every key that starts with `prefix`.
    pub fn entries_with_prefix(&self, prefix: &str) -> Vec<(String, String)> {
        let mut v: Vec<(String, String)> =
            self.props.iter().filter_map(|(k, v)| k.strip_prefix(prefix).map(|s| (s.to_string(), v.clone()))).collect();
        v.sort();
        v
    }

    pub fn get(&self, k: &str) -> Option<&str> {
        self.props.get(k).map(|s| s.as_str())
    }
    pub fn get_or(&self, k: &str, d: &str) -> String {
        self.get(k).unwrap_or(d).to_string()
    }
    pub fn get_usize(&self, k: &str, d: usize) -> usize {
        self.get(k).and_then(|v| v.trim().parse().ok()).unwrap_or(d)
    }
    pub fn get_bool(&self, k: &str, d: bool) -> bool {
        self.get(k).map(|v| v.trim().eq_ignore_ascii_case("true")).unwrap_or(d)
    }
    /// Spark time string: "10s", "1d", "500ms", bare numbers use `default_unit`.
    pub fn get_duration(&self, k: &str, d: Duration) -> Duration {
        self.get(k).and_then(|v| parse_duration(v, "s")).unwrap_or(d)
    }

    pub fn log_directory(&self) -> String {
        self.get_or("spark.history.fs.logDirectory", "file:/tmp/spark-events")
    }

    pub fn status(&self) -> StatusConfig {
        StatusConfig {
            retained_jobs: self.get_usize("spark.ui.retainedJobs", 1000),
            retained_stages: self.get_usize("spark.ui.retainedStages", 1000),
            retained_tasks: self.get_usize("spark.ui.retainedTasks", 100000),
            retained_dead_executors: self.get_usize("spark.ui.retainedDeadExecutors", 100),
            retained_executions: self.get_usize("spark.sql.ui.retainedExecutions", 1000),
            max_graph_root_nodes: self.get_usize("spark.ui.dagGraph.retainedRootRDDs", i32::MAX as usize),
        }
    }

    pub fn redaction_regex(&self) -> Option<regex::Regex> {
        let r = self.get_or("spark.redaction.regex", "(?i)secret|password|token|access[.]?key");
        regex::Regex::new(&r).ok()
    }

    pub fn redactor(&self) -> crate::redact::Redactor {
        crate::redact::Redactor::new(self.redaction_regex())
    }
}

#[derive(Debug, Clone)]
pub struct StatusConfig {
    pub retained_jobs: usize,
    pub retained_stages: usize,
    pub retained_tasks: usize,
    pub retained_dead_executors: usize,
    pub retained_executions: usize,
    pub max_graph_root_nodes: usize,
}

impl Default for StatusConfig {
    fn default() -> Self {
        StatusConfig {
            retained_jobs: 1000,
            retained_stages: 1000,
            retained_tasks: 100000,
            retained_dead_executors: 100,
            retained_executions: 1000,
            max_graph_root_nodes: i32::MAX as usize,
        }
    }
}

pub fn parse_duration(v: &str, default_unit: &str) -> Option<Duration> {
    let v = v.trim().to_ascii_lowercase();
    let idx = v.find(|c: char| !c.is_ascii_digit()).unwrap_or(v.len());
    let (num, unit) = v.split_at(idx);
    let n: u64 = num.parse().ok()?;
    let unit = if unit.is_empty() { default_unit } else { unit.trim() };
    Some(match unit {
        "us" => Duration::from_micros(n),
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" | "min" => Duration::from_secs(n * 60),
        "h" => Duration::from_secs(n * 3600),
        "d" => Duration::from_secs(n * 86400),
        _ => return None,
    })
}

fn shell_split(s: &str) -> Vec<String> {
    let mut out = vec![];
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for c in s.chars() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), c) => cur.push(c),
            (None, '"') | (None, '\'') => quote = Some(c),
            (None, c) if c.is_whitespace() => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            (None, c) => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Ember's own names for Spark settings (spec 2.1.1); Spark's names stay canonical.
fn alias(k: &str) -> String {
    match k {
        "ingest.log_directory" => "spark.history.fs.logDirectory",
        "ingest.poll_interval_secs" => "spark.history.fs.update.interval",
        "server.port" => "spark.history.ui.port",
        "server.host" => "spark.history.ui.host",
        "server.proxy_base" => "spark.ui.proxyBase",
        "store.data_dir" => "ember.data.dir",
        "auth.acls_enabled" => "spark.history.ui.acls.enable",
        "auth.admin_users" => "spark.history.ui.admin.acls",
        other => other,
    }
    .to_string()
}

fn flatten_toml(prefix: &str, v: &toml::Value, out: &mut Vec<(String, String)>) {
    match v {
        toml::Value::Table(t) => {
            for (k, v) in t {
                let key = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
                flatten_toml(&key, v, out);
            }
        }
        toml::Value::String(s) => out.push((prefix.to_string(), s.clone())),
        toml::Value::Array(a) => out.push((
            prefix.to_string(),
            a.iter().map(|x| x.as_str().map(String::from).unwrap_or_else(|| x.to_string())).collect::<Vec<_>>().join(","),
        )),
        other => {
            let s = other.to_string();
            // poll interval in seconds needs a unit for Spark's duration parser
            if prefix == "ingest.poll_interval_secs" { out.push((prefix.to_string(), format!("{s}s"))) } else { out.push((prefix.to_string(), s)) }
        }
    }
}
