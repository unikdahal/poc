//! Fixed categories keep memory independent of the number of distinct errors,
//! even when every message embeds a different table, path or task id.
use super::Row;
use aho_corasick::AhoCorasick;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::LazyLock;

// Specific Spark conditions take precedence over enclosing exception types.
const RULES: &[(&str, &str)] = &[
    (
        "Out of memory",
        r"outofmemory|out_of_memory|out of memory|oomkilled|java heap space|gc overhead limit|exceeding memory limits|unable_to_acquire_memory|sparkoutofmemoryerror",
    ),
    (
        "Access denied",
        r"accessdenied|access denied|permission denied|accesscontrolexception|insufficient_privileges|not authorized|authorizationexception|forbidden",
    ),
    (
        "Table or view not found",
        r"table_or_view_not_found|nosuchtableexception|table or view not found|table or view cannot be found",
    ),
    (
        "Unresolved column",
        r"unresolved_column|unresolved_field|cannot resolve column|ambiguous_reference|column_not_found",
    ),
    (
        "SQL syntax",
        r"parse_syntax_error|parseexception|syntax error|mismatched input",
    ),
    (
        "Type mismatch",
        r"datatype_mismatch|cast_invalid_input|numberformatexception|classcastexception|type mismatch|cannot cast",
    ),
    (
        "Arithmetic error",
        r"arithmeticexception|arithmetic_overflow|divide_by_zero|division by zero",
    ),
    (
        "Missing file or path",
        r"filenotfoundexception|nosuchkey|path_not_found|file_not_exist|no such file or directory",
    ),
    ("Disk full", r"no space left on device|disk quota exceeded"),
    (
        "Shuffle fetch",
        r"fetchfailed|fetch failed|missing an output location|shuffle block not found",
    ),
    (
        "Timeout",
        r"timeoutexception|timed out|timeout expired|timeout waiting|deadline exceeded",
    ),
    (
        "Network connection",
        r"connectexception|unknownhostexception|connection reset|connection refused|socketexception|broken pipe",
    ),
    (
        "Executor lost",
        r"executorlostfailure|lost executor|executor heartbeat|executor_lost|executor exited",
    ),
    ("Python worker", r"pythonexception|python worker"),
    (
        "Serialization",
        r"notserializableexception|kryoexception|task not serializable|serialization failed",
    ),
    (
        "Write conflict",
        r"concurrentwriteexception|concurrentappendexception|concurrentdelete|concurrentmodificationexception|commitfailedexception|concurrent modification",
    ),
    (
        "SQL analysis",
        r"analysisexception|unresolved_routine|cannot resolve|unresolved_relation",
    ),
    ("Stage aborted", r"stage failure|job aborted|stage aborted"),
];

// Match all literals in one pass. The automaton is shared across workers.
static CONDITIONS: LazyLock<(AhoCorasick, Vec<&'static str>)> = LazyLock::new(|| {
    let (labels, patterns): (Vec<_>, Vec<_>) = RULES
        .iter()
        .flat_map(|&(label, patterns)| patterns.split('|').map(move |p| (label, p)))
        .unzip();
    let matcher = AhoCorasick::builder()
        .ascii_case_insensitive(true)
        .build(patterns)
        .unwrap();
    (matcher, labels)
});

pub(super) fn classify(error: Option<&str>) -> &'static str {
    let Some(text) = error.map(str::trim).filter(|s| !s.is_empty()) else {
        return "No recorded error";
    };
    // Work back up the cause chain if the innermost cause is unfamiliar.
    let (matcher, labels) = &*CONDITIONS;
    for cause in text.rsplit("Caused by:") {
        if let Some(i) = matcher
            .find_overlapping_iter(cause)
            .map(|m| m.pattern().as_usize())
            .min()
        {
            return labels[i];
        }
    }
    "Other errors"
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Example {
    pub key: String,
    pub app_id: String,
    pub attempt_id: Option<String>,
    pub user: String,
    pub submitted: i64,
    pub finished: Option<i64>,
    pub failed_tasks: i64,
    pub job_count: usize,
    pub execution_ids: Vec<i64>,
    pub error: Option<String>,
    pub sql_head: String,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub count: usize,
    pub bins: Vec<usize>,
    pub duration_ms: i64,
    pub timed: usize,
    pub first: i64,
    pub latest: Example,
}

pub(super) type Groups = BTreeMap<&'static str, Group>;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureSummary {
    pub groups: Groups,
    pub users: usize,
    pub engines: usize,
    pub partial: bool,
}

impl Example {
    fn rank(&self) -> (i64, &str, &Option<String>, &str) {
        (self.submitted, &self.app_id, &self.attempt_id, &self.key)
    }
}

impl Group {
    pub(super) fn record(
        groups: &mut Groups,
        reason: &'static str,
        row: &Row,
        bin: usize,
        bins: usize,
    ) {
        let example = || Example {
            key: row.key.clone(),
            app_id: row.app_id.clone(),
            attempt_id: row.attempt_id.clone(),
            user: row.user.as_ref().unwrap_or(&row.spark_user).clone(),
            submitted: row.submitted,
            finished: row.finished,
            failed_tasks: row.failed_tasks,
            job_count: row.job_count,
            execution_ids: row.execution_ids.iter().take(32).copied().collect(),
            error: row.error.clone(),
            sql_head: row.sql_head.clone(),
            fingerprint: row.fingerprint.clone(),
        };
        let g = groups.entry(reason).or_insert_with(|| Group {
            count: 0,
            bins: vec![0; bins],
            duration_ms: 0,
            timed: 0,
            first: row.submitted,
            latest: example(),
        });
        g.count += 1;
        g.bins[bin] += 1;
        g.first = g.first.min(row.submitted);
        if let Some(ms) = row.duration_ms {
            g.duration_ms = g.duration_ms.saturating_add(ms);
            g.timed += 1;
        }
        if (
            row.submitted,
            row.app_id.as_str(),
            &row.attempt_id,
            row.key.as_str(),
        ) > g.latest.rank()
        {
            g.latest = example();
        }
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.duration_ms = self.duration_ms.saturating_add(other.duration_ms);
        self.timed += other.timed;
        self.first = self.first.min(other.first);
        for (a, b) in self.bins.iter_mut().zip(other.bins) {
            *a += b;
        }

        if other.latest.rank() > self.latest.rank() {
            self.latest = other.latest;
        }
    }
}
