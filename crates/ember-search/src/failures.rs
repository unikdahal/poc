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
pub(super) type Tallies = BTreeMap<&'static str, Tally>;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureSummary {
    pub groups: Groups,
    pub users: usize,
    pub engines: usize,
    pub partial: bool,
}

/// A group while it is counted, from the columns alone. Which statement is
/// the latest is settled by submission time; the rows are read at the end,
/// one per group unless several were submitted in the same millisecond.
#[derive(Default)]
pub(super) struct Tally {
    count: usize,
    bins: Vec<usize>,
    duration_ms: i64,
    timed: usize,
    first: i64,
    last: i64,
    latest: Vec<(usize, u32)>,
}

impl Tally {
    /// `duration` is -1 for a statement without an end; `at` is its part and
    /// row.
    pub(super) fn record(tallies: &mut Tallies, reason: &'static str, submitted: i64, duration: i64, at: (usize, u32), bin: usize, bins: usize) {
        let t = tallies.entry(reason).or_insert_with(|| Tally {
            bins: vec![0; bins],
            first: submitted,
            last: submitted,
            ..Default::default()
        });
        t.count += 1;
        t.bins[bin] += 1;
        t.first = t.first.min(submitted);
        if duration >= 0 {
            t.duration_ms = t.duration_ms.saturating_add(duration);
            t.timed += 1;
        }
        if submitted > t.last {
            t.last = submitted;
            t.latest.clear();
        }
        if submitted == t.last {
            t.latest.push(at);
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
        if other.last > self.last {
            self.last = other.last;
            self.latest = other.latest;
        } else if other.last == self.last {
            self.latest.extend(other.latest);
        }
    }

    pub(super) fn latest(&self) -> &[(usize, u32)] {
        &self.latest
    }

    /// `rows`: those of `latest()`.
    pub(super) fn finish(self, rows: impl IntoIterator<Item = Row>) -> Option<Group> {
        let r = rows.into_iter().max_by(|a, b| (&a.app_id, &a.attempt_id, &a.key).cmp(&(&b.app_id, &b.attempt_id, &b.key)))?;
        Some(Group {
            count: self.count,
            bins: self.bins,
            duration_ms: self.duration_ms,
            timed: self.timed,
            first: self.first,
            latest: Example {
                user: r.user.unwrap_or(r.spark_user),
                key: r.key,
                app_id: r.app_id,
                attempt_id: r.attempt_id,
                submitted: r.submitted,
                finished: r.finished,
                failed_tasks: r.failed_tasks,
                job_count: r.job_count,
                execution_ids: r.execution_ids.into_iter().take(32).collect(),
                error: r.error,
                sql_head: r.sql_head,
                fingerprint: r.fingerprint,
            },
        })
    }
}
