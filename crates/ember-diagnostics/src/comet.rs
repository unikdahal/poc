//! Apache DataFusion Comet native-execution and JVM fallback analysis.
//!
//! Works directly from the replayed [`AppStore`]:
//! - Detects Comet from `spark.plugins`, `spark.comet.*` properties, `Comet*`
//!   plan nodes, or `COMET:` explanation annotations in physical plans.
//! - Extracts explicit `COMET:` fallback reasons emitted when
//!   `spark.comet.explainFallback.enabled=true`, grouping and categorizing them
//!   with actionable configuration hints.
//! - Classifies every SQL physical plan operator into Native (`Comet*`),
//!   Columnar↔Row transitions (`CometColumnarToRow`, `CometSparkToColumnar`,
//!   `ColumnarToRow`, `RowToColumnar`, `CometCollectLimit`), or JVM fallback,
//!   attributing operator wall/CPU timing from `metric_totals`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use ember_core::status::sql::{PlanNode, SqlExecutionUiData};
use ember_core::status::store::AppStore;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CometReport {
    pub detected: bool,
    pub plugin_enabled: bool,
    pub explain_fallback_enabled: bool,
    pub configs: Vec<CometConfig>,
    pub summary: CometSummary,
    pub reasons: Vec<FallbackReasonGroup>,
    pub jvm_operators: Vec<JvmOperatorSummary>,
    pub executions: Vec<CometExecution>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CometConfig {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CometSummary {
    pub total_executions: usize,
    pub executions_with_comet: usize,
    pub executions_with_fallbacks: usize,
    pub native_ops: usize,
    pub jvm_ops: usize,
    pub transition_ops: usize,
    pub total_ops: usize,
    pub native_op_pct: f64,
    pub native_time_ms: f64,
    pub jvm_time_ms: f64,
    pub transition_time_ms: f64,
    pub native_time_pct: Option<f64>,
    pub total_fallback_reasons: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FallbackReasonGroup {
    pub reason: String,
    pub category: &'static str,
    pub occurrences: usize,
    pub executions: Vec<i64>,
    pub operators: Vec<String>,
    pub hint: Option<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JvmOperatorSummary {
    pub operator: String,
    pub count: usize,
    pub time_ms: f64,
    pub executions: Vec<i64>,
    pub top_reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CometFallback {
    pub operator: String,
    pub reason: String,
    pub category: &'static str,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CometExecution {
    pub execution_id: i64,
    pub description: String,
    pub duration_ms: Option<i64>,
    pub native_ops: usize,
    pub jvm_ops: usize,
    pub transition_ops: usize,
    pub native_pct: f64,
    pub native_time_ms: f64,
    pub jvm_time_ms: f64,
    pub transition_time_ms: f64,
    pub fallbacks: Vec<CometFallback>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpKind {
    Native,
    Transition,
    Jvm,
    Ignore,
}

/// Fast check used by `/v2/apps/{id}/summary` to decide whether to surface the
/// Comet tab automatically.
pub fn is_comet_app(store: &AppStore) -> bool {
    if let Some(env) = &store.environment {
        for (k, v) in &env.spark_properties {
            if k.starts_with("spark.comet.") {
                return true;
            }
            if k == "spark.plugins" && v.contains("CometPlugin") {
                return true;
            }
        }
    }
    for g in store.sql_graphs.values() {
        for n in g.all_nodes() {
            if n.name.starts_with("Comet") {
                return true;
            }
        }
    }
    for e in store.sql_executions.values() {
        if e.physical_plan_description.as_deref().is_some_and(|d| d.contains("COMET:")) {
            return true;
        }
    }
    false
}

/// Full Comet native-execution and JVM-fallback analysis for an application.
pub fn analyze(store: &AppStore) -> CometReport {
    analyze_range(store, i64::MIN..=i64::MAX, true)
}

/// Multi-execution statements (e.g. CTAS) frequently have a short command
/// and a longer query. Always use the same execution for coverage and DAG.
pub fn profiled_execution(store: &AppStore, ids: &[i64]) -> Option<i64> {
    ids.iter().filter_map(|id| store.sql_executions.get(id).map(|x| {
        (*id, x.completion_time.unwrap_or(x.submission_time).saturating_sub(x.submission_time))
    })).max_by_key(|(_, duration)| *duration).map(|(id, _)| id)
        .filter(|id| store.sql_graphs.contains_key(id))
}

/// Compact, configuration-free result shared by indexed and replayed SQL.
pub fn statement_summary(store: &AppStore, eid: i64) -> serde_json::Value {
    let report = analyze_execution(store, eid);
    serde_json::json!({
        "executionId": eid,
        "detected": report.detected,
        "explainFallbackEnabled": report.explain_fallback_enabled,
        "summary": report.summary,
        "jvmOperators": report.jvm_operators,
        "reasons": report.reasons,
    })
}

/// Inspect only the profiled execution. Configuration values and free-form
/// descriptions stay out of the statement response.
pub fn analyze_execution(store: &AppStore, eid: i64) -> CometReport {
    analyze_range(store, eid..=eid, false)
}

fn analyze_range(store: &AppStore, range: std::ops::RangeInclusive<i64>, full: bool) -> CometReport {
    let mut configs = vec![];
    let mut configured = false;
    let mut plugin_enabled = false;
    let mut comet_enabled_prop: Option<bool> = None;
    let mut explain_fallback_enabled = false;

    if let Some(env) = &store.environment {
        for (k, v) in &env.spark_properties {
            if k == "spark.plugins" && v.contains("CometPlugin") {
                plugin_enabled = true;
                configured = true;
                if full {
                    configs.push(CometConfig { key: k.clone(), value: v.clone() });
                }
            } else if k.starts_with("spark.comet.") {
                if k == "spark.comet.enabled" {
                    comet_enabled_prop = Some(v.eq_ignore_ascii_case("true"));
                } else if k == "spark.comet.explainFallback.enabled" {
                    explain_fallback_enabled = v.eq_ignore_ascii_case("true");
                }
                configured = true;
                if full {
                    configs.push(CometConfig { key: k.clone(), value: v.clone() });
                }
            }
        }
    }
    configs.sort_by(|a, b| a.key.cmp(&b.key));
    if comet_enabled_prop == Some(false) {
        plugin_enabled = false;
    }

    let mut summary = CometSummary::default();
    let mut executions = vec![];

    // reason -> (category, count, exec_ids, operators)
    type ReasonStats = (&'static str, usize, BTreeSet<i64>, BTreeSet<String>);
    let mut reason_agg: BTreeMap<String, ReasonStats> = BTreeMap::new();
    // jvm operator -> (count, time_ms, exec_ids, reasons)
    let mut jvm_op_agg: BTreeMap<String, (usize, f64, BTreeSet<i64>, BTreeSet<String>)> = BTreeMap::new();

    for (&eid, exec) in store.sql_executions.range(range) {
        summary.total_executions += 1;
        let fallbacks = extract_fallbacks(exec, store.sql_graphs.get(&eid));
        let mut native_ops = 0usize;
        let mut jvm_ops = 0usize;
        let mut transition_ops = 0usize;
        let mut native_time_ms = 0.0f64;
        let mut jvm_time_ms = 0.0f64;
        let mut transition_time_ms = 0.0f64;

        let empty_totals = HashMap::new();
        let totals = exec.metric_totals.as_ref().unwrap_or(&empty_totals);

        if let Some(g) = store.sql_graphs.get(&eid) {
            for n in g.all_nodes() {
                if n.cluster.is_some() {
                    continue;
                }
                let t_ms = node_time_ms(n, totals);
                match classify_node(n) {
                    OpKind::Native => {
                        native_ops += 1;
                        native_time_ms += t_ms;
                    }
                    OpKind::Transition => {
                        transition_ops += 1;
                        transition_time_ms += t_ms;
                    }
                    OpKind::Jvm => {
                        jvm_ops += 1;
                        jvm_time_ms += t_ms;
                        let entry = jvm_op_agg.entry(n.name.clone()).or_default();
                        entry.0 += 1;
                        entry.1 += t_ms;
                        entry.2.insert(eid);
                    }
                    OpKind::Ignore => {}
                }
            }
        }

        for fb in &fallbacks {
            let entry = reason_agg
                .entry(fb.reason.clone())
                .or_insert_with(|| (fb.category, 0, BTreeSet::new(), BTreeSet::new()));
            entry.1 += 1;
            entry.2.insert(eid);
            if !fb.operator.is_empty() {
                entry.3.insert(fb.operator.clone());
                let op_entry = jvm_op_agg.entry(fb.operator.clone()).or_default();
                op_entry.3.insert(fb.reason.clone());
            }
        }

        let total = native_ops + jvm_ops;
        let native_pct = if total > 0 { (native_ops as f64 / total as f64) * 100.0 } else { 0.0 };
        if native_ops > 0 || transition_ops > 0 || !fallbacks.is_empty() {
            summary.executions_with_comet += 1;
        }
        if !fallbacks.is_empty() || (native_ops > 0 && (jvm_ops > 0 || transition_ops > 0)) {
            summary.executions_with_fallbacks += 1;
        }
        summary.native_ops += native_ops;
        summary.jvm_ops += jvm_ops;
        summary.transition_ops += transition_ops;
        summary.native_time_ms += native_time_ms;
        summary.jvm_time_ms += jvm_time_ms;
        summary.transition_time_ms += transition_time_ms;
        summary.total_fallback_reasons += fallbacks.len();

        let duration_ms = exec.completion_time.map(|c| (c - exec.submission_time).max(0));
        executions.push(CometExecution {
            execution_id: eid,
            description: if full { exec.description.clone().unwrap_or_default() } else { String::new() },
            duration_ms,
            native_ops,
            jvm_ops,
            transition_ops,
            native_pct,
            native_time_ms,
            jvm_time_ms,
            transition_time_ms,
            fallbacks,
        });
    }

    summary.total_ops = summary.native_ops + summary.jvm_ops;
    summary.native_op_pct = if summary.total_ops > 0 {
        (summary.native_ops as f64 / summary.total_ops as f64) * 100.0
    } else {
        0.0
    };
    let timed_total = summary.native_time_ms + summary.jvm_time_ms + summary.transition_time_ms;
    summary.native_time_pct = (timed_total > 0.0).then_some((summary.native_time_ms / timed_total) * 100.0);

    let mut reasons: Vec<FallbackReasonGroup> = reason_agg
        .into_iter()
        .map(|(reason, (category, occurrences, execs, ops))| {
            let hint = hint_for_reason(&reason, category);
            FallbackReasonGroup {
                reason,
                category,
                occurrences,
                executions: execs.into_iter().collect(),
                operators: ops.into_iter().collect(),
                hint,
            }
        })
        .collect();
    reasons.sort_by(|a, b| b.occurrences.cmp(&a.occurrences).then_with(|| a.reason.cmp(&b.reason)));

    let mut jvm_operators: Vec<JvmOperatorSummary> = jvm_op_agg
        .into_iter()
        .map(|(operator, (count, time_ms, execs, rs))| JvmOperatorSummary {
            operator,
            count,
            time_ms,
            executions: execs.into_iter().collect(),
            top_reasons: rs.into_iter().take(3).collect(),
        })
        .collect();
    jvm_operators.sort_by(|a, b| {
        b.time_ms
            .partial_cmp(&a.time_ms)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.count.cmp(&a.count))
    });

    // Sort executions: most fallback reasons / transitions first, then longest duration
    executions.sort_by(|a, b| {
        b.fallbacks
            .len()
            .cmp(&a.fallbacks.len())
            .then_with(|| b.transition_ops.cmp(&a.transition_ops))
            .then_with(|| b.duration_ms.unwrap_or(0).cmp(&a.duration_ms.unwrap_or(0)))
            .then_with(|| b.execution_id.cmp(&a.execution_id))
    });

    let detected = plugin_enabled
        || configured
        || summary.native_ops > 0
        || summary.total_fallback_reasons > 0;

    CometReport {
        detected,
        plugin_enabled,
        explain_fallback_enabled,
        configs,
        summary,
        reasons,
        jvm_operators,
        executions,
    }
}

fn classify_node(n: &PlanNode) -> OpKind {
    let name = n.name.as_str();
    let lower = name.to_ascii_lowercase();
    if matches!(
        name,
        "CometColumnarToRow"
            | "CometSparkToColumnar"
            | "ColumnarToRow"
            | "RowToColumnar"
            | "CometCollectLimit"
            | "CometTakeOrderedAndProject"
    ) || lower.contains("columnartorow")
        || lower.contains("rowtocolumnar")
        || lower.contains("sparktocolumnar")
    {
        return OpKind::Transition;
    }
    if name.starts_with("Comet") {
        return OpKind::Native;
    }
    // Pure Spark structural wrappers that aren't real JVM execution fallbacks
    if matches!(
        name,
        "AdaptiveSparkPlan"
            | "InputAdapter"
            | "AQEShuffleRead"
            | "CustomShuffleReader"
            | "ReusedExchange"
            | "SubqueryBroadcast"
            | "ReusedSubquery"
            | "BroadcastQueryStage"
            | "ShuffleQueryStage"
            | "TableCacheQueryStage"
            | "ResultQueryStage"
    ) || name.starts_with("WholeStageCodegen")
    {
        return OpKind::Ignore;
    }
    OpKind::Jvm
}

fn node_time_ms(n: &PlanNode, totals: &HashMap<i64, i64>) -> f64 {
    let mut time_ms = 0.0;
    for m in &n.metrics {
        let t = totals.get(&m.accumulator_id).copied().unwrap_or(0).max(0);
        match m.metric_type.as_str() {
            "timing" => time_ms += t as f64,
            "nsTiming" => time_ms += t as f64 / 1e6,
            _ => {}
        }
    }
    time_ms
}

/// Extract explicit `COMET:` fallback lines from `physical_plan_description`
/// and `SparkPlanGraph` node descriptions. Handles all Comet explain formats:
/// - Inline lines: `+- COMET: SortMergeJoin is not enabled...`
/// - Inline parentheticals: `HashAggregate(...) (COMET: Unsupported expression ...)`
/// - Footer sections: a `COMET:` header followed by `- <reason>` bullet lines
fn extract_fallbacks(exec: &SqlExecutionUiData, graph: Option<&ember_core::status::sql::SparkPlanGraph>) -> Vec<CometFallback> {
    let mut out = vec![];
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();

    let mut push = |op: String, reason_raw: &str| {
        let cleaned = reason_raw.trim().trim_start_matches(['-', '*', ' ']).trim_end_matches(')').trim();
        if cleaned.is_empty() {
            return;
        }
        let reason = normalize_reason(cleaned);
        let op = if op.is_empty() {
            infer_op_from_reason(&reason).unwrap_or_default()
        } else {
            op
        };
        let category = categorize_reason(&reason);
        if seen.insert((op.clone(), reason.clone())) {
            out.push(CometFallback { operator: op, reason, category });
        }
    };

    if let Some(plan) = exec.physical_plan_description.as_deref()
        && plan.contains("COMET:")
    {
        let mut current_op = String::new();
        let mut in_comet_section = false;

        for raw_line in plan.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                in_comet_section = false;
                continue;
            }
            if line.starts_with("==") {
                in_comet_section = false;
                continue;
            }
            if let Some(pos) = line.find("COMET:") {
                let after = line[pos + "COMET:".len()..].trim();
                let prefix = line[..pos].trim();
                if after.is_empty() {
                    // Header line like `COMET:` followed by bullet items
                    in_comet_section = true;
                    if let Some(op) = extract_op_name(prefix) {
                        current_op = op;
                    } else {
                        current_op.clear();
                    }
                    continue;
                }
                let op = extract_op_name(prefix)
                    .or_else(|| infer_op_from_reason(after))
                    .unwrap_or_else(|| current_op.clone());
                push(op, after);
            } else if in_comet_section && (line.starts_with('-') || line.starts_with('*') || raw_line.starts_with(' ')) {
                let body = line.trim_start_matches(['-', '*', ' ']).trim();
                let op = infer_op_from_reason(body).unwrap_or_else(|| current_op.clone());
                push(op, body);
            } else {
                in_comet_section = false;
                if let Some(op) = extract_op_name(line) {
                    current_op = op;
                }
            }
        }
    }

    if let Some(g) = graph {
        for n in g.all_nodes() {
            if n.desc.contains("COMET:") {
                for raw_line in n.desc.lines() {
                    if let Some(pos) = raw_line.find("COMET:") {
                        let after = raw_line[pos + "COMET:".len()..].trim();
                        if !after.is_empty() {
                            push(n.name.clone(), after);
                        }
                    }
                }
            }
        }
    }

    out
}

/// If a fallback reason begins with a PascalCase Spark operator name (e.g.
/// `SortMergeJoin is not enabled...` or `HashAggregate: ...`), extract it.
fn infer_op_from_reason(reason: &str) -> Option<String> {
    let token: String = reason
        .trim_start_matches(['-', '*', ' '])
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    if token.len() >= 4
        && token.chars().next().is_some_and(|c| c.is_ascii_uppercase())
        && token.chars().skip(1).any(|c| c.is_ascii_lowercase())
        && !matches!(
            token.as_str(),
            "Unsupported" | "Native" | "Comet" | "Spark" | "Cannot" | "Fallback" | "Disabled" | "Incompatible" | "Expression" | "Operator"
        )
    {
        Some(token)
    } else {
        None
    }
}

/// Extract a Spark physical operator name from a tree-formatted plan line,
/// e.g. `+- *(2) HashAggregate(keys=...)` -> `HashAggregate`.
fn extract_op_name(line: &str) -> Option<String> {
    let mut s = line.trim_start_matches(['|', '+', ':', '-', ' ']);
    // Skip `*(N) ` WholeStageCodegen prefix or `(12) ` node id prefix
    if let Some(rest) = s.strip_prefix("*(") {
        if let Some(end) = rest.find(')') {
            s = rest[end + 1..].trim_start();
        }
    } else if let Some(rest) = s.strip_prefix('(')
        && let Some(end) = rest.find(')')
        && rest[..end].chars().all(|c| c.is_ascii_digit())
    {
        s = rest[end + 1..].trim_start();
    }
    if s.is_empty() || s.starts_with("==") || s.starts_with('-') {
        return None;
    }
    let token: String = s.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
    if token.len() >= 3 && token.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
        Some(token)
    } else {
        None
    }
}

/// Strip volatile Spark expression attribute IDs (`#1234`, `#1234L`) so identical
/// fallback reasons across executions group cleanly.
fn normalize_reason(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '#' && chars.peek().is_some_and(|n| n.is_ascii_digit()) {
            while chars.peek().is_some_and(|n| n.is_ascii_digit()) {
                chars.next();
            }
            if chars.peek() == Some(&'L') {
                chars.next();
            }
        } else {
            out.push(c);
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn categorize_reason(reason: &str) -> &'static str {
    let l = reason.to_ascii_lowercase();
    if l.contains("not enabled") || l.contains("is disabled") || l.contains("spark.comet.") {
        "Disabled by Config"
    } else if l.contains("cast") || l.contains("ansi") || l.contains("incompatible") {
        "Incompatible Cast / ANSI"
    } else if l.contains("shuffle") || l.contains("exchange") {
        "Shuffle Fallback"
    } else if l.contains("scan") || l.contains("parquet") || l.contains("iceberg") || l.contains("orc") || l.contains("csv") {
        "Scan / Format"
    } else if l.contains("data type") || l.contains("datatype") || l.contains("schema") || l.contains("decimal") || l.contains("timestamp") || l.contains("map") || l.contains("struct") || l.contains("array") {
        "Unsupported Data Type"
    } else if l.contains("expression") || l.contains("udf") || l.contains("function") {
        "Unsupported Expression"
    } else if l.contains("operator") || l.contains("exec") || l.contains("join") || l.contains("aggregate") || l.contains("window") {
        "Unsupported Operator"
    } else {
        "Other"
    }
}

fn hint_for_reason(reason: &str, category: &'static str) -> Option<&'static str> {
    let l = reason.to_ascii_lowercase();
    if l.contains("shuffle") && l.contains("not enabled") {
        return Some("Enable native shuffle with spark.comet.exec.shuffle.enabled=true and spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager.");
    }
    if l.contains("cast") && (l.contains("incompatible") || l.contains("allowincompatible")) {
        return Some("Reproduce the cast with boundary values and compare Spark and Comet results before changing compatibility settings.");
    }
    if l.contains("ansi") {
        return Some("Check ANSI support for this expression in your Comet version and test overflow and null handling.");
    }
    if category == "Disabled by Config" {
        return Some("Check the effective operator setting in the engine’s Comet configuration.");
    }
    if category == "Unsupported Expression" {
        return Some("Isolate the expression in a small projection and test an equivalent built-in function.");
    }
    if category == "Unsupported Data Type" {
        return Some("Check the input schema and projected types. Remove unused nested columns before the first fallback.");
    }
    if category == "Unsupported Operator" {
        return Some("Check the physical operator and its children. Reproduce with a minimal plan to isolate the missing native implementation.");
    }
    if category == "Scan / Format" {
        return Some("Check spark.comet.scan.impl (native_comet, native_datafusion, or native_iceberg_compat) for your table format.");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_comet_fallback_reasons_and_strips_expr_ids() {
        let exec = SqlExecutionUiData {
            execution_id: 1,
            root_execution_id: 1,
            description: Some("SELECT ...".into()),
            details: None,
            physical_plan_description: Some(
                "== Physical Plan ==\n\
                 *(2) HashAggregate(keys=[id#42], functions=[sum(amt#43)])\n\
                 +- COMET: Unsupported expression cast(amt#43 as decimal(38,10)) is incompatible\n\
                 +- Exchange hashpartitioning(id#42, 200)\n\
                 +- COMET: Native shuffle is not enabled\n"
                    .into(),
            ),
            modified_configs: vec![],
            metrics: vec![],
            submission_time: 1000,
            completion_time: Some(2500),
            error_message: None,
            jobs: ember_core::status::model::SMap::new(),
            stages: vec![],
            metric_values: None,
            metric_totals: None,
        };
        let fbs = extract_fallbacks(&exec, None);
        assert_eq!(fbs.len(), 2);
        assert_eq!(fbs[0].operator, "HashAggregate");
        assert_eq!(fbs[0].reason, "Unsupported expression cast(amt as decimal(38,10)) is incompatible");
        assert_eq!(fbs[0].category, "Incompatible Cast / ANSI");
        assert_eq!(fbs[1].operator, "Exchange");
        assert_eq!(fbs[1].category, "Disabled by Config");
    }

    #[test]
    fn parses_footer_comet_section_and_utf8() {
        let exec = SqlExecutionUiData {
            execution_id: 2,
            root_execution_id: 2,
            description: None,
            details: None,
            physical_plan_description: Some(
                "== Physical Plan ==\n\
                 *(1) Project [café#9]\n\
                 \n\
                 COMET:\n\
                 - SortMergeJoin is not enabled because spark.comet.exec.sortMergeJoin.enabled=false\n\
                 - Unsupported expression café#9\n"
                    .into(),
            ),
            modified_configs: vec![],
            metrics: vec![],
            submission_time: 1000,
            completion_time: Some(2000),
            error_message: None,
            jobs: ember_core::status::model::SMap::new(),
            stages: vec![],
            metric_values: None,
            metric_totals: None,
        };
        let fbs = extract_fallbacks(&exec, None);
        assert_eq!(fbs.len(), 2);
        assert_eq!(fbs[0].operator, "SortMergeJoin");
        assert_eq!(fbs[0].category, "Disabled by Config");
        assert_eq!(fbs[1].reason, "Unsupported expression café");
    }
}
