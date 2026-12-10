//! Lakehouse SQL plan parser: which tables a query read and wrote, and the
//! numeric metrics of every plan node.
//!
//! Works on the final plan graph Spark recorded (the latest
//! `SparkListenerSQLAdaptiveExecutionUpdate`, else the execution start).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::LazyLock;

use ember_core::status::sql::{PlanNode, SparkPlanGraph, SqlExecutionUiData};
use ember_core::status::store::AppStore;
use regex::Regex;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, Default)]
pub struct NodeInfo {
    pub execution_id: i64,
    pub node_id: i64,
    pub parent_node_id: Option<i64>,
    pub node_name: String,
    pub simple_string: String,
    /// metric name -> numeric total (see `SqlExecutionUiData::metric_totals`)
    pub metrics: BTreeMap<String, i64>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ExecutionTables {
    pub read: BTreeSet<String>,
    pub written: BTreeSet<String>,
}

pub struct PlanView<'a> {
    pub exec: &'a SqlExecutionUiData,
    pub graph: &'a SparkPlanGraph,
    nodes: HashMap<i64, &'a PlanNode>,
    /// child -> parent (Spark's edges point from child to parent)
    parent: HashMap<i64, i64>,
    children: HashMap<i64, Vec<i64>>,
}

impl<'a> PlanView<'a> {
    pub fn new(exec: &'a SqlExecutionUiData, graph: &'a SparkPlanGraph) -> Self {
        let mut nodes = HashMap::new();
        for n in graph.all_nodes() {
            nodes.insert(n.id, n);
        }
        let mut parent = HashMap::new();
        let mut children: HashMap<i64, Vec<i64>> = HashMap::new();
        for (from, to) in &graph.edges {
            parent.insert(*from, *to);
            children.entry(*to).or_default().push(*from);
        }
        PlanView { exec, graph, nodes, parent, children }
    }

    pub fn nodes(&self) -> impl Iterator<Item = &&'a PlanNode> {
        self.nodes.values()
    }

    pub fn node(&self, id: i64) -> Option<&'a PlanNode> {
        self.nodes.get(&id).copied()
    }

    pub fn children(&self, id: i64) -> &[i64] {
        self.children.get(&id).map(|v| v.as_slice()).unwrap_or(&[])
    }

    pub fn metric(&self, node: &PlanNode, name: &str) -> Option<i64> {
        let totals = self.exec.metric_totals.as_ref()?;
        node.metrics.iter().find(|m| m.name == name).and_then(|m| totals.get(&m.accumulator_id).copied())
    }

    pub fn metrics(&self, node: &PlanNode) -> BTreeMap<String, i64> {
        let mut out = BTreeMap::new();
        if let Some(t) = &self.exec.metric_totals {
            for m in &node.metrics {
                if let Some(v) = t.get(&m.accumulator_id) {
                    out.insert(m.name.clone(), *v);
                }
            }
        }
        out
    }

    /// Nearest descendant (breadth-first) whose name satisfies `pred`.
    pub fn find_below(&self, id: i64, pred: impl Fn(&PlanNode) -> bool) -> Option<&'a PlanNode> {
        let mut q: std::collections::VecDeque<i64> = self.children(id).iter().copied().collect();
        let mut seen = BTreeSet::new();
        while let Some(c) = q.pop_front() {
            if !seen.insert(c) {
                continue;
            }
            if let Some(n) = self.node(c) {
                if pred(n) {
                    return Some(n);
                }
            }
            q.extend(self.children(c).iter().copied());
        }
        None
    }

    pub fn node_infos(&self) -> Vec<NodeInfo> {
        let mut v: Vec<NodeInfo> = self
            .nodes
            .values()
            .map(|n| NodeInfo {
                execution_id: self.exec.execution_id,
                node_id: n.id,
                parent_node_id: self.parent.get(&n.id).copied(),
                node_name: n.name.clone(),
                simple_string: n.desc.clone(),
                metrics: self.metrics(n),
            })
            .collect();
        v.sort_by_key(|n| n.node_id);
        v
    }
}

pub fn views(store: &AppStore) -> Vec<PlanView<'_>> {
    store
        .sql_executions
        .values()
        .filter_map(|e| store.sql_graphs.get(&e.execution_id).map(|g| PlanView::new(e, g)))
        .collect()
}

pub fn is_scan(name: &str) -> bool {
    name.starts_with("Scan ")
        || name.starts_with("BatchScan")
        || name.starts_with("FileScan")
        || name.starts_with("HiveTableScan")
        || name.starts_with("InMemoryTableScan")
        || name.starts_with("Scan")
}

const WRITE_NODES: [&str; 12] = [
    "AppendData",
    "OverwriteByExpression",
    "OverwritePartitionsDynamic",
    "ReplaceData",
    "WriteDelta",
    "MergeIntoTable",
    "DeleteFromTable",
    "UpdateTable",
    "AtomicCreateTableAsSelect",
    "AtomicReplaceTableAsSelect",
    "CreateTableAsSelect",
    "ReplaceTableAsSelect",
];

static IDENT: LazyLock<Regex> = LazyLock::new(|| {
    // catalog.db.table, possibly back-quoted: `spark_catalog`.`default`.`t`
    Regex::new(r"(`[^`]+`(?:\.`[^`]+`){1,3}|[A-Za-z_][\w$]*(?:\.[A-Za-z_][\w$]*){1,3})").unwrap()
});
static TABLE_EQ: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"table=([^,)\s]+)").unwrap());
static LOCATION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"Location: \w+\((?:\d+ paths?)\)\[([^\],]+)").unwrap());
static PATH_ARG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"Command ([a-z][\w+.-]*:/[^,\s]*)").unwrap());

fn clean(id: &str) -> String {
    let s = id.replace('`', "");
    // Iceberg / Delta metadata suffixes such as db.t.snapshots or path tables
    s.trim_end_matches(".files").trim_end_matches(".snapshots").to_string()
}

/// Table read by a scan node, from its simpleString.
pub fn scan_table(n: &PlanNode) -> Option<String> {
    let d = &n.desc;
    if n.name.starts_with("InMemoryTableScan") || n.name.starts_with("LocalTableScan") {
        return None;
    }
    // "BatchScan local.db.t[id#1L, ...]" / "FileScan parquet spark_catalog.default.t[a#1]"
    // / "Scan hive spark_catalog.db.t"
    let head = d.split('[').next().unwrap_or(d);
    let after_kw = head
        .strip_prefix("BatchScan ")
        .or_else(|| head.strip_prefix("FileScan ").map(|r| r.split_once(' ').map(|x| x.1).unwrap_or("")))
        .or_else(|| head.strip_prefix("Scan ").map(|r| r.split_once(' ').map(|x| x.1).unwrap_or("")))
        .or_else(|| head.strip_prefix("HiveTableScan "))
        .unwrap_or("");
    if let Some(m) = IDENT.find(after_kw.trim()) {
        if m.start() == 0 {
            return Some(clean(m.as_str()));
        }
    }
    if let Some(c) = LOCATION.captures(d) {
        return Some(format!("path:{}", c[1].trim()));
    }
    None
}

/// Table written by a write node, from its name and simpleString.
pub fn write_table(n: &PlanNode) -> Option<String> {
    let name = n.name.trim_start_matches("Execute ");
    let is_v2 = WRITE_NODES.iter().any(|w| name.starts_with(w));
    let is_v1 = name.starts_with("InsertIntoHadoopFsRelationCommand")
        || name.starts_with("InsertIntoHiveTable")
        || name.starts_with("CreateDataSourceTableAsSelectCommand")
        || name.starts_with("CreateHiveTableAsSelectCommand")
        || name.starts_with("SaveIntoDataSourceCommand");
    if !is_v2 && !is_v1 {
        return None;
    }
    let d = &n.desc;
    if let Some(c) = TABLE_EQ.captures(d) {
        return Some(clean(&c[1]));
    }
    // v1 commands carry the table as `catalog`.`db`.`t`
    if let Some(m) = Regex::new(r"`[^`]+`\.`[^`]+`(?:\.`[^`]+`)?").unwrap().find(d) {
        return Some(clean(m.as_str()));
    }
    if is_v2 {
        // "AppendData ..., local.db.t" style: take the last identifier
        if let Some(m) = IDENT.find_iter(d).last() {
            if !m.as_str().contains("org.apache") {
                return Some(clean(m.as_str()));
            }
        }
    }
    PATH_ARG.captures(d).map(|c| format!("path:{}", &c[1]))
}

pub fn execution_tables(v: &PlanView) -> ExecutionTables {
    let mut t = ExecutionTables::default();
    for n in v.nodes() {
        if is_scan(&n.name) {
            if let Some(x) = scan_table(n) {
                t.read.insert(x);
            }
        }
        if let Some(x) = write_table(n) {
            t.written.insert(x);
        }
    }
    t
}

/// Join operators in plan order, e.g. ["BroadcastHashJoin", "SortMergeJoin"].
pub fn join_strategies(v: &PlanView) -> Vec<String> {
    let mut ids: Vec<i64> = v.nodes().filter(|n| n.name.ends_with("Join") || n.name.contains("Join ")).map(|n| n.id).collect();
    ids.sort();
    ids.iter().filter_map(|i| v.node(*i)).map(|n| n.name.split_whitespace().next().unwrap_or(&n.name).to_string()).collect()
}

/// Operator names in node-id order (the structural "shape" of the plan).
pub fn operator_sequence(v: &PlanView) -> Vec<String> {
    let mut ids: Vec<i64> = v.nodes().filter(|n| n.cluster.is_none()).map(|n| n.id).collect();
    ids.sort();
    ids.iter().filter_map(|i| v.node(*i)).map(|n| n.name.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, desc: &str) -> PlanNode {
        PlanNode { id: 0, name: name.into(), desc: desc.into(), metrics: vec![], cluster: None }
    }

    #[test]
    fn scans() {
        assert_eq!(
            scan_table(&node("BatchScan local.db.events", "BatchScan local.db.events[id#1L, ts#2] local.db.events (branch=null) [filters=]")),
            Some("local.db.events".into())
        );
        assert_eq!(
            scan_table(&node("Scan parquet spark_catalog.default.sales", "FileScan parquet spark_catalog.default.sales[a#1,b#2] Batched: true, Location: InMemoryFileIndex(1 paths)[file:/w/sales]")),
            Some("spark_catalog.default.sales".into())
        );
        assert_eq!(
            scan_table(&node("Scan parquet ", "FileScan parquet [a#1] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/x], PartitionFilters: []")),
            Some("path:file:/tmp/x".into())
        );
    }

    #[test]
    fn writes() {
        assert_eq!(
            write_table(&node("AppendData", "AppendData org.apache.spark.sql.execution.datasources.v2.DataSourceV2Strategy$$Lambda/0x1@2, IcebergWrite(table=local.db.t, format=PARQUET)")),
            Some("local.db.t".into())
        );
        assert_eq!(
            write_table(&node(
                "Execute InsertIntoHadoopFsRelationCommand",
                "Execute InsertIntoHadoopFsRelationCommand file:/w/t, false, Parquet, [path=file:/w/t], Append, `spark_catalog`.`default`.`t`, org.apache..."
            )),
            Some("spark_catalog.default.t".into())
        );
        assert_eq!(
            write_table(&node("Execute InsertIntoHadoopFsRelationCommand", "Execute InsertIntoHadoopFsRelationCommand file:/tmp/out, false, Parquet, [path=file:/tmp/out], Overwrite, [a, b]")),
            Some("path:file:/tmp/out".into())
        );
    }
}
