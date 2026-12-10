//! Tables a plan reads and writes, from Spark's operator names and their
//! `simpleString` (shared by the statement tracker and diagnostics).

use std::sync::LazyLock;

use regex::Regex;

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

pub fn is_scan(name: &str) -> bool {
    name.starts_with("Scan ")
        || name.starts_with("BatchScan")
        || name.starts_with("FileScan")
        || name.starts_with("HiveTableScan")
        || name.starts_with("InMemoryTableScan")
        || name.starts_with("Scan")
}


/// Table read by a scan node, from its simpleString.
pub fn scan_table(name: &str, desc: &str) -> Option<String> {
    let d = desc;
    if name.starts_with("InMemoryTableScan") || name.starts_with("LocalTableScan") {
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
pub fn write_table(name: &str, desc: &str) -> Option<String> {
    let name = name.trim_start_matches("Execute ");
    let is_v2 = WRITE_NODES.iter().any(|w| name.starts_with(w));
    let is_v1 = name.starts_with("InsertIntoHadoopFsRelationCommand")
        || name.starts_with("InsertIntoHiveTable")
        || name.starts_with("CreateDataSourceTableAsSelectCommand")
        || name.starts_with("CreateHiveTableAsSelectCommand")
        || name.starts_with("SaveIntoDataSourceCommand");
    if !is_v2 && !is_v1 {
        return None;
    }
    let d = desc;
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

