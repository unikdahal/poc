//! The metadata catalog (SQLite). One row per application attempt with run
//! totals, cost and worst finding; the findings themselves; the tables each
//! run read and wrote; and cost profiles.
//!
//! The DDL uses only BIGINT / TEXT / DOUBLE PRECISION / BOOLEAN-as-INTEGER so
//! it can be applied to PostgreSQL unchanged when the HA mode is added.

use std::path::Path;

use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

const DDL: &str = r#"
CREATE TABLE IF NOT EXISTS apps_catalog (
  app_id            TEXT NOT NULL,
  attempt_id        TEXT NOT NULL DEFAULT '',
  app_name          TEXT NOT NULL,
  fingerprint       TEXT NOT NULL,
  spark_version     TEXT,
  spark_user        TEXT NOT NULL,
  status            TEXT NOT NULL,
  start_time_ms     BIGINT NOT NULL,
  end_time_ms       BIGINT,
  duration_ms       BIGINT,
  last_updated_ms   BIGINT NOT NULL,
  log_path          TEXT NOT NULL,
  log_fingerprint   TEXT NOT NULL,
  view_acls         TEXT,
  total_tasks       BIGINT DEFAULT 0,
  failed_tasks      BIGINT DEFAULT 0,
  total_input_bytes BIGINT DEFAULT 0,
  total_shuffle_bytes BIGINT DEFAULT 0,
  total_spill_bytes BIGINT DEFAULT 0,
  estimated_cost_usd DOUBLE PRECISION DEFAULT 0.0,
  core_hours        DOUBLE PRECISION DEFAULT 0.0,
  idle_fraction     DOUBLE PRECISION DEFAULT 0.0,
  severity_max      TEXT DEFAULT 'NONE',
  findings_count    BIGINT DEFAULT 0,
  tags_json         TEXT DEFAULT '{}',
  indexed_at_ms     BIGINT NOT NULL,
  PRIMARY KEY (app_id, attempt_id)
);
CREATE INDEX IF NOT EXISTS idx_apps_start_time ON apps_catalog (start_time_ms DESC);
CREATE INDEX IF NOT EXISTS idx_apps_fingerprint ON apps_catalog (fingerprint, start_time_ms DESC);

CREATE TABLE IF NOT EXISTS ingest_checkpoints (
  app_id            TEXT NOT NULL,
  attempt_id        TEXT NOT NULL DEFAULT '',
  file_path         TEXT NOT NULL,
  status            TEXT NOT NULL,
  byte_offset       BIGINT NOT NULL DEFAULT 0,
  file_size         BIGINT NOT NULL DEFAULT 0,
  last_etag         TEXT,
  delta_seq         BIGINT NOT NULL DEFAULT 0,
  lease_owner       TEXT,
  lease_expires_at  BIGINT,
  error_message     TEXT,
  updated_at_ms     BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (app_id, attempt_id, file_path)
);

CREATE TABLE IF NOT EXISTS diagnostics_findings (
  id                TEXT NOT NULL,
  app_id            TEXT NOT NULL,
  attempt_id        TEXT NOT NULL DEFAULT '',
  category          TEXT NOT NULL,
  severity          TEXT NOT NULL,
  stage_id          BIGINT,
  sql_execution_id  BIGINT,
  title             TEXT NOT NULL,
  evidence_json     TEXT NOT NULL,
  recommendation    TEXT NOT NULL,
  estimated_savings_pct DOUBLE PRECISION,
  PRIMARY KEY (app_id, attempt_id, id)
);
CREATE INDEX IF NOT EXISTS idx_diag_app ON diagnostics_findings (app_id, attempt_id);

CREATE TABLE IF NOT EXISTS app_tables (
  app_id            TEXT NOT NULL,
  attempt_id        TEXT NOT NULL DEFAULT '',
  table_name        TEXT NOT NULL,
  mode              TEXT NOT NULL,
  sql_execution_id  BIGINT NOT NULL,
  PRIMARY KEY (app_id, attempt_id, table_name, mode, sql_execution_id)
);
CREATE INDEX IF NOT EXISTS idx_app_tables_name ON app_tables (table_name);

CREATE TABLE IF NOT EXISTS cost_profiles (
  profile_name      TEXT PRIMARY KEY,
  vcpu_hour_usd     DOUBLE PRECISION NOT NULL,
  memory_gb_hour_usd DOUBLE PRECISION NOT NULL,
  spot_discount     DOUBLE PRECISION NOT NULL DEFAULT 0.0,
  match_tag_key     TEXT,
  match_tag_value   TEXT
);
"#;

/// The columns `app_from_row` reads, in its order, of `apps_catalog a`.
const APP_COLUMNS: &str = "a.app_id, a.attempt_id, a.app_name, a.fingerprint, a.spark_version, a.spark_user, a.status, a.start_time_ms, a.end_time_ms, a.duration_ms, a.last_updated_ms, a.log_path, a.log_fingerprint, a.view_acls, a.total_tasks, a.failed_tasks, a.total_input_bytes, a.total_shuffle_bytes, a.total_spill_bytes, a.estimated_cost_usd, a.core_hours, a.idle_fraction, a.severity_max, a.findings_count, a.tags_json, a.indexed_at_ms";

#[derive(Debug, Clone, Serialize, Default)]
pub struct AppRow {
    pub app_id: String,
    pub attempt_id: String,
    pub app_name: String,
    pub fingerprint: String,
    pub spark_version: String,
    pub spark_user: String,
    pub status: String,
    pub start_time_ms: i64,
    pub end_time_ms: Option<i64>,
    pub duration_ms: Option<i64>,
    pub last_updated_ms: i64,
    pub log_path: String,
    pub log_fingerprint: String,
    /// JSON `ember_core::acl::AppAcls`: who the attempt's own settings let in
    pub view_acls: Option<String>,
    pub total_tasks: i64,
    pub failed_tasks: i64,
    pub total_input_bytes: i64,
    pub total_shuffle_bytes: i64,
    pub total_spill_bytes: i64,
    pub estimated_cost_usd: f64,
    pub core_hours: f64,
    pub idle_fraction: f64,
    pub severity_max: String,
    pub findings_count: i64,
    pub tags_json: String,
    pub indexed_at_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FindingRow {
    pub id: String,
    pub app_id: String,
    pub attempt_id: String,
    pub category: String,
    pub severity: String,
    pub stage_id: Option<i64>,
    pub sql_execution_id: Option<i64>,
    pub title: String,
    pub evidence: serde_json::Value,
    pub recommendation: String,
    pub estimated_savings_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CostProfileRow {
    pub profile_name: String,
    pub vcpu_hour_usd: f64,
    pub memory_gb_hour_usd: f64,
    pub spot_discount: f64,
    pub match_tag_key: Option<String>,
    pub match_tag_value: Option<String>,
}

pub struct Catalog {
    /// the writer (the indexer, settings)
    conn: Mutex<Connection>,
    /// a read-only connection for the UI: in WAL mode its reads don't wait
    /// for the writer's transactions (none for an in-memory catalog)
    reader: Option<Mutex<Connection>>,
}

/// Normalised application name for grouping runs of the same pipeline:
/// lower-case, with dates, numbers, hex ids and UUIDs collapsed to `#`.
pub fn pipeline_fingerprint(name: &str) -> String {
    // Names are split into words at - _ : . / and spaces. A word that looks
    // like a run id, date, time or hash becomes '#', and neighbouring '#'
    // words merge, so "daily_etl 2026-12-01" and "daily_etl 2026-12-02T10:00"
    // match. Words like "v2", "s3" or "tier1" are part of the name.
    let lower = uuid_free(&name.to_ascii_lowercase());
    let is_sep = |c: char| matches!(c, '-' | '_' | ':' | '.' | '/' | ' ');
    let mut out = String::new();
    let mut pending_sep = String::new();
    let mut last_hash = false;
    let mut word = String::new();
    let flush = |word: &mut String, out: &mut String, pending_sep: &mut String, last_hash: &mut bool| {
        if word.is_empty() {
            return;
        }
        let hash = is_id_like(word);
        if hash && *last_hash {
            // "#-#" -> "#"
        } else {
            out.push_str(pending_sep);
            out.push_str(if hash { "#" } else { word });
        }
        pending_sep.clear();
        *last_hash = hash;
        word.clear();
    };
    for c in lower.chars() {
        if is_sep(c) {
            flush(&mut word, &mut out, &mut pending_sep, &mut last_hash);
            pending_sep.push(c);
        } else {
            word.push(c);
        }
    }
    flush(&mut word, &mut out, &mut pending_sep, &mut last_hash);
    out.push_str(&pending_sep);
    out.trim().to_string()
}

/// A word that identifies a run rather than a pipeline: digits; a hex hash
/// of six or more characters; an ISO time piece such as "02t10" or "00z".
fn is_id_like(w: &str) -> bool {
    let digits = w.chars().filter(|c| c.is_ascii_digit()).count();
    if digits == 0 {
        return false;
    }
    if digits == w.len() || (w.len() >= 6 && w.chars().all(|c| c.is_ascii_hexdigit())) {
        return true;
    }
    // 02t10, 10z, 0000z
    let t = w.trim_end_matches('z');
    match t.split_once('t') {
        Some((a, b)) => !a.is_empty() && a.chars().all(|c| c.is_ascii_digit()) && b.chars().all(|c| c.is_ascii_digit()),
        None => t.len() < w.len() && t.chars().all(|c| c.is_ascii_digit()),
    }
}

/// Replaces UUIDs (8-4-4-4-12 hex) with "0" so they read as one id word.
fn uuid_free(s: &str) -> String {
    let b = s.as_bytes();
    let groups = [8, 4, 4, 4, 12];
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    'outer: while i < b.len() {
        let mut j = i;
        for (g, n) in groups.iter().enumerate() {
            if j + n > b.len() || !b[j..j + n].iter().all(|c| c.is_ascii_hexdigit()) {
                break;
            }
            j += n;
            if g < 4 {
                if b.get(j) != Some(&b'-') {
                    break;
                }
                j += 1;
            } else if b.get(j).is_none_or(|c| !c.is_ascii_alphanumeric()) && (i == 0 || !b[i - 1].is_ascii_alphanumeric()) {
                out.push('0');
                i = j;
                continue 'outer;
            }
        }
        // UUIDs are ASCII, so `i` is always on a character boundary here
        let ch = s[i..].chars().next().unwrap_or('\u{fffd}');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

impl Catalog {
    pub fn open(path: &Path) -> anyhow::Result<Catalog> {
        if let Some(d) = path.parent() {
            std::fs::create_dir_all(d)?;
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute_batch(DDL)?;
        let reader = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
        reader.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(Catalog { conn: Mutex::new(conn), reader: Some(Mutex::new(reader)) })
    }

    pub fn in_memory() -> anyhow::Result<Catalog> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(DDL)?;
        Ok(Catalog { conn: Mutex::new(conn), reader: None })
    }

    fn read(&self) -> parking_lot::MutexGuard<'_, Connection> {
        self.reader.as_ref().unwrap_or(&self.conn).lock()
    }

    /// Indexed log fingerprint of an attempt, to skip unchanged logs.
    pub fn indexed_fingerprint(&self, app_id: &str, attempt_id: &str) -> Option<String> {
        let c = self.read();
        let mut stmt = c.prepare_cached("SELECT log_fingerprint FROM apps_catalog WHERE app_id=?1 AND attempt_id=?2").ok()?;
        stmt.query_row(params![app_id, attempt_id], |r| r.get(0))
        .optional()
        .ok()
        .flatten()
    }

    /// Replace everything known about one attempt in a single transaction.
    pub fn upsert_app(&self, row: &AppRow, findings: &[FindingRow], tables: &[(String, String, i64)]) -> anyhow::Result<()> {
        let mut c = self.conn.lock();
        let tx = c.transaction()?;
        tx.execute(
            "INSERT OR REPLACE INTO apps_catalog (app_id, attempt_id, app_name, fingerprint, spark_version, spark_user, status,
              start_time_ms, end_time_ms, duration_ms, last_updated_ms, log_path, log_fingerprint, view_acls, total_tasks, failed_tasks,
              total_input_bytes, total_shuffle_bytes, total_spill_bytes, estimated_cost_usd, core_hours, idle_fraction, severity_max,
              findings_count, tags_json, indexed_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?26,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25)",
            params![
                row.app_id,
                row.attempt_id,
                row.app_name,
                row.fingerprint,
                row.spark_version,
                row.spark_user,
                row.status,
                row.start_time_ms,
                row.end_time_ms,
                row.duration_ms,
                row.last_updated_ms,
                row.log_path,
                row.log_fingerprint,
                row.total_tasks,
                row.failed_tasks,
                row.total_input_bytes,
                row.total_shuffle_bytes,
                row.total_spill_bytes,
                row.estimated_cost_usd,
                row.core_hours,
                row.idle_fraction,
                row.severity_max,
                row.findings_count,
                row.tags_json,
                row.indexed_at_ms,
                row.view_acls
            ],
        )?;
        tx.execute("DELETE FROM diagnostics_findings WHERE app_id=?1 AND attempt_id=?2", params![row.app_id, row.attempt_id])?;
        tx.execute("DELETE FROM app_tables WHERE app_id=?1 AND attempt_id=?2", params![row.app_id, row.attempt_id])?;
        for f in findings {
            tx.execute(
                "INSERT OR REPLACE INTO diagnostics_findings VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                params![
                    f.id,
                    f.app_id,
                    f.attempt_id,
                    f.category,
                    f.severity,
                    f.stage_id,
                    f.sql_execution_id,
                    f.title,
                    f.evidence.to_string(),
                    f.recommendation,
                    f.estimated_savings_pct
                ],
            )?;
        }
        for (t, mode, exec) in tables {
            tx.execute("INSERT OR IGNORE INTO app_tables VALUES (?1,?2,?3,?4,?5)", params![row.app_id, row.attempt_id, t, mode, exec])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn remove_app(&self, app_id: &str, attempt_id: &str) -> anyhow::Result<()> {
        let mut c = self.conn.lock();
        let c = c.transaction()?;
        for t in ["apps_catalog", "diagnostics_findings", "app_tables", "ingest_checkpoints"] {
            c.execute(&format!("DELETE FROM {t} WHERE app_id=?1 AND attempt_id=?2"), params![app_id, attempt_id])?;
        }
        c.commit()?;
        Ok(())
    }

    pub fn set_checkpoint(&self, app_id: &str, attempt_id: &str, file: &str, status: &str, offset: i64, size: i64, err: Option<&str>) {
        let c = self.conn.lock();
        let _ = c.execute(
            "INSERT OR REPLACE INTO ingest_checkpoints (app_id, attempt_id, file_path, status, byte_offset, file_size, error_message, updated_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![app_id, attempt_id, file, status, offset, size, err, ember_core::util::now_ms()],
        );
    }

    /// A row selected as `APP_COLUMNS`, read by position: looking 26 columns
    /// up by name for every row took most of a search.
    fn app_from_row(r: &rusqlite::Row) -> rusqlite::Result<AppRow> {
        Ok(AppRow {
            app_id: r.get(0)?,
            attempt_id: r.get(1)?,
            app_name: r.get(2)?,
            fingerprint: r.get(3)?,
            spark_version: r.get::<_, Option<String>>(4)?.unwrap_or_default(),
            spark_user: r.get(5)?,
            status: r.get(6)?,
            start_time_ms: r.get(7)?,
            end_time_ms: r.get(8)?,
            duration_ms: r.get(9)?,
            last_updated_ms: r.get(10)?,
            log_path: r.get(11)?,
            log_fingerprint: r.get(12)?,
            view_acls: r.get(13)?,
            total_tasks: r.get(14)?,
            failed_tasks: r.get(15)?,
            total_input_bytes: r.get(16)?,
            total_shuffle_bytes: r.get(17)?,
            total_spill_bytes: r.get(18)?,
            estimated_cost_usd: r.get(19)?,
            core_hours: r.get(20)?,
            idle_fraction: r.get(21)?,
            severity_max: r.get(22)?,
            findings_count: r.get(23)?,
            tags_json: r.get(24)?,
            indexed_at_ms: r.get(25)?,
        })
    }

    /// Apps matching a free-text query over name, id, user, tags and the
    /// tables they touched; newest first.
    pub fn search_apps(&self, q: Option<&str>, severity: Option<&str>, limit: i64) -> anyhow::Result<Vec<AppRow>> {
        let c = self.read();
        // instr, not LIKE: `_` is common in names and must match itself
        let text = q.map(|s| s.to_ascii_lowercase());
        let mut st = c.prepare_cached(&format!(
            "SELECT {APP_COLUMNS} FROM apps_catalog a WHERE
               (?1 IS NULL OR instr(lower(a.app_name), ?1) OR instr(lower(a.app_id), ?1) OR instr(lower(a.spark_user), ?1)
                 OR instr(lower(a.tags_json), ?1)
                 OR (a.app_id, a.attempt_id) IN (SELECT app_id, attempt_id FROM app_tables WHERE instr(lower(table_name), ?1)))
               AND (?2 IS NULL OR a.severity_max = ?2)
             ORDER BY a.start_time_ms DESC LIMIT ?3",
        ))?;
        let rows = st.query_map(params![text, severity, limit], Self::app_from_row)?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn app(&self, app_id: &str, attempt_id: &str) -> Option<AppRow> {
        let c = self.read();
        let mut st = c.prepare_cached(&format!("SELECT {APP_COLUMNS} FROM apps_catalog a WHERE a.app_id=?1 AND a.attempt_id=?2")).ok()?;
        st.query_row(params![app_id, attempt_id], Self::app_from_row)
            .optional()
            .ok()
            .flatten()
    }

    /// Calendar access checks only need the ACL column. Avoid decoding
    /// findings, tags, log fingerprints and metrics for every attempt.
    pub fn view_acls(&self) -> anyhow::Result<std::collections::HashMap<(String, String), String>> {
        let c = self.read();
        let mut st = c.prepare("SELECT app_id, attempt_id, view_acls FROM apps_catalog WHERE view_acls IS NOT NULL")?;
        let rows = st.query_map([], |r| Ok(((r.get(0)?, r.get(1)?), r.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn latest_attempt(&self, app_id: &str) -> Option<AppRow> {
        let c = self.read();
        c.query_row(&format!("SELECT {APP_COLUMNS} FROM apps_catalog a WHERE a.app_id=?1 ORDER BY a.start_time_ms DESC LIMIT 1"), params![app_id], Self::app_from_row)
            .optional()
            .ok()
            .flatten()
    }

    pub fn findings(&self, app_id: &str, attempt_id: &str) -> anyhow::Result<Vec<FindingRow>> {
        let c = self.read();
        let mut st = c.prepare(
            "SELECT id, app_id, attempt_id, category, severity, stage_id, sql_execution_id, title, evidence_json, recommendation, estimated_savings_pct
             FROM diagnostics_findings WHERE app_id=?1 AND attempt_id=?2
             ORDER BY CASE severity WHEN 'CRITICAL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, id",
        )?;
        let rows = st.query_map(params![app_id, attempt_id], |r| {
            let ev: String = r.get(8)?;
            Ok(FindingRow {
                id: r.get(0)?,
                app_id: r.get(1)?,
                attempt_id: r.get(2)?,
                category: r.get(3)?,
                severity: r.get(4)?,
                stage_id: r.get(5)?,
                sql_execution_id: r.get(6)?,
                title: r.get(7)?,
                evidence: serde_json::from_str(&ev).unwrap_or(serde_json::Value::Null),
                recommendation: r.get(9)?,
                estimated_savings_pct: r.get(10)?,
            })
        })?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Runs that read or wrote `table` (exact name, or a suffix match such as
    /// `db.t` for `catalog.db.t`).
    pub fn table_runs(&self, table: &str) -> anyhow::Result<Vec<(AppRow, String, i64)>> {
        let c = self.read();
        let mut st = c.prepare(&format!(
            "SELECT {APP_COLUMNS}, t.mode AS t_mode, t.sql_execution_id AS t_exec FROM app_tables t
             JOIN apps_catalog a ON a.app_id=t.app_id AND a.attempt_id=t.attempt_id
             WHERE lower(t.table_name) = lower(?1) OR substr(lower(t.table_name), -length(?1) - 1) = '.' || lower(?1)
             ORDER BY a.start_time_ms DESC, t.sql_execution_id",
        ))?;
        let rows = st.query_map(params![table], |r| Ok((Self::app_from_row(r)?, r.get::<_, String>("t_mode")?, r.get::<_, i64>("t_exec")?)))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn tables(&self) -> anyhow::Result<Vec<(String, i64, i64)>> {
        let c = self.read();
        let mut st = c.prepare(
            "SELECT table_name, SUM(mode='read'), SUM(mode='write') FROM app_tables GROUP BY table_name ORDER BY table_name",
        )?;
        let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    /// Runs of one pipeline (same fingerprint) since `since_ms`, oldest first.
    pub fn pipeline_runs(&self, fingerprint: &str, since_ms: i64) -> anyhow::Result<Vec<AppRow>> {
        let c = self.read();
        let mut st = c.prepare(&format!("SELECT {APP_COLUMNS} FROM apps_catalog a WHERE a.fingerprint=?1 AND a.start_time_ms>=?2 ORDER BY a.start_time_ms"))?;
        let rows = st.query_map(params![fingerprint, since_ms], Self::app_from_row)?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn pipelines(&self) -> anyhow::Result<Vec<(String, i64, f64, i64)>> {
        let c = self.read();
        let mut st = c.prepare(
            "SELECT fingerprint, COUNT(*), SUM(estimated_cost_usd), MAX(start_time_ms) FROM apps_catalog GROUP BY fingerprint ORDER BY MAX(start_time_ms) DESC",
        )?;
        let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn cost_profiles(&self) -> anyhow::Result<Vec<CostProfileRow>> {
        let c = self.read();
        let mut st = c.prepare("SELECT * FROM cost_profiles ORDER BY profile_name")?;
        let rows = st.query_map([], |r| {
            Ok(CostProfileRow {
                profile_name: r.get(0)?,
                vcpu_hour_usd: r.get(1)?,
                memory_gb_hour_usd: r.get(2)?,
                spot_discount: r.get(3)?,
                match_tag_key: r.get(4)?,
                match_tag_value: r.get(5)?,
            })
        })?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn upsert_cost_profile(&self, p: &CostProfileRow) -> anyhow::Result<()> {
        let c = self.conn.lock();
        c.execute(
            "INSERT OR REPLACE INTO cost_profiles VALUES (?1,?2,?3,?4,?5,?6)",
            params![p.profile_name, p.vcpu_hour_usd, p.memory_gb_hour_usd, p.spot_discount, p.match_tag_key, p.match_tag_value],
        )?;
        Ok(())
    }

    pub fn counts(&self) -> (i64, i64) {
        let c = self.read();
        let apps = c.query_row("SELECT COUNT(*) FROM apps_catalog", [], |r| r.get(0)).unwrap_or(0);
        let f = c.query_row("SELECT COUNT(*) FROM diagnostics_findings", [], |r| r.get(0)).unwrap_or(0);
        (apps, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_keeps_non_ascii_names() {
        assert_eq!(pipeline_fingerprint("ventes café 2026-12-01"), "ventes café #");
        assert_eq!(pipeline_fingerprint("日次集計_2026-12-01"), "日次集計_#");
        assert_eq!(pipeline_fingerprint("load 🚚 9a7b5c3d-0000-4000-8000-000000000002"), "load 🚚 #");
    }

    #[test]
    fn fingerprints_group_runs() {
        assert_eq!(pipeline_fingerprint("daily_etl 2026-12-01"), "daily_etl #");
        assert_eq!(pipeline_fingerprint("Daily_ETL 2026-12-02T10:00"), "daily_etl #");
        assert_eq!(pipeline_fingerprint("orders-backfill-17"), "orders-backfill-#");
        assert_ne!(pipeline_fingerprint("orders"), pipeline_fingerprint("payments"));
        // digits inside names are part of the name
        assert_eq!(pipeline_fingerprint("etl_v2_daily_orders"), "etl_v2_daily_orders");
        assert_eq!(pipeline_fingerprint("tier1_cdc_pipeline"), "tier1_cdc_pipeline");
        assert_eq!(pipeline_fingerprint("s3_backup_job"), "s3_backup_job");
        assert_eq!(pipeline_fingerprint("e2e_tests"), "e2e_tests");
        // run ids, hashes and UUIDs are not
        assert_eq!(pipeline_fingerprint("load_orders_20261210T0300Z"), "load_orders_#");
        assert_eq!(pipeline_fingerprint("job-3f9a7c21e0"), "job-#");
        assert_eq!(pipeline_fingerprint("sync 550e8400-e29b-41d4-a716-446655440000 done"), "sync # done");
    }

    #[test]
    fn roundtrip() {
        let c = Catalog::in_memory().unwrap();
        let row = AppRow { app_id: "a1".into(), app_name: "etl".into(), fingerprint: "etl".into(), spark_user: "u".into(), status: "COMPLETED".into(), log_path: "a1".into(), log_fingerprint: "x".into(), severity_max: "WARN".into(), tags_json: "{}".into(),
            view_acls: Some("acl".into()), start_time_ms: 1, end_time_ms: Some(2), duration_ms: Some(3), last_updated_ms: 4, total_tasks: 5, failed_tasks: 6,
            total_input_bytes: 7, total_shuffle_bytes: 8, total_spill_bytes: 9, estimated_cost_usd: 1.5, core_hours: 2.5, idle_fraction: 0.5,
            findings_count: 10, indexed_at_ms: 11, spark_version: "4".into(), ..Default::default() };
        c.upsert_app(&row, &[], &[("db.sales".into(), "read".into(), 0)]).unwrap();
        assert_eq!(c.indexed_fingerprint("a1", "").as_deref(), Some("x"));
        assert_eq!(c.search_apps(Some("sales"), None, 10).unwrap().len(), 1);
        assert_eq!(c.table_runs("sales").unwrap().len(), 1);
        assert_eq!(c.table_runs("ales").unwrap().len(), 0);
        // `_` and `%` are ordinary characters
        assert_eq!(c.search_apps(Some("sal_s"), None, 10).unwrap().len(), 0);
        assert_eq!(c.search_apps(Some("%"), None, 10).unwrap().len(), 0);
        let found = &c.search_apps(None, Some("WARN"), 10).unwrap()[0];
        assert_eq!(format!("{found:?}"), format!("{row:?}"), "every column lands in its field");
        c.remove_app("a1", "").unwrap();
        assert!(c.app("a1", "").is_none());
    }
}
