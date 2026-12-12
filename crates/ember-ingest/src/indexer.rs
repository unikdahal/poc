//! Indexing: turns a replayed application into a snapshot, Parquet tables,
//! diagnostics and a catalog row.

use std::path::PathBuf;
use std::sync::Arc;

use ember_core::config::{Conf, StatusConfig};
use ember_core::eventlog::AttemptListing;
use ember_core::status::store::AppStore;
use ember_diagnostics::{CostProfile, Report, Thresholds, comet};
use ember_core::status::store::Statements;
use ember_store::catalog::{AppRow, Catalog, FindingRow, pipeline_fingerprint};
use ember_store::snapshot::{self, Snapshots};
use ember_store::warehouse::{SqlExtras, Warehouse};
use ember_search::{Engine, QueryStore};

pub struct Indexer {
    pub catalog: Arc<Catalog>,
    pub snapshots: Snapshots,
    pub warehouse: Warehouse,
    /// every SQL statement, for the Query History search
    pub queries: QueryStore,
    pub data_dir: PathBuf,
    pub query_retention_days: i64,
    snapshot_quota: u64,
    pub warehouse_enabled: bool,
    pub persist_comet: bool,
    pub reserve_bytes: u64,
    pub thresholds: Thresholds,
    default_profile: CostProfile,
    status_conf: StatusConfig,
}

pub fn fingerprint_string(a: &AttemptListing) -> String {
    format!("{:?}", a.fingerprint)
}

impl Indexer {
    pub fn new(conf: &Conf) -> anyhow::Result<Indexer> {
        let data_dir = PathBuf::from(conf.get_or("ember.data.dir", "./ember-data"));
        std::fs::create_dir_all(&data_dir)?;
        let catalog = Arc::new(Catalog::open(&data_dir.join("catalog.db"))?);
        let num = |k: &str, d: f64| conf.get(k).and_then(|v| v.parse().ok()).unwrap_or(d);
        let base = CostProfile::default();
        let default_profile = CostProfile {
            name: conf.get_or("ember.cost.profile", "default"),
            vcpu_hour_usd: num("ember.cost.vcpuHourUsd", base.vcpu_hour_usd),
            memory_gb_hour_usd: num("ember.cost.memoryGbHourUsd", base.memory_gb_hour_usd),
            spot_discount: num("ember.cost.spotDiscount", base.spot_discount),
        };
        Ok(Indexer {
            snapshots: Snapshots::new(data_dir.join("snapshots"))?,
            warehouse: Warehouse::new(conf.get_or("ember.warehouse.dir", &data_dir.join("warehouse").to_string_lossy()))?.with_redaction(conf.redactor()),
            warehouse_enabled: conf.get_bool("ember.warehouse.enabled", true),
            persist_comet: conf.get_bool("ember.queries.persistComet", false),
            reserve_bytes: conf.get("ember.data.minFree").and_then(ember_core::util::parse_bytes).unwrap_or(0),
            queries: QueryStore::new(data_dir.join("queries"))?
                .with_disk_budget(conf.get("ember.queries.maxDiskUsage").and_then(ember_core::util::parse_bytes).unwrap_or(u64::MAX))?
                .with_cache_bytes(
                conf.get_usize(
                    "ember.queries.cacheMb",
                    conf.memory_limit_bytes().map(|l| ((l >> 20) as usize * 8 / 100).clamp(32, 256)).unwrap_or(256),
                ) << 20,
            ),
            query_retention_days: conf.get_usize("ember.queries.retentionDays", 30) as i64,
            snapshot_quota: conf
                .get("ember.snapshots.maxDiskUsage")
                .or_else(|| conf.get("spark.history.store.maxDiskUsage"))
                .and_then(ember_core::util::parse_bytes)
                .unwrap_or(10 << 30),
            catalog,
            data_dir,
            thresholds: Thresholds::default(),
            default_profile,
            status_conf: conf.status(),
        })
    }

    pub fn snapshot_key(&self, a: &AttemptListing) -> String {
        snapshot::key(&a.log_path, &a.fingerprint, &self.status_conf)
    }

    pub fn snapshots_enabled(&self) -> bool {
        self.snapshot_quota > 0
    }

    #[cfg(unix)]
    pub fn available_bytes(&self) -> Option<u64> {
        rustix::fs::statvfs(&self.data_dir).ok().map(|fs| fs.f_bavail.saturating_mul(fs.f_frsize))
    }

    #[cfg(not(unix))]
    pub fn available_bytes(&self) -> Option<u64> {
        None
    }

    pub fn disk_pressure(&self) -> bool {
        self.reserve_bytes > 0 && self.available_bytes().is_none_or(|b| b < self.reserve_bytes)
    }

    pub fn load_snapshot(&self, a: &AttemptListing) -> Option<AppStore> {
        if !a.finished() || !self.snapshots_enabled() {
            return None;
        }
        self.snapshots.load(&self.snapshot_key(a))
    }

    // A committed index survives cache eviction. The key still invalidates
    // derived data on a log, format, status config or output-mode change.
    fn index_key(&self, a: &AttemptListing) -> String {
        format!("{}:{}:{}:{}", self.snapshot_key(a), a.finished(), self.warehouse_enabled, self.persist_comet)
    }

    pub fn is_indexed(&self, app_id: &str, a: &AttemptListing) -> bool {
        let att = a.info.attempt_id.as_deref().unwrap_or_default();
        let Some(key) = self.catalog.indexed_fingerprint(app_id, att) else { return false };
        key == self.index_key(a) || (self.warehouse_enabled && !self.persist_comet
            && key == fingerprint_string(a) && self.snapshots.exists(&self.snapshot_key(a)))
    }

    /// Price profile for an app: the first catalog profile whose tag matches,
    /// else the configured default.
    pub fn profile_for(&self, tags: &serde_json::Map<String, serde_json::Value>) -> CostProfile {
        if let Ok(ps) = self.catalog.cost_profiles() {
            for p in ps {
                if let (Some(k), Some(v)) = (&p.match_tag_key, &p.match_tag_value)
                    && tags.get(k).and_then(|x| x.as_str()) == Some(v.as_str()) {
                        return CostProfile {
                            name: p.profile_name,
                            vcpu_hour_usd: p.vcpu_hour_usd,
                            memory_gb_hour_usd: p.memory_gb_hour_usd,
                            spot_discount: p.spot_discount,
                        };
                    }
            }
        }
        self.default_profile.clone()
    }

    pub fn analyze(&self, store: &AppStore) -> Report {
        let tags = tags_of(store);
        ember_diagnostics::analyze(store, &self.profile_for(&tags), &self.thresholds)
    }

    /// Index a completed or running attempt from its replayed store. Running
    /// attempts only update the catalog row (live counters).
    pub fn index(&self, app_id: &str, app_name: &str, a: &AttemptListing, store: &AppStore) -> anyhow::Result<Report> {
        let t = std::time::Instant::now();
        // a log that ended without an end event is indexed as finished too
        let completed = a.finished();
        let report = self.analyze(store);
        anyhow::ensure!(!self.disk_pressure(), "data volume below configured free-space reserve");
        if completed && self.snapshots_enabled() {
            self.snapshots.save(&self.snapshot_key(a), store)?;
        }
        if completed && self.warehouse_enabled {
            let mut extras = SqlExtras::default();
            for (id, tb) in &report.tables {
                extras.tables.insert(*id, (tb.read.iter().cloned().collect(), tb.written.iter().cloned().collect()));
            }
            for v in ember_diagnostics::plan::views(store) {
                for n in v.node_infos() {
                    extras.nodes.push((
                        n.execution_id,
                        n.node_id,
                        n.parent_node_id,
                        n.node_name,
                        n.simple_string,
                        serde_json::to_string(&n.metrics).unwrap_or_default(),
                    ));
                }
            }
            self.warehouse.write_app(store, app_id, a.info.attempt_id.as_deref(), a.info.start_time, &extras)?;
        }
        // price of one allocated core-millisecond on this engine; a statement
        // is charged for its own task time only, so engine idle time is not
        // spread over whoever happened to run queries
        let allocated = report.utilization.allocated_core_ms;
        let engine = Engine {
            app_id: app_id.to_string(),
            attempt_id: a.info.attempt_id.clone(),
            name: app_name.to_string(),
            spark_user: a.info.spark_user.clone(),
            usd_per_core_ms: if allocated > 0.0 { report.cost.total_usd / allocated } else { 0.0 },
            acls: ember_core::acl::AppAcls::of(store, &a.info.spark_user),
        };
        // statements are taken from the store (it may stay cached) and put
        // back if writing fails, so the next attempt has them
        if let Some(set) = store.statements.take() {
            let written = match &set {
                Statements::Full(all) if self.persist_comet => self.queries.write_profiled(&engine, all, &|ids| {
                    let eid = comet::profiled_execution(store, ids)?;
                    let summary = comet::statement_summary(store, eid).to_string();
                    // Oversize explanations fall back to the normal replay path.
                    (summary.len() <= 32 * 1024).then_some(summary)
                }).map(|_| ()),
                Statements::Full(all) => self.queries.write_engine(&engine, all).map(|_| ()),
                Statements::Live { closed, open } => self.queries.append_closed(&engine, closed).and_then(|_| self.queries.write_open(&engine, open)),
            };
            if let Err(e) = written {
                store.statements.put(set);
                return Err(e);
            }
        }
        let att = a.info.attempt_id.clone().unwrap_or_default();
        let tot = |k: &str| report.totals.get(k).copied().unwrap_or(0.0);
        // A failed job does not make the application fail (Spark keeps no
        // app-level outcome in the log), so the status is only running/completed.
        let status = if a.info.completed {
            "COMPLETED"
        } else if a.ended_without_end_event() {
            // the driver stopped without SparkListenerApplicationEnd
            "INCOMPLETE"
        } else {
            "RUNNING"
        };
        let row = AppRow {
            app_id: app_id.to_string(),
            attempt_id: att.clone(),
            app_name: app_name.to_string(),
            fingerprint: pipeline_fingerprint(app_name),
            spark_version: a.info.app_spark_version.clone(),
            spark_user: a.info.spark_user.clone(),
            status: status.into(),
            start_time_ms: a.info.start_time,
            end_time_ms: a.info.completed.then_some(a.info.end_time),
            duration_ms: a.info.completed.then_some(a.info.duration),
            last_updated_ms: a.info.last_updated,
            log_path: a.log_path.clone(),
            log_fingerprint: self.index_key(a),
            view_acls: Some(ember_core::acl::AppAcls::of(store, &a.info.spark_user).to_json()),
            total_tasks: tot("tasks") as i64,
            failed_tasks: tot("failed_tasks") as i64,
            total_input_bytes: tot("input_bytes") as i64,
            total_shuffle_bytes: tot("shuffle_read_bytes") as i64,
            total_spill_bytes: tot("spill_bytes") as i64,
            estimated_cost_usd: report.cost.total_usd,
            core_hours: report.cost.core_hours,
            idle_fraction: report.utilization.idle_fraction,
            severity_max: report.severity_max.map(|s| s.as_str().to_string()).unwrap_or_else(|| "NONE".into()),
            findings_count: report.findings.len() as i64,
            tags_json: serde_json::Value::Object(tags_of(store)).to_string(),
            indexed_at_ms: ember_core::util::now_ms(),
        };
        let findings: Vec<FindingRow> = report
            .findings
            .iter()
            .map(|f| FindingRow {
                id: f.id.clone(),
                app_id: app_id.to_string(),
                attempt_id: att.clone(),
                category: f.category.as_str().into(),
                severity: f.severity.as_str().into(),
                stage_id: f.stage_id.map(|x| x as i64),
                sql_execution_id: f.sql_execution_id,
                title: f.title.clone(),
                evidence: f.evidence.clone(),
                recommendation: f.recommendation.clone(),
                estimated_savings_pct: f.estimated_savings_pct,
            })
            .collect();
        let mut tables = vec![];
        for (id, tb) in &report.tables {
            for r in &tb.read {
                tables.push((r.clone(), "read".to_string(), *id));
            }
            for w in &tb.written {
                tables.push((w.clone(), "write".to_string(), *id));
            }
        }
        self.catalog.upsert_app(&row, &findings, &tables)?;
        self.catalog.set_checkpoint(app_id, &att, &a.log_path, if completed { "COMPACTED" } else { "TAILING" }, 0, a.file_size as i64, None);
        if completed {
            tracing::info!("indexed {app_id} ({} findings) in {} ms", report.findings.len(), t.elapsed().as_millis());
        }
        Ok(report)
    }
}

impl Indexer {
    /// Drops an attempt whose event log is gone: its catalog row and its
    /// warehouse data (its snapshot goes in the next `gc`). Its SQL
    /// statements stay searchable until `ember.queries.retentionDays`.
    pub fn forget(&self, app_id: &str, attempt: Option<&str>) {
        if let Err(e) = self.catalog.remove_app(app_id, attempt.unwrap_or("")) {
            tracing::warn!("could not drop {app_id} from the catalog: {e}");
        }
        if self.warehouse_enabled {
            self.warehouse.remove_app_any_date(app_id, attempt);
        }
    }

    /// Deletes snapshots of attempts that are no longer listed, and the least
    /// recently used ones over `ember.snapshots.maxDiskUsage` (default: Spark's
    /// `spark.history.store.maxDiskUsage`, 10g).
    pub fn gc(&self, listed: &[AttemptListing]) {
        let keep: std::collections::HashSet<String> = listed.iter().filter(|a| a.finished()).map(|a| self.snapshot_key(a)).collect();
        let (n, bytes) = self.snapshots.gc(&keep, self.snapshot_quota);
        if n > 0 {
            tracing::info!("deleted {n} snapshots ({:.1} MiB)", bytes as f64 / 1048576.0);
        }
    }
}

/// Tags used for search and cost-profile matching: `spark.ember.tag.<k>`,
/// Kubernetes driver labels and YARN tags from the app's configuration.
pub fn tags_of(store: &AppStore) -> serde_json::Map<String, serde_json::Value> {
    let mut m = serde_json::Map::new();
    if let Some(env) = &store.environment {
        for (k, v) in &env.spark_properties {
            if let Some(t) = k.strip_prefix("spark.ember.tag.") {
                m.insert(t.to_string(), v.clone().into());
            } else if let Some(t) = k.strip_prefix("spark.kubernetes.driver.label.") {
                m.insert(t.to_string(), v.clone().into());
            } else if k == "spark.yarn.tags" {
                m.insert("yarn.tags".into(), v.clone().into());
            } else if k == "spark.job.description" || k == "spark.app.submitTime" {
                // not tags
            } else if k.starts_with("spark.airflow.") || k.starts_with("spark.dagster.") {
                m.insert(k.trim_start_matches("spark.").to_string(), v.clone().into());
            }
        }
    }
    m
}
