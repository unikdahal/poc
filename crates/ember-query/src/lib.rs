//! Read-only SQL over the Parquet warehouse (`POST /v2/sql`).
//!
//! Every warehouse table is registered as a hive-partitioned listing table,
//! so a query sees all indexed runs with three extra columns: `date`,
//! `app_id` and `attempt`. DDL, DML and other statements are rejected; a row
//! limit and a timeout bound every query. All queries share one fair-spill
//! memory pool, at most `MAX_CONCURRENT` run at once, and the session (table
//! registration) is reused until the warehouse changes. Tables are registered
//! with the schemas the warehouse writes (`ember_store::warehouse::
//! table_schemas`), so building a session opens no Parquet file, even on a
//! cold start, and one unreadable file cannot stop the console.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::json::ArrayWriter;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};

pub const TABLES: [&str; 7] = ["jobs", "stages", "tasks", "executors", "sql_executions", "sql_plan_nodes", "environment"];

/// Console queries running at once; more wait for a slot.
pub const MAX_CONCURRENT: usize = 2;

pub struct QueryEngine {
    root: PathBuf,
    /// shared by every query: the memory cap holds for all of them together
    pool: Arc<FairSpillPool>,
    /// the session for one warehouse generation
    session: tokio::sync::Mutex<Option<(u64, SessionContext)>>,
    /// the file schema of each table, as the warehouse writes it
    schemas: std::collections::HashMap<&'static str, SchemaRef>,
    slots: tokio::sync::Semaphore,
}

#[derive(Debug)]
pub struct QueryResult {
    pub columns: Vec<(String, String)>,
    pub rows: serde_json::Value,
    pub row_count: usize,
    pub truncated: bool,
    pub elapsed_ms: u128,
}

impl QueryEngine {
    pub fn new(root: impl Into<PathBuf>, memory_mb: usize) -> QueryEngine {
        QueryEngine {
            root: root.into(),
            pool: Arc::new(FairSpillPool::new(memory_mb << 20)),
            session: tokio::sync::Mutex::new(None),
            schemas: ember_store::warehouse::table_schemas().map(|v| v.into_iter().collect()).unwrap_or_default(),
            slots: tokio::sync::Semaphore::new(MAX_CONCURRENT),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The session for warehouse `generation` (which changes whenever the
    /// indexer writes or removes an app), built once and then reused.
    async fn context(&self, generation: u64) -> anyhow::Result<SessionContext> {
        let mut cached = self.session.lock().await;
        if let Some((g, ctx)) = cached.as_ref()
            && *g == generation
        {
            return Ok(ctx.clone());
        }
        let ctx = self.build().await?;
        *cached = Some((generation, ctx.clone()));
        Ok(ctx)
    }

    async fn build(&self) -> anyhow::Result<SessionContext> {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(self.pool.clone()).build_arc()?;
        let config = SessionConfig::new().with_information_schema(true).with_target_partitions(2);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        for t in TABLES {
            if !has_table(&self.root, t) {
                continue;
            }
            let url = ListingTableUrl::parse(format!("{}/{t}/", self.root.canonicalize()?.display()))?;
            let opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
                .with_file_extension(".parquet")
                .with_table_partition_cols(vec![
                    ("date".to_string(), DataType::Utf8),
                    ("app_id".to_string(), DataType::Utf8),
                    ("attempt".to_string(), DataType::Utf8),
                ]);
            let cfg = ListingTableConfig::new(url).with_listing_options(opts);
            let cfg = match self.schemas.get(t) {
                Some(schema) => cfg.with_schema(schema.clone()),
                None => cfg.infer_schema(&ctx.state()).await?,
            };
            ctx.register_table(t, Arc::new(ListingTable::try_new(cfg)?))?;
        }
        Ok(ctx)
    }

    pub async fn query(&self, sql: &str, limit: usize, timeout: Duration, generation: u64) -> anyhow::Result<QueryResult> {
        let t = std::time::Instant::now();
        let _slot = tokio::time::timeout(timeout, self.slots.acquire()).await.map_err(|_| anyhow::anyhow!("the SQL console is busy; try again"))??;
        let ctx = self.context(generation).await?;
        let opts = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        let fut = async {
            let df = ctx.sql_with_options(sql, opts).await?;
            // fetch one extra row to know whether the result was cut off
            let df = df.limit(0, Some(limit + 1))?;
            let schema = df.schema().as_arrow().clone();
            let batches: Vec<RecordBatch> = df.collect().await?;
            anyhow::Ok((schema, batches))
        };
        let (schema, batches) = tokio::time::timeout(timeout, fut).await.map_err(|_| anyhow::anyhow!("query timed out after {} s", timeout.as_secs()))??;
        let mut w = ArrayWriter::new(Vec::new());
        let mut n = 0usize;
        let mut truncated = false;
        for b in &batches {
            let take = (limit - n).min(b.num_rows());
            if take < b.num_rows() {
                truncated = true;
            }
            if take > 0 {
                w.write(&b.slice(0, take))?;
            }
            n += take;
            if n >= limit {
                truncated |= batches.iter().map(|b| b.num_rows()).sum::<usize>() > limit;
                break;
            }
        }
        w.finish()?;
        let bytes = w.into_inner();
        let rows: serde_json::Value = if bytes.is_empty() { serde_json::Value::Array(vec![]) } else { serde_json::from_slice(&bytes)? };
        let columns = schema.fields().iter().map(|f| (f.name().clone(), f.data_type().to_string())).collect();
        Ok(QueryResult { columns, rows, row_count: n, truncated, elapsed_ms: t.elapsed().as_millis() })
    }

    /// Table and column names, for the console's autocomplete.
    pub async fn schema(&self, generation: u64) -> anyhow::Result<Vec<(String, Vec<(String, String)>)>> {
        let ctx = self.context(generation).await?;
        let mut out = vec![];
        for t in TABLES {
            if let Ok(p) = ctx.table_provider(t).await {
                out.push((t.to_string(), p.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().to_string())).collect()));
            }
        }
        Ok(out)
    }
}

fn has_table(root: &Path, table: &str) -> bool {
    // any <table>/date=*/app_id=*/attempt=*/data.parquet
    let Ok(dates) = std::fs::read_dir(root.join(table)) else { return false };
    for d in dates.flatten() {
        let Ok(apps) = std::fs::read_dir(d.path()) else { continue };
        for a in apps.flatten() {
            let Ok(atts) = std::fs::read_dir(a.path()) else { continue };
            if atts.flatten().any(|t| t.path().join("data.parquet").exists()) {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sessions are built from the known schemas: an unreadable file present
    /// from the start does not stop the console (a query reading it still
    /// fails), and the columns are the warehouse's.
    #[tokio::test]
    async fn tables_register_without_reading_files() {
        let root = std::env::temp_dir().join(format!("ember-query-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let wh = ember_store::warehouse::Warehouse::new(&root).unwrap();
        wh.write_app(&Default::default(), "a", None, 1_796_400_000_000, &Default::default()).unwrap();
        let bad = root.join("jobs/date=2026-12-11/app_id=b/attempt=_");
        std::fs::create_dir_all(&bad).unwrap();
        std::fs::write(bad.join("data.parquet"), b"not parquet").unwrap();
        let q = QueryEngine::new(&root, 64);
        let cols = q.schema(1).await.expect("built without opening a file");
        let want = ember_store::warehouse::table_schemas().unwrap();
        for (t, schema) in want {
            let got = cols.iter().find(|(n, _)| n == t).unwrap_or_else(|| panic!("{t} registered"));
            for f in schema.fields() {
                assert!(got.1.iter().any(|(n, _)| n == f.name()), "{t}.{}", f.name());
            }
        }
        let r = q.query("SELECT count(*) AS n FROM tasks", 10, Duration::from_secs(10), 1).await.unwrap();
        assert_eq!(r.rows[0]["n"], 0);
        assert!(q.query("SELECT count(*) FROM jobs", 10, Duration::from_secs(10), 1).await.is_err(), "the broken file is still reported when read");
        let _ = std::fs::remove_dir_all(&root);
    }
}
