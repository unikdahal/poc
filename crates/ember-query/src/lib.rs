//! Read-only SQL over the Parquet warehouse (`POST /v2/sql`).
//!
//! Every warehouse table is registered as a hive-partitioned listing table,
//! so a query sees all indexed runs with three extra columns: `date`,
//! `app_id` and `attempt`. DDL, DML and other statements are rejected; a row
//! limit and a timeout bound every query; memory is capped by a fair-spill pool.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::json::ArrayWriter;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};

pub const TABLES: [&str; 7] = ["jobs", "stages", "tasks", "executors", "sql_executions", "sql_plan_nodes", "environment"];

pub struct QueryEngine {
    root: PathBuf,
    memory_bytes: usize,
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
        QueryEngine { root: root.into(), memory_bytes: memory_mb << 20 }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// A fresh context per query: tables are re-listed, so newly indexed apps
    /// show up without invalidation logic.
    async fn context(&self) -> anyhow::Result<SessionContext> {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(self.memory_bytes))).build_arc()?;
        let config = SessionConfig::new().with_information_schema(true).with_target_partitions(2);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        for t in TABLES {
            if !has_table(&self.root, t) {
                continue;
            }
            let url = ListingTableUrl::parse(format!("{}/", self.root.canonicalize()?.display()))?;
            let opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
                .with_file_extension(format!("{t}/data.parquet"))
                .with_table_partition_cols(vec![
                    ("date".to_string(), DataType::Utf8),
                    ("app_id".to_string(), DataType::Utf8),
                    ("attempt".to_string(), DataType::Utf8),
                ]);
            let cfg = ListingTableConfig::new(url).with_listing_options(opts).infer_schema(&ctx.state()).await?;
            ctx.register_table(t, Arc::new(ListingTable::try_new(cfg)?))?;
        }
        Ok(ctx)
    }

    pub async fn query(&self, sql: &str, limit: usize, timeout: Duration) -> anyhow::Result<QueryResult> {
        let t = std::time::Instant::now();
        let ctx = self.context().await?;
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
    pub async fn schema(&self) -> anyhow::Result<Vec<(String, Vec<(String, String)>)>> {
        let ctx = self.context().await?;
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
    // any date=*/app_id=*/attempt=*/<table>/data.parquet
    let Ok(dates) = std::fs::read_dir(root) else { return false };
    for d in dates.flatten() {
        let Ok(apps) = std::fs::read_dir(d.path()) else { continue };
        for a in apps.flatten() {
            let Ok(atts) = std::fs::read_dir(a.path()) else { continue };
            for t in atts.flatten() {
                if t.path().join(table).join("data.parquet").exists() {
                    return true;
                }
            }
        }
    }
    false
}
