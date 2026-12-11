//! The Parquet warehouse: each table is hive-partitioned by run, so DataFusion
//! can query all runs at once:
//!
//! `<root>/<table>/date=YYYY-MM-DD/app_id=<id>/attempt=<attempt|_>/data.parquet`
//!
//! (The spec put the table directory under the attempt; hive-style partition
//! discovery needs the partition directories to be the innermost ones.)
//!
//! Tables follow the Ember spec (2.1.3): jobs, stages, tasks, executors,
//! sql_executions, sql_plan_nodes, environment. They are written from the
//! replayed store, so they hold exactly what the REST API shows (including
//! Spark's retention limits on tasks).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, ListBuilder, RecordBatch, StringBuilder,
};
use arrow::datatypes::{DataType, Field, Schema};
use ember_core::status::model::{JobStatus, TaskDataWrapper};
use ember_core::status::store::AppStore;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

pub const TABLES: [&str; 7] = ["jobs", "stages", "tasks", "executors", "sql_executions", "sql_plan_nodes", "environment"];
const TASK_BATCH_ROWS: usize = 32_768;

/// Extra per-execution data computed outside the store (plan parser).
#[derive(Default)]
pub struct SqlExtras {
    /// execution id -> (tables read, tables written)
    pub tables: std::collections::BTreeMap<i64, (Vec<String>, Vec<String>)>,
    /// (execution id, node id, parent, name, simpleString, metrics json)
    pub nodes: Vec<(i64, i64, Option<i64>, String, String, String)>,
}

pub struct Warehouse {
    /// bumped on every write or removal, so readers know to re-list
    generation: std::sync::atomic::AtomicU64,
    /// applied to the environment table: the SQL console must not show secrets
    redact: ember_core::redact::Redactor,
    root: PathBuf,
}

macro_rules! col {
    ($name:expr, $ty:expr, $null:expr) => {
        Field::new($name, $ty, $null)
    };
}

fn list_i64() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
}
fn list_utf8() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
}

/// Every table's rows for one attempt, in `TABLES` order.
fn tables(store: &AppStore, extras: &SqlExtras, redact: &ember_core::redact::Redactor) -> anyhow::Result<[(&'static str, RecordBatch); 7]> {
    Ok([
        ("jobs", jobs(store)?),
        ("stages", stages(store)?),
        ("tasks", tasks(store)?),
        ("executors", executors(store)?),
        ("sql_executions", sql_executions(store, extras)?),
        ("sql_plan_nodes", sql_plan_nodes(extras)?),
        ("environment", environment(store, redact)?),
    ])
}

/// The schema every file of each table is written with: no column depends
/// on the data, so an empty attempt gives them. Readers can register the
/// tables without opening a file.
pub fn table_schemas() -> anyhow::Result<Vec<(&'static str, arrow::datatypes::SchemaRef)>> {
    Ok(tables(&AppStore::default(), &SqlExtras::default(), &Default::default())?.into_iter().map(|(n, b)| (n, b.schema())).collect())
}

/// Partition directory of one attempt within a table.
pub fn app_dir(root: &Path, table: &str, start_ms: i64, app_id: &str, attempt: Option<&str>) -> PathBuf {
    let date = chrono::DateTime::from_timestamp_millis(start_ms).map(|d| d.format("%Y-%m-%d").to_string()).unwrap_or_else(|| "1970-01-01".into());
    root.join(table)
        .join(format!("date={date}"))
        .join(format!("app_id={}", sanitize(app_id)))
        .join(format!("attempt={}", attempt.map(sanitize).unwrap_or_else(|| "_".into())))
}

fn sanitize(s: &str) -> String {
    s.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') { c } else { '_' }).collect()
}

fn job_status(s: JobStatus) -> &'static str {
    match s {
        JobStatus::Running => "RUNNING",
        JobStatus::Succeeded => "SUCCEEDED",
        JobStatus::Failed => "FAILED",
        JobStatus::Unknown => "UNKNOWN",
    }
}

impl Warehouse {
    pub fn new(root: impl Into<PathBuf>) -> anyhow::Result<Warehouse> {
        let root = root.into();
        std::fs::create_dir_all(&root)?;
        Ok(Warehouse { root, redact: Default::default(), generation: Default::default() })
    }

    /// Hide configuration values matching `spark.redaction.regex`.
    pub fn with_redaction(mut self, r: ember_core::redact::Redactor) -> Warehouse {
        self.redact = r;
        self
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Write all tables for one attempt, replacing a previous version. Each
    /// file is written under a temporary name and renamed into place.
    pub fn write_app(&self, store: &AppStore, app_id: &str, attempt: Option<&str>, start_ms: i64, extras: &SqlExtras) -> anyhow::Result<PathBuf> {
        // Stream one table at a time (and chunk `tasks` to row-group size) so
        // Arrow buffers for all 7 tables are never resident simultaneously.
        write_parquet_table(&self.root, "jobs", start_ms, app_id, attempt, std::iter::once(jobs(store)))?;
        write_parquet_table(&self.root, "stages", start_ms, app_id, attempt, std::iter::once(stages(store)))?;
        {
            let mut ts: Vec<&TaskDataWrapper> = store.tasks.values().collect();
            ts.sort_by_key(|t| (t.stage_id, t.stage_attempt_id, t.task_id));
            if ts.is_empty() {
                write_parquet_table(&self.root, "tasks", start_ms, app_id, attempt, std::iter::once(tasks_batch(&[])))?;
            } else {
                write_parquet_table(&self.root, "tasks", start_ms, app_id, attempt, ts.chunks(TASK_BATCH_ROWS).map(tasks_batch))?;
            }
        }
        write_parquet_table(&self.root, "executors", start_ms, app_id, attempt, std::iter::once(executors(store)))?;
        write_parquet_table(&self.root, "sql_executions", start_ms, app_id, attempt, std::iter::once(sql_executions(store, extras)))?;
        write_parquet_table(&self.root, "sql_plan_nodes", start_ms, app_id, attempt, std::iter::once(sql_plan_nodes(extras)))?;
        write_parquet_table(&self.root, "environment", start_ms, app_id, attempt, std::iter::once(environment(store, &self.redact)))?;
        self.bump();
        Ok(self.root.clone())
    }

    /// Changes whenever an app's data is written or removed.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    fn bump(&self) {
        self.generation.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    pub fn remove_app(&self, app_id: &str, attempt: Option<&str>, start_ms: i64) {
        self.bump();
        for t in TABLES {
            let _ = std::fs::remove_dir_all(app_dir(&self.root, t, start_ms, app_id, attempt));
        }
    }

    /// Removes an app's files whatever date partition they are in (used when
    /// its log is gone and its start time is no longer known).
    pub fn remove_app_any_date(&self, app_id: &str, attempt: Option<&str>) {
        self.bump();
        for t in TABLES {
            let Ok(days) = std::fs::read_dir(self.root.join(t)) else { continue };
            for d in days.flatten() {
                if let Some(start_ms) = d.file_name().to_str().and_then(|n| n.strip_prefix("date=")).and_then(|day| {
                    chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d").ok().and_then(|x| x.and_hms_opt(12, 0, 0)).map(|x| x.and_utc().timestamp_millis())
                }) {
                    let dir = app_dir(&self.root, t, start_ms, app_id, attempt);
                    if dir.exists() {
                        let _ = std::fs::remove_dir_all(&dir);
                        // drop the date directory once empty
                        let _ = std::fs::remove_dir(d.path().join(dir.parent().and_then(|p| p.file_name()).unwrap_or_default()));
                        let _ = std::fs::remove_dir(d.path());
                    }
                }
            }
        }
    }
}

fn batch(fields: Vec<Field>, cols: Vec<ArrayRef>) -> anyhow::Result<RecordBatch> {
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn jobs(s: &AppStore) -> anyhow::Result<RecordBatch> {
    let mut id = Int64Builder::new();
    let mut status = StringBuilder::new();
    let mut sub = Int64Builder::new();
    let mut comp = Int64Builder::new();
    let mut sql = Int64Builder::new();
    let mut stage_ids = ListBuilder::new(Int64Builder::new());
    let mut group = StringBuilder::new();
    let mut desc = StringBuilder::new();
    let mut name = StringBuilder::new();
    let (mut nt, mut na, mut nc, mut nf) = (Int32Builder::new(), Int32Builder::new(), Int32Builder::new(), Int32Builder::new());
    for j in s.jobs.values() {
        let i = &j.info;
        id.append_value(i.job_id as i64);
        status.append_value(job_status(i.status));
        sub.append_option(i.submission_time);
        comp.append_option(i.completion_time);
        sql.append_option(j.sql_execution_id);
        for x in &i.stage_ids {
            stage_ids.values().append_value(*x as i64);
        }
        stage_ids.append(true);
        group.append_option(i.job_group.as_deref());
        desc.append_option(i.description.as_deref());
        name.append_value(&i.name);
        nt.append_value(i.num_tasks);
        na.append_value(i.num_active_tasks);
        nc.append_value(i.num_completed_tasks);
        nf.append_value(i.num_failed_tasks);
    }
    batch(
        vec![
            col!("job_id", DataType::Int64, false),
            col!("status", DataType::Utf8, false),
            col!("submission_time_ms", DataType::Int64, true),
            col!("completion_time_ms", DataType::Int64, true),
            col!("sql_execution_id", DataType::Int64, true),
            col!("stage_ids", list_i64(), true),
            col!("job_group", DataType::Utf8, true),
            col!("description", DataType::Utf8, true),
            col!("name", DataType::Utf8, false),
            col!("num_tasks", DataType::Int32, false),
            col!("num_active_tasks", DataType::Int32, false),
            col!("num_completed_tasks", DataType::Int32, false),
            col!("num_failed_tasks", DataType::Int32, false),
        ],
        vec![
            Arc::new(id.finish()),
            Arc::new(status.finish()),
            Arc::new(sub.finish()),
            Arc::new(comp.finish()),
            Arc::new(sql.finish()),
            Arc::new(stage_ids.finish()),
            Arc::new(group.finish()),
            Arc::new(desc.finish()),
            Arc::new(name.finish()),
            Arc::new(nt.finish()),
            Arc::new(na.finish()),
            Arc::new(nc.finish()),
            Arc::new(nf.finish()),
        ],
    )
}

fn stages(s: &AppStore) -> anyhow::Result<RecordBatch> {
    let mut b_id = Int64Builder::new();
    let mut b_att = Int32Builder::new();
    let mut b_name = StringBuilder::new();
    let mut b_status = StringBuilder::new();
    let mut b_nt = Int32Builder::new();
    let mut b_nf = Int32Builder::new();
    let mut b_parents = ListBuilder::new(Int64Builder::new());
    let mut b_sub = Int64Builder::new();
    let mut b_first = Int64Builder::new();
    let mut b_comp = Int64Builder::new();
    let mut b_fail = StringBuilder::new();
    let mut ints: Vec<Int64Builder> = (0..13).map(|_| Int64Builder::new()).collect();
    for st in s.stages.values() {
        let i = &st.info;
        b_id.append_value(i.stage_id as i64);
        b_att.append_value(i.attempt_id);
        b_name.append_value(&i.name);
        b_status.append_value(format!("{:?}", i.status).to_ascii_uppercase());
        b_nt.append_value(i.num_tasks);
        b_nf.append_value(i.num_failed_tasks);
        for p in s.stage_parents.get(&i.stage_id).into_iter().flatten() {
            b_parents.values().append_value(*p as i64);
        }
        b_parents.append(true);
        b_sub.append_option(i.submission_time);
        b_first.append_option(i.first_task_launched_time);
        b_comp.append_option(i.completion_time);
        b_fail.append_option(i.failure_reason.as_deref());
        let m = &i.metrics;
        let v = [
            m.executor_run_time,
            m.executor_cpu_time,
            m.jvm_gc_time,
            m.memory_bytes_spilled,
            m.disk_bytes_spilled,
            m.input_bytes_read,
            m.input_records_read,
            m.output_bytes_written,
            m.output_records_written,
            m.shuffle_remote_bytes_read + m.shuffle_local_bytes_read,
            m.shuffle_records_read,
            m.shuffle_bytes_written,
            m.shuffle_records_written,
        ];
        for (b, x) in ints.iter_mut().zip(v) {
            b.append_value(x);
        }
    }
    let names = [
        "executor_run_time_ms",
        "executor_cpu_time_ns",
        "jvm_gc_time_ms",
        "memory_bytes_spilled",
        "disk_bytes_spilled",
        "input_bytes",
        "input_records",
        "output_bytes",
        "output_records",
        "shuffle_read_bytes",
        "shuffle_read_records",
        "shuffle_write_bytes",
        "shuffle_write_records",
    ];
    let mut fields = vec![
        col!("stage_id", DataType::Int64, false),
        col!("attempt_id", DataType::Int32, false),
        col!("name", DataType::Utf8, false),
        col!("status", DataType::Utf8, false),
        col!("num_tasks", DataType::Int32, false),
        col!("num_failed_tasks", DataType::Int32, false),
        col!("parent_ids", list_i64(), true),
        col!("submission_time_ms", DataType::Int64, true),
        col!("first_task_launched_time_ms", DataType::Int64, true),
        col!("completion_time_ms", DataType::Int64, true),
        col!("failure_reason", DataType::Utf8, true),
    ];
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(b_id.finish()),
        Arc::new(b_att.finish()),
        Arc::new(b_name.finish()),
        Arc::new(b_status.finish()),
        Arc::new(b_nt.finish()),
        Arc::new(b_nf.finish()),
        Arc::new(b_parents.finish()),
        Arc::new(b_sub.finish()),
        Arc::new(b_first.finish()),
        Arc::new(b_comp.finish()),
        Arc::new(b_fail.finish()),
    ];
    for (n, mut b) in names.iter().zip(ints) {
        fields.push(col!(*n, DataType::Int64, false));
        cols.push(Arc::new(b.finish()));
    }
    batch(fields, cols)
}

fn write_parquet_table(
    root: &Path,
    name: &str,
    start_ms: i64,
    app_id: &str,
    attempt: Option<&str>,
    mut batches: impl Iterator<Item = anyhow::Result<RecordBatch>>,
) -> anyhow::Result<()> {
    let Some(first) = batches.next() else {
        return Ok(());
    };
    let first = first?;
    let d = app_dir(root, name, start_ms, app_id, attempt);
    std::fs::create_dir_all(&d)?;
    let tmp = d.join(".data.parquet.tmp");
    let f = std::fs::File::create(&tmp)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_dictionary_enabled(true)
        .set_max_row_group_row_count(Some(TASK_BATCH_ROWS))
        .build();
    let mut w = ArrowWriter::try_new(f, first.schema(), Some(props))?;
    w.write(&first)?;
    drop(first);
    for batch in batches {
        w.write(&batch?)?;
    }
    w.close()?;
    std::fs::rename(&tmp, d.join("data.parquet"))?;
    Ok(())
}

fn tasks(s: &AppStore) -> anyhow::Result<RecordBatch> {
    let mut ts: Vec<&TaskDataWrapper> = s.tasks.values().collect();
    ts.sort_by_key(|t| (t.stage_id, t.stage_attempt_id, t.task_id));
    tasks_batch(&ts)
}

fn tasks_batch(ts: &[&TaskDataWrapper]) -> anyhow::Result<RecordBatch> {
    let mut task_id = Int64Builder::with_capacity(ts.len());
    let mut index = Int32Builder::with_capacity(ts.len());
    let mut attempt = Int32Builder::with_capacity(ts.len());
    let mut stage = Int64Builder::with_capacity(ts.len());
    let mut stage_att = Int32Builder::with_capacity(ts.len());
    let mut exec = StringBuilder::new();
    let mut host = StringBuilder::new();
    let mut locality = StringBuilder::new();
    let mut spec = BooleanBuilder::new();
    let mut status = StringBuilder::new();
    let mut launch = Int64Builder::new();
    let mut finish = Int64Builder::new();
    let mut dur = Int64Builder::new();
    let mut err = StringBuilder::new();
    const N: usize = 19;
    let mut ints: Vec<Int64Builder> = (0..N).map(|_| Int64Builder::with_capacity(ts.len())).collect();
    for &t in ts {
        task_id.append_value(t.task_id);
        index.append_value(t.index);
        attempt.append_value(t.attempt);
        stage.append_value(t.stage_id as i64);
        stage_att.append_value(t.stage_attempt_id);
        exec.append_value(&t.executor_id);
        host.append_value(&t.host);
        locality.append_value(&t.task_locality);
        spec.append_value(t.speculative);
        status.append_value(&t.status);
        launch.append_value(t.launch_time);
        let finished = t.status != "RUNNING";
        finish.append_option(finished.then_some(t.launch_time + t.duration));
        dur.append_option(finished.then_some(t.duration));
        err.append_option(t.error_message.as_deref());
        match t.api_metrics() {
            Some(m) => {
                let v = [
                    m.executor_deserialize_time,
                    m.executor_run_time,
                    m.executor_cpu_time,
                    m.result_serialization_time,
                    m.jvm_gc_time,
                    m.result_size,
                    m.memory_bytes_spilled,
                    m.disk_bytes_spilled,
                    m.peak_execution_memory,
                    m.input_bytes_read,
                    m.input_records_read,
                    m.output_bytes_written,
                    m.output_records_written,
                    m.shuffle_remote_bytes_read,
                    m.shuffle_local_bytes_read,
                    m.shuffle_fetch_wait_time,
                    m.shuffle_records_read,
                    m.shuffle_bytes_written,
                    m.shuffle_write_time,
                ];
                for (b, x) in ints.iter_mut().zip(v) {
                    b.append_value(x);
                }
            }
            None => {
                for b in ints.iter_mut() {
                    b.append_null();
                }
            }
        }
    }
    let names: [&str; N] = [
        "executor_deserialize_time_ms",
        "executor_run_time_ms",
        "executor_cpu_time_ns",
        "result_serialization_time_ms",
        "jvm_gc_time_ms",
        "result_size_bytes",
        "memory_bytes_spilled",
        "disk_bytes_spilled",
        "peak_execution_memory_bytes",
        "input_bytes",
        "input_records",
        "output_bytes",
        "output_records",
        "shuffle_remote_bytes_read",
        "shuffle_local_bytes_read",
        "shuffle_fetch_wait_time_ms",
        "shuffle_records_read",
        "shuffle_bytes_written",
        "shuffle_write_time_ns",
    ];
    let mut fields = vec![
        col!("task_id", DataType::Int64, false),
        col!("index", DataType::Int32, false),
        col!("attempt", DataType::Int32, false),
        col!("stage_id", DataType::Int64, false),
        col!("stage_attempt_id", DataType::Int32, false),
        col!("executor_id", DataType::Utf8, false),
        col!("host", DataType::Utf8, false),
        col!("locality", DataType::Utf8, false),
        col!("speculative", DataType::Boolean, false),
        col!("status", DataType::Utf8, false),
        col!("launch_time_ms", DataType::Int64, false),
        col!("finish_time_ms", DataType::Int64, true),
        col!("duration_ms", DataType::Int64, true),
        col!("error_message", DataType::Utf8, true),
    ];
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(task_id.finish()),
        Arc::new(index.finish()),
        Arc::new(attempt.finish()),
        Arc::new(stage.finish()),
        Arc::new(stage_att.finish()),
        Arc::new(exec.finish()),
        Arc::new(host.finish()),
        Arc::new(locality.finish()),
        Arc::new(spec.finish()),
        Arc::new(status.finish()),
        Arc::new(launch.finish()),
        Arc::new(finish.finish()),
        Arc::new(dur.finish()),
        Arc::new(err.finish()),
    ];
    for (n, mut b) in names.iter().zip(ints) {
        fields.push(col!(*n, DataType::Int64, true));
        cols.push(Arc::new(b.finish()));
    }
    batch(fields, cols)
}

fn executors(s: &AppStore) -> anyhow::Result<RecordBatch> {
    let mut id = StringBuilder::new();
    let mut host = StringBuilder::new();
    let mut active = BooleanBuilder::new();
    let mut cores = Int32Builder::new();
    let mut maxmem = Int64Builder::new();
    let mut add = Int64Builder::new();
    let mut rem = Int64Builder::new();
    let mut reason = StringBuilder::new();
    let mut heap = Int64Builder::new();
    let mut offheap = Int64Builder::new();
    let mut tasks = Int32Builder::new();
    let mut failed = Int32Builder::new();
    let mut dur = Int64Builder::new();
    let mut gc = Int64Builder::new();
    let mut stdout = StringBuilder::new();
    let mut stderr = StringBuilder::new();
    for e in s.executors.values() {
        id.append_value(&e.id);
        host.append_value(e.host_port.rsplit_once(':').map(|x| x.0).unwrap_or(&e.host_port));
        active.append_value(e.is_active);
        cores.append_value(e.total_cores);
        maxmem.append_value(e.max_memory);
        add.append_value(e.add_time);
        rem.append_option(e.remove_time);
        reason.append_option(e.remove_reason.as_deref());
        let pk = e.peak_memory_metrics.as_ref();
        heap.append_option(pk.map(|m| m.get("JVMHeapMemory")));
        offheap.append_option(pk.map(|m| m.get("JVMOffHeapMemory")));
        tasks.append_value(e.total_tasks);
        failed.append_value(e.failed_tasks);
        dur.append_value(e.total_duration);
        gc.append_value(e.total_gc_time);
        stdout.append_option(e.executor_logs.get(&"stdout".to_string()).map(|s| s.as_str()));
        stderr.append_option(e.executor_logs.get(&"stderr".to_string()).map(|s| s.as_str()));
    }
    batch(
        vec![
            col!("executor_id", DataType::Utf8, false),
            col!("host", DataType::Utf8, true),
            col!("is_active", DataType::Boolean, false),
            col!("total_cores", DataType::Int32, false),
            col!("max_memory_bytes", DataType::Int64, false),
            col!("add_time_ms", DataType::Int64, false),
            col!("remove_time_ms", DataType::Int64, true),
            col!("remove_reason", DataType::Utf8, true),
            col!("peak_jvm_heap_bytes", DataType::Int64, true),
            col!("peak_off_heap_bytes", DataType::Int64, true),
            col!("total_tasks", DataType::Int32, false),
            col!("failed_tasks", DataType::Int32, false),
            col!("total_task_duration_ms", DataType::Int64, false),
            col!("total_gc_time_ms", DataType::Int64, false),
            col!("stdout_url", DataType::Utf8, true),
            col!("stderr_url", DataType::Utf8, true),
        ],
        vec![
            Arc::new(id.finish()),
            Arc::new(host.finish()),
            Arc::new(active.finish()),
            Arc::new(cores.finish()),
            Arc::new(maxmem.finish()),
            Arc::new(add.finish()),
            Arc::new(rem.finish()),
            Arc::new(reason.finish()),
            Arc::new(heap.finish()),
            Arc::new(offheap.finish()),
            Arc::new(tasks.finish()),
            Arc::new(failed.finish()),
            Arc::new(dur.finish()),
            Arc::new(gc.finish()),
            Arc::new(stdout.finish()),
            Arc::new(stderr.finish()),
        ],
    )
}

fn sql_executions(s: &AppStore, x: &SqlExtras) -> anyhow::Result<RecordBatch> {
    let mut id = Int64Builder::new();
    let mut status = StringBuilder::new();
    let mut desc = StringBuilder::new();
    let mut sub = Int64Builder::new();
    let mut comp = Int64Builder::new();
    let mut dur = Int64Builder::new();
    let mut plan = StringBuilder::new();
    let mut read = ListBuilder::new(StringBuilder::new());
    let mut written = ListBuilder::new(StringBuilder::new());
    let mut err = StringBuilder::new();
    for e in s.sql_executions.values() {
        id.append_value(e.execution_id);
        let st = if e.completion_time.is_none() {
            "RUNNING"
        } else if e.error_message.is_some() || e.jobs.entries.iter().any(|(_, j)| *j == JobStatus::Failed) {
            "FAILED"
        } else {
            "COMPLETED"
        };
        status.append_value(st);
        desc.append_option(e.description.as_deref());
        sub.append_value(e.submission_time);
        comp.append_option(e.completion_time);
        dur.append_option(e.completion_time.map(|c| c - e.submission_time));
        plan.append_option(e.physical_plan_description.as_deref());
        let (r, w) = x.tables.get(&e.execution_id).cloned().unwrap_or_default();
        for t in r {
            read.values().append_value(t);
        }
        read.append(true);
        for t in w {
            written.values().append_value(t);
        }
        written.append(true);
        err.append_option(e.error_message.as_deref());
    }
    batch(
        vec![
            col!("execution_id", DataType::Int64, false),
            col!("status", DataType::Utf8, false),
            col!("description", DataType::Utf8, true),
            col!("submission_time_ms", DataType::Int64, false),
            col!("completion_time_ms", DataType::Int64, true),
            col!("duration_ms", DataType::Int64, true),
            col!("physical_plan", DataType::Utf8, true),
            col!("tables_read", list_utf8(), true),
            col!("tables_written", list_utf8(), true),
            col!("error_message", DataType::Utf8, true),
        ],
        vec![
            Arc::new(id.finish()),
            Arc::new(status.finish()),
            Arc::new(desc.finish()),
            Arc::new(sub.finish()),
            Arc::new(comp.finish()),
            Arc::new(dur.finish()),
            Arc::new(plan.finish()),
            Arc::new(read.finish()),
            Arc::new(written.finish()),
            Arc::new(err.finish()),
        ],
    )
}

fn sql_plan_nodes(x: &SqlExtras) -> anyhow::Result<RecordBatch> {
    let mut e = Int64Builder::new();
    let mut n = Int32Builder::new();
    let mut p = Int32Builder::new();
    let mut name = StringBuilder::new();
    let mut ss = StringBuilder::new();
    let mut mj = StringBuilder::new();
    for (eid, nid, parent, nm, s, m) in &x.nodes {
        e.append_value(*eid);
        n.append_value(*nid as i32);
        p.append_option(parent.map(|v| v as i32));
        name.append_value(nm);
        ss.append_value(s);
        mj.append_value(m);
    }
    batch(
        vec![
            col!("execution_id", DataType::Int64, false),
            col!("node_id", DataType::Int32, false),
            col!("parent_node_id", DataType::Int32, true),
            col!("node_name", DataType::Utf8, false),
            col!("simple_string", DataType::Utf8, true),
            col!("metrics_json", DataType::Utf8, true),
        ],
        vec![Arc::new(e.finish()), Arc::new(n.finish()), Arc::new(p.finish()), Arc::new(name.finish()), Arc::new(ss.finish()), Arc::new(mj.finish())],
    )
}

fn environment(s: &AppStore, redact: &ember_core::redact::Redactor) -> anyhow::Result<RecordBatch> {
    let mut cat = StringBuilder::new();
    let mut key = StringBuilder::new();
    let mut val = StringBuilder::new();
    if let Some(env) = &s.environment {
        let groups: [(&str, &Vec<(String, String)>); 5] = [
            ("spark", &env.spark_properties),
            ("hadoop", &env.hadoop_properties),
            ("system", &env.system_properties),
            ("metrics", &env.metrics_properties),
            ("classpath", &env.classpath_entries),
        ];
        for (c, kv) in groups {
            for (k, v) in kv {
                cat.append_value(c);
                key.append_value(k);
                val.append_value(redact.value(k, v));
            }
        }
        for (k, v) in [("Java Version", &env.java_version), ("Java Home", &env.java_home), ("Scala Version", &env.scala_version)] {
            if let Some(v) = v {
                cat.append_value("jvm");
                key.append_value(k);
                val.append_value(v);
            }
        }
    }
    let _ = Float64Builder::new();
    batch(
        vec![col!("category", DataType::Utf8, false), col!("key", DataType::Utf8, false), col!("value", DataType::Utf8, true)],
        vec![Arc::new(cat.finish()), Arc::new(key.finish()), Arc::new(val.finish())],
    )
}
