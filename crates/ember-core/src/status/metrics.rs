//! Task and executor metric arithmetic (port of `LiveEntityHelpers` and
//! `ExecutorMetrics`).

use crate::events::EventTaskMetrics;

pub const NUM_EXECUTOR_METRICS: usize = 23;

/// `ExecutorMetricType.metricToOffset` order.
pub const EXECUTOR_METRIC_NAMES: [&str; NUM_EXECUTOR_METRICS] = [
    "JVMHeapMemory",
    "JVMOffHeapMemory",
    "OnHeapExecutionMemory",
    "OffHeapExecutionMemory",
    "OnHeapStorageMemory",
    "OffHeapStorageMemory",
    "OnHeapUnifiedMemory",
    "OffHeapUnifiedMemory",
    "DirectPoolMemory",
    "MappedPoolMemory",
    "ProcessTreeJVMVMemory",
    "ProcessTreeJVMRSSMemory",
    "ProcessTreePythonVMemory",
    "ProcessTreePythonRSSMemory",
    "ProcessTreeOtherVMemory",
    "ProcessTreeOtherRSSMemory",
    "MinorGCCount",
    "MinorGCTime",
    "MajorGCCount",
    "MajorGCTime",
    "TotalGCTime",
    "ConcurrentGCCount",
    "ConcurrentGCTime",
];

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ExecutorMetrics {
    pub values: [i64; NUM_EXECUTOR_METRICS],
}

impl Default for ExecutorMetrics {
    fn default() -> Self {
        let mut values = [0i64; NUM_EXECUTOR_METRICS];
        values[0] = -1;
        ExecutorMetrics { values }
    }
}

impl ExecutorMetrics {
    pub fn from_values(values: [i64; NUM_EXECUTOR_METRICS]) -> Self {
        ExecutorMetrics { values }
    }
    pub fn is_set(&self) -> bool {
        self.values[0] > -1
    }
    pub fn compare_and_update_peak_values(&mut self, other: &ExecutorMetrics) -> bool {
        let mut updated = false;
        for i in 0..NUM_EXECUTOR_METRICS {
            if other.values[i] > self.values[i] {
                updated = true;
                self.values[i] = other.values[i];
            }
        }
        updated
    }
    pub fn get(&self, name: &str) -> i64 {
        EXECUTOR_METRIC_NAMES.iter().position(|n| *n == name).map(|i| self.values[i]).unwrap_or(0)
    }
}

/// `v1.TaskMetrics` flattened, in `LiveEntityHelpers.createMetrics` parameter order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct TaskMetrics {
    pub executor_deserialize_time: i64,
    pub executor_deserialize_cpu_time: i64,
    pub executor_run_time: i64,
    pub executor_cpu_time: i64,
    pub result_size: i64,
    pub jvm_gc_time: i64,
    pub result_serialization_time: i64,
    pub memory_bytes_spilled: i64,
    pub disk_bytes_spilled: i64,
    pub peak_execution_memory: i64,
    pub input_bytes_read: i64,
    pub input_records_read: i64,
    pub output_bytes_written: i64,
    pub output_records_written: i64,
    pub shuffle_remote_blocks_fetched: i64,
    pub shuffle_local_blocks_fetched: i64,
    pub shuffle_fetch_wait_time: i64,
    pub shuffle_remote_bytes_read: i64,
    pub shuffle_remote_bytes_read_to_disk: i64,
    pub shuffle_local_bytes_read: i64,
    pub shuffle_records_read: i64,
    pub shuffle_corrupt_merged_block_chunks: i64,
    pub shuffle_merged_fetch_fallback_count: i64,
    pub shuffle_merged_remote_blocks_fetched: i64,
    pub shuffle_merged_local_blocks_fetched: i64,
    pub shuffle_merged_remote_chunks_fetched: i64,
    pub shuffle_merged_local_chunks_fetched: i64,
    pub shuffle_merged_remote_bytes_read: i64,
    pub shuffle_merged_local_bytes_read: i64,
    pub shuffle_remote_reqs_duration: i64,
    pub shuffle_merged_remote_reqs_duration: i64,
    pub shuffle_bytes_written: i64,
    pub shuffle_write_time: i64,
    pub shuffle_records_written: i64,
}

impl TaskMetrics {
    pub fn as_array(&self) -> [i64; 34] {
        [
            self.executor_deserialize_time,
            self.executor_deserialize_cpu_time,
            self.executor_run_time,
            self.executor_cpu_time,
            self.result_size,
            self.jvm_gc_time,
            self.result_serialization_time,
            self.memory_bytes_spilled,
            self.disk_bytes_spilled,
            self.peak_execution_memory,
            self.input_bytes_read,
            self.input_records_read,
            self.output_bytes_written,
            self.output_records_written,
            self.shuffle_remote_blocks_fetched,
            self.shuffle_local_blocks_fetched,
            self.shuffle_fetch_wait_time,
            self.shuffle_remote_bytes_read,
            self.shuffle_remote_bytes_read_to_disk,
            self.shuffle_local_bytes_read,
            self.shuffle_records_read,
            self.shuffle_corrupt_merged_block_chunks,
            self.shuffle_merged_fetch_fallback_count,
            self.shuffle_merged_remote_blocks_fetched,
            self.shuffle_merged_local_blocks_fetched,
            self.shuffle_merged_remote_chunks_fetched,
            self.shuffle_merged_local_chunks_fetched,
            self.shuffle_merged_remote_bytes_read,
            self.shuffle_merged_local_bytes_read,
            self.shuffle_remote_reqs_duration,
            self.shuffle_merged_remote_reqs_duration,
            self.shuffle_bytes_written,
            self.shuffle_write_time,
            self.shuffle_records_written,
        ]
    }

    /// `createMetrics(a0, a1, ...)` positional constructor.
    pub fn from_array(a: [i64; 34]) -> Self {
        TaskMetrics {
            executor_deserialize_time: a[0],
            executor_deserialize_cpu_time: a[1],
            executor_run_time: a[2],
            executor_cpu_time: a[3],
            result_size: a[4],
            jvm_gc_time: a[5],
            result_serialization_time: a[6],
            memory_bytes_spilled: a[7],
            disk_bytes_spilled: a[8],
            peak_execution_memory: a[9],
            input_bytes_read: a[10],
            input_records_read: a[11],
            output_bytes_written: a[12],
            output_records_written: a[13],
            shuffle_remote_blocks_fetched: a[14],
            shuffle_local_blocks_fetched: a[15],
            shuffle_fetch_wait_time: a[16],
            shuffle_remote_bytes_read: a[17],
            shuffle_remote_bytes_read_to_disk: a[18],
            shuffle_local_bytes_read: a[19],
            shuffle_records_read: a[20],
            shuffle_corrupt_merged_block_chunks: a[21],
            shuffle_merged_fetch_fallback_count: a[22],
            shuffle_merged_remote_blocks_fetched: a[23],
            shuffle_merged_local_blocks_fetched: a[24],
            shuffle_merged_remote_chunks_fetched: a[25],
            shuffle_merged_local_chunks_fetched: a[26],
            shuffle_merged_remote_bytes_read: a[27],
            shuffle_merged_local_bytes_read: a[28],
            shuffle_remote_reqs_duration: a[29],
            shuffle_merged_remote_reqs_duration: a[30],
            shuffle_bytes_written: a[31],
            shuffle_write_time: a[32],
            shuffle_records_written: a[33],
        }
    }

    pub fn filled(default: i64) -> Self {
        Self::from_array([default; 34])
    }

    pub fn from_event(m: &EventTaskMetrics) -> Self {
        Self::from_array([
            m.executor_deserialize_time,
            m.executor_deserialize_cpu_time,
            m.executor_run_time,
            m.executor_cpu_time,
            m.result_size,
            m.jvm_gc_time,
            m.result_serialization_time,
            m.memory_bytes_spilled,
            m.disk_bytes_spilled,
            m.peak_execution_memory,
            m.input_bytes_read,
            m.input_records_read,
            m.output_bytes_written,
            m.output_records_written,
            m.sr_remote_blocks_fetched,
            m.sr_local_blocks_fetched,
            m.sr_fetch_wait_time,
            m.sr_remote_bytes_read,
            m.sr_remote_bytes_read_to_disk,
            m.sr_local_bytes_read,
            m.sr_records_read,
            m.sp_corrupt_merged_block_chunks,
            m.sp_merged_fetch_fallback_count,
            m.sp_remote_merged_blocks_fetched,
            m.sp_local_merged_blocks_fetched,
            m.sp_remote_merged_chunks_fetched,
            m.sp_local_merged_chunks_fetched,
            m.sp_remote_merged_bytes_read,
            m.sp_local_merged_bytes_read,
            m.sr_remote_reqs_duration,
            m.sp_remote_merged_reqs_duration,
            m.sw_bytes_written,
            m.sw_write_time,
            m.sw_records_written,
        ])
    }

    fn combine(&self, other: &TaskMetrics, mult: i64) -> TaskMetrics {
        let a = self.as_array();
        let b = other.as_array();
        let mut r = [0i64; 34];
        for i in 0..34 {
            r[i] = a[i].wrapping_add(b[i].wrapping_mul(mult));
        }
        TaskMetrics::from_array(r)
    }
    pub fn add(&self, other: &TaskMetrics) -> TaskMetrics {
        self.combine(other, 1)
    }
    pub fn subtract(&self, other: &TaskMetrics) -> TaskMetrics {
        self.combine(other, -1)
    }

    /// `LiveEntityHelpers.makeNegative`. Spark passes the arguments to
    /// `createMetrics` in a different order than its parameters (SPARK bug kept
    /// for compatibility): output and shuffle-read slots receive push-based
    /// values and vice versa. Reproduced exactly.
    pub fn make_negative(&self) -> TaskMetrics {
        let n = |v: i64| v.wrapping_mul(-1).wrapping_sub(1);
        let m = self;
        TaskMetrics::from_array([
            n(m.executor_deserialize_time),
            n(m.executor_deserialize_cpu_time),
            n(m.executor_run_time),
            n(m.executor_cpu_time),
            n(m.result_size),
            n(m.jvm_gc_time),
            n(m.result_serialization_time),
            n(m.memory_bytes_spilled),
            n(m.disk_bytes_spilled),
            n(m.peak_execution_memory),
            n(m.input_bytes_read),
            n(m.input_records_read),
            n(m.shuffle_corrupt_merged_block_chunks),
            n(m.shuffle_merged_fetch_fallback_count),
            n(m.shuffle_merged_remote_blocks_fetched),
            n(m.shuffle_merged_local_blocks_fetched),
            n(m.shuffle_merged_remote_chunks_fetched),
            n(m.shuffle_merged_local_chunks_fetched),
            n(m.shuffle_merged_remote_bytes_read),
            n(m.shuffle_merged_local_bytes_read),
            n(m.shuffle_remote_reqs_duration),
            n(m.shuffle_merged_remote_reqs_duration),
            n(m.output_bytes_written),
            n(m.output_records_written),
            n(m.shuffle_remote_blocks_fetched),
            n(m.shuffle_local_blocks_fetched),
            n(m.shuffle_fetch_wait_time),
            n(m.shuffle_remote_bytes_read),
            n(m.shuffle_remote_bytes_read_to_disk),
            n(m.shuffle_local_bytes_read),
            n(m.shuffle_records_read),
            n(m.shuffle_bytes_written),
            n(m.shuffle_write_time),
            n(m.shuffle_records_written),
        ])
    }

    pub fn shuffle_read_bytes(&self) -> i64 {
        self.shuffle_local_bytes_read + self.shuffle_remote_bytes_read
    }
}
