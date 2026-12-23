//! Task events without a JSON tree.
//!
//! `SparkListenerTaskStart` and `SparkListenerTaskEnd` are over 95% of the
//! lines of a large log. They are read straight into their structs, with
//! strings borrowed from the line, and Spark's internal task metrics among
//! the accumulators skipped (nothing reads them there: the same numbers are
//! under "Task Metrics").
//!
//! This path is strict. Anything unusual (another type for a field, a
//! repeated key, a task that did not succeed) returns `None` and the line
//! goes through the general reader, which defines the semantics.

use std::borrow::Cow;
use std::fmt;

use serde::Deserialize;
use serde::de::{Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::{AccValue, AccumulableInfo, Event, EventTaskMetrics, TaskEndReason, TaskInfo};
use crate::status::metrics::{EXECUTOR_METRIC_NAMES, ExecutorMetrics, NUM_EXECUTOR_METRICS};

const START: &str = "{\"Event\":\"SparkListenerTaskStart\"";
const END: &str = "{\"Event\":\"SparkListenerTaskEnd\"";

pub(super) fn task_event(line: &str) -> Option<Event> {
    if line.starts_with(END) {
        let e: TaskEnd = sonic_rs::from_str(line).ok()?;
        if e.reason.reason.0 != "Success" {
            return None;
        }
        Some(Event::TaskEnd {
            stage_id: int(e.stage_id),
            stage_attempt_id: int(e.stage_attempt_id),
            reason: TaskEndReason::Success,
            info: e.info.into_info(),
            executor_metrics: ExecutorMetrics::from_values(e.executor_metrics.map(|p| p.0).unwrap_or([0; NUM_EXECUTOR_METRICS])),
            metrics: e.metrics.map(Metrics::into_event).unwrap_or_default(),
        })
    } else if line.starts_with(START) {
        let e: TaskStart = sonic_rs::from_str(line).ok()?;
        Some(Event::TaskStart { stage_id: int(e.stage_id), stage_attempt_id: int(e.stage_attempt_id), info: e.info.into_info() })
    } else {
        None
    }
}

/// A JSON number, as the general reader's `as_long` takes it.
#[derive(Clone, Copy, Default)]
struct Num(i64);

type N = Option<Num>;

fn long(n: N) -> i64 {
    n.unwrap_or_default().0
}
fn int(n: N) -> i32 {
    long(n) as i32
}

impl<'de> Deserialize<'de> for Num {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Num, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = Num;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a number")
            }
            fn visit_i64<E>(self, v: i64) -> Result<Num, E> {
                Ok(Num(v))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Num, E> {
                Ok(Num(i64::try_from(v).unwrap_or(v as f64 as i64)))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Num, E> {
                Ok(Num(v as i64))
            }
        }
        d.deserialize_any(V)
    }
}

/// A string, borrowed unless it holds an escape.
struct Text<'a>(Cow<'a, str>);

impl<'de: 'a, 'a> Deserialize<'de> for Text<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Text<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a string")
            }
            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Text<'de>, E> {
                Ok(Text(Cow::Borrowed(v)))
            }
            fn visit_str<E>(self, v: &str) -> Result<Text<'de>, E> {
                Ok(Text(Cow::Owned(v.to_string())))
            }
            fn visit_string<E>(self, v: String) -> Result<Text<'de>, E> {
                Ok(Text(Cow::Owned(v)))
            }
        }
        d.deserialize_str(V)
    }
}

/// An accumulator's update or value.
enum Raw<'a> {
    Int(i64),
    Float(f64),
    Str(Cow<'a, str>),
    Bool(bool),
    /// block status lists
    Tree,
}

impl<'de: 'a, 'a> Deserialize<'de> for Raw<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Raw<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an accumulator value")
            }
            fn visit_i64<E>(self, v: i64) -> Result<Raw<'de>, E> {
                Ok(Raw::Int(v))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Raw<'de>, E> {
                Ok(i64::try_from(v).map(Raw::Int).unwrap_or(Raw::Float(v as f64)))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Raw<'de>, E> {
                Ok(Raw::Float(v))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Raw<'de>, E> {
                Ok(Raw::Bool(v))
            }
            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Raw<'de>, E> {
                Ok(Raw::Str(Cow::Borrowed(v)))
            }
            fn visit_str<E>(self, v: &str) -> Result<Raw<'de>, E> {
                Ok(Raw::Str(Cow::Owned(v.to_string())))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Raw<'de>, A::Error> {
                while a.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Raw::Tree)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Raw<'de>, A::Error> {
                while a.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(Raw::Tree)
            }
        }
        d.deserialize_any(V)
    }
}

impl Raw<'_> {
    fn text(self) -> Option<String> {
        Some(match self {
            Raw::Int(i) => i.to_string(),
            Raw::Float(f) => crate::compat::javafmt::java_double_to_string(f),
            Raw::Str(s) => s.into_owned(),
            Raw::Bool(b) => b.to_string(),
            Raw::Tree => return None,
        })
    }

    /// The update of a SQL metric: only ever read as a number.
    fn sql_update(self) -> Option<AccValue> {
        match self {
            Raw::Int(i) => Some(AccValue::Long(i)),
            Raw::Str(s) => Some(match s.trim().parse() {
                Ok(i) => AccValue::Long(i),
                Err(_) => AccValue::Str(s.into_owned()),
            }),
            other => other.text().map(AccValue::Str),
        }
    }
}

#[derive(Deserialize)]
struct Acc<'a> {
    #[serde(rename = "ID", default)]
    id: N,
    #[serde(rename = "Name", borrow, default)]
    name: Option<Text<'a>>,
    #[serde(rename = "Update", borrow, default)]
    update: Option<Raw<'a>>,
    #[serde(rename = "Value", borrow, default)]
    value: Option<Raw<'a>>,
    #[serde(rename = "Internal", default)]
    internal: Option<bool>,
    #[serde(rename = "Count Failed Values", default)]
    count_failed_values: Option<bool>,
    #[serde(rename = "Metadata", borrow, default)]
    metadata: Option<Text<'a>>,
}

/// The accumulators somebody reads: SQL metrics (as numbers) and the user's.
#[derive(Default)]
struct Accs(Vec<AccumulableInfo>);

impl<'de> Deserialize<'de> for Accs {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Accs;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("accumulators")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Accs, A::Error> {
                use serde::de::Error;
                let odd = || A::Error::custom("unusual accumulator");
                let mut out = vec![];
                while let Some(a) = seq.next_element::<Acc>()? {
                    let sql = a.metadata.as_ref().is_some_and(|m| m.0 == "sql");
                    let internal = a.internal == Some(true);
                    let spark = a.name.as_ref().is_some_and(|n| n.0.starts_with("internal.metrics."));
                    if spark && internal && !sql {
                        continue;
                    }
                    if spark {
                        return Err(odd());
                    }
                    let id = long(a.id);
                    let info = if sql {
                        // name, value and flags are for display only, and SQL
                        // metrics are never displayed as task accumulators
                        AccumulableInfo {
                            id,
                            name: None,
                            update: a.update.map(|u| u.sql_update().ok_or_else(odd)).transpose()?,
                            value: None,
                            internal,
                            count_failed_values: a.count_failed_values == Some(true),
                            metadata: a.metadata.map(|m| m.0.into_owned()),
                        }
                    } else {
                        let text = |v: Option<Raw>| v.map(|v| v.text().map(AccValue::Str).ok_or_else(odd)).transpose();
                        AccumulableInfo {
                            id,
                            name: a.name.map(|n| n.0.into_owned()),
                            update: text(a.update)?,
                            value: text(a.value)?,
                            internal,
                            count_failed_values: a.count_failed_values == Some(true),
                            metadata: a.metadata.map(|m| m.0.into_owned()),
                        }
                    };
                    out.push(info);
                }
                Ok(Accs(out))
            }
        }
        d.deserialize_seq(V)
    }
}

#[derive(Deserialize)]
struct Info<'a> {
    #[serde(rename = "Task ID", default)]
    task_id: N,
    #[serde(rename = "Index", default)]
    index: N,
    #[serde(rename = "Attempt", default)]
    attempt: N,
    #[serde(rename = "Partition ID", default)]
    partition_id: N,
    #[serde(rename = "Launch Time", default)]
    launch_time: N,
    #[serde(rename = "Executor ID", borrow)]
    executor_id: Text<'a>,
    #[serde(rename = "Host", borrow)]
    host: Text<'a>,
    #[serde(rename = "Locality", borrow)]
    locality: Text<'a>,
    #[serde(rename = "Speculative", default)]
    speculative: Option<bool>,
    #[serde(rename = "Getting Result Time", default)]
    getting_result_time: N,
    #[serde(rename = "Finish Time", default)]
    finish_time: N,
    #[serde(rename = "Failed", default)]
    failed: Option<bool>,
    #[serde(rename = "Killed", default)]
    killed: Option<bool>,
    #[serde(rename = "Accumulables", default)]
    accumulables: Option<Accs>,
}

impl Info<'_> {
    fn into_info(self) -> TaskInfo {
        TaskInfo {
            task_id: long(self.task_id),
            index: int(self.index),
            attempt: self.attempt.map_or(1, |n| n.0 as i32),
            partition_id: self.partition_id.map_or(-1, |n| n.0 as i32),
            launch_time: long(self.launch_time),
            executor_id: self.executor_id.0.into_owned(),
            host: self.host.0.into_owned(),
            locality: self.locality.0.into_owned(),
            speculative: self.speculative == Some(true),
            getting_result_time: long(self.getting_result_time),
            finish_time: long(self.finish_time),
            failed: self.failed == Some(true),
            killed: self.killed == Some(true),
            accumulables: self.accumulables.unwrap_or_default().0,
        }
    }
}

#[derive(Deserialize)]
struct TaskStart<'a> {
    #[serde(rename = "Stage ID", default)]
    stage_id: N,
    #[serde(rename = "Stage Attempt ID", default)]
    stage_attempt_id: N,
    #[serde(rename = "Task Info", borrow)]
    info: Info<'a>,
}

#[derive(Deserialize)]
struct Reason<'a> {
    #[serde(rename = "Reason", borrow)]
    reason: Text<'a>,
}

#[derive(Deserialize)]
struct TaskEnd<'a> {
    #[serde(rename = "Stage ID", default)]
    stage_id: N,
    #[serde(rename = "Stage Attempt ID", default)]
    stage_attempt_id: N,
    #[serde(rename = "Task End Reason", borrow)]
    reason: Reason<'a>,
    #[serde(rename = "Task Info", borrow)]
    info: Info<'a>,
    #[serde(rename = "Task Executor Metrics", default)]
    executor_metrics: Option<Peaks>,
    #[serde(rename = "Task Metrics", default)]
    metrics: Option<Metrics>,
}

struct Peaks([i64; NUM_EXECUTOR_METRICS]);

impl<'de> Deserialize<'de> for Peaks {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Peaks;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("executor metrics")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Peaks, A::Error> {
                let mut out = [0; NUM_EXECUTOR_METRICS];
                // Spark writes them in this order
                let mut next = 0;
                while let Some(k) = m.next_key::<Text>()? {
                    let at = match EXECUTOR_METRIC_NAMES.get(next) {
                        Some(n) if *n == k.0 => Some(next),
                        _ => EXECUTOR_METRIC_NAMES.iter().position(|n| *n == k.0),
                    };
                    match at {
                        Some(i) => {
                            out[i] = long(m.next_value::<N>()?);
                            next = i + 1;
                        }
                        None => {
                            m.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(Peaks(out))
            }
        }
        d.deserialize_map(V)
    }
}

#[derive(Deserialize)]
struct Metrics {
    #[serde(rename = "Executor Deserialize Time", default)]
    deserialize_time: N,
    #[serde(rename = "Executor Deserialize CPU Time", default)]
    deserialize_cpu_time: N,
    #[serde(rename = "Executor Run Time", default)]
    run_time: N,
    #[serde(rename = "Executor CPU Time", default)]
    cpu_time: N,
    #[serde(rename = "Peak Execution Memory", default)]
    peak_memory: N,
    #[serde(rename = "Result Size", default)]
    result_size: N,
    #[serde(rename = "JVM GC Time", default)]
    gc_time: N,
    #[serde(rename = "Result Serialization Time", default)]
    serialization_time: N,
    #[serde(rename = "Memory Bytes Spilled", default)]
    memory_spilled: N,
    #[serde(rename = "Disk Bytes Spilled", default)]
    disk_spilled: N,
    #[serde(rename = "Shuffle Read Metrics", default)]
    read: Option<ShuffleRead>,
    #[serde(rename = "Shuffle Write Metrics", default)]
    write: Option<ShuffleWrite>,
    #[serde(rename = "Input Metrics", default)]
    input: Option<Input>,
    #[serde(rename = "Output Metrics", default)]
    output: Option<Output>,
}

#[derive(Deserialize)]
struct ShuffleRead {
    #[serde(rename = "Remote Blocks Fetched", default)]
    remote_blocks: N,
    #[serde(rename = "Local Blocks Fetched", default)]
    local_blocks: N,
    #[serde(rename = "Fetch Wait Time", default)]
    wait: N,
    #[serde(rename = "Remote Bytes Read", default)]
    remote_bytes: N,
    #[serde(rename = "Remote Bytes Read To Disk", default)]
    remote_to_disk: N,
    #[serde(rename = "Local Bytes Read", default)]
    local_bytes: N,
    #[serde(rename = "Total Records Read", default)]
    records: N,
    #[serde(rename = "Remote Requests Duration", default)]
    requests: N,
    /// never written by Spark under the name it reads: see the general reader
    #[serde(rename = "Shuffle Push Read Metrics", default)]
    push: Option<Never>,
}

/// A field whose presence sends the line to the general reader.
struct Never;

impl<'de> Deserialize<'de> for Never {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom("handled by the general reader"))
    }
}

#[derive(Deserialize)]
struct ShuffleWrite {
    #[serde(rename = "Shuffle Bytes Written", default)]
    bytes: N,
    #[serde(rename = "Shuffle Write Time", default)]
    time: N,
    #[serde(rename = "Shuffle Records Written", default)]
    records: N,
}

#[derive(Deserialize)]
struct Input {
    #[serde(rename = "Bytes Read", default)]
    bytes: N,
    #[serde(rename = "Records Read", default)]
    records: N,
}

#[derive(Deserialize)]
struct Output {
    #[serde(rename = "Bytes Written", default)]
    bytes: N,
    #[serde(rename = "Records Written", default)]
    records: N,
}

impl Metrics {
    fn into_event(self) -> EventTaskMetrics {
        let mut m = EventTaskMetrics {
            executor_deserialize_time: long(self.deserialize_time),
            executor_deserialize_cpu_time: long(self.deserialize_cpu_time),
            executor_run_time: long(self.run_time),
            executor_cpu_time: long(self.cpu_time),
            peak_execution_memory: long(self.peak_memory),
            result_size: long(self.result_size),
            jvm_gc_time: long(self.gc_time),
            result_serialization_time: long(self.serialization_time),
            memory_bytes_spilled: long(self.memory_spilled),
            disk_bytes_spilled: long(self.disk_spilled),
            ..Default::default()
        };
        if let Some(r) = self.read {
            debug_assert!(r.push.is_none());
            m.sr_remote_blocks_fetched = int(r.remote_blocks) as i64;
            m.sr_local_blocks_fetched = int(r.local_blocks) as i64;
            m.sr_fetch_wait_time = long(r.wait);
            m.sr_remote_bytes_read = long(r.remote_bytes);
            m.sr_remote_bytes_read_to_disk = long(r.remote_to_disk);
            m.sr_local_bytes_read = long(r.local_bytes);
            m.sr_records_read = long(r.records);
            m.sr_remote_reqs_duration = long(r.requests);
        }
        if let Some(w) = self.write {
            m.sw_bytes_written = long(w.bytes);
            m.sw_write_time = long(w.time);
            m.sw_records_written = long(w.records);
        }
        if let Some(o) = self.output {
            m.output_bytes_written = long(o.bytes);
            m.output_records_written = long(o.records);
        }
        if let Some(i) = self.input {
            m.input_bytes_read = long(i.bytes);
            m.input_records_read = long(i.records);
        }
        m
    }
}
