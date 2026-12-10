//! Event logs on object storage via Apache OpenDAL.
//!
//! `spark.history.fs.logDirectory` keeps its Hadoop spelling, so an existing
//! `spark-defaults.conf` works unchanged:
//!
//! | URI | service | credentials |
//! |---|---|---|
//! | `s3a://bucket/prefix` (also `s3://`, `s3n://`) | S3 and compatibles | `spark.hadoop.fs.s3a.*`, then the AWS env/profile chain |
//! | `gs://bucket/prefix` | GCS | `GOOGLE_APPLICATION_CREDENTIALS`, `spark.hadoop.google.cloud.auth.service.account.json.keyfile` |
//! | `abfss://container@account.dfs.core.windows.net/prefix` (also `wasbs://`) | Azure Blob / ADLS Gen2 | `spark.hadoop.fs.azure.account.key.<host>`, then env |
//! | `hdfs://namenode:8020/path` | HDFS (feature `hdfs`, pure-Rust client) | none / simple auth |
//!
//! Any `ember.storage.<key>=<value>` property is passed to OpenDAL verbatim
//! and wins over the mapped Hadoop settings.

use std::collections::HashMap;
use std::io::{self, Read};
use std::sync::Arc;

use ember_core::config::Conf;
use ember_core::storage::{Entry, FsStore, LogStore};
use opendal::blocking;

pub struct ObjectStore {
    op: blocking::Operator,
    display: String,
    // keeps the runtime OpenDAL's async services run on alive
    _rt: Arc<tokio::runtime::Runtime>,
}

fn io_err(e: opendal::Error) -> io::Error {
    let kind = match e.kind() {
        opendal::ErrorKind::NotFound => io::ErrorKind::NotFound,
        opendal::ErrorKind::PermissionDenied => io::ErrorKind::PermissionDenied,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, e.to_string())
}

/// Scheme and options for OpenDAL, derived from a Hadoop-style URI.
pub fn opendal_config(uri: &str, conf: &Conf) -> anyhow::Result<(String, HashMap<String, String>)> {
    let (scheme, rest) = uri.split_once("://").ok_or_else(|| anyhow::anyhow!("not a URI: {uri}"))?;
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let root = format!("/{}", path.trim_end_matches('/'));
    let h = |k: &str| conf.get(&format!("spark.hadoop.{k}")).map(|s| s.to_string());
    let mut o: HashMap<String, String> = HashMap::new();
    o.insert("root".into(), root);
    let service = match scheme {
        "s3" | "s3a" | "s3n" => {
            o.insert("bucket".into(), authority.to_string());
            if let Some(ep) = h("fs.s3a.endpoint") {
                let ep = if ep.contains("://") { ep } else { format!("https://{ep}") };
                o.insert("endpoint".into(), ep);
            }
            if let Some(v) = h("fs.s3a.access.key") {
                o.insert("access_key_id".into(), v);
            }
            if let Some(v) = h("fs.s3a.secret.key") {
                o.insert("secret_access_key".into(), v);
            }
            if let Some(v) = h("fs.s3a.session.token") {
                o.insert("session_token".into(), v);
            }
            let region = h("fs.s3a.endpoint.region")
                .or_else(|| std::env::var("AWS_REGION").ok())
                .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
                .unwrap_or_else(|| "us-east-1".into());
            o.insert("region".into(), region);
            if h("fs.s3a.path.style.access").as_deref() == Some("false") {
                o.insert("enable_virtual_host_style".into(), "true".into());
            }
            "s3"
        }
        "gs" => {
            o.insert("bucket".into(), authority.to_string());
            if let Some(v) = h("google.cloud.auth.service.account.json.keyfile") {
                o.insert("credential_path".into(), v);
            }
            "gcs"
        }
        "abfs" | "abfss" | "wasb" | "wasbs" => {
            let (container, host) = authority
                .split_once('@')
                .ok_or_else(|| anyhow::anyhow!("expected container@account.<host> in {uri}"))?;
            let account = host.split('.').next().unwrap_or(host);
            o.insert("container".into(), container.to_string());
            o.insert("account_name".into(), account.to_string());
            o.insert("endpoint".into(), format!("https://{account}.blob.core.windows.net"));
            let key = h(&format!("fs.azure.account.key.{host}"))
                .or_else(|| h(&format!("fs.azure.account.key.{account}.blob.core.windows.net")));
            if let Some(k) = key {
                o.insert("account_key".into(), k);
            }
            "azblob"
        }
        "hdfs" => {
            o.insert("name_node".into(), format!("hdfs://{authority}"));
            "hdfs-native"
        }
        other => anyhow::bail!("unsupported log directory scheme '{other}' in {uri}"),
    };
    for (k, v) in conf.entries_with_prefix("ember.storage.") {
        o.insert(k, v);
    }
    Ok((service.to_string(), o))
}

impl ObjectStore {
    pub fn new(uri: &str, conf: &Conf) -> anyhow::Result<ObjectStore> {
        opendal::install_default();
        let (scheme, opts) = opendal_config(uri, conf)?;
        let rt = Arc::new(tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().thread_name("ember-io").build()?);
        let _g = rt.enter();
        let op = opendal::Operator::via_iter(scheme.as_str(), opts)?;
        let op = blocking::Operator::new(op)?;
        Ok(ObjectStore { op, display: uri.to_string(), _rt: rt })
    }

    fn entry(&self, path: &str, md: &opendal::Metadata) -> Entry {
        let p = path.trim_end_matches('/').to_string();
        let mtime_ms = md.last_modified().map(|t| t.into_inner().as_millisecond()).unwrap_or(0);
        Entry { path: p, is_dir: md.is_dir(), len: if md.is_dir() { 0 } else { md.content_length() }, mtime_ms }
    }
}

impl LogStore for ObjectStore {
    fn list(&self, dir: &str) -> io::Result<Vec<Entry>> {
        let prefix = if dir.is_empty() { String::new() } else { format!("{}/", dir.trim_end_matches('/')) };
        let mut out = vec![];
        for e in self.op.list(&prefix).map_err(io_err)? {
            if e.path() == prefix || e.path().is_empty() || e.path() == "/" {
                continue; // the directory itself
            }
            let md = e.metadata();
            let mut entry = self.entry(e.path(), md);
            // some services omit size/mtime in listings
            if !entry.is_dir && (entry.mtime_ms == 0 || (entry.len == 0 && md.content_length() == 0)) {
                if let Ok(full) = self.op.stat(e.path()) {
                    entry = self.entry(e.path(), &full);
                }
            }
            out.push(entry);
        }
        Ok(out)
    }

    fn stat(&self, path: &str) -> io::Result<Entry> {
        match self.op.stat(path) {
            Ok(md) => Ok(self.entry(path, &md)),
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => {
                // a "directory" on an object store is just a prefix
                let prefix = format!("{}/", path.trim_end_matches('/'));
                let children = self.op.list(&prefix).map_err(io_err)?;
                if children.iter().any(|c| c.path() != prefix) {
                    Ok(Entry { path: path.trim_end_matches('/').to_string(), is_dir: true, len: 0, mtime_ms: 0 })
                } else {
                    Err(io::Error::new(io::ErrorKind::NotFound, format!("{path} not found")))
                }
            }
            Err(e) => Err(io_err(e)),
        }
    }

    fn open_at(&self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let r = self.op.reader(path).map_err(io_err)?;
        Ok(Box::new(r.into_std_read(offset..).map_err(io_err)?))
    }

    fn display(&self) -> String {
        self.display.clone()
    }
}

/// Opens the log directory named by `spark.history.fs.logDirectory`.
pub fn open_log_store(conf: &Conf) -> anyhow::Result<Arc<dyn LogStore>> {
    let uri = conf.log_directory();
    if uri.starts_with("file:") || !uri.contains("://") {
        let p = uri.strip_prefix("file://").or_else(|| uri.strip_prefix("file:")).unwrap_or(&uri);
        return Ok(Arc::new(FsStore::new(p, uri.clone())));
    }
    Ok(Arc::new(ObjectStore::new(&uri, conf)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conf(kv: &[(&str, &str)]) -> Conf {
        let args: Vec<String> = kv.iter().flat_map(|(k, v)| ["--conf".to_string(), format!("{k}={v}")]).collect();
        Conf::load(&args).unwrap()
    }

    #[test]
    fn s3a_maps_hadoop_settings() {
        let c = conf(&[
            ("spark.hadoop.fs.s3a.endpoint", "minio:9000"),
            ("spark.hadoop.fs.s3a.access.key", "AK"),
            ("spark.hadoop.fs.s3a.secret.key", "SK"),
            ("ember.storage.region", "eu-west-1"),
        ]);
        let (s, o) = opendal_config("s3a://logs/spark/events/", &c).unwrap();
        assert_eq!(s, "s3");
        assert_eq!(o["bucket"], "logs");
        assert_eq!(o["root"], "/spark/events");
        assert_eq!(o["endpoint"], "https://minio:9000");
        assert_eq!(o["access_key_id"], "AK");
        assert_eq!(o["region"], "eu-west-1");
    }

    #[test]
    fn abfss_maps_account() {
        let c = conf(&[("spark.hadoop.fs.azure.account.key.acct.dfs.core.windows.net", "KEY")]);
        let (s, o) = opendal_config("abfss://events@acct.dfs.core.windows.net/spark", &c).unwrap();
        assert_eq!(s, "azblob");
        assert_eq!(o["container"], "events");
        assert_eq!(o["account_name"], "acct");
        assert_eq!(o["account_key"], "KEY");
        assert_eq!(o["endpoint"], "https://acct.blob.core.windows.net");
    }
}
