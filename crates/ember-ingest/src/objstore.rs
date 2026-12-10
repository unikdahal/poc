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

/// Scheme and options for OpenDAL, derived from a Hadoop-style URI and the
/// `spark.hadoop.*` settings Spark jobs already use to write the logs, so
/// the history server needs no second copy of the storage configuration.
/// `ember.storage.<opendal option>` overrides anything derived here.
///
/// Credentials not given explicitly come from each cloud's default chain:
/// environment, web identity (EKS IRSA, AKS/GKE workload identity), EKS Pod
/// Identity / ECS container credentials, profiles, instance metadata.
pub fn opendal_config(uri: &str, conf: &Conf) -> anyhow::Result<(String, HashMap<String, String>)> {
    let (scheme, rest) = uri.split_once("://").ok_or_else(|| anyhow::anyhow!("not a URI: {uri}"))?;
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    let root = format!("/{}", path.trim_end_matches('/'));
    let h = |k: &str| conf.get(&format!("spark.hadoop.{k}")).map(str::trim).filter(|s| !s.is_empty()).map(String::from);
    let mut o: HashMap<String, String> = HashMap::new();
    o.insert("root".into(), root);
    let service = match scheme {
        "s3" | "s3a" | "s3n" => {
            s3_options(authority, &h, &mut o);
            "s3"
        }
        "gs" => {
            o.insert("bucket".into(), authority.to_string());
            if let Some(v) = h("google.cloud.auth.service.account.json.keyfile") {
                o.insert("credential_path".into(), v);
            }
            "gcs"
        }
        // ABFS: the Data Lake Storage Gen2 API on the dfs endpoint
        "abfs" | "abfss" => {
            let (container, host) = azure_authority(authority, uri)?;
            o.insert("filesystem".into(), container.to_string());
            let tls = if scheme == "abfss" { "https" } else { "http" };
            o.insert("endpoint".into(), format!("{tls}://{host}"));
            azure_options(host, &h, &mut o);
            "azdls"
        }
        // WASB: the Blob API
        "wasb" | "wasbs" => {
            let (container, host) = azure_authority(authority, uri)?;
            o.insert("container".into(), container.to_string());
            let tls = if scheme == "wasbs" { "https" } else { "http" };
            o.insert("endpoint".into(), format!("{tls}://{host}"));
            azure_options(host, &h, &mut o);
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

/// S3A settings, with per-bucket overrides (`fs.s3a.bucket.<bucket>.<key>`)
/// as Hadoop resolves them.
fn s3_options(bucket: &str, h: &dyn Fn(&str) -> Option<String>, o: &mut HashMap<String, String>) {
    let s3 = |k: &str| h(&format!("fs.s3a.bucket.{bucket}.{k}")).or_else(|| h(&format!("fs.s3a.{k}")));
    o.insert("bucket".into(), bucket.to_string());
    let endpoint = s3("endpoint").map(|ep| {
        if ep.contains("://") {
            ep
        } else {
            let tls = s3("connection.ssl.enabled").is_none_or(|v| !v.eq_ignore_ascii_case("false"));
            format!("{}://{ep}", if tls { "https" } else { "http" })
        }
    });
    let custom_endpoint = endpoint.as_deref().is_some_and(|e| !e.contains(".amazonaws.com"));
    if let Some(ep) = &endpoint {
        o.insert("endpoint".into(), ep.clone());
    }
    for (hadoop, opendal) in [("access.key", "access_key_id"), ("secret.key", "secret_access_key"), ("session.token", "session_token")] {
        if let Some(v) = s3(hadoop) {
            o.insert(opendal.into(), v);
        }
    }
    let region = s3("endpoint.region")
        .or_else(|| endpoint.as_deref().and_then(region_of_endpoint))
        .or_else(|| std::env::var("AWS_REGION").ok())
        .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
        .unwrap_or_else(|| "us-east-1".into());
    o.insert("region".into(), region);
    // Hadoop defaults to virtual-hosted requests; S3-compatible stores behind
    // a custom endpoint (MinIO, Ceph) are usually path-style, so that is the
    // default there unless fs.s3a.path.style.access says otherwise
    let path_style = match s3("path.style.access") {
        Some(v) => v.eq_ignore_ascii_case("true"),
        None => custom_endpoint,
    };
    if !path_style {
        o.insert("enable_virtual_host_style".into(), "true".into());
    }
    let providers = s3("aws.credentials.provider").unwrap_or_default();
    if providers.contains("AnonymousAWSCredentialsProvider") {
        o.insert("skip_signature".into(), "true".into());
    }
    if providers.contains("AssumedRoleCredentialProvider") {
        if let Some(arn) = s3("assumed.role.arn") {
            o.insert("role_arn".into(), arn);
        }
        if let Some(n) = s3("assumed.role.session.name") {
            o.insert("role_session_name".into(), n);
        }
        if let Some(x) = s3("assumed.role.external.id") {
            o.insert("external_id".into(), x);
        }
        if let Some(d) = s3("assumed.role.session.duration").and_then(|d| ember_core::config::parse_duration(&d, "s")) {
            o.insert("assume_role_duration_seconds".into(), d.as_secs().to_string());
        }
    }
}

/// `s3.eu-west-1.amazonaws.com`, `s3-eu-west-1.amazonaws.com`, `bucket.s3.eu-west-1.amazonaws.com`
fn region_of_endpoint(ep: &str) -> Option<String> {
    let host = ep.split("://").last()?.split(['/', ':']).next()?;
    let labels: Vec<&str> = host.strip_suffix(".amazonaws.com")?.split('.').collect();
    let i = labels.iter().position(|l| *l == "s3" || l.starts_with("s3-"))?;
    let region = labels[i].strip_prefix("s3-").or_else(|| labels.get(i + 1).copied())?;
    (region.contains('-') && region != "external-1").then(|| region.to_string())
}

fn azure_authority<'a>(authority: &'a str, uri: &str) -> anyhow::Result<(&'a str, &'a str)> {
    authority.split_once('@').ok_or_else(|| anyhow::anyhow!("expected container@account.<host> in {uri}"))
}

/// ABFS authentication (`fs.azure.account.auth.type`, each key optionally
/// suffixed with the account host, as in Hadoop): SharedKey, OAuth with a
/// client secret, or a fixed SAS token. Managed and workload identity need
/// no settings: the default chain finds them.
fn azure_options(host: &str, h: &dyn Fn(&str) -> Option<String>, o: &mut HashMap<String, String>) {
    let account = host.split('.').next().unwrap_or(host);
    o.insert("account_name".into(), account.to_string());
    let az = |k: &str| h(&format!("{k}.{host}")).or_else(|| h(k));
    let key = az("fs.azure.account.key")
        .or_else(|| h(&format!("fs.azure.account.key.{account}.dfs.core.windows.net")))
        .or_else(|| h(&format!("fs.azure.account.key.{account}.blob.core.windows.net")));
    let auth = az("fs.azure.account.auth.type").unwrap_or_else(|| "SharedKey".into());
    match auth.to_ascii_lowercase().as_str() {
        "oauth" => {
            let provider = az("fs.azure.account.oauth.provider.type").unwrap_or_default();
            if provider.ends_with("ClientCredsTokenProvider") {
                if let Some(id) = az("fs.azure.account.oauth2.client.id") {
                    o.insert("client_id".into(), id);
                }
                if let Some(secret) = az("fs.azure.account.oauth2.client.secret") {
                    o.insert("client_secret".into(), secret);
                }
                // https://login.microsoftonline.com/<tenant>/oauth2/token
                if let Some(ep) = az("fs.azure.account.oauth2.client.endpoint") {
                    let (scheme, rest) = ep.split_once("://").unwrap_or(("https", ep.as_str()));
                    let mut parts = rest.split('/');
                    if let (Some(authority), Some(tenant)) = (parts.next(), parts.next()) {
                        o.insert("authority_host".into(), format!("{scheme}://{authority}"));
                        o.insert("tenant_id".into(), tenant.to_string());
                    }
                }
            }
            // MsiTokenProvider, WorkloadIdentityTokenProvider: the default chain
        }
        "sas" => {
            if let Some(t) = az("fs.azure.sas.fixed.token") {
                o.insert("sas_token".into(), t.trim_start_matches('?').to_string());
            }
        }
        _ => {
            if let Some(k) = key {
                o.insert("account_key".into(), k);
            }
        }
    }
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
            if !entry.is_dir && (entry.mtime_ms == 0 || (entry.len == 0 && md.content_length() == 0))
                && let Ok(full) = self.op.stat(e.path()) {
                    entry = self.entry(e.path(), &full);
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

    fn delete(&self, path: &str, is_dir: bool) -> io::Result<()> {
        if path.trim_matches('/').is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "refusing to delete the log directory itself"));
        }
        if is_dir {
            let dir = format!("{}/", path.trim_end_matches('/'));
            self.op.delete_options(&dir, opendal::options::DeleteOptions { recursive: true, ..Default::default() }).map_err(io_err)
        } else {
            self.op.delete(path).map_err(io_err)
        }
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
    fn s3a_addressing_and_roles() {
        // AWS: virtual-hosted, region from the endpoint
        let (_, o) = opendal_config("s3a://b/x", &conf(&[("spark.hadoop.fs.s3a.endpoint", "s3.eu-central-1.amazonaws.com")])).unwrap();
        assert_eq!(o.get("enable_virtual_host_style").map(String::as_str), Some("true"));
        assert_eq!(o["region"], "eu-central-1");
        // custom endpoint: path-style unless told otherwise; plain HTTP if TLS is off
        let (_, o) = opendal_config("s3a://b/x", &conf(&[("spark.hadoop.fs.s3a.endpoint", "minio:9000"), ("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")])).unwrap();
        assert!(!o.contains_key("enable_virtual_host_style"));
        assert_eq!(o["endpoint"], "http://minio:9000");
        let (_, o) = opendal_config("s3a://b/x", &conf(&[("spark.hadoop.fs.s3a.endpoint", "minio:9000"), ("spark.hadoop.fs.s3a.path.style.access", "false")])).unwrap();
        assert_eq!(o["enable_virtual_host_style"], "true");
        // per-bucket settings win
        let (_, o) = opendal_config(
            "s3a://logs/x",
            &conf(&[
                ("spark.hadoop.fs.s3a.access.key", "global"),
                ("spark.hadoop.fs.s3a.bucket.logs.access.key", "per-bucket"),
                ("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.auth.AssumedRoleCredentialProvider"),
                ("spark.hadoop.fs.s3a.assumed.role.arn", "arn:aws:iam::1:role/history"),
                ("spark.hadoop.fs.s3a.assumed.role.session.duration", "30m"),
            ]),
        )
        .unwrap();
        assert_eq!(o["access_key_id"], "per-bucket");
        assert_eq!(o["role_arn"], "arn:aws:iam::1:role/history");
        assert_eq!(o["assume_role_duration_seconds"], "1800");
        // IRSA / pod identity: nothing explicit, the default chain finds them
        let (_, o) = opendal_config("s3a://b/x", &conf(&[])).unwrap();
        assert!(!o.contains_key("access_key_id") && !o.contains_key("role_arn"));
        assert_eq!(region_of_endpoint("https://s3-us-west-2.amazonaws.com"), Some("us-west-2".into()));
        assert_eq!(region_of_endpoint("https://s3.amazonaws.com"), None);
    }

    #[test]
    fn abfss_uses_the_dfs_endpoint() {
        let c = conf(&[("spark.hadoop.fs.azure.account.key.acct.dfs.core.windows.net", "KEY")]);
        let (s, o) = opendal_config("abfss://events@acct.dfs.core.windows.net/spark", &c).unwrap();
        assert_eq!(s, "azdls");
        assert_eq!(o["filesystem"], "events");
        assert_eq!(o["account_name"], "acct");
        assert_eq!(o["account_key"], "KEY");
        assert_eq!(o["endpoint"], "https://acct.dfs.core.windows.net");
        let (s, o) = opendal_config("wasbs://events@acct.blob.core.windows.net/spark", &c).unwrap();
        assert_eq!((s.as_str(), o["container"].as_str(), o["endpoint"].as_str()), ("azblob", "events", "https://acct.blob.core.windows.net"));
    }

    #[test]
    fn abfss_oauth_and_sas() {
        let host = "acct.dfs.core.windows.net";
        let c = conf(&[
            (&format!("spark.hadoop.fs.azure.account.auth.type.{host}"), "OAuth"),
            ("spark.hadoop.fs.azure.account.oauth.provider.type", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"),
            ("spark.hadoop.fs.azure.account.oauth2.client.id", "app"),
            ("spark.hadoop.fs.azure.account.oauth2.client.secret", "s3cret"),
            ("spark.hadoop.fs.azure.account.oauth2.client.endpoint", "https://login.microsoftonline.com/tenant-1/oauth2/token"),
        ]);
        let (_, o) = opendal_config(&format!("abfss://c@{host}/x"), &c).unwrap();
        assert_eq!((o["client_id"].as_str(), o["tenant_id"].as_str(), o["authority_host"].as_str()), ("app", "tenant-1", "https://login.microsoftonline.com"));
        assert!(!o.contains_key("account_key"));
        let c = conf(&[("spark.hadoop.fs.azure.account.auth.type", "SAS"), ("spark.hadoop.fs.azure.sas.fixed.token", "?sv=2024&sig=x")]);
        let (_, o) = opendal_config(&format!("abfss://c@{host}/x"), &c).unwrap();
        assert_eq!(o["sas_token"], "sv=2024&sig=x");
    }
}
