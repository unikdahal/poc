# Recovering Iceberg reads through Apache Polaris

Use a qualified Iceberg table in an ordinary batch query. A driver records the numeric snapshot ID before Spark plans the scan. If a writer appends rows while the driver is down, the replacement reads the original snapshot. Start a new run ID to pick up new data.

## Configure a Polaris catalog

Add the following to a job that already has its Spark, Celeborn, output, checkpoint and deployment settings. Replace the two service URLs, warehouse, namespace and table with your deployment values. Use exactly one query source. The example uses `sql`, and `sqlFile` can hold the absolute path of a mounted query instead.

```properties
sql=SELECT customer_id, SUM(amount) AS total FROM polaris.sales.orders GROUP BY customer_id
spark.sql.catalog.polaris=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.polaris.type=rest
spark.sql.catalog.polaris.uri=https://polaris.example.org/api/catalog
spark.sql.catalog.polaris.warehouse=analytics
spark.sql.catalog.polaris.oauth2-server-uri=https://polaris.example.org/api/catalog/v1/oauth/tokens
spark.sql.catalog.polaris.scope=PRINCIPAL_ROLE:ALL
spark.sql.catalog.polaris.credential-file=/run/secrets/polaris/client
spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation=vended-credentials
spark.sql.catalog.polaris.io-impl=org.apache.iceberg.aws.s3.S3FileIO
```

The warehouse is the Polaris catalog name. The last two lines assume an S3 warehouse with credential vending enabled. Configure the appropriate FileIO, object-store region and endpoint for your installation. Checkpoint storage has separate credentials and permissions. The packaged Iceberg Spark runtime and AWS bundle are both version 1.10.2. Avoid adding another Iceberg runtime to the classpath.

* Give a dedicated service principal read access only to the required tables. The example scope activates all roles granted to that principal. Limit those grants or specify a narrower supported scope. See the [Apache Polaris Spark client example](https://polaris.apache.org/releases/1.9.1/getting-started/using-polaris/) for the catalog and token endpoints. Use your identity provider's token URL if it handles OAuth.
* Mount a read-only UTF-8 file containing one line of the form `clientId:clientSecret` at the same absolute path on every potential driver. On Kubernetes, mount the Secret in the driver pod. Keep its contents out of job properties, command-line arguments, images and logs. Use HTTPS endpoints with a trusted certificate chain.
* The runner's `credential-file` setting supplies only a path to Spark. [IcebergPolarisAuth](../src/main/scala/org/apache/spark/sql/ha/IcebergPolarisAuth.scala) reads it during REST initialization and gives the secret to Iceberg's OAuth client. Fresh drivers reread the file, so rotation can keep the same path. Leave `rest.auth.type` and catalog caching to the runner. Inline OAuth tokens, credentials and static S3 keys in the REST catalog settings are rejected.
* Drivers must reach the catalog and token service. Drivers and executors need access to the data, delete files and metadata needed by scans. Verify object-store authorization and credential lifetimes against your longest job.

## Recovery contract

[IcebergSnapshots](../src/main/scala/org/apache/spark/sql/ha/IcebergSnapshots.scala) resolves each distinct qualified name once per query. The first use in a run stores its name, table UUID, numeric snapshot ID, schema ID and digests of the Iceberg schema and manifest-list location. The owner-fenced records in `ha_artifacts` use `iceberg/<sha256-of-name>` keys. An `iceberg-inputs/<step>` digest covers the query's pins. The driver prints an `HA ICEBERG` line with the table, UUID and snapshot ID for comparison across attempts.

A replacement loads fresh catalog metadata, checks the original UUID and finds the recorded snapshot by ID. Spark plans a DataSource V2 scan on that exact table object and snapshot. Aliases, self-joins and qualified columns work without registering temporary views. Each named step referencing the same qualified name reuses its run-wide pin. Different tables are admitted independently on first use. There is no atomic cross-table snapshot. Completed output adoption and already published steps can bypass planning entirely.

**Preserve the original snapshots and files for the entire recovery window.** Pinning records a decision in the run database. It does not create catalog tags or modify Iceberg's expiration policy. Keep data, manifests, delete files and metadata immutable. Preserve the run database and its artifacts together. Clearing shuffle checkpoints cannot restore an expired snapshot.

Recovery stops on a missing admitted pin, missing snapshot, replacement table, inaccessible catalog or schema mismatch. The current schema ID must match the snapshot's schema ID, including on first admission. A metadata-only schema edit can therefore block a new run until a data commit uses that schema. Restore the required metadata and files before retrying, or submit a new run against a deliberately chosen current snapshot. An older pin is never advanced automatically.

## Supported queries and local verification

Use three simple identifier components, `catalog.namespace.table`, with the exact catalog spelling from the job. Only base tables with a UUID, committed snapshot, schema ID and manifest list are eligible. Tables without a first commit, metadata tables, branches and tags, explicit time travel, dynamic identifiers, nested subqueries and writes are outside this read path. The normal deterministic batch query checks still apply. Results use the runner's Parquet publication protocol.

Run `mvn -B -Dtest=IcebergSnapshotsTest test` with JDK 17. The [test](../src/test/scala/org/apache/spark/sql/ha/IcebergSnapshotsTest.scala) writes real Iceberg files through a temporary HadoopCatalog, then exercises Iceberg's REST client against a loopback OAuth and catalog fixture serving that metadata. It changes the current snapshot, transfers ownership, opens a fresh Spark session and checks the returned rows. It also exercises fencing, missing records, expiration, schema changes and table recreation. The test uses generated local fixtures and requires no live credentials. It does not validate a deployed Polaris service, TLS or S3 credential vending.

For a local HadoopCatalog job, use `mode=local` with these catalog settings and an existing warehouse. Set the SQL reference to `lake.sales.orders`. Local mode also permits loopback HTTP on `127.0.0.1` for REST fixtures.

```properties
spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type=hadoop
spark.sql.catalog.lake.warehouse=file:///tmp/iceberg-warehouse
```

## Verify with a real Polaris server

After `mvn package`, run `bin/test-polaris` on Linux with rootless Podman and JDK 17. The [test harness](../bin/test-polaris) starts a digest-pinned Polaris 1.7.0 integration server on loopback. A disposable in-memory catalog and a temporary shared file warehouse let the client read real metadata and Parquet data. Keep this test-only profile isolated from production.

[PolarisRecoveryIT](../src/test/scala/org/apache/spark/sql/ha/PolarisRecoveryIT.scala) creates a table, pins a query with a CTE and appends a row after releasing the first owner. A new Spark session sees a current sum of 42 and a recovered sum of 11 from the original snapshot. This exercises OAuth and REST metadata resolution. Test delegated object-store credentials against your own production configuration.
