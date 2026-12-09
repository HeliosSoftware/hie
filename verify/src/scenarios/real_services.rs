//! Scenario group: real-services. The interoperability lane: the built binary
//! against pinned real services (`verify/services/compose.yaml`, pinned in
//! `images.lock`) instead of the in-process stand-ins, reading the results
//! back from the services themselves. Scheduled (`--tier real-services`), not
//! run per pull request.
//!
//! Every scenario works on names of its own (a random tag in bucket, queue,
//! database, client and patient names), so scenarios share one stack and run
//! in parallel. What a scenario creates in a service it removes at its end;
//! the whole stack goes at the end of the run.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::harness::{Ctx, InstanceBuilder, lab_folder_source};
use crate::instance::Hie;
use crate::registry::{Allow, Profile, Registry, Scenario};
use crate::scn;
use crate::services::{KEYCLOAK_ISSUER, Services};

const SETTLE: Duration = Duration::from_secs(90);
const READ_BACK: Duration = Duration::from_secs(30);

/// The lane's scenarios: the real-services profile only, with room for a
/// `$bulk-submit` round trip.
fn real(s: Scenario) -> Scenario {
    s.profiles(&[Profile::RealServices]).budget(180)
}

/// A tag that keeps this scenario's names apart from the others'.
fn tag() -> String {
    format!("{:08x}", rand::random::<u32>())
}

/// `examples/data/labs.csv` with its two patients renamed for this scenario.
fn lab_csv(cx: &Ctx, t: &str) -> Result<Vec<u8>> {
    let csv = String::from_utf8(cx.repo_file("examples/data/labs.csv")?)?;
    Ok(csv
        .replace("Patient/1,", &format!("Patient/rs{t}a,"))
        .replace("Patient/2,", &format!("Patient/rs{t}b,"))
        .into_bytes())
}

/// The fast REST delivery settings of the deterministic lane.
fn fast_delivery() -> Value {
    json!({"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
           "alert_after_attempts": 3})
}

fn bulk_delivery(from: &str) -> Value {
    json!({"method": "bulk_submit", "bulk_from": from, "initial_backoff_ms": 100,
           "max_backoff_ms": 400, "alert_after_attempts": 3})
}

/// The `id` the engine derives for a resource that carries only an
/// identifier: 48 hex characters of SHA-256 over `system|value`.
fn derived_id(system: &str, value: &str) -> String {
    hex::encode(Sha256::digest(format!("{system}|{value}").as_bytes()))[..48].to_string()
}

/// Starts an instance the containers can reach: it listens on every
/// interface and names itself to HFS at the address the containers reach this
/// host at (its `public_url`, where HFS fetches manifests and files).
async fn start_reachable(cx: &Ctx, b: InstanceBuilder) -> Result<Hie> {
    let svc = cx.services()?;
    let hie = b.fixed_listen().prepare().await?;
    let p = hie.port();
    let host = svc.engine_host().to_string();
    hie.update_launch(|l| {
        l.yaml
            .insert("listen".into(), format!("0.0.0.0:{p}").into());
        l.yaml
            .insert("public_url".into(), format!("http://{host}:{p}").into());
    });
    hie.start().await?;
    Ok(hie)
}

// ---- reading the services back ------------------------------------------

/// A FHIR read: the status and the JSON body (null when there is none).
async fn fhir_get(svc: &Services, url: &str, token: Option<&str>) -> Result<(u16, Value)> {
    let mut r = svc
        .http()
        .get(url)
        .header("Accept", "application/fhir+json");
    if let Some(t) = token {
        r = r.bearer_auth(t);
    }
    let resp = r.send().await.with_context(|| format!("GET {url}"))?;
    let status = resp.status().as_u16();
    let body = resp.json().await.unwrap_or(Value::Null);
    Ok((status, body))
}

/// The resources of a search (one page; the scenarios' sets are small).
async fn search(
    svc: &Services,
    base: &str,
    query: &str,
    token: Option<&str>,
) -> Result<Vec<Value>> {
    let url = format!("{base}/{query}");
    let (status, body) = fhir_get(svc, &url, token).await?;
    if status != 200 {
        bail!("GET {url} answered {status}: {body}");
    }
    Ok(body["entry"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|e| e["resource"].clone())
        .collect())
}

/// Waits until a search finds exactly `n` resources, and returns them.
async fn wait_search(
    cx: &Ctx,
    base: &str,
    query: &str,
    token: Option<&str>,
    n: usize,
) -> Result<Vec<Value>> {
    let svc = cx.services()?;
    let what = format!("{n} resource(s) at {query}");
    let (base, query, token) = (
        base.to_string(),
        query.to_string(),
        token.map(str::to_string),
    );
    cx.wait_until(&what, READ_BACK, move || {
        let (svc, base, query, token) = (svc.clone(), base.clone(), query.clone(), token.clone());
        async move {
            let found = search(&svc, &base, &query, token.as_deref()).await?;
            Ok((found.len() == n).then_some(found))
        }
    })
    .await
}

/// Waits until HFS holds `Type/id`, and returns it.
async fn wait_read(cx: &Ctx, base: &str, key: &str, token: Option<&str>) -> Result<Value> {
    let svc = cx.services()?;
    let url = format!("{base}/{key}");
    let what = format!("{key} in HFS");
    let token = token.map(str::to_string);
    cx.wait_until(&what, READ_BACK, move || {
        let (svc, url, token) = (svc.clone(), url.clone(), token.clone());
        async move {
            let (status, body) = fhir_get(&svc, &url, token.as_deref()).await?;
            Ok((status == 200).then_some(body))
        }
    })
    .await
}

/// The values of the `valueQuantity` of some Observations, sorted.
fn values(obs: &[Value]) -> Vec<f64> {
    let mut v: Vec<f64> = obs
        .iter()
        .map(|o| o["valueQuantity"]["value"].as_f64().unwrap_or(f64::NAN))
        .collect();
    v.sort_by(|a, b| a.total_cmp(b));
    v
}

/// The records of one load, each as `GET /api/records/{id}` answers it
/// (`raw` as the source read it).
async fn records_of(hie: &Hie, load_id: &Value) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/records?file_id={load_id}&limit=1000"))
        .await?;
    let list = v["records"]
        .as_array()
        .cloned()
        .or_else(|| v.as_array().cloned())
        .unwrap_or_default();
    let mut out = Vec::new();
    for r in list {
        out.push(hie.get_json(&format!("/api/records/{}", r["id"])).await?);
    }
    Ok(out)
}

fn raw_of(record: &Value) -> Value {
    match &record["raw"] {
        Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
        other => other.clone(),
    }
}

/// Asks for a pass and waits until its check is answered.
async fn checked(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let id = hie.check_now(source).await?;
    let h = hie.clone();
    cx.wait_until("the check answered", SETTLE, move || {
        let h = h.clone();
        async move {
            let c = h.get_json(&format!("/api/checks/{id}")).await?;
            Ok((c["status"] != "pending").then_some(c))
        }
    })
    .await
}

/// The loads of a source once `n` of them are settled, oldest first.
async fn settled(cx: &Ctx, hie: &Hie, source: &str, n: usize) -> Result<Vec<Value>> {
    let mut loads = cx.wait_loads_settled(hie, source, n, SETTLE).await?;
    loads.sort_by_key(|l| l["id"].as_i64().unwrap_or_default());
    Ok(loads)
}

fn counts(load: &Value) -> (Option<&str>, Option<i64>, Option<i64>) {
    (
        load["status"].as_str(),
        load["sent"].as_i64(),
        load["rejected"].as_i64(),
    )
}

// ---- MinIO and SQS -------------------------------------------------------

/// A MinIO user with read-write access and a canary secret key, stored in the
/// engine as an `aws` credential named `name`.
async fn minio_credential(cx: &Ctx, hie: &Hie, t: &str, name: &str) -> Result<String> {
    let svc = cx.services()?;
    let access_key = format!("HVAK{}", t.to_uppercase());
    let secret_key = cx.canary("minio-secret-key");
    svc.mc(&["admin", "user", "add", "hv", &access_key, &secret_key])
        .await?;
    svc.mc(&[
        "admin",
        "policy",
        "attach",
        "hv",
        "readwrite",
        "--user",
        &access_key,
    ])
    .await?;
    let r = hie
        .post(
            "/api/secrets",
            json!({"name": name, "kind": "aws",
                   "value": {"access_key_id": access_key, "secret_access_key": secret_key}}),
        )
        .await?;
    r.ok_json(201)?;
    Ok(access_key)
}

async fn drop_minio_user(svc: &Services, access_key: &str) {
    let _ = svc.mc(&["admin", "user", "rm", "hv", access_key]).await;
}

async fn drop_bucket(svc: &Services, bucket: &str) {
    let _ = svc.mc(&["rb", "--force", &format!("hv/{bucket}")]).await;
}

/// One SQS call (JSON protocol) to ElasticMQ.
async fn sqs(svc: &Services, target: &str, body: Value) -> Result<Value> {
    let r = svc
        .http()
        .post(svc.elasticmq_url())
        .header("X-Amz-Target", format!("AmazonSQS.{target}"))
        .header("Content-Type", "application/x-amz-json-1.0")
        .json(&body)
        .send()
        .await?;
    let status = r.status();
    let v: Value = r.json().await.unwrap_or(Value::Null);
    if !status.is_success() {
        bail!("SQS {target} answered {status}: {v}");
    }
    Ok(v)
}

/// An S3 `ObjectCreated` event as a bucket sends it.
fn s3_event(bucket: &str, key: &str, size: usize) -> Value {
    json!({"Records": [{
        "eventVersion": "2.1", "eventSource": "aws:s3", "awsRegion": "us-east-1",
        "eventTime": "2026-12-02T10:00:00.000Z", "eventName": "ObjectCreated:Put",
        "s3": {"s3SchemaVersion": "1.0", "configurationId": "hv",
               "bucket": {"name": bucket, "arn": format!("arn:aws:s3:::{bucket}")},
               "object": {"key": key, "size": size}}
    }]})
}

// ---- databases -----------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Db {
    Postgres,
    Mysql,
    Mariadb,
    Mssql,
}

impl Db {
    fn service(self) -> &'static str {
        match self {
            Db::Postgres => "postgres",
            Db::Mysql => "mysql",
            Db::Mariadb => "mariadb",
            Db::Mssql => "mssql",
        }
    }

    fn port(self) -> u16 {
        match self {
            Db::Postgres => 5432,
            Db::Mysql | Db::Mariadb => 3306,
            Db::Mssql => 1433,
        }
    }

    /// Runs SQL as the administrator, in `database` when given.
    async fn admin_sql(self, svc: &Services, database: Option<&str>, sql: &str) -> Result<String> {
        let pw = svc.password().to_string();
        match self {
            Db::Postgres => {
                let mut cmd = vec!["psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-tA"];
                if let Some(d) = database {
                    cmd.extend(["-d", d]);
                }
                cmd.extend(["-c", sql]);
                svc.exec("postgres", &[], &cmd, None).await
            }
            Db::Mysql | Db::Mariadb => {
                let client = if self == Db::Mysql {
                    "mysql"
                } else {
                    "mariadb"
                };
                let pass = format!("-p{pw}");
                let mut cmd = vec![client, "-h", "127.0.0.1", "-uroot", pass.as_str(), "-N"];
                if let Some(d) = database {
                    cmd.push(d);
                }
                cmd.extend(["-e", sql]);
                svc.exec(self.service(), &[], &cmd, None).await
            }
            Db::Mssql => {
                let mut cmd = vec![
                    "/opt/mssql-tools18/bin/sqlcmd",
                    "-C",
                    "-S",
                    "127.0.0.1",
                    "-U",
                    "sa",
                    "-P",
                    pw.as_str(),
                    "-b",
                    "-h",
                    "-1",
                ];
                if let Some(d) = database {
                    cmd.extend(["-d", d]);
                }
                cmd.extend(["-Q", sql]);
                svc.exec("mssql", &[], &cmd, None).await
            }
        }
    }

    /// A database and a user of its own, the user's password a canary; the
    /// `lab_results` table of `sources/lab-database.yaml.example` with typed
    /// extras. Returns the connection URL the engine is given.
    async fn create(self, svc: &Services, name: &str, password: &str) -> Result<String> {
        let ddl = match self {
            Db::Postgres => {
                "CREATE TABLE lab_results (id integer PRIMARY KEY, patient_mrn text NOT NULL, loinc text NOT NULL, display text, value numeric(10,2) NOT NULL, unit text NOT NULL, taken_at timestamp NOT NULL, updated_at timestamptz NOT NULL, ok boolean NOT NULL, note text)"
            }
            Db::Mysql | Db::Mariadb => {
                "CREATE TABLE lab_results (id INT PRIMARY KEY, patient_mrn VARCHAR(64) NOT NULL, loinc VARCHAR(16) NOT NULL, display VARCHAR(128), value DECIMAL(10,2) NOT NULL, unit VARCHAR(16) NOT NULL, taken_at DATETIME(3) NOT NULL, updated_at TIMESTAMP(3) NOT NULL, ok BOOLEAN NOT NULL, note TEXT NULL)"
            }
            Db::Mssql => {
                "CREATE TABLE lab_results (id INT PRIMARY KEY, patient_mrn NVARCHAR(64) NOT NULL, loinc NVARCHAR(16) NOT NULL, display NVARCHAR(128), value DECIMAL(10,2) NOT NULL, unit NVARCHAR(16) NOT NULL, taken_at DATETIME2 NOT NULL, updated_at DATETIMEOFFSET NOT NULL, ok BIT NOT NULL, note NVARCHAR(MAX) NULL)"
            }
        };
        match self {
            Db::Postgres => {
                self.admin_sql(
                    svc,
                    None,
                    &format!("CREATE ROLE {name} LOGIN PASSWORD '{password}'"),
                )
                .await?;
                self.admin_sql(svc, None, &format!("CREATE DATABASE {name} OWNER {name}"))
                    .await?;
                self.admin_sql(svc, Some(name), &format!("SET ROLE {name}; {ddl}"))
                    .await?;
            }
            Db::Mysql | Db::Mariadb => {
                self.admin_sql(
                    svc,
                    None,
                    &format!(
                        "CREATE DATABASE {name}; CREATE USER '{name}'@'%' IDENTIFIED BY '{password}'; GRANT ALL ON {name}.* TO '{name}'@'%';"
                    ),
                )
                .await?;
                self.admin_sql(svc, Some(name), ddl).await?;
            }
            Db::Mssql => {
                self.admin_sql(
                    svc,
                    None,
                    &format!(
                        "CREATE DATABASE {name}; CREATE LOGIN {name} WITH PASSWORD = '{password}', CHECK_POLICY = OFF;"
                    ),
                )
                .await?;
                self.admin_sql(
                    svc,
                    Some(name),
                    &format!(
                        "CREATE USER {name} FOR LOGIN {name}; ALTER ROLE db_owner ADD MEMBER {name}; {ddl}"
                    ),
                )
                .await?;
            }
        }
        let host = svc.host();
        let port = svc.port(self.service(), self.port());
        Ok(match self {
            Db::Postgres => format!("postgres://{name}:{password}@{host}:{port}/{name}"),
            Db::Mysql | Db::Mariadb => format!("mysql://{name}:{password}@{host}:{port}/{name}"),
            Db::Mssql => {
                format!("sqlserver://{name}:{password}@{host}:{port}/{name}?trust_cert=true")
            }
        })
    }

    /// Inserts rows `(id, patient, loinc, display, value, unit)`.
    async fn insert(
        self,
        svc: &Services,
        name: &str,
        rows: &[(i64, String, &str, &str, &str, &str)],
    ) -> Result<()> {
        let (ts, tz, yes) = match self {
            Db::Postgres => ("'2026-10-15 08:30:00'", "'2026-10-15 08:30:00+00'", "TRUE"),
            Db::Mysql | Db::Mariadb => ("'2026-10-15 08:30:00'", "'2026-10-15 08:30:00'", "TRUE"),
            Db::Mssql => ("'2026-10-15 08:30:00'", "'2026-10-15 08:30:00 +00:00'", "1"),
        };
        let values: Vec<String> = rows
            .iter()
            .enumerate()
            .map(|(i, (id, patient, loinc, display, value, unit))| {
                let note = if i == 0 { "NULL" } else { "'repeat'" };
                format!(
                    "({id}, '{patient}', '{loinc}', '{display}', {value}, '{unit}', {ts}, {tz}, {yes}, {note})"
                )
            })
            .collect();
        let sql = format!(
            "INSERT INTO lab_results (id, patient_mrn, loinc, display, value, unit, taken_at, updated_at, ok, note) VALUES {}",
            values.join(", ")
        );
        let sql = if self == Db::Postgres {
            format!("SET ROLE {name}; {sql}")
        } else {
            sql
        };
        self.admin_sql(svc, Some(name), &sql).await?;
        Ok(())
    }

    async fn drop(self, svc: &Services, name: &str) {
        let sql = match self {
            Db::Postgres => {
                format!("DROP DATABASE IF EXISTS {name} WITH (FORCE); DROP ROLE IF EXISTS {name}")
            }
            Db::Mysql | Db::Mariadb => {
                format!("DROP DATABASE IF EXISTS {name}; DROP USER IF EXISTS '{name}'@'%';")
            }
            Db::Mssql => format!(
                "ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {name}; DROP LOGIN {name};"
            ),
        };
        if self == Db::Postgres {
            // DROP DATABASE cannot run in a multi-statement string.
            for stmt in sql.split("; ") {
                let _ = self.admin_sql(svc, None, stmt).await;
            }
        } else {
            let _ = self.admin_sql(svc, None, &sql).await;
        }
    }

    fn query(self) -> &'static str {
        match self {
            Db::Mssql => {
                "SELECT TOP 2 id, patient_mrn AS patient, loinc AS code, display, value, unit, taken_at, updated_at, ok, note FROM lab_results WHERE id > {cursor} ORDER BY id"
            }
            _ => {
                "SELECT id, patient_mrn AS patient, loinc AS code, display, value, unit, taken_at, updated_at, ok, note FROM lab_results WHERE id > {cursor} ORDER BY id LIMIT 2"
            }
        }
    }
}

/// The database source against one real server: typed rows past a cursor,
/// delivered to real HFS and read back; new rows only on the next pass; the
/// connection test with the right and a wrong password.
async fn database_scenario(cx: Ctx, db: Db) -> Result<()> {
    let svc = cx.services()?;
    let k = db.service();
    let t = tag();
    let name = format!("hv_{t}");
    let password = cx.canary("db-password");
    let wrong = cx.canary("db-wrong-password");
    let url = db.create(&svc, &name, &password).await?;
    let bad_url = url.replacen(&password, &wrong, 1);
    let base: i64 = 1_000_000 + i64::from(rand::random::<u32>() % 8_000_000) * 10;
    let row = |n: i64,
               p: &str,
               loinc: &'static str,
               display: &'static str,
               value: &'static str,
               unit: &'static str| {
        (base + n, format!("rs{t}{p}"), loinc, display, value, unit)
    };
    db.insert(
        &svc,
        &name,
        &[
            row(1, "a", "2345-7", "Glucose", "95.5", "mg/dL"),
            row(2, "b", "2345-7", "Glucose", "180", "mg/dL"),
            row(3, "a", "718-7", "Hemoglobin", "13.25", "g/dL"),
        ],
    )
    .await?;

    let source = json!({"type": "database", "url_env": "HV_LAB_DB_URL", "query": db.query(),
                        "cursor_column": "id", "cursor_start": "0", "poll_seconds": 1, "max_runs": 2});
    let hie = cx
        .hie("hie")
        .set("fhir_base_url", svc.hfs_url())
        .env("HV_LAB_DB_URL", &url)
        .env("HV_LAB_DB_BAD_URL", &bad_url)
        .source(
            json!({"id": "labdb", "name": "Lab database", "source": source.clone(),
                       "transform": "transforms/sql_lab_results.py", "delivery": fast_delivery()}),
        )
        .start()
        .await?;

    // One pass, two runs of the query (LIMIT 2): every row in one load.
    hie.check_now("labdb").await?;
    let loads = settled(&cx, &hie, "labdb", 1).await?;
    cx.check_eq(
        &format!("real.db.{k}.rows_delivered"),
        counts(&loads[0]),
        (Some("done"), Some(3), Some(0)),
    )?;
    let recs = records_of(&hie, &loads[0]["id"]).await?;
    let raws: Vec<Value> = recs.iter().map(raw_of).collect();
    let first = raws
        .iter()
        .find(|r| r["id"].as_i64() == Some(base + 1))
        .cloned()
        .unwrap_or(Value::Null);
    cx.check(
        &format!("real.db.{k}.typed_values"),
        first["id"].is_i64()
            && first["value"].is_number()
            && first["taken_at"]
                .as_str()
                .is_some_and(|s| s.starts_with("2026-10-15"))
            && first["updated_at"].as_str().is_some_and(|s| {
                s.starts_with("2026-10-15") && (s.contains('+') || s.ends_with('Z'))
            })
            && (first["ok"] == json!(true) || first["ok"] == json!(1))
            && first["note"].is_null()
            && raws.len() == 3,
        format!("rows as the transform got them: {raws:?}"),
    )?;
    // Read back from HFS: the Observations by the ids the transform gave them.
    let mut got = Vec::new();
    for n in 1..=3 {
        got.push(
            wait_read(
                &cx,
                &svc.hfs_url(),
                &format!("Observation/lab-{}", base + n),
                None,
            )
            .await?,
        );
    }
    cx.check_eq(
        &format!("real.db.{k}.read_back"),
        (
            values(&got),
            got[0]["subject"]["reference"].as_str().map(str::to_string),
        ),
        (vec![13.25, 95.5, 180.0], Some(format!("Patient/rs{t}a"))),
    )?;

    // New rows: the next pass reads only past the cursor.
    db.insert(
        &svc,
        &name,
        &[
            row(4, "b", "718-7", "Hemoglobin", "12.5", "g/dL"),
            row(5, "c", "2345-7", "Glucose", "101", "mg/dL"),
        ],
    )
    .await?;
    hie.check_now("labdb").await?;
    let loads = settled(&cx, &hie, "labdb", 2).await?;
    let second = &loads[1];
    let recs2 = records_of(&hie, &second["id"]).await?;
    let mut ids2: Vec<i64> = recs2
        .iter()
        .filter_map(|r| raw_of(r)["id"].as_i64())
        .collect();
    ids2.sort();
    cx.check_eq(
        &format!("real.db.{k}.cursor_moves"),
        (counts(second), ids2),
        ((Some("done"), Some(2), Some(0)), vec![base + 4, base + 5]),
    )?;
    wait_read(
        &cx,
        &svc.hfs_url(),
        &format!("Observation/lab-{}", base + 5),
        None,
    )
    .await?;

    // The connection test: reachable with the source's URL, refused with a
    // wrong password, without echoing it.
    let ok = hie
        .post("/api/sources/test", json!({"source": source}))
        .await?
        .ok_json(200)?;
    let mut bad_source = source.clone();
    bad_source["url_env"] = json!("HV_LAB_DB_BAD_URL");
    let bad = hie
        .post("/api/sources/test", json!({"source": bad_source}))
        .await?;
    let bad_body = bad.json().unwrap_or(Value::Null);
    cx.check(
        &format!("real.db.{k}.connection_test"),
        ok["reachable"] == json!(true) && bad_body["reachable"] == json!(false),
        format!(
            "right password: {ok}; wrong password: {} {bad_body}",
            bad.status
        ),
    )?;

    hie.stop().await?;
    db.drop(&svc, &name).await;
    Ok(())
}

pub fn register(r: &mut Registry) {
    // ---- HFS: REST ------------------------------------------------------
    r.add(real(
        scn!("real.hfs.rest_csv")
            .caps(&["real.hfs.rest"])
            .about("the lab CSV reaches real HFS as conditional PUTs and reads back through FHIR search; a changed row updates the same resource")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let hie = cx
                    .hie("hie")
                    .set("fhir_base_url", svc.hfs_url())
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &lab_csv(&cx, &t)?)
                    .await?;
                hie.check_now("lab").await?;
                let loads = settled(&cx, &hie, "lab", 1).await?;
                cx.check_eq(
                    "real.hfs.rest.load_done",
                    counts(&loads[0]),
                    (Some("done"), Some(3), Some(0)),
                )?;
                let hfs = svc.hfs_url();
                let a = wait_search(&cx, &hfs, &format!("Observation?subject=Patient/rs{t}a"), None, 2).await?;
                let b = wait_search(&cx, &hfs, &format!("Observation?subject=Patient/rs{t}b"), None, 1).await?;
                cx.check_eq(
                    "real.hfs.rest.read_back",
                    (values(&a), values(&b)),
                    (vec![13.5, 95.0], vec![180.0]),
                )?;
                let glucose = a
                    .iter()
                    .find(|o| o["code"]["coding"][0]["code"] == "2345-7")
                    .cloned()
                    .unwrap_or(Value::Null);
                cx.check(
                    "real.hfs.rest.identity",
                    glucose["identifier"][0]["value"]
                        == json!(format!("Patient/rs{t}a|2345-7|2026-10-15"))
                        && glucose["meta"]["versionId"] == "1"
                        && glucose["id"].is_string(),
                    format!("the glucose Observation as HFS holds it: {glucose}"),
                )?;

                // The same row with a new value: a conditional update of the
                // same resource, not a second one.
                let update = format!(
                    "patient,code,display,value,unit,date\nPatient/rs{t}a,2345-7,Glucose,97,mg/dL,2026-10-15\n"
                );
                cx.drop_file(&hie, "lab", "inbox/lab/labs-fix.csv", update.as_bytes())
                    .await?;
                hie.check_now("lab").await?;
                let loads = settled(&cx, &hie, "lab", 2).await?;
                cx.check_eq(
                    "real.hfs.rest.update_done",
                    counts(&loads[1]),
                    (Some("done"), Some(1), Some(0)),
                )?;
                let id = glucose["id"].as_str().unwrap_or_default().to_string();
                let h = hfs.clone();
                let svc2 = svc.clone();
                let updated = cx
                    .wait_until("the glucose Observation at version 2", READ_BACK, move || {
                        let (svc, url) = (svc2.clone(), format!("{h}/Observation/{id}"));
                        async move {
                            let (_, v) = fhir_get(&svc, &url, None).await?;
                            Ok((v["meta"]["versionId"] == "2").then_some(v))
                        }
                    })
                    .await?;
                let a = search(&svc, &hfs, &format!("Observation?subject=Patient/rs{t}a"), None).await?;
                cx.check_eq(
                    "real.hfs.rest.same_identity",
                    (updated["valueQuantity"]["value"].as_f64(), a.len()),
                    (Some(97.0), 2),
                )?;
                Ok(())
            }),
    ));

    // ---- HFS: $bulk-submit ------------------------------------------------
    r.add(real(
        scn!("real.hfs.bulk_transformed")
            .caps(&["real.hfs.bulk_transformed"])
            .about("bulk_from: transformed: real HFS fetches the engine's NDJSON from its public_url and stores each Observation under the id derived from its identifier")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                // The submissionId of transformed records is derived from the source
                // id and the span of record ids, which every fresh store starts at 1,
                // while the HFS of the stack lives for the whole run: a source id of
                // its own per run keeps a later round from reusing an earlier id.
                let src = format!("lab{t}");
                let mut def = lab_folder_source(&src);
                def["delivery"] = bulk_delivery("transformed");
                let hie = start_reachable(
                    &cx,
                    cx.hie("hie").set("fhir_base_url", svc.hfs_url()).source(def),
                )
                .await?;
                let path = format!("inbox/{src}/labs.csv");
                cx.drop_file(&hie, &src, &path, &lab_csv(&cx, &t)?).await?;
                hie.check_now(&src).await?;
                let loads = settled(&cx, &hie, &src, 1).await?;
                cx.check_eq(
                    "real.hfs.bulk_transformed.load_done",
                    counts(&loads[0]),
                    (Some("done"), Some(3), Some(0)),
                )?;
                let system = "urn:helios:hie:lab-results";
                let mut got = Vec::new();
                for (p, code, date) in [("a", "2345-7", "2026-10-15"), ("b", "2345-7", "2026-10-15"), ("a", "718-7", "2026-10-14")] {
                    let value = format!("Patient/rs{t}{p}|{code}|{date}");
                    let id = derived_id(system, &value);
                    let o = wait_read(&cx, &svc.hfs_url(), &format!("Observation/{id}"), None).await?;
                    got.push((o["identifier"][0]["value"].as_str() == Some(value.as_str()), o));
                }
                cx.check(
                    "real.hfs.bulk_transformed.derived_ids",
                    got.iter().all(|(ok, _)| *ok),
                    format!("Observations read by derived id: {got:?}"),
                )?;
                let obs: Vec<Value> = got.into_iter().map(|(_, o)| o).collect();
                cx.check_eq(
                    "real.hfs.bulk_transformed.read_back",
                    values(&obs),
                    vec![13.5, 95.0, 180.0],
                )?;
                let events = hie.get_json("/api/events?limit=1000").await?;
                let kinds: Vec<&str> = events["events"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|e| e["kind"].as_str())
                    .collect();
                cx.check(
                    "real.hfs.bulk_transformed.submission_settled",
                    kinds.contains(&"submission.opened") && kinds.contains(&"submission.settled"),
                    format!("event kinds: {kinds:?}"),
                )?;
                Ok(())
            }),
    ));

    r.add(real(
        scn!("real.hfs.bulk_source_objects")
            .caps(&["real.hfs.bulk_source_objects"])
            .about("bulk_from: source_objects: real HFS fetches the dropped NDJSON from the engine's /bulk/{token}/files/{n}; a line without id is refused before the hand-over; the file is archived after the receipts")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let def = json!({"id": "pat", "name": "Patients",
                    "source": {"type": "folder", "path": "inbox/pat", "pattern": "*.ndjson",
                               "poll_seconds": 1, "min_file_age_ms": 0},
                    "format": "ndjson", "transform": "transforms/fhir_passthrough.py",
                    "delivery": bulk_delivery("source_objects")});
                let hie = start_reachable(
                    &cx,
                    cx.hie("hie").set("fhir_base_url", svc.hfs_url()).source(def),
                )
                .await?;
                let mut nd = String::new();
                for (i, family) in ["Alpha", "Beta", "Gamma"].iter().enumerate() {
                    nd.push_str(&json!({"resourceType": "Patient", "id": format!("rs{t}p{i}"),
                                        "name": [{"family": family}]}).to_string());
                    nd.push('\n');
                }
                nd.push_str(&json!({"resourceType": "Patient", "name": [{"family": "NoId"}]}).to_string());
                nd.push('\n');
                // The engine derives a drop's submissionId from the source id and
                // the file names only, and the HFS of the stack lives for the whole
                // run: a name used by an earlier round would be refused as already
                // held. Each run's drop gets a name of its own.
                let path = format!("inbox/pat/patients-{t}.ndjson");
                cx.drop_file(&hie, "pat", &path, nd.as_bytes()).await?;
                hie.check_now("pat").await?;
                let loads = settled(&cx, &hie, "pat", 1).await?;
                cx.check_eq(
                    "real.hfs.bulk_source_objects.load_done",
                    counts(&loads[0]),
                    (Some("done"), Some(3), Some(1)),
                )?;
                let mut families = Vec::new();
                for i in 0..3 {
                    let p = wait_read(&cx, &svc.hfs_url(), &format!("Patient/rs{t}p{i}"), None).await?;
                    families.push(p["name"][0]["family"].as_str().unwrap_or_default().to_string());
                }
                cx.check_eq(
                    "real.hfs.bulk_source_objects.read_back",
                    families,
                    vec!["Alpha".to_string(), "Beta".to_string(), "Gamma".to_string()],
                )?;
                let h = hie.clone();
                cx.wait_until("the drop archived", READ_BACK, move || {
                    let (h, path) = (h.clone(), path.clone());
                    async move {
                        let left = h.exists(&path).await;
                        Ok((!left).then_some(()))
                    }
                })
                .await?;
                cx.passed("real.hfs.bulk_source_objects.archived");
                Ok(())
            }),
    ));

    r.add(real(
        scn!("real.hfs.manifest_upload")
            .caps(&["real.hfs.manifest"])
            .about("a provider manifest uploaded to a manifest source: real HFS fetches it from the engine and the NDJSON from a public MinIO bucket, and the load settles from HFS's receipts")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let bucket = format!("hvm-{t}");
                svc.mc(&["mb", &format!("hv/{bucket}")]).await?;
                svc.mc(&["anonymous", "set", "download", &format!("hv/{bucket}")]).await?;
                let mut nd = String::new();
                for i in 0..2 {
                    nd.push_str(&json!({"resourceType": "Patient", "id": format!("rs{t}m{i}"),
                                        "name": [{"family": format!("Provider{i}")}]}).to_string());
                    nd.push('\n');
                }
                svc.put_object(&bucket, "export/Patient.ndjson", nd.as_bytes()).await?;
                let file_url = format!("{}/{bucket}/export/Patient.ndjson", svc.minio_shared_url());
                let manifest = json!({"transactionTime": "2026-12-02T10:00:00Z",
                    "request": format!("{}/{bucket}/$export", svc.minio_shared_url()),
                    "requiresAccessToken": false,
                    "output": [{"type": "Patient", "url": file_url}], "error": []});

                let hie = start_reachable(&cx, cx.hie("hie").set("fhir_base_url", svc.hfs_url())).await?;
                hie.post("/api/sources", json!({"id": "prov", "name": "Provider export",
                        "source": {"type": "manifest", "poll_seconds": 1}}))
                    .await?
                    .ok_json(201)?;
                let sent = hie
                    .post("/api/sources/prov/manifests",
                          json!({"manifest": manifest, "file_name": "export.json"}))
                    .await?;
                cx.check_eq("real.hfs.manifest.accepted", sent.status, 201)?;
                let loads = settled(&cx, &hie, "prov", 1).await?;
                let load = &loads[0];
                cx.check_eq(
                    "real.hfs.manifest.settled",
                    (
                        load["status"].as_str(),
                        load["sent"].as_i64(),
                        load["manifest"]["kickoff"].as_str(),
                        load["manifest"]["sent_by_type"].clone(),
                    ),
                    (Some("done"), Some(2), Some("accepted"), json!({"Patient": 2})),
                )?;
                let mut families = Vec::new();
                for i in 0..2 {
                    let p = wait_read(&cx, &svc.hfs_url(), &format!("Patient/rs{t}m{i}"), None).await?;
                    families.push(p["name"][0]["family"].as_str().unwrap_or_default().to_string());
                }
                cx.check_eq(
                    "real.hfs.manifest.read_back",
                    families,
                    vec!["Provider0".to_string(), "Provider1".to_string()],
                )?;
                hie.stop().await?;
                drop_bucket(&svc, &bucket).await;
                Ok(())
            }),
    ));

    // ---- S3 on MinIO ------------------------------------------------------
    r.add(real(
        scn!("real.s3.credentialed")
            .caps(&["real.s3.credentialed"])
            .about("a MinIO bucket read with a stored credential (SigV4): the connection test, listing, reading, REST delivery to real HFS, and the object moved under archive_prefix")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let bucket = format!("hvs-{t}");
                svc.mc(&["mb", &format!("hv/{bucket}")]).await?;
                let hie = cx.hie("hie").set("fhir_base_url", svc.hfs_url()).start().await?;
                let cred = format!("minio-{t}");
                let ak = minio_credential(&cx, &hie, &t, &cred).await?;
                svc.put_object(&bucket, "drops/labs.csv", &lab_csv(&cx, &t)?).await?;
                let source = json!({"type": "s3", "bucket": bucket, "prefix": "drops/",
                    "endpoint": svc.minio_url(), "region": "us-east-1", "credential": cred,
                    "pattern": "*.csv", "poll_seconds": 1, "archive_prefix": "processed"});
                let test = hie
                    .post("/api/sources/test", json!({"source": source.clone()}))
                    .await?
                    .ok_json(200)?;
                cx.check_eq(
                    "real.s3.credentialed.test",
                    (test["reachable"].clone(), test["objects"].clone()),
                    (json!(true), json!(1)),
                )?;
                hie.post("/api/sources", json!({"id": "s3lab", "name": "S3 lab", "source": source,
                        "format": "csv", "transform": "transforms/lab_results.py",
                        "delivery": fast_delivery()}))
                    .await?
                    .ok_json(201)?;
                hie.check_now("s3lab").await?;
                let loads = settled(&cx, &hie, "s3lab", 1).await?;
                cx.check_eq(
                    "real.s3.credentialed.load_done",
                    counts(&loads[0]),
                    (Some("done"), Some(3), Some(0)),
                )?;
                let a = wait_search(&cx, &svc.hfs_url(), &format!("Observation?subject=Patient/rs{t}a"), None, 2).await?;
                cx.check_eq(
                    "real.s3.credentialed.read_back",
                    values(&a),
                    vec![13.5, 95.0],
                )?;
                let svc2 = svc.clone();
                let b2 = bucket.clone();
                let keys = cx
                    .wait_until("the object archived", READ_BACK, move || {
                        let (svc, b) = (svc2.clone(), b2.clone());
                        async move {
                            let keys = svc.list_objects(&b).await?;
                            let moved = !keys.iter().any(|k| k == "drops/labs.csv")
                                && keys.iter().any(|k| k.starts_with("processed/"));
                            Ok(moved.then_some(keys))
                        }
                    })
                    .await?;
                cx.check(
                    "real.s3.credentialed.archived",
                    keys.iter().any(|k| k.starts_with("processed/") && k.ends_with("labs.csv")),
                    format!("keys after the pass: {keys:?}"),
                )?;
                let secrets = hie.get_json("/api/secrets").await?;
                let used = secrets["secrets"]
                    .as_array()
                    .or_else(|| secrets.as_array())
                    .into_iter()
                    .flatten()
                    .find(|s| s["name"] == json!(cred))
                    .cloned()
                    .unwrap_or(Value::Null);
                cx.check_eq(
                    "real.s3.credentialed.used_by",
                    used["used_by"].clone(),
                    json!(["s3lab"]),
                )?;
                hie.stop().await?;
                drop_bucket(&svc, &bucket).await;
                drop_minio_user(&svc, &ak).await;
                Ok(())
            }),
    ));

    r.add(real(
        scn!("real.s3.presigned_bulk")
            .caps(&["real.s3.presigned_bulk"])
            .about("bulk_from: source_objects from a credentialed MinIO bucket: real HFS fetches the objects through the engine's pre-signed URLs, and the objects are archived after the receipts")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let bucket = format!("hvp-{t}");
                svc.mc(&["mb", &format!("hv/{bucket}")]).await?;
                let hie = start_reachable(&cx, cx.hie("hie").set("fhir_base_url", svc.hfs_url())).await?;
                let cred = format!("minio-{t}");
                let ak = minio_credential(&cx, &hie, &t, &cred).await?;
                let mut nd = String::new();
                for i in 0..3 {
                    nd.push_str(&json!({"resourceType": "Patient", "id": format!("rs{t}s{i}"),
                                        "name": [{"family": format!("Signed{i}")}]}).to_string());
                    nd.push('\n');
                }
                // A name of its own per run: see real.hfs.bulk_source_objects.
                let key = format!("export/Patient-{t}.ndjson");
                svc.put_object(&bucket, &key, nd.as_bytes()).await?;
                hie.post("/api/sources", json!({"id": "s3bulk", "name": "S3 bulk",
                        "source": {"type": "s3", "bucket": bucket, "prefix": "export/",
                                   "endpoint": svc.minio_shared_url(), "region": "us-east-1",
                                   "credential": cred, "pattern": "*.ndjson", "poll_seconds": 1,
                                   "archive_prefix": "processed"},
                        "format": "ndjson", "transform": "transforms/fhir_passthrough.py",
                        "delivery": bulk_delivery("source_objects")}))
                    .await?
                    .ok_json(201)?;
                hie.check_now("s3bulk").await?;
                let loads = settled(&cx, &hie, "s3bulk", 1).await?;
                cx.check_eq(
                    "real.s3.presigned_bulk.load_done",
                    counts(&loads[0]),
                    (Some("done"), Some(3), Some(0)),
                )?;
                let mut families = Vec::new();
                for i in 0..3 {
                    let p = wait_read(&cx, &svc.hfs_url(), &format!("Patient/rs{t}s{i}"), None).await?;
                    families.push(p["name"][0]["family"].as_str().unwrap_or_default().to_string());
                }
                cx.check_eq(
                    "real.s3.presigned_bulk.read_back",
                    families,
                    vec!["Signed0".to_string(), "Signed1".to_string(), "Signed2".to_string()],
                )?;
                let svc2 = svc.clone();
                let b2 = bucket.clone();
                cx.wait_until("the object archived after the receipts", READ_BACK, move || {
                    let (svc, b, key) = (svc2.clone(), b2.clone(), key.clone());
                    async move {
                        let keys = svc.list_objects(&b).await?;
                        Ok((!keys.contains(&key)
                            && keys.iter().any(|k| k.starts_with("processed/")))
                        .then_some(()))
                    }
                })
                .await?;
                cx.passed("real.s3.presigned_bulk.archived");
                hie.stop().await?;
                drop_bucket(&svc, &bucket).await;
                drop_minio_user(&svc, &ak).await;
                Ok(())
            }),
    ));

    r.add(real(
        scn!("real.s3.anonymous")
            .caps(&["real.s3.anonymous"])
            .about("a public MinIO bucket read anonymously and read-only: real HFS fetches the objects by their public path-style URLs, nothing is written to the bucket, and a later pass takes nothing again")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let bucket = format!("hva-{t}");
                svc.mc(&["mb", &format!("hv/{bucket}")]).await?;
                svc.mc(&["anonymous", "set", "download", &format!("hv/{bucket}")]).await?;
                let mut nd = String::new();
                for i in 0..2 {
                    nd.push_str(&json!({"resourceType": "Patient", "id": format!("rs{t}o{i}"),
                                        "name": [{"family": format!("Open{i}")}]}).to_string());
                    nd.push('\n');
                }
                // A name of its own per run: see real.hfs.bulk_source_objects.
                svc.put_object(&bucket, &format!("open/Patient-{t}.ndjson"), nd.as_bytes())
                    .await?;
                let before = svc.list_objects(&bucket).await?;
                let def = json!({"id": "anon", "name": "Public bucket",
                    "source": {"type": "s3", "bucket": bucket, "prefix": "open/",
                               "endpoint": svc.minio_shared_url(), "region": "us-east-1",
                               "anonymous": true, "read_only": true, "pattern": "*.ndjson",
                               "poll_seconds": 1},
                    "format": "ndjson", "transform": "transforms/fhir_passthrough.py",
                    "delivery": bulk_delivery("source_objects")});
                let hie = start_reachable(
                    &cx,
                    cx.hie("hie").set("fhir_base_url", svc.hfs_url()).source(def),
                )
                .await?;
                hie.check_now("anon").await?;
                let loads = settled(&cx, &hie, "anon", 1).await?;
                cx.check_eq(
                    "real.s3.anonymous.load_done",
                    counts(&loads[0]),
                    (Some("done"), Some(2), Some(0)),
                )?;
                let mut families = Vec::new();
                for i in 0..2 {
                    let p = wait_read(&cx, &svc.hfs_url(), &format!("Patient/rs{t}o{i}"), None).await?;
                    families.push(p["name"][0]["family"].as_str().unwrap_or_default().to_string());
                }
                cx.check_eq(
                    "real.s3.anonymous.read_back",
                    families,
                    vec!["Open0".to_string(), "Open1".to_string()],
                )?;
                let again = checked(&cx, &hie, "anon").await?;
                cx.check_eq(
                    "real.s3.anonymous.taken_once",
                    again["status"].as_str(),
                    Some("nothing_new"),
                )?;
                let after = svc.list_objects(&bucket).await?;
                cx.check_eq("real.s3.anonymous.no_writes", after, before)?;
                hie.stop().await?;
                drop_bucket(&svc, &bucket).await;
                Ok(())
            }),
    ));

    // ---- SQS on ElasticMQ -------------------------------------------------
    r.add(real(
        scn!("real.sqs.notifications")
            .caps(&["real.sqs.notifications"])
            .about("an S3 source with an ElasticMQ notification queue: raw and SNS-wrapped ObjectCreated events bring their objects in, test and foreign events are consumed, and every message is deleted once the objects are stored")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let bucket = format!("hvq-{t}");
                let queue = format!("hvq-{t}");
                svc.mc(&["mb", &format!("hv/{bucket}")]).await?;
                sqs(&svc, "CreateQueue", json!({"QueueName": queue})).await?;
                let qurl = svc.queue_url(&queue);
                let hie = cx.hie("hie").set("fhir_base_url", svc.hfs_url()).start().await?;
                let cred = format!("minio-{t}");
                let ak = minio_credential(&cx, &hie, &t, &cred).await?;
                hie.post("/api/sources", json!({"id": "drops", "name": "Announced drops",
                        "source": {"type": "s3", "bucket": bucket, "prefix": "drops/",
                                   "endpoint": svc.minio_url(), "region": "us-east-1",
                                   "credential": cred, "pattern": "*.csv", "poll_seconds": 1,
                                   "queue": qurl, "relist_seconds": 3600,
                                   "archive_prefix": "processed"},
                        "format": "csv", "transform": "transforms/lab_results.py",
                        "delivery": fast_delivery()}))
                    .await?
                    .ok_json(201)?;
                // The start lists the (empty) bucket once; from then on the
                // queue says what arrived.
                let first = checked(&cx, &hie, "drops").await?;
                cx.check_eq("real.sqs.listed_at_start", first["status"].as_str(), Some("nothing_new"))?;

                let a = lab_csv(&cx, &t)?;
                svc.put_object(&bucket, "drops/a.csv", &a).await?;
                sqs(&svc, "SendMessage", json!({"QueueUrl": qurl,
                    "MessageBody": s3_event(&bucket, "drops/a.csv", a.len()).to_string()})).await?;
                hie.check_now("drops").await?;
                let loads = settled(&cx, &hie, "drops", 1).await?;
                cx.check_eq(
                    "real.sqs.raw_event",
                    (loads[0]["name"].as_str().map(|n| n.ends_with("a.csv")), counts(&loads[0])),
                    (Some(true), (Some("done"), Some(3), Some(0))),
                )?;

                // SNS-wrapped, with an S3 test event and a foreign bucket's
                // event beside it.
                let b = format!(
                    "patient,code,display,value,unit,date\nPatient/rs{t}c,2345-7,Glucose,88,mg/dL,2026-10-16\n"
                );
                svc.put_object(&bucket, "drops/b.csv", b.as_bytes()).await?;
                let wrapped = json!({"Type": "Notification", "MessageId": "hv-1",
                    "TopicArn": "arn:aws:sns:us-east-1:000000000000:hv",
                    "Message": s3_event(&bucket, "drops/b.csv", b.len()).to_string()});
                for body in [
                    wrapped,
                    json!({"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": bucket}),
                    s3_event("some-other-bucket", "drops/elsewhere.csv", 10),
                ] {
                    sqs(&svc, "SendMessage", json!({"QueueUrl": qurl, "MessageBody": body.to_string()})).await?;
                }
                hie.check_now("drops").await?;
                let loads = settled(&cx, &hie, "drops", 2).await?;
                cx.check_eq(
                    "real.sqs.sns_event",
                    (loads[1]["name"].as_str().map(|n| n.ends_with("b.csv")), counts(&loads[1])),
                    (Some(true), (Some("done"), Some(1), Some(0))),
                )?;
                wait_search(&cx, &svc.hfs_url(), &format!("Observation?subject=Patient/rs{t}c"), None, 1).await?;
                cx.passed("real.sqs.read_back");
                let svc2 = svc.clone();
                let q2 = qurl.clone();
                let attrs = cx
                    .wait_until("the queue drained", READ_BACK, move || {
                        let (svc, q) = (svc2.clone(), q2.clone());
                        async move {
                            let v = sqs(&svc, "GetQueueAttributes",
                                json!({"QueueUrl": q, "AttributeNames": ["All"]})).await?;
                            let a = &v["Attributes"];
                            Ok((a["ApproximateNumberOfMessages"] == "0"
                                && a["ApproximateNumberOfMessagesNotVisible"] == "0")
                                .then_some(a.clone()))
                        }
                    })
                    .await?;
                cx.check(
                    "real.sqs.deleted_after_store",
                    loads.len() == 2,
                    format!("queue {attrs}, loads {loads:?}"),
                )?;
                hie.stop().await?;
                let _ = sqs(&svc, "DeleteQueue", json!({"QueueUrl": qurl})).await;
                drop_bucket(&svc, &bucket).await;
                drop_minio_user(&svc, &ak).await;
                Ok(())
            }),
    ));

    // ---- SQL databases -----------------------------------------------------
    r.add(real(
        scn!("real.db.postgres")
            .caps(&["real.db.postgres"])
            .about("a database source on a real PostgreSQL: typed rows past a cursor reach real HFS, the next pass reads only new rows, the connection test")
            .run(|cx| database_scenario(cx, Db::Postgres)),
    ));
    r.add(real(
        scn!("real.db.mysql")
            .caps(&["real.db.mysql"])
            .about("a database source on a real MySQL: typed rows past a cursor reach real HFS, the next pass reads only new rows, the connection test")
            .run(|cx| database_scenario(cx, Db::Mysql)),
    ));
    r.add(real(
        scn!("real.db.mariadb")
            .caps(&["real.db.mariadb"])
            .about("a database source on a real MariaDB: typed rows past a cursor reach real HFS, the next pass reads only new rows, the connection test")
            .run(|cx| database_scenario(cx, Db::Mariadb)),
    ));
    r.add(real(
        scn!("real.db.mssql")
            .caps(&["real.db.mssql"])
            .about("a database source on a real SQL Server (TOP n, @P1): typed rows past a cursor reach real HFS, the next pass reads only new rows, the connection test")
            .run(|cx| database_scenario(cx, Db::Mssql)),
    ));

    // ---- Keycloak ------------------------------------------------------------
    r.add(real(
        scn!("real.auth.api_tokens")
            .caps(&["real.auth.api_tokens"])
            .about("the API with real Keycloak tokens: 401 without one, each client's scope allows its routes, 403 with `required` and no side effect for a missing scope, a token for another audience refused, a pause recording the token's subject")
            .run(|cx| async move {
                let svc = cx.services()?;
                let hie = cx
                    .hie("hie")
                    .set("fhir_base_url", svc.hfs_url())
                    .env("HIE_AUTH_ENABLED", "true")
                    .env("HIE_AUTH_JWKS_URL", &svc.jwks_url())
                    .env("HIE_AUTH_ISSUER", KEYCLOAK_ISSUER)
                    .env("HIE_AUTH_AUDIENCE", "hie-api")
                    .start()
                    .await?;
                let admin = svc.token("hie-admin-client", "hie-admin-secret").await?;
                // The guard reads the API with the admin client's token.
                hie.set_observer({
                    let admin = admin.clone();
                    std::sync::Arc::new(move || admin.clone())
                });
                let operator = svc.token("hie-operator-client", "hie-operator-secret").await?;
                let monitor = svc.token("hie-monitor-client", "hie-monitor-secret").await?;
                let foreign = svc.token("hfs-backend-client", "hfs-backend-secret").await?;

                let none = hie.get("/api/sources").await?;
                cx.check(
                    "real.auth.api.no_token_401",
                    none.status == 401
                        && none.header("www-authenticate").is_some_and(|h| h.starts_with("Bearer")),
                    format!("{} {:?}", none.status, none.headers),
                )?;
                let read = hie.as_token(&monitor).get("/api/sources").await?;
                cx.check_eq("real.auth.api.read_scope", read.status, 200)?;

                let def = lab_folder_source("viatoken");
                let refused = hie.as_token(&monitor).post("/api/sources", def.clone()).await?;
                let body = refused.json().unwrap_or(Value::Null);
                cx.check(
                    "real.auth.api.manage_refused_403",
                    refused.status == 403 && body["required"] == "hie/manage",
                    format!("{} {body}", refused.status),
                )?;
                let still = hie.as_token(&admin).get("/api/sources/viatoken").await?;
                cx.check_eq("real.auth.api.no_side_effect", still.status, 404)?;

                let created = hie.as_token(&operator).post("/api/sources", def).await?;
                cx.check_eq("real.auth.api.manage_allowed", created.status, 201)?;
                let code = hie
                    .as_token(&operator)
                    .put("/api/transforms/hv_token_check.py", json!({"code": "def transform(record, context):\n    return None\n"}))
                    .await?;
                let code_body = code.json().unwrap_or(Value::Null);
                cx.check(
                    "real.auth.api.transforms_scope",
                    code.status == 403 && code_body["required"] == "hie/transforms",
                    format!("{} {code_body}", code.status),
                )?;
                let secrets_m = hie.as_token(&monitor).get("/api/secrets").await?;
                let secrets_a = hie.as_token(&admin).get("/api/secrets").await?;
                cx.check_eq(
                    "real.auth.api.secrets_scope",
                    (secrets_m.status, secrets_a.status),
                    (403, 200),
                )?;
                let other = hie.as_token(&foreign).get("/api/sources").await?;
                cx.check_eq("real.auth.api.foreign_audience_401", other.status, 401)?;

                // A pause without `by` records the token's subject.
                let payload = operator.split('.').nth(1).unwrap_or_default();
                use base64::Engine;
                let claims: Value = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(payload.trim_end_matches('='))
                    .ok()
                    .and_then(|b| serde_json::from_slice(&b).ok())
                    .unwrap_or(Value::Null);
                let sub = claims["sub"].as_str().unwrap_or_default().to_string();
                let paused = hie
                    .as_token(&operator)
                    .post("/api/sources/viatoken/pause", json!({}))
                    .await?;
                let src = hie.as_token(&monitor).get("/api/sources/viatoken").await?.ok_json(200)?;
                let text = src.to_string();
                cx.check(
                    "real.auth.api.pause_subject",
                    paused.status < 300 && !sub.is_empty() && src["paused"] != json!(false) && text.contains(&sub),
                    format!("pause {} ; subject {sub}; source {src}", paused.status),
                )?;
                Ok(())
            }),
    ));

    r.add(real(
        scn!("real.auth.engine_identity")
            .caps(&["real.auth.engine_identity"])
            .about("the engine's client-credentials identity towards an HFS that requires Keycloak tokens: delivery with a token from a client made for the scenario, HFS refusing anonymous reads, and a start with a wrong secret refused")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let client_id = format!("hv-engine-{t}");
                let secret = cx.canary("engine-client-secret");
                let admin = svc.keycloak_admin_token().await?;
                let base = format!("{}/admin/realms/fhir/clients", svc.keycloak_url());
                // A copy of the realm's hfs-backend-client with its own id and
                // a canary secret.
                let found: Value = svc
                    .http()
                    .get(format!("{base}?clientId=hfs-backend-client"))
                    .bearer_auth(&admin)
                    .send()
                    .await?
                    .json()
                    .await?;
                let mut rep = found[0].clone();
                if !rep.is_object() {
                    bail!("the realm has no hfs-backend-client: {found}");
                }
                for k in ["id", "secret", "attributes"] {
                    rep.as_object_mut().unwrap().remove(k);
                }
                if let Some(mappers) = rep["protocolMappers"].as_array_mut() {
                    for m in mappers {
                        m.as_object_mut().unwrap().remove("id");
                    }
                }
                rep["clientId"] = json!(client_id);
                rep["secret"] = json!(secret);
                let made = svc.http().post(&base).bearer_auth(&admin).json(&rep).send().await?;
                if made.status().as_u16() != 201 {
                    bail!("Keycloak refused the scenario's client: {}", made.status());
                }

                let anon = fhir_get(&svc, &format!("{}/Observation?_count=1", svc.hfs_auth_url()), None).await?;
                cx.check_eq("real.auth.engine.hfs_requires_token", anon.0, 401)?;

                let hie = cx
                    .hie("hie")
                    .set("fhir_base_url", svc.hfs_auth_url())
                    .env("HIE_FHIR_TOKEN_URL", &svc.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &secret)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &lab_csv(&cx, &t)?)
                    .await?;
                hie.check_now("lab").await?;
                let loads = settled(&cx, &hie, "lab", 1).await?;
                cx.check_eq(
                    "real.auth.engine.delivered",
                    counts(&loads[0]),
                    (Some("done"), Some(3), Some(0)),
                )?;
                let reader = svc.token("hfs-backend-client", "hfs-backend-secret").await?;
                let a = wait_search(&cx, &svc.hfs_auth_url(), &format!("Observation?subject=Patient/rs{t}a"), Some(&reader), 2).await?;
                cx.check_eq(
                    "real.auth.engine.read_back",
                    values(&a),
                    vec![13.5, 95.0],
                )?;

                // A wrong secret is refused at start.
                let wrong = cx.canary("engine-wrong-secret");
                let bad = cx
                    .hie("hie-wrong")
                    .set("fhir_base_url", svc.hfs_auth_url())
                    .env("HIE_FHIR_TOKEN_URL", &svc.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &wrong)
                    .no_wait()
                    .start()
                    .await?;
                let b2 = bad.clone();
                let exit = cx
                    .wait_until("the start with a wrong secret refused", Duration::from_secs(60), move || {
                        let b = b2.clone();
                        async move { Ok(b.exited().await) }
                    })
                    .await?;
                cx.check(
                    "real.auth.engine.wrong_secret_refused",
                    exit.is_some_and(|c| c != 0),
                    format!("exit {exit:?}"),
                )?;

                hie.stop().await?;
                if let Ok(Some(id)) = svc
                    .http()
                    .get(format!("{base}?clientId={client_id}"))
                    .bearer_auth(&admin)
                    .send()
                    .await?
                    .json::<Value>()
                    .await
                    .map(|v| v[0]["id"].as_str().map(str::to_string))
                {
                    let _ = svc.http().delete(format!("{base}/{id}")).bearer_auth(&admin).send().await;
                }
                Ok(())
            }),
    ));

    // ---- terminology on HAPI ---------------------------------------------------
    r.add(real(
        scn!("real.hts.lookup_translate")
            .caps(&["real.hts.terminology"])
            .about("a transform asks a real terminology server: $lookup gives the display, $translate maps a local code through a ConceptMap, an unknown code is a data error; the Observations read back from real HFS")
            .run(|cx| async move {
                let svc = cx.services()?;
                let t = tag();
                let hapi = svc.hapi_url();
                // The synthetic code system and map, by fixed ids (idempotent).
                for (path, body) in [
                    ("CodeSystem/hv-lab-codes", json!({"resourceType": "CodeSystem", "id": "hv-lab-codes",
                        "url": "urn:hie-verify:lab-codes", "status": "active", "content": "complete",
                        "concept": [{"code": "GLU-S", "display": "Glucose (synthetic)"},
                                    {"code": "HGB-S", "display": "Hemoglobin (synthetic)"}]})),
                    ("ConceptMap/hv-lab-local", json!({"resourceType": "ConceptMap", "id": "hv-lab-local",
                        "url": "urn:hie-verify:conceptmap:lab-local", "status": "active",
                        "group": [{"source": "urn:hie-verify:lab-local", "target": "urn:hie-verify:lab-codes",
                                   "element": [{"code": "L-GLU", "target": [{"code": "GLU-S",
                                       "display": "Glucose (map)", "equivalence": "equivalent"}]}]}]})),
                ] {
                    let r = svc.http().put(format!("{hapi}/{path}"))
                        .header("Content-Type", "application/fhir+json")
                        .json(&body).send().await?;
                    if !r.status().is_success() {
                        bail!("HAPI refused {path}: {}", r.status());
                    }
                }
                // The server indexes the code system's concepts shortly after.
                let svc2 = svc.clone();
                let h2 = hapi.clone();
                cx.wait_until("HAPI to look up GLU-S", Duration::from_secs(60), move || {
                    let (svc, h) = (svc2.clone(), h2.clone());
                    async move {
                        let (st, _) = fhir_get(&svc, &format!("{h}/CodeSystem/$lookup?system=urn:hie-verify:lab-codes&code=GLU-S"), None).await?;
                        Ok((st == 200).then_some(()))
                    }
                })
                .await?;

                let def = json!({"id": "hts", "name": "Coded results",
                    "source": {"type": "folder", "path": "inbox/hts", "pattern": "*.csv",
                               "poll_seconds": 1, "min_file_age_ms": 0},
                    "format": "csv", "transform": "transforms/real_services_hts.py",
                    "delivery": fast_delivery()});
                let hie = cx
                    .hie("hie")
                    .set("fhir_base_url", svc.hfs_url())
                    .set("terminology_url", hapi.clone())
                    .source(def)
                    .start()
                    .await?;
                let p = format!("Patient/rs{t}h");
                let csv = format!("patient,code,value\n{p},GLU-S,90\n{p},L-GLU,91\n{p},NOPE-1,1\n");
                cx.drop_file(&hie, "hts", "inbox/hts/coded.csv", csv.as_bytes()).await?;
                hie.check_now("hts").await?;
                let loads = settled(&cx, &hie, "hts", 1).await?;
                cx.check_eq(
                    "real.hts.load_counts",
                    counts(&loads[0]),
                    (Some("done"), Some(2), Some(1)),
                )?;
                let recs = records_of(&hie, &loads[0]["id"]).await?;
                let rejected: Vec<String> = recs
                    .iter()
                    .filter(|r| r["status"] == "rejected")
                    .map(|r| r.to_string())
                    .collect();
                cx.check(
                    "real.hts.unknown_code_rejected",
                    rejected.len() == 1 && rejected[0].contains("neither in the code system nor in its map"),
                    format!("rejected records: {rejected:?}"),
                )?;
                let obs = wait_search(&cx, &svc.hfs_url(), &format!("Observation?subject={p}"), None, 2).await?;
                let mut coded: Vec<(String, String, String)> = obs
                    .iter()
                    .map(|o| {
                        let c = &o["code"]["coding"][0];
                        (
                            o["identifier"][0]["value"].as_str().unwrap_or_default().rsplit('|').next().unwrap_or_default().to_string(),
                            c["code"].as_str().unwrap_or_default().to_string(),
                            c["display"].as_str().unwrap_or_default().to_string(),
                        )
                    })
                    .collect();
                coded.sort();
                cx.check_eq(
                    "real.hts.lookup_and_translate",
                    coded,
                    vec![
                        ("GLU-S".to_string(), "GLU-S".to_string(), "Glucose (synthetic)".to_string()),
                        ("L-GLU".to_string(), "GLU-S".to_string(), "Glucose (synthetic)".to_string()),
                    ],
                )?;
                Ok(())
            }),
    ));
    // scaffold: new scenarios go above this line
}
