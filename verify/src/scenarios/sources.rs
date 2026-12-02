//! Scenario group: sources. Folder discovery, every file format (`fhir` by
//! extension included), zip drops, S3 (credentialed, anonymous, read-only,
//! routing environment, definition rules), SQS notifications, FHIR-server
//! pulls, SQL sources (SQLite and PostgreSQL), MLLP, and the `manifest`
//! source definition. Everything is observed from the outside: the API, the
//! files the engine moves, and what each stand-in received.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::fakes::mllp::{self, MllpClient};
use crate::fakes::s3::{Access, FakeS3};
use crate::fakes::source_fhir::{FakeSourceFhir, SourceAuth};
use crate::fakes::Fault;
use crate::fakes::sqs::{self, FakeSqs};
use crate::harness::{Ctx, lab_folder_source};
use crate::instance::Hie;
use crate::registry::{Allow, Profile, Registry};
use crate::scn;

/// How long a scenario waits for one public condition.
const WAIT: Duration = Duration::from_secs(20);

// ---- stand-ins of this group ------------------------------------------------

impl Ctx {
    /// An S3 bucket on loopback, observed by the oracles.
    pub async fn fake_s3(&self, name: &str, bucket: &str, access: Access) -> Result<FakeS3> {
        let s3 = FakeS3::start(name, self.fake_bind(), self.engine_host(), bucket, access).await?;
        self.observe(&s3.server);
        Ok(s3)
    }

    /// An SQS queue accepting requests signed by `keys`.
    pub async fn fake_sqs(&self, keys: BTreeMap<String, String>) -> Result<FakeSqs> {
        let q = FakeSqs::start(self.fake_bind(), self.engine_host(), keys).await?;
        self.observe(&q.server);
        Ok(q)
    }

    /// A FHIR server a `fhir_server` source pulls from.
    pub async fn fake_source_fhir(&self, auth: SourceAuth) -> Result<FakeSourceFhir> {
        let f = FakeSourceFhir::start(self.fake_bind(), self.engine_host(), auth).await?;
        self.observe(&f.server);
        Ok(f)
    }
}

// ---- helpers ----------------------------------------------------------------

/// A folder source with fast settings.
fn folder(id: &str, format: &str, pattern: &str, transform: &str) -> Value {
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": pattern,
                   "poll_seconds": 1, "min_file_age_ms": 0},
        "format": format,
        "transform": format!("transforms/{transform}"),
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

/// The same source, polled only when asked: a long `poll_seconds`, so the
/// files a scenario drops are taken by its own checks and not by the timer.
fn on_demand(mut def: Value) -> Value {
    def["source"]["poll_seconds"] = json!(3600);
    def
}

/// Lets the pass a source runs when it starts finish, so what a scenario adds
/// next is taken by its own checks only.
async fn idle(cx: &Ctx, hie: &Hie, source: &str) -> Result<()> {
    check(cx, hie, source).await.map(|_| ())
}

/// Asks for a check and waits until it is answered; returns the check.
async fn check(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let id = hie.check_now(source).await?;
    let h = hie.clone();
    cx.wait_until(&format!("check {id} of {source} answered"), WAIT, move || {
        let h = h.clone();
        async move {
            let v = h.get_json(&format!("/api/checks/{id}")).await?;
            Ok((v["status"] != "pending").then_some(v))
        }
    })
    .await
}

/// The names of the loads a check found.
fn found_names(check: &Value) -> Vec<String> {
    let mut v: Vec<String> = check["files"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|f| f["name"].as_str().map(str::to_string))
        .collect();
    v.sort();
    v
}

/// Every load of a source, newest first.
async fn loads_of(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/sources/{source}/loads?limit=1000"))
        .await?;
    Ok(v.get("loads")
        .and_then(Value::as_array)
        .cloned()
        .or_else(|| v.as_array().cloned())
        .unwrap_or_default())
}

/// For an on-demand source: asks for passes until at least `min` loads exist
/// and none is processing or unpacked (a zip container settles on the pass
/// after its entries). Returns the loads.
async fn settle(cx: &Ctx, hie: &Hie, source: &str, min: usize) -> Result<Vec<Value>> {
    let (h, src) = (hie.clone(), source.to_string());
    cx.wait_until(&format!("{min} settled load(s) of {source}, checking"), WAIT, move || {
        let (h, src) = (h.clone(), src.clone());
        async move {
            let _ = h.post_empty(&format!("/api/sources/{src}/check-now")).await?;
            let loads = loads_of(&h, &src).await?;
            let settled = loads.iter().all(|l| {
                !matches!(l["status"].as_str(), Some("processing") | Some("unpacked"))
            });
            Ok((loads.len() >= min && settled).then_some(loads))
        }
    })
    .await
}

fn named<'a>(loads: &'a [Value], name: &str) -> Option<&'a Value> {
    loads.iter().find(|l| l["name"] == name)
}

fn names(loads: &[Value]) -> Vec<String> {
    let mut v: Vec<String> = loads
        .iter()
        .filter_map(|l| l["name"].as_str().map(str::to_string))
        .collect();
    v.sort();
    v
}

/// The records of a load, each as `GET /api/records/{id}` answers it, by line.
async fn records_of(hie: &Hie, load_id: i64) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/records?file_id={load_id}&limit=10000"))
        .await?;
    let mut out = Vec::new();
    for r in v["records"].as_array().cloned().unwrap_or_default() {
        let id = r["id"].as_i64().context("record id")?;
        out.push(hie.get_json(&format!("/api/records/{id}")).await?);
    }
    out.sort_by_key(|r| r["line"].as_i64().unwrap_or_default());
    Ok(out)
}

/// Alerts of one kind (open or not).
async fn alerts_of(hie: &Hie, kind: &str) -> Result<Vec<Value>> {
    let v = hie.get_json("/api/alerts?limit=1000").await?;
    Ok(v["alerts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["kind"] == kind)
        .cloned()
        .collect())
}

/// Waits for an alert of `kind` whose message contains `needle`.
async fn wait_alert(cx: &Ctx, hie: &Hie, kind: &str, needle: &str) -> Result<Value> {
    let (h, k, n) = (hie.clone(), kind.to_string(), needle.to_string());
    cx.wait_until(&format!("a {kind} alert about {needle}"), WAIT, move || {
        let (h, k, n) = (h.clone(), k.clone(), n.clone());
        async move {
            Ok(alerts_of(&h, &k)
                .await?
                .into_iter()
                .find(|a| a["message"].as_str().is_some_and(|m| m.contains(&n))))
        }
    })
    .await
}

/// Writes a file the way a sender should: aside, then renamed in, so no
/// pattern ever sees half of it. Not recorded as an input (for patterns such
/// as `*` that the harness's own temporary names would match).
fn put_file(hie: &Hie, rel: &str, bytes: &[u8]) -> Result<()> {
    let dst = hie.path(rel);
    if let Some(p) = dst.parent() {
        std::fs::create_dir_all(p)?;
    }
    let tmp = hie.path(&format!("tmp/.put-{:08x}", rand::random::<u32>()));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, &dst)?;
    Ok(())
}

/// The files directly under a directory of the instance, sorted.
fn files_in(hie: &Hie, rel: &str) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(hie.path(rel))
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.file_type().map(|t| t.is_file() || t.is_symlink()).unwrap_or(false))
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// A zip of `(path, bytes)` entries; a path ending in `/` is a directory.
fn zip_of(entries: &[(&str, &[u8])]) -> Result<Vec<u8>> {
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    for (path, bytes) in entries {
        if path.ends_with('/') {
            w.add_directory(*path, opts)?;
        } else {
            w.start_file(*path, opts)?;
            w.write_all(bytes)?;
        }
    }
    Ok(w.finish()?.into_inner())
}

/// Sets a file's modification time `ago` in the past.
fn age_file(path: &Path, ago: Duration) -> Result<()> {
    let f = std::fs::File::options().write(true).open(path)?;
    f.set_modified(SystemTime::now() - ago)?;
    Ok(())
}

/// The kinds of the rejected rows of a load's records.
fn statuses(records: &[Value]) -> Vec<(i64, String)> {
    records
        .iter()
        .map(|r| {
            (
                r["line"].as_i64().unwrap_or_default(),
                r["status"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

/// Waits until a TCP port accepts connections (or, with `open == false`,
/// refuses them). Returns whether it reached that state within `limit`,
/// without failing: the caller names the assertion.
async fn port_reaches(port: u16, open: bool, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let accepting = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok();
        if accepting == open {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn register(r: &mut Registry) {
    folders(r);
    formats(r);
    zips(r);
    s3(r);
    sqs_notifications(r);
    fhir_server(r);
    databases(r);
    mllp_sources(r);
    manifest_definitions(r);
    // scaffold: new scenarios go above this line
}

// ==== folder discovery =======================================================

fn folders(r: &mut Registry) {
    r.add(
        scn!("sources.folder.pattern")
            .caps(&["sources.folder.discovery"])
            .about("a folder source takes the files its one-star pattern names (any case) in its own folder, nothing else")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(lab_folder_source("lab")))
                    .start()
                    .await?;
                idle(&cx, &hie, "lab").await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv).await?;
                let messy = cx.repo_file("examples/data/messy.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/upper.CSV", &messy).await?;
                cx.drop_file(&hie, "lab", "inbox/lab/notes.txt", b"not a csv")
                    .await?;
                cx.expect_ignored("lab", "notes.txt");
                cx.drop_file(&hie, "lab", "inbox/lab/sub/deep.csv", &csv)
                    .await?;
                cx.expect_ignored("lab", "deep.csv");
                let c = check(&cx, &hie, "lab").await?;
                cx.check_eq("sources.folder.check_found", c["status"].as_str(), Some("found"))?;
                cx.check_eq(
                    "sources.folder.pattern_taken",
                    found_names(&c),
                    vec!["labs.csv".to_string(), "upper.CSV".to_string()],
                )?;
                let loads = settle(&cx, &hie, "lab", 2).await?;
                cx.check_eq(
                    "sources.folder.pattern_loads",
                    names(&loads),
                    vec!["labs.csv".to_string(), "upper.CSV".to_string()],
                )?;
                cx.check(
                    "sources.folder.others_left",
                    hie.path("inbox/lab/notes.txt").exists() && hie.path("inbox/lab/sub/deep.csv").exists(),
                    "a file the pattern does not name, or one in a subfolder, was moved",
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.folder.min_file_age")
            .caps(&["sources.folder.discovery"])
            .about("a file younger than min_file_age_ms is not new; once old enough it is taken")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut def = on_demand(lab_folder_source("lab"));
                def["source"]["min_file_age_ms"] = json!(60_000);
                let hie = cx.hie("hie").hfs(&hfs).source(def).start().await?;
                idle(&cx, &hie, "lab").await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv).await?;
                let c = check(&cx, &hie, "lab").await?;
                cx.check_eq(
                    "sources.folder.young_file_waits",
                    c["status"].as_str(),
                    Some("nothing_new"),
                )?;
                age_file(&hie.path("inbox/lab/labs.csv"), Duration::from_secs(120))?;
                let c = check(&cx, &hie, "lab").await?;
                cx.check_eq(
                    "sources.folder.old_file_taken",
                    (c["status"].as_str(), found_names(&c)),
                    (Some("found"), vec!["labs.csv".to_string()]),
                )?;
                settle(&cx, &hie, "lab", 1).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.folder.archive_dirs")
            .caps(&["sources.folder.discovery"])
            .about("a taken file moves to processed/ (or archive:) as {load id}-{name}; a duplicate is archived too")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut custom = lab_folder_source("custom");
                custom["source"]["archive"] = json!("done/custom");
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(lab_folder_source("plain")))
                    .source(on_demand(custom))
                    .start()
                    .await?;
                idle(&cx, &hie, "plain").await?;
                idle(&cx, &hie, "custom").await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "plain", "inbox/plain/labs.csv", &csv).await?;
                cx.drop_file(&hie, "custom", "inbox/custom/labs.csv", &csv).await?;
                let plain = settle(&cx, &hie, "plain", 1).await?;
                let custom = settle(&cx, &hie, "custom", 1).await?;
                let pid = plain[0]["id"].as_i64().unwrap_or_default();
                let cid = custom[0]["id"].as_i64().unwrap_or_default();
                cx.check_eq(
                    "sources.folder.archived_default",
                    files_in(&hie, "inbox/plain/processed"),
                    vec![format!("{pid}-labs.csv")],
                )?;
                cx.check_eq(
                    "sources.folder.archived_custom",
                    files_in(&hie, "done/custom"),
                    vec![format!("{cid}-labs.csv")],
                )?;
                cx.check(
                    "sources.folder.inbox_emptied",
                    files_in(&hie, "inbox/plain").is_empty() && files_in(&hie, "inbox/custom").is_empty(),
                    "a taken file stayed in its folder",
                )?;
                // The same content again, under another name: a duplicate, archived.
                cx.drop_file(&hie, "plain", "inbox/plain/again.csv", &csv).await?;
                let c = check(&cx, &hie, "plain").await?;
                let dup = c["files"][0].clone();
                cx.check_eq(
                    "sources.folder.duplicate_recorded",
                    (dup["name"].as_str(), dup["duplicate_of"].as_i64()),
                    (Some("again.csv"), Some(pid)),
                )?;
                let did = dup["id"].as_i64().unwrap_or_default();
                cx.check(
                    "sources.folder.duplicate_archived",
                    files_in(&hie, "inbox/plain/processed").contains(&format!("{did}-again.csv"))
                        && !hie.path("inbox/plain/again.csv").exists(),
                    format!("archive holds {:?}", files_in(&hie, "inbox/plain/processed")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.folder.unavailable")
            .caps(&["sources.folder.discovery"])
            .about("a missing folder is created; a path that is not a folder fails the check with a fixed reason and recovers")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(lab_folder_source("lab")))
                    .source(on_demand(lab_folder_source("blocked")))
                    .file("inbox/blocked", b"a file where the folder should be".to_vec())
                    .start()
                    .await?;
                let c = check(&cx, &hie, "lab").await?;
                cx.check(
                    "sources.folder.missing_created",
                    c["status"] == "nothing_new" && hie.path("inbox/lab").is_dir(),
                    format!("check {c}"),
                )?;
                let c = check(&cx, &hie, "blocked").await?;
                cx.check_eq(
                    "sources.folder.unavailable_fails",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("listing the source failed; the engine log has the details"),
                    ),
                )?;
                std::fs::remove_file(hie.path("inbox/blocked"))?;
                std::fs::create_dir_all(hie.path("inbox/blocked"))?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "blocked", "inbox/blocked/labs.csv", &csv)
                    .await?;
                let c = check(&cx, &hie, "blocked").await?;
                cx.check_eq(
                    "sources.folder.unavailable_recovers",
                    (c["status"].as_str(), found_names(&c)),
                    (Some("found"), vec!["labs.csv".to_string()]),
                )?;
                settle(&cx, &hie, "blocked", 1).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.folder.symlinks_and_dotdot")
            .caps(&["sources.folder.discovery"])
            .about("a path with `..` is resolved against hie.yaml's folder; a symlinked folder and a symlinked file are read")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut dotdot = lab_folder_source("dotdot");
                dotdot["source"]["path"] = json!("inbox/../elsewhere/dotdot");
                let mut linked = lab_folder_source("linked");
                linked["source"]["path"] = json!("linked");
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(dotdot))
                    .source(on_demand(linked))
                    .prepare()
                    .await?;
                std::fs::create_dir_all(hie.path("real/linked"))?;
                std::fs::create_dir_all(hie.path("outside"))?;
                std::os::unix::fs::symlink(hie.path("real/linked"), hie.path("linked"))?;
                hie.start().await?;
                idle(&cx, &hie, "dotdot").await?;
                idle(&cx, &hie, "linked").await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                let messy = cx.repo_file("examples/data/messy.csv")?;
                cx.drop_file(&hie, "dotdot", "elsewhere/dotdot/labs.csv", &csv)
                    .await?;
                cx.drop_file(&hie, "linked", "real/linked/labs.csv", &csv).await?;
                std::fs::write(hie.path("outside/target.csv"), &messy)?;
                std::os::unix::fs::symlink(
                    hie.path("outside/target.csv"),
                    hie.path("real/linked/pointer.csv"),
                )?;
                let d = check(&cx, &hie, "dotdot").await?;
                cx.check_eq(
                    "sources.folder.dotdot_resolved",
                    found_names(&d),
                    vec!["labs.csv".to_string()],
                )?;
                let l = check(&cx, &hie, "linked").await?;
                cx.check_eq(
                    "sources.folder.symlinked_folder_read",
                    found_names(&l),
                    vec!["labs.csv".to_string(), "pointer.csv".to_string()],
                )?;
                let loads = settle(&cx, &hie, "linked", 2).await?;
                let pointer = named(&loads, "pointer.csv").cloned().unwrap_or_default();
                let records = records_of(&hie, pointer["id"].as_i64().unwrap_or_default()).await?;
                cx.check(
                    "sources.folder.symlinked_file_content",
                    records.len() as i64 == pointer["records"].as_i64().unwrap_or(-1)
                        && !records.is_empty()
                        && pointer["size"].as_u64() == Some(messy.len() as u64),
                    format!("pointer.csv load {pointer}"),
                )?;
                cx.check(
                    "sources.folder.symlink_archived_target_kept",
                    hie.path("outside/target.csv").is_file()
                        && !hie.path("real/linked/pointer.csv").exists(),
                    "the link should move to the archive and its target stay",
                )?;
                settle(&cx, &hie, "dotdot", 1).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.folder.connection_test")
            .caps(&["sources.folder.connection_test"])
            .about("POST /api/sources/test lists a folder once: reachable, objects, newest; registers nothing")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                put_file(&hie, "inbox/probe/a.csv", b"id\n1\n")?;
                put_file(&hie, "inbox/probe/b.csv", b"id\n2\n")?;
                put_file(&hie, "inbox/probe/c.txt", b"x")?;
                age_file(&hie.path("inbox/probe/a.csv"), Duration::from_secs(600))?;
                let def = folder("probe", "csv", "*.csv", "sources_row.py");
                let r = hie.post("/api/sources/test", json!({"source": def["source"]})).await?;
                let v = r.ok_json(200)?;
                cx.check_eq(
                    "sources.test.folder_reachable",
                    (v["reachable"].as_bool(), v["objects"].as_u64(), v["newest"].as_str()),
                    (Some(true), Some(2), Some("b.csv")),
                )?;
                cx.check(
                    "sources.test.folder_fields",
                    v["elapsed_ms"].is_u64() && v["newest_at"].is_string(),
                    format!("answer {v}"),
                )?;
                // A full definition is taken too.
                let full = hie.post("/api/sources/test", def.clone()).await?.ok_json(200)?;
                cx.check_eq("sources.test.full_definition", full["objects"].as_u64(), Some(2))?;
                // A folder that is not there is unreachable, and is not created.
                let mut missing = def["source"].clone();
                missing["path"] = json!("inbox/nowhere");
                let m = hie.post("/api/sources/test", json!({"source": missing})).await?.ok_json(200)?;
                cx.check(
                    "sources.test.folder_unreachable",
                    m["reachable"] == false && m["objects"] == 0 && !hie.path("inbox/nowhere").exists(),
                    format!("answer {m}"),
                )?;
                // A source that cannot be read as one is refused.
                let bad = hie
                    .post("/api/sources/test", json!({"source": {"type": "folder"}}))
                    .await?;
                cx.check_eq(
                    "sources.test.invalid_refused",
                    (bad.status, bad.json()?["code"].as_str().map(str::to_string)),
                    (400, Some("invalid_definition".to_string())),
                )?;
                let listed = hie.get_json("/api/sources").await?;
                cx.check(
                    "sources.test.registers_nothing",
                    listed["sources"].as_array().is_some_and(Vec::is_empty)
                        && files_in(&hie, "sources").is_empty()
                        && hie.path("inbox/probe/a.csv").exists(),
                    format!("sources after tests: {listed}"),
                )?;
                Ok(())
            }),
    );
}

// ==== file formats ===========================================================

fn formats(r: &mut Registry) {
    r.add(
        scn!("sources.format.csv_quoting")
            .caps(&["sources.format.csv"])
            .about("CSV: quoted commas and quotes, a multi-line field, trimmed cells, a ragged row, a blank line")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("csv", "csv", "*.csv", "sources_row.py"))
                    .start()
                    .await?;
                let bytes = cx.fixture("sources/quoting.csv")?;
                cx.drop_file(&hie, "csv", "inbox/csv/quoting.csv", &bytes).await?;
                let loads = cx.wait_loads_settled(&hie, "csv", 1, WAIT).await?;
                let load = &loads[0];
                cx.check_eq(
                    "sources.csv.counts",
                    (load["records"].as_i64(), load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some(5), Some(4), Some(1)),
                )?;
                let recs = records_of(&hie, load["id"].as_i64().unwrap_or_default()).await?;
                let raws: Vec<Value> = recs.iter().map(|r| r["raw"].clone()).collect();
                cx.check_eq(
                    "sources.csv.cells",
                    raws.iter().filter(|r| r.get("_fields").is_none()).cloned().collect::<Vec<_>>(),
                    vec![
                        json!({"id": "1", "name": "Doe, Jane", "note": "said \"hi\""}),
                        json!({"id": "2", "name": "Roe", "note": "line one\nline two"}),
                        json!({"id": "3", "name": "Poe", "note": "plain"}),
                        json!({"id": "5", "name": "Moe", "note": ""}),
                    ],
                )?;
                cx.check_eq(
                    "sources.csv.line_numbers",
                    statuses(&recs),
                    vec![
                        (2, "sent".to_string()),
                        (3, "sent".to_string()),
                        (5, "sent".to_string()),
                        (6, "rejected".to_string()),
                        (8, "sent".to_string()),
                    ],
                )?;
                let detail = hie
                    .get_json(&format!("/api/loads/{}", load["id"]))
                    .await?;
                let group = detail["failures"][0].clone();
                cx.check(
                    "sources.csv.ragged_row_parse",
                    group["kind"] == "parse"
                        && group["reason"]
                            .as_str()
                            .is_some_and(|r| r.contains("expected 3 columns")),
                    format!("failures {}", detail["failures"]),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.csv_encodings")
            .caps(&["sources.format.csv", "sources.alert.unreadable_file"])
            .about("CSV text: a UTF-8 byte-order mark and UTF-16 are read; bytes that are not UTF-8 are unreadable with an alert")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("csv", "csv", "*.csv", "sources_row.py"))
                    .start()
                    .await?;
                let mut bom = vec![0xEF, 0xBB, 0xBF];
                bom.extend_from_slice(b"id,name\n1,Bom\n");
                let mut utf16 = vec![0xFF, 0xFE];
                for u in "id,name\n2,Utf\u{e9}\n".encode_utf16() {
                    utf16.extend_from_slice(&u.to_le_bytes());
                }
                let latin1 = b"id,name\n3,Caf\xe9\n".to_vec();
                cx.drop_file(&hie, "csv", "inbox/csv/bom.csv", &bom).await?;
                cx.drop_file(&hie, "csv", "inbox/csv/utf16.csv", &utf16).await?;
                cx.drop_file(&hie, "csv", "inbox/csv/latin1.csv", &latin1).await?;
                let loads = cx.wait_loads_settled(&hie, "csv", 3, WAIT).await?;
                let raw_of = |name: &str| {
                    let hie = hie.clone();
                    let load = named(&loads, name).cloned().unwrap_or_default();
                    async move {
                        let recs = records_of(&hie, load["id"].as_i64().unwrap_or_default()).await?;
                        anyhow::Ok(recs.first().map(|r| r["raw"].clone()).unwrap_or_default())
                    }
                };
                cx.check_eq("sources.csv.bom_stripped", raw_of("bom.csv").await?, json!({"id": "1", "name": "Bom"}))?;
                cx.check_eq("sources.csv.utf16_read", raw_of("utf16.csv").await?, json!({"id": "2", "name": "Utf\u{e9}"}))?;
                let bad = named(&loads, "latin1.csv").cloned().unwrap_or_default();
                cx.check(
                    "sources.csv.not_utf8_unreadable",
                    bad["status"] == "unreadable"
                        && bad["failed"] == true
                        && bad["error"].as_str().is_some_and(|e| e.contains("not UTF-8")),
                    format!("load {bad}"),
                )?;
                let alert = wait_alert(&cx, &hie, "unreadable_file", "latin1.csv").await?;
                cx.check(
                    "sources.alert.unreadable_file_raised",
                    alert["source_id"] == "csv" || alert["source"] == "csv" || alert["message"].as_str().is_some_and(|m| m.starts_with("Source csv")),
                    format!("alert {alert}"),
                )?;
                cx.check(
                    "sources.csv.unreadable_archived",
                    files_in(&hie, "inbox/csv/processed")
                        .contains(&format!("{}-latin1.csv", bad["id"])),
                    format!("archive {:?}", files_in(&hie, "inbox/csv/processed")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.csv_header_only")
            .caps(&["sources.format.csv"])
            .about("a CSV with a header and no rows is a load with no records that does not fail")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("csv", "csv", "*.csv", "sources_row.py"))
                    .start()
                    .await?;
                let bytes = cx.fixture("sources/header_only.csv")?;
                cx.drop_file(&hie, "csv", "inbox/csv/header.csv", &bytes).await?;
                let loads = cx.wait_loads_settled(&hie, "csv", 1, WAIT).await?;
                cx.check_eq(
                    "sources.csv.header_only",
                    (loads[0]["status"].as_str(), loads[0]["records"].as_i64(), loads[0]["failed"].as_bool()),
                    (Some("done"), Some(0), Some(false)),
                )?;
                cx.check_eq("sources.csv.header_only_nothing_sent", hfs.batches().len(), 0)?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.ndjson")
            .caps(&["sources.format.ndjson"])
            .about("NDJSON and JSONL: one resource per line, blank lines skipped, a line that is not a JSON object rejected by line")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("nd", "ndjson", "*.ndjson", "fhir_passthrough.py"))
                    .source(folder("jl", "ndjson", "*.jsonl", "fhir_passthrough.py"))
                    .start()
                    .await?;
                let bytes = cx.fixture("sources/mixed.ndjson")?;
                cx.drop_file(&hie, "nd", "inbox/nd/mixed.ndjson", &bytes).await?;
                cx.drop_file(
                    &hie,
                    "jl",
                    "inbox/jl/more.jsonl",
                    b"{\"resourceType\":\"Patient\",\"id\":\"nd-4\"}\r\n",
                )
                .await?;
                let loads = cx.wait_loads_settled(&hie, "nd", 1, WAIT).await?;
                let jl = cx.wait_loads_settled(&hie, "jl", 1, WAIT).await?;
                cx.check_eq(
                    "sources.ndjson.jsonl_read",
                    (jl[0]["records"].as_i64(), jl[0]["sent"].as_i64()),
                    (Some(1), Some(1)),
                )?;
                let mixed = named(&loads, "mixed.ndjson").cloned().unwrap_or_default();
                let recs = records_of(&hie, mixed["id"].as_i64().unwrap_or_default()).await?;
                cx.check_eq(
                    "sources.ndjson.lines",
                    statuses(&recs),
                    vec![
                        (1, "sent".to_string()),
                        (3, "sent".to_string()),
                        (4, "rejected".to_string()),
                        (5, "rejected".to_string()),
                        (6, "sent".to_string()),
                    ],
                )?;
                let detail = hie.get_json(&format!("/api/loads/{}", mixed["id"])).await?;
                let kinds: Vec<String> = detail["failures"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|g| g["kind"].as_str().unwrap_or_default().to_string())
                    .collect();
                cx.check_eq("sources.ndjson.parse_rejections", kinds, vec!["parse".to_string(), "parse".to_string()])?;
                cx.check(
                    "sources.ndjson.delivered",
                    hfs.resource("Patient/nd-1").is_some()
                        && hfs.resource("Patient/nd-4").is_some()
                        && hfs.ledger_len() == 4,
                    format!("ledger {:?}", hfs.ledger().keys().collect::<Vec<_>>()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.fhir_bundle")
            .caps(&["sources.format.fhir_bundle"])
            .about("a Bundle file is one record per entry with urn:uuid references rewritten to Type/id; a single resource is one record")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("bundles", "fhir_bundle", "*.json", "fhir_passthrough.py"))
                    .start()
                    .await?;
                let tx = cx.fixture("sources/transaction.json")?;
                let single = cx.fixture("sources/single_patient.json")?;
                cx.drop_file(&hie, "bundles", "inbox/bundles/tx.json", &tx).await?;
                cx.drop_file(&hie, "bundles", "inbox/bundles/single.json", &single).await?;
                cx.drop_file(&hie, "bundles", "inbox/bundles/norestype.json", b"{\"id\": \"x\"}")
                    .await?;
                let loads = cx.wait_loads_settled(&hie, "bundles", 3, WAIT).await?;
                cx.check_eq(
                    "sources.bundle.entries",
                    named(&loads, "tx.json").and_then(|l| l["records"].as_i64()),
                    Some(3),
                )?;
                let obs = hfs.resource("Observation/bo-1").unwrap_or_default();
                cx.check_eq(
                    "sources.bundle.urn_uuid_rewritten",
                    obs["subject"]["reference"].as_str(),
                    Some("Patient/bp-1"),
                )?;
                let enc = hfs.resource("Encounter/be-1").unwrap_or_default();
                cx.check_eq(
                    "sources.bundle.unknown_reference_kept",
                    (enc["subject"]["reference"].as_str(), enc["partOf"]["reference"].as_str()),
                    (Some("Patient/bp-1"), Some("urn:uuid:7f1c0a52-0009-4000-8000-000000000009")),
                )?;
                cx.check_eq(
                    "sources.bundle.single_resource",
                    (
                        named(&loads, "single.json").and_then(|l| l["records"].as_i64()),
                        hfs.resource("Patient/single-1").is_some(),
                    ),
                    (Some(1), true),
                )?;
                cx.check_eq(
                    "sources.bundle.no_resource_type_unreadable",
                    named(&loads, "norestype.json").and_then(|l| l["status"].as_str()),
                    Some("unreadable"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.hl7v2_line_endings")
            .caps(&["sources.format.hl7v2"])
            .about("HL7 v2 files with \\r, \\n or \\r\\n segment ends: one record per MSH, parsed for the transform")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("adt", "hl7v2", "*.hl7", "hl7_adt_patient.py"))
                    .start()
                    .await?;
                let template = cx.fixture_str("sources/two_adt.hl7")?;
                for (name, end) in [("cr", "\r"), ("lf", "\n"), ("crlf", "\r\n")] {
                    let text = template
                        .replace("{ID}", &name.to_uppercase())
                        .replace("{MRN}", &format!("MRN{}", name.to_uppercase()))
                        .replace('\n', end);
                    cx.drop_file(&hie, "adt", &format!("inbox/adt/{name}.hl7"), text.as_bytes())
                        .await?;
                }
                cx.drop_file(&hie, "adt", "inbox/adt/junk.hl7", b"this is not hl7\n").await?;
                let loads = cx.wait_loads_settled(&hie, "adt", 4, WAIT).await?;
                let counts: Vec<(String, i64, i64)> = ["cr.hl7", "crlf.hl7", "lf.hl7"]
                    .iter()
                    .map(|n| {
                        let l = named(&loads, n).cloned().unwrap_or_default();
                        (n.to_string(), l["records"].as_i64().unwrap_or(-1), l["sent"].as_i64().unwrap_or(-1))
                    })
                    .collect();
                cx.check_eq(
                    "sources.hl7v2.messages_per_file",
                    counts,
                    vec![
                        ("cr.hl7".to_string(), 2, 2),
                        ("crlf.hl7".to_string(), 2, 2),
                        ("lf.hl7".to_string(), 2, 2),
                    ],
                )?;
                let lf = named(&loads, "lf.hl7").cloned().unwrap_or_default();
                let recs = records_of(&hie, lf["id"].as_i64().unwrap_or_default()).await?;
                let first = recs.first().map(|r| r["raw"].clone()).unwrap_or_default();
                cx.check_subset(
                    "sources.hl7v2.record_shape",
                    &first,
                    &json!({"message_type": "ADT^A01", "control_id": "LFA",
                            "sending_application": "LAB", "sending_facility": "NORTH",
                            "receiving_application": "HIE", "receiving_facility": "HFS",
                            "version": "2.5.1"}),
                )?;
                cx.check_eq(
                    "sources.hl7v2.record_lines",
                    recs.iter().map(|r| r["line"].as_i64()).collect::<Vec<_>>(),
                    vec![Some(1), Some(4)],
                )?;
                let mrns: Vec<String> = hfs
                    .state
                    .lock()
                    .unwrap()
                    .identifiers
                    .keys()
                    .filter(|k| k.starts_with("Patient|urn:helios:hie:mrn|"))
                    .cloned()
                    .collect();
                cx.check_eq("sources.hl7v2.patients_delivered", mrns.len(), 6)?;
                let junk = named(&loads, "junk.hl7").cloned().unwrap_or_default();
                cx.check_eq(
                    "sources.hl7v2.no_msh_rejected",
                    (junk["records"].as_i64(), junk["rejected"].as_i64()),
                    (Some(1), Some(1)),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.fhir_by_extension")
            .caps(&["sources.format.fhir", "sources.alert.unreadable_file"])
            .about("format fhir reads each file by its extension; a loose export manifest is a load with no rows; a foreign extension is unreadable with an alert")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let nd = cx.fixture("sources/mixed.ndjson")?;
                let good_nd: Vec<u8> = String::from_utf8(nd.clone())?
                    .lines()
                    .filter(|l| l.starts_with("{\"resourceType\":\"Patient\",\"id\""))
                    .map(|l| format!("{l}\n"))
                    .collect::<String>()
                    .into_bytes();
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("fx", "fhir", "*", "fhir_passthrough.py"))
                    .file("inbox/fx/patients.ndjson", good_nd.clone())
                    .file("inbox/fx/more.jsonl", b"{\"resourceType\":\"Patient\",\"id\":\"jl-1\"}\n".to_vec())
                    .file("inbox/fx/bundle.json", cx.fixture("sources/transaction.json")?)
                    .file("inbox/fx/single.json", cx.fixture("sources/single_patient.json")?)
                    .file("inbox/fx/manifest.json", cx.fixture("sources/export_manifest.json")?)
                    .file("inbox/fx/notes.csv", b"id\n1\n".to_vec())
                    .file("inbox/fx/two-docs.json", good_nd)
                    .start()
                    .await?;
                let loads = cx.wait_loads_settled(&hie, "fx", 7, WAIT).await?;
                let got = |n: &str| {
                    named(&loads, n)
                        .map(|l| (l["status"].as_str().unwrap_or_default().to_string(), l["records"].as_i64().unwrap_or(-1)))
                        .unwrap_or_default()
                };
                cx.check_eq(
                    "sources.fhir.read_by_extension",
                    vec![got("patients.ndjson"), got("more.jsonl"), got("bundle.json"), got("single.json")],
                    vec![
                        ("done".to_string(), 2),
                        ("done".to_string(), 1),
                        ("done".to_string(), 3),
                        ("done".to_string(), 1),
                    ],
                )?;
                let manifest = named(&loads, "manifest.json").cloned().unwrap_or_default();
                cx.check_eq(
                    "sources.fhir.loose_manifest_no_rows",
                    (manifest["status"].as_str(), manifest["records"].as_i64(), manifest["failed"].as_bool()),
                    (Some("done"), Some(0), Some(false)),
                )?;
                let notes = named(&loads, "notes.csv").cloned().unwrap_or_default();
                cx.check_eq(
                    "sources.fhir.foreign_extension_unreadable",
                    (notes["status"].as_str(), notes["error"].as_str()),
                    (Some("unreadable"), Some("not an NDJSON (.ndjson, .jsonl) or JSON (.json) file")),
                )?;
                cx.check_eq(
                    "sources.fhir.ndjson_as_json_unreadable",
                    named(&loads, "two-docs.json").and_then(|l| l["status"].as_str()),
                    Some("unreadable"),
                )?;
                let alerts = alerts_of(&hie, "unreadable_file").await?;
                let about = |n: &str| alerts.iter().any(|a| a["message"].as_str().is_some_and(|m| m.contains(n)));
                cx.check(
                    "sources.fhir.alerts_only_for_unreadable",
                    about("notes.csv") && about("two-docs.json") && !about("manifest.json"),
                    format!("alerts {alerts:?}"),
                )?;
                cx.check(
                    "sources.fhir.all_archived",
                    files_in(&hie, "inbox/fx").is_empty()
                        && files_in(&hie, "inbox/fx/processed").len() == 7,
                    format!("archive {:?}", files_in(&hie, "inbox/fx/processed")),
                )?;
                cx.check_eq(
                    "sources.fhir.bundle_reference_rewritten",
                    hfs.resource("Observation/bo-1").map(|o| o["subject"]["reference"].clone()),
                    Some(json!("Patient/bp-1")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.fhir_reader_dedupe")
            .caps(&["sources.format.fhir"])
            .about("format fhir: content counts as taken only under a name read the same way")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(folder("fx", "fhir", "*", "fhir_passthrough.py")))
                    .start()
                    .await?;
                idle(&cx, &hie, "fx").await?;
                let bytes = b"{\"resourceType\":\"Patient\",\"id\":\"dd-1\"}\n".to_vec();
                put_file(&hie, "inbox/fx/first.txt", &bytes)?;
                let c = check(&cx, &hie, "fx").await?;
                cx.check_eq(
                    "sources.fhir.refused_extension_first",
                    c["files"][0]["status"].as_str(),
                    Some("unreadable"),
                )?;
                put_file(&hie, "inbox/fx/second.ndjson", &bytes)?;
                let c = check(&cx, &hie, "fx").await?;
                let second = c["files"][0].clone();
                cx.check_eq(
                    "sources.fhir.same_bytes_read_under_reading_name",
                    (second["name"].as_str(), second["duplicate_of"].is_null()),
                    (Some("second.ndjson"), true),
                )?;
                put_file(&hie, "inbox/fx/third.jsonl", &bytes)?;
                let c = check(&cx, &hie, "fx").await?;
                let third = c["files"][0].clone();
                cx.check_eq(
                    "sources.fhir.same_reader_is_duplicate",
                    (third["status"].as_str(), third["duplicate_of"].as_i64()),
                    (Some("duplicate"), second["id"].as_i64()),
                )?;
                settle(&cx, &hie, "fx", 3).await?;
                cx.check_eq("sources.fhir.dedupe_delivered_once", hfs.ledger_len(), 1)?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.fhir_definition_rules")
            .caps(&["sources.format.fhir"])
            .about("format fhir takes only the passthrough transform and refuses bulk_from: source_objects")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let mut other = folder("fx", "fhir", "*", "lab_results.py");
                let r1 = hie.post("/api/sources", other.clone()).await?;
                other["transform"] = json!("transforms/fhir_passthrough.py");
                other["delivery"] = json!({"method": "bulk_submit", "bulk_from": "source_objects"});
                let r2 = hie.post("/api/sources", other.clone()).await?;
                let code = |r: &crate::target::Resp| r.json().ok().and_then(|v| v["code"].as_str().map(str::to_string));
                cx.check_eq(
                    "sources.fhir.other_transform_refused",
                    (r1.status, code(&r1)),
                    (400, Some("invalid_definition".to_string())),
                )?;
                cx.check_eq(
                    "sources.fhir.source_objects_refused",
                    (r2.status, code(&r2)),
                    (400, Some("invalid_definition".to_string())),
                )?;
                other["delivery"] = json!({"method": "bulk_submit"});
                let r3 = hie.post("/api/sources", other).await?;
                cx.check_eq("sources.fhir.passthrough_bulk_accepted", r3.status, 201)?;
                cx.check(
                    "sources.fhir.refusals_wrote_nothing",
                    files_in(&hie, "sources") == vec!["fx.yaml".to_string()],
                    format!("sources/ holds {:?}", files_in(&hie, "sources")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.format.fhir_file_refused_at_start")
            .caps(&["sources.format.fhir"])
            .about("a source file with format fhir and another transform stops the engine at start, naming the file")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let out = cx
                    .hie("hie")
                    .source(folder("fx", "fhir", "*", "lab_results.py"))
                    .args(&["check"])
                    .run_to_end()
                    .await?;
                cx.check(
                    "sources.fhir.file_refused_check",
                    out.code != Some(0) && out.all().contains("fx.yaml"),
                    format!("hie check: {:?}\n{}", out.code, out.all()),
                )?;
                let hie = cx
                    .hie("hie-run")
                    .source(folder("fx", "fhir", "*", "lab_results.py"))
                    .no_wait()
                    .start()
                    .await?;
                let h = hie.clone();
                let code = cx
                    .wait_until("the engine to stop", WAIT, move || {
                        let h = h.clone();
                        async move { Ok(h.exited().await) }
                    })
                    .await?;
                cx.check(
                    "sources.fhir.file_refused_run",
                    code.is_some_and(|c| c != 0) && hie.log().contains("fx.yaml"),
                    format!("exit {code:?}"),
                )?;
                Ok(())
            }),
    );
}

// ==== zip drops ==============================================================

fn zips(r: &mut Registry) {
    r.add(
        scn!("sources.zip.folder_drop")
            .caps(&["sources.zip"])
            .about("a zip on a folder source: each entry fitting the format is a load drop.zip!/path; others skipped; the zip ends done and archived")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(folder("z", "csv", "*.zip", "sources_row.py")))
                    .start()
                    .await?;
                idle(&cx, &hie, "z").await?;
                let zip = zip_of(&[
                    ("a.csv", b"id,name\n1,A\n"),
                    ("nested/", b""),
                    ("nested/b.csv", b"id,name\n2,B\n3,BB\n"),
                    ("README.md", b"# drop\n"),
                    ("data.ndjson", b"{}\n"),
                    (".hidden.csv", b"id,name\n9,H\n"),
                    ("__MACOSX/a.csv", b"junk"),
                ])?;
                cx.drop_file(&hie, "z", "inbox/z/drop.zip", &zip).await?;
                let c = check(&cx, &hie, "z").await?;
                cx.check_eq(
                    "sources.zip.entries_found",
                    found_names(&c),
                    vec![
                        "drop.zip".to_string(),
                        "drop.zip!/a.csv".to_string(),
                        "drop.zip!/nested/b.csv".to_string(),
                    ],
                )?;
                let loads = settle(&cx, &hie, "z", 3).await?;
                let zipload = named(&loads, "drop.zip").cloned().unwrap_or_default();
                cx.check_eq(
                    "sources.zip.container_done",
                    (zipload["status"].as_str(), zipload["records"].as_i64(), zipload["failed"].as_bool()),
                    (Some("done"), Some(0), Some(false)),
                )?;
                cx.check_eq(
                    "sources.zip.entry_records",
                    (
                        named(&loads, "drop.zip!/a.csv").and_then(|l| l["sent"].as_i64()),
                        named(&loads, "drop.zip!/nested/b.csv").and_then(|l| l["sent"].as_i64()),
                    ),
                    (Some(1), Some(2)),
                )?;
                cx.check_eq(
                    "sources.zip.archived",
                    files_in(&hie, "inbox/z/processed"),
                    vec![format!("{}-drop.zip", zipload["id"])],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.zip.duplicates")
            .caps(&["sources.zip"])
            .about("a zip taken before is a duplicate; an entry taken before is a duplicate load of its own")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(folder("z", "csv", "*", "sources_row.py")))
                    .start()
                    .await?;
                idle(&cx, &hie, "z").await?;
                let a = b"id,name\n1,A\n";
                let first = zip_of(&[("a.csv", a)])?;
                put_file(&hie, "inbox/z/one.zip", &first)?;
                let c1 = check(&cx, &hie, "z").await?;
                let entry = c1["files"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|f| f["name"] == "one.zip!/a.csv")
                    .cloned()
                    .unwrap_or_default();
                let container = c1["files"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|f| f["name"] == "one.zip")
                    .cloned()
                    .unwrap_or_default();
                put_file(&hie, "inbox/z/copy.zip", &first)?;
                let c2 = check(&cx, &hie, "z").await?;
                cx.check_eq(
                    "sources.zip.same_zip_duplicate",
                    (c2["files"][0]["name"].as_str(), c2["files"][0]["duplicate_of"].as_i64()),
                    (Some("copy.zip"), container["id"].as_i64()),
                )?;
                let second = zip_of(&[("a.csv", a), ("c.csv", b"id,name\n3,C\n")])?;
                put_file(&hie, "inbox/z/two.zip", &second)?;
                let c3 = check(&cx, &hie, "z").await?;
                let dup = c3["files"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|f| f["name"] == "two.zip!/a.csv")
                    .cloned()
                    .unwrap_or_default();
                cx.check_eq(
                    "sources.zip.entry_duplicate",
                    (dup["status"].as_str(), dup["duplicate_of"].as_i64()),
                    (Some("duplicate"), entry["id"].as_i64()),
                )?;
                put_file(&hie, "inbox/z/loose.csv", a)?;
                let c4 = check(&cx, &hie, "z").await?;
                cx.check_eq(
                    "sources.zip.loose_copy_of_entry_duplicate",
                    c4["files"][0]["duplicate_of"].as_i64(),
                    entry["id"].as_i64(),
                )?;
                settle(&cx, &hie, "z", 7).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.zip.broken")
            .caps(&["sources.zip", "sources.alert.unreadable_file"])
            .about("a zip that cannot be opened is unreadable, raises an unreadable_file alert and is archived")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder("z", "csv", "*.zip", "sources_row.py"))
                    .start()
                    .await?;
                let mut zip = zip_of(&[("a.csv", b"id,name\n1,A\n")])?;
                zip.truncate(zip.len() / 2);
                cx.drop_file(&hie, "z", "inbox/z/broken.zip", &zip).await?;
                let loads = cx.wait_loads_settled(&hie, "z", 1, WAIT).await?;
                cx.check_eq(
                    "sources.zip.broken_unreadable",
                    (loads[0]["status"].as_str(), loads[0]["failed"].as_bool()),
                    (Some("unreadable"), Some(true)),
                )?;
                wait_alert(&cx, &hie, "unreadable_file", "broken.zip").await?;
                cx.passed("sources.zip.broken_alert");
                cx.check_eq(
                    "sources.zip.broken_archived",
                    files_in(&hie, "inbox/z/processed"),
                    vec![format!("{}-broken.zip", loads[0]["id"])],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.zip.fhir_export")
            .caps(&["sources.zip", "sources.format.fhir"])
            .about("a zipped FHIR export on a fhir source: NDJSON and Bundle entries are loads; the manifest and a README are skipped")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(on_demand(folder("fx", "fhir", "*.zip", "fhir_passthrough.py")))
                    .start()
                    .await?;
                idle(&cx, &hie, "fx").await?;
                let manifest = cx.fixture("sources/export_manifest.json")?;
                let bundle = cx.fixture("sources/transaction.json")?;
                let zip = zip_of(&[
                    ("export/Patient.ndjson", b"{\"resourceType\":\"Patient\",\"id\":\"zx-1\"}\n{\"resourceType\":\"Patient\",\"id\":\"zx-2\"}\n"),
                    ("export/Observation.jsonl", b"{\"resourceType\":\"Observation\",\"id\":\"zo-1\",\"status\":\"final\",\"code\":{\"text\":\"x\"}}\n"),
                    ("export/bundle.json", &bundle),
                    ("export/manifest.json", &manifest),
                    ("export/README.md", b"# export\n"),
                    ("export/notes.csv", b"id\n1\n"),
                ])?;
                cx.drop_file(&hie, "fx", "inbox/fx/export.zip", &zip).await?;
                let c = check(&cx, &hie, "fx").await?;
                cx.check_eq(
                    "sources.zip.fhir_entries",
                    found_names(&c),
                    vec![
                        "export.zip".to_string(),
                        "export.zip!/export/Observation.jsonl".to_string(),
                        "export.zip!/export/Patient.ndjson".to_string(),
                        "export.zip!/export/bundle.json".to_string(),
                    ],
                )?;
                settle(&cx, &hie, "fx", 4).await?;
                cx.check_eq("sources.zip.fhir_delivered", hfs.ledger_len(), 6)?;
                cx.check_eq(
                    "sources.zip.fhir_no_alert",
                    alerts_of(&hie, "unreadable_file").await?.len(),
                    0,
                )?;
                Ok(())
            }),
    );
}

// ==== S3 =====================================================================

const AK: &str = "AKIAHVSOURCES0000001";
const AK2: &str = "AKIAHVSOURCES0000002";
const ROUTING_SECRET: &str = "hv-routing-secret-0000000000000000000000";

fn keyring(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// Stores an AWS credential through the API; returns its id.
async fn store_credential(hie: &Hie, name: &str, ak: &str, secret: &str) -> Result<String> {
    let v = hie
        .post(
            "/api/secrets",
            json!({"name": name, "kind": "aws",
                   "value": {"access_key_id": ak, "secret_access_key": secret}}),
        )
        .await?
        .ok_json(201)?;
    Ok(v["id"]
        .as_str()
        .context("the stored credential's id")?
        .to_string())
}

/// Sets (or, with `null`, removes) members of an object.
fn merge(target: &mut Value, extra: Value) {
    if let (Some(t), Value::Object(e)) = (target.as_object_mut(), extra) {
        for (k, v) in e {
            if v.is_null() {
                t.remove(&k);
            } else {
                t.insert(k, v);
            }
        }
    }
}

/// An S3 source on a stand-in bucket: CSV rows under `in/`, fast settings,
/// `extra` merged into `source`.
fn s3_source(id: &str, s3: &FakeS3, extra: Value) -> Value {
    let mut source = json!({"type": "s3", "bucket": s3.bucket, "endpoint": s3.engine_endpoint(),
                            "prefix": "in/", "pattern": "*.csv", "poll_seconds": 1,
                            "min_file_age_ms": 0});
    merge(&mut source, extra);
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": source,
        "format": "csv",
        "transform": "transforms/sources_row.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

async fn create_source(hie: &Hie, def: Value) -> Result<()> {
    hie.post("/api/sources", def).await?.ok_json(201)?;
    Ok(())
}

/// Polls `probe` until `done` holds or `limit` passes and returns the last
/// value, so the caller's named assertion reports what was seen.
async fn eventually<T, F, Fut>(
    limit: Duration,
    mut probe: F,
    done: impl Fn(&T) -> bool,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let v = probe().await?;
        if done(&v) || tokio::time::Instant::now() >= deadline {
            return Ok(v);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The keys of a bucket once they equal `want` (or after `WAIT`).
async fn keys_become(s3: &FakeS3, want: &[String]) -> Result<Vec<String>> {
    let s = s3.clone();
    eventually(
        WAIT,
        || {
            let s = s.clone();
            async move { Ok(s.keys()) }
        },
        |k| k.as_slice() == want,
    )
    .await
}

/// A TCP listener that counts connections and closes each at once: shows
/// where a client went without answering it.
struct Sink {
    port: u16,
    hits: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Sink {
    async fn start(cx: &Ctx) -> Result<Sink> {
        let l = tokio::net::TcpListener::bind(format!("{}:0", cx.fake_bind())).await?;
        let port = l.local_addr()?.port();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        let task = tokio::spawn(async move {
            while let Ok((s, _)) = l.accept().await {
                h.fetch_add(1, Ordering::SeqCst);
                drop(s);
            }
        });
        Ok(Sink { port, hits, task })
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts an instance with `env`, tests an S3 connection signed with a
/// stored credential, and returns the region and addressing style of the
/// listing the bucket received (`None` when none arrived).
async fn routed(
    cx: &Ctx,
    s3: &FakeS3,
    case: &str,
    env: &[(&str, &str)],
    extra: Value,
) -> Result<Option<(String, String)>> {
    let mut b = cx.hie(&format!("env-{case}"));
    for (k, v) in env {
        b = b.env(k, v);
    }
    let hie = b.start().await?;
    let name = format!("key-{case}");
    store_credential(&hie, &name, AK, ROUTING_SECRET).await?;
    let before = s3.ops().len();
    let mut source = json!({"type": "s3", "bucket": s3.bucket, "credential": name,
                            "endpoint": s3.engine_endpoint()});
    merge(&mut source, extra);
    hie.post("/api/sources/test", json!({ "source": source }))
        .await?
        .ok_json(200)?;
    let op = s3.ops().into_iter().skip(before).find(|o| o.op == "list");
    hie.stop().await?;
    Ok(op.map(|o| (o.region.unwrap_or_default(), o.style)))
}

/// Tests an S3 connection with no source endpoint from an instance with
/// `env`, and reports which of `sinks` the client reached (the TLS
/// handshake fails there, so the test is abandoned).
async fn endpoint_probe(
    cx: &Ctx,
    case: &str,
    env: &[(&str, &str)],
    sinks: &[&Sink],
) -> Result<Vec<bool>> {
    let mut b = cx.hie(&format!("env-{case}"));
    for (k, v) in env {
        b = b.env(k, v);
    }
    let hie = b.start().await?;
    let name = format!("key-{case}");
    store_credential(&hie, &name, AK, ROUTING_SECRET).await?;
    let h = hie.clone();
    let probe = tokio::spawn(async move {
        h.post(
            "/api/sources/test",
            json!({"source": {"type": "s3", "bucket": "drops", "credential": name,
                              "region": "us-east-1"}}),
        )
        .await
    });
    let hits = eventually(
        WAIT,
        || async { Ok(sinks.iter().map(|s| s.hits()).collect::<Vec<_>>()) },
        |h: &Vec<usize>| h.iter().any(|n| *n > 0),
    )
    .await?;
    probe.abort();
    hie.stop().await?;
    Ok(hits.into_iter().map(|n| n > 0).collect())
}

fn s3(r: &mut Registry) {
    r.add(
        scn!("sources.s3.credentialed")
            .caps(&["sources.s3.credentialed"])
            .about("an S3 source signs every request with its stored credential, takes what its prefix and pattern name, and archives each object as processed/{load id}-{name}")
            .smoke()
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Signed(keyring(&[(AK, &secret)])))
                    .await?;
                s3.put_object("in/a.csv", b"id,name\n1,A\n2,B\n".to_vec());
                s3.put_object("in/deeper/b.csv", b"id,name\n3,C\n".to_vec());
                s3.put_object("in/notes.txt", b"not taken".to_vec());
                s3.put_object("processed/old.csv", b"id,name\n9,Z\n".to_vec());
                s3.put_object("other/c.csv", b"id,name\n8,Y\n".to_vec());
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    s3_source("s3", &s3, json!({"credential": "bucket-key", "region": "eu-west-1"})),
                )
                .await?;
                let loads = cx.wait_loads_settled(&hie, "s3", 2, WAIT).await?;
                cx.check_eq(
                    "sources.s3.taken",
                    names(&loads),
                    vec!["a.csv".to_string(), "b.csv".to_string()],
                )?;
                let id_of = |n: &str| {
                    named(&loads, n)
                        .and_then(|l| l["id"].as_i64())
                        .unwrap_or_default()
                };
                let (aid, bid) = (id_of("a.csv"), id_of("b.csv"));
                let mut want = vec![
                    "in/notes.txt".to_string(),
                    "other/c.csv".to_string(),
                    format!("processed/{aid}-a.csv"),
                    format!("processed/{bid}-b.csv"),
                    "processed/old.csv".to_string(),
                ];
                want.sort();
                cx.check_eq("sources.s3.archived", keys_become(&s3, &want).await?, want)?;
                let mut copies: Vec<(Option<String>, String)> = s3
                    .ops_of("copy")
                    .into_iter()
                    .map(|o| (o.from, o.key))
                    .collect();
                copies.sort();
                cx.check_eq(
                    "sources.s3.archived_by_copy",
                    copies,
                    vec![
                        (Some("in/a.csv".to_string()), format!("processed/{aid}-a.csv")),
                        (Some("in/deeper/b.csv".to_string()), format!("processed/{bid}-b.csv")),
                    ],
                )?;
                let ops = s3.ops();
                cx.check(
                    "sources.s3.every_request_signed",
                    ops.iter().all(|o| {
                        o.refused.is_none()
                            && o.access_key.as_deref() == Some(AK)
                            && o.region.as_deref() == Some("eu-west-1")
                            && !o.presigned
                            && o.style == "path"
                    }),
                    format!("requests {ops:?}"),
                )?;
                cx.check_eq("sources.s3.rows_delivered", hfs.ledger_len(), 3)?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.credential_revision")
            .caps(&["sources.s3.credentialed"])
            .about("a refused key fails the check with the listing reason; a new revision of the credential is used from the next pass")
            .run(|cx| async move {
                let old = cx.canary("old-secret");
                let new = cx.canary("new-secret");
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Signed(keyring(&[(AK2, &new)])))
                    .await?;
                s3.put_object("in/a.csv", b"id,name\n1,A\n".to_vec());
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                let id = store_credential(&hie, "bucket-key", AK, &old).await?;
                create_source(
                    &hie,
                    on_demand(s3_source(
                        "s3",
                        &s3,
                        json!({"credential": "bucket-key", "region": "eu-west-1"}),
                    )),
                )
                .await?;
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.refused_key_fails_listing",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("listing the source failed; the engine log has the details"),
                    ),
                )?;
                let refused: Vec<Option<String>> =
                    s3.ops_of("refused").into_iter().map(|o| o.refused).collect();
                cx.check(
                    "sources.s3.refused_key_seen",
                    !refused.is_empty()
                        && refused
                            .iter()
                            .all(|r| r.as_deref() == Some("InvalidAccessKeyId")),
                    format!("refusals {refused:?}"),
                )?;
                hie.put(
                    &format!("/api/secrets/{id}"),
                    json!({"value": {"access_key_id": AK2, "secret_access_key": new}}),
                )
                .await?
                .ok_json(200)?;
                let before = s3.ops().len();
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.new_revision_next_pass",
                    (c["status"].as_str(), found_names(&c)),
                    (Some("found"), vec!["a.csv".to_string()]),
                )?;
                settle(&cx, &hie, "s3", 1).await?;
                let after: Vec<Option<String>> = s3
                    .ops()
                    .into_iter()
                    .skip(before)
                    .map(|o| o.access_key)
                    .collect();
                cx.check(
                    "sources.s3.signed_with_new_revision",
                    !after.is_empty() && after.iter().all(|k| k.as_deref() == Some(AK2)),
                    format!("access keys after the change {after:?}"),
                )?;
                let meta = hie.get_json(&format!("/api/secrets/{id}")).await?;
                cx.check_subset(
                    "sources.s3.credential_metadata",
                    &meta,
                    &json!({"id": id, "name": "bucket-key", "kind": "aws", "revision": 2, "hint": "0002"}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.anonymous")
            .caps(&["sources.s3.anonymous"])
            .about("an anonymous source sends no signature; read-only it writes nothing, writable it archives unsigned")
            .no_secrets_too()
            .run(|cx| async move {
                let ro = cx
                    .fake_s3("s3-public", "open-data", Access::Public { writes: false })
                    .await?;
                let rw = cx
                    .fake_s3("s3-public-rw", "open-drop", Access::Public { writes: true })
                    .await?;
                ro.put_object("in/a.csv", b"id,name\n1,A\n".to_vec());
                rw.put_object("in/b.csv", b"id,name\n2,B\n".to_vec());
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(
                    &hie,
                    s3_source("ro", &ro, json!({"anonymous": true, "read_only": true})),
                )
                .await?;
                create_source(&hie, s3_source("rw", &rw, json!({"anonymous": true}))).await?;
                cx.wait_loads_settled(&hie, "ro", 1, WAIT).await?;
                let rwl = cx.wait_loads_settled(&hie, "rw", 1, WAIT).await?;
                let signed = ro
                    .server
                    .journal
                    .count(|r| r.header("authorization").is_some())
                    + rw.server
                        .journal
                        .count(|r| r.header("authorization").is_some());
                let refused = ro.ops_of("refused").len() + rw.ops_of("refused").len();
                cx.check_eq("sources.s3.anonymous_unsigned", (signed, refused), (0, 0))?;
                cx.check_eq(
                    "sources.s3.anonymous_read_only_untouched",
                    (ro.writes().len(), ro.keys()),
                    (0, vec!["in/a.csv".to_string()]),
                )?;
                let want = vec![format!("processed/{}-b.csv", rwl[0]["id"])];
                cx.check_eq(
                    "sources.s3.anonymous_archived",
                    keys_become(&rw, &want).await?,
                    want,
                )?;
                cx.check_eq("sources.s3.anonymous_delivered", hfs.ledger_len(), 2)?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.read_only")
            .caps(&["sources.s3.read_only"])
            .about("a read-only source writes nothing, skips what it took by name and size, and records nothing for the same content under a new name")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let s3 = cx
                    .fake_s3("s3", "theirs", Access::Signed(keyring(&[(AK, &secret)])))
                    .await?;
                let a = b"id,name\n1,A\n".to_vec();
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "their-key", AK, &secret).await?;
                create_source(
                    &hie,
                    on_demand(s3_source(
                        "ro",
                        &s3,
                        json!({"credential": "their-key", "read_only": true}),
                    )),
                )
                .await?;
                idle(&cx, &hie, "ro").await?;
                s3.put_object("in/a.csv", a.clone());
                let c = check(&cx, &hie, "ro").await?;
                cx.check_eq(
                    "sources.s3.read_only_taken",
                    found_names(&c),
                    vec!["a.csv".to_string()],
                )?;
                settle(&cx, &hie, "ro", 1).await?;
                let gets = s3.ops_of("get").len();
                let c = check(&cx, &hie, "ro").await?;
                cx.check_eq(
                    "sources.s3.read_only_known_skipped",
                    (c["status"].as_str(), s3.ops_of("get").len()),
                    (Some("nothing_new"), gets),
                )?;
                s3.put_object("in/copy.csv", a);
                let c = check(&cx, &hie, "ro").await?;
                let loads = loads_of(&hie, "ro").await?;
                cx.check_eq(
                    "sources.s3.read_only_same_content_not_recorded",
                    (c["status"].as_str(), loads.len()),
                    (Some("nothing_new"), 1),
                )?;
                s3.put_object("in/b.csv", b"id,name\n2,B\n".to_vec());
                let c = check(&cx, &hie, "ro").await?;
                cx.check_eq(
                    "sources.s3.read_only_new_taken",
                    found_names(&c),
                    vec!["b.csv".to_string()],
                )?;
                settle(&cx, &hie, "ro", 2).await?;
                cx.check_eq(
                    "sources.s3.read_only_writes_nothing",
                    (s3.writes().len(), s3.keys()),
                    (
                        0,
                        vec![
                            "in/a.csv".to_string(),
                            "in/b.csv".to_string(),
                            "in/copy.csv".to_string(),
                        ],
                    ),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.routing_env")
            .caps(&["sources.s3.routing_env"])
            .about("AWS_REGION, then AWS_DEFAULT_REGION, fill a region the source does not set; AWS_ENDPOINT_URL wins over AWS_ENDPOINT; a source endpoint forces path style; an http endpoint from the environment is refused")
            .run(|cx| async move {
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Signed(keyring(&[(AK, ROUTING_SECRET)])))
                    .await?;
                let none = json!({});
                let region = |v: Option<(String, String)>| v.map(|(r, _)| r);
                cx.check_eq(
                    "sources.s3.default_region",
                    region(routed(&cx, &s3, "none", &[], none.clone()).await?),
                    Some("us-east-1".to_string()),
                )?;
                cx.check_eq(
                    "sources.s3.aws_region_first",
                    region(
                        routed(
                            &cx,
                            &s3,
                            "both",
                            &[("AWS_REGION", "eu-north-1"), ("AWS_DEFAULT_REGION", "ap-south-1")],
                            none.clone(),
                        )
                        .await?,
                    ),
                    Some("eu-north-1".to_string()),
                )?;
                cx.check_eq(
                    "sources.s3.default_region_fallback",
                    region(
                        routed(&cx, &s3, "default", &[("AWS_DEFAULT_REGION", "ap-south-1")], none.clone())
                            .await?,
                    ),
                    Some("ap-south-1".to_string()),
                )?;
                cx.check_eq(
                    "sources.s3.empty_routing_value_unset",
                    region(
                        routed(
                            &cx,
                            &s3,
                            "empty",
                            &[("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "ap-south-1")],
                            none.clone(),
                        )
                        .await?,
                    ),
                    Some("ap-south-1".to_string()),
                )?;
                cx.check_eq(
                    "sources.s3.source_region_wins",
                    region(
                        routed(
                            &cx,
                            &s3,
                            "own",
                            &[("AWS_REGION", "eu-north-1")],
                            json!({"region": "sa-east-1"}),
                        )
                        .await?,
                    ),
                    Some("sa-east-1".to_string()),
                )?;
                cx.check_eq(
                    "sources.s3.source_endpoint_path_style",
                    routed(
                        &cx,
                        &s3,
                        "vhost",
                        &[
                            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
                            ("AWS_ENDPOINT_URL", "https://127.0.0.1:9"),
                        ],
                        none.clone(),
                    )
                    .await?
                    .map(|(_, style)| style),
                    Some("path".to_string()),
                )?;
                // Without a source endpoint: where the client goes.
                let (a, b) = (Sink::start(&cx).await?, Sink::start(&cx).await?);
                let host = cx.engine_host().to_string();
                let url_a = format!("https://{host}:{}", a.port);
                let url_b = format!("https://{host}:{}", b.port);
                let seen = endpoint_probe(
                    &cx,
                    "url-wins",
                    &[("AWS_ENDPOINT_URL", &url_a), ("AWS_ENDPOINT", &url_b)],
                    &[&a, &b],
                )
                .await?;
                cx.check_eq("sources.s3.endpoint_url_wins", seen, vec![true, false])?;
                let c = Sink::start(&cx).await?;
                let url_c = format!("https://{host}:{}", c.port);
                let seen =
                    endpoint_probe(&cx, "endpoint", &[("AWS_ENDPOINT", &url_c)], &[&c]).await?;
                cx.check_eq("sources.s3.endpoint_fallback", seen, vec![true])?;
                // A plain-http endpoint from the environment is refused.
                let hie = cx
                    .hie("env-http")
                    .env("AWS_ENDPOINT_URL", &s3.engine_endpoint())
                    .start()
                    .await?;
                store_credential(&hie, "key-http", AK, ROUTING_SECRET).await?;
                let before = s3.server.journal.len();
                let answer = tokio::time::timeout(
                    WAIT,
                    hie.post(
                        "/api/sources/test",
                        json!({"source": {"type": "s3", "bucket": "drops", "credential": "key-http"}}),
                    ),
                )
                .await;
                let reachable = match answer {
                    Ok(Ok(r)) => r.json().ok().and_then(|v| v["reachable"].as_bool()),
                    _ => None,
                };
                cx.check_eq(
                    "sources.s3.env_http_endpoint_refused",
                    (reachable, s3.server.journal.len() - before),
                    (Some(false), 0),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.ambient_keys_ignored")
            .caps(&["sources.s3.ambient_keys_ignored"])
            .about("AWS credential variables are named in a warning, never read: stored credentials sign, anonymous stays unsigned")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ambient_secret = cx.canary("ambient-secret");
                let ambient_token = cx.canary("ambient-token");
                let identity = cx.root().join("web-identity-token");
                std::fs::write(&identity, cx.canary("ambient-identity"))?;
                let ambient = "AKIAHVAMBIENT0000001";
                // The bucket would take the ambient key too: only what signs tells.
                let s3 = cx
                    .fake_s3(
                        "s3",
                        "drops",
                        Access::Signed(keyring(&[(AK, &secret), (ambient, &ambient_secret)])),
                    )
                    .await?;
                let public = cx
                    .fake_s3("s3-public", "open-data", Access::Public { writes: false })
                    .await?;
                s3.put_object("in/a.csv", b"id,name\n1,A\n".to_vec());
                public.put_object("in/b.csv", b"id,name\n2,B\n".to_vec());
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("AWS_ACCESS_KEY_ID", ambient)
                    .env("AWS_SECRET_ACCESS_KEY", &ambient_secret)
                    .env("AWS_SESSION_TOKEN", &ambient_token)
                    .env("AWS_PROFILE", "hv-ambient")
                    .env("AWS_WEB_IDENTITY_TOKEN_FILE", &identity.to_string_lossy())
                    .env("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/hv-ambient")
                    .env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/hv-ambient")
                    .start()
                    .await?;
                cx.wait_log(
                    &hie,
                    "AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, AWS_PROFILE, AWS_WEB_IDENTITY_TOKEN_FILE, AWS_ROLE_ARN, AWS_CONTAINER_CREDENTIALS_RELATIVE_URI set but no longer read",
                    WAIT,
                )
                .await?;
                cx.passed("sources.s3.ambient_keys_named");
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(&hie, s3_source("cred", &s3, json!({"credential": "bucket-key"})))
                    .await?;
                create_source(
                    &hie,
                    s3_source("anon", &public, json!({"anonymous": true, "read_only": true})),
                )
                .await?;
                cx.wait_loads_settled(&hie, "cred", 1, WAIT).await?;
                cx.wait_loads_settled(&hie, "anon", 1, WAIT).await?;
                let keys: Vec<Option<String>> =
                    s3.ops().into_iter().map(|o| o.access_key).collect();
                cx.check(
                    "sources.s3.stored_key_signs",
                    !keys.is_empty() && keys.iter().all(|k| k.as_deref() == Some(AK)),
                    format!("access keys {keys:?}"),
                )?;
                let tokens = s3
                    .server
                    .journal
                    .count(|r| r.header("x-amz-security-token").is_some());
                let signed = public
                    .server
                    .journal
                    .count(|r| r.header("authorization").is_some());
                cx.check_eq(
                    "sources.s3.no_ambient_token_or_signature",
                    (tokens, signed),
                    (0, 0),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.definition_rules")
            .caps(&["sources.s3.definition"])
            .about("an S3 definition names exactly one of credential and anonymous, a queue URL only with credentials, relist_seconds of at least 1; refusals write nothing")
            .no_secrets_too()
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Public { writes: false })
                    .await?;
                let queue = "http://127.0.0.1:9/123456789012/drops";
                let cases = [
                    ("both", json!({"anonymous": true, "credential": "k"}), "anonymous and credential do not go together"),
                    ("neither", json!({}), "say how to reach the bucket"),
                    ("blank", json!({"credential": "  "}), "credential must be the name (1 to 64 characters)"),
                    ("long", json!({"credential": "k".repeat(65)}), "credential must be the name (1 to 64 characters)"),
                    ("queue_not_url", json!({"credential": "k", "queue": "drops"}), "queue must be the SQS queue URL"),
                    ("anonymous_queue", json!({"anonymous": true, "queue": queue}), "anonymous and queue do not go together"),
                    ("relist_zero", json!({"credential": "k", "queue": queue, "relist_seconds": 0}), "relist_seconds must be at least 1"),
                ];
                let mut got = Vec::new();
                for (case, extra, needle) in cases.iter() {
                    let def = s3_source("bad", &s3, extra.clone());
                    for route in ["/api/sources", "/api/sources/test"] {
                        let r = hie.post(route, def.clone()).await?;
                        let v = r.json().unwrap_or_default();
                        got.push((
                            format!("{case} {route}"),
                            r.status,
                            v["code"].as_str().unwrap_or_default().to_string(),
                            v["error"].as_str().is_some_and(|e| e.contains(needle)),
                        ));
                    }
                }
                let want: Vec<(String, u16, String, bool)> = got
                    .iter()
                    .map(|(c, ..)| (c.clone(), 400, "invalid_definition".to_string(), true))
                    .collect();
                cx.check_eq("sources.s3.definition_refusals", got, want)?;
                let unknown = hie
                    .post("/api/sources", s3_source("bad", &s3, json!({"credential": "nobody"})))
                    .await?;
                cx.check_eq(
                    "sources.s3.unknown_credential_refused",
                    (unknown.status, unknown.json()?["code"].as_str().map(str::to_string)),
                    (400, Some("invalid_definition".to_string())),
                )?;
                if cx.profile() == Profile::NoSecrets {
                    let t = hie
                        .post(
                            "/api/sources/test",
                            s3_source("bad", &s3, json!({"credential": "nobody"})),
                        )
                        .await?;
                    cx.check_eq(
                        "sources.s3.no_secrets_test_unavailable",
                        (t.status, t.json()?["code"].as_str().map(str::to_string)),
                        (503, Some("secrets_unavailable".to_string())),
                    )?;
                }
                create_source(
                    &hie,
                    s3_source("open", &s3, json!({"anonymous": true, "read_only": true})),
                )
                .await?;
                cx.passed("sources.s3.anonymous_needs_no_secret_store");
                cx.check_eq(
                    "sources.s3.refusals_wrote_nothing",
                    files_in(&hie, "sources"),
                    vec!["open.yaml".to_string()],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.file_refused_at_start")
            .caps(&["sources.s3.definition"])
            .about("a source file naming both credential and anonymous stops hie check, naming the file")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Public { writes: false })
                    .await?;
                let out = cx
                    .hie("hie")
                    .source(s3_source(
                        "both",
                        &s3,
                        json!({"anonymous": true, "credential": "k"}),
                    ))
                    .args(&["check"])
                    .run_to_end()
                    .await?;
                cx.check(
                    "sources.s3.file_refused_check",
                    out.code.is_some_and(|c| c != 0)
                        && out.all().contains("both.yaml")
                        && out
                            .all()
                            .contains("anonymous and credential do not go together"),
                    format!("hie check: {:?}\n{}", out.code, out.all()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.zip_drop")
            .caps(&["sources.s3.credentialed", "sources.s3.read_only", "sources.zip"])
            .about("a zip in a bucket: its entries are loads; writable, the zip is archived; read-only, nothing is written")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let own = cx
                    .fake_s3("s3", "drops", Access::Signed(ring.clone()))
                    .await?;
                let theirs = cx
                    .fake_s3("s3-theirs", "their-drops", Access::Signed(ring))
                    .await?;
                let zip = zip_of(&[("a.csv", b"id,name\n1,A\n"), ("b.csv", b"id,name\n2,B\n")])?;
                own.put_object("in/drop.zip", zip.clone());
                theirs.put_object("in/drop.zip", zip);
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    s3_source("own", &own, json!({"credential": "bucket-key", "pattern": "*.zip"})),
                )
                .await?;
                create_source(
                    &hie,
                    s3_source(
                        "theirs",
                        &theirs,
                        json!({"credential": "bucket-key", "pattern": "*.zip", "read_only": true}),
                    ),
                )
                .await?;
                let want = vec![
                    "drop.zip".to_string(),
                    "drop.zip!/a.csv".to_string(),
                    "drop.zip!/b.csv".to_string(),
                ];
                let mine = cx.wait_loads_settled(&hie, "own", 3, WAIT).await?;
                let other = cx.wait_loads_settled(&hie, "theirs", 3, WAIT).await?;
                cx.check_eq(
                    "sources.s3.zip_entries",
                    (names(&mine), names(&other)),
                    (want.clone(), want),
                )?;
                let zid = named(&mine, "drop.zip")
                    .map(|l| l["id"].clone())
                    .unwrap_or_default();
                let w = vec![format!("processed/{zid}-drop.zip")];
                cx.check_eq("sources.s3.zip_archived", keys_become(&own, &w).await?, w)?;
                cx.check_eq(
                    "sources.s3.zip_read_only_untouched",
                    (theirs.writes().len(), theirs.keys()),
                    (0, vec!["in/drop.zip".to_string()]),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.s3.fetch_failures")
            .caps(&["sources.s3.credentialed"])
            .about("an object gone before its fetch is skipped and taken once back; a refused fetch fails the check with the reading reason and the next pass takes it")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Signed(keyring(&[(AK, &secret)])))
                    .await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    on_demand(s3_source("s3", &s3, json!({"credential": "bucket-key"}))),
                )
                .await?;
                idle(&cx, &hie, "s3").await?;
                s3.put_object("in/a.csv", b"id,name\n1,A\n".to_vec());
                s3.put_object("in/gone.csv", b"id,name\n2,G\n".to_vec());
                s3.faults
                    .on("GET", "/drops/in/gone.csv", Some(1), Fault::Status(404));
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.gone_object_skipped",
                    (
                        c["status"].as_str(),
                        found_names(&c),
                        s3.keys().contains(&"in/gone.csv".to_string()),
                    ),
                    (Some("found"), vec!["a.csv".to_string()], true),
                )?;
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.gone_object_taken_later",
                    found_names(&c),
                    vec!["gone.csv".to_string()],
                )?;
                s3.put_object("in/c.csv", b"id,name\n3,C\n".to_vec());
                s3.faults
                    .on("GET", "/drops/in/c.csv", Some(1), Fault::Status(403));
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.refused_fetch_fails",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("reading an object from the source failed; the engine log has the details"),
                    ),
                )?;
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.refused_fetch_recovers",
                    found_names(&c),
                    vec!["c.csv".to_string()],
                )?;
                settle(&cx, &hie, "s3", 3).await?;
                Ok(())
            }),
    );

}

// ==== SQS notifications ======================================================

/// A delete hook that records the names of a source's loads at that moment.
fn hook_loads(hie: &Hie, source: &str) -> sqs::Hook {
    let (h, s) = (hie.clone(), source.to_string());
    Arc::new(move || {
        let (h, s) = (h.clone(), s.clone());
        Box::pin(async move {
            match loads_of(&h, &s).await {
                Ok(loads) => json!(names(&loads)),
                Err(e) => json!({"error": e.to_string()}),
            }
        })
    })
}

/// The ids among `ids` some delete removed, and whether each such delete
/// came when the message's object was already a load.
fn deleted_after_store(q: &FakeSqs, ids: &[(&str, &str)]) -> (Vec<String>, bool) {
    let mut seen = Vec::new();
    let mut ok = true;
    for op in q.ops().into_iter().filter(|o| o.op == "delete") {
        for (id, name) in ids {
            if op.messages.iter().any(|m| m == id) {
                ok &= op
                    .observed
                    .as_ref()
                    .and_then(Value::as_array)
                    .is_some_and(|a| a.iter().any(|n| n == name));
                seen.push(id.to_string());
            }
        }
    }
    seen.sort();
    (seen, ok)
}

fn sqs_notifications(r: &mut Registry) {
    r.add(
        scn!("sources.sqs.notifications")
            .caps(&["sources.sqs"])
            .about("with a queue, a pass takes only announced objects (raw or SNS-wrapped events, encoded keys), deletes noise at once and announcements once their objects are stored")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let q = cx.fake_sqs(ring).await?;
                s3.put_object("in/early.csv", b"id,name\n0,E\n".to_vec());
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    s3_source(
                        "q",
                        &s3,
                        json!({"credential": "bucket-key", "region": "eu-west-1",
                               "queue": q.engine_url(), "relist_seconds": 3600}),
                    ),
                )
                .await?;
                cx.wait_loads_settled(&hie, "q", 1, WAIT).await?;
                cx.passed("sources.sqs.listed_at_start");
                q.set_before_delete(Some(hook_loads(&hie, "q")));
                let lists = s3.ops_of("list").len();
                let raw = b"id,name\n1,R\n".to_vec();
                let spaced = b"id,name\n2,S\n".to_vec();
                s3.put_object("in/raw.csv", raw.clone());
                s3.put_object("in/with space.csv", spaced.clone());
                s3.put_object("other/foreign.csv", b"id,name\n3,F\n".to_vec());
                let raw_id = q.send(&sqs::s3_event("drops", "in/raw.csv", raw.len()).to_string());
                let space_id = q.send(
                    &sqs::sns_wrapped(&sqs::s3_event("drops", "in/with space.csv", spaced.len()))
                        .to_string(),
                );
                q.send(&sqs::s3_test_event("drops").to_string());
                let mut removed = sqs::s3_event("drops", "in/raw.csv", raw.len());
                removed["Records"][0]["eventName"] = json!("ObjectRemoved:Delete");
                q.send(&removed.to_string());
                q.send("not json at all");
                q.send(&sqs::s3_event("drops", "other/foreign.csv", 12).to_string());
                q.send(&sqs::s3_event("drops", "in/gone.csv", 12).to_string());
                let loads = cx.wait_loads_settled(&hie, "q", 3, WAIT).await?;
                cx.check_eq(
                    "sources.sqs.announced_taken",
                    names(&loads),
                    vec![
                        "early.csv".to_string(),
                        "raw.csv".to_string(),
                        "with space.csv".to_string(),
                    ],
                )?;
                let qq = q.clone();
                let left = eventually(
                    WAIT,
                    || {
                        let q = qq.clone();
                        async move { Ok(q.remaining()) }
                    },
                    Vec::is_empty,
                )
                .await?;
                cx.check_eq("sources.sqs.queue_drained", left, Vec::<String>::new())?;
                let (seen, ok) =
                    deleted_after_store(&q, &[(&raw_id, "raw.csv"), (&space_id, "with space.csv")]);
                let mut want = vec![raw_id.clone(), space_id.clone()];
                want.sort();
                cx.check_eq("sources.sqs.deleted_after_store", (seen, ok), (want, true))?;
                cx.check_eq("sources.sqs.no_listing_between", s3.ops_of("list").len(), lists)?;
                cx.check(
                    "sources.sqs.foreign_untouched",
                    s3.keys().contains(&"other/foreign.csv".to_string()),
                    "an object outside the prefix was taken",
                )?;
                let ops = q.ops();
                cx.check(
                    "sources.sqs.queue_signed",
                    !ops.is_empty()
                        && ops.iter().all(|o| {
                            o.refused.is_none()
                                && o.access_key.as_deref() == Some(AK)
                                && o.region.as_deref() == Some("eu-west-1")
                        }),
                    format!("queue requests {ops:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.sqs.failed_pass_keeps_messages")
            .caps(&["sources.sqs"])
            .about("a pass that fails deletes no announcement, and what it could not fetch is still taken later")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let q = cx.fake_sqs(ring).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    on_demand(s3_source(
                        "q",
                        &s3,
                        json!({"credential": "bucket-key", "queue": q.engine_url(),
                               "relist_seconds": 2}),
                    )),
                )
                .await?;
                // The listing at start, on an empty bucket.
                let c = check(&cx, &hie, "q").await?;
                cx.check_eq(
                    "sources.sqs.empty_at_start",
                    c["status"].as_str(),
                    Some("nothing_new"),
                )?;
                q.set_before_delete(Some(hook_loads(&hie, "q")));
                let (a, b) = (b"id,name\n1,A\n".to_vec(), b"id,name\n2,B\n".to_vec());
                s3.put_object("in/a.csv", a.clone());
                s3.put_object("in/b.csv", b.clone());
                let a_id = q.send(&sqs::s3_event("drops", "in/a.csv", a.len()).to_string());
                let b_id = q.send(&sqs::s3_event("drops", "in/b.csv", b.len()).to_string());
                s3.faults
                    .on("GET", "/drops/in/b.csv", Some(1), Fault::Status(403));
                let c = check(&cx, &hie, "q").await?;
                cx.check_eq(
                    "sources.sqs.failed_pass",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("reading an object from the source failed; the engine log has the details"),
                    ),
                )?;
                cx.check_eq(
                    "sources.sqs.failed_pass_deletes_nothing",
                    (q.deleted(), q.remaining()),
                    (Vec::<String>::new(), vec![a_id, b_id]),
                )?;
                // The bucket is listed again every relist_seconds: what the failed
                // pass could not fetch is taken whatever became of its message.
                let loads = settle(&cx, &hie, "q", 2).await?;
                cx.check_eq(
                    "sources.sqs.failed_object_taken_later",
                    names(&loads),
                    vec!["a.csv".to_string(), "b.csv".to_string()],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.sqs.relist")
            .caps(&["sources.sqs"])
            .about("with a queue, the bucket is still listed every relist_seconds: an object whose event was lost is taken")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let q = cx.fake_sqs(ring).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    s3_source(
                        "q",
                        &s3,
                        json!({"credential": "bucket-key", "queue": q.engine_url(),
                               "relist_seconds": 2}),
                    ),
                )
                .await?;
                let s = s3.clone();
                cx.wait_until("the listing at start", WAIT, move || {
                    let s = s.clone();
                    async move { Ok((!s.ops_of("list").is_empty()).then_some(())) }
                })
                .await?;
                s3.put_object("in/lost.csv", b"id,name\n1,L\n".to_vec());
                let loads = cx.wait_loads_settled(&hie, "q", 1, WAIT).await?;
                let receives = q.ops().iter().filter(|o| o.op == "receive").count();
                cx.check_eq(
                    "sources.sqs.lost_event_relisted",
                    (names(&loads), s3.ops_of("list").len() >= 2, receives > 0),
                    (vec!["lost.csv".to_string()], true, true),
                )?;
                Ok(())
            }),
    );
}
fn fhir_server(_r: &mut Registry) {}
fn databases(_r: &mut Registry) {}
fn mllp_sources(_r: &mut Registry) {}
fn manifest_definitions(_r: &mut Registry) {}
