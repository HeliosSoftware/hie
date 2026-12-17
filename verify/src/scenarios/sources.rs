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

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::fakes::Fault;
use crate::fakes::mllp::{self, MllpClient};
use crate::fakes::s3::{Access, FakeS3};
use crate::fakes::source_fhir::{FakeSourceFhir, SourceAuth};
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
pub(crate) fn on_demand(mut def: Value) -> Value {
    def["source"]["poll_seconds"] = json!(3600);
    def
}

/// Waits until a source has no pass running or owed, so what a scenario adds
/// next is taken by its own checks only. A check asked for while a pass runs,
/// before that pass reads its checks, is answered by it, and the engine still
/// owes the pass it was asked for, which runs at once. So each answered check
/// is followed by a pause longer than the pass that answered it; a check asked
/// for after that pause finds the engine waiting and leaves nothing owed.
pub(crate) async fn idle(cx: &Ctx, hie: &Hie, source: &str) -> Result<()> {
    for _ in 0..2 {
        let asked = std::time::Instant::now();
        check(cx, hie, source).await?;
        tokio::time::sleep(asked.elapsed() * 2 + Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Asks for a check and waits until it is answered; returns the check.
pub(crate) async fn check(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let id = hie.check_now(source).await?;
    let h = hie.clone();
    cx.wait_until(
        &format!("check {id} of {source} answered"),
        WAIT,
        move || {
            let h = h.clone();
            async move {
                let v = h.get_json(&format!("/api/checks/{id}")).await?;
                Ok((v["status"] != "pending").then_some(v))
            }
        },
    )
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
pub(crate) async fn loads_of(hie: &Hie, source: &str) -> Result<Vec<Value>> {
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
pub(crate) async fn settle(cx: &Ctx, hie: &Hie, source: &str, min: usize) -> Result<Vec<Value>> {
    let (h, src) = (hie.clone(), source.to_string());
    cx.wait_until(
        &format!("{min} settled load(s) of {source}, checking"),
        WAIT,
        move || {
            let (h, src) = (h.clone(), src.clone());
            async move {
                let _ = h
                    .post_empty(&format!("/api/sources/{src}/check-now"))
                    .await?;
                let loads = loads_of(&h, &src).await?;
                let settled = loads.iter().all(|l| {
                    !matches!(l["status"].as_str(), Some("processing") | Some("unpacked"))
                });
                Ok((loads.len() >= min && settled).then_some(loads))
            }
        },
    )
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
pub(crate) async fn records_of(hie: &Hie, load_id: i64) -> Result<Vec<Value>> {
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
                .filter(|e| {
                    e.file_type()
                        .map(|t| t.is_file() || t.is_symlink())
                        .unwrap_or(false)
                })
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
pub(crate) async fn port_reaches(port: u16, open: bool, limit: Duration) -> bool {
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
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv)
                    .await?;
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
                cx.drop_file(&hie, "csv", "inbox/csv/header.csv", &bytes)
                    .await?;
                let loads = cx.wait_loads_settled(&hie, "csv", 1, WAIT).await?;
                cx.check_eq(
                    "sources.csv.header_only",
                    (
                        loads[0]["status"].as_str(),
                        loads[0]["records"].as_i64(),
                        loads[0]["failed"].as_bool(),
                    ),
                    (Some("done"), Some(0), Some(false)),
                )?;
                cx.check_eq(
                    "sources.csv.header_only_nothing_sent",
                    hfs.batches().len(),
                    0,
                )?;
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

pub(crate) async fn create_source(hie: &Hie, def: Value) -> Result<()> {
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
                // The first check may have been answered by the pass at start,
                // which leaves one more pass (with the old key) behind: let it
                // run before the key changes.
                idle(&cx, &hie, "s3").await?;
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
        scn!("sources.s3.raised_whole_object_limit")
            .caps(&["sources.s3.whole_object_limit"])
            .about("a CSV announced by the queue above the size limit raises an alert and stays in the bucket until a listing under a raised limit takes it")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let queue = cx.fake_sqs(ring).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                let mut def = on_demand(s3_source("limited", &s3,
                    json!({"credential": "bucket-key", "queue": queue.engine_url(),
                           "relist_seconds": 3600, "max_whole_object_mib": 1})));
                create_source(&hie, def.clone()).await?;
                quiet(&cx, &hie, "limited").await?;
                let mut csv = b"id,name\n1,Patient\n".to_vec();
                csv.resize(1024 * 1024 + 1, b'\n');
                let lists = s3.ops_of("list").len();
                let notice = sqs::s3_event("drops", "in/large.csv", csv.len());
                s3.put_object("in/large.csv", csv);
                queue.send(&notice.to_string());
                let loads = settle(&cx, &hie, "limited", 1).await?;
                cx.check("sources.s3.whole_object_refused",
                    loads.len() == 1 && loads[0]["status"] == "unreadable"
                        && loads[0]["error"].as_str().is_some_and(|e| e.contains("max_whole_object_mib"))
                        && s3.object("in/large.csv").is_some(),
                    format!("loads {loads:?}, keys {:?}", s3.keys()))?;
                wait_alert(&cx, &hie, "unreadable_file", "large.csv").await?;
                check(&cx, &hie, "limited").await?;
                cx.check_eq("sources.s3.whole_object_queue_refusal",
                    (s3.ops_of("list").len(), queue.remaining()), (lists, Vec::<String>::new()))?;
                let gets = s3.ops_of("get").len();
                hie.restart().await?;
                check(&cx, &hie, "limited").await?;
                cx.check_eq("sources.s3.whole_object_skipped", (s3.ops_of("get").len(), s3.ops_of("list").len() > lists), (gets, true))?;

                let lists = s3.ops_of("list").len();
                def["source"]["max_whole_object_mib"] = json!(2);
                hie.put("/api/sources/limited", def).await?.ok_json(200)?;
                let loads = settle(&cx, &hie, "limited", 2).await?;
                cx.check("sources.s3.whole_object_recovered",
                    loads.len() == 2 && loads.iter().any(|l| l["sent"] == 1)
                        && hfs.ledger_len() == 1 && s3.ops_of("list").len() > lists,
                    format!("loads after raising the limit {loads:?}"))?;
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

    // Asserts docs/sources.md ("A variable set to an empty or blank value
    // counts as unset").
    r.add(
        scn!("sources.s3.empty_routing_value_unset")
            .caps(&["sources.s3.routing_env"])
            .about("an empty or blank AWS_REGION or AWS_DEFAULT_REGION counts as unset: the region comes from the next variable, else us-east-1")
            .run(|cx| async move {
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Signed(keyring(&[(AK, ROUTING_SECRET)])))
                    .await?;
                let mut got = Vec::new();
                for (case, env) in [
                    ("empty-region", [("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "ap-south-1")]),
                    ("blank-region", [("AWS_REGION", "  "), ("AWS_DEFAULT_REGION", "ap-south-1")]),
                    ("empty-both", [("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "")]),
                ] {
                    let region = routed(&cx, &s3, case, &env, json!({})).await?.map(|(r, _)| r);
                    got.push((case.to_string(), region));
                }
                cx.check_eq(
                    "sources.s3.empty_routing_value_unset",
                    got,
                    vec![
                        ("empty-region".to_string(), Some("ap-south-1".to_string())),
                        ("blank-region".to_string(), Some("ap-south-1".to_string())),
                        ("empty-both".to_string(), Some("us-east-1".to_string())),
                    ],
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
            .caps(&["sources.s3.definition", "sources.s3.secrets_unavailable"])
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
            .no_secrets_too()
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
                    .on("GET", "/drops/in/gone.csv", None, Fault::Status(404));
                check(&cx, &hie, "s3").await?;
                let asked = s3
                    .server
                    .journal
                    .count(|r| r.method == "GET" && r.path == "/drops/in/gone.csv");
                cx.check_eq(
                    "sources.s3.gone_object_skipped",
                    (
                        names(&loads_of(&hie, "s3").await?),
                        s3.keys().contains(&"in/gone.csv".to_string()),
                        asked > 0,
                    ),
                    (vec!["a.csv".to_string()], true, true),
                )?;
                s3.faults.clear();
                cx.check_eq(
                    "sources.s3.gone_object_taken_later",
                    names(&settle(&cx, &hie, "s3", 2).await?),
                    vec!["a.csv".to_string(), "gone.csv".to_string()],
                )?;
                s3.put_object("in/c.csv", b"id,name\n3,C\n".to_vec());
                s3.faults
                    .on("GET", "/drops/in/c.csv", None, Fault::Status(403));
                let c = check(&cx, &hie, "s3").await?;
                cx.check_eq(
                    "sources.s3.refused_fetch_fails",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("reading an object from the source failed; the engine log has the details"),
                    ),
                )?;
                s3.faults.clear();
                cx.check_eq(
                    "sources.s3.refused_fetch_recovers",
                    names(&settle(&cx, &hie, "s3", 3).await?),
                    vec!["a.csv".to_string(), "c.csv".to_string(), "gone.csv".to_string()],
                )?;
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

/// For an on-demand source just created: waits until no pass is left to run
/// (see `idle`).
pub(crate) async fn quiet(cx: &Ctx, hie: &Hie, source: &str) -> Result<()> {
    idle(cx, hie, source).await
}

fn sqs_notifications(r: &mut Registry) {
    r.add(
        scn!("sources.sqs.notifications")
            .caps(&["sources.sqs"])
            .about("with a queue, a pass takes only announced objects (raw or SNS-wrapped events, encoded keys), deletes noise (a key with an empty segment included) at once and announcements once their objects are stored")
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
                s3.put_object("in//empty-segment.csv", b"id,name\n4,E\n".to_vec());
                q.send(&sqs::s3_event("drops", "in//empty-segment.csv", 12).to_string());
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
                cx.check_eq(
                    "sources.sqs.empty_segment_skipped",
                    (
                        s3.server.journal.count(|r| r.path.contains("//")),
                        s3.keys().contains(&"in//empty-segment.csv".to_string()),
                    ),
                    (0, true),
                )?;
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
            .about("a pass the bucket refuses one object (403) takes the others, deletes only their announcements and fails; the refused object is still taken later")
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
                // The pass at start may still be on its way: let it run, or it
                // would find the objects below by listing, not by the queue.
                quiet(&cx, &hie, "q").await?;
                q.set_before_delete(Some(hook_loads(&hie, "q")));
                // The fault is in place before anything is announced, so no
                // pass can take b.csv first.
                s3.faults
                    .on("GET", "/drops/in/b.csv", None, Fault::Status(403));
                let (a, b) = (b"id,name\n1,A\n".to_vec(), b"id,name\n2,B\n".to_vec());
                s3.put_object("in/a.csv", a.clone());
                s3.put_object("in/b.csv", b.clone());
                let a_id = q.send(&sqs::s3_event("drops", "in/a.csv", a.len()).to_string());
                let b_id = q.send(&sqs::s3_event("drops", "in/b.csv", b.len()).to_string());
                let c = check(&cx, &hie, "q").await?;
                cx.check_eq(
                    "sources.sqs.failed_pass",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("reading an object from the source failed; the engine log has the details"),
                    ),
                )?;
                // The refused object holds back no other: a.csv is taken and its
                // announcement deleted once it is a load; b.csv's stays.
                cx.check_eq(
                    "sources.sqs.failed_pass_keeps_unfetched",
                    (q.remaining(), deleted_after_store(&q, &[(&a_id, "a.csv")])),
                    (vec![b_id], (vec![a_id.clone()], true)),
                )?;
                s3.faults.clear();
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
        scn!("sources.s3.spool_failure")
            .caps(&["sources.s3.spool"])
            .about("an object read as a stream for $bulk-submit is spooled under bulk_dir: while the spool cannot be written the pass fails, the object is neither taken nor skipped and its announcement stays. After recovery the queue pass takes the object and leaves bulk_dir empty, and the next full listing clears the alert")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let q = cx.fake_sqs(ring).await?;
                // The failed pass leaves the announcement; it comes back soon.
                q.set_visibility(Duration::from_secs(1));
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                let mut def = on_demand(s3_source(
                    "sp",
                    &s3,
                    json!({"credential": "bucket-key", "queue": q.engine_url(),
                           "relist_seconds": 3600, "pattern": "*.ndjson"}),
                ));
                def["format"] = json!("ndjson");
                def["transform"] = json!("transforms/fhir_passthrough.py");
                def["delivery"] = json!({"method": "bulk_submit", "bulk_from": "source_objects",
                                         "initial_backoff_ms": 100, "max_backoff_ms": 400});
                create_source(&hie, def).await?;
                quiet(&cx, &hie, "sp").await?;
                // A file where bulk_dir should be: no spool can be created,
                // whoever the engine runs as.
                let bulk = hie.path("data/bulk");
                if bulk.is_dir() {
                    std::fs::remove_dir_all(&bulk)?;
                }
                std::fs::write(&bulk, b"not a directory")?;
                let body = b"{\"resourceType\":\"Patient\",\"id\":\"sp1\"}\n".to_vec();
                s3.put_object("in/a.ndjson", body.clone());
                let msg = q.send(&sqs::s3_event("drops", "in/a.ndjson", body.len()).to_string());
                let c = check(&cx, &hie, "sp").await?;
                let loads = loads_of(&hie, "sp").await?;
                cx.check(
                    "sources.s3.spool_failure_holds",
                    c["status"] == "failed"
                        && loads.is_empty()
                        && q.remaining() == vec![msg.clone()]
                        && s3.object("in/a.ndjson").is_some(),
                    format!("check {c}, {} load(s), queue {:?}", loads.len(), q.remaining()),
                )?;
                cx.check(
                    "sources.s3.spool_failure_logged",
                    hie.log().contains("spool"),
                    "the engine log does not say the spool failed",
                )?;
                let alerts = alerts_of(&hie, "spool").await?;
                cx.check(
                    "sources.s3.spool_alert_raised",
                    alerts.len() == 1 && alerts[0]["cleared_at"].is_null()
                        && alerts[0]["message"].as_str().is_some_and(|m| {
                            m.contains("spooling in/a.ndjson") && !m.contains("data/bulk")
                        }),
                    format!("spool alerts {alerts:?}"),
                )?;
                std::fs::remove_file(&bulk)?;
                let loads = settle(&cx, &hie, "sp", 1).await?;
                let id = loads[0]["id"].as_i64().unwrap_or_default();
                let h = hie.clone();
                cx.wait_until("the object delivered", WAIT, move || {
                    let h = h.clone();
                    async move {
                        let l = h.get_json(&format!("/api/loads/{id}")).await?;
                        Ok((l["sent"] == 1).then_some(()))
                    }
                })
                .await?;
                let q2 = q.clone();
                cx.wait_until("the announcement deleted", WAIT, move || {
                    let q2 = q2.clone();
                    async move { Ok(q2.remaining().is_empty().then_some(())) }
                })
                .await?;
                let left: Vec<String> = walkdir::WalkDir::new(&bulk)
                    .into_iter()
                    .filter_map(|e| e.ok())
                    .filter(|e| e.file_type().is_file())
                    .map(|e| e.path().display().to_string())
                    .collect();
                cx.check(
                    "sources.s3.spool_recovered",
                    left.is_empty(),
                    format!("left under bulk_dir: {left:?}"),
                )?;
                let id = &alerts[0]["id"];
                check(&cx, &hie, "sp").await?;
                let after_queue = alerts_of(&hie, "spool").await?;
                cx.check("sources.s3.spool_alert_waits_for_listing",
                    after_queue.iter().any(|a| &a["id"] == id && a["cleared_at"].is_null()),
                    format!("alerts after queue recovery {after_queue:?}"))?;

                // A fresh runner lists the bucket before it reads the queue.
                let lists = s3.ops_of("list").len();
                hie.restart().await?;
                check(&cx, &hie, "sp").await?;
                let after_listing = alerts_of(&hie, "spool").await?;
                cx.check("sources.s3.spool_alert_cleared",
                    s3.ops_of("list").len() > lists &&
                        after_listing.iter().any(|a| &a["id"] == id && a["cleared_at"].is_string()),
                    format!("alerts after listing {after_listing:?}"))?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.sqs.failed_message_redelivered")
            .caps(&["sources.sqs.redelivery"])
            .about("the announcement of an object a failed pass could not fetch comes back once its visibility timeout ends, the object is taken from it without a listing, and only then is the message deleted")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let q = cx.fake_sqs(ring).await?;
                q.set_visibility(Duration::from_secs(1));
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    on_demand(s3_source(
                        "q",
                        &s3,
                        json!({"credential": "bucket-key", "queue": q.engine_url(),
                               "relist_seconds": 3600}),
                    )),
                )
                .await?;
                quiet(&cx, &hie, "q").await?;
                let lists = s3.ops_of("list").len();
                q.set_before_delete(Some(hook_loads(&hie, "q")));
                let b = b"id,name\n2,B\n".to_vec();
                s3.faults
                    .on("GET", "/drops/in/b.csv", None, Fault::Status(403));
                s3.put_object("in/b.csv", b.clone());
                let b_id = q.send(&sqs::s3_event("drops", "in/b.csv", b.len()).to_string());
                let c = check(&cx, &hie, "q").await?;
                cx.check_eq(
                    "sources.sqs.redelivery_pass_failed",
                    (c["status"].as_str(), q.deleted(), q.remaining()),
                    (Some("failed"), Vec::<String>::new(), vec![b_id.clone()]),
                )?;
                s3.faults.clear();
                // The message hides for its visibility timeout, then comes back.
                let qq = q.clone();
                let id = b_id.clone();
                cx.wait_until("the announcement visible again", WAIT, move || {
                    let (q, id) = (qq.clone(), id.clone());
                    async move { Ok(q.visible(&id).then_some(())) }
                })
                .await?;
                let loads = settle(&cx, &hie, "q", 1).await?;
                cx.check_eq(
                    "sources.sqs.redelivered_taken",
                    names(&loads),
                    vec!["b.csv".to_string()],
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
                let (seen, ok) = deleted_after_store(&q, &[(&b_id, "b.csv")]);
                let received = q
                    .ops()
                    .iter()
                    .filter(|o| o.op == "receive" && o.messages.contains(&b_id))
                    .count();
                cx.check_eq(
                    "sources.sqs.redelivered_deleted_after_store",
                    (left, seen, ok, received >= 2, s3.ops_of("list").len()),
                    (Vec::<String>::new(), vec![b_id.clone()], true, true, lists),
                )?;
                Ok(())
            }),
    );

    // Asserts docs/sources.md ("the pass that received a message deletes it
    // once every object it announced is in the store"): a later pass that
    // succeeds leaves a failed pass's messages alone.
    r.add(
        scn!("sources.sqs.failed_receipts_not_reused")
            .caps(&["sources.sqs.redelivery"])
            .about("a later pass that succeeds deletes only the announcements of what it stored: the message of an object a failed pass could not fetch stays in the queue")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let ring = keyring(&[(AK, &secret)]);
                let s3 = cx.fake_s3("s3", "drops", Access::Signed(ring.clone())).await?;
                let q = cx.fake_sqs(ring).await?;
                // Long enough that the failed pass's message is not received
                // again during the scenario.
                q.set_visibility(Duration::from_secs(120));
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", AK, &secret).await?;
                create_source(
                    &hie,
                    on_demand(s3_source(
                        "q",
                        &s3,
                        json!({"credential": "bucket-key", "queue": q.engine_url(),
                               "relist_seconds": 3600}),
                    )),
                )
                .await?;
                quiet(&cx, &hie, "q").await?;
                q.set_before_delete(Some(hook_loads(&hie, "q")));
                let b = b"id,name\n2,B\n".to_vec();
                s3.faults
                    .on("GET", "/drops/in/b.csv", None, Fault::Status(403));
                s3.put_object("in/b.csv", b.clone());
                let b_id = q.send(&sqs::s3_event("drops", "in/b.csv", b.len()).to_string());
                let c = check(&cx, &hie, "q").await?;
                cx.check_eq(
                    "sources.sqs.receipts_pass_failed",
                    (c["status"].as_str(), q.deleted()),
                    (Some("failed"), Vec::<String>::new()),
                )?;
                s3.faults.clear();
                let c_bytes = b"id,name\n3,C\n".to_vec();
                s3.put_object("in/c.csv", c_bytes.clone());
                let c_id = q.send(&sqs::s3_event("drops", "in/c.csv", c_bytes.len()).to_string());
                let loads = settle(&cx, &hie, "q", 1).await?;
                let qq = q.clone();
                let id = c_id.clone();
                eventually(
                    WAIT,
                    || {
                        let (q, id) = (qq.clone(), id.clone());
                        async move { Ok(q.remaining().contains(&id)) }
                    },
                    |left| !left,
                )
                .await?;
                let (seen, ok) = deleted_after_store(&q, &[(&b_id, "b.csv")]);
                cx.check_eq(
                    "sources.sqs.failed_pass_message_kept",
                    (names(&loads), q.remaining(), seen, ok),
                    (vec!["c.csv".to_string()], vec![b_id.clone()], Vec::<String>::new(), true),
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
// ==== FHIR server ============================================================

/// A `fhir_server` source on a stand-in server: passthrough to HFS, fast
/// settings, `extra` merged into `source`.
pub(crate) fn fhir_source(id: &str, f: &FakeSourceFhir, types: &[&str], extra: Value) -> Value {
    let mut source = json!({"type": "fhir_server", "url": f.engine_url(), "types": types,
                            "poll_seconds": 1, "page_size": 2});
    merge(&mut source, extra);
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": source,
        "format": "ndjson",
        "transform": "transforms/fhir_passthrough.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

/// `2026-11-20T10:00:{s}Z`.
pub(crate) fn at(s: u32) -> String {
    format!("2026-11-20T10:{:02}:{:02}Z", s / 60, s % 60)
}

/// The `_lastUpdated` parameters of the searches of one type, in order.
fn cursors(f: &FakeSourceFhir, rtype: &str) -> Vec<Option<String>> {
    f.searches(rtype)
        .iter()
        .map(|r| r.query_param("_lastUpdated"))
        .collect()
}

/// The ids a load's records carry (`raw.id`), sorted.
pub(crate) async fn record_ids(hie: &Hie, load: &Value) -> Result<Vec<String>> {
    let mut ids: Vec<String> = records_of(hie, load["id"].as_i64().unwrap_or_default())
        .await?
        .iter()
        .map(|r| match &r["raw"]["id"] {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .collect();
    ids.sort();
    Ok(ids)
}

/// Two on-demand `fhir_server` sources whose servers answer every request with
/// an error that echoes what the engine sent: `bearer` (a bearer token, echoed
/// by the FHIR server) and `cc` (client credentials, the client secret echoed
/// by the token endpoint). Their first passes have failed. Returns the
/// instance, the token and the secret.
async fn echoing_servers(cx: &Ctx) -> Result<(Hie, String, String)> {
    let token = cx.canary("source-token");
    let secret = cx.canary("source-client-secret");
    let outcome = |text: String| Fault::StatusBody {
        status: 400,
        content_type: "application/fhir+json".into(),
        body: json!({"resourceType": "OperationOutcome", "issue": [{"severity": "error",
                     "code": "security", "diagnostics": text}]})
        .to_string(),
        headers: vec![],
    };
    let bearer = cx
        .fake_source_fhir(SourceAuth::Bearer(token.clone()))
        .await?;
    bearer.faults.push(
        |r| r.method == "GET",
        None,
        outcome(format!(
            "request refused; it carried Authorization: Bearer {token}"
        )),
    );
    let cc = cx
        .fake_source_fhir(SourceAuth::ClientCredentials {
            client_id: "hie-puller".into(),
            client_secret: secret.clone(),
            expires_in: 3600,
        })
        .await?;
    cc.faults.on(
        "POST",
        "/token",
        None,
        Fault::StatusBody {
            status: 401,
            content_type: "application/json".into(),
            body: json!({"error": "invalid_client",
                         "error_description": format!("client hie-puller with secret {secret} is locked")})
            .to_string(),
            headers: vec![],
        },
    );
    let hfs = cx.fake_hfs().await?;
    let hie = cx
        .hie("hie")
        .hfs(&hfs)
        .env("HV_SOURCE_TOKEN", &token)
        .env("HV_SOURCE_SECRET", &secret)
        .start()
        .await?;
    create_source(
        &hie,
        on_demand(fhir_source(
            "bearer",
            &bearer,
            &["Patient"],
            json!({"auth": {"method": "bearer", "token_env": "HV_SOURCE_TOKEN"}}),
        )),
    )
    .await?;
    create_source(
        &hie,
        on_demand(fhir_source(
            "cc",
            &cc,
            &["Patient"],
            json!({"auth": {"method": "client_credentials", "token_url": cc.token_url(),
                            "client_id": "hie-puller", "client_secret_env": "HV_SOURCE_SECRET"}}),
        )),
    )
    .await?;
    idle(cx, &hie, "bearer").await?;
    idle(cx, &hie, "cc").await?;
    Ok((hie, token, secret))
}

fn fhir_server(r: &mut Registry) {
    r.add(
        scn!("sources.fhir_server.paging")
            .caps(&["sources.fhir_server.pull"])
            .about("a FHIR server is searched per type by _lastUpdated, page after page; each type is one NDJSON load whatever the format says, and the cursor follows")
            .smoke()
            .run(|cx| async move {
                let f = cx.fake_source_fhir(SourceAuth::Open).await?;
                for n in 1..=5 {
                    f.add("Patient", &format!("p{n}"), &at(n));
                }
                for n in 1..=3 {
                    f.add("Observation", &format!("o{n}"), &at(10 + n));
                }
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(
                    &hie,
                    fhir_source("pull", &f, &["Patient", "Observation"], json!({})),
                )
                .await?;
                let loads = cx.wait_loads_settled(&hie, "pull", 2, WAIT).await?;
                let re = regex::Regex::new(r"^(Patient|Observation)-\d{8}T\d{6}Z\.ndjson$")?;
                let mut got: Vec<(String, i64)> = loads
                    .iter()
                    .map(|l| {
                        let n = l["name"].as_str().unwrap_or_default();
                        let kind = re
                            .captures(n)
                            .map(|c| c[1].to_string())
                            .unwrap_or_else(|| format!("unexpected name {n}"));
                        (kind, l["records"].as_i64().unwrap_or(-1))
                    })
                    .collect();
                got.sort();
                cx.check_eq(
                    "sources.fhir_server.load_per_type",
                    got,
                    vec![("Observation".to_string(), 3), ("Patient".to_string(), 5)],
                )?;
                let first = f.searches("Patient").first().cloned();
                cx.check_eq(
                    "sources.fhir_server.search_shape",
                    first.as_ref().map(|r| {
                        (
                            r.query_param("_sort"),
                            r.query_param("_count"),
                            r.query_param("_lastUpdated"),
                            r.header("accept").map(str::to_string),
                        )
                    }),
                    Some((
                        Some("_lastUpdated".to_string()),
                        Some("2".to_string()),
                        None,
                        Some("application/fhir+json".to_string()),
                    )),
                )?;
                cx.check_eq(
                    "sources.fhir_server.pages_followed",
                    cursors(&f, "Patient").iter().take(3).filter(|c| c.is_none()).count(),
                    3,
                )?;
                cx.check_eq("sources.fhir_server.delivered", hfs.ledger_len(), 8)?;
                let def = hie.get_json("/api/sources/pull").await?;
                cx.check_eq(
                    "sources.fhir_server.format_ndjson",
                    def["format"].as_str(),
                    Some("ndjson"),
                )?;
                f.add("Patient", "p6", &at(30));
                let loads = cx.wait_loads_settled(&hie, "pull", 3, WAIT).await?;
                let newest = loads
                    .iter()
                    .max_by_key(|l| l["id"].as_i64())
                    .cloned()
                    .unwrap_or_default();
                cx.check_eq(
                    "sources.fhir_server.next_pass_new_only",
                    record_ids(&hie, &newest).await?,
                    vec!["p6".to_string()],
                )?;
                let seen = cursors(&f, "Patient");
                let after_first = format!("gt{}", at(5));
                let after_second = format!("gt{}", at(30));
                cx.check(
                    "sources.fhir_server.cursor_follows",
                    seen.iter().skip(3).all(|c| {
                        c.as_deref() == Some(after_first.as_str())
                            || c.as_deref() == Some(after_second.as_str())
                    }) && seen.iter().any(|c| c.as_deref() == Some(after_first.as_str())),
                    format!("Patient searches' _lastUpdated: {seen:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.since_and_max_pages")
            .caps(&["sources.fhir_server.pull"])
            .about("since sets where a source starts; max_pages bounds a pass, and a pass cut with pages left holds back the resources sharing the newest lastUpdated it read for the next")
            .run(|cx| async move {
                let f = cx.fake_source_fhir(SourceAuth::Open).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(
                    &hie,
                    on_demand(fhir_source(
                        "pull",
                        &f,
                        &["Patient"],
                        json!({"since": at(2), "max_pages": 1}),
                    )),
                )
                .await?;
                idle(&cx, &hie, "pull").await?;
                for n in 1..=5 {
                    f.add("Patient", &format!("s{n}"), &at(n));
                }
                let loads = settle(&cx, &hie, "pull", 2).await?;
                let mut by_pass = Vec::new();
                let mut ordered = loads.clone();
                ordered.sort_by_key(|l| l["id"].as_i64());
                for l in &ordered {
                    by_pass.push(record_ids(&hie, l).await?);
                }
                cx.check_eq(
                    "sources.fhir_server.since_respected",
                    by_pass,
                    // The first pass reads s3 and s4 and stops with a page
                    // left: s4, the newest it read, waits with s5.
                    vec![
                        vec!["s3".to_string()],
                        vec!["s4".to_string(), "s5".to_string()],
                    ],
                )?;
                let mut seen = cursors(&f, "Patient");
                seen.dedup();
                cx.check_eq(
                    "sources.fhir_server.cursor_per_pass",
                    seen,
                    vec![
                        Some(format!("gt{}", at(2))),
                        Some(format!("gt{}", at(3))),
                        Some(format!("gt{}", at(5))),
                    ],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.bearer")
            .caps(&["sources.fhir_server.auth"])
            .about("auth method bearer sends the token from token_env on every request; the token is never shown; a refused token fails the pass")
            .run(|cx| async move {
                let token = cx.canary("source-token");
                let f = cx.fake_source_fhir(SourceAuth::Bearer(token.clone())).await?;
                f.add("Patient", "b1", &at(1));
                f.add("Patient", "b2", &at(2));
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HV_SOURCE_TOKEN", &token)
                    .env("HV_WRONG_TOKEN", "not-the-token")
                    .start()
                    .await?;
                create_source(
                    &hie,
                    fhir_source(
                        "pull",
                        &f,
                        &["Patient"],
                        json!({"auth": {"method": "bearer", "token_env": "HV_SOURCE_TOKEN"}}),
                    ),
                )
                .await?;
                let loads = cx.wait_loads_settled(&hie, "pull", 1, WAIT).await?;
                cx.check_eq(
                    "sources.fhir_server.bearer_pulled",
                    record_ids(&hie, &loads[0]).await?,
                    vec!["b1".to_string(), "b2".to_string()],
                )?;
                let all = f.server.journal.all();
                cx.check(
                    "sources.fhir_server.bearer_sent",
                    !all.is_empty() && all.iter().all(|r| r.bearer() == Some(token.as_str())),
                    format!("{} requests, bearers {:?}", all.len(), all.iter().map(|r| r.bearer().is_some()).collect::<Vec<_>>()),
                )?;
                let def = hie.get_json("/api/sources/pull").await?;
                cx.check_eq(
                    "sources.fhir_server.bearer_env_named_only",
                    def["definition"]["source"]["auth"].clone(),
                    json!({"method": "bearer", "token_env": "HV_SOURCE_TOKEN"}),
                )?;
                create_source(
                    &hie,
                    on_demand(fhir_source(
                        "denied",
                        &f,
                        &["Patient"],
                        json!({"auth": {"method": "bearer", "token_env": "HV_WRONG_TOKEN"}}),
                    )),
                )
                .await?;
                let c = check(&cx, &hie, "denied").await?;
                cx.check_eq(
                    "sources.fhir_server.refused_token_fails",
                    (c["status"].as_str(), loads_of(&hie, "denied").await?.len()),
                    (Some("failed"), 0),
                )?;
                cx.wait_log(&hie, "401", WAIT).await?;
                cx.passed("sources.fhir_server.refused_token_logged");
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.client_credentials")
            .caps(&["sources.fhir_server.auth"])
            .about("auth method client_credentials gets a token at token_url with the secret from client_secret_env, caches it across passes and sends it")
            .run(|cx| async move {
                let secret = cx.canary("source-client-secret");
                let f = cx
                    .fake_source_fhir(SourceAuth::ClientCredentials {
                        client_id: "hie-puller".into(),
                        client_secret: secret.clone(),
                        expires_in: 3600,
                    })
                    .await?;
                f.add("Patient", "c1", &at(1));
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HV_SOURCE_SECRET", &secret)
                    .start()
                    .await?;
                create_source(
                    &hie,
                    fhir_source(
                        "pull",
                        &f,
                        &["Patient"],
                        json!({"auth": {"method": "client_credentials", "token_url": f.token_url(),
                                        "client_id": "hie-puller",
                                        "client_secret_env": "HV_SOURCE_SECRET",
                                        "scope": "system/Patient.read"}}),
                    ),
                )
                .await?;
                cx.wait_loads_settled(&hie, "pull", 1, WAIT).await?;
                f.add("Patient", "c2", &at(2));
                cx.wait_loads_settled(&hie, "pull", 2, WAIT).await?;
                let tokens = f.token_requests();
                let form: BTreeMap<String, String> = tokens
                    .first()
                    .map(|r| {
                        url::form_urlencoded::parse(&r.body)
                            .map(|(k, v)| (k.into_owned(), v.into_owned()))
                            .collect()
                    })
                    .unwrap_or_default();
                cx.check_eq(
                    "sources.fhir_server.token_request",
                    (
                        form.get("grant_type").cloned(),
                        form.get("client_id").cloned(),
                        form.get("scope").cloned(),
                    ),
                    (
                        Some("client_credentials".to_string()),
                        Some("hie-puller".to_string()),
                        Some("system/Patient.read".to_string()),
                    ),
                )?;
                cx.check_eq("sources.fhir_server.token_cached", tokens.len(), 1)?;
                let issued = f.issued();
                let searches = f.searches("Patient");
                cx.check(
                    "sources.fhir_server.token_sent",
                    !searches.is_empty()
                        && searches
                            .iter()
                            .all(|r| r.bearer() == issued.first().map(String::as_str)),
                    format!("{} searches, {} tokens issued", searches.len(), issued.len()),
                )?;
                Ok(())
            }),
    );

    // Asserts docs/sources.md: a client-credentials token the server refuses
    // with 401 is dropped, and the request goes once more with a new one in
    // the same pass.
    r.add(
        scn!("sources.fhir_server.refresh_on_401")
            .caps(&["sources.fhir_server.auth"])
            .about("a client_credentials token the server refuses with 401 is discarded, a new one is fetched once, and the same pass pulls with it")
            .run(|cx| async move {
                let secret = cx.canary("source-client-secret");
                let f = cx
                    .fake_source_fhir(SourceAuth::ClientCredentials {
                        client_id: "hie-puller".into(),
                        client_secret: secret.clone(),
                        expires_in: 3600,
                    })
                    .await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HV_SOURCE_SECRET", &secret)
                    .start()
                    .await?;
                create_source(
                    &hie,
                    on_demand(fhir_source(
                        "pull",
                        &f,
                        &["Patient"],
                        json!({"auth": {"method": "client_credentials", "token_url": f.token_url(),
                                        "client_id": "hie-puller",
                                        "client_secret_env": "HV_SOURCE_SECRET"}}),
                    )),
                )
                .await?;
                quiet(&cx, &hie, "pull").await?;
                let first = f.issued();
                cx.check_eq("sources.fhir_server.first_token", first.len(), 1)?;
                f.revoke(&first[0]);
                f.add("Patient", "r1", &at(1));
                let before = f.server.journal.len();
                let c = check(&cx, &hie, "pull").await?;
                let after: Vec<_> = f.server.journal.all().into_iter().skip(before).collect();
                let fetched = after
                    .iter()
                    .filter(|r| r.method == "POST" && r.path == "/token")
                    .count();
                let refused_uses = after
                    .iter()
                    .filter(|r| r.method == "GET" && r.bearer() == Some(first[0].as_str()))
                    .count();
                cx.check_eq(
                    "sources.fhir_server.refreshed_on_401",
                    (c["status"].as_str(), fetched, refused_uses),
                    (Some("found"), 1, 1),
                )?;
                let loads = settle(&cx, &hie, "pull", 1).await?;
                cx.check_eq(
                    "sources.fhir_server.pulled_after_refresh",
                    record_ids(&hie, &loads[0]).await?,
                    vec!["r1".to_string()],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.echoed_secrets_out_of_api")
            .caps(&["sources.fhir_server.error_bodies", "sources.alert.listener"])
            .about("when the server or its token endpoint answers an error whose body echoes the bearer token or the client secret, the failed pass reports a fixed sentence and no API answer (sources, checks, loads, events, alerts, monitoring) carries either")
            // The engine log is asserted by sources.fhir_server.echoed_secrets_withheld.
            .allow(Allow::Canary { canary: "source-token", channel: "log" })
            .allow(Allow::Canary { canary: "source-client-secret", channel: "log" })
            .run(|cx| async move {
                let (hie, token, secret) = echoing_servers(&cx).await?;
                let mut api = BTreeMap::new();
                let fixed = "listing the source failed; the engine log has the details";
                let mut checks = Vec::new();
                for id in ["bearer", "cc"] {
                    let c = check(&cx, &hie, id).await?;
                    let text = c.to_string();
                    api.insert(
                        format!("/api/checks/{}", c["id"]),
                        text.contains(&token) || text.contains(&secret),
                    );
                    checks.push((c["status"].as_str().map(str::to_string), c["reason"].as_str().map(str::to_string)));
                }
                cx.check_eq(
                    "sources.fhir_server.error_pass_fixed_reason",
                    checks,
                    vec![(Some("failed".to_string()), Some(fixed.to_string())); 2],
                )?;
                for path in [
                    "/api/sources",
                    "/api/sources/bearer",
                    "/api/sources/cc",
                    "/api/loads",
                    "/api/events?source=bearer",
                    "/api/events?source=cc",
                    "/api/alerts",
                    "/api/monitoring/status",
                ] {
                    let body = String::from_utf8_lossy(&hie.get(path).await?.body).to_string();
                    api.insert(path.to_string(), body.contains(&token) || body.contains(&secret));
                }
                let listener_alerts = alerts_of(&hie, "listener").await?;
                cx.check("sources.fhir_server.no_listener_alert",
                    listener_alerts.is_empty(),
                    "the outgoing FHIR requests raised an inbound listener alert")?;
                let leaked: Vec<String> =
                    api.into_iter().filter(|(_, l)| *l).map(|(p, _)| p).collect();
                cx.check_eq("sources.fhir_server.echo_not_in_api", leaked, Vec::<String>::new())?;
                Ok(())
            }),
    );

    // Asserts docs/sources.md: what a server or its token endpoint echoes in
    // an error body stays out of the engine log and of the connection test's
    // answer.
    r.add(
        scn!("sources.fhir_server.echoed_secrets_withheld")
            .caps(&["sources.fhir_server.error_bodies"])
            .about("a bearer token or client secret the server or its token endpoint echoes in an error body reaches neither the engine log nor the connection test's answer")
            .run(|cx| async move {
                let (hie, token, secret) = echoing_servers(&cx).await?;
                let mut seen = BTreeMap::new();
                for id in ["bearer", "cc"] {
                    let def = hie.get_json(&format!("/api/sources/{id}")).await?;
                    let r = hie
                        .post("/api/sources/test", json!({"source": def["definition"]["source"]}))
                        .await?;
                    let body = String::from_utf8_lossy(&r.body).to_string();
                    seen.insert(
                        format!("POST /api/sources/test ({id})"),
                        body.contains(&token) || body.contains(&secret),
                    );
                }
                // The failed passes' log lines name their source.
                let h = hie.clone();
                eventually(
                    WAIT,
                    || {
                        let h = h.clone();
                        async move {
                            let log = h.log().snapshot();
                            Ok(["bearer", "cc"].iter().all(|id| {
                                let field = format!("feed={id}");
                                log.iter().any(|l| {
                                    (l.contains("ERROR") || l.contains("WARN")) && l.contains(&field)
                                })
                            }))
                        }
                    },
                    |done| *done,
                )
                .await?;
                seen.insert("engine log: bearer token".to_string(), hie.log().contains(&token));
                seen.insert("engine log: client secret".to_string(), hie.log().contains(&secret));
                let leaked: Vec<String> =
                    seen.into_iter().filter(|(_, l)| *l).map(|(p, _)| p).collect();
                cx.check_eq(
                    "sources.fhir_server.echo_not_in_log_or_test",
                    leaked,
                    Vec::<String>::new(),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.cursor_after_store")
            .caps(&["sources.fhir_server.pull"])
            .about("a page that fails mid-pass fails the check; the cursor has not moved, so the next pass starts over and takes everything")
            .run(|cx| async move {
                let f = cx.fake_source_fhir(SourceAuth::Open).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(&hie, on_demand(fhir_source("pull", &f, &["Patient"], json!({}))))
                    .await?;
                idle(&cx, &hie, "pull").await?;
                for n in 1..=4 {
                    f.add("Patient", &format!("k{n}"), &at(n));
                }
                f.faults.push(
                    |r| r.path == "/Patient" && r.query.contains("_hv_offset=2"),
                    None,
                    Fault::Status(500),
                );
                let c = check(&cx, &hie, "pull").await?;
                cx.check_eq(
                    "sources.fhir_server.failed_page_fails_pass",
                    (c["status"].as_str(), c["reason"].as_str(), loads_of(&hie, "pull").await?.len()),
                    (
                        Some("failed"),
                        Some("listing the source failed; the engine log has the details"),
                        0,
                    ),
                )?;
                f.faults.clear();
                let loads = settle(&cx, &hie, "pull", 1).await?;
                cx.check(
                    "sources.fhir_server.cursor_not_moved",
                    cursors(&f, "Patient")
                        .iter()
                        .all(|c| c.is_none() || *c == Some(format!("gt{}", at(4)))),
                    format!("_lastUpdated of the searches {:?}", cursors(&f, "Patient")),
                )?;
                cx.check_eq(
                    "sources.fhir_server.all_taken_after_failure",
                    record_ids(&hie, &loads[0]).await?,
                    vec!["k1".to_string(), "k2".to_string(), "k3".to_string(), "k4".to_string()],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.connection_test")
            .caps(&["sources.fhir_server.connection_test"])
            .about("testing a FHIR server reads /metadata and counts what waits per type, asking for a count where pages carry no total")
            .run(|cx| async move {
                let f = cx.fake_source_fhir(SourceAuth::Open).await?;
                f.add("Patient", "t1", &at(1));
                f.add("Patient", "t2", &at(3));
                f.add("Observation", "t3", &at(5));
                let hie = cx.hie("hie").start().await?;
                let body = json!({"source": {"type": "fhir_server", "url": f.engine_url(),
                                             "types": ["Patient", "Observation"]}});
                let v = hie.post("/api/sources/test", body.clone()).await?.ok_json(200)?;
                cx.check_eq(
                    "sources.test.fhir_server_counts",
                    (
                        v["reachable"].as_bool(),
                        v["objects"].as_u64(),
                        v["newest"].as_str(),
                        v["newest_at"].as_str(),
                    ),
                    (Some(true), Some(3), Some("Observation"), Some(at(5).as_str())),
                )?;
                let paths: Vec<String> = f.server.journal.all().iter().map(|r| r.target()).collect();
                cx.check(
                    "sources.test.fhir_server_requests",
                    paths.first().map(String::as_str) == Some("/metadata")
                        && paths.len() >= 3
                        && paths.iter().skip(1).all(|p| p.contains("_sort=-_lastUpdated") && p.contains("_count=1")),
                    format!("requests {paths:?}"),
                )?;
                f.set_totals(false);
                let before = f.server.journal.len();
                let v = hie.post("/api/sources/test", body).await?.ok_json(200)?;
                let counted = f
                    .server
                    .journal
                    .all()
                    .iter()
                    .skip(before)
                    .filter(|r| r.query_param("_summary").as_deref() == Some("count"))
                    .count();
                cx.check_eq(
                    "sources.test.fhir_server_summary_count",
                    (v["objects"].as_u64(), counted),
                    (Some(3), 2),
                )?;
                let v = hie
                    .post(
                        "/api/sources/test",
                        json!({"source": {"type": "fhir_server", "url": "http://127.0.0.1:9",
                                          "types": ["Patient"]}}),
                    )
                    .await?
                    .ok_json(200)?;
                cx.check_eq(
                    "sources.test.fhir_server_unreachable",
                    v["reachable"].as_bool(),
                    Some(false),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.definition_rules")
            .caps(&["sources.fhir_server.pull"])
            .about("a fhir_server definition needs an http(s) url, resource types, page_size and max_pages of at least 1, and refuses bulk_from: source_objects")
            .run(|cx| async move {
                let f = cx.fake_source_fhir(SourceAuth::Open).await?;
                let hie = cx.hie("hie").start().await?;
                let cases = [
                    ("url", json!({"url": "ftp://example"}), "url must start with http:// or https://"),
                    ("types", json!({"types": []}), "needs at least one resource type"),
                    ("type", json!({"types": ["Pat ient"]}), "is not a resource type"),
                    ("page_size", json!({"page_size": 0}), "page_size and max_pages must be at least 1"),
                ];
                let mut got = Vec::new();
                for (case, extra, needle) in cases.iter() {
                    let r = hie
                        .post("/api/sources", fhir_source("bad", &f, &["Patient"], extra.clone()))
                        .await?;
                    let v = r.json().unwrap_or_default();
                    got.push((
                        case.to_string(),
                        r.status,
                        v["code"].as_str().unwrap_or_default().to_string(),
                        v["error"].as_str().is_some_and(|e| e.contains(needle)),
                    ));
                }
                let mut bulk = fhir_source("bad", &f, &["Patient"], json!({}));
                bulk["delivery"] = json!({"method": "bulk_submit", "bulk_from": "source_objects"});
                let r = hie.post("/api/sources", bulk).await?;
                let v = r.json().unwrap_or_default();
                got.push((
                    "source_objects".to_string(),
                    r.status,
                    v["code"].as_str().unwrap_or_default().to_string(),
                    v["error"].as_str().is_some_and(|e| e.contains("has no file for HFS to fetch")),
                ));
                let want: Vec<(String, u16, String, bool)> = got
                    .iter()
                    .map(|(c, ..)| (c.clone(), 400, "invalid_definition".to_string(), true))
                    .collect();
                cx.check_eq("sources.fhir_server.definition_refusals", got, want)?;
                cx.check(
                    "sources.fhir_server.refusals_wrote_nothing",
                    files_in(&hie, "sources").is_empty(),
                    format!("sources/ holds {:?}", files_in(&hie, "sources")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.equal_timestamp_cut")
            .caps(&["sources.fhir_server.pull"])
            .about("resources sharing one lastUpdated across a max_pages cut come whole in one pass; the pages after them still wait for the next passes")
            .run(|cx| async move {
                let f = cx.fake_source_fhir(SourceAuth::Open).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(
                    &hie,
                    on_demand(fhir_source("pull", &f, &["Patient"], json!({"max_pages": 1}))),
                )
                .await?;
                idle(&cx, &hie, "pull").await?;
                // Pages of two: tie1 tie2 | tie3 n2 | n3 n4. The first page
                // shares one instant, so the first pass reads on until it
                // ends, then stops with a page left and holds back n2.
                for id in ["tie1", "tie2", "tie3"] {
                    f.add("Patient", id, &at(1));
                }
                for n in 2..=4 {
                    f.add("Patient", &format!("n{n}"), &at(n));
                }
                let loads = settle(&cx, &hie, "pull", 3).await?;
                let mut ordered = loads.clone();
                ordered.sort_by_key(|l| l["id"].as_i64());
                let mut by_pass = Vec::new();
                for l in &ordered {
                    by_pass.push(record_ids(&hie, l).await?);
                }
                let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
                cx.check_eq(
                    "sources.fhir_server.tied_all_arrive",
                    by_pass,
                    vec![s(&["tie1", "tie2", "tie3"]), s(&["n2"]), s(&["n3", "n4"])],
                )?;
                Ok(())
            }),
    );
}

// ==== SQL databases ==========================================================

/// The lab table the database scenarios read: SQLite in a file of the
/// scenario on the SQLite profile, the scenario's own PostgreSQL database on
/// the postgres profile. Returns the URL the engine is given.
async fn lab_db(cx: &Ctx) -> Result<String> {
    if cx.is_postgres() {
        lab_pg(cx).await
    } else {
        lab_sqlite(cx)
    }
}

async fn lab_pg(cx: &Ctx) -> Result<String> {
    let url = cx
        .pg_url()
        .context("the postgres profile has a database URL")?;
    let client = pg_client(&url).await?;
    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS hv_lab_rows (id BIGINT PRIMARY KEY, mrn TEXT NOT NULL, \
             value DOUBLE PRECISION NOT NULL, batch BIGINT NOT NULL DEFAULT 0)",
        )
        .await?;
    Ok(url)
}

/// The lab table in a SQLite file of the scenario, whatever the profile.
fn lab_sqlite(cx: &Ctx) -> Result<String> {
    let path = cx.root().join("lab.db");
    let conn = rusqlite::Connection::open(&path)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS hv_lab_rows (id INTEGER PRIMARY KEY, mrn TEXT NOT NULL, \
         value REAL NOT NULL, batch INTEGER NOT NULL DEFAULT 0)",
    )?;
    Ok(format!("sqlite://{}", path.display()))
}

async fn pg_client(url: &str) -> Result<tokio_postgres::Client> {
    let (client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

/// Adds `(id, batch)` rows to the lab table (mrn `M{id}`, value `id + 0.5`).
async fn add_rows(url: &str, rows: &[(i64, i64)]) -> Result<()> {
    if !url.starts_with("sqlite:") {
        let client = pg_client(url).await?;
        for (id, batch) in rows {
            client
                .execute(
                    "INSERT INTO hv_lab_rows (id, mrn, value, batch) VALUES ($1, $2, $3, $4)",
                    &[id, &format!("M{id}"), &(*id as f64 + 0.5), batch],
                )
                .await?;
        }
    } else {
        let path = url.trim_start_matches("sqlite://");
        let conn = rusqlite::Connection::open(path)?;
        for (id, batch) in rows {
            conn.execute(
                "INSERT INTO hv_lab_rows (id, mrn, value, batch) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![id, format!("M{id}"), *id as f64 + 0.5, batch],
            )?;
        }
    }
    Ok(())
}

fn db_source(id: &str, query: &str, cursor_column: &str, extra: Value) -> Value {
    let mut source = json!({"type": "database", "url_env": "HV_LAB_DB", "query": query,
                            "cursor_column": cursor_column, "poll_seconds": 3600});
    merge(&mut source, extra);
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": source,
        "format": "ndjson",
        "transform": "transforms/sources_row.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

const LAB_QUERY: &str =
    "SELECT id, mrn, value FROM hv_lab_rows WHERE id > {cursor} ORDER BY id LIMIT 2";

/// The `id`s of a load's rows, in order.
async fn row_ids(hie: &Hie, load: &Value) -> Result<Vec<i64>> {
    Ok(records_of(hie, load["id"].as_i64().unwrap_or_default())
        .await?
        .iter()
        .map(|r| r["raw"]["id"].as_i64().unwrap_or(-1))
        .collect())
}

/// Loads of a source in the order they were recorded.
async fn loads_in_order(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    let mut loads = loads_of(hie, source).await?;
    loads.sort_by_key(|l| l["id"].as_i64());
    Ok(loads)
}

fn databases(r: &mut Registry) {
    r.add(
        scn!("sources.database.cursor")
            .caps(&["sources.database"])
            .about("a SQL source runs its query past the cursor, run after run up to max_runs, as one NDJSON load per pass; the cursor moves only past stored rows")
            .smoke()
            .run(|cx| async move {
                let url = lab_db(&cx).await?;
                add_rows(&url, &[(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)]).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).env("HV_LAB_DB", &url).start().await?;
                create_source(&hie, db_source("lab", LAB_QUERY, "id", json!({})))
                    .await?;
                create_source(
                    &hie,
                    db_source("capped", LAB_QUERY, "id", json!({"max_runs": 1})),
                )
                .await?;
                let lab = settle(&cx, &hie, "lab", 1).await?;
                let re = regex::Regex::new(r"^lab-\d{8}T\d{6}Z\.ndjson$")?;
                cx.check(
                    "sources.database.load_name",
                    lab[0]["name"].as_str().is_some_and(|n| re.is_match(n)),
                    format!("load {}", lab[0]["name"]),
                )?;
                cx.check_eq(
                    "sources.database.runs_in_one_pass",
                    row_ids(&hie, &lab[0]).await?,
                    vec![1, 2, 3, 4, 5],
                )?;
                let recs = records_of(&hie, lab[0]["id"].as_i64().unwrap_or_default()).await?;
                cx.check_eq(
                    "sources.database.row_as_record",
                    recs.first().map(|r| r["raw"].clone()),
                    Some(json!({"id": 1, "mrn": "M1", "value": 1.5})),
                )?;
                add_rows(&url, &[(6, 0), (7, 0)]).await?;
                let c = check(&cx, &hie, "lab").await?;
                cx.check_eq("sources.database.new_rows_found", c["status"].as_str(), Some("found"))?;
                let lab = settle(&cx, &hie, "lab", 2).await?;
                let mut ordered = lab.clone();
                ordered.sort_by_key(|l| l["id"].as_i64());
                cx.check_eq(
                    "sources.database.cursor_persisted",
                    row_ids(&hie, &ordered[1]).await?,
                    vec![6, 7],
                )?;
                let c = check(&cx, &hie, "lab").await?;
                cx.check_eq("sources.database.nothing_past_cursor", c["status"].as_str(), Some("nothing_new"))?;
                // max_runs: 1 takes one LIMIT's worth per pass.
                let mut per_pass = Vec::new();
                for n in 1..=4 {
                    let loads = settle(&cx, &hie, "capped", n).await?;
                    per_pass = Vec::new();
                    for l in loads_in_order(&hie, "capped").await? {
                        per_pass.push(row_ids(&hie, &l).await?);
                    }
                    if loads.len() < n {
                        break;
                    }
                }
                cx.check_eq(
                    "sources.database.max_runs",
                    per_pass,
                    vec![vec![1, 2], vec![3, 4], vec![5, 6], vec![7]],
                )?;
                cx.check_eq("sources.database.delivered", hfs.ledger_len(), 7)?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.database.shared_cursor_warning")
            .caps(&["sources.database"])
            .about("a run whose rows all share the cursor value is logged as a warning: rows beyond LIMIT with that value are skipped")
            .run(|cx| async move {
                // A SQLite source on every profile: the warning is what is checked
                // here, and a PostgreSQL source's are not logged (reported apart).
                let url = lab_sqlite(&cx)?;
                add_rows(&url, &[(1, 1), (2, 1), (3, 1), (4, 2)]).await?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).env("HV_LAB_DB", &url).start().await?;
                create_source(
                    &hie,
                    db_source(
                        "batches",
                        "SELECT id, batch FROM hv_lab_rows WHERE batch > {cursor} ORDER BY batch, id LIMIT 2",
                        "batch",
                        json!({}),
                    ),
                )
                .await?;
                let loads = settle(&cx, &hie, "batches", 1).await?;
                cx.wait_log(&hie, "every row of a run shares the cursor value", WAIT).await?;
                cx.passed("sources.database.shared_cursor_warned");
                cx.check_eq(
                    "sources.database.shared_cursor_rows",
                    row_ids(&hie, &loads[0]).await?,
                    vec![1, 2, 4],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.database.recovery_and_test")
            .caps(&["sources.database", "sources.database.connection_test"])
            .about("a database that cannot be opened fails the check with the listing reason and is tried again; the connection test runs the query once from cursor_start")
            .run(|cx| async move {
                let url = lab_db(&cx).await?;
                add_rows(&url, &[(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)]).await?;
                let late = cx.root().join("late.db");
                let late_url = format!("sqlite://{}?mode=ro", late.display());
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HV_LAB_DB", &url)
                    .env("HV_LATE_DB", &late_url)
                    .start()
                    .await?;
                create_source(
                    &hie,
                    db_source("late", LAB_QUERY, "id", json!({"url_env": "HV_LATE_DB"})),
                )
                .await?;
                let c = check(&cx, &hie, "late").await?;
                cx.check_eq(
                    "sources.database.unreachable_fails",
                    (c["status"].as_str(), c["reason"].as_str()),
                    (
                        Some("failed"),
                        Some("listing the source failed; the engine log has the details"),
                    ),
                )?;
                {
                    let conn = rusqlite::Connection::open(&late)?;
                    conn.execute_batch(
                        "CREATE TABLE hv_lab_rows (id INTEGER PRIMARY KEY, mrn TEXT, value REAL, batch INTEGER);
                         INSERT INTO hv_lab_rows VALUES (1, 'L1', 0.5, 0);",
                    )?;
                }
                let c = check(&cx, &hie, "late").await?;
                cx.check_eq("sources.database.recovers", c["status"].as_str(), Some("found"))?;
                settle(&cx, &hie, "late", 1).await?;
                let test = |extra: Value| {
                    let hie = hie.clone();
                    async move {
                        let def = db_source("t", LAB_QUERY, "id", extra);
                        hie.post("/api/sources/test", json!({"source": def["source"]}))
                            .await?
                            .ok_json(200)
                    }
                };
                let v = test(json!({"cursor_start": "3"})).await?;
                cx.check_eq(
                    "sources.test.database_counts",
                    (v["reachable"].as_bool(), v["objects"].as_u64(), v["newest"].as_str()),
                    (Some(true), Some(2), Some("id = 5")),
                )?;
                let v = test(json!({"url_env": "HV_LATE_DB", "query": "SELECT id FROM nowhere WHERE id > {cursor}"})).await?;
                cx.check_eq(
                    "sources.test.database_query_fails",
                    v["reachable"].as_bool(),
                    Some(false),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.database.definition_rules")
            .caps(&["sources.database"])
            .about("a database definition names url_env, a query with {cursor}, a column name and max_runs of at least 1, and refuses bulk_from: source_objects")
            .run(|cx| async move {
                let hie = cx.hie("hie").env("HV_LAB_DB", "sqlite::memory:").start().await?;
                let cases = [
                    ("url_env", json!({"url_env": " "}), "url_env names the environment variable"),
                    ("cursor", json!({"query": "SELECT id FROM t"}), "the query must use {cursor}"),
                    ("column", json!({"cursor_column": "id; drop"}), "cursor_column must be a column name"),
                    ("max_runs", json!({"max_runs": 0}), "max_runs must be at least 1"),
                ];
                let mut got = Vec::new();
                for (case, extra, needle) in cases.iter() {
                    let r = hie
                        .post("/api/sources", db_source("bad", LAB_QUERY, "id", extra.clone()))
                        .await?;
                    let v = r.json().unwrap_or_default();
                    got.push((
                        case.to_string(),
                        r.status,
                        v["code"].as_str().unwrap_or_default().to_string(),
                        v["error"].as_str().is_some_and(|e| e.contains(needle)),
                    ));
                }
                let mut bulk = db_source("bad", LAB_QUERY, "id", json!({}));
                bulk["delivery"] = json!({"method": "bulk_submit", "bulk_from": "source_objects"});
                let r = hie.post("/api/sources", bulk).await?;
                let v = r.json().unwrap_or_default();
                got.push((
                    "source_objects".to_string(),
                    r.status,
                    v["code"].as_str().unwrap_or_default().to_string(),
                    v["error"].as_str().is_some_and(|e| e.contains("has no file for HFS to fetch")),
                ));
                let want: Vec<(String, u16, String, bool)> = got
                    .iter()
                    .map(|(c, ..)| (c.clone(), 400, "invalid_definition".to_string(), true))
                    .collect();
                cx.check_eq("sources.database.definition_refusals", got, want)?;
                cx.check(
                    "sources.database.refusals_wrote_nothing",
                    files_in(&hie, "sources").is_empty(),
                    format!("sources/ holds {:?}", files_in(&hie, "sources")),
                )?;
                Ok(())
            }),
    );
}

// ==== MLLP ===================================================================

pub(crate) fn mllp_source(id: &str, port: u16) -> Value {
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": {"type": "mllp", "listen": format!("127.0.0.1:{port}"),
                   "spool": format!("spool/{id}"), "poll_seconds": 1},
        "format": "hl7v2",
        "transform": "transforms/hl7_adt_patient.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

/// Waits until the port accepts connections, as a named assertion.
pub(crate) async fn listening(cx: &Ctx, port: u16) -> Result<()> {
    cx.check(
        "sources.mllp.listening",
        port_reaches(port, true, WAIT).await,
        format!("nothing listens on {port}"),
    )
}

/// The files of the spool and of its archive, by name.
fn spool_files(hie: &Hie, id: &str) -> Vec<String> {
    let mut v = files_in(hie, &format!("spool/{id}"));
    v.extend(files_in(hie, &format!("spool/{id}/processed")));
    v
}

fn mllp_sources(r: &mut Registry) {
    r.add(
        scn!("sources.mllp.ack_after_spool")
            .caps(&["sources.mllp"])
            .about("an MLLP message is written to the spool before it is acknowledged AA; the ACK answers its sender, trigger, control id and version; the spool file is one load")
            .smoke()
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                listening(&cx, port).await?;
                let message = mllp::adt_a01("MSG001", "MRN001", "Doe");
                let ack = mllp::send_once(port, &message).await?;
                let spooled = spool_files(&hie, "adt");
                cx.check_eq(
                    "sources.mllp.ack_aa",
                    (ack.code.as_str(), ack.control_id.as_str(), ack.text.as_str()),
                    ("AA", "MSG001", ""),
                )?;
                let msh: Vec<String> = ack
                    .raw
                    .split('\r')
                    .next()
                    .unwrap_or_default()
                    .split('|')
                    .map(str::to_string)
                    .collect();
                cx.check_eq(
                    "sources.mllp.ack_header",
                    (
                        msh.get(2).cloned(),
                        msh.get(3).cloned(),
                        msh.get(4).cloned(),
                        msh.get(5).cloned(),
                        msh.get(8).cloned(),
                        msh.get(11).cloned(),
                    ),
                    (
                        Some("HIE".to_string()),
                        Some("HIE".to_string()),
                        Some("LAB".to_string()),
                        Some("NORTH".to_string()),
                        Some("ACK^A01^ACK".to_string()),
                        Some("2.5.1".to_string()),
                    ),
                )?;
                let re = regex::Regex::new(r"^(\d+-)?\d{14}\.\d{3}-0000-MSG001\.hl7$")?;
                cx.check(
                    "sources.mllp.spooled_before_ack",
                    spooled.iter().any(|n| re.is_match(n)),
                    format!("spool at the ACK: {spooled:?}"),
                )?;
                let loads = cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                let load = &loads[0];
                let recs = records_of(&hie, load["id"].as_i64().unwrap_or_default()).await?;
                cx.check_eq(
                    "sources.mllp.message_is_load",
                    (
                        load["records"].as_i64(),
                        load["sent"].as_i64(),
                        recs.first().map(|r| r["raw"]["control_id"].clone()),
                    ),
                    (Some(1), Some(1), Some(json!("MSG001"))),
                )?;
                cx.check(
                    "sources.mllp.patient_delivered",
                    hfs.state
                        .lock()
                        .unwrap()
                        .identifiers
                        .keys()
                        .any(|k| k.ends_with("|MRN001")),
                    "no Patient with MRN001 reached HFS",
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.ar_and_ae")
            .caps(&["sources.mllp"])
            .about("bytes that are not HL7 or not UTF-8 are answered AR and dropped, on a connection that stays open; a message that cannot be stored is answered AE and kept by its sender")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                listening(&cx, port).await?;
                let mut c = MllpClient::connect(port).await?;
                let not_hl7 = c.send("hello, this is not HL7").await?;
                c.write(&mllp::frame_bytes(&[0x4d, 0x53, 0x48, 0xff, 0xfe, 0x7c])).await?;
                let not_utf8 = c.read_ack().await?;
                cx.check_eq(
                    "sources.mllp.ar_not_hl7",
                    (not_hl7.code.as_str(), not_hl7.control_id.as_str()),
                    ("AR", ""),
                )?;
                cx.check_eq(
                    "sources.mllp.ar_not_utf8",
                    (not_utf8.code.as_str(), not_utf8.text.as_str()),
                    ("AR", "message is not UTF-8"),
                )?;
                let spool = hie.path("spool/adt");
                std::fs::create_dir_all(&spool)?;
                let mode = |m: u32| {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&spool, std::fs::Permissions::from_mode(m))
                };
                mode(0o555)?;
                let message = mllp::adt_a01("MSG-AE", "MRN-AE", "Roe");
                let refused = c.send(&message).await;
                mode(0o755)?;
                let refused = refused?;
                cx.check(
                    "sources.mllp.ae_when_not_stored",
                    refused.code == "AE"
                        && refused.control_id == "MSG-AE"
                        && refused.text.starts_with("HIE could not store the message:"),
                    format!("answer {refused:?}"),
                )?;
                cx.check_eq(
                    "sources.mllp.nothing_spooled_on_ae",
                    spool_files(&hie, "adt"),
                    Vec::<String>::new(),
                )?;
                let again = c.send(&message).await?;
                cx.check_eq(
                    "sources.mllp.resend_after_ae",
                    (again.code.as_str(), again.control_id.as_str()),
                    ("AA", "MSG-AE"),
                )?;
                let loads = cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                cx.check_eq("sources.mllp.only_accepted_loaded", loads.len(), 1)?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.fragmented_and_pipelined")
            .caps(&["sources.mllp"])
            .about("a frame split over many reads is one message; frames sent back to back are acknowledged in order")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                listening(&cx, port).await?;
                let mut c = MllpClient::connect(port).await?;
                c.write_fragmented(&mllp::frame(&mllp::adt_a01("FRAG1", "MRN-F1", "Poe")), 3)
                    .await?;
                let ack = c.read_ack().await?;
                cx.check_eq(
                    "sources.mllp.fragmented_one_message",
                    (ack.code.as_str(), ack.control_id.as_str()),
                    ("AA", "FRAG1"),
                )?;
                let mut burst = Vec::new();
                for id in ["PIPE1", "PIPE2", "PIPE3"] {
                    burst.extend(mllp::frame(&mllp::adt_a01(id, &format!("MRN-{id}"), "Moe")));
                }
                c.write(&burst).await?;
                let acks: Vec<(String, String)> = c
                    .read_frames(3)
                    .await?
                    .iter()
                    .map(|f| mllp::parse_ack(f).map(|a| (a.code, a.control_id)))
                    .collect::<Result<_>>()?;
                cx.check_eq(
                    "sources.mllp.pipelined_in_order",
                    acks,
                    vec![
                        ("AA".to_string(), "PIPE1".to_string()),
                        ("AA".to_string(), "PIPE2".to_string()),
                        ("AA".to_string(), "PIPE3".to_string()),
                    ],
                )?;
                cx.wait_loads_settled(&hie, "adt", 4, WAIT).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.resend_is_duplicate")
            .caps(&["sources.mllp"])
            .about("a message sent twice is acknowledged twice and loaded once: the second spool file is a duplicate")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                listening(&cx, port).await?;
                let message = mllp::adt_a01("DUP1", "MRN-DUP", "Loe");
                let first = mllp::send_once(port, &message).await?;
                cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                let second = mllp::send_once(port, &message).await?;
                cx.check_eq(
                    "sources.mllp.both_acknowledged",
                    (first.code.as_str(), second.code.as_str()),
                    ("AA", "AA"),
                )?;
                cx.wait_loads_settled(&hie, "adt", 2, WAIT).await?;
                let loads = loads_in_order(&hie, "adt").await?;
                cx.check_eq(
                    "sources.mllp.resend_duplicate",
                    (loads[1]["status"].as_str(), loads[1]["duplicate_of"].as_i64()),
                    (Some("duplicate"), loads[0]["id"].as_i64()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.port_conflict")
            .caps(&["sources.mllp", "sources.alert.listener"])
            .about("a port that cannot be bound raises a listener alert and is tried again on later passes")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let squatter = std::net::TcpListener::bind(("127.0.0.1", port))?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                let alert = wait_alert(&cx, &hie, "listener", &format!("cannot listen for MLLP on 127.0.0.1:{port}")).await?;
                cx.check(
                    "sources.alert.listener_raised",
                    alert["message"].as_str().is_some_and(|m| m.starts_with("Source adt:")),
                    format!("alert {alert}"),
                )?;
                // Freed, the port could go to any other process: ask for a pass
                // at once so the engine takes it back first.
                drop(squatter);
                hie.post_empty("/api/sources/adt/check-now").await?;
                listening(&cx, port).await?;
                let ack = mllp::send_once(port, &mllp::adt_a01("LATE1", "MRN-L", "Hoe")).await?;
                cx.check_eq("sources.mllp.listener_retried", ack.code.as_str(), "AA")?;
                cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.pause_resume")
            .caps(&["sources.mllp"])
            .about("a paused MLLP source still acknowledges and spools; its spool is loaded once it is resumed")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                listening(&cx, port).await?;
                hie.pause("adt", "hie-verify").await?;
                let ack = mllp::send_once(port, &mllp::adt_a01("PAUSED1", "MRN-P", "Zoe")).await?;
                let c = check(&cx, &hie, "adt").await?;
                cx.check_eq(
                    "sources.mllp.paused_still_acks",
                    (
                        ack.code.as_str(),
                        c["reason"].as_str(),
                        files_in(&hie, "spool/adt").len(),
                        loads_of(&hie, "adt").await?.len(),
                    ),
                    ("AA", Some("the source is paused"), 1, 0),
                )?;
                hie.resume("adt").await?;
                let loads = cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                cx.check_eq("sources.mllp.loaded_after_resume", loads[0]["sent"].as_i64(), Some(1))?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.definition_rules")
            .caps(&["sources.mllp"])
            .about("an MLLP listen address names its host; an MLLP source refuses bulk_from: source_objects; refusals write nothing")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let mut bare = mllp_source("bad", 2575);
                bare["source"]["listen"] = json!("2575");
                let mut bulk = mllp_source("bad", 2575);
                bulk["delivery"] = json!({"method": "bulk_submit", "bulk_from": "source_objects"});
                let mut got = Vec::new();
                for (case, def, needle) in [
                    ("bare_port", bare, "0.0.0.0:2575"),
                    ("source_objects", bulk, "mllp source has no file for HFS to fetch"),
                ] {
                    let r = hie.post("/api/sources", def).await?;
                    let v = r.json().unwrap_or_default();
                    got.push((
                        case.to_string(),
                        r.status,
                        v["code"].as_str().unwrap_or_default().to_string(),
                        v["error"].as_str().is_some_and(|e| e.contains(needle)),
                    ));
                }
                cx.check_eq(
                    "sources.mllp.definition_refusals",
                    got,
                    vec![
                        ("bare_port".to_string(), 400, "invalid_definition".to_string(), true),
                        ("source_objects".to_string(), 400, "invalid_definition".to_string(), true),
                    ],
                )?;
                cx.check(
                    "sources.mllp.refusals_wrote_nothing",
                    files_in(&hie, "sources").is_empty(),
                    format!("sources/ holds {:?}", files_in(&hie, "sources")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.connection_test")
            .caps(&["sources.mllp"])
            .about("testing an MLLP source checks its port can be taken and counts what waits in the spool")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let port = cx.port("mllp-test")?;
                std::fs::create_dir_all(hie.path("spool/t"))?;
                std::fs::write(hie.path("spool/t/1.hl7"), mllp::adt_a01("T1", "M", "A"))?;
                std::fs::write(hie.path("spool/t/2.hl7"), mllp::adt_a01("T2", "M", "A"))?;
                std::fs::write(hie.path("spool/t/notes.txt"), "x")?;
                let def = mllp_source("t", port);
                let v = hie
                    .post("/api/sources/test", json!({"source": def["source"]}))
                    .await?
                    .ok_json(200)?;
                cx.check_eq(
                    "sources.test.mllp_free_port",
                    (v["reachable"].as_bool(), v["objects"].as_u64()),
                    (Some(true), Some(2)),
                )?;
                let squatter = std::net::TcpListener::bind(("127.0.0.1", port))?;
                let v = hie
                    .post("/api/sources/test", json!({"source": def["source"]}))
                    .await?
                    .ok_json(200)?;
                drop(squatter);
                cx.check_eq(
                    "sources.test.mllp_port_taken",
                    v["reachable"].as_bool(),
                    Some(false),
                )?;
                let bad = hie
                    .post(
                        "/api/sources/test",
                        json!({"source": {"type": "mllp", "listen": "port 2575"}}),
                    )
                    .await?;
                cx.check_eq(
                    "sources.test.mllp_bad_listen",
                    (bad.status, bad.json()?["code"].as_str().map(str::to_string)),
                    (400, Some("invalid_definition".to_string())),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.test_port_held_by_source")
            .caps(&["sources.mllp.test_running"])
            .about("testing another MLLP definition on the port a running source listens on reports it cannot be taken, and leaves the running listener answering")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(mllp_source("adt", port))
                    .start()
                    .await?;
                listening(&cx, port).await?;
                let other = mllp_source("other", port);
                let v = hie
                    .post("/api/sources/test", json!({"source": other["source"]}))
                    .await?
                    .ok_json(200)?;
                cx.check_eq(
                    "sources.test.mllp_held_port_refused",
                    (
                        v["reachable"].as_bool(),
                        v["newest_at"]
                            .as_str()
                            .is_some_and(|m| m.contains(&format!("127.0.0.1:{port}"))),
                    ),
                    (Some(false), true),
                )?;
                let ack = mllp::send_once(port, &mllp::adt_a01("HELD1", "MRN-H", "Hal")).await?;
                cx.check_eq("sources.test.mllp_held_listener_kept", ack.code.as_str(), "AA")?;
                cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                Ok(())
            }),
    );

    // Asserts docs/sources.md ("The connection test checks the port can be
    // taken and counts what waits in the spool") with docs/api.md
    // ("`{"source": {...}}` or a full definition"): testing a running MLLP
    // source does not try its own port again.
    r.add(
        scn!("sources.mllp.test_own_running_source")
            .caps(&["sources.mllp.test_running"])
            .about("testing the full definition of a running MLLP source does not try its own port again: it answers reachable and counts what waits in the spool")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let def = mllp_source("adt", port);
                let hie = cx.hie("hie").hfs(&hfs).source(def.clone()).start().await?;
                listening(&cx, port).await?;
                // Paused, it still spools: one message waits.
                hie.pause("adt", "hie-verify").await?;
                let ack = mllp::send_once(port, &mllp::adt_a01("OWN1", "MRN-O", "Ola")).await?;
                cx.check_eq("sources.test.mllp_own_spooled", ack.code.as_str(), "AA")?;
                let v = hie.post("/api/sources/test", def).await?.ok_json(200)?;
                cx.check_eq(
                    "sources.test.mllp_own_port_not_retried",
                    (v["reachable"].as_bool(), v["objects"].as_u64()),
                    (Some(true), Some(1)),
                )?;
                hie.resume("adt").await?;
                cx.wait_loads_settled(&hie, "adt", 1, WAIT).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.mllp.listener_handover")
            .caps(&["sources.mllp"])
            .about("deleting an MLLP source closes its port: nothing acknowledges for a source that is gone")
            .run(|cx| async move {
                let port = cx.port("mllp")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(&hie, mllp_source("adt", port)).await?;
                listening(&cx, port).await?;
                let ack = mllp::send_once(port, &mllp::adt_a01("HAND1", "MRN-H", "Ada")).await?;
                cx.check_eq("sources.mllp.acked_before_delete", ack.code.as_str(), "AA")?;
                let resp = hie.delete("/api/sources/adt").await?;
                cx.check(
                    "sources.mllp.deleted",
                    (200..300).contains(&resp.status),
                    format!("DELETE answered {}: {}", resp.status, resp.text()),
                )?;
                cx.check(
                    "sources.mllp.port_closed_after_delete",
                    port_reaches(port, false, Duration::from_secs(5)).await,
                    format!("127.0.0.1:{port} still accepts connections after the source was deleted"),
                )?;
                Ok(())
            }),
    );
}

// ==== manifest source definition =============================================

fn manifest_definitions(r: &mut Registry) {
    r.add(
        scn!("sources.manifest.definition")
            .caps(&["sources.manifest"])
            .about("a manifest source is written in its one canonical form, read back as ndjson/bulk_submit with no transform, born without a silence rule, and has no connection to test")
            .no_secrets_too()
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let created = hie
                    .post(
                        "/api/sources",
                        json!({"id": "bulk", "name": "Bulk drops",
                               "source": {"type": "manifest", "oauth_metadata_url": "https://provider.example/.well-known/smart-configuration"}}),
                    )
                    .await?;
                cx.check_eq("sources.manifest.created", created.status, 201)?;
                let file = std::fs::read_to_string(hie.path("sources/bulk.yaml"))?;
                let doc: serde_yaml::Value = serde_yaml::from_str(&file)?;
                let keys: Vec<String> = doc
                    .as_mapping()
                    .map(|m| m.keys().filter_map(|k| k.as_str().map(str::to_string)).collect())
                    .unwrap_or_default();
                let source_keys: Vec<String> = doc["source"]
                    .as_mapping()
                    .map(|m| m.keys().filter_map(|k| k.as_str().map(str::to_string)).collect())
                    .unwrap_or_default();
                cx.check_eq(
                    "sources.manifest.canonical_file",
                    (keys, source_keys, doc["format"].as_str().map(str::to_string), doc["delivery"].clone()),
                    (
                        vec!["id".to_string(), "name".to_string(), "source".to_string(), "format".to_string(), "delivery".to_string()],
                        vec!["type".to_string(), "poll_seconds".to_string(), "oauth_metadata_url".to_string()],
                        Some("ndjson".to_string()),
                        serde_yaml::from_str("method: bulk_submit")?,
                    ),
                )?;
                let v = hie.get_json("/api/sources/bulk").await?;
                cx.check_subset(
                    "sources.manifest.read_back",
                    &v,
                    &json!({"source": "manifest", "format": "ndjson", "transform": null,
                            "expect_every": null, "freshness": "not_monitored"}),
                )?;
                let rules = hie.get_json("/api/alert-rules?source=bulk").await?;
                let rules = rules.get("rules").cloned().unwrap_or(rules);
                cx.check_eq(
                    "sources.manifest.no_silence_rule",
                    rules.as_array().map(Vec::len),
                    Some(0),
                )?;
                let t = hie
                    .post("/api/sources/test", json!({"source": {"type": "manifest"}}))
                    .await?;
                cx.check_eq(
                    "sources.manifest.test_not_supported",
                    (t.status, t.json()?["code"].as_str().map(str::to_string)),
                    (400, Some("not_supported".to_string())),
                )?;
                let bad = [
                    ("transform", json!({"id": "m1", "name": "M", "source": {"type": "manifest"}, "transform": "transforms/fhir_passthrough.py"})),
                    ("transform_null", json!({"id": "m1", "name": "M", "source": {"type": "manifest"}, "transform": null})),
                    ("format", json!({"id": "m1", "name": "M", "source": {"type": "manifest"}, "format": "csv"})),
                    ("bulk_from", json!({"id": "m1", "name": "M", "source": {"type": "manifest"}, "delivery": {"method": "bulk_submit", "bulk_from": "transformed"}})),
                    ("empty_delivery", json!({"id": "m1", "name": "M", "source": {"type": "manifest"}, "delivery": {}})),
                    ("member", json!({"id": "m1", "name": "M", "source": {"type": "manifest", "path": "x"}})),
                    ("poll", json!({"id": "m1", "name": "M", "source": {"type": "manifest", "poll_seconds": 3601}})),
                    ("url", json!({"id": "m1", "name": "M", "source": {"type": "manifest", "oauth_metadata_url": "/relative"}})),
                ];
                let mut got = Vec::new();
                for (case, def) in bad.iter() {
                    let r = hie.post("/api/sources", def.clone()).await?;
                    got.push((
                        case.to_string(),
                        r.status,
                        r.json().ok().and_then(|v| v["code"].as_str().map(str::to_string)),
                    ));
                }
                let want: Vec<(String, u16, Option<String>)> = got
                    .iter()
                    .map(|(c, ..)| (c.clone(), 400, Some("invalid_definition".to_string())))
                    .collect();
                cx.check_eq("sources.manifest.strict_rules", got, want)?;
                let to_folder = hie
                    .put("/api/sources/bulk", folder("bulk", "csv", "*.csv", "sources_row.py"))
                    .await?;
                create_source(&hie, folder("plain", "csv", "*.csv", "sources_row.py")).await?;
                let to_manifest = hie
                    .put("/api/sources/plain", json!({"id": "plain", "name": "P", "source": {"type": "manifest"}}))
                    .await?;
                cx.check_eq(
                    "sources.manifest.type_change_refused",
                    (to_folder.status, to_manifest.status),
                    (400, 400),
                )?;
                cx.check_eq(
                    "sources.manifest.files_left",
                    files_in(&hie, "sources"),
                    vec!["bulk.yaml".to_string(), "plain.yaml".to_string()],
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.manifest.file_refused_at_start")
            .caps(&["sources.manifest"])
            .about("a manifest source file that breaks its rules stops hie check, naming the file")
            .allow(Allow::NonZeroExit)
            .no_secrets_too()
            .run(|cx| async move {
                let out = cx
                    .hie("hie")
                    .source_file(
                        "bulk.yaml",
                        "id: bulk\nname: Bulk\nsource:\n  type: manifest\ntransform: transforms/fhir_passthrough.py\n",
                    )
                    .args(&["check"])
                    .run_to_end()
                    .await?;
                cx.check(
                    "sources.manifest.file_refused_check",
                    out.code.is_some_and(|c| c != 0) && out.all().contains("bulk.yaml"),
                    format!("hie check: {:?}\n{}", out.code, out.all()),
                )?;
                Ok(())
            }),
    );
}
