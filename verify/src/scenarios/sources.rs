//! Scenario group: sources. Folder discovery, every file format (`fhir` by
//! extension included), zip drops, S3 (credentialed, anonymous, read-only,
//! routing environment, definition rules), SQS notifications, FHIR-server
//! pulls, SQL sources (SQLite and PostgreSQL), MLLP, and the `manifest`
//! source definition. Everything is observed from the outside: the API, the
//! files the engine moves, and what each stand-in received.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::Path;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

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
fn on_demand(mut def: Value) -> Value {
    def["source"]["poll_seconds"] = json!(3600);
    def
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

fn s3(_r: &mut Registry) {}
fn sqs_notifications(_r: &mut Registry) {}
fn fhir_server(_r: &mut Registry) {}
fn databases(_r: &mut Registry) {}
fn mllp_sources(_r: &mut Registry) {}
fn manifest_definitions(_r: &mut Registry) {}
