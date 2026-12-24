//! Scenario group: api. Every method and path of the router, per family.

use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::fakes::{Fault, Reply, Req, Server, handler};
use crate::harness::{Ctx, lab_folder_source};
use crate::instance::Hie;
use crate::oracles::parse_metrics;
use crate::registry::{Profile, Registry};
use crate::scn;

/// Folder source using `transforms/api_cli_filter.py` with fast test settings.
fn filter_folder_source(id: &str, name: &str) -> Value {
    json!({
        "id": id,
        "name": name,
        "source": {
            "type": "folder",
            "path": format!("inbox/{id}"),
            "pattern": "*.csv",
            "poll_seconds": 3600,
            "min_file_age_ms": 0
        },
        "format": "csv",
        "transform": "transforms/api_cli_filter.py",
        "delivery": {
            "batch_size": 100,
            "initial_backoff_ms": 100,
            "max_backoff_ms": 400,
            "alert_after_attempts": 3
        }
    })
}

/// Triggers `check-now` and waits until the recorded check finishes.
async fn check_and_wait(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let check_id = hie.check_now(source).await?;
    let h = hie.clone();
    cx.wait_until(
        &format!("check {check_id} of {source} to finish"),
        Duration::from_secs(15),
        move || {
            let h = h.clone();
            async move {
                let c = h.get_json(&format!("/api/checks/{check_id}")).await?;
                Ok((c["status"].as_str() != Some("pending")).then_some(c))
            }
        },
    )
    .await
}

/// Drops a CSV file, pokes the source, and waits until at least `expected_loads`
/// loads are settled, returning the newest load id.
async fn drop_and_settle(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    filename: &str,
    bytes: &[u8],
    expected_loads: usize,
) -> Result<i64> {
    cx.drop_file(hie, source, &format!("inbox/{source}/{filename}"), bytes)
        .await?;
    let _ = check_and_wait(cx, hie, source).await?;
    let loads = cx
        .wait_loads_settled(hie, source, expected_loads, Duration::from_secs(20))
        .await?;
    loads
        .first()
        .and_then(|l| l["id"].as_i64())
        .context("expected at least one load")
}

/// Walks every page of `GET /api/loads?...` and returns the ordered load ids.
async fn walk_load_ids(hie: &Hie, query: &str) -> Result<Vec<i64>> {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..200 {
        let path = match (&cursor, query.is_empty()) {
            (None, true) => "/api/loads".to_string(),
            (None, false) => format!("/api/loads?{query}"),
            (Some(c), true) => format!("/api/loads?cursor={c}"),
            (Some(c), false) => format!("/api/loads?{query}&cursor={c}"),
        };
        let page = hie.get_json(&path).await?;
        for l in page["loads"].as_array().cloned().unwrap_or_default() {
            if let Some(id) = l["id"].as_i64() {
                ids.push(id);
            }
        }
        match page["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.to_string()),
            None => return Ok(ids),
        }
    }
    anyhow::bail!("walk_load_ids exceeded 200 pages for {query}")
}

/// Resolves a contact case entry from `contact_cases.json` to a JSON value.
fn contact_case_value(entry: &Value) -> Value {
    if let (Some(ch), Some(len)) = (entry["repeat_char"].as_str(), entry["repeat_len"].as_u64()) {
        Value::String(ch.repeat(len as usize))
    } else {
        entry["value"].clone()
    }
}

/// Minimal FHIR `$bulk-submit` stand-in that accepts a manifest and settles it
/// with zero receipts so `409 not_retryable` can be verified without extra
/// oracle allowances.
async fn start_manifest_hfs(cx: &Ctx) -> Result<Server> {
    let srv = Server::start(
        "manifest-hfs",
        cx.fake_bind(),
        cx.engine_host(),
        handler(|req: Req| async move {
            match (req.method.as_str(), req.path.trim_end_matches('/')) {
                ("POST", p) if p.ends_with("$bulk-submit") => {
                    Reply::json(200, &json!({"resourceType": "OperationOutcome", "issue": []}))
                }
                ("POST", p) if p.ends_with("$bulk-submit-status") => {
                    Reply::status(202).header("content-location", "/status")
                }
                ("GET", "/status") => Reply::json(
                    200,
                    &json!({
                        "transactionTime": "2026-11-20T00:00:00Z",
                        "output": [],
                        "error": []
                    }),
                ),
                ("GET", "/metadata") => Reply::json(
                    200,
                    &json!({"resourceType": "CapabilityStatement", "status": "active", "kind": "instance", "fhirVersion": "4.0.1"}),
                ),
                _ => Reply::status(404),
            }
        }),
    )
    .await?;
    cx.observe(&srv);
    Ok(srv)
}

pub fn register(r: &mut Registry) {
    r.add(
        scn!("api.health.shape")
            .caps(&["api.health"])
            .about("/health answers the documented shape, open without a token")
            .smoke()
            .no_secrets_too()
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("api.health.status_ok", h["status"].as_str(), Some("ok"))?;
                cx.check_eq("api.health.service", h["service"].as_str(), Some("hie"))?;
                cx.check(
                    "api.health.fields",
                    h["version"].is_string()
                        && h["uptime_seconds"].is_number()
                        && h["started_at"].is_string()
                        && h["timestamp"].is_string()
                        && h["secrets"].is_object(),
                    format!("missing members in {h}"),
                )?;
                let backend = h["secrets"]["backend"].as_str().unwrap_or_default();
                let expected = if cx.profile() == Profile::NoSecrets {
                    "none"
                } else {
                    "native"
                };
                cx.check_eq("api.health.secrets_backend", backend, expected)?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.sources.crud")
            .caps(&["api.sources.crud"])
            .about("full CRUD lifecycle for /api/sources and /api/sources/{id}")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                std::fs::create_dir_all(hie.path("inbox/lab-crud"))?;

                let empty = hie.get_json("/api/sources").await?;
                cx.check_eq(
                    "api.sources.empty_list",
                    empty["sources"].as_array().map(Vec::len),
                    Some(0),
                )?;

                let missing = hie.get("/api/sources/does-not-exist").await?;
                cx.check(
                    "api.sources.get_missing_404",
                    missing.status == 404 && missing.json()?["error"].is_string(),
                    format!("expected 404 JSON, got {} {}", missing.status, missing.text()),
                )?;

                // Invalid definitions: bad id, empty name, format fhir without passthrough.
                let invalid_defs = [
                    (
                        "bad-id",
                        json!({"id": "BadId", "name": "Bad", "source": {"type": "folder", "path": "inbox/lab-crud"}, "transform": "transforms/lab_results.py"}),
                    ),
                    (
                        "empty-name",
                        json!({"id": "no-name", "name": "  ", "source": {"type": "folder", "path": "inbox/lab-crud"}, "transform": "transforms/lab_results.py"}),
                    ),
                    (
                        "fhir-non-passthrough",
                        json!({"id": "bad-fhir", "name": "Bad FHIR", "source": {"type": "folder", "path": "inbox/lab-crud"}, "format": "fhir", "transform": "transforms/lab_results.py"}),
                    ),
                ];
                let mut all_refused = true;
                for (label, body) in invalid_defs {
                    let resp = hie.post("/api/sources", body).await?;
                    let j = resp.json().unwrap_or(Value::Null);
                    if resp.status != 400 || j["code"].as_str() != Some("invalid_definition") {
                        all_refused = false;
                        cx.note(format!("{label}: got {} {j}", resp.status));
                    }
                }
                cx.check(
                    "api.sources.invalid_refused",
                    all_refused && !hie.exists("sources/BadId.yaml").await && !hie.exists("sources/bad-fhir.yaml").await,
                    "invalid definitions were not all refused cleanly with 400 invalid_definition",
                )?;

                // Create a valid source.
                let def = json!({
                    "id": "lab-crud",
                    "name": "Lab CRUD",
                    "source": {"type": "folder", "path": "inbox/lab-crud", "pattern": "*.csv", "poll_seconds": 3600, "min_file_age_ms": 0},
                    "format": "csv",
                    "transform": "transforms/lab_results.py",
                    "expect_every": "24h"
                });
                let resp = hie.post("/api/sources", def.clone()).await?;
                let created = resp.ok_json(201)?;
                cx.check(
                    "api.sources.created_201",
                    created["id"] == "lab-crud"
                        && created["name"] == "Lab CRUD"
                        && created["state"] == "waiting"
                        && created["freshness"] == "no_data_yet"
                        && created["expect_every"] == "24h"
                        && created["paused"].is_null()
                        && created["stamping"].is_object()
                        && created["definition"]["source"]["path"] == "inbox/lab-crud",
                    format!("unexpected created body: {created}"),
                )?;

                let yaml = hie.source_file("lab-crud").await.unwrap_or_default();
                cx.check(
                    "api.sources.yaml_written",
                    yaml.contains("id: lab-crud") && yaml.contains("expect_every: 24h"),
                    format!("unexpected YAML: {yaml}"),
                )?;

                // Duplicate POST returns 409 Conflict.
                let dup = hie.post("/api/sources", def.clone()).await?;
                cx.check_eq("api.sources.duplicate_409", dup.status, 409)?;

                // GET /api/sources and GET /api/sources/{id} agree.
                let listed = hie.get_json("/api/sources").await?;
                let single = hie.get_json("/api/sources/lab-crud").await?;
                cx.check(
                    "api.sources.get_matches_list",
                    listed["sources"].as_array().map(Vec::len) == Some(1)
                        && listed["sources"][0]["id"] == single["id"]
                        && listed["sources"][0]["definition"] == single["definition"],
                    format!("list={listed} single={single}"),
                )?;

                // Ingest one file so we can verify history survives delete.
                let csv = cx.repo_file("examples/data/labs.csv")?;
                let _ = drop_and_settle(&cx, &hie, "lab-crud", "labs.csv", &csv, 1).await?;

                // Replace with updated name.
                let mut renamed = def.clone();
                renamed["name"] = json!("Lab CRUD (Renamed)");
                let rep = hie.put("/api/sources/lab-crud", renamed.clone()).await?;
                let rep_json = rep.ok_json(200)?;
                let yaml_after = hie.source_file("lab-crud").await.unwrap_or_default();
                cx.check(
                    "api.sources.replace_200",
                    rep_json["name"] == "Lab CRUD (Renamed)"
                        && rep_json["state"] == "receiving"
                        && yaml_after.contains("Lab CRUD (Renamed)"),
                    format!("replace body={rep_json}, yaml={yaml_after}"),
                )?;

                // Replace with mismatched body id -> 400; replace unknown -> 404.
                let mut wrong_id = renamed.clone();
                wrong_id["id"] = json!("other-id");
                let mismatch = hie.put("/api/sources/lab-crud", wrong_id).await?;
                let put_missing = hie.put("/api/sources/nope", def.clone()).await?;
                cx.check(
                    "api.sources.replace_id_mismatch_400",
                    mismatch.status == 400 && put_missing.status == 404,
                    format!("mismatch={} put_missing={}", mismatch.status, put_missing.status),
                )?;

                // Replace changing kind to manifest -> 400 invalid_definition.
                let manifest_swap = json!({
                    "id": "lab-crud",
                    "name": "Manifest Swap",
                    "source": {"type": "manifest"}
                });
                let swap_resp = hie.put("/api/sources/lab-crud", manifest_swap).await?;
                let swap_json = swap_resp.json()?;
                cx.check(
                    "api.sources.replace_kind_change_400",
                    swap_resp.status == 400 && swap_json["code"] == "invalid_definition",
                    format!("swap resp: {} {swap_json}", swap_resp.status),
                )?;

                // Delete -> 204, file removed, GET returns 404, DELETE again -> 404.
                let del = hie.delete("/api/sources/lab-crud").await?;
                let after_get = hie.get("/api/sources/lab-crud").await?;
                let del_again = hie.delete("/api/sources/lab-crud").await?;
                cx.check(
                    "api.sources.delete_204",
                    del.status == 204
                        && !hie.exists("sources/lab-crud.yaml").await
                        && after_get.status == 404
                        && del_again.status == 404,
                    format!("del={} after_get={} del_again={}", del.status, after_get.status, del_again.status),
                )?;

                // History (loads and records) stays after delete.
                let loads = hie.get_json("/api/loads?source=lab-crud").await?;
                let recs = hie.get_json("/api/records?source=lab-crud").await?;
                cx.check(
                    "api.sources.history_kept",
                    loads["loads"].as_array().map(Vec::len) == Some(1)
                        && loads["loads"][0]["method"].is_null()
                        && recs["records"].as_array().map(Vec::len) == Some(3),
                    format!("loads={loads} recs={recs}"),
                )?;

                Ok(())
            }),
    );

    r.add(
        scn!("api.sources.contact_validation")
            .caps(&["api.sources.contact"])
            .about("table-driven source contact loading, validation, persistence, and clearing")
            .run(|cx| async move {
                let cases: Value = serde_json::from_str(&cx.fixture_str("api-cli/contact_cases.json")?)?;
                let hie = cx
                    .hie("hie")
                    .source_file(
                        "from-file.yaml",
                        "id: from-file\nname: From File\ncontact: \"5550100\"\nsource:\n  type: folder\n  path: inbox/from-file\n  poll_seconds: 3600\ntransform: transforms/lab_results.py\n",
                    )
                    .source_file(
                        "blank-file.yaml",
                        "id: blank-file\nname: Blank File\ncontact: \"   \"\nsource:\n  type: folder\n  path: inbox/blank-file\n  poll_seconds: 3600\ntransform: transforms/lab_results.py\n",
                    )
                    .source_file(
                        "hidden-file.yaml",
                        "id: hidden-file\nname: Hidden File\ncontact: \"Lab\\u200BIT\"\nsource:\n  type: folder\n  path: inbox/hidden-file\n  poll_seconds: 3600\ntransform: transforms/lab_results.py\n",
                    )
                    .start()
                    .await?;

                let from_file = hie.get_json("/api/sources/from-file").await?;
                let blank_file = hie.get_json("/api/sources/blank-file").await?;
                let hidden_file = hie.get_json("/api/sources/hidden-file").await?;
                // Updating hidden-file without removing U+200B must be refused.
                let hidden_put = hie
                    .put("/api/sources/hidden-file", hidden_file["definition"].clone())
                    .await?;
                cx.check(
                    "api.contact.file_loaded",
                    from_file["contact"] == "5550100"
                        && from_file["definition"]["contact"] == "5550100"
                        && blank_file["contact"].is_null()
                        && blank_file["definition"]["contact"] == "   "
                        && hidden_file["contact"] == "Lab\u{200b}IT"
                        && hidden_put.status == 400,
                    format!("from={from_file} blank={blank_file} hidden={hidden_file} put={}", hidden_put.status),
                )?;

                // Valid contact cases from data table.
                let base_def = json!({
                    "id": "contact-test",
                    "name": "Contact Test",
                    "source": {"type": "folder", "path": "inbox/contact-test", "poll_seconds": 3600},
                    "transform": "transforms/lab_results.py"
                });
                let mut valid_ok = true;
                for (idx, entry) in cases["valid"].as_array().unwrap().iter().enumerate() {
                    let val = contact_case_value(entry);
                    let mut body = base_def.clone();
                    body["contact"] = val.clone();
                    let resp = if idx == 0 {
                        hie.post("/api/sources", body).await?
                    } else {
                        hie.put("/api/sources/contact-test", body).await?
                    };
                    let expected_status = if idx == 0 { 201 } else { 200 };
                    if resp.status != expected_status || resp.json()?["contact"] != val {
                        valid_ok = false;
                        cx.note(format!("valid case {} failed: status {}", entry["name"], resp.status));
                    }
                }
                cx.check("api.contact.valid_cases", valid_ok, "a valid contact case failed")?;

                // Set a known contact and verify invalid cases leave file & API state untouched.
                let known_contact = "Lab IT on-call, +1 555 0100";
                let mut known_body = base_def.clone();
                known_body["contact"] = json!(known_contact);
                hie.put("/api/sources/contact-test", known_body.clone()).await?.ok_json(200)?;
                let saved_yaml = hie.source_file("contact-test").await.unwrap_or_default();

                let mut invalid_ok = true;
                for entry in cases["invalid"].as_array().unwrap() {
                    let val = contact_case_value(entry);
                    let expect_err = entry["expect_error"].as_str().unwrap_or("");
                    let mut put_body = known_body.clone();
                    put_body["contact"] = val.clone();
                    let put_r = hie.put("/api/sources/contact-test", put_body).await?;
                    let put_j = put_r.json().unwrap_or(Value::Null);
                    let mut post_body = known_body.clone();
                    post_body["id"] = json!("contact-bad-new");
                    post_body["contact"] = val;
                    let post_r = hie.post("/api/sources", post_body).await?;
                    let post_j = post_r.json().unwrap_or(Value::Null);
                    let err_ok = put_j["error"].as_str().is_some_and(|e| e.contains(expect_err))
                        && post_j["error"].as_str().is_some_and(|e| e.contains(expect_err));
                    if put_r.status != 400
                        || post_r.status != 400
                        || put_j["code"] != "invalid_definition"
                        || post_j["code"] != "invalid_definition"
                        || !err_ok
                    {
                        invalid_ok = false;
                        cx.note(format!(
                            "invalid case {} failed: put={} {put_j}, post={} {post_j}",
                            entry["name"], put_r.status, post_r.status
                        ));
                    }
                }
                let yaml_unchanged = hie.source_file("contact-test").await.unwrap_or_default() == saved_yaml;
                let no_bad_file = !hie.exists("sources/contact-bad-new.yaml").await;
                cx.check(
                    "api.contact.invalid_cases_refused",
                    invalid_ok && yaml_unchanged && no_bad_file,
                    "invalid contact table check failed or mutated state",
                )?;

                // Replace sending back definition with renamed title keeps contact.
                let mut read_def = hie.get_json("/api/sources/contact-test").await?["definition"].clone();
                read_def["name"] = json!("Contact Test Renamed");
                let kept = hie.put("/api/sources/contact-test", read_def.clone()).await?.ok_json(200)?;
                cx.check_eq(
                    "api.contact.kept_on_replace",
                    (kept["name"].as_str(), kept["contact"].as_str()),
                    (Some("Contact Test Renamed"), Some(known_contact)),
                )?;

                // Pause -> monitoring/status needs_you includes contact.
                hie.pause("contact-test", "ops").await?.ok_json(200)?;
                let mon = hie.get_json("/api/monitoring/status").await?;
                let needs = mon["needs_you"]
                    .as_array()
                    .and_then(|a| a.iter().find(|n| n["id"] == "contact-test"))
                    .cloned()
                    .unwrap_or(Value::Null);
                hie.resume("contact-test").await?.ok_json(200)?;
                cx.check_eq(
                    "api.contact.visible_in_monitoring",
                    needs["contact"].as_str(),
                    Some(known_contact),
                )?;

                // Clear contact via omitted, null, empty string, and whitespace.
                let mut cleared_ok = true;
                for variant in [None, Some(Value::Null), Some(json!("")), Some(json!("   "))] {
                    hie.put("/api/sources/contact-test", read_def.clone()).await?.ok_json(200)?;
                    let mut body = read_def.clone();
                    match variant {
                        None => {
                            body.as_object_mut().unwrap().remove("contact");
                        }
                        Some(v) => body["contact"] = v,
                    }
                    let cleared = hie.put("/api/sources/contact-test", body).await?.ok_json(200)?;
                    let yaml_now = hie.source_file("contact-test").await.unwrap_or_default();
                    let has_contact_line = yaml_now
                        .lines()
                        .any(|l| l.trim_start().starts_with("contact:"));
                    if !cleared["contact"].is_null()
                        || cleared["definition"].get("contact").is_some()
                        || has_contact_line
                    {
                        cleared_ok = false;
                        cx.note(format!("clear variant failed: {cleared}, yaml={yaml_now}"));
                    }
                }
                cx.check("api.contact.cleared_variants", cleared_ok, "clearing contact failed")?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.sources.pause_resume_test")
            .caps(&["api.sources.operations"])
            .about("POST /api/sources/test, pause, and resume operations")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(json!({
                        "id": "lab-ops",
                        "name": "Lab Ops",
                        "source": {"type": "folder", "path": "inbox/lab-ops", "pattern": "*.csv", "poll_seconds": 3600, "min_file_age_ms": 0},
                        "format": "csv",
                        "transform": "transforms/lab_results.py"
                    }))
                    .start()
                    .await?;
                std::fs::create_dir_all(hie.path("inbox/probe-dir"))?;

                // Test empty folder.
                let p_empty = hie
                    .post(
                        "/api/sources/test",
                        json!({"source": {"type": "folder", "path": "inbox/probe-dir", "pattern": "*.csv"}}),
                    )
                    .await?
                    .ok_json(200)?;
                cx.check_eq(
                    "api.ops.test_folder_empty",
                    (p_empty["reachable"].as_bool(), p_empty["objects"].as_u64(), p_empty["newest"].is_null()),
                    (Some(true), Some(0), true),
                )?;

                // Test folder with one matching file (full definition shape).
                let csv = cx.repo_file("examples/data/labs.csv")?;
                hie.write_file("inbox/probe-dir/sample.csv", &csv).await?;
                let p_one = hie
                    .post(
                        "/api/sources/test",
                        json!({
                            "id": "probe",
                            "name": "Probe",
                            "source": {"type": "folder", "path": "inbox/probe-dir", "pattern": "*.csv"},
                            "transform": "transforms/lab_results.py"
                        }),
                    )
                    .await?
                    .ok_json(200)?;
                cx.check(
                    "api.ops.test_folder_with_file",
                    p_one["reachable"] == true
                        && p_one["objects"] == 1
                        && p_one["newest"] == "sample.csv"
                        && p_one["newest_at"].is_string(),
                    format!("unexpected probe: {p_one}"),
                )?;

                // Test nonexistent folder -> reachable: false.
                let p_missing = hie
                    .post(
                        "/api/sources/test",
                        json!({"source": {"type": "folder", "path": "inbox/no-such-folder"}}),
                    )
                    .await?
                    .ok_json(200)?;
                cx.check_eq(
                    "api.ops.test_folder_missing",
                    p_missing["reachable"].as_bool(),
                    Some(false),
                )?;

                // Test manifest source -> 400 not_supported.
                let p_manifest = hie
                    .post("/api/sources/test", json!({"source": {"type": "manifest"}}))
                    .await?;
                let pm_json = p_manifest.json()?;
                cx.check(
                    "api.ops.test_manifest_not_supported",
                    p_manifest.status == 400 && pm_json["code"] == "not_supported",
                    format!("manifest test: {} {pm_json}", p_manifest.status),
                )?;

                // Pause with actor name.
                let paused = hie.pause("lab-ops", "alice").await?.ok_json(200)?;
                cx.check(
                    "api.ops.pause_sets_state",
                    paused["state"] == "paused"
                        && paused["paused"]["by"] == "alice"
                        && paused["paused"]["since"].is_string(),
                    format!("paused: {paused}"),
                )?;

                // Drop a file while paused and request a check: check fails as paused, file untouched.
                cx.drop_file(&hie, "lab-ops", "inbox/lab-ops/paused.csv", &csv)
                    .await?;
                let chk = check_and_wait(&cx, &hie, "lab-ops").await?;
                cx.check(
                    "api.ops.paused_ignores_drop",
                    chk["status"] == "failed"
                        && hie.exists("inbox/lab-ops/paused.csv").await
                        && hfs.batches().is_empty(),
                    format!("check={chk} batches={}", hfs.batches().len()),
                )?;

                // Resume triggers a pass and processes the dropped file.
                let resumed = hie.resume("lab-ops").await?.ok_json(200)?;
                let loads = cx
                    .wait_loads_settled(&hie, "lab-ops", 1, Duration::from_secs(20))
                    .await?;
                cx.check(
                    "api.ops.resume_processes_drop",
                    resumed["paused"].is_null()
                        && resumed["state"] != "paused"
                        && loads.len() == 1
                        && loads[0]["sent"] == 3
                        && hfs.ledger_len() == 3,
                    format!("resumed={resumed} loads={loads:?}"),
                )?;

                // Unknown source pause/resume -> 404.
                let p404 = hie.pause("missing-src", "alice").await?;
                let r404 = hie.resume("missing-src").await?;
                cx.check(
                    "api.ops.unknown_source_404",
                    p404.status == 404 && r404.status == 404,
                    format!("pause={} resume={}", p404.status, r404.status),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.global_and_per_source")
            .caps(&["api.loads.listing"])
            .about("GET /api/loads, /api/sources/{id}/loads and /files alias: filters, filtered vs failing, query refusals")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(filter_folder_source("alpha", "Alpha Feed"))
                    .source(filter_folder_source("beta", "Beta Feed"))
                    .start()
                    .await?;

                // 1. Clean done load on alpha.
                let clean_id = drop_and_settle(
                    &cx,
                    &hie,
                    "alpha",
                    "clean.csv",
                    b"id,action,val\n1,ok,a\n2,ok,b\n",
                    1,
                )
                .await?;
                // 2. Filtered-only load on alpha (rejected > 0, failing == 0, failed == false).
                let filtered_id = drop_and_settle(
                    &cx,
                    &hie,
                    "alpha",
                    "filtered.csv",
                    b"id,action,val\n3,ok,c\n4,filter,skip\n",
                    2,
                )
                .await?;
                // 3. Failing load on alpha.
                let failing_id = drop_and_settle(
                    &cx,
                    &hie,
                    "alpha",
                    "failing.csv",
                    b"id,action,val\n5,ok,d\n6,fail_a,bad\n",
                    3,
                )
                .await?;
                // 4. Duplicate of failing.csv on alpha (duplicate does not fail).
                let dup_id = drop_and_settle(
                    &cx,
                    &hie,
                    "alpha",
                    "failing-copy.csv",
                    b"id,action,val\n5,ok,d\n6,fail_a,bad\n",
                    4,
                )
                .await?;
                // 5. Unreadable file (invalid UTF-8 without BOM) on beta.
                let unreadable_id =
                    drop_and_settle(&cx, &hie, "beta", "broken.csv", b"\x80\x81\x82\xff", 1)
                        .await?;

                // /files alias matches /loads exactly, with both `files` and `loads` envelopes.
                let a_loads = hie.get_json("/api/sources/alpha/loads").await?;
                let a_files = hie.get_json("/api/sources/alpha/files").await?;
                let a_limit1 = hie.get_json("/api/sources/alpha/loads?limit=1").await?;
                let bad_src_limit = hie.get("/api/sources/alpha/loads?limit=0").await?;
                let bad_src_limit_hi = hie.get("/api/sources/alpha/loads?limit=1001").await?;
                cx.check(
                    "api.loads.files_alias_matches_loads",
                    a_loads == a_files
                        && a_loads["files"] == a_loads["loads"]
                        && a_limit1["loads"].as_array().map(Vec::len) == Some(1)
                        && a_limit1.get("next_cursor").is_none()
                        && bad_src_limit.status == 400
                        && bad_src_limit.json()?["field"] == "limit"
                        && bad_src_limit_hi.status == 400,
                    format!("a_loads={a_loads} a_files={a_files}"),
                )?;

                // Global /api/loads returns newest first across sources and matches per-source rows.
                let global = hie.get_json("/api/loads").await?;
                let global_ids: Vec<i64> = global["loads"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|l| l["id"].as_i64().unwrap())
                    .collect();
                let mut rows_match = global_ids == vec![unreadable_id, dup_id, failing_id, filtered_id, clean_id]
                    && global["next_cursor"].is_null();
                for load in a_loads["loads"].as_array().unwrap() {
                    let g = global["loads"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|x| x["id"] == load["id"])
                        .unwrap();
                    if g != load {
                        rows_match = false;
                    }
                }
                cx.check(
                    "api.loads.global_matches_per_source",
                    rows_match,
                    format!("global_ids={global_ids:?}"),
                )?;

                // Status and source filters.
                let f_failed = walk_load_ids(&hie, "status=failed").await?;
                let f_failed_a = walk_load_ids(&hie, "status=failed&source=alpha").await?;
                let f_unreadable = walk_load_ids(&hie, "status=unreadable").await?;
                let f_dup = walk_load_ids(&hie, "status=duplicate").await?;
                let f_done = walk_load_ids(&hie, "status=done").await?;
                let f_nobody = walk_load_ids(&hie, "source=nobody").await?;
                let f_empty_params = walk_load_ids(&hie, "source=&status=&cursor=").await?;
                cx.check(
                    "api.loads.status_and_source_filters",
                    f_failed == vec![unreadable_id, failing_id]
                        && f_failed_a == vec![failing_id]
                        && f_unreadable == vec![unreadable_id]
                        && f_dup == vec![dup_id]
                        && f_done == vec![failing_id, filtered_id, clean_id]
                        && f_nobody.is_empty()
                        && f_empty_params == global_ids,
                    format!("failed={f_failed:?} unreadable={f_unreadable:?} dup={f_dup:?} done={f_done:?}"),
                )?;

                // Filtered rows count in `rejected`, NOT in `failing`, and `failed == false`.
                let filt_load = hie.get_json(&format!("/api/loads/{filtered_id}")).await?;
                cx.check_eq(
                    "api.loads.filtered_not_failing",
                    (
                        filt_load["records"].as_i64(),
                        filt_load["sent"].as_i64(),
                        filt_load["rejected"].as_i64(),
                        filt_load["failing"].as_i64(),
                        filt_load["failed"].as_bool(),
                    ),
                    (Some(2), Some(1), Some(1), Some(0), Some(false)),
                )?;

                // Query parameter refusals: unknown param, bad status, bad limit, bad cursor, control char.
                let bad_queries: &[(&str, Option<&str>)] = &[
                    ("state=failed", Some("state")),
                    ("status=bogus", Some("status")),
                    ("limit=0", Some("limit")),
                    ("limit=201", Some("limit")),
                    ("limit=-1", Some("limit")),
                    ("limit=abc", None),
                    ("limit=1&limit=2", None),
                    ("cursor=42", Some("cursor")),
                    ("cursor=a1.0", Some("cursor")),
                    ("cursor=a1.07", Some("cursor")),
                    ("cursor=l1.5", Some("cursor")),
                    ("source=alpha%00", Some("source")),
                    ("source=alpha%0A", Some("source")),
                ];
                let mut q_ok = true;
                for (q, expect_field) in bad_queries {
                    let r = hie.get(&format!("/api/loads?{q}")).await?;
                    let j = r.json().unwrap_or(Value::Null);
                    let field_ok = match expect_field {
                        Some(f) => j["field"].as_str() == Some(*f),
                        None => j.get("field").is_none(),
                    };
                    if r.status != 400 || j["code"] != "invalid_query" || !field_ok {
                        q_ok = false;
                        cx.note(format!("query ?{q}: got {} {j}", r.status));
                    }
                }
                cx.check("api.loads.query_refusals", q_ok, "a malformed /api/loads query was not refused properly")?;

                // Rename and delete beta: existing load keeps original source_name, method becomes null.
                let mut beta_def = filter_folder_source("beta", "Beta Renamed");
                beta_def["name"] = json!("Beta Renamed");
                hie.put("/api/sources/beta", beta_def).await?.ok_json(200)?;
                hie.delete("/api/sources/beta").await?;
                let after_beta = hie.get_json(&format!("/api/loads/{unreadable_id}")).await?;
                cx.check(
                    "api.loads.deleted_source_keeps_name_null_method",
                    after_beta["source_name"] == "Beta Feed" && after_beta["method"].is_null(),
                    format!("after delete: {after_beta}"),
                )?;

                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.paging_while_mutating")
            .caps(&["api.loads.listing"])
            .about("keyset paging on GET /api/loads holds while new loads arrive and failing loads recover")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(filter_folder_source("page", "Page Source"))
                    .source(filter_folder_source("mutf", "Mutating Fail Source"))
                    .start()
                    .await?;

                // Drop 5 distinct loads on `page`.
                let mut ids = Vec::new();
                for n in 1..=5 {
                    let body = format!("id,action,val\np{n},ok,v{n}\n");
                    let id = drop_and_settle(&cx, &hie, "page", &format!("p{n}.csv"), body.as_bytes(), n).await?;
                    ids.push(id);
                }
                let newest_first: Vec<i64> = ids.iter().rev().copied().collect();

                // Page 1 of 2.
                let p1 = hie.get_json("/api/loads?source=page&limit=2").await?;
                let c1 = p1["next_cursor"].as_str().context("p1 next_cursor")?.to_string();
                let p1_ids: Vec<i64> = p1["loads"].as_array().unwrap().iter().map(|l| l["id"].as_i64().unwrap()).collect();

                // Insert a 6th load while paging: it has a higher id and must stay outside this walk.
                let late = drop_and_settle(&cx, &hie, "page", "late.csv", b"id,action,val\np6,ok,v6\n", 6).await?;

                let p2 = hie.get_json(&format!("/api/loads?source=page&limit=2&cursor={c1}")).await?;
                let c2 = p2["next_cursor"].as_str().context("p2 next_cursor")?.to_string();
                let p2_ids: Vec<i64> = p2["loads"].as_array().unwrap().iter().map(|l| l["id"].as_i64().unwrap()).collect();

                let p3 = hie.get_json(&format!("/api/loads?source=page&limit=2&cursor={c2}")).await?;
                let p3_ids: Vec<i64> = p3["loads"].as_array().unwrap().iter().map(|l| l["id"].as_i64().unwrap()).collect();

                // Exact-fit page at 6 returns next_cursor: null; 5 returns a cursor.
                let exact = hie.get_json("/api/loads?source=page&limit=6").await?;
                let short = hie.get_json("/api/loads?source=page&limit=5").await?;
                let mut all_expected = newest_first.clone();
                all_expected.insert(0, late);
                let walk_all = walk_load_ids(&hie, "source=page&limit=3").await?;
                cx.check(
                    "api.loads.paging_stable_on_insert",
                    c1.starts_with("a1.")
                        && p1_ids == newest_first[..2]
                        && p2_ids == newest_first[2..4]
                        && p3_ids == newest_first[4..]
                        && p3["next_cursor"].is_null()
                        && exact["next_cursor"].is_null()
                        && short["next_cursor"].is_string()
                        && walk_all == all_expected,
                    format!("p1={p1_ids:?} p2={p2_ids:?} p3={p3_ids:?} walk={walk_all:?}"),
                )?;

                // Now test `status=failed` paging while loads arrive above cursor and recover below cursor.
                let mut fids = Vec::new();
                for n in 1..=4 {
                    let body = format!("id,action,val\nf{n},fail_a,bad{n}\n");
                    let id = drop_and_settle(&cx, &hie, "mutf", &format!("f{n}.csv"), body.as_bytes(), n).await?;
                    fids.push(id);
                }
                let fp1 = hie.get_json("/api/loads?source=mutf&status=failed&limit=2").await?;
                let fc1 = fp1["next_cursor"].as_str().context("fp1 next_cursor")?.to_string();
                let fp1_ids: Vec<i64> = fp1["loads"].as_array().unwrap().iter().map(|l| l["id"].as_i64().unwrap()).collect();

                // Drop a new failing load (above cursor) AND fix fids[1] (below cursor) via reprocess!
                let above = drop_and_settle(&cx, &hie, "mutf", "above.csv", b"id,action,val\nf5,fail_a,bad5\n", 5).await?;
                let f1_recs = hie.get_json(&format!("/api/records?file_id={}&status=rejected", fids[1])).await?;
                let rid = f1_recs["records"][0]["id"].as_i64().context("rejected record id")?;
                hie.post(
                    &format!("/api/records/{rid}/reprocess"),
                    json!({"raw": {"id": "f2-fixed", "action": "ok", "val": "fixed"}}),
                )
                .await?
                .ok_json(202)?;
                let _ = check_and_wait(&cx, &hie, "mutf").await?;
                let h = hie.clone();
                let target_f1 = fids[1];
                cx.wait_until("reprocessed load to stop failing", Duration::from_secs(15), move || {
                    let h = h.clone();
                    async move {
                        let l = h.get_json(&format!("/api/loads/{target_f1}")).await?;
                        Ok((l["status"] == "done" && l["failed"] == false).then_some(()))
                    }
                })
                .await?;

                let fp2 = hie
                    .get_json(&format!("/api/loads?source=mutf&status=failed&limit=2&cursor={fc1}"))
                    .await?;
                let fp2_ids: Vec<i64> = fp2["loads"].as_array().unwrap().iter().map(|l| l["id"].as_i64().unwrap()).collect();

                // Fix all remaining loads below `above`, then follow cursor from `[above]`: empty page with next_cursor: null.
                let top_p = hie.get_json("/api/loads?source=mutf&status=failed&limit=1").await?;
                let top_c = top_p["next_cursor"].as_str().context("top_c")?.to_string();
                for fid in [fids[3], fids[2], fids[0]] {
                    let recs = hie.get_json(&format!("/api/records?file_id={fid}&status=rejected")).await?;
                    let r = recs["records"][0]["id"].as_i64().context("rid")?;
                    hie.post(
                        &format!("/api/records/{r}/reprocess"),
                        json!({"raw": {"id": format!("fix-{fid}"), "action": "ok", "val": "ok"}}),
                    )
                    .await?
                    .ok_json(202)?;
                }
                let _ = check_and_wait(&cx, &hie, "mutf").await?;
                cx.wait_loads_settled(&hie, "mutf", 5, Duration::from_secs(20)).await?;
                let empty_after = hie
                    .get_json(&format!("/api/loads?source=mutf&status=failed&limit=1&cursor={top_c}"))
                    .await?;
                cx.check(
                    "api.loads.paging_failed_while_mutating",
                    fp1_ids == vec![fids[3], fids[2]]
                        && fp2_ids == vec![fids[0]]
                        && !fp2_ids.contains(&above)
                        && fp2["next_cursor"].is_null()
                        && empty_after["loads"].as_array().map(Vec::len) == Some(0)
                        && empty_after["next_cursor"].is_null(),
                    format!("fp1={fp1_ids:?} fp2={fp2_ids:?} empty_after={empty_after}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.detail_grouped_failures_and_retry")
            .caps(&["api.loads.detail_retry"])
            .about("GET /api/loads/{id} grouped failures, sample cap, transform_sha256, and retry shapes incl. 409 on manifest")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(filter_folder_source("grp", "Grouped Source"))
                    .start()
                    .await?;

                let csv = cx.fixture("api-cli/grouped_failures.csv")?;
                let load_id = drop_and_settle(&cx, &hie, "grp", "grouped_failures.csv", &csv, 1).await?;

                let detail = hie.get_json(&format!("/api/loads/{load_id}")).await?;
                cx.check(
                    "api.loads.detail_shape",
                    detail["id"] == load_id
                        && detail["source_id"] == "grp"
                        && detail["source_name"] == "Grouped Source"
                        && detail["name"] == "grouped_failures.csv"
                        && detail["status"] == "done"
                        && detail["records"] == 8
                        && detail["sent"] == 1
                        && detail["rejected"] == 7
                        && detail["failing"] == 6
                        && detail["failed"] == true
                        && detail["method"] == "rest"
                        && detail["manifest"].is_null()
                        && detail["took_ms"].is_i64()
                        && detail["failures"].is_array(),
                    format!("unexpected detail: {detail}"),
                )?;

                let failures = detail["failures"].as_array().unwrap();
                let find_group = |reason_sub: &str| {
                    failures
                        .iter()
                        .find(|g| g["reason"].as_str().is_some_and(|r| r.contains(reason_sub)))
                        .cloned()
                };
                let g_a = find_group("missing numeric value").context("fail_a group")?;
                let g_b = find_group("unknown code in row").context("fail_b group")?;
                let g_filt = failures.iter().find(|g| g["kind"] == "filtered").cloned().context("filtered group")?;
                let g_parse = failures.iter().find(|g| g["kind"] == "parse").cloned().context("parse group")?;

                cx.check(
                    "api.loads.detail_grouped_failures",
                    failures.len() == 4
                        && g_a["kind"] == "data"
                        && g_a["count"] == 4
                        && g_a["first_line"] == 3
                        && g_b["kind"] == "data"
                        && g_b["count"] == 1
                        && g_b["first_line"] == 7
                        && g_filt["count"] == 1
                        && g_parse["count"] == 1,
                    format!("failures={failures:?}"),
                )?;

                cx.check_eq(
                    "api.loads.detail_samples_capped_at_3",
                    g_a["samples"].as_array().map(Vec::len),
                    Some(3),
                )?;

                let transform_bytes = cx.fixture("transforms/api_cli_filter.py")?;
                let expected_sha = hex::encode(Sha256::digest(&transform_bytes));
                cx.alias(&expected_sha, "<SHA256:api_cli_filter.py>");
                cx.check(
                    "api.loads.detail_transform_sha256",
                    g_a["transform_sha256"] == expected_sha
                        && g_b["transform_sha256"] == expected_sha
                        && g_filt["transform_sha256"] == expected_sha
                        && g_parse["transform_sha256"].is_null(),
                    format!("expected sha={expected_sha}, g_a={} g_parse={}", g_a["transform_sha256"], g_parse["transform_sha256"]),
                )?;
                cx.golden("grouped_failures", detail["failures"].clone());

                let missing = hie.get("/api/loads/999999").await?;
                cx.check_eq("api.loads.detail_missing_404", missing.status, 404)?;

                // Retry by reason -> 202 with exact count.
                let r_one = hie
                    .post(
                        &format!("/api/loads/{load_id}/retry"),
                        json!({"reason": g_a["reason"]}),
                    )
                    .await?
                    .ok_json(202)?;
                cx.check_eq(
                    "api.loads.retry_by_reason_202",
                    (r_one["load"].as_i64(), r_one["retried"].as_i64(), r_one["reason"].as_str()),
                    (Some(load_id), Some(4), g_a["reason"].as_str()),
                )?;
                cx.wait_loads_settled(&hie, "grp", 1, Duration::from_secs(20)).await?;

                // Retry all (empty body) -> 202 with all 7 rejected rows.
                let r_all = hie
                    .post_empty(&format!("/api/loads/{load_id}/retry"))
                    .await?
                    .ok_json(202)?;
                cx.check_eq(
                    "api.loads.retry_all_202",
                    (r_all["load"].as_i64(), r_all["retried"].as_i64(), r_all["reason"].is_null()),
                    (Some(load_id), Some(7), true),
                )?;
                cx.wait_loads_settled(&hie, "grp", 1, Duration::from_secs(20)).await?;

                let r_404 = hie.post_empty("/api/loads/999999/retry").await?;
                cx.check_eq("api.loads.retry_missing_404", r_404.status, 404)?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.retry_manifest_not_retryable")
            .caps(&["api.loads.detail_retry"])
            .about("POST /api/loads/{id}/retry on a manifest load answers 409 not_retryable")
            .run(|cx| async move {
                let mhfs = start_manifest_hfs(&cx).await?;
                let hie_m = cx
                    .hie("hie-manifest")
                    .set("fhir_base_url", mhfs.engine_url())
                    .source(json!({
                        "id": "prov-m",
                        "name": "Provider Manifest",
                        "source": {"type": "manifest", "poll_seconds": 1}
                    }))
                    .start()
                    .await?;
                let sub = hie_m
                    .post(
                        "/api/sources/prov-m/manifests",
                        json!({
                            "manifest": {
                                "transactionTime": "2026-11-20T00:00:00Z",
                                "output": [
                                    {"type": "Patient", "url": "https://provider.example.org/Patient.ndjson"}
                                ]
                            },
                            "file_name": "export.json",
                            "request_id": "req-retry-test-1"
                        }),
                    )
                    .await?
                    .ok_json(201)?;
                let m_id = sub["id"].as_i64().context("manifest load id")?;
                cx.wait_loads_settled(&hie_m, "prov-m", 1, Duration::from_secs(15)).await?;
                let r_409 = hie_m.post_empty(&format!("/api/loads/{m_id}/retry")).await?;
                let r_409_json = r_409.json()?;
                cx.check(
                    "api.loads.retry_manifest_409",
                    r_409.status == 409 && r_409_json["code"] == "not_retryable",
                    format!("manifest retry: {} {r_409_json}", r_409.status),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.deleted_source_refuses_retry")
            .caps(&["api.loads.source_deleted"])
            .about("after its source is deleted a load says source_deleted, and a Retry or a reprocess answers 409 source_deleted and changes nothing; a source created again with the id takes the rows")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let def = filter_folder_source("del", "Deleted Source");
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                hie.post("/api/sources", def.clone()).await?.ok_json(201)?;
                let csv = cx.fixture("api-cli/grouped_failures.csv")?;
                let load_id = drop_and_settle(&cx, &hie, "del", "grouped_failures.csv", &csv, 1).await?;
                let load = format!("/api/loads/{load_id}");
                let records = format!("/api/records?file_id={load_id}&limit=100");
                let running = hie.get_json(&load).await?;
                cx.check_eq("api.loads.source_deleted.false_while_running", running["source_deleted"].as_bool(), Some(false))?;

                cx.check_eq("api.loads.source_deleted.deleted_204", hie.delete("/api/sources/del").await?.status, 204)?;
                let before = (hie.get_json(&load).await?, hie.get_json(&records).await?);
                let listed = hie.get_json("/api/loads").await?;
                let own = hie.get_json("/api/sources/del/loads").await?;
                cx.check(
                    "api.loads.source_deleted.true_after_delete",
                    before.0["source_deleted"] == true
                        && listed["loads"][0]["source_deleted"] == true
                        && own["loads"][0]["source_deleted"] == true,
                    format!("detail {} listed {listed} own {own}", before.0),
                )?;

                let rid = before.1["records"]
                    .as_array()
                    .and_then(|rs| rs.iter().find(|r| r["status"] == "rejected"))
                    .and_then(|r| r["id"].as_i64())
                    .context("a rejected record")?;
                let retry = hie.post_empty(&format!("{load}/retry")).await?;
                cx.check(
                    "api.loads.source_deleted.retry_409",
                    retry.status == 409 && retry.json()?["code"] == "source_deleted",
                    format!("retry: {} {:?}", retry.status, retry.json()),
                )?;
                let again = hie
                    .post(
                        &format!("/api/records/{rid}/reprocess"),
                        json!({"raw": {"id": "fixed", "action": "ok", "val": "1"}}),
                    )
                    .await?;
                cx.check(
                    "api.loads.source_deleted.reprocess_409",
                    again.status == 409 && again.json()?["code"] == "source_deleted",
                    format!("reprocess: {} {:?}", again.status, again.json()),
                )?;
                let after = (hie.get_json(&load).await?, hie.get_json(&records).await?);
                cx.check(
                    "api.loads.source_deleted.nothing_changed",
                    after == before,
                    format!("before {before:?} after {after:?}"),
                )?;

                hie.post("/api/sources", def).await?.ok_json(201)?;
                let taken = hie.get_json(&load).await?;
                let retried = hie.post_empty(&format!("{load}/retry")).await?.ok_json(202)?;
                cx.check(
                    "api.loads.source_deleted.taken_over",
                    taken["source_deleted"] == false && retried["retried"] == 7,
                    format!("load {taken} retry {retried}"),
                )?;
                cx.wait_loads_settled(&hie, "del", 1, Duration::from_secs(20)).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.manifest_id_refuses_retry")
            .caps(&["api.loads.id_now_manifest"])
            .about("once a deleted source's id is a manifest source's, a Retry or a reprocess of the earlier rows answers 409 not_retryable and changes nothing; a source that runs rows takes them again")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                hie.post("/api/sources", filter_folder_source("reused", "Reused Id")).await?.ok_json(201)?;
                let csv = cx.fixture("api-cli/grouped_failures.csv")?;
                let load_id = drop_and_settle(&cx, &hie, "reused", "grouped_failures.csv", &csv, 1).await?;
                cx.check_eq("api.loads.id_now_manifest.deleted_204", hie.delete("/api/sources/reused").await?.status, 204)?;
                let manifest = json!({"id": "reused", "name": "Reused Id", "source": {"type": "manifest"}});
                hie.post("/api/sources", manifest).await?.ok_json(201)?;
                let load = format!("/api/loads/{load_id}");
                let records = format!("/api/records?file_id={load_id}&limit=100");
                let before = (hie.get_json(&load).await?, hie.get_json(&records).await?);
                let rid = before.1["records"]
                    .as_array()
                    .and_then(|rs| rs.iter().find(|r| r["status"] == "rejected"))
                    .and_then(|r| r["id"].as_i64())
                    .context("a rejected record")?;
                for (name, path) in [
                    ("api.loads.id_now_manifest.retry_409", format!("{load}/retry")),
                    ("api.loads.id_now_manifest.reprocess_409", format!("/api/records/{rid}/reprocess")),
                ] {
                    let refused = hie.post_empty(&path).await?;
                    cx.check(
                        name,
                        refused.status == 409 && refused.json()?["code"] == "not_retryable",
                        format!("{path}: {} {:?}", refused.status, refused.json()),
                    )?;
                }
                let after = (hie.get_json(&load).await?, hie.get_json(&records).await?);
                cx.check(
                    "api.loads.id_now_manifest.nothing_changed",
                    after == before,
                    format!("before {before:?} after {after:?}"),
                )?;

                // A source that runs rows takes them again.
                cx.check_eq("api.loads.id_now_manifest.manifest_deleted_204", hie.delete("/api/sources/reused").await?.status, 204)?;
                hie.post("/api/sources", filter_folder_source("reused", "Reused Id")).await?.ok_json(201)?;
                let retried = hie.post_empty(&format!("{load}/retry")).await?.ok_json(202)?;
                cx.check_eq("api.loads.id_now_manifest.taken_over", retried["retried"].as_i64(), Some(7))?;
                cx.wait_loads_settled(&hie, "reused", 1, Duration::from_secs(20)).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.loads.source_held_elsewhere_not_deleted")
            .caps(&["api.loads.source_held_elsewhere"])
            .about("an instance without the source, whose holder is another instance on the store, does not call it deleted and puts its rows back for the holder")
            .multi_instance()
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut def = filter_folder_source("far", "Far Source");
                def["source"]["poll_seconds"] = json!(1);
                let a = cx.hie("a").hfs(&hfs).source(def).start().await?;
                let b = cx.hie("b").hfs(&hfs).start().await?;
                let csv = cx.fixture("api-cli/grouped_failures.csv")?;
                let load_id = drop_and_settle(&cx, &a, "far", "grouped_failures.csv", &csv, 1).await?;
                let load = format!("/api/loads/{load_id}");

                let missing = b.get("/api/sources/far").await?;
                let seen = b.get_json(&load).await?;
                cx.check(
                    "api.loads.source_held_elsewhere.not_deleted",
                    missing.status == 404 && seen["source_deleted"] == false,
                    format!("source on b: {}, load on b: {seen}", missing.status),
                )?;
                let retried = b.post_empty(&format!("{load}/retry")).await?;
                cx.check(
                    "api.loads.source_held_elsewhere.retry_202",
                    retried.status == 202 && retried.json()?["retried"] == 7,
                    format!("retry on b: {} {:?}", retried.status, retried.json()),
                )?;
                cx.wait_loads_settled(&a, "far", 1, Duration::from_secs(20)).await?;

                // Deleted where it runs, with a delivery still in flight there: its
                // holder keeps the lease until that ends, and takes nothing more.
                let sent = hfs.all.count(|r| r.method == "POST");
                hfs.faults.push(|r| r.method == "POST", Some(1), Fault::Delay(Duration::from_secs(4)));
                cx.drop_file(&a, "far", "inbox/far/late.csv", b"id,action,val\nlate,ok,1\n").await?;
                a.check_now("far").await?;
                let log = hfs.all.clone();
                cx.wait_until("the delivery in flight", Duration::from_secs(15), move || {
                    let log = log.clone();
                    async move { Ok((log.count(|r| r.method == "POST") > sent).then_some(())) }
                })
                .await?;
                cx.check_eq("api.loads.source_held_elsewhere.deleted_204", a.delete("/api/sources/far").await?.status, 204)?;
                let refused = [
                    b.post_empty(&format!("{load}/retry")).await?,
                    a.post_empty(&format!("{load}/retry")).await?,
                ];
                let open = b.get_json("/api/loads?source=far&limit=1").await?["loads"][0].clone();
                let kept = b.get_json(&load).await?;
                cx.check(
                    "api.loads.source_held_elsewhere.refused_while_it_ends",
                    refused.iter().all(|r| r.status == 409 && r.json().is_ok_and(|v| v["code"] == "source_deleted"))
                        && kept["rejected"] == 7
                        && kept["status"] == "done",
                    format!("retry on b: {} {:?}, on a: {} {:?}, load {kept}", refused[0].status, refused[0].json(), refused[1].status, refused[1].json()),
                )?;
                cx.check(
                    "api.loads.source_held_elsewhere.unfinished_says_deleted",
                    open["name"] == "late.csv" && open["status"] == "processing" && open["source_deleted"] == true,
                    format!("the load in flight on b: {open}"),
                )?;
                // What was already sent is still settled by the runner that ends.
                let settled = cx.wait_loads_settled(&b, "far", 2, Duration::from_secs(20)).await?;
                cx.check(
                    "api.loads.source_held_elsewhere.in_flight_settled",
                    settled.iter().all(|l| l["source_deleted"] == true)
                        && settled.iter().any(|l| l["name"] == "late.csv" && l["sent"] == 1),
                    format!("loads {settled:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.monitoring.status_and_reports")
            .caps(&["api.monitoring.status"])
            .about("GET /api/monitoring/status, /api/sources/{id}/stats, and /api/sources/{id}/failures")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut s1 = filter_folder_source("mon-a", "Monitor A");
                s1["contact"] = json!("Team A <a@example.org>");
                let mut s2 = filter_folder_source("mon-b", "Monitor B");
                s2["contact"] = json!("Team B <b@example.org>");

                let hie = cx.hie("hie").hfs(&hfs).source(s1).source(s2).start().await?;

                // Initial monitoring status: all_receiving, zeros.
                let init = hie.get_json("/api/monitoring/status").await?;
                cx.check(
                    "api.monitoring.initial_all_receiving",
                    init["state"] == "all_receiving"
                        && init["needs_you"].as_array().map(Vec::len) == Some(0)
                        && init["last_24h"]["files"] == 0
                        && init["last_24h"]["sent"] == 0
                        && init["last_24h"]["rejected"] == 0
                        && init["last_24h"]["failing"] == 0
                        && init["sources"].as_array().map(Vec::len) == Some(2),
                    format!("init={init}"),
                )?;

                // Drop mixed file on mon-a (1 ok, 1 filtered, 2 failing) and pause mon-b.
                let _ = drop_and_settle(
                    &cx,
                    &hie,
                    "mon-a",
                    "mixed.csv",
                    b"id,action,val\n1,ok,x\n2,filter,y\n3,fail_a,z\n4,fail_b,w\n",
                    1,
                )
                .await?;
                hie.pause("mon-b", "ops-user").await?.ok_json(200)?;

                let mon = hie.get_json("/api/monitoring/status").await?;
                let needs = mon["needs_you"].as_array().cloned().unwrap_or_default();
                let need_a = needs.iter().find(|n| n["id"] == "mon-a").cloned().unwrap_or(Value::Null);
                let need_b = needs.iter().find(|n| n["id"] == "mon-b").cloned().unwrap_or(Value::Null);
                cx.check(
                    "api.monitoring.needs_you_failing_and_paused",
                    mon["state"] == "needs_you"
                        && need_a["contact"] == "Team A <a@example.org>"
                        && need_a["reason"].as_str().is_some_and(|r| r.contains("2 records rejected"))
                        && need_b["state"] == "paused"
                        && need_b["contact"] == "Team B <b@example.org>"
                        && need_b["reason"].as_str().is_some_and(|r| r.contains("paused by ops-user")),
                    format!("mon={mon}"),
                )?;

                cx.check(
                    "api.monitoring.last_24h_and_by_source_type",
                    mon["last_24h"]["files"] == 1
                        && mon["last_24h"]["sent"] == 1
                        && mon["last_24h"]["rejected"] == 3
                        && mon["last_24h"]["failing"] == 2
                        && mon["last_24h"]["by_source_type"]["folder"]["loads"] == 1
                        && mon["last_24h"]["by_source_type"]["folder"]["sent"] == 1
                        && mon["last_24h"]["by_source_type"]["folder"]["failing"] == 2,
                    format!("last_24h={}", mon["last_24h"]),
                )?;

                cx.check(
                    "api.monitoring.destination_reachable",
                    mon["destination"]["reachable"] == true
                        && mon["destination"]["consecutive_failures"] == 0
                        && mon["destination"]["observed_at"].is_string(),
                    format!("dest={}", mon["destination"]),
                )?;

                // Source reports: /stats and /failures.
                let stats = hie.get_json("/api/sources/mon-a/stats?days=3").await?;
                let stats_bad_tz = hie.get("/api/sources/mon-a/stats?tz=Mars/Olympus").await?;
                let stats_404 = hie.get("/api/sources/no-such/stats").await?;
                cx.check(
                    "api.monitoring.source_stats_shape",
                    stats["source"] == "mon-a"
                        && stats["days"] == 3
                        && stats["tz"] == "UTC"
                        && stats["by_day"].as_array().map(Vec::len) == Some(3)
                        && stats["today"]["files"] == 1
                        && stats["today"]["records"] == 4
                        && stats["today"]["sent"] == 1
                        && stats["today"]["rejected"] == 3
                        && stats["today"]["failing"] == 2
                        && stats["today"]["pending"] == 0
                        && stats_bad_tz.status == 400
                        && stats_bad_tz.json()?["code"] == "invalid_query"
                        && stats_404.status == 404,
                    format!("stats={stats}"),
                )?;

                let failures = hie.get_json("/api/sources/mon-a/failures?days=3").await?;
                let fail_bad_days = hie.get("/api/sources/mon-a/failures?days=91").await?;
                let fail_404 = hie.get("/api/sources/no-such/failures").await?;
                cx.check(
                    "api.monitoring.source_failures_shape",
                    failures["source_id"] == "mon-a"
                        && failures["tz"] == "UTC"
                        && failures["covered_from"].is_string()
                        && failures["last_24h"]["records"] == 2
                        && failures["last_24h"]["filtered"] == 1
                        && failures["days"].as_array().map(Vec::len) == Some(3)
                        && fail_bad_days.status == 400
                        && fail_bad_days.json()?["code"] == "invalid_query"
                        && fail_404.status == 404,
                    format!("failures={failures}"),
                )?;

                // Delete mon-a and resume mon-b: mon-a's 24h loads now fall under `unregistered`.
                hie.resume("mon-b").await?.ok_json(200)?;
                hie.delete("/api/sources/mon-a").await?;
                let after = hie.get_json("/api/monitoring/status").await?;
                cx.check(
                    "api.monitoring.unregistered_type_after_delete",
                    after["last_24h"]["by_source_type"]["unregistered"]["loads"] == 1
                        && after["last_24h"]["by_source_type"].get("folder").is_none(),
                    format!("after={}", after["last_24h"]),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.metrics.consistency")
            .caps(&["api.metrics"])
            .about("/metrics Prometheus output stays consistent with API record counts, timestamps, and pause state")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(filter_folder_source("met", "Metrics Source"))
                    .start()
                    .await?;

                let resp0 = hie.get("/metrics").await?;
                let ct = resp0.header("content-type").unwrap_or_default().to_string();
                let text0 = cx.metrics(&hie).await?;
                let (m0, bad0) = parse_metrics(&text0);
                cx.check(
                    "api.metrics.content_type_and_headers",
                    resp0.status == 200
                        && ct.starts_with("text/plain")
                        && bad0.is_empty()
                        && text0.contains("# TYPE hie_records gauge")
                        && text0.contains("# TYPE hie_source_last_received_timestamp_seconds gauge")
                        && text0.contains("# TYPE hie_source_paused gauge")
                        && text0.contains("# TYPE hie_alerts_total counter")
                        && !m0.contains_key(&(
                            "hie_source_last_received_timestamp_seconds".to_string(),
                            "source=\"met\"".to_string(),
                        )),
                    format!("ct={ct} bad={bad0:?} text={text0}"),
                )?;

                // Ingest 2 sent + 1 rejected + 1 filtered.
                let _ = drop_and_settle(
                    &cx,
                    &hie,
                    "met",
                    "m1.csv",
                    b"id,action,val\n1,ok,a\n2,ok,b\n3,fail_a,c\n4,filter,d\n",
                    1,
                )
                .await?;
                let src = hie.get_json("/api/sources/met").await?;
                let text1 = cx.metrics(&hie).await?;
                let (m1, _) = parse_metrics(&text1);
                let mut counts_ok = true;
                for st in ["received", "pending", "submitted", "sent", "rejected"] {
                    let metric_val = m1
                        .get(&("hie_records".to_string(), format!("source=\"met\",status=\"{st}\"")))
                        .copied();
                    let api_val = src["records"][st].as_i64().map(|n| n as f64);
                    if metric_val != api_val {
                        counts_ok = false;
                        cx.note(format!("status {st}: metric={metric_val:?} api={api_val:?}"));
                    }
                }
                cx.check(
                    "api.metrics.records_match_api",
                    counts_ok
                        && m1.get(&("hie_records".to_string(), "source=\"met\",status=\"sent\"".to_string())) == Some(&2.0)
                        && m1.get(&("hie_records".to_string(), "source=\"met\",status=\"rejected\"".to_string())) == Some(&2.0),
                    format!("metrics={m1:?} src={src}"),
                )?;

                let ts_metric = m1
                    .get(&(
                        "hie_source_last_received_timestamp_seconds".to_string(),
                        "source=\"met\"".to_string(),
                    ))
                    .copied();
                let api_ts = src["last_received_at"]
                    .as_str()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.timestamp() as f64);
                cx.check(
                    "api.metrics.last_received_matches_api",
                    ts_metric.is_some() && ts_metric == api_ts,
                    format!("metric={ts_metric:?} api={api_ts:?}"),
                )?;

                // Pause -> 1, resume -> 0.
                let p_before = m1.get(&("hie_source_paused".to_string(), "source=\"met\"".to_string())).copied();
                hie.pause("met", "ops").await?.ok_json(200)?;
                let (m_paused, _) = parse_metrics(&cx.metrics(&hie).await?);
                let p_during = m_paused.get(&("hie_source_paused".to_string(), "source=\"met\"".to_string())).copied();
                hie.resume("met").await?.ok_json(200)?;
                let (m_resumed, _) = parse_metrics(&cx.metrics(&hie).await?);
                let p_after = m_resumed.get(&("hie_source_paused".to_string(), "source=\"met\"".to_string())).copied();
                cx.check_eq(
                    "api.metrics.paused_toggle_matches_api",
                    (p_before, p_during, p_after),
                    (Some(0.0), Some(1.0), Some(0.0)),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.routing.sweep_404_and_405")
            .caps(&["api.routing.errors"])
            .about("wrong methods on every router path return 405 with empty body; unknown paths return 404 with empty body")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;

                // Every route src/api.rs declares, paired with wrong methods.
                let wrong_methods: &[(&str, &[&str])] = &[
                    ("/health", &["POST", "PUT", "DELETE", "PATCH"]),
                    ("/metrics", &["POST", "PUT", "DELETE", "PATCH"]),
                    ("/bulk/tok/manifest.json", &["POST", "PUT", "DELETE"]),
                    ("/bulk/tok/files/1", &["POST", "PUT", "DELETE"]),
                    ("/api/sources", &["PUT", "DELETE", "PATCH"]),
                    ("/api/sources/test", &["PATCH"]),
                    ("/api/sources/sample", &["POST", "PATCH"]),
                    ("/api/sources/sample/pause", &["GET", "PUT", "DELETE"]),
                    ("/api/sources/sample/resume", &["GET", "PUT", "DELETE"]),
                    ("/api/sources/sample/check-now", &["GET", "PUT", "DELETE"]),
                    ("/api/sources/sample/manifests", &["GET", "PUT", "DELETE"]),
                    ("/api/checks/1", &["POST", "PUT", "DELETE"]),
                    ("/api/sources/sample/files", &["POST", "PUT", "DELETE"]),
                    ("/api/sources/sample/loads", &["POST", "PUT", "DELETE"]),
                    ("/api/loads", &["POST", "PUT", "DELETE"]),
                    ("/api/loads/1", &["POST", "PUT", "DELETE"]),
                    ("/api/loads/1/retry", &["GET", "PUT", "DELETE"]),
                    ("/api/sources/sample/stats", &["POST", "PUT", "DELETE"]),
                    ("/api/sources/sample/failures", &["POST", "PUT", "DELETE"]),
                    ("/api/transforms", &["POST", "PUT", "DELETE"]),
                    ("/api/transforms/lab_results", &["POST", "DELETE"]),
                    ("/api/transforms/lab_results/try", &["GET", "PUT", "DELETE"]),
                    ("/api/monitoring/status", &["POST", "PUT", "DELETE"]),
                    ("/api/records", &["POST", "PUT", "DELETE"]),
                    ("/api/records/1", &["POST", "PUT", "DELETE"]),
                    ("/api/records/1/reprocess", &["GET", "PUT", "DELETE"]),
                    ("/api/alerts", &["POST", "PUT", "DELETE"]),
                    ("/api/events", &["POST", "PUT", "DELETE"]),
                    ("/api/secrets", &["PUT", "DELETE"]),
                    ("/api/secrets/1", &["POST", "PATCH"]),
                    ("/api/alert-rules", &["PUT", "DELETE"]),
                    ("/api/alert-rules/1", &["POST", "PATCH"]),
                ];
                let mut bad_405 = Vec::new();
                for (path, methods) in wrong_methods {
                    for method in *methods {
                        let r = hie.send(method, path, None, &[]).await?;
                        if r.status != 405 || !r.body.is_empty() {
                            bad_405.push(format!("{method} {path} -> {} ({} bytes)", r.status, r.body.len()));
                        }
                    }
                }
                cx.check(
                    "api.routing.wrong_methods_405_empty",
                    bad_405.is_empty(),
                    format!("unexpected responses: {}", bad_405.join("; ")),
                )?;

                let unknown_paths = [
                    "/",
                    "/unknown",
                    "/api",
                    "/api/unknown",
                    "/api/sources/sample/unknown",
                    "/api/loads/1/unknown",
                    "/bulk/tok/other.json",
                ];
                let mut bad_404 = Vec::new();
                for path in unknown_paths {
                    let r = hie.get(path).await?;
                    if r.status != 404 || !r.body.is_empty() {
                        bad_404.push(format!("GET {path} -> {} ({} bytes)", r.status, r.body.len()));
                    }
                }
                cx.check(
                    "api.routing.unknown_paths_404_empty",
                    bad_404.is_empty(),
                    format!("unexpected responses: {}", bad_404.join("; ")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("api.store_busy.retry_after")
            .caps(&["api.store_busy"])
            .about("store lock contention answers 503 store_busy with Retry-After: 1 and no partial writes")
            .budget(45)
            .run(|cx| async move {
                // On PostgreSQL, configure a short per-database lock_timeout before the engine connects.
                if let Some(pg_url) = cx.pg_url() {
                    let db_name = pg_url
                        .rsplit('/')
                        .next()
                        .unwrap_or_default()
                        .split('?')
                        .next()
                        .unwrap_or_default()
                        .to_string();
                    let (client, conn) = tokio_postgres::connect(&pg_url, tokio_postgres::NoTls).await?;
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    client
                        .simple_query(&format!("ALTER DATABASE {db_name} SET lock_timeout = '300ms'"))
                        .await?;
                }

                let existing = json!({
                    "id": "existing",
                    "name": "Existing",
                    "source": {"type": "folder", "path": "inbox/existing", "pattern": "*.csv", "poll_seconds": 3600, "min_file_age_ms": 0},
                    "format": "csv",
                    "transform": "transforms/lab_results.py"
                });
                let hie = cx.hie("hie").source(existing).start().await?;
                std::fs::create_dir_all(hie.path("inbox/existing"))?;
                // Wait for the initial scan to finish so no background runner contends while we lock.
                let _ = check_and_wait(&cx, &hie, "existing").await?;

                // Hold an external write lock against the engine's store.
                enum LockGuard {
                    Sqlite {
                        release: tokio::sync::oneshot::Sender<()>,
                        done: tokio::sync::oneshot::Receiver<()>,
                    },
                    Postgres {
                        client: tokio_postgres::Client,
                    },
                }

                let guard = if let Some(pg_url) = cx.pg_url() {
                    let (client, conn) = tokio_postgres::connect(&pg_url, tokio_postgres::NoTls).await?;
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    // Every table the engine made, without naming any: the
                    // store's layout is not part of its contract.
                    client
                        .simple_query(
                            "BEGIN; DO $$ DECLARE t text; BEGIN                              FOR t IN SELECT quote_ident(tablename) FROM pg_tables WHERE schemaname = current_schema() LOOP                              EXECUTE 'LOCK TABLE ' || t || ' IN ACCESS EXCLUSIVE MODE'; END LOOP; END $$;",
                        )
                        .await?;
                    LockGuard::Postgres { client }
                } else {
                    let db_path = hie.path("data/hie.db");
                    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
                    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
                    std::thread::spawn(move || {
                        let conn = rusqlite::Connection::open(&db_path).expect("open sqlite");
                        conn.execute_batch("BEGIN IMMEDIATE").expect("begin immediate");
                        let _ = locked_tx.send(());
                        let _ = release_rx.blocking_recv();
                        let _ = conn.execute_batch("ROLLBACK");
                        drop(conn);
                        let _ = done_tx.send(());
                    });
                    locked_rx.await.context("sqlite lock thread")?;
                    LockGuard::Sqlite {
                        release: release_tx,
                        done: done_rx,
                    }
                };

                let new_src = lab_folder_source("busy-new");
                let r_create = hie.post("/api/sources", new_src.clone()).await?;
                let j_create = r_create.json().unwrap_or(Value::Null);
                cx.check(
                    "api.store_busy.create_503_retry_after",
                    r_create.status == 503
                        && r_create.header("retry-after") == Some("1")
                        && j_create["code"] == "store_busy"
                        && !hie.exists("sources/busy-new.yaml").await,
                    format!("create: {} {:?} {j_create}", r_create.status, r_create.header("retry-after")),
                )?;

                let r_check = hie.post_empty("/api/sources/existing/check-now").await?;
                let j_check = r_check.json().unwrap_or(Value::Null);
                cx.check(
                    "api.store_busy.check_now_503_retry_after",
                    r_check.status == 503
                        && r_check.header("retry-after") == Some("1")
                        && j_check["code"] == "store_busy",
                    format!("check-now: {} {:?} {j_check}", r_check.status, r_check.header("retry-after")),
                )?;

                let r_del = hie.delete("/api/sources/existing").await?;
                let j_del = r_del.json().unwrap_or(Value::Null);
                cx.check(
                    "api.store_busy.delete_503_retry_after",
                    r_del.status == 503
                        && r_del.header("retry-after") == Some("1")
                        && j_del["code"] == "store_busy"
                        && hie.exists("sources/existing.yaml").await,
                    format!("delete: {} {:?} {j_del}", r_del.status, r_del.header("retry-after")),
                )?;

                // Release the external lock.
                match guard {
                    LockGuard::Sqlite { release, done } => {
                        let _ = release.send(());
                        let _ = done.await;
                    }
                    LockGuard::Postgres { client } => {
                        client.simple_query("ROLLBACK").await?;
                    }
                }

                // Retrying after unlock succeeds cleanly.
                let ok_create = hie.post("/api/sources", new_src).await?;
                let ok_check = hie.post_empty("/api/sources/existing/check-now").await?;
                let ok_del = hie.delete("/api/sources/existing").await?;
                cx.check(
                    "api.store_busy.succeeds_after_unlock",
                    ok_create.status == 201 && ok_check.status == 202 && ok_del.status == 204,
                    format!("after unlock: create={} check={} del={}", ok_create.status, ok_check.status, ok_del.status),
                )?;
                Ok(())
            }),
    );

    // scaffold: new scenarios go above this line
}
