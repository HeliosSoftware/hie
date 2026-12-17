//! Scenario group: ingest. Storing before acknowledging (with SIGKILL at each
//! boundary: archive, MLLP ACK, cursor, and an SQS message's archive and
//! delete), duplicates and provenance, the six rejection kinds, Retry and
//! reprocess, the code a record ran with, history kept across a delete and a
//! reused id, the store a binary picks, and stores written by older binaries.
//!
//! The helpers at the end are shared by the runtime groups (`transforms`,
//! `lifecycle`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::fakes::Fault;
use crate::fakes::s3::{Access, FakeS3};
use crate::fakes::sqs::{FakeSqs, s3_event as sqs_event};
use crate::harness::Ctx;
use crate::instance::Hie;
use crate::registry::{Allow, Profile, Registry};
use crate::scn;

const T: Duration = Duration::from_secs(20);

pub fn register(r: &mut Registry) {
    outcomes(r);
    retry_and_reprocess(r);
    provenance(r);
    duplicates_and_history(r);
    acknowledgement(r);
    sqs_acknowledgement(r);
    stores(r);
    upgrade(r);
    // scaffold: new scenarios go above this line
}

// ---- intake outcomes -------------------------------------------------------

fn outcomes(r: &mut Registry) {
    r.add(
        scn!("ingest.outcomes.six_kinds")
            .caps(&["ingest.outcomes"])
            .about("one CSV whose rows end in each of the six rejection kinds, grouped with samples; filtered rows do not fail the load")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                refuse_marked_entries(&hfs);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("out", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[
                    ("a", "ok", ""),
                    ("b1", "data", "xx"),
                    ("b2", "data", "xx"),
                    ("b3", "data", "xx"),
                    ("b4", "data", "xx"),
                    ("b5", "data", "xx"),
                    ("c", "noident", ""),
                    ("d", "filtered", ""),
                    ("e", "raise", ""),
                    ("f", "server", ""),
                ]);
                let mut csv = csv;
                csv.extend_from_slice(b"g,ok,1,one too many\n");
                cx.drop_file(&hie, "out", "inbox/out/mixed.csv", &csv).await?;
                hie.check_now("out").await?;
                let loads = cx.wait_loads_settled(&hie, "out", 1, T).await?;
                let l = &loads[0];
                cx.check_eq(
                    "ingest.outcomes.load_counts",
                    (
                        l["status"].as_str(),
                        l["records"].as_i64(),
                        l["sent"].as_i64(),
                        l["rejected"].as_i64(),
                        l["failing"].as_i64(),
                        l["failed"].as_bool(),
                    ),
                    (Some("done"), Some(11), Some(1), Some(10), Some(9), Some(true)),
                )?;
                let id = l["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let kinds: Vec<(i64, Option<String>)> = recs
                    .iter()
                    .map(|r| {
                        (
                            r["line"].as_i64().unwrap_or_default(),
                            r["error_kind"].as_str().map(str::to_string),
                        )
                    })
                    .collect();
                let k = |s: &str| Some(s.to_string());
                cx.check_eq(
                    "ingest.outcomes.kinds_by_line",
                    kinds,
                    vec![
                        (2, None),
                        (3, k("data")),
                        (4, k("data")),
                        (5, k("data")),
                        (6, k("data")),
                        (7, k("data")),
                        (8, k("validation")),
                        (9, k("filtered")),
                        (10, k("transform")),
                        (11, k("server")),
                        (12, k("parse")),
                    ],
                )?;
                let err = |line: i64| -> String {
                    recs.iter()
                        .find(|r| r["line"] == line)
                        .and_then(|r| r["error"].as_str())
                        .unwrap_or_default()
                        .to_string()
                };
                cx.check(
                    "ingest.outcomes.reasons",
                    err(3) == "value 'xx' is not acceptable"
                        && err(8).contains("neither id nor identifier")
                        && err(9) == "transform returned no resources"
                        && err(10).contains("ValueError: exploded on e")
                        && err(10).contains("Traceback")
                        && err(12).contains("expected 3 columns (key,mode,value), found 4"),
                    format!(
                        "reasons: {:?}",
                        (err(3), err(8), err(9), err(10), err(11), err(12))
                    ),
                )?;
                let sha = fixture_sha(&cx, "transforms/runtime_modes.py")?;
                cx.alias(&sha, "<SHA256:runtime_modes.py>");
                let detail = load_detail(&hie, id).await?;
                let groups = detail["failures"].as_array().cloned().unwrap_or_default();
                let group = |kind: &str| groups.iter().find(|g| g["kind"] == kind).cloned();
                let data = group("data").unwrap_or(Value::Null);
                cx.check(
                    "ingest.outcomes.grouped_with_samples",
                    groups.len() == 6
                        && data["count"] == 5
                        && data["first_line"] == 3
                        && data["samples"].as_array().map(Vec::len) == Some(3)
                        && data["reason"] == "value 'xx' is not acceptable",
                    format!("failures: {groups:?}"),
                )?;
                cx.check(
                    "ingest.outcomes.filtered_group",
                    group("filtered").is_some_and(|g| g["count"] == 1),
                    format!("failures: {groups:?}"),
                )?;
                cx.check(
                    "ingest.outcomes.group_code",
                    ["data", "validation", "filtered", "transform"]
                        .iter()
                        .all(|k| group(k).is_some_and(|g| g["transform_sha256"] == sha.as_str()))
                        && group("parse").is_some_and(|g| g["transform_sha256"].is_null()),
                    format!("failures: {groups:?}"),
                )?;
                let ev = events(&hie, "source=out&kind=record.rejected").await?;
                let mut ev_kinds: Vec<String> = ev
                    .iter()
                    .filter_map(|e| e["error_kind"].as_str().map(str::to_string))
                    .collect();
                ev_kinds.sort();
                ev_kinds.dedup();
                cx.check_eq(
                    "ingest.outcomes.rejected_events",
                    (ev.len(), ev_kinds),
                    (
                        10,
                        ["data", "filtered", "parse", "server", "transform", "validation"]
                            .map(String::from)
                            .to_vec(),
                    ),
                )?;
                let fin = events(&hie, "source=out&kind=load.finished").await?;
                cx.check_subset(
                    "ingest.outcomes.finished_event",
                    fin.first().map(|e| &e["detail"]).unwrap_or(&Value::Null),
                    &json!({"records": 11, "sent": 1, "rejected": 10, "failing": 9}),
                )?;
                let stats = hie.get_json("/api/sources/out/stats?days=1").await?;
                cx.check_subset(
                    "ingest.outcomes.stats_filtered_apart",
                    &stats["today"],
                    &json!({"rejected": 10, "failing": 9}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.outcomes.filtered_and_empty")
            .caps(&["ingest.outcomes_quiet"])
            .about("a load whose rows were all filtered does not fail; a header-only file is a done load with no rows")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("quiet", "runtime_modes"))
                    .start()
                    .await?;
                let filtered = rows(&[("a", "filtered", ""), ("b", "empty", "")]);
                cx.drop_file(&hie, "quiet", "inbox/quiet/filtered.csv", &filtered)
                    .await?;
                cx.drop_file(&hie, "quiet", "inbox/quiet/header.csv", b"key,mode,value\n")
                    .await?;
                hie.check_now("quiet").await?;
                let loads = cx.wait_loads_settled(&hie, "quiet", 2, T).await?;
                let by = |n: &str| {
                    loads
                        .iter()
                        .find(|l| l["name"] == n)
                        .cloned()
                        .unwrap_or(Value::Null)
                };
                cx.check_subset(
                    "ingest.outcomes.filtered_not_failing",
                    &by("filtered.csv"),
                    &json!({"status": "done", "records": 2, "sent": 0, "rejected": 2, "failing": 0, "failed": false}),
                )?;
                cx.check_subset(
                    "ingest.outcomes.zero_rows",
                    &by("header.csv"),
                    &json!({"status": "done", "records": 0, "sent": 0, "rejected": 0, "failing": 0, "failed": false}),
                )?;
                let failed = hie.get_json("/api/loads?status=failed&source=quiet").await?;
                cx.check_eq(
                    "ingest.outcomes.not_listed_failed",
                    failed["loads"].as_array().map(Vec::len),
                    Some(0),
                )?;
                let stats = hie.get_json("/api/sources/quiet/stats?days=1").await?;
                cx.check_subset(
                    "ingest.outcomes.stats_quiet",
                    &stats["today"],
                    &json!({"rejected": 2, "failing": 0}),
                )?;
                cx.check_eq("ingest.outcomes.nothing_delivered", hfs.batches().len(), 0)?;
                Ok(())
            }),
    );
}

// ---- Retry and reprocess ---------------------------------------------------

/// A transform whose rejections carry fixed reasons; `fixed` accepts everything.
fn fixable_code(fixed: bool) -> String {
    let body = if fixed {
        "    return {\"resourceType\": \"Observation\", \"status\": \"final\", \"code\": {\"text\": record[\"mode\"]},\n            \"identifier\": [{\"system\": \"urn:hv:runtime\", \"value\": record[\"key\"]}]}\n"
    } else {
        "    if record[\"mode\"] == \"a\":\n        raise DataError(\"reason A\")\n    if record[\"mode\"] == \"b\":\n        raise DataError(\"reason B\")\n    return {\"resourceType\": \"Observation\", \"status\": \"final\", \"code\": {\"text\": \"ok\"},\n            \"identifier\": [{\"system\": \"urn:hv:runtime\", \"value\": record[\"key\"]}]}\n"
    };
    format!(
        "# hie-verify: a transform fixed through the API ({})\nfrom hie import DataError\n\n\ndef transform(record, context):\n{body}",
        if fixed { "fixed" } else { "first" }
    )
}

fn retry_and_reprocess(r: &mut Registry) {
    r.add(
        scn!("ingest.retry.by_reason_then_all")
            .caps(&["ingest.retry"])
            .about("Retry by reason puts back only those rows, Retry all the rest; each writes load.retried and record.retried")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .file("transforms/hv_fixable.py", fixable_code(false))
                    .source(rt_source("fix", "hv_fixable"))
                    .start()
                    .await?;
                let csv = rows(&[("k1", "ok", ""), ("k2", "a", ""), ("k3", "a", ""), ("k4", "b", "")]);
                cx.drop_file(&hie, "fix", "inbox/fix/f.csv", &csv).await?;
                hie.check_now("fix").await?;
                let loads = cx.wait_loads_settled(&hie, "fix", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                cx.check_subset(
                    "ingest.retry.first_finish",
                    &loads[0],
                    &json!({"sent": 1, "rejected": 3, "failing": 3, "failed": true}),
                )?;
                let fixed = fixable_code(true);
                hie.put("/api/transforms/hv_fixable", json!({"code": fixed}))
                    .await?
                    .ok_json(200)?;
                let v2 = sha256_hex(fixed.as_bytes());
                let v1 = sha256_hex(fixable_code(false).as_bytes());
                cx.alias(&v1, "<SHA256:hv_fixable.v1>");
                cx.alias(&v2, "<SHA256:hv_fixable.v2>");

                let r1 = hie
                    .post(&format!("/api/loads/{id}/retry"), json!({"reason": "reason A"}))
                    .await?
                    .ok_json(202)?;
                cx.check_subset(
                    "ingest.retry.by_reason_answer",
                    &r1,
                    &json!({"load": id, "retried": 2, "reason": "reason A"}),
                )?;
                let l = wait_load(&cx, &hie, id, "two rows retried by reason", |l| {
                    l["status"] == "done" && l["sent"] == 3
                })
                .await?;
                cx.check_subset(
                    "ingest.retry.by_reason_effect",
                    &l,
                    &json!({"sent": 3, "rejected": 1, "failing": 1, "failed": true}),
                )?;
                let recs = records(&hie, id).await?;
                let sha_of = |key: &str| {
                    recs.iter()
                        .find(|r| json_of(&r["raw"])["key"] == key)
                        .map(|r| r["transform_sha256"].clone())
                        .unwrap_or(Value::Null)
                };
                cx.check(
                    "ingest.retry.code_per_row",
                    sha_of("k2") == v2.as_str()
                        && sha_of("k3") == v2.as_str()
                        && sha_of("k4") == v1.as_str()
                        && sha_of("k1") == v1.as_str(),
                    format!("records: {recs:?}"),
                )?;
                let r2 = hie
                    .post_empty(&format!("/api/loads/{id}/retry"))
                    .await?
                    .ok_json(202)?;
                cx.check_eq("ingest.retry.all_answer", r2["retried"].as_i64(), Some(1))?;
                let l = wait_load(&cx, &hie, id, "the last row retried", |l| {
                    l["status"] == "done" && l["sent"] == 4
                })
                .await?;
                cx.check_subset(
                    "ingest.retry.all_effect",
                    &l,
                    &json!({"sent": 4, "rejected": 0, "failing": 0, "failed": false}),
                )?;
                let r3 = hie
                    .post_empty(&format!("/api/loads/{id}/retry"))
                    .await?
                    .ok_json(202)?;
                cx.check_eq("ingest.retry.nothing_left", r3["retried"].as_i64(), Some(0))?;
                let retried = events(&hie, "source=fix&kind=load.retried").await?;
                cx.check(
                    "ingest.retry.load_events",
                    retried.len() == 2
                        && retried[0]["reason"] == "reason A"
                        && retried[0]["detail"]["retried"] == 2
                        && retried[1]["reason"].is_null()
                        && retried[1]["detail"]["retried"] == 1
                        && retried.iter().all(|e| e["load_id"] == id),
                    format!("load.retried events: {retried:?}"),
                )?;
                let rec_ev = events(&hie, "source=fix&kind=record.retried").await?;
                cx.check(
                    "ingest.retry.record_events",
                    rec_ev.len() == 3
                        && rec_ev.iter().all(|e| {
                            e["detail"]["from_status"] == "rejected"
                                && e["detail"]["corrected"] == false
                                && e["load_id"] == id
                        }),
                    format!("record.retried events: {rec_ev:?}"),
                )?;
                let finished = events(&hie, "source=fix&kind=load.finished").await?;
                cx.check_eq("ingest.retry.finished_each_time", finished.len(), 3)?;
                let missing = hie.post_empty("/api/loads/999999/retry").await?;
                cx.check_eq("ingest.retry.unknown_load", missing.status, 404)?;
                cx.check_eq("ingest.retry.delivered_once_each", hfs.ledger_len(), 4)?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.reprocess.corrected_and_plain")
            .caps(&["ingest.reprocess"])
            .about("reprocess with a corrected raw keeps the original; a plain reprocess runs a sent record again")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("rep", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[("k1", "data", "bad"), ("k2", "ok", "first")]);
                cx.drop_file(&hie, "rep", "inbox/rep/r.csv", &csv).await?;
                hie.check_now("rep").await?;
                let loads = cx.wait_loads_settled(&hie, "rep", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let rid = |line: i64| {
                    recs.iter()
                        .find(|r| r["line"] == line)
                        .and_then(|r| r["id"].as_i64())
                        .unwrap_or_default()
                };
                let (bad, good) = (rid(2), rid(3));
                let corrected = json!({"key": "k1", "mode": "ok", "value": "fixed"});
                let a = hie
                    .post(
                        &format!("/api/records/{bad}/reprocess"),
                        json!({"raw": corrected}),
                    )
                    .await?
                    .ok_json(202)?;
                cx.check_eq(
                    "ingest.reprocess.corrected_answer",
                    a,
                    json!({"id": bad, "status": "received", "corrected": true}),
                )?;
                let rec = wait_record(&cx, &hie, bad, |r| r["status"] == "sent").await?;
                cx.check(
                    "ingest.reprocess.original_kept",
                    json_of(&rec["raw"]) == corrected
                        && json_of(&rec["original_raw"])
                            == json!({"key": "k1", "mode": "data", "value": "bad"})
                        && json_of(&rec["resources"])[0]["valueString"] == "fixed",
                    format!("record: {rec}"),
                )?;
                let b = hie
                    .post_empty(&format!("/api/records/{good}/reprocess"))
                    .await?
                    .ok_json(202)?;
                cx.check_eq("ingest.reprocess.plain_answer", b["corrected"].as_bool(), Some(false))?;
                let key = "Observation|urn:hv:runtime|k2";
                let hfs2 = hfs.clone();
                cx.wait_until("k2 written a second time", T, move || {
                    let hfs = hfs2.clone();
                    async move {
                        let st = hfs.state.lock().unwrap();
                        let id = st.identifiers.get(key).cloned();
                        Ok(id
                            .and_then(|id| st.ledger.get(&format!("Observation/{id}")).map(|s| s.writes.len()))
                            .filter(|n| *n >= 2)
                            .map(|_| ()))
                    }
                })
                .await?;
                let rec = wait_record(&cx, &hie, good, |r| r["status"] == "sent").await?;
                cx.check(
                    "ingest.reprocess.plain_rerun",
                    rec["original_raw"].is_null() && json_of(&rec["raw"])["value"] == "first",
                    format!("record: {rec}"),
                )?;
                let ev = events(&hie, "source=rep&kind=record.retried").await?;
                cx.check(
                    "ingest.reprocess.events",
                    ev.len() == 2
                        && ev[0]["record_id"] == bad
                        && ev[0]["detail"] == json!({"from_status": "rejected", "corrected": true})
                        && ev[1]["record_id"] == good
                        && ev[1]["detail"] == json!({"from_status": "sent", "corrected": false}),
                    format!("events: {ev:?}"),
                )?;
                let missing = hie.post_empty("/api/records/999999/reprocess").await?;
                cx.check_eq("ingest.reprocess.unknown_record", missing.status, 404)?;
                cx.wait_loads_settled(&hie, "rep", 1, T).await?;
                Ok(())
            }),
    );
}

// ---- the code a record ran with ------------------------------------------

fn provenance(r: &mut Registry) {
    r.add(
        scn!("ingest.provenance.code_groups")
            .caps(&["ingest.transform_code"])
            .about("each record names the SHA-256 of the code that settled it; groups split by code after a fix")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let v1 = "# hie-verify provenance v1\nfrom hie import DataError\n\n\ndef transform(record, context):\n    if record[\"mode\"] == \"bad\":\n        raise DataError(\"still bad\")\n    return {\"resourceType\": \"Observation\", \"identifier\": [{\"system\": \"urn:hv:runtime\", \"value\": record[\"key\"]}], \"status\": \"final\", \"code\": {\"text\": \"v1\"}}\n";
                let v2 = v1.replace("provenance v1", "provenance v2 (same reasons)");
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                // Saved through the API: the code is the UTF-8 of what was sent.
                let put = hie
                    .put("/api/transforms/hv_prov", json!({"code": v1}))
                    .await?;
                cx.check_eq("ingest.code.created", put.status, 201)?;
                hie.post("/api/sources", rt_source("prov", "hv_prov"))
                    .await?
                    .ok_json(201)?;
                let (s1, s2) = (sha256_hex(v1.as_bytes()), sha256_hex(v2.as_bytes()));
                cx.alias(&s1, "<SHA256:hv_prov.v1>");
                cx.alias(&s2, "<SHA256:hv_prov.v2>");
                let csv = rows(&[("p1", "ok", ""), ("p2", "bad", ""), ("p3", "bad", "")]);
                let mut with_parse = csv.clone();
                with_parse.extend_from_slice(b"p4\n");
                cx.drop_file(&hie, "prov", "inbox/prov/p.csv", &with_parse)
                    .await?;
                hie.check_now("prov").await?;
                let loads = cx.wait_loads_settled(&hie, "prov", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                let list = hie
                    .get_json(&format!("/api/records?file_id={id}&limit=100"))
                    .await?;
                let shas: Vec<Value> = {
                    let mut v: Vec<(i64, Value)> = list["records"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .into_iter()
                        .map(|r| (r["line"].as_i64().unwrap_or(0), r["transform_sha256"].clone()))
                        .collect();
                    v.sort_by_key(|x| x.0);
                    v.into_iter().map(|x| x.1).collect()
                };
                cx.check_eq(
                    "ingest.code.sha_of_saved_code",
                    shas,
                    vec![json!(s1), json!(s1), json!(s1), Value::Null],
                )?;
                // A second version with the same reasons, and one row run again.
                hie.put("/api/transforms/hv_prov", json!({"code": v2}))
                    .await?
                    .ok_json(200)?;
                let recs = records(&hie, id).await?;
                let p2 = recs
                    .iter()
                    .find(|r| r["line"] == 3)
                    .and_then(|r| r["id"].as_i64())
                    .context("record p2")?;
                hie.post_empty(&format!("/api/records/{p2}/reprocess"))
                    .await?
                    .ok_json(202)?;
                let want = s2.clone();
                wait_record(&cx, &hie, p2, move |r| {
                    r["status"] == "rejected" && r["transform_sha256"] == want.as_str()
                })
                .await?;
                let detail = load_detail(&hie, id).await?;
                let mut groups: Vec<(String, String, Value, i64)> = detail["failures"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|g| {
                        (
                            g["kind"].as_str().unwrap_or_default().to_string(),
                            g["reason"].as_str().unwrap_or_default().to_string(),
                            g["transform_sha256"].clone(),
                            g["count"].as_i64().unwrap_or(0),
                        )
                    })
                    .collect();
                groups.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.to_string().cmp(&b.2.to_string())));
                let mut expected = vec![
                    ("data".to_string(), "still bad".to_string(), json!(s1), 1),
                    ("data".to_string(), "still bad".to_string(), json!(s2), 1),
                ];
                expected.sort_by_key(|a| a.2.to_string());
                let parse_group = groups.iter().find(|g| g.0 == "parse").cloned();
                groups.retain(|g| g.0 != "parse");
                cx.check_eq("ingest.code.groups_split_by_code", groups, expected)?;
                cx.check(
                    "ingest.code.parse_names_no_code",
                    parse_group.is_some_and(|g| g.2.is_null() && g.3 == 1),
                    "the parse row's group names a code",
                )?;
                let ts = hie.get_json("/api/transforms").await?;
                let entry = ts["transforms"]
                    .as_array()
                    .and_then(|a| a.iter().find(|t| t["name"] == "hv_prov").cloned())
                    .unwrap_or(Value::Null);
                cx.check_subset(
                    "ingest.code.listed",
                    &entry,
                    &json!({"name": "hv_prov", "path": "transforms/hv_prov.py", "size": v2.len(), "used_by": ["prov"]}),
                )?;
                let got = hie.get_json("/api/transforms/hv_prov").await?;
                cx.check_eq(
                    "ingest.code.read_back",
                    got,
                    json!({"name": "hv_prov", "code": v2}),
                )?;
                Ok(())
            }),
    );
}

// ---- duplicates, provenance and history -------------------------------------

fn duplicates_and_history(r: &mut Registry) {
    r.add(
        scn!("ingest.duplicates.per_source")
            .caps(&["ingest.duplicates"])
            .about("the same bytes twice in one source are a duplicate with no rows; another source takes them; records keep their provenance")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("dupa", "runtime_modes"))
                    .source(rt_source("dupb", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[("d1", "ok", "x"), ("d2", "ok", "y")]);
                let sha = sha256_hex(&csv);
                cx.drop_file(&hie, "dupa", "inbox/dupa/one.csv", &csv).await?;
                hie.check_now("dupa").await?;
                let first = cx.wait_loads_settled(&hie, "dupa", 1, T).await?;
                let original = first[0]["id"].as_i64().context("load id")?;
                cx.drop_file(&hie, "dupa", "inbox/dupa/again.csv", &csv).await?;
                cx.drop_file(&hie, "dupb", "inbox/dupb/one.csv", &csv).await?;
                hie.check_now("dupa").await?;
                hie.check_now("dupb").await?;
                let a = cx.wait_loads_settled(&hie, "dupa", 2, T).await?;
                let b = cx.wait_loads_settled(&hie, "dupb", 1, T).await?;
                let dup = a.iter().find(|l| l["name"] == "again.csv").cloned().unwrap_or(Value::Null);
                cx.check_subset(
                    "ingest.duplicates.recorded",
                    &dup,
                    &json!({"status": "duplicate", "duplicate_of": original, "records": 0, "failed": false}),
                )?;
                cx.check_subset(
                    "ingest.duplicates.other_source_takes_it",
                    &b[0],
                    &json!({"status": "done", "records": 2, "sent": 2, "duplicate_of": null}),
                )?;
                let ev = events(&hie, "source=dupa&kind=load.duplicate").await?;
                cx.check(
                    "ingest.duplicates.event",
                    ev.len() == 1
                        && ev[0]["detail"]["duplicate_of"] == original
                        && ev[0]["detail"]["name"] == "again.csv",
                    format!("events: {ev:?}"),
                )?;
                let inbox = hie.list("inbox/dupa").await;
                cx.check("ingest.duplicates.archived", inbox.is_empty(), format!("left in the inbox: {inbox:?}"))?;
                let recs = records(&hie, original).await?;
                let r0 = recs.first().cloned().unwrap_or(Value::Null);
                cx.check(
                    "ingest.duplicates.record_provenance",
                    recs.len() == 2
                        && r0["file"] == "one.csv"
                        && r0["file_sha256"] == sha.as_str()
                        && r0["line"] == 2
                        && r0["file_id"] == original
                        && json_of(&r0["raw"]) == json!({"key": "d1", "mode": "ok", "value": "x"})
                        && r0["original_raw"].is_null()
                        && r0["received_at"].is_string(),
                    format!("record: {r0}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.history.deleted_and_reused_id")
            .caps(&["ingest.history"])
            .about("a deleted source keeps its loads under its id and name; the same id created again takes them over, dedupe included")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let mut def = rt_source("hist", "runtime_modes");
                def["name"] = json!("History one");
                let hie = cx.hie("hie").hfs(&hfs).source(def.clone()).start().await?;
                let csv = rows(&[("h1", "ok", ""), ("h2", "data", "x")]);
                cx.drop_file(&hie, "hist", "inbox/hist/a.csv", &csv).await?;
                hie.check_now("hist").await?;
                let first = cx.wait_loads_settled(&hie, "hist", 1, T).await?;
                let id = first[0]["id"].as_i64().context("load id")?;
                let del = hie.delete("/api/sources/hist").await?;
                cx.check("ingest.history.deleted", del.status < 300, format!("DELETE answered {}", del.status))?;
                cx.check_eq(
                    "ingest.history.source_gone",
                    hie.get("/api/sources/hist").await?.status,
                    404,
                )?;
                let kept = hie.get_json("/api/loads?source=hist").await?;
                let l = kept["loads"].as_array().and_then(|a| a.first()).cloned().unwrap_or(Value::Null);
                cx.check_subset(
                    "ingest.history.loads_kept",
                    &l,
                    &json!({"id": id, "source_id": "hist", "source_name": "History one", "method": null, "sent": 1, "rejected": 1}),
                )?;
                let ev = events(&hie, "source=hist").await?;
                cx.check(
                    "ingest.history.events_kept",
                    ev.iter().any(|e| e["kind"] == "load.finished" && e["load_id"] == id),
                    format!("events: {ev:?}"),
                )?;
                let mut again = def.clone();
                again["name"] = json!("History two");
                let created = hie.post("/api/sources", again).await?;
                cx.check_eq("ingest.history.recreated", created.status, 201)?;
                let listed = hie.get_json("/api/sources/hist/loads").await?;
                let ids: Vec<i64> = listed["loads"]
                    .as_array()
                    .or(listed.as_array())
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|l| l["id"].as_i64())
                    .collect();
                cx.check_eq("ingest.history.reused_id_lists_them", ids, vec![id])?;
                let src = hie.get_json("/api/sources/hist").await?;
                cx.check_subset(
                    "ingest.history.counts_carried",
                    &src["records"],
                    &json!({"sent": 1, "rejected": 1}),
                )?;
                cx.drop_file(&hie, "hist", "inbox/hist/a-again.csv", &csv).await?;
                let fresh = rows(&[("h3", "ok", "")]);
                cx.drop_file(&hie, "hist", "inbox/hist/b.csv", &fresh).await?;
                hie.check_now("hist").await?;
                let loads = cx.wait_loads_settled(&hie, "hist", 3, T).await?;
                let by = |n: &str| loads.iter().find(|l| l["name"] == n).cloned().unwrap_or(Value::Null);
                cx.check_subset(
                    "ingest.history.dedupe_across_ids",
                    &by("a-again.csv"),
                    &json!({"status": "duplicate", "duplicate_of": id}),
                )?;
                cx.check_subset(
                    "ingest.history.new_name",
                    &by("b.csv"),
                    &json!({"status": "done", "source_name": "History two", "sent": 1}),
                )?;
                cx.check_subset(
                    "ingest.history.old_name_kept",
                    &by("a.csv"),
                    &json!({"source_name": "History one"}),
                )?;
                Ok(())
            }),
    );
}

// ---- store before acknowledgement -------------------------------------------

fn acknowledgement(r: &mut Registry) {
    r.add(
        scn!("ingest.ack.kill_after_archive")
            .caps(&["ingest.ack_folder"])
            .about("SIGKILL the moment a dropped file leaves the inbox: its load and rows are already stored")
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle) // a pass cut short
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("ack", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[("x1", "ok", ""), ("x2", "ok", ""), ("x3", "ok", "")]);
                cx.drop_file(&hie, "ack", "inbox/ack/drop.csv", &csv).await?;
                let p = hie.path("inbox/ack/drop.csv");
                hie.check_now("ack").await?;
                cx.wait_until("the file to leave the inbox", T, move || {
                    let p = p.clone();
                    async move { Ok((!p.exists()).then_some(())) }
                })
                .await?;
                hie.kill().await?;
                hie.start().await?;
                hie.check_now("ack").await?;
                let loads = cx.wait_loads_settled(&hie, "ack", 1, T).await?;
                cx.check_eq("ingest.ack.one_load", loads.len(), 1)?;
                cx.check_subset(
                    "ingest.ack.rows_kept",
                    &loads[0],
                    &json!({"name": "drop.csv", "status": "done", "records": 3, "sent": 3}),
                )?;
                cx.check(
                    "ingest.ack.archived",
                    hie.list("inbox/ack/processed").await.iter().any(|n| n.contains("drop")),
                    "drop.csv is not in the archive",
                )?;
                cx.check_eq("ingest.ack.delivered", hfs.ledger_len(), 3)?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.ack.kill_after_store")
            .caps(&["ingest.ack_folder_early"])
            .about("SIGKILL as soon as a load is listed: after a restart nothing is lost and nothing is loaded twice")
            // A launcher orphaned by the SIGKILL lives on for about 10 s.
            .slow()
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                // A slow first row keeps the pass busy after the load is stored.
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("early", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[("y1", "sleep", "0.3"), ("y2", "ok", ""), ("y3", "ok", "")]);
                cx.drop_file(&hie, "early", "inbox/early/drop.csv", &csv).await?;
                hie.check_now("early").await?;
                let h = hie.clone();
                cx.wait_until("the load to be listed", T, move || {
                    let h = h.clone();
                    async move {
                        let v = h.get_json("/api/sources/early/loads").await?;
                        Ok(v["loads"].as_array().is_some_and(|a| !a.is_empty()).then_some(()))
                    }
                })
                .await?;
                hie.kill().await?;
                // A worker killed with its engine ends once its stdin closes.
                wait_no_processes(&cx, &hie).await?;
                hie.start().await?;
                hie.check_now("early").await?;
                let loads = cx.wait_loads_settled(&hie, "early", 1, T).await?;
                let real: Vec<&Value> = loads.iter().filter(|l| l["status"] != "duplicate").collect();
                cx.check_eq("ingest.ack.early_one_load", real.len(), 1)?;
                cx.check(
                    "ingest.ack.early_duplicates_only",
                    loads.iter().filter(|l| l["status"] == "duplicate").all(|l| l["duplicate_of"] == real[0]["id"]),
                    format!("loads: {loads:?}"),
                )?;
                cx.check_subset(
                    "ingest.ack.early_rows",
                    real[0],
                    &json!({"records": 3, "sent": 3, "rejected": 0}),
                )?;
                cx.check_eq("ingest.ack.early_delivered", hfs.ledger_len(), 3)?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.ack.mllp_kill_after_aa")
            .caps(&["ingest.ack_mllp"])
            .about("an MLLP message acknowledged AA survives a SIGKILL right after the ACK")
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let port = cx.port("mllp")?;
                let def = json!({
                    "id": "adt", "name": "ADT",
                    "source": {"type": "mllp", "listen": format!("127.0.0.1:{port}"),
                               "spool": "spool/adt", "poll_seconds": 1},
                    "transform": "transforms/hl7_adt_patient.py",
                    "delivery": {"batch_size": 10, "initial_backoff_ms": 100, "max_backoff_ms": 400}
                });
                let hie = cx.hie("hie").hfs(&hfs).source(def).start().await?;
                wait_listening(&cx, port).await?;
                let msg = "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120000||ADT^A01|HV0001|P|2.5.1\rPID|1||HV-MRN-1^^^NORTH^MR||Doe^Jane||19800101|F\r";
                let ack = mllp_send(port, msg.as_bytes()).await?;
                cx.check(
                    "ingest.ack.mllp_aa",
                    ack.contains("MSA|AA|HV0001"),
                    format!("ACK: {ack:?}"),
                )?;
                hie.kill().await?;
                hie.start().await?;
                hie.check_now("adt").await?;
                let loads = cx.wait_loads_settled(&hie, "adt", 1, T).await?;
                cx.check(
                    "ingest.ack.mllp_stored",
                    loads.len() == 1 && loads[0]["records"] == 1 && loads[0]["sent"] == 1,
                    format!("loads: {loads:?}"),
                )?;
                let patient = hfs
                    .ledger()
                    .values()
                    .map(|s| s.resource.clone())
                    .find(|r| r["resourceType"] == "Patient")
                    .unwrap_or(Value::Null);
                cx.check_subset(
                    "ingest.ack.mllp_delivered",
                    &patient,
                    &json!({"identifier": [{"system": "urn:helios:hie:mrn", "value": "HV-MRN-1"}],
                            "name": [{"family": "Doe", "given": ["Jane"]}], "gender": "female", "birthDate": "1980-01-01"}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.ack.cursor_after_store")
            .caps(&["ingest.ack_cursor"])
            .about("a database source killed mid-pass loses no row: the cursor moves only once rows are stored")
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let db = cx.root().join("lab.sqlite");
                {
                    let c = rusqlite::Connection::open(&db)?;
                    c.execute_batch(
                        "CREATE TABLE labs (id INTEGER PRIMARY KEY, patient TEXT, code TEXT, display TEXT, value REAL, unit TEXT, taken_at TEXT);",
                    )?;
                    for i in 1..=6 {
                        c.execute(
                            "INSERT INTO labs VALUES (?1, ?2, '2345-7', 'Glucose', ?3, 'mg/dL', '2026-10-15T08:00:00Z')",
                            rusqlite::params![i, format!("{}", 100 + i), 90.0 + i as f64],
                        )?;
                    }
                }
                let def = json!({
                    "id": "labdb", "name": "Lab DB",
                    "source": {"type": "database", "url_env": "HV_LAB_DB",
                               "query": "SELECT id, patient, code, display, value, unit, taken_at FROM labs WHERE id > {cursor} ORDER BY id LIMIT 2",
                               "cursor_column": "id", "cursor_start": "0", "poll_seconds": 1, "max_runs": 1},
                    "transform": "transforms/sql_lab_results.py",
                    "delivery": {"batch_size": 10, "initial_backoff_ms": 100, "max_backoff_ms": 400}
                });
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HV_LAB_DB", &format!("sqlite:{}", db.display()))
                    .source(def)
                    .start()
                    .await?;
                let h = hie.clone();
                cx.wait_until("a first load of rows", T, move || {
                    let h = h.clone();
                    async move {
                        let v = h.get_json("/api/sources/labdb/loads").await?;
                        Ok(v["loads"].as_array().is_some_and(|a| !a.is_empty()).then_some(()))
                    }
                })
                .await?;
                hie.kill().await?;
                hie.start().await?;
                let hfs2 = hfs.clone();
                cx.wait_until("every row delivered", T, move || {
                    let hfs = hfs2.clone();
                    async move {
                        Ok((1..=6)
                            .all(|i| hfs.resource(&format!("Observation/lab-{i}")).is_some())
                            .then_some(()))
                    }
                })
                .await?;
                cx.passed("ingest.ack.cursor_no_row_lost");
                let loads = cx.wait_loads_settled(&hie, "labdb", 3, T).await?;
                let rows_sent: i64 = loads.iter().map(|l| l["sent"].as_i64().unwrap_or(0)).sum();
                cx.check(
                    "ingest.ack.cursor_rows_once_or_dup",
                    loads.iter().all(|l| l["status"] == "done" || l["status"] == "duplicate")
                        && rows_sent >= 6,
                    format!("loads: {loads:?}"),
                )?;
                cx.check_eq("ingest.ack.cursor_ledger", hfs.ledger_len(), 6)?;
                Ok(())
            }),
    );
}

// ---- SQS: the delete is the acknowledgement -----------------------------------

/// Where an S3 source with a notification queue is when the engine is killed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SqsCrash {
    /// The load is stored and archived; the queue holds the message's delete.
    BeforeDelete,
    /// The load is stored; the bucket holds the archive copy (nothing is
    /// archived or deleted yet).
    BeforeArchive,
    /// The queue has deleted the message.
    AfterDelete,
}

const SQS_AK: &str = "AKIAHVRUNTIME0000001";

fn is_sqs_delete(r: &crate::fakes::Req) -> bool {
    r.header("x-amz-target") == Some("AmazonSQS.DeleteMessageBatch")
}

fn is_s3_copy(r: &crate::fakes::Req) -> bool {
    r.method == "PUT" && r.header("x-amz-copy-source").is_some()
}

/// An S3 source on `in/` of the stand-in bucket, announced by `queue`, run
/// by `runtime_modes.py`, signed with the stored credential `bucket-key`.
fn sqs_source(id: &str, s3: &FakeS3, queue: &FakeSqs) -> Value {
    json!({
        "id": id,
        "name": format!("Runtime {id}"),
        "source": {"type": "s3", "bucket": s3.bucket, "endpoint": s3.engine_endpoint(),
                   "region": "us-east-1", "prefix": "in/", "pattern": "*.csv",
                   "credential": "bucket-key", "queue": queue.engine_url(),
                   "relist_seconds": 3600, "poll_seconds": 1, "min_file_age_ms": 0},
        "format": "csv",
        "transform": "transforms/runtime_modes.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

/// Every load of a source, newest first.
async fn source_loads(hie: &Hie, source: &str) -> Result<Vec<Value>> {
    Ok(hie
        .get_json(&format!("/api/sources/{source}/loads?limit=1000"))
        .await?["loads"]
        .as_array()
        .cloned()
        .unwrap_or_default())
}

/// The receive operations of the queue that handed out `msg`.
fn receives_of(q: &FakeSqs, msg: &str) -> usize {
    q.ops()
        .iter()
        .filter(|o| o.op == "receive" && o.messages.iter().any(|m| m == msg))
        .count()
}

fn sqs_kill(r: &mut Registry, id: &'static str, at: SqsCrash, about: &'static str) {
    r.add(
        scn!(id)
            .caps(&["ingest.ack_sqs"])
            .about(about)
            .allow(Allow::UncleanStop) // killed on purpose
            .allow(Allow::EventLifecycle)
            .run(move |cx| async move {
                let secret = cx.canary("s3-secret");
                let ring: std::collections::BTreeMap<String, String> =
                    [(SQS_AK.to_string(), secret.clone())].into_iter().collect();
                let s3 = cx
                    .fake_s3("s3", "drops", Access::Signed(ring.clone()))
                    .await?;
                let q = cx.fake_sqs(ring).await?;
                // A message not deleted comes back two seconds after its receive.
                q.set_visibility(Duration::from_secs(2));
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                hie.post(
                    "/api/secrets",
                    json!({"name": "bucket-key", "kind": "aws",
                           "value": {"access_key_id": SQS_AK, "secret_access_key": secret}}),
                )
                .await?
                .ok_json(201)?;
                hie.post("/api/sources", sqs_source("sq", &s3, &q))
                    .await?
                    .ok_json(201)?;
                // The full listing at start is over: what follows is announced.
                let s = s3.clone();
                cx.wait_until("the listing at start", T, move || {
                    let s = s.clone();
                    async move { Ok((!s.ops_of("list").is_empty()).then_some(())) }
                })
                .await?;
                match at {
                    SqsCrash::BeforeDelete => {
                        q.faults
                            .push(is_sqs_delete, Some(1), Fault::Hang(Duration::from_secs(60)))
                    }
                    SqsCrash::BeforeArchive => {
                        s3.faults
                            .push(is_s3_copy, Some(1), Fault::Hang(Duration::from_secs(60)))
                    }
                    SqsCrash::AfterDelete => {}
                }
                let csv = rows(&[("s1", "ok", ""), ("s2", "ok", ""), ("s3", "ok", "")]);
                s3.put_object("in/a.csv", csv.clone());
                let msg = q.send(&sqs_event("drops", "in/a.csv", csv.len()).to_string());
                let (q2, s32, m2) = (q.clone(), s3.clone(), msg.clone());
                cx.wait_until("the engine at the crash point", T, move || {
                    let (q, s3, msg) = (q2.clone(), s32.clone(), m2.clone());
                    async move {
                        Ok(match at {
                            SqsCrash::BeforeDelete => q.server.journal.count(is_sqs_delete) > 0,
                            SqsCrash::BeforeArchive => s3.server.journal.count(is_s3_copy) > 0,
                            SqsCrash::AfterDelete => q.deleted().contains(&msg),
                        }
                        .then_some(()))
                    }
                })
                .await?;
                let before = source_loads(&hie, "sq").await?;
                match at {
                    SqsCrash::BeforeDelete => cx.check(
                        "ingest.ack_sqs.stored_before_delete",
                        before.len() == 1
                            && before[0]["records"] == 3
                            && q.remaining().contains(&msg)
                            && s3.keys().iter().any(|k| k.ends_with("-a.csv"))
                            && !s3.keys().contains(&"in/a.csv".to_string()),
                        format!(
                            "loads {before:?}; queue {:?}; bucket {:?}",
                            q.remaining(),
                            s3.keys()
                        ),
                    )?,
                    SqsCrash::BeforeArchive => cx.check(
                        "ingest.ack_sqs.stored_before_archive",
                        before.len() == 1
                            && before[0]["records"] == 3
                            && q.remaining().contains(&msg),
                        format!("loads {before:?}; queue {:?}", q.remaining()),
                    )?,
                    SqsCrash::AfterDelete => cx.check(
                        "ingest.ack_sqs.stored_before_deleted",
                        before.len() == 1 && before[0]["records"] == 3,
                        format!("loads {before:?}"),
                    )?,
                }
                let receives_before = receives_of(&q, &msg);
                hie.kill().await?;
                wait_no_processes(&cx, &hie).await?;
                hie.start().await?;
                // Settled: the message gone from the queue, every row of the
                // load sent, nothing processing.
                let (h, q2, m2) = (hie.clone(), q.clone(), msg.clone());
                let loads = cx
                    .wait_until("the message deleted and the load sent", T, move || {
                        let (h, q, msg) = (h.clone(), q2.clone(), m2.clone());
                        async move {
                            let _ = h.post_empty("/api/sources/sq/check-now").await?;
                            let loads = source_loads(&h, "sq").await?;
                            let settled = !q.remaining().contains(&msg)
                                && loads.iter().any(|l| l["sent"] == 3)
                                && loads.iter().all(|l| l["status"] != "processing");
                            Ok(settled.then_some(loads))
                        }
                    })
                    .await?;
                let real: Vec<&Value> = loads
                    .iter()
                    .filter(|l| l["status"] != "duplicate")
                    .collect();
                cx.check(
                    "ingest.ack_sqs.no_double_load",
                    real.len() == 1
                        && real[0]["records"] == 3
                        && real[0]["sent"] == 3
                        && loads
                            .iter()
                            .filter(|l| l["status"] == "duplicate")
                            .all(|l| l["duplicate_of"] == real[0]["id"] && l["records"] == 0),
                    format!("loads: {loads:?}"),
                )?;
                let ledger = hfs.ledger();
                let mut keys: Vec<String> = ledger
                    .values()
                    .filter_map(|s| {
                        s.resource["identifier"][0]["value"]
                            .as_str()
                            .map(str::to_string)
                    })
                    .collect();
                keys.sort();
                cx.check_eq(
                    "ingest.ack_sqs.rows_delivered_once",
                    keys,
                    ["s1", "s2", "s3"].map(String::from).to_vec(),
                )?;
                let receives = receives_of(&q, &msg);
                match at {
                    SqsCrash::BeforeDelete => cx.check(
                        "ingest.ack_sqs.redelivered_then_deleted",
                        receives_before == 1 && receives == 2 && q.deleted() == vec![msg.clone()],
                        format!(
                            "receives {receives_before} then {receives}; deleted {:?}",
                            q.deleted()
                        ),
                    )?,
                    SqsCrash::BeforeArchive => {
                        let keys = s3.keys();
                        cx.check(
                            "ingest.ack_sqs.archived_once_listed",
                            !keys.contains(&"in/a.csv".to_string())
                                && keys.iter().filter(|k| k.ends_with("-a.csv")).count() == 1
                                && q.deleted() == vec![msg.clone()],
                            format!("bucket {keys:?}; deleted {:?}", q.deleted()),
                        )?;
                    }
                    SqsCrash::AfterDelete => cx.check(
                        "ingest.ack_sqs.not_redelivered",
                        receives_before == 1 && receives == 1 && loads.len() == 1,
                        format!(
                            "receives {receives_before} then {receives}; loads {}",
                            loads.len()
                        ),
                    )?,
                }
                cx.note(format!(
                    "{at:?}: {} load(s) after the restart: {:?}",
                    loads.len(),
                    loads
                        .iter()
                        .map(|l| l["status"].clone())
                        .collect::<Vec<_>>()
                ));
                Ok(())
            }),
    );
}

fn sqs_acknowledgement(r: &mut Registry) {
    sqs_kill(
        r,
        "ingest.ack.sqs_kill_before_delete",
        SqsCrash::BeforeDelete,
        "SIGKILL while the queue holds the delete of a message whose object is stored and archived: the message comes back, its object is gone, and it is deleted without a second load",
    );
    sqs_kill(
        r,
        "ingest.ack.sqs_kill_before_archive",
        SqsCrash::BeforeArchive,
        "SIGKILL once an announced object is stored but before it is archived or its message deleted: the listing at start finds it again as a duplicate of the stored load, and the message is deleted",
    );
    sqs_kill(
        r,
        "ingest.ack.sqs_kill_after_delete",
        SqsCrash::AfterDelete,
        "SIGKILL right after the queue deleted the message of a stored object: nothing comes back and nothing is loaded twice",
    );
}

// ---- which store -----------------------------------------------------------

fn stores(r: &mut Registry) {
    r.add(
        scn!("ingest.store.database_url_wins")
            .caps(&["ingest.store_url"])
            .about("HIE_DATABASE_URL puts the store in PostgreSQL even when hie.yaml names a SQLite file")
            .profiles(&[Profile::Postgres])
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let url = cx.pg_url().context("the postgres profile gives a database")?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("database", "data/hie.db")
                    .source(rt_source("pgs", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[("s1", "ok", "")]);
                cx.drop_file(&hie, "pgs", "inbox/pgs/s.csv", &csv).await?;
                hie.check_now("pgs").await?;
                cx.wait_loads_settled(&hie, "pgs", 1, T).await?;
                cx.check(
                    "ingest.store.no_sqlite_file",
                    !hie.path("data/hie.db").exists(),
                    "data/hie.db was created although HIE_DATABASE_URL is set",
                )?;
                // The layout of the store is not a contract: the database
                // gained tables, and the API lists the load from it.
                let tables = pg_count(
                    &url,
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
                )
                .await?;
                let listed = hie.get_json("/api/sources/pgs/loads").await?;
                let loads = listed["loads"].as_array().map(Vec::len).unwrap_or(0);
                cx.check(
                    "ingest.store.rows_in_postgres",
                    tables > 0 && loads == 1,
                    format!("{tables} table(s) in the database, {loads} load(s) listed"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("ingest.store.postgres_from_yaml")
            .caps(&["ingest.store_postgres_yaml"])
            .about("a PostgreSQL URL in hie.yaml opens the configured database when the environment provides no override")
            .profiles(&[Profile::Postgres])
            .run(|cx| async move {
                let url = cx.pg_url().context("the postgres profile gives a database")?;
                let (_, address) = url.split_once("://").context("expected a PostgreSQL URL")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs)
                    .no_env("HIE_DATABASE_URL")
                    .set("database", format!("PostgreSQL://{address}"))
                    .prepare().await?;
                // The URL can contain the operator's PostgreSQL password.
                // Keep this config private and remove it before artifact collection.
                let config = hie.path("hie.yaml");
                tempfile::NamedTempFile::new_in(hie.dir())?.persist(&config)?;
                let _private_config = tempfile::TempPath::try_from_path(config)?;
                hie.start().await?;
                let tables = pg_count(&url, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')").await?;
                cx.check("ingest.store.yaml_opens_postgres", tables > 0, "no tables in the configured database")?;
                cx.check("ingest.store.yaml_no_url_directory",
                    !hie.path("PostgreSQL:").exists() && !hie.path("postgresql:").exists(),
                    "a local directory was created from the database URL")?;
                Ok(())
            }),
    );

    // The only scenario that sets HIE_TEST_DATABASE_URL, which a released
    // binary does not read (docs/development.md). It points at this run's own
    // throwaway database, dropped with it.
    r.add(
        scn!("ingest.store_selection.test_url_ignored")
            .caps(&["ingest.store_selection"])
            .about("a binary configured with a SQLite file keeps it when HIE_TEST_DATABASE_URL is set")
            .profiles(&[Profile::Postgres])
            .run(|cx| async move {
                let throwaway = cx.pg_url().context("the postgres profile gives a database")?;
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .no_env("HIE_DATABASE_URL")
                    .env("HIE_TEST_DATABASE_URL", &throwaway)
                    .set("database", "data/hie.db")
                    .source(rt_source("sel", "runtime_modes"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "sel", "inbox/sel/s.csv", &rows(&[("s1", "ok", "")]))
                    .await?;
                hie.check_now("sel").await?;
                cx.wait_loads_settled(&hie, "sel", 1, Duration::from_secs(20))
                    .await?;
                // Restarted without the variable, the configured SQLite store
                // must hold the load it took.
                hie.stop().await?;
                hie.update_launch(|l| {
                    l.env.remove("HIE_TEST_DATABASE_URL");
                });
                hie.start().await?;
                let listed = hie.get_json("/api/sources/sel/loads").await?;
                let n = listed["loads"]
                    .as_array()
                    .or_else(|| listed.as_array())
                    .map(Vec::len)
                    .unwrap_or(0);
                cx.check_eq("ingest.store_selection.sqlite_file_used", n, 1)?;
                // And the PostgreSQL database it was never configured with
                // gained no tables.
                let (client, conn) =
                    tokio_postgres::connect(&throwaway, tokio_postgres::NoTls).await?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                let schemas = client
                    .query(
                        "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
                        &[],
                    )
                    .await?;
                cx.check_eq("ingest.store_selection.no_test_schema", schemas.len(), 0)?;
                Ok(())
            }),
    );
}

// ---- stores written by older binaries ---------------------------------------

/// The older binary that writes the store first, from `cargo verify upgrade`.
fn upgrade_from() -> Option<(PathBuf, PathBuf, String)> {
    crate::runner::UPGRADE_FROM
        .get()
        .map(|u| (u.bin.clone(), u.bundle.clone(), u.label.clone()))
}

/// A transform both sides can run: it imports nothing an older runtime lacks.
const PORTABLE: &str = "# hie-verify: a transform every runtime since 0.2 can run\nfrom hie import DataError\n\n\ndef transform(record, context):\n    if record[\"mode\"] == \"data\":\n        raise DataError(\"rejected before the upgrade\")\n    return {\"resourceType\": \"Observation\", \"status\": \"final\", \"code\": {\"text\": record[\"mode\"]},\n            \"identifier\": [{\"system\": \"urn:hv:runtime\", \"value\": record[\"key\"]}]}\n";

fn upgrade(r: &mut Registry) {
    r.add(
        scn!("ingest.upgrade.store")
            .caps(&["ingest.reopen", "ingest.upgrade"])
            .about("a store written by an older binary (cargo verify upgrade --from <ref>: ingest.upgrade) or by the candidate itself (a tier run: ingest.reopen) is read by the candidate: loads, rows, dedupe, Retry")
            .budget(90)
            // Binaries before 0.3 kept no event log: their loads have no
            // load.received, so a later load.finished or load.retried has none.
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let from = upgrade_from();
                let (label, old) = match &from {
                    Some((bin, bundle, label)) => {
                        cx.note(format!("writing the store with {label} ({})", bin.display()));
                        (label.clone(), Some((bin.clone(), bundle.clone())))
                    }
                    None => {
                        cx.note("no older binary (cargo verify upgrade --from): the candidate writes the store, and the assertions are ingest.reopen.*");
                        ("candidate".to_string(), None)
                    }
                };
                // An older binary proves the upgrade; without one the same
                // steps prove only that a store is read again.
                let prefix = if old.is_some() { "ingest.upgrade" } else { "ingest.reopen" };
                let a = |n: &str| format!("{prefix}.{n}");
                let def = json!({
                    "id": "upg", "name": "Upgrade",
                    "source": {"type": "folder", "path": "inbox/upg", "pattern": "*.csv",
                               "poll_seconds": 1, "min_file_age_ms": 0},
                    "format": "csv",
                    "transform": "transforms/hv_portable.py",
                    "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "alert_after_attempts": 3}
                });
                // The older binary: its own runtime, and a configuration it knows.
                let mut b = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .file("transforms/hv_portable.py", PORTABLE)
                    .source(def);
                if let Some((bin, bundle)) = &old {
                    b = b.binary(bin.clone()).unset("destination");
                    if bundle.join("hie_runtime").is_dir() {
                        b = b.env("HIE_RUNTIME_DIR", &bundle.join("hie_runtime").display().to_string());
                    }
                }
                let hie = b.start().await?;
                let before = rows(&[("u1", "ok", ""), ("u2", "data", "")]);
                cx.drop_file(&hie, "upg", "inbox/upg/before.csv", &before).await?;
                hie.post_empty("/api/sources/upg/check-now").await?;
                let old_loads = cx.wait_loads_settled(&hie, "upg", 1, T).await?;
                let old_id = old_loads[0]["id"].as_i64().context("load id")?;
                let old_recs = hie
                    .get_json(&format!("/api/records?file_id={old_id}&limit=100"))
                    .await?;
                let stop = hie.stop().await?;
                if !stop.clean {
                    bail!("the {label} binary did not stop cleanly: {stop:?}");
                }
                // The candidate on the same directory and store.
                to_candidate(&cx, &hie);
                hie.start().await?;
                let kept = load_detail(&hie, old_id).await?;
                cx.check_subset(
                    &a("load_kept"),
                    &kept,
                    &json!({"id": old_id, "source_id": "upg", "name": "before.csv", "status": "done",
                            "records": 2, "sent": 1, "rejected": 1, "failed": true}),
                )?;
                let new_recs = hie
                    .get_json(&format!("/api/records?file_id={old_id}&limit=100"))
                    .await?;
                let pick = |v: &Value| -> Vec<(Value, Value, Value)> {
                    let mut out: Vec<(Value, Value, Value)> = v["records"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                        .iter()
                        .map(|r| (r["id"].clone(), r["status"].clone(), r["error"].clone()))
                        .collect();
                    out.sort_by_key(|x| x.0.as_i64());
                    out
                };
                cx.check_eq(&a("rows_kept"), pick(&new_recs), pick(&old_recs))?;
                // The same bytes again are a duplicate of the older load; new
                // bytes load; a Retry of the older load works.
                cx.drop_file(&hie, "upg", "inbox/upg/before-again.csv", &before).await?;
                let after = rows(&[("u3", "ok", "")]);
                cx.drop_file(&hie, "upg", "inbox/upg/after.csv", &after).await?;
                hie.check_now("upg").await?;
                let loads = cx.wait_loads_settled(&hie, "upg", 3, T).await?;
                let by = |n: &str| loads.iter().find(|l| l["name"] == n).cloned().unwrap_or(Value::Null);
                cx.check_subset(
                    &a("dedupe_across"),
                    &by("before-again.csv"),
                    &json!({"status": "duplicate", "duplicate_of": old_id}),
                )?;
                cx.check_subset(
                    &a("new_load"),
                    &by("after.csv"),
                    &json!({"status": "done", "sent": 1}),
                )?;
                let fixed = PORTABLE.replace("if record[\"mode\"] == \"data\":", "if False:");
                hie.put("/api/transforms/hv_portable", json!({"code": fixed}))
                    .await?
                    .ok_json(200)?;
                let r = hie
                    .post_empty(&format!("/api/loads/{old_id}/retry"))
                    .await?
                    .ok_json(202)?;
                cx.check_eq(&a("retry_answer"), r["retried"].as_i64(), Some(1))?;
                let l = wait_load(&cx, &hie, old_id, "the older load retried", |l| {
                    l["status"] == "done" && l["sent"] == 2
                })
                .await?;
                cx.check_eq(&a("retry_effect"), l["failed"].as_bool(), Some(false))?;
                cx.check_eq(&a("delivered"), hfs.ledger_len(), 3)?;
                Ok(())
            }),
    );
    r.add(
        scn!("ingest.upgrade.bulk_open")
            .caps(&["ingest.reopen", "ingest.upgrade"])
            .about("passthrough NDJSON on $bulk-submit across an upgrade (cargo verify upgrade --from <ref>: ingest.upgrade) or a restart (ingest.reopen): the submission the first binary left open settles, records it could not submit yet are submitted, and the API shows every record's resource, old or new")
            .budget(90)
            .allow(Allow::EventLifecycle)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let from = upgrade_from();
                let old = from.as_ref().map(|(bin, bundle, label)| {
                    cx.note(format!("writing the store with {label} ({})", bin.display()));
                    (bin.clone(), bundle.clone())
                });
                let prefix = if old.is_some() { "ingest.upgrade" } else { "ingest.reopen" };
                let a = |n: &str| format!("{prefix}.{n}");
                let src = |id: &str| {
                    json!({
                        "id": id, "name": format!("Bulk {id}"),
                        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": "*.ndjson",
                                   "poll_seconds": 1, "min_file_age_ms": 0},
                        "format": "ndjson",
                        "transform": "transforms/fhir_passthrough.py",
                        "delivery": {"method": "bulk_submit", "initial_backoff_ms": 100,
                                     "max_backoff_ms": 400, "alert_after_attempts": 3}
                    })
                };
                let mut b = cx.hie("hie").hfs(&hfs).source(src("op")).source(src("pe"));
                if let Some((bin, bundle)) = &old {
                    b = b.binary(bin.clone()).unset("destination");
                    if bundle.join("hie_runtime").is_dir() {
                        b = b.env("HIE_RUNTIME_DIR", &bundle.join("hie_runtime").display().to_string());
                    }
                }
                let hie = b.start().await?;
                let pat = |id: &str| json!({"resourceType": "Patient", "id": id});
                // One submission open (HFS holds it), then one file whose
                // kick-off HFS refuses: its records wait to be submitted.
                cx.drop_file(&hie, "op", "inbox/op/a.ndjson", &super::delivery::ndjson(&[pat("u1"), pat("u2")])).await?;
                let h = hfs.clone();
                wait_until_true(&cx, "a status poll", move || !h.status_polls().is_empty()).await?;
                hfs.faults.push(
                    |r| r.server == "hfs" && r.method == "POST" && r.path.ends_with("/$bulk-submit"),
                    None,
                    Fault::Status(503),
                );
                let kicked = hfs.kickoffs().len();
                cx.drop_file(&hie, "pe", "inbox/pe/b.ndjson", &super::delivery::ndjson(&[pat("u3")])).await?;
                let h = hfs.clone();
                wait_until_true(&cx, "a refused kick-off", move || h.kickoffs().len() > kicked).await?;
                let stop = hie.stop().await?;
                if !stop.clean {
                    bail!("the first binary did not stop cleanly: {stop:?}");
                }
                hfs.faults.clear();
                hfs.release();
                to_candidate(&cx, &hie);
                hie.start().await?;
                let la = wait_settled_load(&cx, &hie, "op", "a.ndjson", 2).await?;
                let lb = wait_settled_load(&cx, &hie, "pe", "b.ndjson", 1).await?;
                cx.check_eq(
                    &a("bulk_open_settled"),
                    (la["status"].clone(), la["sent"].as_i64()),
                    (json!("done"), Some(2)),
                )?;
                cx.check_eq(
                    &a("bulk_pending_submitted"),
                    (lb["status"].clone(), lb["sent"].as_i64()),
                    (json!("done"), Some(1)),
                )?;
                cx.drop_file(&hie, "op", "inbox/op/c.ndjson", &super::delivery::ndjson(&[pat("u4")])).await?;
                let lc = wait_settled_load(&cx, &hie, "op", "c.ndjson", 1).await?;
                cx.check_eq(&a("bulk_new_after"), lc["sent"].as_i64(), Some(1))?;
                let mut shown = Vec::new();
                for l in [&la, &lb, &lc] {
                    let id = l["id"].as_i64().unwrap_or_default();
                    let v = hie.get_json(&format!("/api/records?file_id={id}&limit=100")).await?;
                    for r in v["records"].as_array().cloned().unwrap_or_default() {
                        let rec = hie.get_json(&format!("/api/records/{}", r["id"])).await?;
                        let resources = match &rec["resources"] {
                            Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
                            v => v.clone(),
                        };
                        shown.push(resources[0]["id"].as_str().unwrap_or("-").to_string());
                    }
                }
                shown.sort();
                cx.check_eq(&a("bulk_resources_shown"), shown, ["u1", "u2", "u3", "u4"].map(String::from).to_vec())?;
                cx.check_eq(
                    &a("bulk_one_submission_each"),
                    hfs.submissions().values().filter(|s| s.completed).count(),
                    3,
                )?;
                Ok(())
            }),
    );
}

/// Points a stopped instance at the candidate binary and its runtime, with
/// the destination probe off.
fn to_candidate(cx: &Ctx, hie: &Hie) {
    let cand_rt = cx.env().target.bundle().map(|b| b.join("hie_runtime"));
    hie.update_launch(|l| {
        if let crate::instance::Mode::Local { bin } = &mut l.mode
            && let Some(c) = cx.env().target.bin()
        {
            *bin = c.to_path_buf();
        }
        if let Some(rt) = &cand_rt {
            l.env
                .insert("HIE_RUNTIME_DIR".into(), rt.display().to_string());
        }
        l.yaml.insert(
            "destination".into(),
            serde_yaml::from_str("probe_seconds: 0").unwrap(),
        );
    });
}

async fn wait_until_true(
    cx: &Ctx,
    what: &str,
    f: impl Fn() -> bool + Send + Sync + 'static,
) -> Result<()> {
    super::delivery::wait_for(cx, what, T, f).await
}

/// Waits until the load of `source` named `name` is done with `sent` records sent.
async fn wait_settled_load(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    name: &str,
    sent: i64,
) -> Result<Value> {
    let (h, s, n) = (hie.clone(), source.to_string(), name.to_string());
    cx.wait_until(
        &format!("load {name} of {source} delivered"),
        T,
        move || {
            let (h, s, n) = (h.clone(), s.clone(), n.clone());
            async move {
                let v = h
                    .get_json(&format!("/api/sources/{s}/loads?limit=100"))
                    .await?;
                Ok(v["loads"].as_array().and_then(|a| {
                    a.iter()
                        .find(|l| {
                            l["name"].as_str().is_some_and(|x| x.ends_with(&n))
                                && l["status"] == "done"
                                && l["sent"].as_i64() == Some(sent)
                        })
                        .cloned()
                }))
            }
        },
    )
    .await
}

// ---- shared helpers ---------------------------------------------------------

/// A folder source of CSV rows `key,mode,value` run by `transforms/<transform>.py`.
pub(crate) fn rt_source(id: &str, transform: &str) -> Value {
    json!({
        "id": id,
        "name": format!("Runtime {id}"),
        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": "*.csv",
                   "poll_seconds": 1, "min_file_age_ms": 0},
        "format": "csv",
        "transform": format!("transforms/{transform}.py"),
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}

/// A CSV of `key,mode,value` rows for `runtime_modes.py`.
pub(crate) fn rows(rows: &[(&str, &str, &str)]) -> Vec<u8> {
    let mut s = String::from("key,mode,value\n");
    for (k, m, v) in rows {
        s.push_str(&format!("{k},{m},{v}\n"));
    }
    s.into_bytes()
}

pub(crate) fn sha256_hex(b: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(b))
}

/// The SHA-256 of a fixture file, as the worker reports it.
pub(crate) fn fixture_sha(cx: &Ctx, rel: &str) -> Result<String> {
    Ok(sha256_hex(&cx.fixture(rel)?))
}

/// A stored JSON text read back as JSON (the API answers either).
pub(crate) fn json_of(v: &Value) -> Value {
    match v {
        Value::String(s) => serde_json::from_str(s).unwrap_or(Value::String(s.clone())),
        other => other.clone(),
    }
}

/// The HFS stand-in refuses (`422`) every entry whose identifier starts `refuse-`.
pub(crate) fn refuse_marked_entries(hfs: &crate::fakes::hfs::FakeHfs) {
    hfs.set_entry_rule(|e| {
        e["request"]["url"]
            .as_str()
            .is_some_and(|u| u.contains("refuse-"))
            .then(|| {
                (
                    422,
                    Some(json!({"resourceType": "OperationOutcome", "issue": [
                        {"severity": "error", "code": "business-rule", "diagnostics": "refused by the stand-in"}]})),
                )
            })
    });
}

/// `GET /api/loads/{id}`.
pub(crate) async fn load_detail(hie: &Hie, id: i64) -> Result<Value> {
    hie.get_json(&format!("/api/loads/{id}")).await
}

/// Every record of a load, in detail, ordered by line.
pub(crate) async fn records(hie: &Hie, file_id: i64) -> Result<Vec<Value>> {
    let list = hie
        .get_json(&format!("/api/records?file_id={file_id}&limit=10000"))
        .await?;
    let mut out = Vec::new();
    for r in list["records"].as_array().cloned().unwrap_or_default() {
        if let Some(id) = r["id"].as_i64() {
            out.push(hie.get_json(&format!("/api/records/{id}")).await?);
        }
    }
    out.sort_by_key(|r| {
        (
            r["line"].as_i64().unwrap_or(0),
            r["id"].as_i64().unwrap_or(0),
        )
    });
    Ok(out)
}

/// Every event matching `query`, following the cursor.
pub(crate) async fn events(hie: &Hie, query: &str) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..200 {
        let path = match &cursor {
            Some(c) => format!("/api/events?{query}&limit=1000&cursor={c}"),
            None => format!("/api/events?{query}&limit=1000"),
        };
        let v = hie.get_json(&path).await?;
        out.extend(v["events"].as_array().cloned().unwrap_or_default());
        cursor = v["next_cursor"].as_str().map(str::to_string);
        if v["has_more"] != Value::Bool(true) {
            break;
        }
    }
    Ok(out)
}

/// Waits until `GET /api/loads/{id}` satisfies `pred`.
pub(crate) async fn wait_load(
    cx: &Ctx,
    hie: &Hie,
    id: i64,
    what: &str,
    pred: impl Fn(&Value) -> bool + Send + Sync + 'static,
) -> Result<Value> {
    let h = hie.clone();
    let pred = std::sync::Arc::new(pred);
    cx.wait_until(what, T, move || {
        let h = h.clone();
        let pred = pred.clone();
        async move {
            let l = h.get_json(&format!("/api/loads/{id}")).await?;
            Ok(pred(&l).then_some(l))
        }
    })
    .await
}

/// Waits until `GET /api/records/{id}` satisfies `pred`.
pub(crate) async fn wait_record(
    cx: &Ctx,
    hie: &Hie,
    id: i64,
    pred: impl Fn(&Value) -> bool + Send + Sync + 'static,
) -> Result<Value> {
    let h = hie.clone();
    let pred = std::sync::Arc::new(pred);
    let what = format!("record {id} to settle as expected");
    cx.wait_until(&what, T, move || {
        let h = h.clone();
        let pred = pred.clone();
        async move {
            let r = h.get_json(&format!("/api/records/{id}")).await?;
            Ok(pred(&r).then_some(r))
        }
    })
    .await
}

/// Waits until `path` exists.
pub(crate) async fn wait_path(cx: &Ctx, path: &Path, limit: Duration) -> Result<()> {
    let p = path.to_path_buf();
    let what = format!("{} to exist", path.display());
    cx.wait_until(&what, limit, move || {
        let p = p.clone();
        async move { Ok(p.exists().then_some(())) }
    })
    .await
}

/// Waits until no process runs under the instance's directory (a worker
/// orphaned by a SIGKILL ends once its stdin closes).
pub(crate) async fn wait_no_processes(cx: &Ctx, hie: &Hie) -> Result<()> {
    let dir = hie.dir().to_path_buf();
    cx.wait_until("no process left under the instance", T, move || {
        let dir = dir.clone();
        async move {
            Ok(crate::oracles::processes_under(&dir)
                .is_empty()
                .then_some(()))
        }
    })
    .await
}

/// Waits until something accepts connections on `port`.
pub(crate) async fn wait_listening(cx: &Ctx, port: u16) -> Result<()> {
    let what = format!("a listener on port {port}");
    cx.wait_until(&what, T, move || async move {
        Ok(tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()
            .map(|_| ()))
    })
    .await
}

/// Sends one MLLP-framed message and returns the ACK's text.
pub(crate) async fn mllp_send(port: u16, msg: &[u8]) -> Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
    let mut framed = vec![0x0b];
    framed.extend_from_slice(msg);
    framed.extend_from_slice(&[0x1c, 0x0d]);
    s.write_all(&framed).await?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let read = async {
        loop {
            let n = s.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.ends_with(&[0x1c, 0x0d]) {
                break;
            }
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .context("no MLLP acknowledgement within 10 s")??;
    let text = String::from_utf8_lossy(&buf).replace(['\u{b}', '\u{1c}'], "");
    Ok(text.replace('\r', "\n"))
}

/// One `COUNT(*)` on a PostgreSQL database.
pub(crate) async fn pg_count(url: &str, sql: &str) -> Result<i64> {
    let (client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let row = client.query_one(sql, &[]).await?;
    Ok(row.get::<_, i64>(0))
}
