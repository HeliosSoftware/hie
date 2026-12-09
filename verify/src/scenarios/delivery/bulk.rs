//! Outbound `$bulk-submit`: source objects and transformed NDJSON, `auto`,
//! the kick-off and its replay, status paging, settlement from the receipts,
//! refusals, backoff, token refresh, and what the engine serves under
//! `/bulk/{token}/...` while a submission is open and after.

use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::fakes::Fault;
use crate::fakes::hfs::FakeHfs;
use crate::fakes::hfs_bulk::Origin;

const SETTLE: Duration = Duration::from_secs(25);

fn bulk_delivery(from: Option<&str>) -> Value {
    match from {
        Some(f) => json!({"method": "bulk_submit", "bulk_from": f}),
        None => json!({"method": "bulk_submit"}),
    }
}

fn patient(id: &str) -> Value {
    json!({"resourceType": "Patient", "id": id})
}

/// Waits until HFS has polled the status at least once (the kick-off and
/// ingest are over).
async fn wait_polled(cx: &Ctx, hfs: &FakeHfs) -> Result<()> {
    let h = hfs.clone();
    wait_for(cx, "a status poll", SETTLE, move || {
        !h.status_polls().is_empty()
    })
    .await
}

/// Ids of the records of a load whose raw resource has `id`, by id.
async fn records_by_id(
    hie: &Hie,
    load: &Value,
) -> Result<std::collections::BTreeMap<String, Value>> {
    let mut out = std::collections::BTreeMap::new();
    for r in load_records(hie, load["id"].as_i64().unwrap_or_default()).await? {
        let raw = parsed(&r["raw"]);
        let key = raw["id"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| format!("line{}", r["line"]));
        out.insert(key, r);
    }
    Ok(out)
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.bulk.source_objects")
            .caps(&["delivery.bulk.source_objects", "delivery.bulk.serving"])
            .about("an NDJSON file is handed to HFS through a manifest the engine serves; records settle from the receipts and the file is archived after them")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("obj", bulk_delivery(Some("source_objects"))))
                    .start()
                    .await?;
                let mut body = ndjson(&[patient("a1"), patient("a2")]);
                body.extend_from_slice(br#"{"resourceType":"Patient","identifier":[{"system":"urn:x","value":"n"}]}"#);
                body.extend_from_slice(b"\nnot json\n");
                cx.drop_file(&hie, "obj", "inbox/obj/drop.ndjson", &body).await?;
                wait_polled(&cx, &hfs).await?;

                // The kick-off.
                let kick = hfs.manifest_kickoffs().first().and_then(|r| r.json()).unwrap_or(Value::Null);
                let murl = param_str(&kick, "manifestUrl").unwrap_or_default();
                let token = bulk_token(&murl).unwrap_or_default();
                let sub_id = param(&kick, "submissionId").and_then(|p| p["valueString"].as_str()).unwrap_or_default().to_string();
                cx.alias(&token, "<token>");
                cx.alias(&sub_id, "<submission>");
                let public = hie.url();
                cx.check(
                    "delivery.bulk.kickoff.parameters",
                    param(&kick, "submitter").is_some_and(|p| {
                        p["valueIdentifier"] == json!({"system": "urn:helios:hie:source", "value": "obj"})
                    }) && sub_id.len() == 20
                        && sub_id.starts_with("hie-")
                        && token.len() == 32
                        && token.bytes().all(|b| b.is_ascii_hexdigit())
                        && murl == format!("{public}/bulk/{token}/manifest.json")
                        && param_str(&kick, "fhirBaseUrl").as_deref() == Some(public.as_str())
                        && param(&kick, "submissionStatus").is_some_and(|p| p["valueCoding"]["code"] == "completed"),
                    format!("kick-off: {kick}"),
                )?;
                cx.golden("kickoff", kick.clone());

                // What HFS fetched: the manifest, then the file as dropped.
                let sub = hfs.submission(&sub_id).unwrap_or_default();
                let manifest = sub.manifest.clone().unwrap_or(Value::Null);
                let output = manifest["output"].as_array().cloned().unwrap_or_default();
                cx.check(
                    "delivery.bulk.manifest.shape",
                    output.len() == 1
                        && output[0]["type"] == "Patient"
                        && output[0]["count"] == 2
                        && output[0]["url"].as_str().is_some_and(|u| u.starts_with(&format!("{public}/bulk/{token}/files/")))
                        && manifest["requiresAccessToken"] == false,
                    format!("manifest: {manifest}"),
                )?;
                cx.check(
                    "delivery.bulk.manifest.file_bytes",
                    sub.fetches.get(1).is_some_and(|f| f.status == 200 && f.body.as_ref() == body.as_slice()),
                    format!("fetches: {:?}", sub.fetches.iter().map(|f| (&f.url, f.status)).collect::<Vec<_>>()),
                )?;

                // Served while the submission is open.
                let file_url = output.first().and_then(|o| o["url"].as_str()).unwrap_or_default().to_string();
                let open_file = hie.get(&path_of(&file_url)).await?;
                let open_manifest = hie.get(&path_of(&murl)).await?;
                cx.check(
                    "delivery.bulk.serving.open",
                    open_file.status == 200
                        && open_file.body.as_ref() == body.as_slice()
                        && open_file.header("content-type") == Some("application/fhir+ndjson")
                        && open_manifest.status == 200
                        && open_manifest.json().ok() == Some(manifest.clone()),
                    format!("file {} manifest {}", open_file.status, open_manifest.status),
                )?;
                cx.check(
                    "delivery.bulk.file_kept_until_receipts",
                    hie.exists("inbox/obj/drop.ndjson").await,
                    "the dropped file left the inbox before the receipts",
                )?;

                // Preflight: the lines HFS cannot store by id are rejected now.
                let loads = hie.get_json("/api/sources/obj/loads?limit=10").await?;
                let load = loads["loads"][0].clone();
                let recs = records_by_id(&hie, &load).await?;
                let pre: Vec<(String, String)> = recs
                    .iter()
                    .filter(|(_, r)| r["status"] == "rejected")
                    .map(|(_, r)| (r["error_kind"].as_str().unwrap_or_default().to_string(), r["error"].as_str().unwrap_or_default().to_string()))
                    .collect();
                cx.check(
                    "delivery.bulk.preflight",
                    pre.len() == 2
                        && pre.iter().any(|(k, e)| k == "validation" && e == "Patient has no id; $bulk-submit stores resources by id")
                        && pre.iter().any(|(k, _)| k == "parse"),
                    format!("rejected before submission: {pre:?}"),
                )?;

                hfs.release();
                let load = wait_load(&cx, &hie, "obj", "drop.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.settled_counts",
                    (load["status"].as_str(), load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some("done"), Some(2), Some(2)),
                )?;
                let recs = records_by_id(&hie, &load).await?;
                cx.check_eq(
                    "delivery.bulk.receipt_response",
                    recs.get("a1").map(|r| parsed(&r["response"])),
                    Some(json!([{"reference": "Patient/a1", "via": "$bulk-submit"}])),
                )?;
                let id = load["id"].as_i64().unwrap_or_default();
                let archived = format!("inbox/obj/processed/{id}-drop.ndjson");
                {
                    let h = hie.clone();
                    let a = archived.clone();
                    cx.wait_until("the file archived", SETTLE, move || {
                        let (h, a) = (h.clone(), a.clone());
                        async move { Ok(h.exists(&a).await.then_some(())) }
                    })
                    .await?;
                }
                cx.passed("delivery.bulk.archived_after_receipts");

                // After settlement: the manifest of an outbound submission is
                // still served; an unknown token, or a file of another
                // submission, is not. (Whether the archived file itself is
                // still served is not asserted: see the group's report.)
                let after_file = hie.get(&path_of(&file_url)).await?;
                let after_manifest = hie.get(&path_of(&murl)).await?;
                let unknown = hie.get("/bulk/0123456789abcdef0123456789abcdef/manifest.json").await?;
                let unknown_file = hie.get(&format!("/bulk/0123456789abcdef0123456789abcdef/files/{id}")).await?;
                let other_file = hie.get(&format!("/bulk/{token}/files/{}", id + 1000)).await?;
                cx.check(
                    "delivery.bulk.serving.after",
                    after_manifest.status == 200
                        && after_manifest.json().ok() == Some(manifest.clone())
                        && unknown.status == 404
                        && unknown.json().is_ok_and(|v| v["error"].is_string())
                        && unknown_file.status == 404
                        && other_file.status == 404,
                    format!(
                        "manifest {} unknown token {} / {} other file {}",
                        after_manifest.status, unknown.status, unknown_file.status, other_file.status
                    ),
                )?;
                if after_file.status == 200 {
                    cx.note("the settled, archived folder file is still served under its submission token (src/db.rs, src/api.rs)");
                }

                let events = source_events(&hie, "obj").await?;
                let opened = of_kind(&events, "submission.opened");
                let settled = of_kind(&events, "submission.settled");
                cx.check(
                    "delivery.bulk.events",
                    opened.len() == 1
                        && opened[0]["detail"]["submission"] == sub_id.as_str()
                        && opened[0]["detail"]["records"] == 2
                        && opened[0]["detail"]["files"] == 1
                        && settled.len() == 1
                        && settled[0]["detail"]["sent"] == 2
                        && settled[0]["detail"]["rejected"] == 0
                        && of_kind(&events, "record.delivered").len() == 2,
                    format!("events: {:?}", kinds(&events)),
                )?;
                cx.check(
                    "delivery.bulk.events_hide_token",
                    !serde_json::to_string(&events)?.contains(&token),
                    "an event carries the token",
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.kickoff_lost")
            .caps(&["delivery.bulk.replay"])
            .about("a kick-off HFS took but whose answer was lost is sent again under the same submissionId; HFS answers 409 and the data is ingested once")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(
                    |r| r.server == "hfs" && r.method == "POST" && r.path.ends_with("/$bulk-submit"),
                    Some(1),
                    Fault::CommitThenClose,
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("lk", bulk_delivery(None)))
                    .start()
                    .await?;
                cx.drop_file(&hie, "lk", "inbox/lk/d.ndjson", &ndjson(&[patient("k1"), patient("k2")])).await?;
                let load = wait_load(&cx, &hie, "lk", "d.ndjson", SETTLE).await?;
                cx.check_eq("delivery.bulk.replay.sent", load["sent"].as_i64(), Some(2))?;
                let ids: Vec<Option<String>> = hfs
                    .manifest_kickoffs()
                    .iter()
                    .map(|r| r.json().and_then(|b| param(&b, "submissionId").and_then(|p| p["valueString"].as_str().map(str::to_string))))
                    .collect();
                cx.check(
                    "delivery.bulk.replay.same_submission",
                    ids.len() == 2 && ids[0].is_some() && ids[0] == ids[1],
                    format!("kick-off submissionIds: {ids:?}"),
                )?;
                let subs = hfs.submissions();
                let sub = subs.values().next().cloned().unwrap_or_default();
                cx.check(
                    "delivery.bulk.replay.ingested_once",
                    subs.len() == 1
                        && sub.kickoffs == 2
                        && sub.fetches.iter().filter(|f| f.url.ends_with("/manifest.json")).count() == 1
                        && hfs.ledger().values().all(|s| s.writes.len() == 1),
                    format!("{} submission(s); kick-offs {}; fetches {}", subs.len(), sub.kickoffs, sub.fetches.len()),
                )?;
                let events = source_events(&hie, "lk").await?;
                cx.check(
                    "delivery.bulk.replay.events",
                    of_kind(&events, "submission.attempt_failed").len() == 1
                        && of_kind(&events, "submission.settled").len() == 1
                        && of_kind(&events, "record.recovered").len() == 2,
                    format!("events: {:?}", kinds(&events)),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.objects_max")
            .caps(&["delivery.bulk.limits"])
            .about("manifest_objects_max bounds the files of one submission; a larger drop opens several")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                // The three files are there before the first pass sees the folder.
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("om", json!({"method": "bulk_submit", "manifest_objects_max": 2})))
                    .file("inbox/om/f1.ndjson", ndjson(&[patient("m1")]))
                    .file("inbox/om/f2.ndjson", ndjson(&[patient("m2")]))
                    .file("inbox/om/f3.ndjson", ndjson(&[patient("m3")]))
                    .start()
                    .await?;
                let loads = cx.wait_loads_settled(&hie, "om", 3, SETTLE).await?;
                cx.check(
                    "delivery.bulk.objects_max.all_sent",
                    loads.iter().all(|l| l["sent"] == 1),
                    format!("loads: {loads:?}"),
                )?;
                let mut sizes: Vec<usize> = hfs
                    .submissions()
                    .values()
                    .map(|s| s.manifest.as_ref().and_then(|m| m["output"].as_array().map(Vec::len)).unwrap_or(0))
                    .collect();
                sizes.sort();
                cx.check_eq("delivery.bulk.objects_max.split", sizes, vec![1, 2])?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.transformed")
            .caps(&["delivery.bulk.transformed"])
            .about("a CSV source on bulk_submit hands HFS the engine's own NDJSON per resource type, with ids derived from identifiers; the CSV is archived once read and the engine's files go after the receipts")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let mut src = lab_folder_source("tx");
                src["delivery"] = merge(src["delivery"].clone(), bulk_delivery(None));
                let hie = cx.hie("hie").hfs(&hfs).source(src).start().await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "tx", "inbox/tx/labs.csv", &csv).await?;
                wait_polled(&cx, &hfs).await?;
                let loads = hie.get_json("/api/sources/tx/loads?limit=10").await?;
                let id = loads["loads"][0]["id"].as_i64().unwrap_or_default();
                cx.check(
                    "delivery.bulk.transformed.archived_when_read",
                    hie.exists(&format!("inbox/tx/processed/{id}-labs.csv")).await && !hie.exists("inbox/tx/labs.csv").await,
                    format!("inbox: {:?}", hie.list("inbox/tx").await),
                )?;
                let sub = hfs.submissions().into_values().next().unwrap_or_default();
                let manifest = sub.manifest.clone().unwrap_or(Value::Null);
                let output = manifest["output"].as_array().cloned().unwrap_or_default();
                let file = sub.fetches.get(1).cloned();
                let lines: Vec<Value> = file
                    .as_ref()
                    .map(|f| String::from_utf8_lossy(&f.body).lines().filter_map(|l| serde_json::from_str(l).ok()).collect())
                    .unwrap_or_default();
                cx.check(
                    "delivery.bulk.transformed.ndjson",
                    output.len() == 1
                        && output[0]["type"] == "Observation"
                        && output[0]["count"] == 3
                        && output[0]["url"].as_str().is_some_and(|u| u.ends_with("/files/1"))
                        && lines.len() == 3
                        && lines.iter().all(|l| l["resourceType"] == "Observation"),
                    format!("manifest: {manifest}"),
                )?;
                let derived_ok = lines.iter().all(|l| {
                    let ident = &l["identifier"][0];
                    l["id"].as_str() == Some(derived_id(ident["system"].as_str().unwrap_or_default(), ident["value"].as_str().unwrap_or_default()).as_str())
                });
                cx.check(
                    "delivery.bulk.transformed.derived_ids",
                    derived_ok,
                    format!("lines: {lines:?}"),
                )?;
                let file_url = output.first().and_then(|o| o["url"].as_str()).unwrap_or_default().to_string();
                let held = hie.get(&path_of(&file_url)).await?;
                cx.check_eq("delivery.bulk.transformed.served_while_open", held.status, 200)?;
                hfs.release();
                let load = wait_load(&cx, &hie, "tx", "labs.csv", SETTLE).await?;
                cx.check_eq("delivery.bulk.transformed.sent", load["sent"].as_i64(), Some(3))?;
                let gone = {
                    let h = hie.clone();
                    let p = path_of(&file_url);
                    cx.wait_until("the engine's NDJSON removed", SETTLE, move || {
                        let (h, p) = (h.clone(), p.clone());
                        async move {
                            let r = h.get(&p).await?;
                            Ok((r.status == 404).then_some(r.status))
                        }
                    })
                    .await?
                };
                cx.check_eq("delivery.bulk.transformed.removed_after", gone, 404)?;
                let bulk_dirs = files_under(&hie, "data/bulk");
                cx.check(
                    "delivery.bulk.transformed.bulk_dir_empty",
                    bulk_dirs.is_empty(),
                    format!("data/bulk holds {bulk_dirs:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.records_max")
            .caps(&["delivery.bulk.limits"])
            .about("bulk_records_max bounds the records of one transformed submission")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder_source(
                        "rm",
                        "*.ndjson",
                        "ndjson",
                        "fhir_passthrough.py",
                        json!({"method": "bulk_submit", "bulk_from": "transformed", "bulk_records_max": 2}),
                    ))
                    .start()
                    .await?;
                let ids: Vec<Value> = (1..=5).map(|i| patient(&format!("r{i}"))).collect();
                cx.drop_file(&hie, "rm", "inbox/rm/five.ndjson", &ndjson(&ids)).await?;
                let load = wait_load(&cx, &hie, "rm", "five.ndjson", SETTLE).await?;
                cx.check_eq("delivery.bulk.records_max.sent", load["sent"].as_i64(), Some(5))?;
                let mut counts: Vec<i64> = hfs
                    .submissions()
                    .values()
                    .map(|s| s.references.len() as i64)
                    .collect();
                counts.sort();
                cx.check_eq("delivery.bulk.records_max.split", counts, vec![1, 2, 2])?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.auto")
            .caps(&["delivery.bulk.auto"])
            .about("bulk_from auto hands over the source objects for NDJSON with the passthrough, the engine's NDJSON with any other transform; fhir refuses source_objects")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("pass", bulk_delivery(Some("auto"))))
                    .source(folder_source("own", "*.ndjson", "ndjson", "delivery_slow.py", bulk_delivery(Some("auto"))))
                    .start()
                    .await?;
                let pass = ndjson(&[patient("u1")]);
                cx.drop_file(&hie, "pass", "inbox/pass/p.ndjson", &pass).await?;
                cx.drop_file(&hie, "own", "inbox/own/o.ndjson", &ndjson(&[patient("u2")])).await?;
                let lp = wait_load(&cx, &hie, "pass", "p.ndjson", SETTLE).await?;
                let lo = wait_load(&cx, &hie, "own", "o.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.auto.sent",
                    (lp["sent"].as_i64(), lo["sent"].as_i64()),
                    (Some(1), Some(1)),
                )?;
                let by_submitter = |s: &str| hfs.submissions().into_values().find(|x| x.submitter == s);
                let p = by_submitter("pass").unwrap_or_default();
                let o = by_submitter("own").unwrap_or_default();
                let p_url = p.fetches.get(1).map(|f| f.url.clone()).unwrap_or_default();
                cx.check(
                    "delivery.bulk.auto.source_objects",
                    p.fetches.get(1).is_some_and(|f| f.body.as_ref() == pass.as_slice())
                        && p_url.ends_with(&format!("/files/{}", lp["id"])),
                    format!("passthrough fetched {p_url}"),
                )?;
                let o_line: Value = o
                    .fetches
                    .get(1)
                    .and_then(|f| serde_json::from_slice(f.body.trim_ascii()).ok())
                    .unwrap_or(Value::Null);
                cx.check(
                    "delivery.bulk.auto.transformed",
                    o_line["meta"]["source"].as_str().is_some_and(|s| s.starts_with("urn:transformed-at:")),
                    format!("other transform handed over {o_line}"),
                )?;
                let refused = hie
                    .post(
                        "/api/sources",
                        json!({"id": "fh", "name": "F", "source": {"type": "folder", "path": "inbox/fh", "pattern": "*.json"},
                               "format": "fhir", "transform": "transforms/fhir_passthrough.py",
                               "delivery": {"method": "bulk_submit", "bulk_from": "source_objects"}}),
                    )
                    .await?;
                cx.check(
                    "delivery.bulk.auto.fhir_refuses_source_objects",
                    refused.status == 400
                        && refused.json().is_ok_and(|v| v["error"].as_str().is_some_and(|e| e.contains("bulk_from source_objects"))),
                    format!("{}: {}", refused.status, refused.text()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.settlement")
            .caps(&["delivery.bulk.settlement"])
            .about("the status manifest is read page by page; a busy page restarts the poll; a resource without a receipt is rejected with HFS's first error")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| {
                    c.entries_per_page = 1;
                    c.rule = Some(std::sync::Arc::new(|v: &Value| {
                        (v["id"] == "s2").then(|| ("error".to_string(), "invalid".to_string(), "s2 cannot be stored".to_string()))
                    }));
                });
                hfs.faults.push(
                    |r| r.method == "GET" && r.path.starts_with("/status/") && r.query_param("page").as_deref() == Some("2"),
                    Some(1),
                    Fault::Status(429),
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("st", bulk_delivery(None)))
                    .start()
                    .await?;
                let obs = json!({"resourceType": "Observation", "id": "s3", "status": "final", "code": {"text": "x"}});
                cx.drop_file(&hie, "st", "inbox/st/p.ndjson", &ndjson(&[patient("s1"), patient("s2")])).await?;
                cx.drop_file(&hie, "st", "inbox/st/o.ndjson", &ndjson(&[obs])).await?;
                let lp = wait_load(&cx, &hie, "st", "p.ndjson", SETTLE).await?;
                let lo = wait_load(&cx, &hie, "st", "o.ndjson", SETTLE).await?;
                let recs = records_by_id(&hie, &lp).await?;
                let s2 = recs.get("s2").cloned().unwrap_or(Value::Null);
                cx.check(
                    "delivery.bulk.settlement.no_receipt",
                    s2["status"] == "rejected"
                        && s2["error_kind"] == "server"
                        && s2["error"]
                            .as_str()
                            .is_some_and(|e| e.starts_with("no receipt from HFS for this resource. HFS reported 1 error(s); the first: s2 cannot be stored")),
                    format!("s2: {s2}"),
                )?;
                cx.check_eq(
                    "delivery.bulk.settlement.others_sent",
                    (recs.get("s1").map(|r| r["status"].clone()), lo["sent"].as_i64()),
                    (Some(json!("sent")), Some(1)),
                )?;
                let pages: Vec<String> = hfs
                    .status_polls()
                    .iter()
                    .map(|r| r.query_param("page").unwrap_or_else(|| "1".into()))
                    .collect();
                // 1, 2 (busy), then again from 1 through the last page.
                cx.check(
                    "delivery.bulk.settlement.paged",
                    pages.len() >= 5 && pages[..3] == ["1", "2", "1"] && pages.iter().filter(|p| *p == "2").count() == 2,
                    format!("pages read: {pages:?}"),
                )?;
                let events = source_events(&hie, "st").await?;
                let settled = of_kind(&events, "submission.settled");
                cx.check(
                    "delivery.bulk.settlement.tallies",
                    settled.len() == 1 && settled[0]["detail"]["sent"] == 2 && settled[0]["detail"]["rejected"] == 1,
                    format!("settled: {settled:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.receipts_streamed")
            .caps(&["delivery.bulk.settlement"])
            .about("receipt files are read as they arrive, in fragments: a byte-order mark, CRLF, blank and unreadable lines, a key repeated in a line (the last counts) and no final newline; a resource whose only receipt lines are unreadable has no receipt")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| {
                    c.receipts_fragmented = true;
                    c.receipts_unreadable = vec!["Patient/r3".to_string()];
                });
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("rf", bulk_delivery(None)))
                    .start()
                    .await?;
                let ids = ["r1", "r2", "r3", "r4"];
                cx.drop_file(&hie, "rf", "inbox/rf/d.ndjson", &ndjson(&ids.map(patient))).await?;
                let load = wait_load(&cx, &hie, "rf", "d.ndjson", SETTLE).await?;
                let recs = records_by_id(&hie, &load).await?;
                let status = |id: &str| recs.get(id).map(|r| r["status"].clone()).unwrap_or(Value::Null);
                cx.check_eq(
                    "delivery.bulk.receipts_streamed.read",
                    (status("r1"), status("r2"), status("r4")),
                    (json!("sent"), json!("sent"), json!("sent")),
                )?;
                let r3 = recs.get("r3").cloned().unwrap_or(Value::Null);
                cx.check(
                    "delivery.bulk.receipts_streamed.unreadable_is_missing",
                    r3["status"] == "rejected"
                        && r3["error"].as_str().is_some_and(|e| e.starts_with("no receipt from HFS for this resource.")),
                    format!("r3: {r3}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.refused")
            .caps(&["delivery.bulk.refusal"])
            .about("a kick-off refused with a 4xx other than 409 rejects every record of the submission, with submission.refused")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(
                    |r| r.server == "hfs" && r.method == "POST" && r.path.ends_with("/$bulk-submit"),
                    Some(1),
                    Fault::StatusBody {
                        status: 422,
                        content_type: "application/fhir+json".into(),
                        body: json!({"resourceType": "OperationOutcome",
                            "issue": [{"severity": "error", "code": "processing", "diagnostics": "submitter unknown"}]})
                        .to_string(),
                        headers: vec![],
                    },
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("rf", bulk_delivery(None)))
                    .start()
                    .await?;
                cx.drop_file(&hie, "rf", "inbox/rf/d.ndjson", &ndjson(&[patient("f1"), patient("f2")])).await?;
                let load = wait_load(&cx, &hie, "rf", "d.ndjson", SETTLE).await?;
                let recs = records_by_id(&hie, &load).await?;
                cx.check(
                    "delivery.bulk.refused.records",
                    load["rejected"] == 2
                        && recs.values().all(|r| r["error_kind"] == "server" && r["error"] == "HTTP 422: submitter unknown"),
                    format!("records: {:?}", recs.values().map(|r| &r["error"]).collect::<Vec<_>>()),
                )?;
                let events = source_events(&hie, "rf").await?;
                let refused = of_kind(&events, "submission.refused");
                cx.check(
                    "delivery.bulk.refused.event",
                    refused.len() == 1
                        && refused[0]["detail"]["records"] == 2
                        && of_kind(&events, "submission.settled").is_empty()
                        && hfs.status_requests().is_empty(),
                    format!("events: {:?}", kinds(&events)),
                )?;
                let id = load["id"].as_i64().unwrap_or_default();
                let h = hie.clone();
                let rel = format!("inbox/rf/processed/{id}-d.ndjson");
                cx.wait_until("the refused file archived", SETTLE, move || {
                    let (h, rel) = (h.clone(), rel.clone());
                    async move { Ok(h.exists(&rel).await.then_some(())) }
                })
                .await?;
                cx.passed("delivery.bulk.refused.archived");
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.kickoff_backoff")
            .caps(&["delivery.bulk.backoff_alert"])
            .about("a kick-off answered 503 is retried with backoff; the delivery alert rises at alert_after_attempts and clears when the submission settles")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(
                    |r| r.server == "hfs" && r.method == "POST" && r.path.ends_with("/$bulk-submit"),
                    Some(2),
                    Fault::Status(503),
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("kb", json!({"method": "bulk_submit", "alert_after_attempts": 2})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "kb", "inbox/kb/d.ndjson", &ndjson(&[patient("b1")])).await?;
                let load = wait_load(&cx, &hie, "kb", "d.ndjson", SETTLE).await?;
                cx.check_eq("delivery.bulk.backoff.sent", load["sent"].as_i64(), Some(1))?;
                let events = source_events(&hie, "kb").await?;
                let failed = of_kind(&events, "submission.attempt_failed");
                let mut gaps = Vec::new();
                for e in &failed {
                    gaps.push(ms(&e["detail"]["next_attempt_at"])? - ms(&e["at"])?);
                }
                cx.check(
                    "delivery.bulk.backoff.attempts",
                    failed.len() == 2
                        && failed[0]["attempt"] == 1
                        && failed[1]["attempt"] == 2
                        && failed.iter().all(|e| e["reason"] == "HTTP 503")
                        && gaps.len() == 2
                        && gaps[0] <= 120
                        && gaps[1] <= 220
                        && gaps[1] >= 50,
                    format!("attempt_failed: {failed:?}; gaps {gaps:?}"),
                )?;
                // The alert is cleared right after the submission settles, in
                // a step of its own.
                let h = hie.clone();
                let alerts = cx
                    .wait_until("the delivery alert cleared", SETTLE, move || {
                        let h = h.clone();
                        async move {
                            let alerts = source_alerts(&h, "kb").await?;
                            let cleared = alerts
                                .iter()
                                .any(|a| a["kind"] == "delivery" && !a["cleared_at"].is_null());
                            Ok(cleared.then_some(alerts))
                        }
                    })
                    .await?;
                let delivery: Vec<&Value> = alerts.iter().filter(|a| a["kind"] == "delivery").collect();
                cx.check(
                    "delivery.bulk.backoff.alert_cleared",
                    delivery.len() == 1
                        && delivery[0]["message"].as_str().is_some_and(|m| m.contains("after 2 attempts (HTTP 503)"))
                        && !delivery[0]["cleared_at"].is_null(),
                    format!("alerts: {alerts:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.token_refresh")
            .caps(&["delivery.bulk.token_refresh"])
            .about("a status poll answered 401 drops the engine's token; the next poll carries a fresh one")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let idp = cx.fake_idp().await?;
                // The receipts are served from the status origin, where the
                // engine's token may go.
                hfs.bulk(|c| c.receipts_at = Origin::Status);
                hfs.faults.push(|r| r.method == "GET" && r.path.starts_with("/status/"), Some(1), Fault::Status(401));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HIE_FHIR_TOKEN_URL", &idp.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &idp.client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret)
                    .source(ndjson_source("bt", bulk_delivery(None)))
                    .start()
                    .await?;
                cx.drop_file(&hie, "bt", "inbox/bt/d.ndjson", &ndjson(&[patient("t1")])).await?;
                let load = wait_load(&cx, &hie, "bt", "d.ndjson", SETTLE).await?;
                cx.check_eq("delivery.bulk.token.sent", load["sent"].as_i64(), Some(1))?;
                let issued = idp.issued();
                let polls = hfs.status_polls();
                cx.check(
                    "delivery.bulk.token.fresh_token",
                    issued.len() >= 2
                        && polls.len() >= 2
                        && polls[0].bearer() == Some(issued[0].as_str())
                        && polls.last().and_then(|p| p.bearer()) == Some(issued[issued.len() - 1].as_str())
                        && issued[0] != issued[issued.len() - 1],
                    format!("{} token(s), {} poll(s)", issued.len(), polls.len()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.receipt_faults")
            .caps(&["delivery.bulk.settlement"])
            .about("a receipt file cut mid-body or reset is read again at the next poll; the records settle once")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(|r| r.path.starts_with("/receipts/"), Some(1), Fault::TruncateAfter(10));
                hfs.faults.push(|r| r.path.starts_with("/receipts/"), Some(1), Fault::Rst);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("rx", bulk_delivery(None)))
                    .start()
                    .await?;
                cx.drop_file(&hie, "rx", "inbox/rx/d.ndjson", &ndjson(&[patient("x1"), patient("x2")])).await?;
                let load = wait_load(&cx, &hie, "rx", "d.ndjson", SETTLE).await?;
                cx.check_eq("delivery.bulk.receipts.sent", load["sent"].as_i64(), Some(2))?;
                let events = source_events(&hie, "rx").await?;
                cx.check(
                    "delivery.bulk.receipts.retried",
                    of_kind(&events, "submission.attempt_failed").len() == 2
                        && of_kind(&events, "submission.settled").len() == 1
                        && hfs.receipt_reads().len() >= 3,
                    format!("events: {:?}; {} receipt reads", kinds(&events), hfs.receipt_reads().len()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.zip_staged")
            .caps(&["delivery.bulk.serving"])
            .about("the entries of a zip are staged under bulk_dir and served to HFS one by one; they go once the receipts are in")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder_source("zp", "*.zip", "ndjson", "fhir_passthrough.py", bulk_delivery(None)))
                    .start()
                    .await?;
                let a = ndjson(&[patient("z1")]);
                let b = ndjson(&[patient("z2"), patient("z3")]);
                let zip = zip_of(&[("a.ndjson", &a), ("b.ndjson", &b), ("README.md", b"skip me")])?;
                cx.drop_file(&hie, "zp", "inbox/zp/drop.zip", &zip).await?;
                wait_polled(&cx, &hfs).await?;
                let sub = hfs.submissions().into_values().next().unwrap_or_default();
                let mut bodies: Vec<Vec<u8>> = sub.fetches.iter().skip(1).map(|f| f.body.to_vec()).collect();
                bodies.sort();
                let mut want = vec![a.clone(), b.clone()];
                want.sort();
                let urls: Vec<String> = sub.fetches.iter().skip(1).map(|f| f.url.clone()).collect();
                cx.check(
                    "delivery.bulk.zip.staged_entries",
                    bodies == want && urls.iter().all(|u| u.starts_with(&format!("{}/bulk/", hie.url())) && u.contains("/files/")),
                    format!("fetched: {urls:?}"),
                )?;
                let staged = files_under(&hie, "data/bulk");
                cx.check("delivery.bulk.zip.staged_in_bulk_dir", !staged.is_empty(), "nothing staged under data/bulk")?;
                hfs.release();
                let la = wait_load(&cx, &hie, "zp", "drop.zip!/a.ndjson", SETTLE).await?;
                let lb = wait_load(&cx, &hie, "zp", "drop.zip!/b.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.zip.sent",
                    (la["sent"].as_i64(), lb["sent"].as_i64()),
                    (Some(1), Some(2)),
                )?;
                let h = hie.clone();
                let u = urls.clone();
                cx.wait_until("the staged entries gone", SETTLE, move || {
                    let (h, u) = (h.clone(), u.clone());
                    async move {
                        for url in &u {
                            if h.get(&path_of(url)).await?.status != 404 {
                                return Ok(None);
                            }
                        }
                        Ok(Some(()))
                    }
                })
                .await?;
                cx.passed("delivery.bulk.zip.removed_after_receipts");
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.restart")
            .caps(&["delivery.bulk.replay"])
            .about("an engine restarted while HFS still works resumes polling the same submission; nothing is submitted twice")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("rs", bulk_delivery(None)))
                    .start()
                    .await?;
                cx.drop_file(&hie, "rs", "inbox/rs/d.ndjson", &ndjson(&[patient("q1")])).await?;
                wait_polled(&cx, &hfs).await?;
                hie.restart().await?;
                let before = hfs.status_polls().len();
                let h = hfs.clone();
                wait_for(&cx, "a poll after the restart", SETTLE, move || h.status_polls().len() > before).await?;
                hfs.release();
                let load = wait_load(&cx, &hie, "rs", "d.ndjson", SETTLE).await?;
                cx.check_eq("delivery.bulk.restart.sent", load["sent"].as_i64(), Some(1))?;
                cx.check_eq(
                    "delivery.bulk.restart.one_kickoff",
                    (hfs.manifest_kickoffs().len(), hfs.submissions().len()),
                    (1, 1),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.credential_origin")
            .caps(&["delivery.bulk.source_objects"])
            .about("outbound $bulk-submit: the engine's token goes to the FHIR base and the status URL's origin only; receipt files served from another origin are read without it")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let idp = cx.fake_idp().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HIE_FHIR_TOKEN_URL", &idp.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &idp.client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret)
                    .source(ndjson_source("co", json!({"method": "bulk_submit"})))
                    .start()
                    .await?;
                let body = ndjson(&[json!({"resourceType": "Patient", "id": "c1"})]);
                cx.drop_file(&hie, "co", "inbox/co/d.ndjson", &body).await?;
                let load = wait_load(&cx, &hie, "co", "d.ndjson", Duration::from_secs(25)).await?;
                cx.check_eq("delivery.bulk.credential_origin.sent", load["sent"].as_i64(), Some(1))?;
                let polls = hfs.status_polls();
                cx.check(
                    "delivery.bulk.credential_origin.status_has_token",
                    !polls.is_empty() && polls.iter().all(|r| r.server == "hfs-status" && r.bearer().is_some()),
                    format!("{} status poll(s)", polls.len()),
                )?;
                let reads = hfs.receipt_reads();
                // The receipts were read, from the third origin: what follows
                // is about the bearer alone.
                cx.check(
                    "delivery.bulk.receipts_read_on_foreign_origin",
                    !reads.is_empty() && reads.iter().all(|r| r.server == "hfs-receipts"),
                    format!("receipt reads: {:?}", reads.iter().map(|r| &r.server).collect::<Vec<_>>()),
                )?;
                let carried = reads.iter().filter(|r| r.header("authorization").is_some()).count();
                cx.check(
                    "delivery.bulk.receipts_no_bearer_foreign_origin",
                    carried == 0,
                    format!("{carried} of {} receipt read(s) on the third origin carried the engine's bearer", reads.len()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.same_name_new_content")
            .caps(&["delivery.bulk.source_objects"])
            .about("a second drop under an earlier file name, with new content, reaches HFS as a submission of its own")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source(
                        "sn",
                        json!({"method": "bulk_submit", "bulk_from": "source_objects"}),
                    ))
                    .start()
                    .await?;
                let first = ndjson(&[json!({"resourceType": "Patient", "id": "sn1"})]);
                cx.drop_file(&hie, "sn", "inbox/sn/d.ndjson", &first).await?;
                let settled = cx
                    .wait_loads_settled(&hie, "sn", 1, Duration::from_secs(25))
                    .await?;
                // The load settles before its file is archived: the second
                // drop waits for the first to leave the inbox.
                let archived = format!(
                    "inbox/sn/processed/{}-d.ndjson",
                    settled[0]["id"].as_i64().unwrap_or_default()
                );
                {
                    let h = hie.clone();
                    cx.wait_until("the first drop archived", SETTLE, move || {
                        let (h, a) = (h.clone(), archived.clone());
                        async move { Ok(h.exists(&a).await.then_some(())) }
                    })
                    .await?;
                }
                let second = ndjson(&[json!({"resourceType": "Patient", "id": "sn2"})]);
                cx.drop_file(&hie, "sn", "inbox/sn/d.ndjson", &second).await?;
                hie.check_now("sn").await?;
                let loads = cx
                    .wait_loads_settled(&hie, "sn", 2, Duration::from_secs(25))
                    .await?;
                cx.check(
                    "delivery.bulk.same_name.both_loads_sent",
                    loads.len() == 2 && loads.iter().all(|l| l["sent"] == 1),
                    format!("loads: {loads:?}"),
                )?;
                let subs = hfs.submissions();
                let stored: Vec<String> = subs
                    .values()
                    .flat_map(|s| s.references.iter().map(|(_, r)| r.clone()))
                    .collect();
                cx.check(
                    "delivery.bulk.same_name.new_content_stored",
                    stored.iter().any(|r| r == "Patient/sn2"),
                    format!(
                        "HFS stored {stored:?} under submission(s) {:?}; the second drop's resource never arrived",
                        subs.keys().collect::<Vec<_>>()
                    ),
                )?;
                Ok(())
            }),
    );
}
