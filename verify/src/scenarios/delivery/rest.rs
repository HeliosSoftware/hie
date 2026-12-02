//! REST delivery: batch shape and size, conditional PUTs, records that own
//! several entries, per-entry outcomes, refusals, replay, backoff and the
//! delivery alert, token refresh, an answer lost after the commit, and
//! delivery overlapping the transform.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::fakes::Fault;
use crate::registry::Allow;

const SETTLE: Duration = Duration::from_secs(20);

/// The entry URLs of each batch HFS received, in order.
fn batch_urls(hfs: &crate::fakes::hfs::FakeHfs) -> Vec<Vec<String>> {
    hfs.batches()
        .iter()
        .map(|r| {
            r.json()
                .and_then(|b| b["entry"].as_array().cloned())
                .unwrap_or_default()
                .iter()
                .map(|e| e["request"]["url"].as_str().unwrap_or_default().to_string())
                .collect()
        })
        .collect()
}

fn patients(ids: &[&str]) -> Vec<u8> {
    ndjson(
        &ids.iter()
            .map(|id| json!({"resourceType": "Patient", "id": id}))
            .collect::<Vec<_>>(),
    )
}

/// The URL a batch entry targets.
fn entry_url(entry: &Value) -> String {
    entry["request"]["url"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

/// Whether a request to the base is a batch.
fn is_batch(r: &crate::fakes::Req) -> bool {
    r.server == "hfs" && r.method == "POST" && r.path.trim_end_matches('/').is_empty()
}

/// Records of a load by their resource's id (`Patient/<id>` → record).
fn by_resource(records: &[Value]) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    for r in records {
        let raw = parsed(&r["raw"]);
        if let Some(id) = raw["id"].as_str() {
            out.insert(id.to_string(), r.clone());
        }
    }
    out
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.rest.batch_size")
            .caps(&["delivery.rest.batch_size"])
            .about("batch_size bounds the entries of each batch; every record still reaches HFS")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("pts", json!({"batch_size": 2})))
                    .start()
                    .await?;
                cx.drop_file(
                    &hie,
                    "pts",
                    "inbox/pts/five.ndjson",
                    &patients(&["p1", "p2", "p3", "p4", "p5"]),
                )
                .await?;
                let load = wait_load(&cx, &hie, "pts", "five.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.rest.batch_size.all_sent",
                    (load["status"].as_str(), load["sent"].as_i64()),
                    (Some("done"), Some(5)),
                )?;
                let sizes: Vec<usize> = batch_urls(&hfs).iter().map(Vec::len).collect();
                cx.check(
                    "delivery.rest.batch_size.bounded",
                    sizes.iter().all(|n| *n <= 2) && sizes.iter().sum::<usize>() == 5,
                    format!("batch sizes {sizes:?}"),
                )?;
                cx.check_eq(
                    "delivery.rest.batch_size.ledger",
                    hfs.ledger().keys().cloned().collect::<Vec<_>>(),
                    [
                        "Patient/p1",
                        "Patient/p2",
                        "Patient/p3",
                        "Patient/p4",
                        "Patient/p5",
                    ]
                    .map(String::from)
                    .to_vec(),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.put_urls")
            .caps(&["delivery.rest.conditional_put"])
            .about("a resource with an id is PUT by id; one with only an identifier is a conditional PUT, encoded, and sending it again updates the same resource")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("ids", json!({})))
                    .start()
                    .await?;
                let by_ident = json!({"resourceType": "Patient",
                    "identifier": [{"system": "urn:x:sys", "value": "v 1|2"}]});
                let by_id = json!({"resourceType": "Patient", "id": "a.b-1"});
                cx.drop_file(&hie, "ids", "inbox/ids/one.ndjson", &ndjson(&[by_id.clone(), by_ident.clone()]))
                    .await?;
                wait_load(&cx, &hie, "ids", "one.ndjson", SETTLE).await?;
                let mut again = by_ident.clone();
                again["active"] = json!(true);
                cx.drop_file(&hie, "ids", "inbox/ids/two.ndjson", &ndjson(&[again]))
                    .await?;
                let second = wait_load(&cx, &hie, "ids", "two.ndjson", SETTLE).await?;
                cx.check_eq("delivery.rest.put_urls.sent", second["sent"].as_i64(), Some(1))?;
                let urls: Vec<String> = batch_urls(&hfs).concat();
                cx.check_eq(
                    "delivery.rest.put_urls.urls",
                    urls,
                    vec![
                        "Patient/a.b-1".to_string(),
                        "Patient?identifier=urn:x:sys|v%201%7C2".to_string(),
                        "Patient?identifier=urn:x:sys|v%201%7C2".to_string(),
                    ],
                )?;
                let ledger = hfs.ledger();
                let conditional: Vec<_> = ledger.iter().filter(|(k, _)| k.starts_with("Patient/hfs-")).collect();
                cx.check(
                    "delivery.rest.put_urls.updated_in_place",
                    ledger.len() == 2
                        && conditional.len() == 1
                        && conditional[0].1.writes.len() == 2
                        && conditional[0].1.resource["active"] == true,
                    format!("ledger: {:?}", ledger.keys().collect::<Vec<_>>()),
                )?;
                cx.golden(
                    "requests",
                    Value::Array(hfs.batch_entries().iter().map(|e| e["request"].clone()).collect()),
                );
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.multi_resource_rows")
            .caps(&["delivery.rest.multi_resource_rows"])
            .about("a row that becomes several resources sends one entry each; the row is rejected when any of its entries is")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.set_entry_rule(|e| {
                    (entry_url(e) == "Observation/o2").then(|| {
                        (422, Some(json!({"resourceType": "OperationOutcome",
                            "issue": [{"severity": "error", "code": "processing", "diagnostics": "o2 is not acceptable"}]})))
                    })
                });
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder_source("pairs", "*.csv", "csv", "delivery_pair.py", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "pairs", "inbox/pairs/rows.csv", b"id\n1\n2\n3\n").await?;
                let load = wait_load(&cx, &hie, "pairs", "rows.csv", SETTLE).await?;
                cx.check_eq(
                    "delivery.rest.multi.counts",
                    (load["records"].as_i64(), load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some(3), Some(2), Some(1)),
                )?;
                let urls = batch_urls(&hfs);
                cx.check_eq(
                    "delivery.rest.multi.one_entry_each",
                    urls,
                    vec![vec!["Patient/p1", "Observation/o1", "Patient/p2", "Observation/o2", "Patient/p3", "Observation/o3"]
                        .into_iter()
                        .map(String::from)
                        .collect::<Vec<_>>()],
                )?;
                let id = load["id"].as_i64().unwrap_or_default();
                let records = load_records(&hie, id).await?;
                let second = records.get(1).cloned().unwrap_or(Value::Null);
                cx.check(
                    "delivery.rest.multi.row_rejected",
                    second["status"] == "rejected"
                        && second["error_kind"] == "server"
                        && second["error"].as_str().is_some_and(|e| e.starts_with("HTTP 422") && e.contains("o2 is not acceptable")),
                    format!("record of row 2: {second}"),
                )?;
                let response = parsed(&records.first().cloned().unwrap_or(Value::Null)["response"]);
                cx.check(
                    "delivery.rest.multi.both_responses",
                    response.as_array().is_some_and(|a| a.len() == 2),
                    format!("response of row 1: {response}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.entry_outcomes")
            .caps(&["delivery.rest.entry_outcomes"])
            .about("each entry is judged alone: 2xx sent, other 4xx rejected, 429 and 5xx retried until sent")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                // e2 exists already: its PUT answers 200.
                hfs.put("Patient/e2", json!({"resourceType": "Patient", "id": "e2"}))
                    .map_err(anyhow::Error::msg)?;
                let seen: Arc<Mutex<BTreeMap<String, u32>>> = Arc::default();
                let s = seen.clone();
                hfs.set_entry_rule(move |e| {
                    let url = entry_url(e);
                    let n = {
                        let mut m = s.lock().unwrap();
                        let n = m.entry(url.clone()).or_default();
                        *n += 1;
                        *n
                    };
                    let outcome = |text: &str| {
                        Some(json!({"resourceType": "OperationOutcome",
                            "issue": [{"severity": "error", "code": "invalid", "diagnostics": text}]}))
                    };
                    match (url.as_str(), n) {
                        ("Patient/e3", _) => Some((400, outcome("e3 is invalid"))),
                        ("Patient/e4", _) => Some((409, outcome("e4 conflicts"))),
                        ("Patient/e5", 1) => Some((503, None)),
                        ("Patient/e6", 1) => Some((429, None)),
                        _ => None,
                    }
                });
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("ent", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "ent", "inbox/ent/six.ndjson", &patients(&["e1", "e2", "e3", "e4", "e5", "e6"]))
                    .await?;
                let load = wait_load(&cx, &hie, "ent", "six.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.rest.entries.counts",
                    (load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some(4), Some(2)),
                )?;
                let recs = by_resource(&load_records(&hie, load["id"].as_i64().unwrap_or_default()).await?);
                let status_of = |id: &str| recs.get(id).map(|r| r["status"].as_str().unwrap_or_default().to_string());
                cx.check_eq(
                    "delivery.rest.entries.statuses",
                    ["e1", "e2", "e3", "e4", "e5", "e6"].map(status_of).to_vec(),
                    ["sent", "sent", "rejected", "rejected", "sent", "sent"]
                        .map(|s| Some(s.to_string()))
                        .to_vec(),
                )?;
                let e3 = recs.get("e3").cloned().unwrap_or(Value::Null);
                cx.check(
                    "delivery.rest.entries.reason",
                    e3["error_kind"] == "server" && e3["error"] == "HTTP 400: e3 is invalid",
                    format!("e3: {e3}"),
                )?;
                let batches = batch_urls(&hfs);
                cx.check_eq(
                    "delivery.rest.entries.only_transient_resent",
                    batches.get(1).cloned(),
                    Some(vec!["Patient/e5".to_string(), "Patient/e6".to_string()]),
                )?;
                let events = source_events(&hie, "ent").await?;
                let per = |kind: &str| -> Vec<i64> {
                    let mut v: Vec<i64> = of_kind(&events, kind).iter().filter_map(|e| e["record_id"].as_i64()).collect();
                    v.sort();
                    v
                };
                let rid = |id: &str| recs.get(id).and_then(|r| r["id"].as_i64()).unwrap_or_default();
                cx.check_eq(
                    "delivery.rest.entries.events",
                    (per("record.delivered"), per("record.attempt_failed"), per("record.recovered")),
                    (vec![rid("e1"), rid("e2")], vec![rid("e5"), rid("e6")], vec![rid("e5"), rid("e6")]),
                )?;
                let failed = of_kind(&events, "record.attempt_failed");
                cx.check(
                    "delivery.rest.entries.attempt_failed_detail",
                    failed.iter().all(|e| {
                        e["attempt"] == 1
                            && e["detail"]["phase"] == "delivery"
                            && e["detail"]["next_attempt_at"].is_string()
                            && e["reason"].as_str().is_some_and(|r| r.contains("for this entry"))
                    }),
                    format!("attempt_failed: {failed:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.whole_batch_refusal")
            .caps(&["delivery.rest.whole_batch_refusal"])
            .about("a batch refused as a whole is sent again record by record, without counting an attempt; a lone record refused as a whole is rejected")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                // The batch of three is refused, then w1 alone.
                hfs.faults.push(
                    is_batch,
                    Some(2),
                    Fault::StatusBody {
                        status: 422,
                        content_type: "application/fhir+json".into(),
                        body: json!({"resourceType": "OperationOutcome",
                            "issue": [{"severity": "error", "code": "processing", "diagnostics": "bundle refused"}]})
                        .to_string(),
                        headers: vec![],
                    },
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("wb", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "wb", "inbox/wb/three.ndjson", &patients(&["w1", "w2", "w3"]))
                    .await?;
                let load = wait_load(&cx, &hie, "wb", "three.ndjson", SETTLE).await?;
                let sizes: Vec<usize> = batch_urls(&hfs).iter().map(Vec::len).collect();
                cx.check_eq("delivery.rest.whole.one_by_one", sizes, vec![3, 1, 1, 1])?;
                let recs = by_resource(&load_records(&hie, load["id"].as_i64().unwrap_or_default()).await?);
                let w1 = recs.get("w1").cloned().unwrap_or(Value::Null);
                cx.check(
                    "delivery.rest.whole.lone_rejected",
                    w1["status"] == "rejected"
                        && w1["error_kind"] == "server"
                        && w1["error"] == "HTTP 422: bundle refused",
                    format!("w1: {w1}"),
                )?;
                cx.check_eq(
                    "delivery.rest.whole.others_sent",
                    (recs.get("w2").map(|r| r["status"].clone()), recs.get("w3").map(|r| r["status"].clone())),
                    (Some(json!("sent")), Some(json!("sent"))),
                )?;
                let events = source_events(&hie, "wb").await?;
                let attempts: Vec<Value> = events
                    .iter()
                    .filter(|e| e["kind"] == "record.delivered" || e["kind"] == "record.rejected")
                    .map(|e| e["attempt"].clone())
                    .collect();
                cx.check(
                    "delivery.rest.whole.not_an_attempt",
                    of_kind(&events, "record.attempt_failed").is_empty()
                        && attempts.len() == 3
                        && attempts.iter().all(|a| *a == 1),
                    format!("events: {:?}", kinds(&events)),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.refusal_statuses")
            .caps(&["delivery.rest.refusal_statuses"])
            .about("a whole-batch 4xx rejects the record at once; 429 and 5xx are retried until sent; 401 and 403 without credentials are refusals")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let refused = [400u16, 401, 403, 404, 409, 410, 412, 422];
                let transient = [429u16, 500, 502, 503, 504];
                for code in refused.iter().chain(transient.iter()).copied() {
                    let target = format!("Patient/s{code}");
                    hfs.faults.push(
                        move |r| is_batch(r) && r.json().is_some_and(|b| b["entry"][0]["request"]["url"] == target.as_str()),
                        Some(1),
                        Fault::Status(code),
                    );
                }
                let ids: Vec<String> = refused.iter().chain(transient.iter()).map(|c| format!("s{c}")).collect();
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("mx", json!({"batch_size": 1, "alert_after_attempts": 10})))
                    .start()
                    .await?;
                let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                cx.drop_file(&hie, "mx", "inbox/mx/codes.ndjson", &patients(&refs)).await?;
                let load = wait_load(&cx, &hie, "mx", "codes.ndjson", Duration::from_secs(25)).await?;
                let recs = by_resource(&load_records(&hie, load["id"].as_i64().unwrap_or_default()).await?);
                let mut got = BTreeMap::new();
                let mut want = BTreeMap::new();
                for code in refused {
                    let r = recs.get(&format!("s{code}")).cloned().unwrap_or(Value::Null);
                    got.insert(
                        code,
                        (
                            r["status"].as_str().unwrap_or_default().to_string(),
                            r["error"].as_str().is_some_and(|e| e.starts_with(&format!("HTTP {code}"))),
                        ),
                    );
                    want.insert(code, ("rejected".to_string(), true));
                }
                cx.check_eq("delivery.rest.statuses.refused", got, want)?;
                let events = source_events(&hie, "mx").await?;
                let mut got = BTreeMap::new();
                let mut want = BTreeMap::new();
                for code in transient {
                    let r = recs.get(&format!("s{code}")).cloned().unwrap_or(Value::Null);
                    let rid = r["id"].as_i64();
                    let failed: Vec<String> = of_kind(&events, "record.attempt_failed")
                        .iter()
                        .filter(|e| e["record_id"].as_i64() == rid)
                        .map(|e| e["reason"].as_str().unwrap_or_default().to_string())
                        .collect();
                    let recovered = of_kind(&events, "record.recovered").iter().any(|e| e["record_id"].as_i64() == rid);
                    got.insert(code, (r["status"].clone(), failed, recovered));
                    want.insert(code, (json!("sent"), vec![format!("HTTP {code} from the FHIR server")], true));
                }
                cx.check_eq("delivery.rest.statuses.transient", got, want)?;
                cx.note("a whole-batch 408 is left out: REST rejects it while the manifest path treats it as lost (src/fhir.rs:152-161)");
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.backoff_alert")
            .caps(&["delivery.rest.backoff_alert"])
            .about("an unreachable HFS backs off exponentially up to the cap, raises the delivery alert at alert_after_attempts and clears it when delivery works again")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(is_batch, Some(4), Fault::Status(503));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("bo", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "bo", "inbox/bo/one.ndjson", &patients(&["b1"])).await?;
                let alert = {
                    let h = hie.clone();
                    cx.wait_until("the delivery alert of bo", SETTLE, move || {
                        let h = h.clone();
                        async move {
                            Ok(source_alerts(&h, "bo").await?.into_iter().find(|a| a["kind"] == "delivery"))
                        }
                    })
                    .await?
                };
                cx.check(
                    "delivery.rest.backoff.alert_message",
                    alert["message"].as_str().is_some_and(|m| {
                        m.contains("cannot deliver to HFS after 3 attempts (HTTP 503 from the FHIR server)")
                    }),
                    format!("alert: {alert}"),
                )?;
                let load = wait_load(&cx, &hie, "bo", "one.ndjson", SETTLE).await?;
                cx.check_eq("delivery.rest.backoff.sent", load["sent"].as_i64(), Some(1))?;
                let events = source_events(&hie, "bo").await?;
                let failed = of_kind(&events, "record.attempt_failed");
                let mut gaps = Vec::new();
                for e in &failed {
                    gaps.push(ms(&e["detail"]["next_attempt_at"])? - ms(&e["at"])?);
                }
                let wanted = [100i64, 200, 400, 400];
                cx.check(
                    "delivery.rest.backoff.schedule",
                    gaps.len() == 4
                        && gaps.iter().zip(wanted).all(|(g, w)| *g <= w + 20 && *g >= (w - 150).max(0)),
                    format!("next_attempt_at - at per failure: {gaps:?}, wanted about {wanted:?}"),
                )?;
                let attempts: Vec<Value> = failed.iter().map(|e| e["attempt"].clone()).collect();
                cx.check_eq("delivery.rest.backoff.attempts", attempts, vec![json!(1), json!(2), json!(3), json!(4)])?;
                cx.check(
                    "delivery.rest.backoff.recovered_event",
                    of_kind(&events, "record.recovered").first().is_some_and(|e| e["attempt"] == 5),
                    format!("events: {:?}", kinds(&events)),
                )?;
                let cleared = {
                    let h = hie.clone();
                    cx.wait_until("the delivery alert cleared", SETTLE, move || {
                        let h = h.clone();
                        async move {
                            Ok(source_alerts(&h, "bo")
                                .await?
                                .into_iter()
                                .find(|a| a["kind"] == "delivery" && !a["cleared_at"].is_null()))
                        }
                    })
                    .await?
                };
                cx.check_eq(
                    "delivery.rest.backoff.one_alert",
                    source_alerts(&hie, "bo").await?.iter().filter(|a| a["kind"] == "delivery").count(),
                    1,
                )?;
                cx.passed("delivery.rest.backoff.alert_cleared");
                let _ = cleared;
                let dest = destination_state(&hie).await?;
                cx.check(
                    "delivery.rest.backoff.destination",
                    dest["reachable"] == true && dest["consecutive_failures"] == 0,
                    format!("destination: {dest}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.token_refresh")
            .caps(&["delivery.rest.token_refresh"])
            .about("a batch answered 401 drops the engine's token; the next attempt carries a fresh one and the data is not rejected")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let idp = cx.fake_idp().await?;
                hfs.faults.push(is_batch, Some(1), Fault::Status(401));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HIE_FHIR_TOKEN_URL", &idp.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &idp.client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret)
                    .source(ndjson_source("tok", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "tok", "inbox/tok/one.ndjson", &patients(&["t1"])).await?;
                let load = wait_load(&cx, &hie, "tok", "one.ndjson", SETTLE).await?;
                cx.check_eq("delivery.rest.token.sent", load["sent"].as_i64(), Some(1))?;
                let issued = idp.issued();
                let bearers: Vec<Option<String>> = hfs.batches().iter().map(|r| r.bearer().map(str::to_string)).collect();
                cx.check(
                    "delivery.rest.token.fresh_token",
                    issued.len() >= 2
                        && bearers.len() == 2
                        && bearers[0].as_deref() == Some(issued[0].as_str())
                        && bearers[1].as_deref() == Some(issued[1].as_str()),
                    format!("{} token(s) issued; {} batch(es)", issued.len(), bearers.len()),
                )?;
                let events = source_events(&hie, "tok").await?;
                cx.check(
                    "delivery.rest.token.retried_not_rejected",
                    of_kind(&events, "record.attempt_failed").iter().any(|e| {
                        e["reason"].as_str().is_some_and(|r| r.contains("did not accept the engine's token"))
                    }) && of_kind(&events, "record.rejected").is_empty(),
                    format!("events: {:?}", kinds(&events)),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.lost_answer")
            .caps(&["delivery.rest.replay"])
            .about("a batch HFS applied but whose answer was lost is sent again; the conditional PUT lands on the same resource")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(is_batch, Some(1), Fault::CommitThenClose);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("lost", json!({})))
                    .start()
                    .await?;
                cx.drop_file(&hie, "lost", "inbox/lost/one.ndjson", &patients(&["l1"])).await?;
                let load = wait_load(&cx, &hie, "lost", "one.ndjson", SETTLE).await?;
                cx.check_eq("delivery.rest.lost.sent", load["sent"].as_i64(), Some(1))?;
                let ledger = hfs.ledger();
                cx.check(
                    "delivery.rest.lost.same_resource",
                    ledger.len() == 1 && ledger.get("Patient/l1").is_some_and(|s| s.writes.len() == 2),
                    format!("ledger: {:?}", ledger.iter().map(|(k, s)| (k, s.writes.len())).collect::<Vec<_>>()),
                )?;
                let events = source_events(&hie, "lost").await?;
                cx.check(
                    "delivery.rest.lost.events",
                    of_kind(&events, "record.attempt_failed").len() == 1
                        && of_kind(&events, "record.recovered").len() == 1,
                    format!("events: {:?}", kinds(&events)),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.rest.overlap")
            .caps(&["delivery.rest.overlap"])
            .about("delivery starts while the transform is still working: batches reach HFS spread over the transform's run")
            .allow(Allow::MetricsMismatch)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(folder_source("slow", "*.ndjson", "ndjson", "delivery_slow.py", json!({"batch_size": 25})))
                    .start()
                    .await?;
                let ids: Vec<String> = (0..250).map(|i| format!("o{i}")).collect();
                let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                cx.drop_file(&hie, "slow", "inbox/slow/many.ndjson", &patients(&refs)).await?;
                let load = wait_load(&cx, &hie, "slow", "many.ndjson", Duration::from_secs(30)).await?;
                cx.check_eq("delivery.rest.overlap.sent", load["sent"].as_i64(), Some(250))?;
                let at: Vec<i64> = hfs
                    .batches()
                    .iter()
                    .filter_map(|r| chrono::DateTime::parse_from_rfc3339(&r.at).ok())
                    .map(|t| t.timestamp_millis())
                    .collect();
                // Each resource says when it was transformed: the first batch
                // reached HFS well before the last record was transformed.
                let last_transformed = hfs
                    .ledger()
                    .values()
                    .filter_map(|s| {
                        s.resource["meta"]["source"]
                            .as_str()
                            .and_then(|u| u.strip_prefix("urn:transformed-at:"))
                            .and_then(|n| n.parse::<i64>().ok())
                    })
                    .max()
                    .unwrap_or(0);
                let first_batch = at.first().copied().unwrap_or(i64::MAX);
                cx.check(
                    "delivery.rest.overlap.first_batch_before_transform_ends",
                    at.len() >= 2 && first_batch + 200 < last_transformed,
                    format!(
                        "{} batches; the first reached HFS {} ms before the last record was transformed",
                        at.len(),
                        last_transformed - first_batch
                    ),
                )?;
                Ok(())
            }),
    );
}
