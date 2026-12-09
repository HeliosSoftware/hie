//! Inbound provider manifests: `POST /api/sources/{id}/manifests` hands a
//! Bulk Data manifest (by URL, or uploaded and served by the engine) to the
//! FHIR server, whose status and receipts the source then reads.

use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::fakes::Fault;
use crate::fakes::hfs::FakeHfs;
use crate::fakes::hfs_bulk::{FakeProvider, Origin};
use crate::registry::Allow;
use crate::target::Body;

const SETTLE: Duration = Duration::from_secs(25);

pub(crate) fn manifest_source(id: &str) -> Value {
    json!({"id": id, "name": format!("Manifest {id}"),
           "source": {"type": "manifest", "poll_seconds": 1},
           "format": "ndjson", "delivery": {"method": "bulk_submit"}})
}

/// An export of two Patients and one Observation on `provider`.
pub(crate) fn export(provider: &FakeProvider, name: &str) -> Value {
    provider.export(
        name,
        &[
            (
                "Patient",
                vec![
                    json!({"resourceType": "Patient", "id": format!("{name}-p1")}),
                    json!({"resourceType": "Patient", "id": format!("{name}-p2")}),
                ],
            ),
            (
                "Observation",
                vec![
                    json!({"resourceType": "Observation", "id": format!("{name}-o1"),
                                        "status": "final", "code": {"text": "x"}}),
                ],
            ),
        ],
    )
}

pub(crate) async fn submit(hie: &Hie, source: &str, body: Value) -> Result<crate::target::Resp> {
    hie.post(&format!("/api/sources/{source}/manifests"), body)
        .await
}

/// Waits until the manifest load `id` is no longer open.
pub(crate) async fn wait_closed(cx: &Ctx, hie: &Hie, id: i64, limit: Duration) -> Result<Value> {
    wait_load_id(cx, hie, id, "the manifest load closed", limit, |l| {
        !matches!(
            l["status"].as_str(),
            Some("processing") | Some("unpacked") | None
        )
    })
    .await
}

fn kickoff_of(hfs: &FakeHfs, i: usize) -> Value {
    hfs.manifest_kickoffs()
        .get(i)
        .and_then(|r| r.json())
        .unwrap_or(Value::Null)
}

fn is_kickoff(r: &crate::fakes::Req) -> bool {
    r.server == "hfs" && r.method == "POST" && r.path.ends_with("/$bulk-submit")
}

fn manifest_hie(cx: &Ctx, hfs: &FakeHfs, id: &str) -> crate::harness::InstanceBuilder {
    cx.hie("hie").hfs(hfs).source(manifest_source(id))
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.manifest.by_url")
            .caps(&["delivery.manifest.by_url"])
            .about("a manifest URL is forwarded to the FHIR server unchanged; the load settles from the status with the resources counted by type")
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let provider = provider(&cx).await?;
                export(&provider, "exp");
                let hie = manifest_hie(&cx, &hfs, "mf").start().await?;
                let url = provider.url("/exp/manifest.json?sig=abc");
                let resp = submit(&hie, "mf", json!({"manifest_url": url})).await?;
                let load = resp.json()?;
                let id = load["id"].as_i64().unwrap_or_default();
                cx.check(
                    "delivery.manifest.by_url.accepted",
                    resp.status == 201
                        && resp.header("location") == Some(format!("/api/loads/{id}").as_str())
                        && load["method"] == "bulk_submit"
                        && load["manifest"]["by"] == "url"
                        && load["manifest"]["kickoff"] == "accepted"
                        && load["name"] == format!("{}?…", provider.url("/exp/manifest.json")).as_str(),
                    format!("{}: {load}", resp.status),
                )?;
                let kick = kickoff_of(&hfs, 0);
                cx.check(
                    "delivery.manifest.by_url.kickoff",
                    param_str(&kick, "manifestUrl").as_deref() == Some(url.as_str())
                        && param_str(&kick, "fhirBaseUrl").as_deref() == Some(provider.url("").as_str())
                        && param(&kick, "submitter").is_some_and(|p| p["valueIdentifier"]["value"] == "mf")
                        && param_str(&kick, "submissionId").as_deref() == load["manifest"]["submission_id"].as_str(),
                    format!("kick-off: {kick}"),
                )?;
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.by_url.settled",
                    done["status"] == "done"
                        && done["sent"] == 3
                        && done["rejected"] == 0
                        && done["manifest"]["sent_by_type"] == json!({"Observation": 1, "Patient": 2}),
                    format!("load: {done}"),
                )?;
                cx.check_eq(
                    "delivery.manifest.by_url.provider_read",
                    (provider.reads("/exp/manifest.json"), provider.reads("/exp/Patient.ndjson")),
                    (1, 1),
                )?;
                let events = source_events(&hie, "mf").await?;
                cx.check(
                    "delivery.manifest.by_url.events",
                    of_kind(&events, "submission.opened").len() == 1
                        && of_kind(&events, "submission.settled").first().is_some_and(|e| e["detail"]["sent"] == 3)
                        && of_kind(&events, "record.delivered").is_empty(),
                    format!("events: {:?}", kinds(&events)),
                )?;
                let retry = hie.post_empty(&format!("/api/loads/{id}/retry")).await?;
                cx.check(
                    "delivery.manifest.by_url.not_retryable",
                    retry.status == 409 && retry.json().is_ok_and(|v| v["code"] == "not_retryable"),
                    format!("{}: {}", retry.status, retry.text()),
                )?;
                let records = hie.get_json(&format!("/api/records?file_id={id}")).await?;
                cx.check_eq("delivery.manifest.by_url.no_records", records["records"].as_array().map(Vec::len), Some(0))?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.upload")
            .caps(&["delivery.manifest.upload", "delivery.bulk.serving"])
            .about(
                "an uploaded manifest is served by the engine while its load is open and not after",
            )
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let provider = provider(&cx).await?;
                let manifest = export(&provider, "up");
                let hie = manifest_hie(&cx, &hfs, "mu").start().await?;
                let resp = submit(
                    &hie,
                    "mu",
                    json!({"manifest": manifest, "file_name": "export.json"}),
                )
                .await?;
                let load = resp.json()?;
                let id = load["id"].as_i64().unwrap_or_default();
                let kick = kickoff_of(&hfs, 0);
                let murl = param_str(&kick, "manifestUrl").unwrap_or_default();
                cx.check(
                    "delivery.manifest.upload.accepted",
                    resp.status == 201
                        && load["name"] == "export.json"
                        && load["manifest"]["by"] == "upload"
                        && murl.starts_with(&format!("{}/bulk/", hie.url()))
                        && murl.ends_with("/manifest.json")
                        && param_str(&kick, "fhirBaseUrl").as_deref()
                            == Some(provider.url("").as_str()),
                    format!("{}: {load}; kick-off {kick}", resp.status),
                )?;
                let served = hie.get(&path_of(&murl)).await?;
                cx.check(
                    "delivery.manifest.upload.served_while_open",
                    served.status == 200 && served.json().ok() == Some(manifest.clone()),
                    format!("{}: {}", served.status, served.text()),
                )?;
                hfs.release();
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check_eq(
                    "delivery.manifest.upload.settled",
                    (done["status"].clone(), done["sent"].clone()),
                    (json!("done"), json!(3)),
                )?;
                let after = hie.get(&path_of(&murl)).await?;
                cx.check(
                    "delivery.manifest.upload.gone_after",
                    after.status == 404 && after.json().is_ok_and(|v| v["error"].is_string()),
                    format!("{}: {}", after.status, after.text()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.request_id")
            .caps(&["delivery.manifest.request_id"])
            .about("a request_id makes a submission idempotent: the same body answers the same load, another body conflicts")
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let provider = provider(&cx).await?;
                export(&provider, "rq");
                let hie = manifest_hie(&cx, &hfs, "mr").start().await?;
                let body = json!({"manifest_url": provider.url("/rq/manifest.json"), "request_id": "req-1"});
                let first = submit(&hie, "mr", body.clone()).await?;
                let again = submit(&hie, "mr", body).await?;
                let other = submit(&hie, "mr", json!({"manifest_url": provider.url("/rq/other.json"), "request_id": "req-1"})).await?;
                let id = first.json()?["id"].clone();
                cx.check(
                    "delivery.manifest.request_id.same_load",
                    first.status == 201 && again.status == 200 && again.json()?["id"] == id && again.json()?["manifest"]["request_id"] == "req-1",
                    format!("first {} again {}: {}", first.status, again.status, again.text()),
                )?;
                cx.check(
                    "delivery.manifest.request_id.conflict",
                    other.status == 409 && other.json().is_ok_and(|v| v["code"] == "request_id_conflict"),
                    format!("{}: {}", other.status, other.text()),
                )?;
                cx.check_eq("delivery.manifest.request_id.one_kickoff", hfs.manifest_kickoffs().len(), 1)?;
                wait_closed(&cx, &hie, id.as_i64().unwrap_or_default(), SETTLE).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.refusals")
            .caps(&["delivery.manifest.refusal"])
            .about("a kick-off the FHIR server refuses is passed through byte for byte with X-HIE-Refused-By; auth, oversized and unreachable answers are the engine's own; no load is kept")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let provider = provider(&cx).await?;
                export(&provider, "rf");
                let hie = manifest_hie(&cx, &hfs, "mx").start().await?;
                let body = json!({"manifest_url": provider.url("/rf/manifest.json")});
                let refusal = |status: u16, ct: &str, text: String, headers: Vec<(String, String)>| Fault::StatusBody {
                    status,
                    content_type: ct.into(),
                    body: text,
                    headers,
                };
                let outcome = json!({"resourceType": "OperationOutcome",
                    "issue": [{"severity": "error", "code": "invalid", "diagnostics": "manifest refused"}]})
                .to_string();
                let mut seen = Vec::new();
                for (status, ct, text, headers) in [
                    (422u16, "application/fhir+json", outcome.clone(), vec![]),
                    (429, "text/plain", "slow down".to_string(), vec![("retry-after".to_string(), "7".to_string())]),
                    (501, "application/fhir+json", outcome.clone(), vec![]),
                    (409, "application/fhir+json", outcome.clone(), vec![]),
                ] {
                    hfs.faults.push(is_kickoff, Some(1), refusal(status, ct, text.clone(), headers.clone()));
                    let r = submit(&hie, "mx", body.clone()).await?;
                    let ok = r.status == status
                        && r.body.as_ref() == text.as_bytes()
                        && r.header("content-type") == Some(ct)
                        && r.header("x-hie-refused-by") == Some("destination")
                        && headers.iter().all(|(k, v)| r.header(k) == Some(v.as_str()));
                    seen.push((status, r.status, ok));
                }
                cx.check(
                    "delivery.manifest.refusals.passthrough",
                    seen.iter().all(|(_, _, ok)| *ok),
                    format!("(sent, answered, passed through whole): {seen:?}"),
                )?;
                hfs.faults.push(is_kickoff, Some(1), Fault::Status(401));
                let auth = submit(&hie, "mx", body.clone()).await?;
                hfs.faults.push(is_kickoff, Some(1), refusal(400, "text/plain", "z".repeat(70 * 1024), vec![]));
                let large = submit(&hie, "mx", body.clone()).await?;
                cx.check(
                    "delivery.manifest.refusals.engine_answers",
                    auth.status == 502
                        && auth.json().is_ok_and(|v| v["code"] == "destination_auth")
                        && auth.header("x-hie-refused-by").is_none()
                        && large.status == 502
                        && large.json().is_ok_and(|v| v["code"] == "destination_answer_too_large" && v["destination_status"] == 400),
                    format!("auth {}: {}; large {}: {}", auth.status, auth.text(), large.status, large.text().chars().take(300).collect::<String>()),
                )?;
                // An instance whose FHIR server is a closed port.
                let alone = cx.hie("alone").source(manifest_source("mx")).start().await?;
                let down = submit(&alone, "mx", body.clone()).await?;
                cx.check(
                    "delivery.manifest.refusals.unreachable",
                    down.status == 502 && down.json().is_ok_and(|v| v["code"] == "destination_unreachable"),
                    format!("{}: {}", down.status, down.text()),
                )?;
                let loads = hie.get_json("/api/sources/mx/loads").await?;
                cx.check_eq("delivery.manifest.refusals.no_load_kept", loads["loads"].as_array().map(Vec::len), Some(0))?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.lost_kickoff")
            .caps(&["delivery.manifest.lost_kickoff"])
            .about("a kick-off the FHIR server took but whose answer was lost answers 202 unconfirmed; the status confirms it and the load settles")
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(is_kickoff, Some(1), Fault::CommitThenClose);
                let provider = provider(&cx).await?;
                export(&provider, "lk");
                let hie = manifest_hie(&cx, &hfs, "ml").start().await?;
                let resp = submit(&hie, "ml", json!({"manifest_url": provider.url("/lk/manifest.json")})).await?;
                let load = resp.json()?;
                cx.check(
                    "delivery.manifest.lost.unconfirmed",
                    resp.status == 202 && load["manifest"]["kickoff"] == "unconfirmed" && load["status"] == "processing",
                    format!("{}: {load}", resp.status),
                )?;
                let done = wait_closed(&cx, &hie, load["id"].as_i64().unwrap_or_default(), SETTLE).await?;
                cx.check(
                    "delivery.manifest.lost.settled",
                    done["status"] == "done" && done["sent"] == 3 && hfs.manifest_kickoffs().len() == 1,
                    format!("load: {done}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.not_received")
            .caps(&["delivery.manifest.lost_kickoff"])
            .about("a kick-off lost before the FHIR server took it: the server's 404 is believed only after twice the kick-off timeout, then the load is unreadable")
            .allow(Allow::UnaccountedInputs)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(is_kickoff, Some(1), Fault::Close);
                let provider = provider(&cx).await?;
                export(&provider, "nr");
                let hie = manifest_hie(&cx, &hfs, "mn").faketime(chrono::Utc::now()).start().await?;
                let resp = submit(&hie, "mn", json!({"manifest_url": provider.url("/nr/manifest.json")})).await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                cx.check_eq("delivery.manifest.not_received.unconfirmed", resp.status, 202)?;
                let h = hfs.clone();
                wait_for(&cx, "a status request answered 404", SETTLE, move || !h.status_requests().is_empty()).await?;
                let early = load_by_id(&hie, id).await?;
                cx.check_eq("delivery.manifest.not_received.still_open", early["status"].clone(), json!("processing"))?;
                cx.clock(&hie).advance(Duration::from_secs(61))?;
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.not_received.unreadable",
                    done["status"] == "unreadable"
                        && done["error"] == "the FHIR server did not receive this manifest; send it again",
                    format!("load: {done}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.cut_after_register")
            .caps(&["delivery.manifest.lost_kickoff"])
            .about("a kick-off cut after the server registered the submission but before it took the manifest: the probe finds it open, and after the grace the load is not received")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.register_only = 1);
                let provider = provider(&cx).await?;
                export(&provider, "cr");
                let hie = manifest_hie(&cx, &hfs, "mc").faketime(chrono::Utc::now()).start().await?;
                let resp = submit(&hie, "mc", json!({"manifest_url": provider.url("/cr/manifest.json")})).await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                let h = hfs.clone();
                wait_for(&cx, "a status-only probe", SETTLE, move || !h.probes().is_empty()).await?;
                let probe = hfs.probes().first().and_then(|r| r.json()).unwrap_or(Value::Null);
                cx.check(
                    "delivery.manifest.cut.probe",
                    resp.status == 202
                        && param(&probe, "submissionStatus").is_some_and(|p| p["valueCoding"]["code"] == "in-progress")
                        && param(&probe, "manifestUrl").is_none(),
                    format!("probe: {probe}"),
                )?;
                cx.check_eq("delivery.manifest.cut.still_open", load_by_id(&hie, id).await?["status"].clone(), json!("processing"))?;
                cx.clock(&hie).advance(Duration::from_secs(61))?;
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.cut.not_received",
                    done["status"] == "unreadable" && done["error"] == "the FHIR server did not receive this manifest; send it again",
                    format!("load: {done}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.empty_export")
            .caps(&["delivery.manifest.lost_kickoff"])
            .about("an unanswered kick-off whose final status lists no file is settled once a probe says the submission is completed")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(is_kickoff, Some(1), Fault::CommitThenClose);
                let provider = provider(&cx).await?;
                provider.export("empty", &[]);
                let hie = manifest_hie(&cx, &hfs, "me").start().await?;
                let resp = submit(&hie, "me", json!({"manifest_url": provider.url("/empty/manifest.json")})).await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.empty.settled",
                    resp.status == 202 && done["status"] == "done" && done["sent"] == 0 && hfs.probes().len() == 1,
                    format!("{} probe(s); load: {done}", hfs.probes().len()),
                )?;
                // Answered: an empty final status needs no probe.
                let again = submit(&hie, "me", json!({"manifest_url": provider.url("/empty/manifest.json?again")})).await?;
                let id2 = again.json()?["id"].as_i64().unwrap_or_default();
                let done2 = wait_closed(&cx, &hie, id2, SETTLE).await?;
                cx.check(
                    "delivery.manifest.empty.answered_no_probe",
                    again.status == 201 && done2["status"] == "done" && hfs.probes().len() == 1,
                    format!("{} probe(s); load: {done2}", hfs.probes().len()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.receipts")
            .caps(&["delivery.manifest.receipts"])
            .about("status pages are read in order and resumed where a busy page stopped; deletions count; warnings are not failures; errors group by their first issue with URLs cut to their origin")
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let secret_url = "http://files.example/x.ndjson?sig=secret";
                hfs.bulk(|c| {
                    c.entries_per_page = 1;
                    c.deleted = vec![("Patient".into(), 2)];
                    c.rule = Some(std::sync::Arc::new(move |v: &Value| match v["id"].as_str() {
                        Some("rc-p2") => Some(("warning".into(), "informational".into(), "p2 stored with a note".into())),
                        Some("rc-o1") => Some(("error".into(), "processing".into(), format!("cannot read {secret_url}"))),
                        _ => None,
                    }));
                });
                hfs.faults.push(
                    |r| r.method == "GET" && r.path.starts_with("/status/") && r.query_param("page").as_deref() == Some("2"),
                    Some(1),
                    Fault::StatusBody { status: 202, content_type: "application/json".into(), body: "{}".into(), headers: vec![("retry-after".into(), "1".into())] },
                );
                let provider = provider(&cx).await?;
                export(&provider, "rc");
                let hie = manifest_hie(&cx, &hfs, "mp").start().await?;
                let resp = submit(&hie, "mp", json!({"manifest_url": provider.url("/rc/manifest.json")})).await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.receipts.tally",
                    done["status"] == "done"
                        && done["sent"] == 2
                        && done["rejected"] == 1
                        && done["manifest"]["deleted"] == 2
                        && done["manifest"]["sent_by_type"] == json!({"Patient": 2}),
                    format!("load: {done}"),
                )?;
                let failures = done["failures"].to_string();
                cx.check(
                    "delivery.manifest.receipts.failure_group",
                    done["failures"].as_array().is_some_and(|f| f.len() == 1)
                        && failures.contains("cannot read")
                        && failures.contains("http://files.example")
                        && !failures.contains("sig=secret")
                        && !failures.contains("x.ndjson")
                        && !failures.contains("p2 stored"),
                    format!("failures: {failures}"),
                )?;
                let pages: Vec<String> = hfs.status_polls().iter().map(|r| r.query_param("page").unwrap_or_else(|| "1".into())).collect();
                cx.check(
                    "delivery.manifest.receipts.resumed",
                    pages.first().map(String::as_str) == Some("1")
                        && pages.iter().filter(|p| *p == "1").count() == 1
                        && pages.iter().filter(|p| *p == "2").count() == 2,
                    format!("pages read: {pages:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.count_from_file")
            .caps(&["delivery.manifest.receipts"])
            .about(
                "an output entry without count is counted from its receipt file's reference lines",
            )
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.omit_counts = true);
                let provider = provider(&cx).await?;
                export(&provider, "cf");
                let hie = manifest_hie(&cx, &hfs, "mk").start().await?;
                let resp = submit(
                    &hie,
                    "mk",
                    json!({"manifest_url": provider.url("/cf/manifest.json")}),
                )
                .await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.count_from_file.counted",
                    done["sent"] == 3 && hfs.receipt_reads().len() == 2,
                    format!(
                        "{} receipt read(s); load: {done}",
                        hfs.receipt_reads().len()
                    ),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.oversized")
            .caps(&["delivery.manifest.receipts"])
            .about(
                "a status page over 4 MiB, or a receipt line over 1 MiB, makes the load unreadable",
            )
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.oversize_status = true);
                let provider = provider(&cx).await?;
                export(&provider, "os");
                let hie = manifest_hie(&cx, &hfs, "mo").start().await?;
                let a = submit(
                    &hie,
                    "mo",
                    json!({"manifest_url": provider.url("/os/manifest.json")}),
                )
                .await?;
                let la = wait_closed(
                    &cx,
                    &hie,
                    a.json()?["id"].as_i64().unwrap_or_default(),
                    SETTLE,
                )
                .await?;
                hfs.bulk(|c| {
                    c.oversize_status = false;
                    c.oversize_line = true;
                });
                let b = submit(
                    &hie,
                    "mo",
                    json!({"manifest_url": provider.url("/os/manifest.json?b")}),
                )
                .await?;
                let lb = wait_closed(
                    &cx,
                    &hie,
                    b.json()?["id"].as_i64().unwrap_or_default(),
                    SETTLE,
                )
                .await?;
                cx.check(
                    "delivery.manifest.oversized.unreadable",
                    la["status"] == "unreadable" && lb["status"] == "unreadable",
                    format!(
                        "status page: {}; receipt line: {}",
                        la["error"], lb["error"]
                    ),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.poll_faults")
            .caps(&["delivery.manifest.backoff_alert"])
            .about("a status that keeps failing backs off and raises the delivery alert; a receipt file that fails five reads in a row makes the load unreadable")
            .slow()
            .budget(90)
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.faults.push(|r| r.method == "GET" && r.path.starts_with("/status/"), Some(5), Fault::Status(500));
                let provider = provider(&cx).await?;
                export(&provider, "pf");
                let hie = manifest_hie(&cx, &hfs, "mq").faketime(chrono::Utc::now()).start().await?;
                let resp = submit(&hie, "mq", json!({"manifest_url": provider.url("/pf/manifest.json")})).await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                // Each failure's backoff is skipped on the instance's clock.
                let clock = cx.clock(&hie);
                let h = hie.clone();
                let alert = cx
                    .wait_until("the delivery alert of mq", SETTLE, move || {
                        let h = h.clone();
                        let clock = clock.clone();
                        async move {
                            clock.advance(Duration::from_secs(20))?;
                            Ok(source_alerts(&h, "mq").await?.into_iter().find(|a| a["kind"] == "delivery"))
                        }
                    })
                    .await?;
                cx.check(
                    "delivery.manifest.poll_faults.alert",
                    alert["message"].as_str().is_some_and(|m| m.contains("after 5 attempts")),
                    format!("alert: {alert}"),
                )?;
                // The next poll waits for its backoff on the instance's
                // clock too: keep moving it, or a long backoff runs in real
                // time past the wait.
                let clock = cx.clock(&hie);
                let h = hie.clone();
                let done = cx
                    .wait_until("the manifest load closed", SETTLE, move || {
                        let (h, clock) = (h.clone(), clock.clone());
                        async move {
                            clock.advance(Duration::from_secs(20))?;
                            let l = load_by_id(&h, id).await?;
                            Ok((!matches!(l["status"].as_str(), Some("processing") | Some("unpacked") | None))
                                .then_some(l))
                        }
                    })
                    .await?;
                cx.check_eq("delivery.manifest.poll_faults.settled", done["status"].clone(), json!("done"))?;
                // The alert is cleared right after the load settles, in a
                // step of its own: the same alert, kept with its clearing.
                let h = hie.clone();
                let alert_id = alert["id"].clone();
                cx.wait_until("the delivery alert cleared", SETTLE, move || {
                    let (h, alert_id) = (h.clone(), alert_id.clone());
                    async move {
                        let alerts = source_alerts(&h, "mq").await?;
                        Ok(alerts
                            .iter()
                            .any(|a| a["id"] == alert_id && !a["cleared_at"].is_null())
                            .then_some(()))
                    }
                })
                .await?;
                cx.passed("delivery.manifest.poll_faults.recovered");
                // A receipt file that never reads whole.
                hfs.bulk(|c| c.omit_counts = true);
                hfs.faults.push(|r| r.path.starts_with("/receipts/"), Some(5), Fault::Rst);
                let again = submit(&hie, "mq", json!({"manifest_url": provider.url("/pf/manifest.json?r")})).await?;
                let id2 = again.json()?["id"].as_i64().unwrap_or_default();
                let clock = cx.clock(&hie);
                let h = hie.clone();
                let gone = cx
                    .wait_until("the load given up", SETTLE, move || {
                        let (h, clock) = (h.clone(), clock.clone());
                        async move {
                            clock.advance(Duration::from_secs(20))?;
                            let l = load_by_id(&h, id2).await?;
                            Ok((l["status"] != "processing").then_some(l))
                        }
                    })
                    .await?;
                cx.check(
                    "delivery.manifest.poll_faults.receipts_unreadable",
                    gone["status"] == "unreadable"
                        && gone["error"].as_str().is_some_and(|e| e.starts_with("the FHIR server's receipts could not be read")),
                    format!("load: {gone}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.pause")
            .caps(&["delivery.manifest.pause"])
            .about("a paused manifest source refuses new manifests and leaves its open loads unpolled until it is resumed")
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let provider = provider(&cx).await?;
                export(&provider, "ps");
                let hie = manifest_hie(&cx, &hfs, "mz").start().await?;
                let resp = submit(&hie, "mz", json!({"manifest_url": provider.url("/ps/manifest.json")})).await?;
                let id = resp.json()?["id"].as_i64().unwrap_or_default();
                let h = hfs.clone();
                wait_for(&cx, "a status poll", SETTLE, move || !h.status_polls().is_empty()).await?;
                hie.pause("mz", "verify").await?;
                let refused = submit(&hie, "mz", json!({"manifest_url": provider.url("/ps/manifest.json?2")})).await?;
                cx.check(
                    "delivery.manifest.pause.refuses",
                    refused.status == 409 && refused.json().is_ok_and(|v| v["code"] == "source_paused"),
                    format!("{}: {}", refused.status, refused.text()),
                )?;
                hfs.release();
                let polls = hfs.status_polls().len();
                let _ = hie.post_empty("/api/sources/mz/check-now").await?;
                cx.check_eq("delivery.manifest.pause.open_waits", load_by_id(&hie, id).await?["status"].clone(), json!("processing"))?;
                hie.resume("mz").await?;
                let done = wait_closed(&cx, &hie, id, SETTLE).await?;
                cx.check(
                    "delivery.manifest.pause.resumed",
                    done["status"] == "done" && hfs.status_polls().len() > polls,
                    format!("load: {done}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.validation")
            .caps(&["delivery.manifest.validation"])
            .about("a submission is refused before anything is sent: wrong media type, a bad body or manifest, too large, an unknown or non-manifest source")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(manifest_source("mv"))
                    .source(ndjson_source("plain", json!({})))
                    .start()
                    .await?;
                let raw = |bytes: Vec<u8>, ct: &str| Some(Body::Raw { bytes, content_type: Some(ct.into()) });
                let p = "/api/sources/mv/manifests";
                let mut got = Vec::new();
                let r = hie.send("POST", p, raw(b"{}".to_vec(), "text/plain"), &[]).await?;
                got.push((r.status, r.json().map(|v| v["code"].clone()).unwrap_or_default()));
                let r = submit(&hie, "mv", json!({"manifest_url": "http://a/m.json", "manifest": {}})).await?;
                got.push((r.status, r.json().map(|v| v["code"].clone()).unwrap_or_default()));
                let r = submit(&hie, "mv", json!({"manifest": {"output": "nope"}})).await?;
                got.push((r.status, r.json().map(|v| v["code"].clone()).unwrap_or_default()));
                let r = submit(&hie, "nosuch", json!({"manifest_url": "http://a/m.json"})).await?;
                got.push((r.status, Value::Null));
                let r = submit(&hie, "plain", json!({"manifest_url": "http://a/m.json"})).await?;
                got.push((r.status, r.json().map(|v| v["code"].clone()).unwrap_or_default()));
                // Last: the engine answers before it has read the whole body
                // and closes, which a client still writing may see as a broken
                // pipe instead of the answer; only that is tried again.
                let big = format!("{{\"manifest_url\": \"http://a/{}\"}}", "a".repeat((4 << 20) + 16));
                let mut answer = None;
                for _ in 0..3 {
                    if let Ok(r) = hie.send("POST", p, raw(big.clone().into_bytes(), "application/json"), &[]).await {
                        answer = Some(r);
                        break;
                    }
                }
                let r = answer.ok_or_else(|| anyhow::anyhow!("the oversized body never got an answer"))?;
                got.push((r.status, r.json().map(|v| v["code"].clone()).unwrap_or_default()));
                cx.check_eq(
                    "delivery.manifest.validation.answers",
                    got,
                    vec![
                        (415, json!("unsupported_media_type")),
                        (400, json!("invalid_body")),
                        (400, json!("invalid_manifest")),
                        (404, Value::Null),
                        (400, json!("not_a_manifest_source")),
                        (413, json!("body_too_large")),
                    ],
                )?;
                cx.check_eq("delivery.manifest.validation.nothing_sent", hfs.kickoffs().len(), 0)?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.manifest.credential_origin")
            .caps(&["delivery.manifest.credential_origin"])
            .about("the engine's token goes to the FHIR base and the status URL's origin only: receipts elsewhere, and redirects to another origin, are read without it")
            .allow(Allow::ExtraWrites)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let idp = cx.fake_idp().await?;
                hfs.bulk(|c| c.omit_counts = true);
                let provider = provider(&cx).await?;
                export(&provider, "co");
                let hie = manifest_hie(&cx, &hfs, "mt")
                    .env("HIE_FHIR_TOKEN_URL", &idp.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &idp.client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret)
                    .start()
                    .await?;
                // 1: receipts on the third origin.
                let a = submit(&hie, "mt", json!({"manifest_url": provider.url("/co/manifest.json")})).await?;
                wait_closed(&cx, &hie, a.json()?["id"].as_i64().unwrap_or_default(), SETTLE).await?;
                let foreign = hfs.receipt_reads();
                cx.check(
                    "delivery.manifest.credential_origin.foreign_receipts_anonymous",
                    !foreign.is_empty() && foreign.iter().all(|r| r.server == "hfs-receipts" && r.header("authorization").is_none()),
                    format!("receipt reads: {:?}", foreign.iter().map(|r| (&r.server, r.header("authorization").is_some())).collect::<Vec<_>>()),
                )?;
                // 2: receipts on the status origin carry it.
                hfs.bulk(|c| c.receipts_at = Origin::Status);
                let before = hfs.receipt_reads().len();
                let b = submit(&hie, "mt", json!({"manifest_url": provider.url("/co/manifest.json?b")})).await?;
                wait_closed(&cx, &hie, b.json()?["id"].as_i64().unwrap_or_default(), SETTLE).await?;
                let same: Vec<_> = hfs.receipt_reads().into_iter().skip(before).collect();
                cx.check(
                    "delivery.manifest.credential_origin.status_origin_bearer",
                    !same.is_empty() && same.iter().all(|r| r.server == "hfs-status" && r.bearer().is_some()),
                    format!("receipt reads: {:?}", same.iter().map(|r| (&r.server, r.bearer().is_some())).collect::<Vec<_>>()),
                )?;
                // 3: the status URL redirects to the third origin.
                hfs.bulk(|c| c.status_redirect = Some(Origin::Receipts));
                let polls_before = hfs.status_polls().len();
                let c = submit(&hie, "mt", json!({"manifest_url": provider.url("/co/manifest.json?c")})).await?;
                wait_closed(&cx, &hie, c.json()?["id"].as_i64().unwrap_or_default(), SETTLE).await?;
                let hops: Vec<_> = hfs.status_polls().into_iter().skip(polls_before).collect();
                cx.check(
                    "delivery.manifest.credential_origin.redirect_drops_token",
                    hops.iter().any(|r| r.server == "hfs-receipts")
                        && hops.iter().all(|r| (r.server == "hfs-receipts") == r.header("authorization").is_none()),
                    format!("status hops: {:?}", hops.iter().map(|r| (&r.server, r.header("authorization").is_some())).collect::<Vec<_>>()),
                )?;
                Ok(())
            }),
    );
}
