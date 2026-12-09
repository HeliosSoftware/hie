//! The destination reachability probe: `GET {base}/metadata` while nothing
//! else reaches the FHIR server, anonymous, no redirects followed, and the
//! `destination` member of `GET /api/monitoring/status`.

use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::fakes::Fault;
use crate::fakes::hfs::FakeHfs;

const LIMIT: Duration = Duration::from_secs(20);

fn metadata_reads(hfs: &FakeHfs) -> usize {
    hfs.base
        .journal
        .count(|r| r.method == "GET" && r.path == "/metadata")
}

/// Answers every probe with `fault` (or normally with `None`) and returns the
/// destination once two probes have been answered that way.
async fn under(cx: &Ctx, hie: &Hie, hfs: &FakeHfs, fault: Option<Fault>) -> Result<Value> {
    hfs.faults.clear();
    if let Some(f) = fault {
        hfs.faults
            .push(|r| r.method == "GET" && r.path == "/metadata", None, f);
    }
    let from = metadata_reads(hfs);
    let h = hfs.clone();
    // The second probe starts only once the first one's answer is recorded.
    wait_for(cx, "two probes", LIMIT, move || {
        metadata_reads(&h) >= from + 2
    })
    .await?;
    destination_state(hie).await
}

fn view(d: &Value) -> (Value, Value) {
    (d["reachable"].clone(), d["last_error"].clone())
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.destination.probe")
            .caps(&["delivery.destination.probe"])
            .about("the idle probe reads /metadata without credentials; the destination turns unreachable on a 503 and reachable again when it answers")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let idp = cx.fake_idp().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("destination.probe_seconds", 1)
                    .env("HIE_FHIR_TOKEN_URL", &idp.token_url())
                    .env("HIE_FHIR_CLIENT_ID", &idp.client_id)
                    .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret)
                    .start()
                    .await?;
                let up = under(&cx, &hie, &hfs, None).await?;
                cx.check(
                    "delivery.destination.probe.reachable",
                    up["reachable"] == true
                        && up["since"].is_string()
                        && up["observed_at"].is_string()
                        && up["last_error"].is_null()
                        && up["consecutive_failures"] == 0,
                    format!("destination: {up}"),
                )?;
                let reads = hfs.base.journal.matching(|r| r.path == "/metadata");
                cx.check(
                    "delivery.destination.probe.anonymous",
                    !reads.is_empty() && reads.iter().all(|r| r.header("authorization").is_none()),
                    format!("{} probe(s), {} with a bearer", reads.len(), reads.iter().filter(|r| r.header("authorization").is_some()).count()),
                )?;
                let down = under(&cx, &hie, &hfs, Some(Fault::Status(503))).await?;
                cx.check(
                    "delivery.destination.probe.down",
                    down["reachable"] == false
                        && down["last_error"] == "the FHIR server answered HTTP 503"
                        && down["consecutive_failures"].as_i64().is_some_and(|n| n >= 1)
                        && down["since"] != up["since"],
                    format!("destination: {down}"),
                )?;
                let again = under(&cx, &hie, &hfs, None).await?;
                cx.check(
                    "delivery.destination.probe.up_again",
                    again["reachable"] == true && again["consecutive_failures"] == 0 && again["last_error"].is_null(),
                    format!("destination: {again}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.destination.failure_classes")
            .caps(&["delivery.destination.failure_classes"])
            .about("only 502 to 504, a lost connection or no connection mean unreachable; any other answer means reachable, and a redirect is not followed")
            .slow()
            .budget(90)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).set("destination.probe_seconds", 1).start().await?;
                let elsewhere = format!("{}/metadata", hfs.receipts.engine_url());
                let cases: Vec<(&str, Fault, (Value, Value))> = vec![
                    ("502", Fault::Status(502), (json!(false), json!("the FHIR server answered HTTP 502"))),
                    ("504", Fault::Status(504), (json!(false), json!("the FHIR server answered HTTP 504"))),
                    ("closed", Fault::Close, (json!(false), json!("the connection to the FHIR server was lost"))),
                    ("500", Fault::Status(500), (json!(true), Value::Null)),
                    ("401", Fault::Status(401), (json!(true), Value::Null)),
                    ("404", Fault::Status(404), (json!(true), Value::Null)),
                    (
                        "302",
                        Fault::StatusBody { status: 302, content_type: "text/plain".into(), body: String::new(), headers: vec![("location".into(), elsewhere)] },
                        (json!(true), Value::Null),
                    ),
                ];
                let mut got = Vec::new();
                let mut want = Vec::new();
                for (name, fault, expected) in cases {
                    let d = under(&cx, &hie, &hfs, Some(fault)).await?;
                    got.push((name, view(&d)));
                    want.push((name, expected));
                }
                cx.check_eq("delivery.destination.classes.outcomes", got, want)?;
                cx.check_eq(
                    "delivery.destination.classes.redirect_not_followed",
                    hfs.receipts.journal.count(|r| r.path == "/metadata"),
                    0,
                )?;
                let alone = cx.hie("alone").set("destination.probe_seconds", 1).start().await?;
                let h = alone.clone();
                let d = cx
                    .wait_until("no connection seen twice", LIMIT, move || {
                        let h = h.clone();
                        async move {
                            let d = destination_state(&h).await?;
                            Ok(d["consecutive_failures"].as_i64().is_some_and(|n| n >= 2).then_some(d))
                        }
                    })
                    .await?;
                cx.check_eq(
                    "delivery.destination.classes.no_connection",
                    view(&d),
                    (json!(false), json!("could not connect to the FHIR server")),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.destination.probe_off")
            .caps(&["delivery.destination.probe"])
            .about("with the probe off nothing reads /metadata and the destination is unknown until a delivery tells; a restart forgets it")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(ndjson_source("po", json!({}))).start().await?;
                let unknown = json!({"reachable": null, "since": null, "last_error": null, "consecutive_failures": 0, "observed_at": null});
                cx.check_eq("delivery.destination.off.unknown", destination_state(&hie).await?, unknown.clone())?;
                cx.drop_file(&hie, "po", "inbox/po/d.ndjson", &ndjson(&[json!({"resourceType": "Patient", "id": "o1"})])).await?;
                wait_load(&cx, &hie, "po", "d.ndjson", LIMIT).await?;
                let d = destination_state(&hie).await?;
                cx.check(
                    "delivery.destination.off.delivery_tells",
                    d["reachable"] == true && d["observed_at"].is_string() && metadata_reads(&hfs) == 0,
                    format!("destination: {d}; {} probe(s)", metadata_reads(&hfs)),
                )?;
                hie.restart().await?;
                cx.check_eq("delivery.destination.off.restart_forgets", destination_state(&hie).await?, unknown)?;
                cx.check_eq("delivery.destination.off.never_probed", metadata_reads(&hfs), 0)?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.destination.timeout")
            .caps(&["delivery.destination.failure_classes"])
            .about("a /metadata that does not answer within ten seconds is a timeout")
            .slow()
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                // Every probe hangs: a single one would leave the timeout
                // visible only until the next probe, a second or two later.
                hfs.faults.push(
                    |r| r.path == "/metadata",
                    None,
                    Fault::Hang(Duration::from_secs(12)),
                );
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("destination.probe_seconds", 1)
                    .start()
                    .await?;
                let h = hie.clone();
                let d = cx
                    .wait_until("the probe timed out", Duration::from_secs(30), move || {
                        let h = h.clone();
                        async move {
                            let d = destination_state(&h).await?;
                            Ok((d["reachable"] == false).then_some(d))
                        }
                    })
                    .await?;
                cx.check_eq(
                    "delivery.destination.timeout.sentence",
                    d["last_error"].clone(),
                    json!("the FHIR server did not answer in time"),
                )?;
                Ok(())
            }),
    );
}
