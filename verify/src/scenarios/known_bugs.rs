//! Scenario group: known_bugs. One scenario per confirmed engine bug, each
//! listed in `verify/expected_failures.toml` as a strict expected failure.
//! Each owning group keeps its scenarios in its own register function below.

#[allow(unused_imports)]
use serde_json::{Value, json};

#[allow(unused_imports)]
use crate::harness::lab_folder_source;
#[allow(unused_imports)]
use crate::registry::{Allow, Profile, Registry};
#[allow(unused_imports)]
use crate::scn;

pub fn register(r: &mut Registry) {
    sources(r);
    delivery(r);
    runtime(r);
    events(r);
    // scaffold: new scenarios go above this line
}

// ==== group: sources ====
use crate::fakes::mllp;
use crate::fakes::source_fhir::SourceAuth;
use crate::scenarios::sources::{
    at, check, create_source, fhir_source, idle, listening, loads_of, mllp_source, on_demand,
    port_reaches, record_ids, settle,
};

fn sources(r: &mut Registry) {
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
                    port_reaches(port, false, std::time::Duration::from_secs(5)).await,
                    format!("127.0.0.1:{port} still accepts connections after the source was deleted"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("sources.fhir_server.equal_timestamp_cut")
            .caps(&["sources.fhir_server.pull"])
            .about("resources sharing one lastUpdated across a max_pages cut all arrive in later passes")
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
                for id in ["tie1", "tie2", "tie3"] {
                    f.add("Patient", id, &at(1));
                }
                settle(&cx, &hie, "pull", 1).await?;
                // Two more passes: enough for the third resource, a page later.
                check(&cx, &hie, "pull").await?;
                check(&cx, &hie, "pull").await?;
                settle(&cx, &hie, "pull", 1).await?;
                let mut got = Vec::new();
                for l in loads_of(&hie, "pull").await? {
                    got.extend(record_ids(&hie, &l).await?);
                }
                got.sort();
                got.dedup();
                cx.check_eq(
                    "sources.fhir_server.tied_all_arrive",
                    got,
                    vec!["tie1".to_string(), "tie2".to_string(), "tie3".to_string()],
                )?;
                Ok(())
            }),
    );
}
// ==== end group: sources ====

// ==== group: delivery ====
fn delivery(r: &mut Registry) {
    use super::delivery::{ndjson, ndjson_source, wait_load};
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
                let load = wait_load(&cx, &hie, "co", "d.ndjson", std::time::Duration::from_secs(25)).await?;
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

    // bulk-submission-id-by-name: the source_objects submissionId is derived
    // from the file names, not their content (src/pipeline.rs:1146), so a new
    // drop under an earlier name reuses a completed submission's id.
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
                cx.wait_loads_settled(&hie, "sn", 1, std::time::Duration::from_secs(25))
                    .await?;
                let second = ndjson(&[json!({"resourceType": "Patient", "id": "sn2"})]);
                cx.drop_file(&hie, "sn", "inbox/sn/d.ndjson", &second).await?;
                hie.check_now("sn").await?;
                let loads = cx
                    .wait_loads_settled(&hie, "sn", 2, std::time::Duration::from_secs(25))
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
// ==== end group: delivery ====

// ==== group: runtime ====
fn runtime(r: &mut Registry) {
    // production-store-selection: a released binary configured with a SQLite
    // file opens a PostgreSQL schema instead whenever HIE_TEST_DATABASE_URL is
    // set (src/db.rs:1484-1505). The only scenario that sets that variable; it
    // points at this run's own throwaway database, dropped with it.
    r.add(
        scn!("ingest.store_selection.test_url_ignored")
            .caps(&["ingest.store_selection"])
            .about("a binary configured with a SQLite file keeps it when HIE_TEST_DATABASE_URL is set")
            .profiles(&[Profile::Postgres])
            .run(|cx| async move {
                use crate::scenarios::ingest::{rows, rt_source};
                let throwaway = cx
                    .pg_url()
                    .ok_or_else(|| anyhow::anyhow!("the postgres profile gives a database"))?;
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
                cx.wait_loads_settled(&hie, "sel", 1, std::time::Duration::from_secs(20))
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
                        "SELECT table_schema, table_name FROM information_schema.tables                          WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
                        &[],
                    )
                    .await?;
                cx.check_eq("ingest.store_selection.no_test_schema", schemas.len(), 0)?;
                Ok(())
            }),
    );

    // clean-stop-lease: a clean stop returns from main without the runners
    // seeing themselves stopped (src/main.rs:147-151), and only a stopping
    // runner releases its lease (src/pipeline.rs:507-512).
    r.add(
        scn!("lifecycle.lease.clean_stop_releases")
            .caps(&["lifecycle.lease"])
            .about("a clean stop releases the lease at once: the standby takes the source without waiting for it to lapse")
            .multi_instance()
            .budget(60)
            .run(|cx| async move {
                use crate::scenarios::ingest::rt_source;
                let hfs = cx.fake_hfs().await?;
                let a = cx.hie("a").hfs(&hfs).source(rt_source("cs", "runtime_modes")).start().await?;
                holder(&cx, &a, "cs", true, 20).await?;
                let b = cx.hie("b").hfs(&hfs).same_dir_as(&a).start().await?;
                holder(&cx, &b, "cs", false, 20).await?;
                let stop = a.stop().await?;
                cx.check("lifecycle.lease.clean_stop", stop.clean, format!("{stop:?}"))?;
                // Well inside the lease's lifetime: only a release lets b in.
                let taken = holder(&cx, &b, "cs", true, 10).await;
                let seen = b.get_json("/api/sources/cs").await?;
                cx.check(
                    "lifecycle.lease.released_on_clean_stop",
                    taken.is_ok(),
                    format!("10 s after a's clean stop, b sees the lease as {}", seen["lease"]),
                )?;
                Ok(())
            }),
    );
}

/// Waits up to `secs` for `hie` to report itself the holder (`mine`) or a
/// standby of `source`.
async fn holder(
    cx: &crate::harness::Ctx,
    hie: &crate::instance::Hie,
    source: &str,
    mine: bool,
    secs: u64,
) -> anyhow::Result<Value> {
    let h = hie.clone();
    let path = format!("/api/sources/{source}");
    cx.wait_until(
        &format!("{} holder={mine} of {source}", hie.name()),
        std::time::Duration::from_secs(secs),
        move || {
            let (h, path) = (h.clone(), path.clone());
            async move {
                let s = h.get_json(&path).await?;
                let ok = if mine {
                    s["lease"]["mine"] == true
                } else {
                    s["lease"]["mine"] == false && s["lease"]["owner"].is_string()
                };
                Ok(ok.then_some(s))
            }
        },
    )
    .await
}
// ==== end group: runtime ====

// ==== group: alerts-events ====
fn events(r: &mut Registry) {
    // invalid-query-echo: an unknown kind is refused with a sentence that
    // repeats it (src/api.rs:1484-1490), where docs/api.md says the sentence
    // never repeats what was sent.
    r.add(
        scn!("events.walk.unknown_kind_not_echoed")
            .caps(&["events.walk"])
            .about("/api/events refuses an unknown kind with 400 invalid_query, and the sentence does not repeat the value sent")
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let sent = "hv-marker-9d41";
                let r = hie.get(&format!("/api/events?kind={sent}")).await?;
                let v = r.json().unwrap_or(Value::Null);
                cx.check(
                    "events.walk.unknown_kind_refused",
                    r.status == 400 && v["code"] == "invalid_query" && v["field"] == "kind",
                    format!("answered {} {v}", r.status),
                )?;
                cx.check(
                    "events.walk.refusal_not_echoed",
                    !r.text().contains(sent),
                    format!("the refusal repeats the value sent: {}", r.text()),
                )?;
                Ok(())
            }),
    );
}
// ==== end group: alerts-events ====
