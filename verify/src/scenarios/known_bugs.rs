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
                let carried = reads.iter().filter(|r| r.header("authorization").is_some()).count();
                cx.check(
                    "delivery.bulk.receipts_no_bearer_foreign_origin",
                    !reads.is_empty() && reads.iter().all(|r| r.server == "hfs-receipts") && carried == 0,
                    format!("{carried} of {} receipt read(s) on the third origin carried the engine's bearer", reads.len()),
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
}
// ==== end group: runtime ====
