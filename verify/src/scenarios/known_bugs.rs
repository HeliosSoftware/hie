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
fn sources(r: &mut Registry) {
    let _ = &r;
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
    let _ = &r;
}
// ==== end group: runtime ====
