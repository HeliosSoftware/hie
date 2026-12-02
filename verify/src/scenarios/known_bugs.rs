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
    at, check, create_source, fhir_source, idle, listening, loads_of, mllp_source,
    on_demand, port_reaches, record_ids, settle,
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
    let _ = &r;
}
// ==== end group: delivery ====

// ==== group: runtime ====
fn runtime(r: &mut Registry) {
    let _ = &r;
}
// ==== end group: runtime ====
