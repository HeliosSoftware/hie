//! Scenario group: delivery. REST batches, refusals and replay, both bulk
//! paths, settlement, stamping, the destination probe.

use std::time::Duration;

#[allow(unused_imports)]
use serde_json::{Value, json};

#[allow(unused_imports)]
use crate::harness::lab_folder_source;
#[allow(unused_imports)]
use crate::registry::{Allow, Profile, Registry};
#[allow(unused_imports)]
use crate::scn;

pub fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.rest.folder_csv")
            .caps(&["delivery.rest.batch"])
            .about("a lab CSV dropped in a folder reaches HFS as one batch of conditional PUTs")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv)
                    .await?;
                hie.check_now("lab").await?;
                let loads = cx
                    .wait_loads_settled(&hie, "lab", 1, Duration::from_secs(20))
                    .await?;
                let load = &loads[0];
                cx.check_eq(
                    "delivery.rest.load_done",
                    load["status"].as_str(),
                    Some("done"),
                )?;
                cx.check_eq(
                    "delivery.rest.all_sent",
                    (load["sent"].as_i64(), load["rejected"].as_i64()),
                    (Some(3), Some(0)),
                )?;
                let batches = hfs.batches();
                cx.check_eq("delivery.rest.one_batch", batches.len(), 1)?;
                let entries = hfs.batch_entries();
                cx.check(
                    "delivery.rest.put_entries",
                    entries.len() == 3 && entries.iter().all(|e| e["request"]["method"] == "PUT"),
                    format!("entries: {entries:?}"),
                )?;
                cx.check_eq("delivery.rest.ledger", hfs.ledger_len(), 3)?;
                cx.golden(
                    "batch_requests",
                    Value::Array(entries.iter().map(|e| e["request"].clone()).collect()),
                );
                Ok(())
            }),
    );
    // scaffold: new scenarios go above this line
}
