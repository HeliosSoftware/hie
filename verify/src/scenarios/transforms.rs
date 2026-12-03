//! Scenario group: transforms. What a transform may return and the four
//! bundled transforms on synthetic data; rejections from the transform step;
//! the worker's limits (a deadline, memory, file size, open files, a crash),
//! each ending only its own record and starting a fresh worker; startup
//! failures that keep records waiting and recover; a save while a record is in
//! flight; `/try`; the clean environment, `-I` isolation, standard output that
//! cannot reach the protocol, the process group; and the terminology helpers
//! against `FakeHts`.

use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::fakes::hts::FakeHts;
use crate::harness::Ctx;
use crate::instance::Hie;
#[allow(unused_imports)]
use crate::registry::{Allow, Profile, Registry};
use crate::scenarios::ingest::{
    events, fixture_sha, json_of, records, rows, rt_source, sha256_hex, wait_path,
};
use crate::scn;

const T: Duration = Duration::from_secs(20);
const LOINC: &str = "http://loinc.org";
const LOCAL: &str = "urn:helios:hie:lab-results:local-codes";

pub fn register(r: &mut Registry) {
    shapes(r);
    bundled(r);
    limits(r);
    startup(r);
    in_flight(r);
    tries(r);
    environment(r);
    terminology(r);
    // scaffold: new scenarios go above this line
}

// ---- what a transform returns -------------------------------------------------

fn shapes(r: &mut Registry) {
    r.add(
        scn!("transforms.shapes.return_kinds")
            .caps(&["transforms.return_shapes"])
            .about("a dict is one resource, a list is several, None and [] are filtered rows; errors keep their kind and message")
            .smoke()
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("shape", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[
                    ("one", "ok", "v"),
                    ("two", "many", ""),
                    ("none", "filtered", ""),
                    ("empty", "empty", ""),
                    ("dat", "data", "7"),
                    ("noid", "noident", ""),
                    ("badid", "badident", ""),
                    ("boom", "raise", ""),
                ]);
                cx.drop_file(&hie, "shape", "inbox/shape/s.csv", &csv).await?;
                hie.check_now("shape").await?;
                let loads = cx.wait_loads_settled(&hie, "shape", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let by = |k: &str| by_key(&recs, k);
                cx.check_eq(
                    "transforms.shapes.dict_one",
                    json_of(&by("one")["resources"]).as_array().map(Vec::len),
                    Some(1),
                )?;
                cx.check_eq(
                    "transforms.shapes.list_many",
                    json_of(&by("two")["resources"])
                        .as_array()
                        .map(|a| a.iter().map(|r| r["identifier"][0]["value"].clone()).collect::<Vec<_>>()),
                    Some(vec![json!("two"), json!("two-b")]),
                )?;
                cx.check(
                    "transforms.shapes.none_and_empty_filtered",
                    ["none", "empty"].iter().all(|k| {
                        by(k)["status"] == "rejected"
                            && by(k)["error_kind"] == "filtered"
                            && by(k)["error"] == "transform returned no resources"
                    }),
                    format!("records: {:?}", (by("none"), by("empty"))),
                )?;
                cx.check_eq(
                    "transforms.errors.data_error",
                    (by("dat")["error_kind"].clone(), by("dat")["error"].clone()),
                    (json!("data"), json!("value '7' is not acceptable")),
                )?;
                let noid = by("noid")["error"].as_str().unwrap_or_default().to_string();
                let badid = by("badid")["error"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "transforms.errors.missing_identity",
                    by("noid")["error_kind"] == "validation"
                        && noid.contains("Observation has neither id nor identifier")
                        && by("badid")["error_kind"] == "validation"
                        && badid.contains("identifier[0] needs both system and value"),
                    format!("noident: {noid:?}; badident: {badid:?}"),
                )?;
                let boom = by("boom")["error"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "transforms.errors.traceback_tail",
                    by("boom")["error_kind"] == "transform"
                        && boom.starts_with("ValueError: exploded on boom")
                        && boom.contains("Traceback")
                        && boom.contains("runtime_modes.py")
                        && boom.contains("in transform"),
                    format!("error: {boom:?}"),
                )?;
                cx.check_eq("transforms.shapes.delivered", hfs.ledger_len(), 3)?;
                Ok(())
            }),
    );
}

// ---- the bundled transforms ---------------------------------------------------

fn bundled(r: &mut Registry) {
    r.add(
        scn!("transforms.bundled.synthetic")
            .caps(&["transforms.bundled"])
            .about("lab_results, fhir_passthrough and hl7_adt_patient through sources, sql_lab_results through /try, on synthetic data")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let labs = json!({
                    "id": "labs", "name": "Labs",
                    "source": {"type": "folder", "path": "inbox/labs", "pattern": "*.csv", "poll_seconds": 1, "min_file_age_ms": 0},
                    "format": "csv", "transform": "transforms/lab_results.py",
                    "delivery": {"batch_size": 100, "initial_backoff_ms": 100}
                });
                let fhir = json!({
                    "id": "fhir", "name": "FHIR files",
                    "source": {"type": "folder", "path": "inbox/fhir", "pattern": "*.ndjson", "poll_seconds": 1, "min_file_age_ms": 0},
                    "format": "ndjson", "transform": "transforms/fhir_passthrough.py",
                    "delivery": {"batch_size": 100, "initial_backoff_ms": 100}
                });
                let adt = json!({
                    "id": "adtf", "name": "ADT files",
                    "source": {"type": "folder", "path": "inbox/adtf", "pattern": "*.hl7", "poll_seconds": 1, "min_file_age_ms": 0},
                    "format": "hl7v2", "transform": "transforms/hl7_adt_patient.py",
                    "delivery": {"batch_size": 100, "initial_backoff_ms": 100}
                });
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(labs)
                    .source(fhir)
                    .source(adt)
                    .start()
                    .await?;
                let mut csv = cx.repo_file("examples/data/labs.csv")?;
                csv.extend_from_slice(b"Patient/3,GLU,,101,mg/dL,2026-10-15\nPatient/3,2345-7,,90,furlongs,2026-10-15\nPatient/3,2345-7,,90,mg/dL,15/10/2026\nP3,2345-7,,90,mg/dL,2026-10-15\nPatient/3,ZZZ,,1,mg/dL,2026-10-15\n");
                cx.drop_file(&hie, "labs", "inbox/labs/labs.csv", &csv).await?;
                let ndjson = concat!(
                    "{\"resourceType\":\"Patient\",\"id\":\"hv-p1\",\"name\":[{\"family\":\"Synthetic\"}]}\n",
                    "{\"resourceType\":\"Observation\",\"identifier\":[{\"system\":\"urn:hv:obs\",\"value\":\"o1\"}],\"status\":\"final\",\"code\":{\"text\":\"x\"}}\n",
                    "{\"resourceType\":\"Observation\",\"status\":\"final\"}\n",
                    "{\"resourceType\":\"Bundle\",\"type\":\"collection\"}\n",
                    "{\"name\":\"no type\"}\n"
                );
                cx.drop_file(&hie, "fhir", "inbox/fhir/f.ndjson", ndjson.as_bytes()).await?;
                let hl7 = concat!(
                    "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120000||ADT^A01|HV1|P|2.5.1\r",
                    "PID|1||HV-MRN-7^^^NORTH^MR||Roe^Rich||19700202|M\r",
                    "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120100||ADT^A08|HV2|P|2.5.1\r",
                    "PID|1||HV-MRN-8^^^NORTH^MR||Poe^Pat||19900303|F\r",
                    "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120200||ORU^R01|HV3|P|2.5.1\r",
                    "PID|1||HV-MRN-9^^^NORTH^MR||Moe^Max||19900303|M\r"
                );
                cx.drop_file(&hie, "adtf", "inbox/adtf/a.hl7", hl7.as_bytes()).await?;
                for s in ["labs", "fhir", "adtf"] {
                    hie.check_now(s).await?;
                }
                let l = cx.wait_loads_settled(&hie, "labs", 1, T).await?;
                cx.check_subset(
                    "transforms.bundled.lab_counts",
                    &l[0],
                    &json!({"records": 8, "sent": 4, "rejected": 4}),
                )?;
                let id = l[0]["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let errs: Vec<Value> = recs.iter().filter(|r| r["status"] == "rejected").map(|r| r["error"].clone()).collect();
                cx.check_eq(
                    "transforms.bundled.lab_rejections",
                    errs,
                    vec![
                        json!("unit 'furlongs' has no UCUM mapping"),
                        json!("date '15/10/2026' is not YYYY-MM-DD"),
                        json!("patient 'P3' is not a Patient reference"),
                        json!("test code 'ZZZ' is neither LOINC nor in the local code table"),
                    ],
                )?;
                let glu = hfs
                    .resource(&observation_key(&hfs, "urn:helios:hie:lab-results", "Patient/3|2345-7|2026-10-15"))
                    .unwrap_or(Value::Null);
                cx.check_subset(
                    "transforms.bundled.lab_local_code",
                    &glu,
                    &json!({"code": {"coding": [{"system": LOINC, "code": "2345-7", "display": "Glucose [Mass/volume] in Serum or Plasma"}]},
                            "subject": {"reference": "Patient/3"}, "valueQuantity": {"value": 101, "unit": "mg/dL"}}),
                )?;
                let f = cx.wait_loads_settled(&hie, "fhir", 1, T).await?;
                cx.check_subset(
                    "transforms.bundled.passthrough_counts",
                    &f[0],
                    &json!({"records": 5, "sent": 2, "rejected": 3}),
                )?;
                cx.check(
                    "transforms.bundled.passthrough_by_id",
                    hfs.resource("Patient/hv-p1").is_some_and(|p| p["name"][0]["family"] == "Synthetic"),
                    "Patient/hv-p1 was not written by id",
                )?;
                let a = cx.wait_loads_settled(&hie, "adtf", 1, T).await?;
                cx.check_subset(
                    "transforms.bundled.adt_counts",
                    &a[0],
                    &json!({"records": 3, "sent": 2, "rejected": 1}),
                )?;
                let patients: Vec<String> = hfs
                    .ledger()
                    .values()
                    .filter(|s| s.resource["resourceType"] == "Patient" && s.resource["identifier"].is_array())
                    .filter_map(|s| s.resource["identifier"][0]["value"].as_str().map(str::to_string))
                    .collect();
                cx.check_eq(
                    "transforms.bundled.adt_patients",
                    { let mut p = patients; p.sort(); p },
                    vec!["HV-MRN-7".to_string(), "HV-MRN-8".to_string()],
                )?;
                let tried = hie
                    .post(
                        "/api/transforms/sql_lab_results/try",
                        json!({"records": [
                            {"id": 41, "patient": "1001", "code": "2345-7", "display": "Glucose", "value": 98.5, "unit": "mg/dL", "taken_at": "2026-10-15T08:00:00Z"},
                            {"id": 42, "patient": "1002", "code": "2345-7", "value": "high", "unit": "mg/dL", "taken_at": "2026-10-15T08:00:00Z"}
                        ]}),
                    )
                    .await?
                    .ok_json(200)?;
                let res = tried["results"].as_array().cloned().unwrap_or_default();
                cx.check(
                    "transforms.bundled.sql_lab",
                    res.len() == 2
                        && res[0]["resources"][0]["id"] == "lab-41"
                        && res[0]["resources"][0]["valueQuantity"]["value"] == 98.5
                        && res[1]["error"]["kind"] == "data"
                        && res[1]["error"]["message"] == "value 'high' is not a number",
                    format!("results: {res:?}"),
                )?;
                Ok(())
            }),
    );
}

// ---- the worker's limits ------------------------------------------------------

fn limits(r: &mut Registry) {
    r.add(
        scn!("transforms.limits.deadline_and_group")
            .caps(&["transforms.deadline"])
            .about("a record past request_seconds is rejected alone, not retried, its worker and the worker's children killed, a fresh worker for the next")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("worker.request_seconds", 1)
                    .source(rt_source("dl", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[
                    ("p1", "pid", ""),
                    ("c1", "child", "600"),
                    ("slow", "sleep", "30"),
                    ("p2", "pid", ""),
                ]);
                cx.drop_file(&hie, "dl", "inbox/dl/d.csv", &csv).await?;
                hie.check_now("dl").await?;
                let loads = cx.wait_loads_settled(&hie, "dl", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let slow = by_key(&recs, "slow");
                let msg = slow["error"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "transforms.limits.deadline_rejected",
                    slow["error_kind"] == "transform"
                        && msg.contains("the transform did not answer within 1 s")
                        && msg.contains("its worker was restarted"),
                    format!("record: {slow}"),
                )?;
                cx.check_subset(
                    "transforms.limits.only_that_record",
                    &loads[0],
                    &json!({"records": 4, "sent": 3, "rejected": 1}),
                )?;
                let (p1, p2) = (value_of(&by_key(&recs, "p1")), value_of(&by_key(&recs, "p2")));
                cx.check(
                    "transforms.limits.fresh_worker",
                    !p1.is_empty() && !p2.is_empty() && p1 != p2,
                    format!("worker pids before and after: {p1:?}, {p2:?}"),
                )?;
                let child: i32 = value_of(&by_key(&recs, "c1")).parse().unwrap_or(0);
                // Without a recorded child the check below would pass vacuously.
                cx.check(
                    "transforms.limits.child_recorded",
                    child > 0,
                    format!("the fixture recorded no child pid: {:?}", by_key(&recs, "c1")),
                )?;
                cx.wait_until("the worker's child to be gone", T, move || async move {
                    Ok((!pid_alive(child)).then_some(()))
                })
                .await?;
                cx.passed("transforms.limits.group_killed");
                pass_and_wait(&cx, &hie, "dl").await?;
                let again = hie.get_json(&format!("/api/records/{}", slow["id"])).await?;
                cx.check_subset(
                    "transforms.limits.not_retried",
                    &again,
                    &json!({"status": "rejected", "attempts": slow["attempts"]}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.limits.memory_file_fds")
            .caps(&["transforms.limits"])
            .about("memory, file-size and open-file limits each end only their record; the rows after them are delivered")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("worker.memory_mib", 512)
                    .set("worker.file_mib", 1)
                    .set("worker.open_files", 64)
                    .source(rt_source("lim", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[
                    ("m", "memory", "2048"),
                    ("m-after", "pid", ""),
                    ("f", "file", "4"),
                    ("f-after", "pid", ""),
                    ("d", "fds", "1000"),
                    ("d-after", "pid", ""),
                ]);
                cx.drop_file(&hie, "lim", "inbox/lim/l.csv", &csv).await?;
                hie.check_now("lim").await?;
                let loads = cx.wait_loads_settled(&hie, "lim", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let err = |k: &str| by_key(&recs, k)["error"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "transforms.limits.memory",
                    err("m").contains("the transform exceeded its memory limit (512 MiB)")
                        && err("m").contains("its worker was restarted"),
                    format!("memory row: {:?}", err("m")),
                )?;
                cx.check(
                    "transforms.limits.file_size",
                    err("f").contains("the transform wrote a file past its size limit (1 MiB)"),
                    format!("file row: {:?}", err("f")),
                )?;
                cx.check(
                    "transforms.limits.open_files",
                    by_key(&recs, "d")["error_kind"] == "transform" && err("d").contains("Too many open files"),
                    format!("fds row: {:?}", err("d")),
                )?;
                cx.check_subset(
                    "transforms.limits.rest_delivered",
                    &loads[0],
                    &json!({"records": 6, "sent": 3, "rejected": 3}),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.limits.crashes")
            .caps(&["transforms.crash"])
            .about("a worker that exits, is killed or writes no reply rejects only its record; the next record gets a fresh worker")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("cr", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[
                    ("p0", "pid", ""),
                    ("x", "exit", "3"),
                    ("p1", "pid", ""),
                    ("k", "kill", ""),
                    ("p2", "pid", ""),
                    ("i", "invalid", ""),
                    ("p3", "pid", ""),
                ]);
                cx.drop_file(&hie, "cr", "inbox/cr/c.csv", &csv).await?;
                hie.check_now("cr").await?;
                let loads = cx.wait_loads_settled(&hie, "cr", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                let recs = records(&hie, id).await?;
                let err = |k: &str| by_key(&recs, k)["error"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "transforms.crash.messages",
                    err("x").contains("the transform's process exited with code 3")
                        && err("k").contains("killed by signal 9")
                        && err("i").contains("TypeError")
                        && ["x", "k", "i"].iter().all(|k| by_key(&recs, k)["error_kind"] == "transform"),
                    format!("errors: {:?}", (err("x"), err("k"), err("i"))),
                )?;
                let pids: Vec<String> = ["p0", "p1", "p2", "p3"].iter().map(|k| value_of(&by_key(&recs, k))).collect();
                let mut uniq = pids.clone();
                uniq.sort();
                uniq.dedup();
                cx.check(
                    "transforms.crash.fresh_workers",
                    uniq.len() == 4 && pids.iter().all(|p| !p.is_empty()),
                    format!("worker pids: {pids:?}"),
                )?;
                cx.check_subset(
                    "transforms.crash.only_those",
                    &loads[0],
                    &json!({"records": 7, "sent": 4, "rejected": 3}),
                )?;
                Ok(())
            }),
    );
}

// ---- a worker that cannot start ------------------------------------------------

fn startup(r: &mut Registry) {
    r.add(
        scn!("transforms.startup.missing_interpreter")
            .caps(&["transforms.startup"])
            .about("a missing interpreter keeps records received and logged; once it exists they are done")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("python", "bin/hv-python3")
                    .source(rt_source("py", "runtime_modes"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "py", "inbox/py/p.csv", &rows(&[("a", "ok", ""), ("b", "ok", "")]))
                    .await?;
                hie.check_now("py").await?;
                cx.wait_log(&hie, "transform unavailable, will retry", T).await?;
                let waiting = hie.get_json("/api/records?source=py&status=received").await?;
                cx.check_eq(
                    "transforms.startup.records_wait",
                    waiting["records"].as_array().map(Vec::len),
                    Some(2),
                )?;
                let python = which("python3").context("python3 on PATH")?;
                std::fs::create_dir_all(hie.path("bin"))?;
                std::os::unix::fs::symlink(&python, hie.path("bin/hv-python3"))?;
                hie.check_now("py").await?;
                let loads = cx.wait_loads_settled(&hie, "py", 1, T).await?;
                let l = super::ingest::wait_load(
                    &cx,
                    &hie,
                    loads[0]["id"].as_i64().unwrap_or(0),
                    "the records to be sent",
                    |l| l["sent"] == 2,
                )
                .await?;
                cx.check_subset("transforms.startup.recovered", &l, &json!({"sent": 2, "rejected": 0}))?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.startup.import_error_then_fix")
            .caps(&["transforms.startup_import"])
            .about("a transform that cannot be imported keeps its records received; saving a fixed one sends them")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("imp", "runtime_import_error"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "imp", "inbox/imp/i.csv", &rows(&[("a", "ok", "")])).await?;
                hie.check_now("imp").await?;
                cx.wait_log(&hie, "hv_module_that_does_not_exist", T).await?;
                let rec = hie.get_json("/api/records?source=imp").await?;
                cx.check(
                    "transforms.startup.import_waits",
                    rec["records"].as_array().is_some_and(|a| a.len() == 1 && a[0]["status"] == "received"),
                    format!("records: {rec}"),
                )?;
                let fixed = cx.fixture_str("transforms/runtime_modes.py")?;
                hie.put("/api/transforms/runtime_import_error", json!({"code": fixed}))
                    .await?
                    .ok_json(200)?;
                let hfs2 = hfs.clone();
                cx.wait_until("the record delivered after the fix", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((hfs.ledger_len() == 1).then_some(())) }
                })
                .await?;
                cx.passed("transforms.startup.import_recovered");
                cx.wait_loads_settled(&hie, "imp", 1, T).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.startup.tampered_launcher")
            .caps(&["transforms.startup_pin"])
            .about("a limits.py that does not match its pin starts no worker; put back, the records are done")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let rt = cx.root().join("runtime-copy");
                let bundle = cx
                    .env()
                    .target
                    .bundle()
                    .context("a binary target has a bundle")?
                    .join("hie_runtime");
                std::fs::create_dir_all(&rt)?;
                for f in ["hie.py", "limits.py", "limits.pin", "worker.py"] {
                    std::fs::copy(bundle.join(f), rt.join(f))?;
                }
                let good = std::fs::read(rt.join("limits.py"))?;
                let mut bad = good.clone();
                bad.extend_from_slice(b"\n# changed\n");
                std::fs::write(rt.join("limits.py"), &bad)?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HIE_RUNTIME_DIR", &rt.display().to_string())
                    .source(rt_source("pin", "runtime_modes"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "pin", "inbox/pin/p.csv", &rows(&[("a", "ok", "")])).await?;
                hie.check_now("pin").await?;
                cx.wait_log(&hie, "does not match the pinned", T).await?;
                let rec = hie.get_json("/api/records?source=pin").await?;
                cx.check(
                    "transforms.startup.pin_refused",
                    rec["records"].as_array().is_some_and(|a| a.len() == 1 && a[0]["status"] == "received")
                        && hfs.ledger_len() == 0,
                    format!("records: {rec}"),
                )?;
                std::fs::write(rt.join("limits.py"), &good)?;
                hie.check_now("pin").await?;
                let hfs2 = hfs.clone();
                cx.wait_until("the record delivered once limits.py is back", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((hfs.ledger_len() == 1).then_some(())) }
                })
                .await?;
                cx.passed("transforms.startup.pin_recovered");
                cx.wait_loads_settled(&hie, "pin", 1, T).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.startup.handshake_deadline")
            .caps(&["transforms.startup_deadline"])
            .about("a worker not ready within startup_seconds keeps its records received; a faster import sends them")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("worker.startup_seconds", 1)
                    .source(rt_source("hs", "runtime_slow_import"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "hs", "inbox/hs/h.csv", &rows(&[("a", "ok", "")])).await?;
                hie.check_now("hs").await?;
                cx.wait_log(&hie, "transform unavailable, will retry", T).await?;
                let why: Vec<String> = hie
                    .log()
                    .snapshot()
                    .into_iter()
                    .filter(|l| l.contains("transform unavailable"))
                    .take(3)
                    .collect();
                cx.check(
                    "transforms.startup.handshake_reason",
                    why.iter().any(|l| l.contains("was not ready within 1 s")),
                    format!("startup failures logged: {why:?}"),
                )?;
                let rec = hie.get_json("/api/records?source=hs").await?;
                cx.check(
                    "transforms.startup.handshake_waits",
                    rec["records"].as_array().is_some_and(|a| a.len() == 1 && a[0]["status"] == "received"),
                    format!("records: {rec}"),
                )?;
                let fixed = cx.fixture_str("transforms/runtime_modes.py")?;
                hie.put("/api/transforms/runtime_slow_import", json!({"code": fixed}))
                    .await?
                    .ok_json(200)?;
                let hfs2 = hfs.clone();
                cx.wait_until("the record delivered after a fast import", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((hfs.ledger_len() == 1).then_some(())) }
                })
                .await?;
                cx.passed("transforms.startup.handshake_recovered");
                cx.wait_loads_settled(&hie, "hs", 1, T).await?;
                Ok(())
            }),
    );
}

// ---- a save while a record is in flight ------------------------------------------

fn in_flight(r: &mut Registry) {
    r.add(
        scn!("transforms.save.in_flight")
            .caps(&["transforms.save_in_flight"])
            .about("saving a transform while a record runs: that record keeps the code it ran with, the next runs the new code")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .file("transforms/hv_live.py", cx.fixture("transforms/runtime_modes.py")?)
                    .source(rt_source("live", "hv_live"))
                    .start()
                    .await?;
                let barrier = cx.root().join("barrier");
                let csv = rows(&[
                    ("b1", "barrier", &barrier.display().to_string()),
                    ("b2", "pid", ""),
                ]);
                cx.drop_file(&hie, "live", "inbox/live/l.csv", &csv).await?;
                hie.check_now("live").await?;
                let started = std::path::PathBuf::from(format!("{}.started", barrier.display()));
                wait_path(&cx, &started, T).await?;
                let v1 = fixture_sha(&cx, "transforms/runtime_modes.py")?;
                let v2_code = format!("{}\n# saved while b1 ran\n", cx.fixture_str("transforms/runtime_modes.py")?);
                let v2 = sha256_hex(v2_code.as_bytes());
                cx.alias(&v1, "<SHA256:v1>");
                cx.alias(&v2, "<SHA256:v2>");
                hie.put("/api/transforms/hv_live", json!({"code": v2_code}))
                    .await?
                    .ok_json(200)?;
                std::fs::write(&barrier, b"open")?;
                let loads = cx.wait_loads_settled(&hie, "live", 1, T).await?;
                let id = loads[0]["id"].as_i64().context("load id")?;
                super::ingest::wait_load(&cx, &hie, id, "both rows sent", |l| l["sent"] == 2).await?;
                let recs = records(&hie, id).await?;
                cx.check_eq(
                    "transforms.save.codes",
                    (
                        by_key(&recs, "b1")["transform_sha256"].clone(),
                        by_key(&recs, "b2")["transform_sha256"].clone(),
                    ),
                    (json!(v1), json!(v2)),
                )?;
                let runs = std::fs::read_to_string(&started).unwrap_or_default();
                cx.check_eq("transforms.save.ran_once", runs.lines().count(), 1)?;
                Ok(())
            }),
    );
}

// ---- /try ------------------------------------------------------------------

fn tries(r: &mut Registry) {
    r.add(
        scn!("transforms.try.results")
            .caps(&["transforms.try"])
            .about("/try answers per record without a load, a delivery, an event or a tag; refuses over 100 records and an unknown transform")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("delivery.stamp_source", true)
                    .source(rt_source("tr", "runtime_modes"))
                    .start()
                    .await?;
                let recs = json!([
                    {"key": "t1", "mode": "ok", "value": "v"},
                    {"key": "t2", "mode": "data", "value": "q"},
                    {"key": "t3", "mode": "noident"},
                    {"key": "t4", "mode": "filtered"},
                    {"key": "t5", "mode": "raise"},
                    {"key": "t6", "mode": "many"}
                ]);
                let ans = hie
                    .post("/api/transforms/runtime_modes/try", json!({"records": recs}))
                    .await?
                    .ok_json(200)?;
                let res = ans["results"].as_array().cloned().unwrap_or_default();
                cx.check_eq("transforms.try.name", ans["name"].clone(), json!("runtime_modes"))?;
                cx.check(
                    "transforms.try.per_record",
                    res.len() == 6
                        && res[0]["record"] == recs[0]
                        && res[0]["resources"][0]["valueString"] == "v"
                        && res[0]["error"].is_null()
                        && res[1]["error"] == json!({"kind": "data", "message": "value 'q' is not acceptable"})
                        && res[2]["error"]["kind"] == "validation"
                        && res[2]["resources"].is_array()
                        && res[3]["resources"] == json!([])
                        && res[4]["error"]["kind"] == "transform"
                        && res[5]["resources"].as_array().map(Vec::len) == Some(2),
                    format!("results: {res:?}"),
                )?;
                cx.check(
                    "transforms.try.no_tag",
                    res[0]["resources"][0]["meta"].is_null(),
                    format!("a tried resource carries meta: {}", res[0]["resources"][0]),
                )?;
                let many: Vec<Value> = (0..101).map(|i| json!({"key": format!("k{i}"), "mode": "ok"})).collect();
                let over = hie
                    .post("/api/transforms/runtime_modes/try", json!({"records": many}))
                    .await?;
                cx.check_eq("transforms.try.over_100", over.status, 400)?;
                let hundred: Vec<Value> = (0..100).map(|i| json!({"key": format!("k{i}"), "mode": "ok"})).collect();
                let at = hie
                    .post("/api/transforms/runtime_modes/try", json!({"records": hundred}))
                    .await?
                    .ok_json(200)?;
                cx.check_eq("transforms.try.at_100", at["results"].as_array().map(Vec::len), Some(100))?;
                let unknown = hie
                    .post("/api/transforms/hv_no_such/try", json!({"records": []}))
                    .await?;
                cx.check_eq("transforms.try.unknown", unknown.status, 404)?;
                let ctx = hie
                    .post(
                        "/api/transforms/runtime_modes/try",
                        json!({"records": [{"key": "e", "mode": "env"}]}),
                    )
                    .await?
                    .ok_json(200)?;
                cx.check(
                    "transforms.try.ran_in_worker",
                    ctx["results"][0]["resources"][0]["valueString"].as_str().is_some_and(|s| s.contains("PATH")),
                    format!("answer: {ctx}"),
                )?;
                let loads = hie.get_json("/api/loads").await?;
                let evs = events(&hie, "kind=record.rejected").await?;
                cx.check(
                    "transforms.try.nothing_kept",
                    loads["loads"].as_array().is_some_and(Vec::is_empty)
                        && hfs.batches().is_empty()
                        && evs.is_empty(),
                    format!("loads: {loads}; events: {evs:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.try.concurrency_cap")
            .caps(&["transforms.try_cap"])
            .about("four tries run at once; a fifth that cannot start within 10 s answers 503 busy")
            .slow()
            .budget(60)
            .allow(Allow::ErrorShape)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("cap", "runtime_modes"))
                    .start()
                    .await?;
                let barrier = cx.root().join("try-barrier");
                let started = std::path::PathBuf::from(format!("{}.started", barrier.display()));
                let mut held = Vec::new();
                for i in 0..4 {
                    let h = hie.clone();
                    let b = barrier.display().to_string();
                    held.push(tokio::spawn(async move {
                        h.post(
                            "/api/transforms/runtime_modes/try",
                            json!({"records": [{"key": format!("h{i}"), "mode": "barrier", "value": b}]}),
                        )
                        .await
                    }));
                }
                let s2 = started.clone();
                cx.wait_until("four tries running", T, move || {
                    let s = s2.clone();
                    async move {
                        let n = std::fs::read_to_string(&s).map(|t| t.lines().count()).unwrap_or(0);
                        Ok((n >= 4).then_some(()))
                    }
                })
                .await?;
                let t0 = std::time::Instant::now();
                let fifth = hie
                    .post("/api/transforms/runtime_modes/try", json!({"records": [{"key": "f", "mode": "ok"}]}))
                    .await?;
                let waited = t0.elapsed();
                cx.check(
                    "transforms.try.busy_503",
                    fifth.status == 503
                        && fifth.json().map(|v| v["code"] == "busy").unwrap_or(false)
                        && waited >= Duration::from_secs(9),
                    format!("fifth try: {} {} after {waited:?}", fifth.status, fifth.text()),
                )?;
                std::fs::write(&barrier, b"open")?;
                for h in held {
                    let resp = h.await??;
                    cx.check_eq("transforms.try.held_answered", resp.status, 200)?;
                }
                Ok(())
            }),
    );
}

// ---- environment, isolation, stdout -------------------------------------------

fn environment(r: &mut Registry) {
    r.add(
        scn!("transforms.env.allowlist")
            .caps(&["transforms.environment"])
            .about("the worker sees only its allowlist; the terminology variables reach it, nothing else of the engine's")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hts = FakeHts::start(cx.fake_bind(), cx.engine_host()).await?;
                cx.observe(&hts.server);
                let secret = cx.canary("engine env");
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HV_ENGINE_ONLY", &secret)
                    .env("HIE_TERMINOLOGY_SERVER", &hts.engine_url())
                    .env("HIE_TERMINOLOGY_TOKEN", "hv-terminology-token")
                    .source(rt_source("env", "runtime_modes"))
                    .start()
                    .await?;
                cx.drop_file(&hie, "env", "inbox/env/e.csv", &rows(&[("e", "env", "")])).await?;
                hie.check_now("env").await?;
                let loads = cx.wait_loads_settled(&hie, "env", 1, T).await?;
                let recs = records(&hie, loads[0]["id"].as_i64().unwrap_or(0)).await?;
                let env: Value = serde_json::from_str(&value_of(&by_key(&recs, "e"))).unwrap_or(Value::Null);
                let keys: Vec<String> = env.as_object().map(|o| o.keys().cloned().collect()).unwrap_or_default();
                let allowed = [
                    "PATH", "LANG", "LC_ALL", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS",
                    "NUMEXPR_NUM_THREADS", "HIE_TERMINOLOGY_SERVER", "HIE_TERMINOLOGY_TOKEN",
                    // Set by Python itself when it starts.
                    "LC_CTYPE",
                ];
                let extra: Vec<&String> = keys.iter().filter(|k| !allowed.contains(&k.as_str())).collect();
                cx.check("transforms.env.only_allowlist", extra.is_empty(), format!("worker environment has {extra:?}"))?;
                cx.check(
                    "transforms.env.threads_one",
                    ["OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"]
                        .iter()
                        .all(|k| env[*k] == "1"),
                    format!("environment: {env}"),
                )?;
                cx.check_eq(
                    "transforms.env.terminology",
                    (env["HIE_TERMINOLOGY_SERVER"].clone(), env["HIE_TERMINOLOGY_TOKEN"].clone()),
                    (json!(hts.engine_url()), json!("hv-terminology-token")),
                )?;
                cx.check(
                    "transforms.env.no_engine_vars",
                    env.get("HV_ENGINE_ONLY").is_none()
                        && env.get("HIE_DATABASE_URL").is_none()
                        && env.get("HIE_SECRET_KEY").is_none()
                        && env.get("HOME").is_none(),
                    format!("environment: {env}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.isolation.flags_and_stdout")
            .caps(&["transforms.isolation"])
            .about("the worker runs with -I -B -X utf8 in its own process group and work directory; writes to stdout never break the protocol")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(rt_source("iso", "runtime_modes"))
                    .start()
                    .await?;
                let csv = rows(&[
                    ("iso", "isolation", ""),
                    ("n1", "stdout", ""),
                    ("n2", "ok", ""),
                    ("n3", "stdout", ""),
                    ("n4", "ok", ""),
                ]);
                cx.drop_file(&hie, "iso", "inbox/iso/i.csv", &csv).await?;
                hie.check_now("iso").await?;
                let loads = cx.wait_loads_settled(&hie, "iso", 1, T).await?;
                cx.check_subset(
                    "transforms.isolation.noise_harmless",
                    &loads[0],
                    &json!({"records": 5, "sent": 5, "rejected": 0}),
                )?;
                let recs = records(&hie, loads[0]["id"].as_i64().unwrap_or(0)).await?;
                let facts: Value = serde_json::from_str(&value_of(&by_key(&recs, "iso"))).unwrap_or(Value::Null);
                cx.check_subset(
                    "transforms.isolation.flags",
                    &facts,
                    &json!({"isolated": 1, "no_bytecode": 1, "utf8": 1, "sibling_importable": false, "pgid_is_pid": true}),
                )?;
                let cwd = facts["cwd"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "transforms.isolation.work_dir",
                    cwd.contains("hie-worker-") && facts["cwd_entries"] == json!([]),
                    format!("cwd {cwd:?}, entries {}", facts["cwd_entries"]),
                )?;
                cx.check(
                    "transforms.isolation.no_bytecode_written",
                    !hie.path("transforms/__pycache__").exists(),
                    "transforms/__pycache__ was written",
                )?;
                Ok(())
            }),
    );
}

// ---- terminology -------------------------------------------------------------

fn terminology(r: &mut Registry) {
    r.add(
        scn!("transforms.terminology.lookup_translate_cache")
            .caps(&["transforms.terminology"])
            .about("lab_results asks FakeHts with the token: display from $lookup, local codes through $translate, unknown LOINC rejected, answers cached")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hts = FakeHts::start(cx.fake_bind(), cx.engine_host()).await?;
                cx.observe(&hts.server);
                hts.code(LOINC, "2345-7", "Glucose (from the terminology server)")
                    .code(LOINC, "718-7", "Hemoglobin (from the terminology server)");
                hts.map(LOCAL, "GLU", LOINC, "2345-7", "Glucose (mapped)");
                hts.require_token("hv-hts-token");
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .set("terminology_url", hts.engine_url())
                    .env("HIE_TERMINOLOGY_TOKEN", "hv-hts-token")
                    .source(lab_source("term"))
                    .start()
                    .await?;
                let csv = "patient,code,display,value,unit,date\n\
                           Patient/1,2345-7,row display,95,mg/dL,2026-10-15\n\
                           Patient/2,2345-7,,180,mg/dL,2026-10-15\n\
                           Patient/3,GLU,,101,mg/dL,2026-10-15\n\
                           Patient/4,9999-9,,1,mg/dL,2026-10-15\n";
                cx.drop_file(&hie, "term", "inbox/term/t.csv", csv.as_bytes()).await?;
                hie.check_now("term").await?;
                let loads = cx.wait_loads_settled(&hie, "term", 1, T).await?;
                cx.check_subset(
                    "transforms.terminology.counts",
                    &loads[0],
                    &json!({"records": 4, "sent": 3, "rejected": 1}),
                )?;
                let recs = records(&hie, loads[0]["id"].as_i64().unwrap_or(0)).await?;
                let display = |line: i64| {
                    recs.iter()
                        .find(|r| r["line"] == line)
                        .map(|r| json_of(&r["resources"])[0]["code"]["coding"][0].clone())
                        .unwrap_or(Value::Null)
                };
                cx.check_eq(
                    "transforms.terminology.lookup_display",
                    display(2)["display"].clone(),
                    json!("Glucose (from the terminology server)"),
                )?;
                cx.check_eq(
                    "transforms.terminology.translated",
                    (display(4)["code"].clone(), display(4)["display"].clone()),
                    (json!("2345-7"), json!("Glucose (from the terminology server)")),
                )?;
                let unknown = recs.iter().find(|r| r["line"] == 5).cloned().unwrap_or(Value::Null);
                cx.check_subset(
                    "transforms.terminology.unknown_rejected",
                    &unknown,
                    &json!({"status": "rejected", "error_kind": "data", "error": "LOINC code '9999-9' is not known to the terminology server"}),
                )?;
                cx.check_eq(
                    "transforms.terminology.cached",
                    (hts.lookups("2345-7"), hts.translates("GLU")),
                    (1, 1),
                )?;
                let reqs = hts.requests();
                cx.check(
                    "transforms.terminology.token",
                    !reqs.is_empty() && reqs.iter().all(|r| r.bearer() == Some("hv-hts-token")),
                    format!("{} requests, bearers {:?}", reqs.len(), reqs.iter().map(|r| r.bearer()).collect::<Vec<_>>()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("transforms.terminology.unreachable_is_transient")
            .caps(&["transforms.terminology_transient"])
            .about("a terminology server that answers 503 keeps the row received with one attempt_failed event; once back, the row is sent")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hts = FakeHts::start(cx.fake_bind(), cx.engine_host()).await?;
                cx.observe(&hts.server);
                hts.code(LOINC, "718-7", "Hemoglobin (from the terminology server)");
                hts.faults.push(|_| true, None, crate::fakes::Fault::Status(503));
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .env("HIE_TERMINOLOGY_SERVER", &hts.engine_url())
                    .source(lab_source("tt"))
                    .start()
                    .await?;
                let csv = "patient,code,display,value,unit,date\nPatient/1,718-7,,13.5,g/dL,2026-10-15\n";
                cx.drop_file(&hie, "tt", "inbox/tt/t.csv", csv.as_bytes()).await?;
                hie.check_now("tt").await?;
                cx.wait_log(&hie, "transform cannot finish now, will retry", T).await?;
                // Several passes while the server is away.
                pass_and_wait(&cx, &hie, "tt").await?;
                pass_and_wait(&cx, &hie, "tt").await?;
                let rec = hie.get_json("/api/records?source=tt").await?;
                cx.check(
                    "transforms.terminology.row_waits",
                    rec["records"].as_array().is_some_and(|a| a.len() == 1 && a[0]["status"] == "received"),
                    format!("records: {rec}"),
                )?;
                let failed = events(&hie, "source=tt&kind=record.attempt_failed").await?;
                cx.check(
                    "transforms.terminology.one_event",
                    failed.len() == 1 && failed[0]["detail"]["phase"] == "transform",
                    format!("attempt_failed events: {failed:?}"),
                )?;
                hts.faults.clear();
                hie.check_now("tt").await?;
                let hfs2 = hfs.clone();
                cx.wait_until("the row delivered once the server is back", T, move || {
                    let hfs = hfs2.clone();
                    async move { Ok((hfs.ledger_len() == 1).then_some(())) }
                })
                .await?;
                cx.passed("transforms.terminology.recovered");
                let loads = cx.wait_loads_settled(&hie, "tt", 1, T).await?;
                cx.check_subset(
                    "transforms.terminology.no_rejection",
                    &loads[0],
                    &json!({"sent": 1, "rejected": 0}),
                )?;
                Ok(())
            }),
    );
}

// ---- helpers ---------------------------------------------------------------

fn lab_source(id: &str) -> Value {
    json!({
        "id": id, "name": format!("Labs {id}"),
        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": "*.csv", "poll_seconds": 1, "min_file_age_ms": 0},
        "format": "csv", "transform": "transforms/lab_results.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400}
    })
}

/// The record whose raw `key` is `key`.
fn by_key(recs: &[Value], key: &str) -> Value {
    recs.iter()
        .find(|r| json_of(&r["raw"])["key"] == key)
        .cloned()
        .unwrap_or(Value::Null)
}

/// The `valueString` of a record's first resource.
fn value_of(rec: &Value) -> String {
    json_of(&rec["resources"])[0]["valueString"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

/// The ledger key of the resource HFS stored under an identifier.
fn observation_key(hfs: &crate::fakes::hfs::FakeHfs, system: &str, value: &str) -> String {
    let st = hfs.state.lock().unwrap();
    st.identifiers
        .get(&format!("Observation|{system}|{value}"))
        .map(|id| format!("Observation/{id}"))
        .unwrap_or_default()
}

fn pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    !stat.is_empty()
        && !stat
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z'))
}

fn which(name: &str) -> Option<std::path::PathBuf> {
    std::env::var_os("PATH").and_then(|p| {
        std::env::split_paths(&p)
            .map(|d| d.join(name))
            .find(|f| f.is_file())
    })
}

/// Asks for a pass and waits until its check is answered.
pub(crate) async fn pass_and_wait(cx: &Ctx, hie: &Hie, source: &str) -> Result<Value> {
    let id = hie.check_now(source).await?;
    let h = hie.clone();
    cx.wait_until("a check to be answered", T, move || {
        let h = h.clone();
        async move {
            let v = h.get_json(&format!("/api/checks/{id}")).await?;
            let state = v["status"]
                .as_str()
                .or(v["state"].as_str())
                .unwrap_or("pending");
            Ok((state != "pending").then_some(v))
        }
    })
    .await
}
