//! Passthrough NDJSON on `$bulk-submit` is read as a stream: each file is
//! hashed, checked as UTF-8 and preflighted line by line (a bucket's object
//! through a temporary file under `bulk_dir`). What the stream decides is
//! compared with what reading the same bytes whole decides (the entry of a
//! zip, or a REST source), and a large file must not cost memory in
//! proportion to its parsed size.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Context as _;
use serde_json::{Value, json};

use super::*;
use crate::fakes::s3::{Access, FakeS3};
use crate::registry::Profile;
use crate::scenarios::sources::create_source;

const SETTLE: Duration = Duration::from_secs(25);

fn bulk() -> Value {
    json!({"method": "bulk_submit"})
}

/// Lines the stream and a whole read must judge alike: a valid line with
/// loose spacing, a repeated key (the last counts), a blank line, the
/// validation refusals, and lines `serde_json` refuses (a number out of
/// range, a lone surrogate, nesting deeper than 128, not JSON at all).
fn tricky() -> (Vec<String>, Vec<u8>) {
    let deep = format!(
        "{{\"resourceType\":\"Patient\",\"id\":\"deep\",\"x\":{}{}}}",
        "[".repeat(130),
        "]".repeat(130)
    );
    let lines: Vec<String> = [
        r#"{"resourceType": "Patient",  "id":"v1" , "name":[{"text":"é 😀"}]}"#,
        r#"{"resourceType":"Patient","id":"d1","id":"d2"}"#,
        "   ",
        r#"{"resourceType":"Patient","identifier":[{"system":"urn:hv:s","value":"v"}]}"#,
        r#"{"resourceType":"Patient"}"#,
        r#"{"id":"x1"}"#,
        r#"[{"resourceType":"Patient","id":"a1"}]"#,
        r#"{"resourceType":"Patient","id":"n1","x":1e400}"#,
        r#"{"resourceType":"Patient","id":"u1","name":[{"text":"\ud800"}]}"#,
        &deep,
        "not json",
        r#"{"resourceType":"Patient","id":""}"#,
        r#"{"resourceType":5,"id":"t1"}"#,
        "{\"resourceType\":\"Patient\",\"id\":\"c1\"}\r",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let mut bytes = lines.join("\n").into_bytes();
    bytes.push(b'\n');
    (lines, bytes)
}

/// Waits until no record of load `id` is still pending or submitted.
async fn final_records(cx: &Ctx, hie: &Hie, id: i64) -> Result<Vec<Value>> {
    let h = hie.clone();
    cx.wait_until(
        &format!("the records of load {id} settled"),
        SETTLE,
        move || {
            let h = h.clone();
            async move {
                let recs = load_records(&h, id).await?;
                let open = recs
                    .iter()
                    .any(|r| matches!(r["status"].as_str(), Some("pending") | Some("submitted")));
                Ok((!recs.is_empty() && !open).then_some(recs))
            }
        },
    )
    .await
}

fn by_line(recs: &[Value]) -> BTreeMap<i64, Value> {
    recs.iter()
        .filter_map(|r| r["line"].as_i64().map(|l| (l, r.clone())))
        .collect()
}

/// NDJSON of patients whose names are made of multi-byte characters, with
/// CRLF endings, padded so that each of the first `boundaries` multiples of
/// 64 KiB falls inside a character. Returns the bytes and the number of
/// lines. (No byte-order mark: the engine reads past one, but hands the
/// object over as it is, and what HFS makes of a mark is not this check's.)
fn straddling(boundaries: usize) -> Result<(Vec<u8>, usize)> {
    const CHUNK: usize = 64 * 1024;
    for pad in 0..512 {
        let mut out = Vec::new();
        let mut n = 0;
        while out.len() < boundaries * CHUNK + 1024 {
            let text = format!(
                "{}{}",
                "x".repeat(if n == 0 { pad } else { 0 }),
                "é😀".repeat(40 + n % 7)
            );
            let line = json!({"resourceType": "Patient", "id": format!("e{n}"),
                              "name": [{"text": text}]})
            .to_string();
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
            n += 1;
        }
        if (1..=boundaries).all(|k| out[k * CHUNK] & 0xC0 == 0x80) {
            return Ok((out, n));
        }
    }
    bail!("no padding puts every 64 KiB boundary inside a character")
}

/// The NDJSON of `ids` as UTF-16LE with its byte-order mark.
fn utf16le(ids: &[&str]) -> Vec<u8> {
    let text: String = ids
        .iter()
        .map(|id| format!("{}\n", json!({"resourceType": "Patient", "id": id})))
        .collect();
    let mut out = vec![0xFF, 0xFE];
    for u in text.encode_utf16() {
        out.extend_from_slice(&u.to_le_bytes());
    }
    out
}

/// A passthrough NDJSON source on an anonymous, read-only bucket, handing
/// its objects over to HFS.
fn bucket_source(id: &str, s3: &FakeS3) -> Value {
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": {"type": "s3", "bucket": s3.bucket, "endpoint": s3.engine_endpoint(),
                   "prefix": "in/", "pattern": "*.ndjson", "poll_seconds": 1,
                   "min_file_age_ms": 0, "anonymous": true, "read_only": true},
        "format": "ndjson",
        "transform": "transforms/fhir_passthrough.py",
        "delivery": merge(fast_delivery(), bulk()),
    })
}

/// The load's fields that say how a file was taken or refused.
fn verdict(l: &Value) -> Value {
    json!({"status": l["status"], "records": l["records"], "sent": l["sent"],
           "rejected": l["rejected"], "error": l["error"], "failed": l["failed"]})
}

/// The engine's peak resident memory so far, in KiB (`VmHWM`).
async fn peak_kib(hie: &Hie) -> Result<u64> {
    let pid = hie.pid().await.context("the engine is not running")?;
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))
        .context("/proc cannot be read: this check needs Linux")?;
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        .context("no VmHWM in /proc/<pid>/status")
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.bulk.stream_same_as_whole")
            .caps(&["delivery.bulk.stream_preflight"])
            .about("a passthrough NDJSON file read as a stream gets, line by line, the status, error and stored raw that the same bytes read whole (a zip entry) get, and the API shows a valid line's resource")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("ls", bulk()))
                    .source(folder_source("zp", "*.zip", "ndjson", "fhir_passthrough.py", bulk()))
                    .start()
                    .await?;
                let (lines, bytes) = tricky();
                cx.drop_file(&hie, "ls", "inbox/ls/t.ndjson", &bytes).await?;
                let zip = zip_of(&[("t.ndjson", &bytes)])?;
                cx.drop_file(&hie, "zp", "inbox/zp/t.zip", &zip).await?;
                let ll = wait_load(&cx, &hie, "ls", "t.ndjson", SETTLE).await?;
                let lz = wait_load(&cx, &hie, "zp", "t.zip!/t.ndjson", SETTLE).await?;
                let loose = by_line(&final_records(&cx, &hie, ll["id"].as_i64().unwrap_or_default()).await?);
                let whole = by_line(&final_records(&cx, &hie, lz["id"].as_i64().unwrap_or_default()).await?);
                let statuses: Vec<(i64, String)> = loose
                    .iter()
                    .map(|(l, r)| (*l, r["status"].as_str().unwrap_or_default().to_string()))
                    .collect();
                let want: Vec<(i64, String)> = (1..=lines.len() as i64)
                    .filter(|l| *l != 3)
                    .map(|l| (l, if [1, 2, 14].contains(&l) { "sent" } else { "rejected" }.to_string()))
                    .collect();
                cx.check_eq("delivery.bulk.stream.dispositions", statuses, want)?;
                let mut differ = Vec::new();
                for line in loose.keys().chain(whole.keys()).collect::<std::collections::BTreeSet<_>>() {
                    let (a, b) = (&loose.get(line).cloned().unwrap_or(Value::Null), &whole.get(line).cloned().unwrap_or(Value::Null));
                    let same = a["status"] == b["status"]
                        && a["error_kind"] == b["error_kind"]
                        && a["error"] == b["error"]
                        && if a["status"] == "rejected" { a["raw"] == b["raw"] } else { parsed(&a["raw"]) == parsed(&b["raw"]) };
                    if !same {
                        differ.push(format!("line {line}: stream {a} / whole {b}"));
                    }
                }
                cx.check("delivery.bulk.stream.same_as_whole", differ.is_empty(), differ.join("\n"))?;
                let first = loose.get(&1).and_then(|r| r["id"].as_i64()).unwrap_or_default();
                let rec = hie.get_json(&format!("/api/records/{first}")).await?;
                let line1: Value = serde_json::from_str(&lines[0])?;
                cx.check_eq(
                    "delivery.bulk.stream.resources_shown",
                    parsed(&rec["resources"]),
                    json!([line1]),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.stream_encoding")
            .caps(&["delivery.bulk.stream_preflight"])
            .about("the stream checks UTF-8 across its 64 KiB reads, from a folder and from a bucket (CRLF, characters cut by the reads); a file that is not UTF-8 is refused with the words a REST source uses, and a UTF-16 file is read as a REST source reads it")
            .budget(60)
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let s3 = cx.fake_s3("s3", "drops", Access::Public { writes: false }).await?;
                let (big, n) = straddling(4)?;
                s3.put_object("in/e.ndjson", big.clone());
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("ef", bulk()))
                    .source(ndjson_source("er", json!({})))
                    .start()
                    .await?;
                create_source(&hie, bucket_source("es", &s3)).await?;
                cx.drop_file(&hie, "ef", "inbox/ef/e.ndjson", &big).await?;
                let lf = wait_load(&cx, &hie, "ef", "e.ndjson", SETTLE).await?;
                let ls = wait_load(&cx, &hie, "es", "e.ndjson", SETTLE).await?;
                let lf = final_records(&cx, &hie, lf["id"].as_i64().unwrap_or_default()).await?;
                let ls = final_records(&cx, &hie, ls["id"].as_i64().unwrap_or_default()).await?;
                let sent = |recs: &[Value]| recs.iter().filter(|r| r["status"] == "sent").count();
                let unsent: Vec<String> = lf
                    .iter()
                    .chain(ls.iter())
                    .filter(|r| r["status"] != "sent")
                    .map(|r| format!("line {} {} {} {}", r["line"], r["status"], r["error"], r["raw"].to_string().chars().take(120).collect::<String>()))
                    .collect();
                cx.check(
                    "delivery.bulk.stream.utf8_across_reads",
                    (lf.len(), sent(&lf), ls.len(), sent(&ls)) == (n, n, n, n),
                    format!("{n} lines: folder {}/{} sent, bucket {}/{} sent; {unsent:?}", sent(&lf), lf.len(), sent(&ls), ls.len()),
                )?;
                // A byte that is not UTF-8 well past the first read.
                let mut bad = ndjson(&(0..300).map(|i| json!({"resourceType": "Patient", "id": format!("b{i}"), "text": "x".repeat(200)})).collect::<Vec<_>>());
                bad.splice(70_000..70_000, [0xFFu8]);
                cx.drop_file(&hie, "ef", "inbox/ef/bad.ndjson", &bad).await?;
                cx.drop_file(&hie, "er", "inbox/er/bad.ndjson", &bad).await?;
                let sb = wait_load(&cx, &hie, "ef", "bad.ndjson", SETTLE).await?;
                let rb = wait_load(&cx, &hie, "er", "bad.ndjson", SETTLE).await?;
                cx.check(
                    "delivery.bulk.stream.not_utf8_refused_alike",
                    sb["error"] == rb["error"] && sb["status"] == rb["status"] && sb["records"] == rb["records"] && !sb["error"].is_null(),
                    format!("stream {} / REST {}", verdict(&sb), verdict(&rb)),
                )?;
                let wide = utf16le(&["w1", "w2"]);
                cx.drop_file(&hie, "ef", "inbox/ef/w.ndjson", &wide).await?;
                cx.drop_file(&hie, "er", "inbox/er/w.ndjson", &wide).await?;
                let sw = wait_load(&cx, &hie, "ef", "w.ndjson", SETTLE).await?;
                let rw = wait_load(&cx, &hie, "er", "w.ndjson", SETTLE).await?;
                let sw = final_records(&cx, &hie, sw["id"].as_i64().unwrap_or_default()).await?;
                let rw = final_records(&cx, &hie, rw["id"].as_i64().unwrap_or_default()).await?;
                cx.check_eq(
                    "delivery.bulk.stream.utf16_read",
                    (sent(&sw), sent(&rw)),
                    (2, 2),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.stream_memory")
            .caps(&["delivery.bulk.stream_memory"])
            .about("a passthrough NDJSON file of about 30 MiB whose lines parse into many small values is taken without the engine's peak memory growing with its parsed size")
            .slow()
            .budget(180)
            .profiles(&[Profile::Sqlite, Profile::Postgres])
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("mm", bulk()))
                    .start()
                    .await?;
                // 20,000 lines of 400 small numbers: about 32 MiB of text, and
                // well over 250 MiB once parsed into values.
                let numbers = (0..400).map(|i| (i % 997).to_string()).collect::<Vec<_>>().join(",");
                let mut big = Vec::with_capacity(34 << 20);
                const LINES: usize = 20_000;
                for i in 0..LINES {
                    big.extend_from_slice(
                        format!("{{\"resourceType\":\"Basic\",\"id\":\"m{i}\",\"code\":{{\"text\":\"m\"}},\"v\":[{numbers}]}}\n").as_bytes(),
                    );
                }
                let size_mib = big.len() >> 20;
                let before = peak_kib(&hie).await?;
                cx.drop_file(&hie, "mm", "inbox/mm/big.ndjson", &big).await?;
                let h = hie.clone();
                let load = cx
                    .wait_until("the big file admitted", Duration::from_secs(120), move || {
                        let h = h.clone();
                        async move {
                            let v = h.get_json("/api/sources/mm/loads?limit=10").await?;
                            Ok(v["loads"].as_array().and_then(|a| {
                                a.iter().find(|l| l["records"].as_u64() == Some(LINES as u64)).cloned()
                            }))
                        }
                    })
                    .await?;
                let after = peak_kib(&hie).await?;
                let grew_mib = after.saturating_sub(before) >> 10;
                cx.note(format!("peak memory {} MiB before, {} MiB after a {size_mib} MiB file", before >> 10, after >> 10));
                // SQLite's page cache alone may take 64 MiB of what was written.
                cx.check(
                    "delivery.bulk.stream_memory.bounded",
                    grew_mib < 160,
                    format!("peak memory grew by {grew_mib} MiB for a {size_mib} MiB file"),
                )?;
                hfs.release();
                let id = load["id"].as_i64().unwrap_or_default();
                let l = wait_load_id(&cx, &hie, id, "the big file settled", Duration::from_secs(120), |l| {
                    l["sent"].as_u64() == Some(LINES as u64) && l["status"] == "done"
                })
                .await?;
                cx.check_eq("delivery.bulk.stream_memory.sent", l["sent"].as_u64(), Some(LINES as u64))?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.handover_readable")
            .caps(&["delivery.bulk.handover_readable"])
            .about("what the engine hands HFS is what HFS reads: a passthrough NDJSON file or zip entry with a UTF-8 byte-order mark, or in UTF-16, from a folder or a bucket, is handed over as a UTF-8 copy without the mark, every record arrives, the loose files are archived, and the copies go once the receipts are in")
            .run(|cx| async move {
                let hfs = cx.fake_hfs().await?;
                let s3 = cx.fake_s3("s3", "drops", Access::Public { writes: false }).await?;
                let pat = |id: &str| json!({"resourceType": "Patient", "id": id});
                let mut marked_in_bucket = vec![0xEF, 0xBB, 0xBF];
                marked_in_bucket.extend_from_slice(&ndjson(&[pat("hb1")]));
                s3.put_object("in/b.ndjson", marked_in_bucket);
                let hie = cx
                    .hie("hie")
                    .hfs(&hfs)
                    .source(ndjson_source("ho", bulk()))
                    .source(folder_source("hz", "*.zip", "ndjson", "fhir_passthrough.py", bulk()))
                    .start()
                    .await?;
                create_source(&hie, bucket_source("hb", &s3)).await?;
                let mut marked = vec![0xEF, 0xBB, 0xBF];
                marked.extend_from_slice(&ndjson(&[pat("h1"), pat("h2")]));
                cx.drop_file(&hie, "ho", "inbox/ho/marked.ndjson", &marked).await?;
                cx.drop_file(&hie, "ho", "inbox/ho/wide.ndjson", &utf16le(&["h3", "h4"])).await?;
                let mut entry = vec![0xEF, 0xBB, 0xBF];
                entry.extend_from_slice(&ndjson(&[pat("hz1")]));
                cx.drop_file(&hie, "hz", "inbox/hz/drop.zip", &zip_of(&[("e.ndjson", &entry)])?).await?;
                let mut lost = Vec::new();
                let mut sent = 0;
                for (source, name) in [("ho", "marked.ndjson"), ("ho", "wide.ndjson"), ("hz", "drop.zip!/e.ndjson"), ("hb", "b.ndjson")] {
                    let l = wait_load(&cx, &hie, source, name, SETTLE).await?;
                    let recs = final_records(&cx, &hie, l["id"].as_i64().unwrap_or_default()).await?;
                    for r in recs {
                        if r["status"] == "sent" {
                            sent += 1;
                        } else {
                            lost.push(format!("{name} line {}: {} {}", r["line"], r["status"], r["error"]));
                        }
                    }
                }
                cx.check(
                    "delivery.bulk.handover_readable.none_lost",
                    lost.is_empty() && sent == 6,
                    format!("{sent} of 6 sent; not sent: {lost:?}"),
                )?;
                // Every file HFS fetched (after each manifest) reads as UTF-8
                // without a mark.
                let bodies: Vec<Vec<u8>> = hfs
                    .submissions()
                    .values()
                    .flat_map(|s| s.fetches.iter().skip(1).map(|f| f.body.to_vec()).collect::<Vec<_>>())
                    .collect();
                let bad: Vec<String> = bodies
                    .iter()
                    .filter(|b| std::str::from_utf8(b).is_err() || b.starts_with(&[0xEF, 0xBB, 0xBF]))
                    .map(|b| format!("{:?}", &b[..b.len().min(16)]))
                    .collect();
                cx.check(
                    "delivery.bulk.handover_readable.utf8_handed",
                    bodies.len() == 4 && bad.is_empty(),
                    format!("{} file(s) fetched; not plain UTF-8: {bad:?}", bodies.len()),
                )?;
                let h = hie.clone();
                cx.wait_until("the copies removed", SETTLE, move || {
                    let h = h.clone();
                    async move { Ok(files_under(&h, "data/bulk").is_empty().then_some(())) }
                })
                .await?;
                cx.check(
                    "delivery.bulk.handover_readable.copies_removed",
                    !hie.path("inbox/ho/marked.ndjson").exists() && !hie.path("inbox/ho/wide.ndjson").exists(),
                    "a loose file is still in the inbox",
                )?;
                Ok(())
            }),
    );
}
