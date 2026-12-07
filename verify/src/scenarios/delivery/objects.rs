//! Outbound `$bulk-submit` of objects that live in a store (`bulk_from:
//! source_objects` on an S3 source): pre-signed URLs for a credentialed
//! bucket, public URLs for an anonymous one, zip entries staged in the store
//! or kept and served by the engine, and an object no configuration can hand
//! over any more.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::fakes::Fault;
use crate::fakes::hfs::FakeHfs;
use crate::fakes::hfs_bulk::Fetch;
use crate::fakes::s3::{Access, FakeS3};
use crate::scenarios::sources::create_source;

const SETTLE: Duration = Duration::from_secs(25);
const AK: &str = "AKIAHVDELIVERY000001";

fn patient(id: &str) -> Value {
    json!({"resourceType": "Patient", "id": id})
}

/// A bucket that takes requests signed by `AK` with `secret`.
fn signed_by(secret: &str) -> Access {
    Access::Signed(BTreeMap::from([(AK.to_string(), secret.to_string())]))
}

/// Stores the bucket's AWS credential through the API.
async fn store_credential(hie: &Hie, name: &str, secret: &str) -> Result<()> {
    hie.post(
        "/api/secrets",
        json!({"name": name, "kind": "aws",
               "value": {"access_key_id": AK, "secret_access_key": secret}}),
    )
    .await?
    .ok_json(201)?;
    Ok(())
}

/// An NDJSON source on a stand-in bucket (objects under `in/`) handing its
/// objects over to HFS; `source` and `delivery` are merged over the defaults.
fn object_source(id: &str, s3: &FakeS3, source: Value, delivery: Value) -> Value {
    let base = json!({"type": "s3", "bucket": s3.bucket, "endpoint": s3.engine_endpoint(),
                      "prefix": "in/", "pattern": "*.ndjson", "poll_seconds": 1,
                      "min_file_age_ms": 0});
    json!({
        "id": id,
        "name": format!("Source {id}"),
        "source": merge(base, source),
        "format": "ndjson",
        "transform": "transforms/fhir_passthrough.py",
        "delivery": merge(
            fast_delivery(),
            merge(json!({"method": "bulk_submit", "bulk_from": "source_objects"}), delivery),
        ),
    })
}

/// Every output entry of every manifest HFS read.
fn outputs(hfs: &FakeHfs) -> Vec<Value> {
    hfs.submissions()
        .values()
        .flat_map(|s| {
            s.manifest
                .as_ref()
                .and_then(|m| m["output"].as_array().cloned())
                .unwrap_or_default()
        })
        .collect()
}

fn output_urls(hfs: &FakeHfs) -> Vec<String> {
    outputs(hfs)
        .iter()
        .filter_map(|o| o["url"].as_str().map(str::to_string))
        .collect()
}

/// The files HFS fetched (each submission's manifest left out).
fn file_fetches(hfs: &FakeHfs) -> Vec<Fetch> {
    hfs.submissions()
        .values()
        .flat_map(|s| s.fetches.iter().skip(1).cloned().collect::<Vec<_>>())
        .collect()
}

/// The submission tokens of the manifests HFS was handed.
fn tokens(hfs: &FakeHfs) -> Vec<String> {
    hfs.submissions()
        .values()
        .filter_map(|s| s.manifest_url.as_deref().and_then(bulk_token))
        .collect()
}

fn query_of(u: &str) -> BTreeMap<String, String> {
    url::Url::parse(u)
        .map(|u| u.query_pairs().into_owned().collect())
        .unwrap_or_default()
}

fn without_query(u: &str) -> String {
    u.split('?').next().unwrap_or_default().to_string()
}

/// A pre-signed GET by `AK` in `region`, valid `expires` seconds.
fn presigned(u: &str, region: &str, expires: &str) -> bool {
    let q = query_of(u);
    q.get("X-Amz-Algorithm").map(String::as_str) == Some("AWS4-HMAC-SHA256")
        && q.get("X-Amz-Credential").is_some_and(|c| {
            c.starts_with(&format!("{AK}/")) && c.ends_with(&format!("/{region}/s3/aws4_request"))
        })
        && q.get("X-Amz-Expires").map(String::as_str) == Some(expires)
        && q.contains_key("X-Amz-SignedHeaders")
        && q.get("X-Amz-Signature")
            .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Waits until HFS has fetched `n` files and polled a status at least once.
async fn wait_handed_over(cx: &Ctx, hfs: &FakeHfs, n: usize) -> Result<()> {
    let h = hfs.clone();
    wait_for(
        cx,
        &format!("{n} file(s) fetched by HFS"),
        SETTLE,
        move || file_fetches(&h).len() >= n && !h.status_polls().is_empty(),
    )
    .await
}

/// The bucket's keys once they equal `want`.
async fn wait_keys(cx: &Ctx, s3: &FakeS3, mut want: Vec<String>) -> Result<Vec<String>> {
    want.sort();
    let s = s3.clone();
    cx.wait_until("the bucket's keys", SETTLE, move || {
        let (s, want) = (s.clone(), want.clone());
        async move {
            let keys = s.keys();
            Ok((keys == want).then_some(keys))
        }
    })
    .await
}

/// The loads of `source` by name, settled or not.
async fn loads_by_name(hie: &Hie, source: &str) -> Result<BTreeMap<String, Value>> {
    let v = hie
        .get_json(&format!("/api/sources/{source}/loads?limit=1000"))
        .await?;
    Ok(v["loads"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|l| Some((l["name"].as_str()?.to_string(), l)))
        .collect())
}

/// What the engine's file route answers for each of `ids` under every token
/// HFS was handed.
async fn engine_file_statuses(hie: &Hie, hfs: &FakeHfs, ids: &[i64]) -> Result<Vec<u16>> {
    let mut out = Vec::new();
    for token in tokens(hfs) {
        for id in ids {
            out.push(hie.get(&format!("/bulk/{token}/files/{id}")).await?.status);
        }
    }
    Ok(out)
}

pub(super) fn register(r: &mut Registry) {
    r.add(
        scn!("delivery.bulk.objects.presigned")
            .caps(&["delivery.bulk.objects.presigned"])
            .about("objects of a credentialed bucket go to HFS as pre-signed GETs valid url_ttl_seconds; HFS reads them from the bucket, the engine never serves them, no secret or signature leaks, and they are archived after the receipts")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let s3 = cx.fake_s3("s3", "drops", signed_by(&secret)).await?;
                let a = ndjson(&[patient("p1"), patient("p2")]);
                let b = ndjson(&[patient("p3")]);
                s3.put_object("in/a.ndjson", a.clone());
                s3.put_object("in/b.ndjson", b.clone());
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", &secret).await?;
                create_source(
                    &hie,
                    object_source(
                        "ps",
                        &s3,
                        json!({"credential": "bucket-key", "region": "eu-west-1"}),
                        json!({"url_ttl_seconds": 600}),
                    ),
                )
                .await?;
                wait_handed_over(&cx, &hfs, 2).await?;

                // The manifest names the objects in their bucket, pre-signed.
                let urls = output_urls(&hfs);
                let store = format!("{}/drops/in/", s3.engine_endpoint());
                let mut paths: Vec<String> = urls.iter().map(|u| without_query(u)).collect();
                paths.sort();
                cx.check(
                    "delivery.bulk.objects.presigned.manifest_urls",
                    paths == [format!("{store}a.ndjson"), format!("{store}b.ndjson")]
                        && urls.iter().all(|u| presigned(u, "eu-west-1", "600"))
                        && hfs.submissions().values().all(|s| {
                            s.manifest.as_ref().is_some_and(|m| m["requiresAccessToken"] == false)
                        }),
                    format!("manifest URLs: {urls:?}"),
                )?;
                cx.check(
                    "delivery.bulk.objects.presigned.no_secret_in_url",
                    urls.iter().all(|u| {
                        !u.contains(&secret) && !query_of(u).contains_key("X-Amz-Security-Token")
                    }),
                    "a manifest URL carries the secret access key or a session token",
                )?;

                // HFS read them from the bucket, which checked the signatures.
                let fetched = file_fetches(&hfs);
                let mut bodies: Vec<Vec<u8>> = fetched
                    .iter()
                    .filter(|f| f.status == 200)
                    .map(|f| f.body.to_vec())
                    .collect();
                bodies.sort();
                let mut want = vec![a.clone(), b.clone()];
                want.sort();
                let presigned_reads: BTreeSet<String> = s3
                    .ops_of("get")
                    .into_iter()
                    .filter(|o| o.presigned && o.access_key.as_deref() == Some(AK))
                    .map(|o| o.key)
                    .collect();
                cx.check(
                    "delivery.bulk.objects.presigned.read_from_store",
                    bodies == want
                        && fetched.iter().all(|f| f.url.starts_with(&store))
                        && presigned_reads
                            == BTreeSet::from(["in/a.ndjson".to_string(), "in/b.ndjson".to_string()])
                        && s3.ops_of("refused").is_empty(),
                    format!(
                        "HFS fetched {:?}; pre-signed reads {presigned_reads:?}; refused {:?}",
                        fetched.iter().map(|f| (without_query(&f.url), f.status)).collect::<Vec<_>>(),
                        s3.ops_of("refused")
                    ),
                )?;

                // The engine serves none of them, and they stay put.
                let loads = loads_by_name(&hie, "ps").await?;
                let ids: Vec<i64> = loads.values().filter_map(|l| l["id"].as_i64()).collect();
                let served = engine_file_statuses(&hie, &hfs, &ids).await?;
                cx.check(
                    "delivery.bulk.objects.presigned.engine_never_serves",
                    ids.len() == 2 && !served.is_empty() && served.iter().all(|s| *s == 404),
                    format!("the engine's file route answered {served:?} for loads {ids:?}"),
                )?;
                cx.check(
                    "delivery.bulk.objects.presigned.kept_until_receipts",
                    s3.keys() == ["in/a.ndjson", "in/b.ndjson"] && s3.writes().is_empty(),
                    format!("keys {:?}; writes {:?}", s3.keys(), s3.writes()),
                )?;

                hfs.release();
                let la = wait_load(&cx, &hie, "ps", "a.ndjson", SETTLE).await?;
                let lb = wait_load(&cx, &hie, "ps", "b.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.objects.presigned.settled",
                    (la["status"].as_str(), la["sent"].as_i64(), lb["status"].as_str(), lb["sent"].as_i64()),
                    (Some("done"), Some(2), Some("done"), Some(1)),
                )?;
                let want = vec![
                    format!("processed/{}-a.ndjson", la["id"]),
                    format!("processed/{}-b.ndjson", lb["id"]),
                ];
                let mut want = want;
                want.sort();
                let keys = wait_keys(&cx, &s3, want.clone()).await?;
                cx.check_eq("delivery.bulk.objects.presigned.archived", keys, want)?;

                // Neither the secret (the canary oracle) nor a URL's signature
                // reaches the log, the events or the records.
                let sigs: Vec<String> = urls
                    .iter()
                    .filter_map(|u| query_of(u).get("X-Amz-Signature").cloned())
                    .collect();
                let log = hie.log().snapshot().join("\n");
                let mut seen = serde_json::to_string(&source_events(&hie, "ps").await?)?;
                for l in [&la, &lb] {
                    let recs = load_records(&hie, l["id"].as_i64().unwrap_or_default()).await?;
                    seen.push_str(&serde_json::to_string(&recs)?);
                }
                cx.check(
                    "delivery.bulk.objects.presigned.signature_hidden",
                    sigs.len() == 2 && sigs.iter().all(|s| !log.contains(s.as_str()) && !seen.contains(s.as_str())),
                    "a URL signature appears in the engine log, the events or the records",
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.objects.public")
            .caps(&["delivery.bulk.objects.public"])
            .about("objects of an anonymous bucket go to HFS by their public URLs, path style under endpoint with the key encoded once; nothing is signed or written, and the engine serves nothing")
            .no_secrets_too()
            .run(|cx| async move {
                let s3 = cx
                    .fake_s3("s3-public", "open-data", Access::Public { writes: false })
                    .await?;
                let plain = ndjson(&[patient("o1")]);
                let odd = ndjson(&[patient("o2"), patient("o3")]);
                s3.put_object("in/plain.ndjson", plain.clone());
                s3.put_object("in/a b/Obs+1~x.ndjson", odd.clone());
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                create_source(
                    &hie,
                    object_source("pub", &s3, json!({"anonymous": true, "read_only": true}), json!({})),
                )
                .await?;
                let lp = wait_load(&cx, &hie, "pub", "plain.ndjson", SETTLE).await?;
                let lo = wait_load(&cx, &hie, "pub", "Obs+1~x.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.objects.public.settled",
                    (lp["status"].as_str(), lp["sent"].as_i64(), lo["status"].as_str(), lo["sent"].as_i64()),
                    (Some("done"), Some(1), Some("done"), Some(2)),
                )?;
                let base = format!("{}/open-data/in/", s3.engine_endpoint());
                let mut urls = output_urls(&hfs);
                urls.sort();
                let mut want = vec![format!("{base}a%20b/Obs%2B1~x.ndjson"), format!("{base}plain.ndjson")];
                want.sort();
                cx.check_eq("delivery.bulk.objects.public.urls", urls, want)?;
                let fetched = file_fetches(&hfs);
                let mut bodies: Vec<Vec<u8>> = fetched
                    .iter()
                    .filter(|f| f.status == 200 && f.url.starts_with(&base))
                    .map(|f| f.body.to_vec())
                    .collect();
                bodies.sort();
                let mut want = vec![plain.clone(), odd.clone()];
                want.sort();
                cx.check(
                    "delivery.bulk.objects.public.read_from_bucket",
                    bodies == want && fetched.len() == 2,
                    format!("HFS fetched {:?}", fetched.iter().map(|f| (&f.url, f.status)).collect::<Vec<_>>()),
                )?;
                let journal = s3.server.journal.all();
                cx.check(
                    "delivery.bulk.objects.public.unsigned",
                    journal.iter().all(|r| {
                        r.header("authorization").is_none() && !r.query.contains("X-Amz-")
                    }) && s3.ops_of("refused").is_empty()
                        && s3.writes().is_empty(),
                    format!(
                        "{} signed request(s); writes {:?}",
                        journal.iter().filter(|r| r.header("authorization").is_some()).count(),
                        s3.writes()
                    ),
                )?;
                let ids = [lp["id"].as_i64().unwrap_or_default(), lo["id"].as_i64().unwrap_or_default()];
                let served = engine_file_statuses(&hie, &hfs, &ids).await?;
                cx.check(
                    "delivery.bulk.objects.public.engine_never_serves",
                    !served.is_empty() && served.iter().all(|s| *s == 404),
                    format!("the engine's file route answered {served:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.objects.store_staged")
            .caps(&["delivery.bulk.objects.store_staged"])
            .about("the entries of a zip in a writable, signing bucket are staged in the bucket under {archive_prefix}/unpacked/ and handed over pre-signed; the engine stages nothing itself, and the staged copies leave unpacked/ after the receipts")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let s3 = cx.fake_s3("s3", "drops", signed_by(&secret)).await?;
                let a = ndjson(&[patient("z1")]);
                let b = ndjson(&[patient("z2"), patient("z3")]);
                s3.put_object(
                    "in/drop.zip",
                    zip_of(&[("a.ndjson", &a), ("b.ndjson", &b), ("README.md", b"skip me")])?,
                );
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "bucket-key", &secret).await?;
                create_source(
                    &hie,
                    object_source(
                        "zs",
                        &s3,
                        json!({"credential": "bucket-key", "region": "eu-west-1", "pattern": "*.zip"}),
                        json!({}),
                    ),
                )
                .await?;
                wait_handed_over(&cx, &hfs, 2).await?;
                let loads = loads_by_name(&hie, "zs").await?;
                let zid = loads.get("drop.zip").and_then(|l| l["id"].as_i64()).unwrap_or_default();
                let staged_prefix = format!("processed/unpacked/{zid}/");
                let puts = s3.ops_of("put");
                let staged: BTreeSet<String> = puts.iter().map(|o| o.key.clone()).collect();
                cx.check(
                    "delivery.bulk.objects.store_staged.written",
                    staged.len() == 2
                        && staged.iter().all(|k| k.starts_with(&staged_prefix) && k.ends_with(".ndjson"))
                        && puts.iter().all(|o| o.access_key.as_deref() == Some(AK) && !o.presigned),
                    format!("puts {puts:?} (zip load {zid})"),
                )?;
                let urls = output_urls(&hfs);
                let store = format!("{}/drops/", s3.engine_endpoint());
                let named: BTreeSet<String> = urls
                    .iter()
                    .filter_map(|u| without_query(u).strip_prefix(&store).map(str::to_string))
                    .collect();
                let mut bodies: Vec<Vec<u8>> = file_fetches(&hfs)
                    .iter()
                    .filter(|f| f.status == 200)
                    .map(|f| f.body.to_vec())
                    .collect();
                bodies.sort();
                let mut want = vec![a.clone(), b.clone()];
                want.sort();
                cx.check(
                    "delivery.bulk.objects.store_staged.presigned",
                    named == staged
                        && urls.iter().all(|u| presigned(u, "eu-west-1", "86400"))
                        && bodies == want,
                    format!("manifest URLs {:?}", urls.iter().map(|u| without_query(u)).collect::<Vec<_>>()),
                )?;
                let entry_ids: Vec<i64> = loads
                    .iter()
                    .filter(|(n, _)| n.starts_with("drop.zip!/"))
                    .filter_map(|(_, l)| l["id"].as_i64())
                    .collect();
                let served = engine_file_statuses(&hie, &hfs, &entry_ids).await?;
                let local = files_under(&hie, "data/bulk");
                cx.check(
                    "delivery.bulk.objects.store_staged.engine_keeps_nothing",
                    entry_ids.len() == 2
                        && served.len() == 2
                        && served.iter().all(|s| *s == 404)
                        && local.is_empty(),
                    format!("file route {served:?}; data/bulk holds {local:?}"),
                )?;

                hfs.release();
                let la = wait_load(&cx, &hie, "zs", "drop.zip!/a.ndjson", SETTLE).await?;
                let lb = wait_load(&cx, &hie, "zs", "drop.zip!/b.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.objects.store_staged.sent",
                    (la["sent"].as_i64(), lb["sent"].as_i64()),
                    (Some(1), Some(2)),
                )?;
                // The staged copies are archived like any object: moved out of
                // unpacked/ under the entry's load id.
                let want = vec![
                    format!("processed/{zid}-drop.zip"),
                    format!("processed/{}-drop.zip!/a.ndjson", la["id"]),
                    format!("processed/{}-drop.zip!/b.ndjson", lb["id"]),
                ];
                let mut want = want;
                want.sort();
                let keys = wait_keys(&cx, &s3, want.clone()).await?;
                cx.check_eq("delivery.bulk.objects.store_staged.cleared_after_receipts", keys, want)?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.objects.engine_staged")
            .caps(&["delivery.bulk.objects.engine_staged"])
            .about("a read-only bucket: a loose object goes pre-signed, the entries of a zip are kept under bulk_dir and served by the engine; nothing is written to the bucket, and the engine's copies go after the receipts")
            .run(|cx| async move {
                let secret = cx.canary("s3-secret");
                let s3 = cx.fake_s3("s3", "theirs", signed_by(&secret)).await?;
                let loose = ndjson(&[patient("c1")]);
                let a = ndjson(&[patient("e1")]);
                let b = ndjson(&[patient("e2"), patient("e3")]);
                s3.put_object("in/c.ndjson", loose.clone());
                s3.put_object("in/drop.zip", zip_of(&[("a.ndjson", &a), ("b.ndjson", &b)])?);
                let hfs = cx.fake_hfs().await?;
                hfs.bulk(|c| c.hold = true);
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                store_credential(&hie, "their-key", &secret).await?;
                create_source(
                    &hie,
                    object_source(
                        "es",
                        &s3,
                        json!({"credential": "their-key", "region": "eu-west-1", "read_only": true, "pattern": "*"}),
                        json!({}),
                    ),
                )
                .await?;
                wait_handed_over(&cx, &hfs, 3).await?;
                let loads = loads_by_name(&hie, "es").await?;
                let id_of = |n: &str| loads.get(n).and_then(|l| l["id"].as_i64()).unwrap_or_default();
                let (cid, aid, bid) = (id_of("c.ndjson"), id_of("drop.zip!/a.ndjson"), id_of("drop.zip!/b.ndjson"));
                let engine = format!("{}/bulk/", hie.url());
                let urls = output_urls(&hfs);
                let (own, store): (Vec<String>, Vec<String>) = urls.iter().cloned().partition(|u| u.starts_with(&engine));
                let mut own_ids: Vec<i64> = own
                    .iter()
                    .filter_map(|u| u.rsplit("/files/").next().and_then(|n| n.parse().ok()))
                    .collect();
                own_ids.sort();
                let mut want_ids = vec![aid, bid];
                want_ids.sort();
                cx.check(
                    "delivery.bulk.objects.engine_staged.mixed_manifest",
                    store.len() == 1
                        && without_query(&store[0]) == format!("{}/theirs/in/c.ndjson", s3.engine_endpoint())
                        && presigned(&store[0], "eu-west-1", "86400")
                        && own_ids == want_ids
                        && own.iter().all(|u| u.contains("/files/")),
                    format!("manifest URLs {:?} (loads c {cid}, a {aid}, b {bid})", urls.iter().map(|u| without_query(u)).collect::<Vec<_>>()),
                )?;
                let fetched = file_fetches(&hfs);
                let from_engine: BTreeMap<String, Vec<u8>> = fetched
                    .iter()
                    .filter(|f| f.url.starts_with(&engine) && f.status == 200)
                    .map(|f| (f.url.clone(), f.body.to_vec()))
                    .collect();
                let mut bodies: Vec<Vec<u8>> = from_engine.values().cloned().collect();
                bodies.sort();
                let mut want = vec![a.clone(), b.clone()];
                want.sort();
                let staged = files_under(&hie, "data/bulk");
                let mut open = Vec::new();
                for u in &own {
                    let r = hie.get(&path_of(u)).await?;
                    open.push((r.status, r.header("content-type").map(str::to_string)));
                }
                cx.check(
                    "delivery.bulk.objects.engine_staged.served",
                    bodies == want
                        && staged.len() == 2
                        && open.iter().all(|(s, ct)| *s == 200 && ct.as_deref() == Some("application/fhir+ndjson"))
                        && fetched.iter().any(|f| f.status == 200 && f.body.as_ref() == loose.as_slice()),
                    format!("served {open:?}; data/bulk holds {staged:?}"),
                )?;

                hfs.release();
                let lc = wait_load(&cx, &hie, "es", "c.ndjson", SETTLE).await?;
                let la = wait_load(&cx, &hie, "es", "drop.zip!/a.ndjson", SETTLE).await?;
                let lb = wait_load(&cx, &hie, "es", "drop.zip!/b.ndjson", SETTLE).await?;
                cx.check_eq(
                    "delivery.bulk.objects.engine_staged.sent",
                    (lc["sent"].as_i64(), la["sent"].as_i64(), lb["sent"].as_i64()),
                    (Some(1), Some(1), Some(2)),
                )?;
                let h = hie.clone();
                let paths: Vec<String> = own.iter().map(|u| path_of(u)).collect();
                cx.wait_until("the engine's copies gone", SETTLE, move || {
                    let (h, paths) = (h.clone(), paths.clone());
                    async move {
                        for p in &paths {
                            if h.get(p).await?.status != 404 {
                                return Ok(None);
                            }
                        }
                        Ok(files_under(&h, "data/bulk").is_empty().then_some(()))
                    }
                })
                .await?;
                cx.passed("delivery.bulk.objects.engine_staged.removed_after_receipts");
                cx.check(
                    "delivery.bulk.objects.engine_staged.bucket_untouched",
                    s3.writes().is_empty() && s3.keys() == ["in/c.ndjson", "in/drop.zip"],
                    format!("keys {:?}; writes {:?}", s3.keys(), s3.writes()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("delivery.bulk.objects.unshareable")
            .caps(&["delivery.bulk.objects.unshareable"])
            .about("an object taken from a bucket, refused, and retried after its source became a folder cannot be handed over: its record is rejected with the reason, the engine never serves it, and the folder's own files still go")
            .no_secrets_too()
            .run(|cx| async move {
                let s3 = cx
                    .fake_s3("s3-public", "open-data", Access::Public { writes: false })
                    .await?;
                s3.put_object("in/a.ndjson", ndjson(&[patient("u1")]));
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).start().await?;
                // The refusal echoes a URL with user information and a
                // signature: only its origin may be kept.
                let sig = cx.canary("echoed-signature");
                let origin = s3.engine_endpoint();
                let echoed = format!(
                    "http://reader:pw@{}/open-data/in/a.ndjson?X-Amz-Signature={sig}",
                    origin.trim_start_matches("http://")
                );
                hfs.faults.push(
                    |r| r.server == "hfs" && r.method == "POST" && r.path.ends_with("/$bulk-submit"),
                    Some(1),
                    Fault::StatusBody {
                        status: 422,
                        content_type: "application/fhir+json".into(),
                        body: json!({"resourceType": "OperationOutcome",
                            "issue": [{"severity": "error", "code": "processing",
                                       "diagnostics": format!("cannot read {echoed}")}]})
                        .to_string(),
                        headers: vec![],
                    },
                );
                create_source(
                    &hie,
                    object_source("ux", &s3, json!({"anonymous": true, "read_only": true}), json!({})),
                )
                .await?;
                let load = wait_load(&cx, &hie, "ux", "a.ndjson", SETTLE).await?;
                let id = load["id"].as_i64().unwrap_or_default();
                let recs = load_records(&hie, id).await?;
                let refused_reason = format!("HTTP 422: cannot read {origin}/…");
                cx.check(
                    "delivery.bulk.objects.unshareable.refusal_cut_to_origin",
                    recs.len() == 1
                        && recs[0]["status"] == "rejected"
                        && recs[0]["error"].as_str() == Some(refused_reason.as_str()),
                    format!("record: {:?}", recs.first().map(|r| (&r["status"], &r["error"]))),
                )?;
                // Refused at the kick-off: HFS fetched nothing.
                cx.check_eq(
                    "delivery.bulk.objects.unshareable.refused_once",
                    (hfs.manifest_kickoffs().len(), file_fetches(&hfs).len()),
                    (1, 0),
                )?;

                // The source becomes a folder; the object's load is retried.
                hie.write_file("inbox/ux/.keep", b"").await?;
                hie.put(
                    "/api/sources/ux",
                    folder_source("ux", "*.ndjson", "ndjson", "fhir_passthrough.py",
                                  json!({"method": "bulk_submit", "bulk_from": "source_objects"})),
                )
                .await?
                .ok_json(200)?;
                let retried = hie
                    .post_empty(&format!("/api/loads/{id}/retry"))
                    .await?
                    .ok_json(202)?;
                cx.check_eq(
                    "delivery.bulk.objects.unshareable.retried",
                    retried["retried"].as_i64(),
                    Some(1),
                )?;
                cx.drop_file(&hie, "ux", "inbox/ux/f.ndjson", &ndjson(&[patient("u2")])).await?;
                let lf = wait_load(&cx, &hie, "ux", "f.ndjson", SETTLE).await?;
                let (h, first) = (hie.clone(), refused_reason.clone());
                let recs = cx
                    .wait_until("the retried record settled again", SETTLE, move || {
                        let (h, first) = (h.clone(), first.clone());
                        async move {
                            let recs = load_records(&h, id).await?;
                            let settled = recs.iter().all(|r| {
                                r["status"] == "sent"
                                    || (r["status"] == "rejected" && r["error"].as_str() != Some(first.as_str()))
                            });
                            Ok(settled.then_some(recs))
                        }
                    })
                    .await?;
                let want = "cannot be handed over to the FHIR server: cannot hand in/a.ndjson over: the source no longer reads from a store";
                cx.check(
                    "delivery.bulk.objects.unshareable.rejected",
                    recs.len() == 1 && recs[0]["error_kind"] == "server" && recs[0]["error"].as_str() == Some(want),
                    format!("record: {:?}", recs.first().map(|r| (&r["error_kind"], &r["error"]))),
                )?;
                let all_urls = output_urls(&hfs);
                cx.check(
                    "delivery.bulk.objects.unshareable.never_served",
                    hfs.manifest_kickoffs().len() == 2
                        && !all_urls.iter().any(|u| u.ends_with(&format!("/files/{id}")))
                        && engine_file_statuses(&hie, &hfs, &[id]).await? == [404],
                    format!("manifest URLs {all_urls:?}"),
                )?;
                cx.check_eq(
                    "delivery.bulk.objects.unshareable.not_stalled",
                    (lf["status"].as_str(), lf["sent"].as_i64()),
                    (Some("done"), Some(1)),
                )?;
                let events = source_events(&hie, "ux").await?;
                let history: Vec<(String, String)> = events
                    .iter()
                    .filter(|e| e["record_id"] == recs[0]["id"])
                    .map(|e| {
                        (
                            e["kind"].as_str().unwrap_or_default().to_string(),
                            e["error_kind"].as_str().unwrap_or_default().to_string(),
                        )
                    })
                    .collect();
                let last = events
                    .iter()
                    .rfind(|e| e["kind"] == "record.rejected" && e["record_id"] == recs[0]["id"])
                    .and_then(|e| e["reason"].as_str())
                    .unwrap_or_default();
                cx.check(
                    "delivery.bulk.objects.unshareable.history",
                    history
                        == [
                            ("record.rejected".to_string(), "server".to_string()),
                            ("record.retried".to_string(), String::new()),
                            ("record.rejected".to_string(), "server".to_string()),
                        ]
                        && last == want
                        && of_kind(&events, "submission.refused").len() == 1,
                    format!("record history {history:?}; last reason {last:?}"),
                )?;
                Ok(())
            }),
    );
}
