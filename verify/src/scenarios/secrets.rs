//! Scenario group: secrets. `/api/secrets` (shapes, hints, strict bodies, name
//! rules, `used_by` and `409`), revision pickup, the key's sources and the
//! store's sealing (the wrong-key refusal names both key ids), the degraded
//! start, the build without a secret backend, and a canary sweep at `trace`.

use std::time::Duration;

use anyhow::Result;
use base64::Engine;
use serde_json::{Value, json};

use crate::fakes::{Reply, Req, Server, handler};
use crate::harness::{Ctx, InstanceBuilder};
use crate::instance::Hie;
use crate::registry::{Allow, Profile, Registry};
use crate::scn;

// ---- helpers shared with the auth group -------------------------------------

/// Starts an instance expected to refuse its start: waits for the process to
/// end, then (briefly) for `needle` to reach the captured log. Returns the
/// exit code and the log.
pub(crate) async fn refused_start(
    cx: &Ctx,
    b: InstanceBuilder,
    needle: &str,
) -> Result<(Option<i32>, String)> {
    let hie = b.no_wait().start().await?;
    ended(cx, &hie, needle).await
}

/// Waits for a started instance to end; its exit code and log.
async fn ended(cx: &Ctx, hie: &Hie, needle: &str) -> Result<(Option<i32>, String)> {
    let h = hie.clone();
    let code = cx
        .wait_until(
            "the refused start to exit",
            Duration::from_secs(30),
            move || {
                let h = h.clone();
                async move { Ok(h.exited().await) }
            },
        )
        .await?;
    // The pipes may still be draining.
    let h = hie.clone();
    let n = needle.to_string();
    let _ = cx
        .wait_until(
            "the refusal in the log",
            Duration::from_secs(3),
            move || {
                let h = h.clone();
                let n = n.clone();
                async move { Ok(h.log().contains(&n).then_some(())) }
            },
        )
        .await;
    Ok((code, hie.log().snapshot().join("\n")))
}

/// Restarts `hie` with `env` changes, expecting the start to be refused.
async fn restart_refused(
    cx: &Ctx,
    hie: &Hie,
    set: &[(&str, &str)],
    unset: &[&str],
    needle: &str,
) -> Result<(Option<i32>, String)> {
    if hie.is_running().await {
        hie.stop().await?;
    }
    let mark = hie.log().len();
    relaunch(hie, set, unset, false);
    hie.start().await?;
    let (code, _) = ended(cx, hie, needle).await?;
    let log = hie.log().snapshot()[mark..].join("\n");
    Ok((code, log))
}

/// Changes the environment of the next start.
fn relaunch(hie: &Hie, set: &[(&str, &str)], unset: &[&str], wait_ready: bool) {
    hie.update_launch(|l| {
        for k in unset {
            l.env.remove(*k);
        }
        for (k, v) in set {
            l.env.insert(k.to_string(), v.to_string());
        }
        l.wait_ready = wait_ready;
    });
}

/// Restarts `hie` with `env` changes, waiting until it serves.
async fn restart_with(hie: &Hie, set: &[(&str, &str)], unset: &[&str]) -> Result<()> {
    if hie.is_running().await {
        hie.stop().await?;
    }
    relaunch(hie, set, unset, true);
    hie.start().await
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(bytes))
}

/// The one-way key id the engine shows for a key: the first 8 bytes of
/// HKDF-SHA256 (no salt) expanded with `hie/secrets/v1/key-id`, in hex,
/// computed here independently of the engine.
pub(crate) fn key_id(base64_key: &str) -> String {
    use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE_NO_PAD};
    use hmac::{KeyInit, Mac};
    let text = base64_key.trim().trim_end_matches('=');
    let ikm = STANDARD_NO_PAD
        .decode(text)
        .or_else(|_| URL_SAFE_NO_PAD.decode(text))
        .expect("a base64 key");
    let mut extract = hmac::Hmac::<sha2::Sha256>::new_from_slice(&[0u8; 32]).expect("an HMAC key");
    extract.update(&ikm);
    let prk = extract.finalize().into_bytes();
    let mut expand = hmac::Hmac::<sha2::Sha256>::new_from_slice(&prk).expect("an HMAC key");
    expand.update(b"hie/secrets/v1/key-id");
    expand.update(&[1]);
    hex::encode(&expand.finalize().into_bytes()[..8])
}

/// A fresh key as the engine takes it: base64 of 32 random bytes.
fn new_key() -> String {
    base64::engine::general_purpose::STANDARD.encode(rand::random::<[u8; 32]>())
}

/// The refusal suffix naming both key ids.
fn ids(store: &str, instance: &str) -> String {
    format!("(store key {store}, this instance's key {instance})")
}

const EMPTY_LISTING: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>"#;

/// A bucket that lists nothing and records each request (its SigV4
/// `Authorization` names the access key id that signed it).
pub(crate) async fn fake_bucket(cx: &Ctx) -> Result<Server> {
    let server = Server::start(
        "bucket",
        cx.fake_bind(),
        cx.engine_host(),
        handler(|req: Req| async move {
            if req.method == "GET" {
                Reply::bytes(200, "application/xml", EMPTY_LISTING)
            } else {
                Reply::status(404)
            }
        }),
    )
    .await?;
    cx.observe(&server);
    Ok(server)
}

/// The access key ids that signed the bucket's requests, in order.
fn signers(bucket: &Server) -> Vec<String> {
    bucket
        .journal
        .all()
        .iter()
        .filter_map(|r| {
            let auth = r.header("authorization")?;
            let rest = auth.split("Credential=").nth(1)?;
            Some(rest.split('/').next()?.to_string())
        })
        .collect()
}

/// An S3 source on `bucket` with `access` (`credential` or `anonymous`).
fn s3_source(id: &str, bucket: &Server, access: Value, poll: u64) -> Value {
    let mut source = json!({"type": "s3", "bucket": "b", "region": "us-east-1",
        "endpoint": bucket.engine_url(), "poll_seconds": poll});
    source
        .as_object_mut()
        .unwrap()
        .extend(access.as_object().unwrap().clone());
    json!({"id": id, "name": id, "source": source, "format": "ndjson",
        "transform": "transforms/fhir_passthrough.py"})
}

fn aws(access_key_id: &str, secret: &str) -> Value {
    json!({"access_key_id": access_key_id, "secret_access_key": secret})
}

/// Creates a credential and answers its id.
async fn create(hie: &Hie, name: &str, value: Value) -> Result<String> {
    let r = hie
        .post(
            "/api/secrets",
            json!({"name": name, "kind": "aws", "value": value}),
        )
        .await?;
    let v = r.ok_json(201)?;
    Ok(v["id"].as_str().unwrap_or_default().to_string())
}

/// The open alerts of `source` of `kind`.
async fn open_alerts(hie: &Hie, source: &str, kind: &str) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/alerts?source={source}&open=true"))
        .await?;
    Ok(v["alerts"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|a| a["kind"] == kind)
        .collect())
}

/// Every alert of `source` of `kind`, open or not.
async fn alerts_of(hie: &Hie, source: &str, kind: &str) -> Result<Vec<Value>> {
    let v = hie
        .get_json(&format!("/api/alerts?source={source}&limit=1000"))
        .await?;
    Ok(v["alerts"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|a| a["kind"] == kind)
        .collect())
}

/// The store's key when the scenario fixes one: always on PostgreSQL (which
/// has no automatic key file), and wherever a scenario sets it.
fn keyed(cx: &Ctx, b: InstanceBuilder) -> InstanceBuilder {
    b.env("HIE_SECRET_KEY", &cx.secret_key())
}

const NO_KEY: &str = "the secret store has no key: set HIE_SECRET_KEY, HIE_SECRET_KEY_FILE or secrets.key_file, then restart the engine; its log has the detail";
const KEY_UNUSABLE: &str = "the secret key is malformed, cannot be read, or is not safe to use; the engine log has the detail";
const NO_BACKEND: &str =
    "this build has no secret backend (built without the secrets-native feature)";

const PRIVATE_S3: &str = "id: private\nname: Private\nsource:\n  type: s3\n  bucket: b\n  region: us-east-1\n  endpoint: http://127.0.0.1:9\n  credential: lab\nformat: ndjson\ntransform: transforms/fhir_passthrough.py\n";
const PRIVATE_FOLDER: &str = "id: private\nname: Private\nsource:\n  type: folder\n  path: inbox/private\n  poll_seconds: 3600\nformat: ndjson\ntransform: transforms/fhir_passthrough.py\n";
const INBOX: &str = "id: inbox\nname: Inbox\nsource:\n  type: folder\n  path: inbox/inbox\n  poll_seconds: 3600\nformat: ndjson\ntransform: transforms/fhir_passthrough.py\n";

pub fn register(r: &mut Registry) {
    r.add(
        scn!("secrets.crud.shapes")
            .caps(&["secrets.crud"])
            .about("credentials are created, listed by name, read, replaced (a new revision) and deleted; no answer carries a value; hint is the last four characters of the access key id")
            .smoke()
            .run(|cx| async move {
                let hie = keyed(&cx, cx.hie("hie")).start().await?;
                let secret = cx.canary("crud-secret");
                let r = hie
                    .post("/api/secrets", json!({"name": "lab-bucket", "kind": "aws", "value": aws("AKIAIOSFODNN7EXAMPLE", &secret)}))
                    .await?;
                cx.check_eq("secrets.crud.created_201", r.status, 201)?;
                let created = r.json()?;
                cx.check("secrets.crud.no_value", !r.text().contains("AKIAIOSFODNN7EXAMPLE") && created.get("value").is_none(), r.text())?;
                let id = created["id"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "secrets.crud.id_shape",
                    id.len() == 20 && id.starts_with("sec_") && id[4..].chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
                    &id,
                )?;
                cx.alias(&id, "<SECRET:lab-bucket>");
                cx.check_subset(
                    "secrets.crud.meta",
                    &created,
                    &json!({"name": "lab-bucket", "kind": "aws", "hint": "MPLE", "revision": 1, "used_by": []}),
                )?;
                cx.check(
                    "secrets.crud.iso_instants",
                    created["created_at"].as_str().is_some_and(|s| s.ends_with('Z')) && created["updated_at"].as_str() >= created["created_at"].as_str(),
                    created.to_string(),
                )?;
                let other = create(&hie, "archive", aws("AKIDARCHIVE", &cx.canary("crud-other"))).await?;
                cx.alias(&other, "<SECRET:archive>");
                let r = hie
                    .post("/api/secrets", json!({"name": "lab-bucket", "kind": "aws", "value": aws("AKIDOTHER", "x")}))
                    .await?;
                cx.check_eq("secrets.crud.name_in_use_409", (r.status, r.json()?["code"].clone()), (409, json!("name_in_use")))?;
                let list = hie.get_json("/api/secrets").await?;
                let names: Vec<&str> = list["secrets"].as_array().map(|a| a.iter().filter_map(|s| s["name"].as_str()).collect()).unwrap_or_default();
                cx.check_eq("secrets.crud.listed_by_name", names, vec!["archive", "lab-bucket"])?;
                let one = hie.get_json(&format!("/api/secrets/{id}")).await?;
                cx.check_eq("secrets.crud.get_equals_created", &one, &created)?;
                let r = hie.put(&format!("/api/secrets/{id}"), json!({"value": aws("AKIDROTATED2", &cx.canary("crud-rotated"))})).await?;
                let replaced = r.ok_json(200)?;
                cx.check_subset("secrets.crud.replace_new_revision", &replaced, &json!({"id": id, "name": "lab-bucket", "kind": "aws", "hint": "TED2", "revision": 2}))?;
                cx.check(
                    "secrets.crud.replace_keeps_created_at",
                    replaced["created_at"] == created["created_at"] && replaced["updated_at"].as_str() >= created["updated_at"].as_str(),
                    replaced.to_string(),
                )?;
                // A short access key id is its own hint.
                let short = hie.post("/api/secrets", json!({"name": "short", "kind": "aws", "value": aws("AK", "s")})).await?;
                cx.check_eq("secrets.crud.short_hint", short.ok_json(201)?["hint"].as_str(), Some("AK"))?;
                let mut statuses = Vec::new();
                for (m, p) in [("GET", "/api/secrets/sec_ffffffffffffffff"), ("PUT", "/api/secrets/sec_ffffffffffffffff"), ("DELETE", "/api/secrets/sec_ffffffffffffffff"), ("GET", "/api/secrets/lab-bucket")] {
                    let body = (m == "PUT").then(|| crate::target::Body::Json(json!({"value": aws("A", "b")})));
                    let r = hie.send(m, p, body, &[]).await?;
                    statuses.push((m, r.status, r.json()?["code"].clone()));
                }
                cx.check(
                    "secrets.crud.unknown_404",
                    statuses.iter().all(|(_, s, c)| *s == 404 && c == "secret_not_found"),
                    format!("{statuses:?}"),
                )?;
                let r = hie.delete(&format!("/api/secrets/{id}")).await?;
                cx.check_eq("secrets.crud.deleted_204", r.status, 204)?;
                cx.check_eq("secrets.crud.gone_404", hie.get(&format!("/api/secrets/{id}")).await?.status, 404)?;
                cx.golden("shapes", json!({"created": created, "replaced": replaced, "list": list}));
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.bodies.strict")
            .caps(&["secrets.bodies"])
            .about("a body with unknown members at any level, a missing or ill-typed field or a broken value rule is refused 400 invalid_body with a fixed sentence that never repeats what was sent")
            .run(|cx| async move {
                let hie = keyed(&cx, cx.hie("hie")).start().await?;
                let c = cx.canary("body-secret");
                let create_shape = r#"the body must be a JSON object {"name", "kind": "aws", "value": {"access_key_id", "secret_access_key"}} and nothing else"#;
                let replace_shape = r#"the body must be a JSON object {"value": {"access_key_id", "secret_access_key"}} and nothing else"#;
                // (body, expected field or the fixed sentence)
                let posts: Vec<(&str, String, Option<&str>, Option<&str>)> = vec![
                    ("no value", json!({"name": "lab", "kind": "aws"}).to_string(), Some("value"), None),
                    ("no name", json!({"kind": "aws", "value": aws("AKID", &c)}).to_string(), Some("name"), None),
                    ("no kind", json!({"name": "lab", "value": aws("AKID", &c)}).to_string(), Some("kind"), None),
                    ("unknown value member", json!({"name": "lab", "kind": "aws", "value": {"access_key_id": "AKID", "secret_access_key": "s", "session_token": c}}).to_string(), None, Some(create_shape)),
                    ("unknown top member", json!({"name": "lab", "kind": "aws", "value": aws("AKID", "s"), "note": c}).to_string(), None, Some(create_shape)),
                    ("unknown kind", json!({"name": "lab", "kind": "gcp", "value": aws("AKID", &c)}).to_string(), Some("kind"), None),
                    ("array field", json!({"name": "lab", "kind": "aws", "value": {"access_key_id": ["AKID"], "secret_access_key": c}}).to_string(), None, Some(create_shape)),
                    ("number field", json!({"name": c, "kind": "aws", "value": {"access_key_id": 5, "secret_access_key": "s"}}).to_string(), None, Some(create_shape)),
                    ("canary as member name", json!({c.clone(): 1}).to_string(), None, Some(create_shape)),
                    ("missing secret key", json!({"name": "lab", "kind": "aws", "value": {"access_key_id": "AKID"}}).to_string(), Some("secret_access_key"), None),
                    ("empty secret key", json!({"name": "lab", "kind": "aws", "value": aws("AKID", "")}).to_string(), Some("secret_access_key"), None),
                    ("whitespace in the value", json!({"name": "lab", "kind": "aws", "value": aws("AKID", &format!("{c} with spaces"))}).to_string(), Some("secret_access_key"), None),
                    ("non-ASCII value", json!({"name": "lab", "kind": "aws", "value": aws("AKID", &format!("{c}é"))}).to_string(), Some("secret_access_key"), None),
                    ("over 256 characters", json!({"name": "lab", "kind": "aws", "value": aws("AKID", &format!("{c}{}", "s".repeat(256)))}).to_string(), Some("secret_access_key"), None),
                    ("cut short", format!("{{\"name\": \"lab\", \"kind\": \"aws\", \"value\": {{\"secret_access_key\": \"{c}"), None, Some(create_shape)),
                    ("not an object", format!("[\"{c}\"]"), None, Some(create_shape)),
                ];
                let mut seen = Vec::new();
                let mut wrong = Vec::new();
                for (what, body, field, sentence) in &posts {
                    let r = hie
                        .send("POST", "/api/secrets", Some(crate::target::Body::Raw { bytes: body.clone().into_bytes(), content_type: Some("application/json".into()) }), &[])
                        .await?;
                    let text = r.text();
                    let v = r.json().unwrap_or(Value::Null);
                    let ok = r.status == 400
                        && v["code"] == "invalid_body"
                        && !text.contains(&c)
                        && field.is_none_or(|f| v["field"] == f)
                        && sentence.is_none_or(|s| v["error"] == s);
                    if !ok {
                        wrong.push(format!("{what}: {} {text}", r.status));
                    }
                    seen.push(json!({"case": what, "status": r.status, "body": v}));
                }
                cx.check("secrets.bodies.refused_400", wrong.is_empty(), format!("{wrong:#?}"))?;
                let list = hie.get_json("/api/secrets").await?;
                cx.check_eq("secrets.bodies.nothing_stored", list["secrets"].as_array().map(Vec::len), Some(0))?;
                // The same rules for a replace; and a name cannot change.
                let id = create(&hie, "lab", aws("AKID", &cx.canary("body-kept"))).await?;
                let mut wrong = Vec::new();
                for (what, body, sentence) in [
                    ("session token", json!({"value": {"access_key_id": "AKID", "secret_access_key": "s", "session_token": c}}), Some(replace_shape)),
                    ("rename", json!({"name": "renamed", "value": aws("AKID", "s")}), Some(replace_shape)),
                    ("kind", json!({"kind": "aws", "value": aws("AKID", "s")}), Some(replace_shape)),
                    ("no value", json!({}), None),
                ] {
                    let r = hie.put(&format!("/api/secrets/{id}"), body).await?;
                    let v = r.json().unwrap_or(Value::Null);
                    if r.status != 400 || v["code"] != "invalid_body" || r.text().contains(&c) || sentence.is_some_and(|s| v["error"] != s) {
                        wrong.push(format!("{what}: {} {}", r.status, r.text()));
                    }
                    seen.push(json!({"case": format!("replace: {what}"), "status": r.status, "body": v}));
                }
                cx.check("secrets.bodies.replace_refused_400", wrong.is_empty(), format!("{wrong:#?}"))?;
                let kept = hie.get_json(&format!("/api/secrets/{id}")).await?;
                cx.check_eq("secrets.bodies.replace_left_revision", kept["revision"].as_i64(), Some(1))?;
                cx.golden("refusals", Value::Array(seen));
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.names.rules")
            .caps(&["secrets.names"])
            .about("a name is 1 to 64 characters, unique, with no whitespace around it, no control characters, and not starting with sec_")
            .run(|cx| async move {
                let hie = keyed(&cx, cx.hie("hie")).start().await?;
                let long = "x".repeat(64);
                let mut wrong = Vec::new();
                for good in [long.as_str(), "a", "Lab bucket (EU)", "sec-1", "Sec_upper", "ünïcode"] {
                    let r = hie.post("/api/secrets", json!({"name": good, "kind": "aws", "value": aws("AKIDNAME", "s")})).await?;
                    if r.status != 201 || r.json()?["name"] != good {
                        wrong.push(format!("{good:?}: {} {}", r.status, r.text()));
                    }
                }
                cx.check("secrets.names.accepted", wrong.is_empty(), format!("{wrong:#?}"))?;
                let too_long = "x".repeat(65);
                let mut wrong = Vec::new();
                for bad in ["", "  ", too_long.as_str(), " lab", "lab ", "lab\n", "a\u{7}b", "sec_x", "sec_0123456789abcdef"] {
                    let r = hie.post("/api/secrets", json!({"name": bad, "kind": "aws", "value": aws("AKIDNAME", "s")})).await?;
                    let v = r.json().unwrap_or(Value::Null);
                    if r.status != 400 || v["code"] != "invalid_body" || v["field"] != "name" {
                        wrong.push(format!("{bad:?}: {} {}", r.status, r.text()));
                    }
                }
                cx.check("secrets.names.refused", wrong.is_empty(), format!("{wrong:#?}"))?;
                // A credential: value starting with sec_ is an id, anything else a name.
                let bucket = fake_bucket(&cx).await?;
                let r = hie.post("/api/sources", s3_source("by-name", &bucket, json!({"credential": "Lab bucket (EU)"}), 3600)).await?;
                cx.check_eq("secrets.names.reference_by_name", r.status, 201)?;
                let r = hie.post("/api/sources", s3_source("by-bad-id", &bucket, json!({"credential": "sec_ffffffffffffffff"}), 3600)).await?;
                cx.check_eq("secrets.names.unknown_id_refused", (r.status, r.json()?["code"].clone()), (400, json!("invalid_definition")))?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.used_by.conflict")
            .caps(&["secrets.used_by"])
            .about("sources registered for a credential show in used_by; deleting it answers 409 secret_in_use with them; a missing credential refuses the definition; a source that lets go releases it")
            .run(|cx| async move {
                let bucket = fake_bucket(&cx).await?;
                let hie = keyed(&cx, cx.hie("hie")).start().await?;
                let id = create(&hie, "lab", aws("AKIDLAB", &cx.canary("used-secret"))).await?;
                let r = hie.post("/api/sources", s3_source("drops", &bucket, json!({"credential": "missing"}), 3600)).await?;
                let v = r.json()?;
                cx.check(
                    "secrets.used_by.missing_refused",
                    r.status == 400 && v["code"] == "invalid_definition" && v["error"].as_str().is_some_and(|e| e.contains("no credential named missing")),
                    v.to_string(),
                )?;
                cx.check_eq("secrets.used_by.refused_not_saved", hie.get("/api/sources/drops").await?.status, 404)?;
                hie.post("/api/sources", s3_source("drops", &bucket, json!({"credential": "lab"}), 3600)).await?.ok_json(201)?;
                hie.post("/api/sources", s3_source("by-id", &bucket, json!({"credential": id}), 3600)).await?.ok_json(201)?;
                let meta = hie.get_json(&format!("/api/secrets/{id}")).await?;
                cx.check_eq("secrets.used_by.listed", meta["used_by"].clone(), json!(["by-id", "drops"]))?;
                let r = hie.delete(&format!("/api/secrets/{id}")).await?;
                cx.check_eq(
                    "secrets.used_by.delete_409",
                    (r.status, r.json()?),
                    (409, json!({"error": "sources use this credential: by-id, drops", "code": "secret_in_use", "sources": ["by-id", "drops"]})),
                )?;
                // A second instance on the same store sees the credential and the
                // first instance's uses: it cannot delete it either.
                let mut other = keyed(&cx, cx.hie("hie-b"));
                if !cx.is_postgres() {
                    other = other.set("database", hie.path("data/hie.db").display().to_string());
                }
                let other = other.start().await?;
                let listed = other.get_json("/api/secrets").await?;
                cx.check_eq("secrets.used_by.shared_store_lists", listed["secrets"][0]["id"].as_str(), Some(id.as_str()))?;
                let r = other.delete(&format!("/api/secrets/{id}")).await?;
                cx.check_eq(
                    "secrets.used_by.other_instance_409",
                    (r.status, r.json()?["sources"].clone()),
                    (409, json!(["by-id", "drops"])),
                )?;
                other.stop().await?;
                // Replaced by a definition with no credential: released once its runner ends.
                hie.put("/api/sources/by-id", s3_source("by-id", &bucket, json!({"anonymous": true}), 3600)).await?.ok_json(200)?;
                let h = hie.clone();
                let path = format!("/api/secrets/{id}");
                let p = path.clone();
                cx.wait_until("by-id to release the credential", Duration::from_secs(20), move || {
                    let (h, p) = (h.clone(), p.clone());
                    async move { Ok((h.get_json(&p).await?["used_by"] == json!(["drops"])).then_some(())) }
                })
                .await?;
                cx.passed("secrets.used_by.released_on_replace");
                hie.delete("/api/sources/drops").await?;
                let h = hie.clone();
                cx.wait_until("the credential to be deletable", Duration::from_secs(20), move || {
                    let (h, p) = (h.clone(), path.clone());
                    async move {
                        let r = h.delete(&p).await?;
                        Ok((r.status == 204).then_some(()))
                    }
                })
                .await?;
                cx.passed("secrets.used_by.deletable_after_release");
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.revision.next_pass")
            .caps(&["secrets.revision"])
            .about("a replaced credential is used from the source's next pass, and signs with the new access key")
            .run(|cx| async move {
                let bucket = fake_bucket(&cx).await?;
                let hie = keyed(&cx, cx.hie("hie")).start().await?;
                let id = create(&hie, "lab", aws("AKIDFIRST", &cx.canary("rev-first"))).await?;
                hie.post("/api/sources", s3_source("lab-s3", &bucket, json!({"credential": "lab"}), 1)).await?.ok_json(201)?;
                let b = bucket.clone();
                cx.wait_until("a request signed with the first revision", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move { Ok(signers(&b).iter().any(|s| s == "AKIDFIRST").then_some(())) }
                })
                .await?;
                cx.passed("secrets.revision.first_used");
                hie.put(&format!("/api/secrets/{id}"), json!({"value": aws("AKIDSECOND", &cx.canary("rev-second"))})).await?.ok_json(200)?;
                let b = bucket.clone();
                cx.wait_until("a request signed with the second revision", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move { Ok(signers(&b).iter().any(|s| s == "AKIDSECOND").then_some(())) }
                })
                .await?;
                // Requests of later passes too, not just the first one.
                let b = bucket.clone();
                cx.wait_until("later passes signing", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move {
                        let s = signers(&b);
                        let first = s.iter().position(|x| x == "AKIDSECOND").unwrap_or(s.len());
                        Ok((s.len() >= first + 3).then_some(()))
                    }
                })
                .await?;
                let s = signers(&bucket);
                let first_new = s.iter().position(|x| x == "AKIDSECOND").unwrap_or(0);
                cx.check(
                    "secrets.revision.new_used_from_next_pass",
                    s[first_new..].iter().all(|x| x == "AKIDSECOND"),
                    format!("signers after the change: {:?}", &s[first_new..]),
                )?;
                cx.wait_log(&hie, "using the credential's current revision", Duration::from_secs(5)).await?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.revision.check_now")
            .caps(&["secrets.revision"])
            .about("a source that polls rarely uses a replaced credential at once with check-now")
            .run(|cx| async move {
                let bucket = fake_bucket(&cx).await?;
                let hie = keyed(&cx, cx.hie("hie")).start().await?;
                let id = create(&hie, "lab", aws("AKIDFIRST", &cx.canary("rev-first"))).await?;
                hie.post(
                    "/api/sources",
                    s3_source("lab-s3", &bucket, json!({"credential": "lab"}), 3600),
                )
                .await?
                .ok_json(201)?;
                let b = bucket.clone();
                cx.wait_until("the first pass", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move { Ok((!signers(&b).is_empty()).then_some(())) }
                })
                .await?;
                hie.put(
                    &format!("/api/secrets/{id}"),
                    json!({"value": aws("AKIDSECOND", &cx.canary("rev-second"))}),
                )
                .await?
                .ok_json(200)?;
                let seen = bucket.journal.len();
                hie.check_now("lab-s3").await?;
                let b = bucket.clone();
                cx.wait_until("the checked pass", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move { Ok((b.journal.len() > seen).then_some(())) }
                })
                .await?;
                let s = signers(&bucket);
                cx.check(
                    "secrets.revision.check_now_uses_new",
                    s[seen..].iter().all(|x| x == "AKIDSECOND")
                        && !s[..seen].contains(&"AKIDSECOND".to_string()),
                    format!("{s:?} (changed after {seen})"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.key.env")
            .caps(&["secrets.key.sources"])
            .about("HIE_SECRET_KEY gives the key: /health shows its one-way id, the same for the standard or URL-safe alphabet, with or without padding and whitespace")
            .run(|cx| async move {
                let key = new_key();
                let want = key_id(&key);
                let hie = cx.hie("hie").env("HIE_SECRET_KEY", &key).start().await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("secrets.key.health_key_id", h["secrets"].clone(), json!({"backend": "native", "available": true, "key_id": want}))?;
                create(&hie, "lab", aws("AKIDKEY", &cx.canary("key-env"))).await?;
                let url_safe = key.trim_end_matches('=').replace('+', "-").replace('/', "_");
                for variant in [format!("  {key}\n"), key.trim_end_matches('=').to_string(), url_safe] {
                    restart_with(&hie, &[("HIE_SECRET_KEY", &variant)], &[]).await?;
                    let h = hie.get_json("/health").await?;
                    cx.check_eq("secrets.key.same_key_any_spelling", h["secrets"]["key_id"].as_str(), Some(want.as_str()))?;
                    cx.check_eq("secrets.key.credentials_survive_restart", hie.get_json("/api/secrets").await?["secrets"].as_array().map(Vec::len), Some(1))?;
                }
                let log = hie.log().snapshot().join("\n");
                cx.check("secrets.key.key_not_logged", !log.contains(&key) && !log.contains(key.trim_end_matches('=')), "the key text appears in the log")?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.key.files")
            .caps(&["secrets.key.sources"])
            .about("HIE_SECRET_KEY_FILE (absolute, relative, a symbolic link) and secrets.key_file (relative to hie.yaml) give the same key; both may name the same file")
            .run(|cx| async move {
                let key = new_key();
                let want = key_id(&key);
                let hie = cx
                    .hie("hie")
                    .no_env("HIE_SECRET_KEY")
                    .file("keys/hie.key", format!("{key}\n"))
                    .prepare()
                    .await?;
                std::os::unix::fs::symlink(hie.path("keys/hie.key"), hie.path("keys/linked.key"))?;
                let abs = hie.path("keys/hie.key").display().to_string();
                let link = hie.path("keys/linked.key").display().to_string();
                relaunch(&hie, &[("HIE_SECRET_KEY_FILE", &abs)], &[], true);
                hie.start().await?;
                let mut got = vec![("absolute", hie.get_json("/health").await?["secrets"]["key_id"].clone())];
                create(&hie, "lab", aws("AKIDFILE", &cx.canary("key-file"))).await?;
                for (what, v) in [("relative", "keys/hie.key"), ("symbolic link", link.as_str())] {
                    restart_with(&hie, &[("HIE_SECRET_KEY_FILE", v)], &[]).await?;
                    got.push((what, hie.get_json("/health").await?["secrets"]["key_id"].clone()));
                }
                hie.stop().await?;
                hie.update_launch(|l| {
                    let mut secrets = serde_yaml::Mapping::new();
                    secrets.insert("key_file".into(), "keys/hie.key".into());
                    l.yaml.insert("secrets".into(), secrets.into());
                });
                restart_with(&hie, &[], &["HIE_SECRET_KEY_FILE"]).await?;
                got.push(("secrets.key_file", hie.get_json("/health").await?["secrets"]["key_id"].clone()));
                restart_with(&hie, &[("HIE_SECRET_KEY_FILE", &abs)], &[]).await?;
                got.push(("both, the same file", hie.get_json("/health").await?["secrets"]["key_id"].clone()));
                cx.check(
                    "secrets.key.file_key_id",
                    got.iter().all(|(_, id)| *id == json!(want)),
                    format!("wanted {want}: {got:?}"),
                )?;
                cx.check_eq("secrets.key.credentials_survive_restart", hie.get_json("/api/secrets").await?["secrets"].as_array().map(Vec::len), Some(1))?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.key.auto_file")
            .caps(&["secrets.key.auto"])
            .about("with no key and a SQLite file store, data/hie-secrets.key is made at the first start, 0600, and used again; the log warns it sits beside the database")
            .profiles(&[Profile::Sqlite])
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                let meta = std::fs::metadata(hie.path("data/hie-secrets.key"))?;
                use std::os::unix::fs::PermissionsExt;
                cx.check_eq("secrets.key.auto_mode_0600", meta.permissions().mode() & 0o777, 0o600)?;
                let text = std::fs::read_to_string(hie.path("data/hie-secrets.key"))?;
                cx.check("secrets.key.auto_is_a_key_line", text.len() == 45 && text.ends_with('\n'), format!("{} bytes", text.len()))?;
                let want = key_id(&text);
                cx.check_eq("secrets.key.auto_key_id", hie.get_json("/health").await?["secrets"]["key_id"].as_str(), Some(want.as_str()))?;
                cx.wait_log(&hie, "created the secret key", Duration::from_secs(5)).await?;
                create(&hie, "lab", aws("AKIDAUTO", &cx.canary("auto-secret"))).await?;
                hie.restart().await?;
                cx.check_eq("secrets.key.auto_reused", hie.get_json("/health").await?["secrets"]["key_id"].as_str(), Some(want.as_str()))?;
                cx.check_eq("secrets.key.auto_unchanged", std::fs::read_to_string(hie.path("data/hie-secrets.key"))?, text.clone())?;
                cx.wait_log(&hie, "sits on the same volume as the database", Duration::from_secs(5)).await?;
                cx.check_eq("secrets.key.credentials_survive_restart", hie.get_json("/api/secrets").await?["secrets"].as_array().map(Vec::len), Some(1))?;
                cx.check("secrets.key.key_not_logged", !hie.log().contains(text.trim()), "the automatic key appears in the log")?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.key.ambiguous_refused")
            .caps(&["secrets.key.refusals"])
            .about("a key set in more than one place (HIE_SECRET_KEY and a file, or two different files) refuses the start, naming the places and not the key")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let (k1, k2) = (new_key(), new_key());
                let base = |name: &str| {
                    cx.hie(name)
                        .file("keys/a.key", format!("{k1}\n"))
                        .file("keys/b.key", format!("{k2}\n"))
                };
                let cases = [
                    ("env and file", base("hie-1").env("HIE_SECRET_KEY", &k1).env("HIE_SECRET_KEY_FILE", "keys/a.key"), "HIE_SECRET_KEY, HIE_SECRET_KEY_FILE"),
                    ("env and secrets.key_file", base("hie-2").env("HIE_SECRET_KEY", &k1).set("secrets.key_file", "keys/a.key"), "HIE_SECRET_KEY, secrets.key_file"),
                    ("two files", base("hie-3").no_env("HIE_SECRET_KEY").env("HIE_SECRET_KEY_FILE", "keys/a.key").set("secrets.key_file", "keys/b.key"), "HIE_SECRET_KEY_FILE, secrets.key_file"),
                ];
                for (what, b, places) in cases {
                    let (code, log) = refused_start(&cx, b, "the key is set in more than one place").await?;
                    cx.check(
                        "secrets.key.ambiguous_refused",
                        code.is_some_and(|c| c != 0)
                            && log.contains(&format!("the key is set in more than one place ({places})"))
                            && log.contains(&ids("none", "ambiguous")),
                        format!("{what}: exit {code:?}\n{log}"),
                    )?;
                    cx.check("secrets.key.key_not_logged", !log.contains(&k1) && !log.contains(&k2), "a key appears in the refusal")?;
                }
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.key.auto_unsafe_refused")
            .caps(&["secrets.key.refusals"])
            .about("an automatic key file readable by others, or a symbolic link, refuses the start; an explicit key file may be either")
            .profiles(&[Profile::Sqlite])
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                use std::os::unix::fs::PermissionsExt;
                let key = new_key();
                let open = cx.hie("hie-open").file("data/hie-secrets.key", format!("{key}\n")).prepare().await?;
                std::fs::set_permissions(open.path("data/hie-secrets.key"), std::fs::Permissions::from_mode(0o644))?;
                relaunch(&open, &[], &[], false);
                open.start().await?;
                let (code, log) = ended(&cx, &open, "is not safe to use as the key").await?;
                cx.check(
                    "secrets.key.auto_unsafe_refused",
                    code.is_some_and(|c| c != 0) && log.contains("other users can read it (mode 644)") && log.contains(&ids("none", "unsafe")),
                    format!("mode 644: exit {code:?}\n{log}"),
                )?;
                let linked = cx.hie("hie-link").file("keys/real.key", format!("{key}\n")).prepare().await?;
                std::fs::set_permissions(linked.path("keys/real.key"), std::fs::Permissions::from_mode(0o600))?;
                std::os::unix::fs::symlink(linked.path("keys/real.key"), linked.path("data/hie-secrets.key"))?;
                relaunch(&linked, &[], &[], false);
                linked.start().await?;
                let (code, log) = ended(&cx, &linked, "is not safe to use as the key").await?;
                cx.check(
                    "secrets.key.auto_unsafe_refused",
                    code.is_some_and(|c| c != 0) && log.contains("it is a symbolic link") && log.contains(&ids("none", "unsafe")),
                    format!("symbolic link: exit {code:?}\n{log}"),
                )?;
                cx.check("secrets.key.key_not_logged", !log.contains(&key), "the key appears in the refusal")?;
                // Named explicitly, the same link (and a readable file) is taken.
                std::fs::set_permissions(linked.path("keys/real.key"), std::fs::Permissions::from_mode(0o644))?;
                let explicit = linked.path("data/hie-secrets.key").display().to_string();
                restart_with(&linked, &[("HIE_SECRET_KEY_FILE", &explicit)], &[]).await?;
                cx.check_eq("secrets.key.explicit_link_taken", linked.get_json("/health").await?["secrets"]["key_id"].as_str(), Some(key_id(&key).as_str()))?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.sealing.wrong_key_refused")
            .caps(&["secrets.sealing"])
            .about("the first start with a key seals the store; a later start with another, no, a malformed or an unreadable key is refused naming both key ids, never the key; the right key opens it again")
            .allow(Allow::NonZeroExit)
            .budget(60)
            .run(|cx| async move {
                let (k1, k2) = (new_key(), new_key());
                let (id1, id2) = (key_id(&k1), key_id(&k2));
                let hie = cx.hie("hie").env("HIE_SECRET_KEY", &k1).start().await?;
                let sid = create(&hie, "lab", aws("AKIDSEALED", &cx.canary("sealed-secret"))).await?;
                let cases: [KeyCase; 4] = [
                    ("another key", vec![("HIE_SECRET_KEY", k2.as_str())], vec![], ids(&id1, &id2)),
                    ("no key", vec![], vec!["HIE_SECRET_KEY"], ids(&id1, "none")),
                    ("a malformed key", vec![("HIE_SECRET_KEY", "not-a-key")], vec![], ids(&id1, "malformed")),
                    ("an unreadable key file", vec![("HIE_SECRET_KEY_FILE", "keys/missing.key")], vec!["HIE_SECRET_KEY"], ids(&id1, "unavailable")),
                ];
                let mut seen = Vec::new();
                for (what, set, unset, suffix) in &cases {
                    let (code, log) = restart_refused(&cx, &hie, set, unset, suffix).await?;
                    cx.check(
                        "secrets.sealing.refused_with_ids",
                        code.is_some_and(|c| c != 0) && log.contains(suffix.as_str()),
                        format!("{what}: exit {code:?}\n{log}"),
                    )?;
                    cx.check("secrets.sealing.key_not_logged", !log.contains(&k1) && !log.contains(&k2), format!("{what}: a key appears in the refusal"))?;
                    seen.push(what);
                }
                let (_, log) = restart_refused(&cx, &hie, &[("HIE_SECRET_KEY", &k2)], &["HIE_SECRET_KEY_FILE"], "sealed with another key").await?;
                cx.check(
                    "secrets.sealing.another_key_sentence",
                    log.contains("the store is sealed with another key: start this instance with the store's key; the engine never replaces the key of a sealed store"),
                    log,
                )?;
                restart_with(&hie, &[("HIE_SECRET_KEY", &k1)], &["HIE_SECRET_KEY_FILE"]).await?;
                let one = hie.get_json(&format!("/api/secrets/{sid}")).await?;
                cx.check_eq("secrets.sealing.right_key_opens", (one["name"].as_str(), hie.get_json("/health").await?["secrets"]["key_id"].as_str()), (Some("lab"), Some(id1.as_str())))?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.degraded.start")
            .caps(&["secrets.degraded"])
            .about("an unsealed store without a usable key starts: /api/secrets and credential definitions answer 503 secrets_unavailable with a fixed sentence and no path, sources naming a credential raise a credential alert; a restart with a key and the credential clears it")
            .budget(60)
            .run(|cx| async move {
                let bucket = fake_bucket(&cx).await?;
                let (b, sentence) = if cx.is_postgres() {
                    (cx.hie("hie").no_env("HIE_SECRET_KEY"), NO_KEY)
                } else {
                    (cx.hie("hie").env("HIE_SECRET_KEY", "not-a-key"), KEY_UNUSABLE)
                };
                let kept = s3_source("kept", &bucket, json!({"credential": "lab"}), 1);
                let hie = b.source(kept.clone()).start().await?;
                cx.wait_log(&hie, "secret store unavailable", Duration::from_secs(5)).await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("secrets.degraded.health", h["secrets"].clone(), json!({"backend": "native", "available": false, "key_id": null}))?;
                let root = cx.root().display().to_string();
                let body = json!({"name": "lab", "kind": "aws", "value": aws("AKIDLATER", "s")});
                let credential = s3_source("drops", &bucket, json!({"credential": "lab"}), 3600);
                let mut wrong = Vec::new();
                // (request, the source the sentence is about)
                for (m, p, b, about) in [
                    ("GET", "/api/secrets", None, None),
                    ("POST", "/api/secrets", Some(body.clone()), None),
                    ("GET", "/api/secrets/sec_0123456789abcdef", None, None),
                    ("PUT", "/api/secrets/sec_0123456789abcdef", Some(json!({"value": aws("A", "b")})), None),
                    ("DELETE", "/api/secrets/sec_0123456789abcdef", None, None),
                    ("POST", "/api/sources", Some(credential.clone()), Some("drops")),
                    ("PUT", "/api/sources/kept", Some(kept.clone()), Some("kept")),
                    ("POST", "/api/sources/test", Some(json!({"source": credential["source"]})), Some("test")),
                ] {
                    let r = hie.send(m, p, b.map(crate::target::Body::Json), &[]).await?;
                    let v = r.json().unwrap_or(Value::Null);
                    let error = match about {
                        None => sentence.to_string(),
                        Some(s) => format!("source {s}: credential lab: {sentence}"),
                    };
                    if r.status != 503 || v != json!({"error": error, "code": "secrets_unavailable"}) || r.text().contains(&root) {
                        wrong.push(format!("{m} {p}: {} {}", r.status, r.text()));
                    }
                }
                cx.check("secrets.degraded.answers_503", wrong.is_empty(), format!("{wrong:#?}"))?;
                cx.check_eq("secrets.degraded.refused_source_not_saved", hie.get("/api/sources/drops").await?.status, 404)?;
                let h = hie.clone();
                let alert = cx
                    .wait_until("a credential alert of kept", Duration::from_secs(20), move || {
                        let h = h.clone();
                        async move { Ok(open_alerts(&h, "kept", "credential").await?.into_iter().next()) }
                    })
                    .await?;
                let msg = alert["message"].as_str().unwrap_or_default().to_string();
                cx.check(
                    "secrets.degraded.credential_alert",
                    msg.contains(sentence) && msg.contains("credential lab") && !msg.contains(&root),
                    &msg,
                )?;
                // Fixed: a key, then the credential the source names.
                let key = new_key();
                restart_with(&hie, &[("HIE_SECRET_KEY", &key)], &[]).await?;
                cx.check_eq("secrets.degraded.recovered", hie.get_json("/health").await?["secrets"]["available"].clone(), json!(true))?;
                create(&hie, "lab", aws("AKIDLATER", &cx.canary("degraded-secret"))).await?;
                let h = hie.clone();
                cx.wait_until("the credential alert to clear", Duration::from_secs(20), move || {
                    let h = h.clone();
                    async move { Ok(open_alerts(&h, "kept", "credential").await?.is_empty().then_some(())) }
                })
                .await?;
                let all = alerts_of(&hie, "kept", "credential").await?;
                cx.check(
                    "secrets.degraded.alert_cleared",
                    all.iter().any(|a| a["id"] == alert["id"] && a["cleared_reason"].as_str().is_some_and(|r| r.contains("credential loaded"))),
                    format!("{all:?}"),
                )?;
                let b = bucket.clone();
                cx.wait_until("a request signed with the stored credential", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move { Ok(signers(&b).iter().any(|s| s == "AKIDLATER").then_some(())) }
                })
                .await?;
                cx.passed("secrets.degraded.credential_used_after_fix");
                Ok(())
            }),
    );

    // ---- the build without a secret backend ------------------------------

    r.add(
        scn!("secrets.no_backend.routes")
            .caps(&["secrets.no_backend.api"])
            .about("a build without a secret backend: /health says backend none, every credential route answers 503, a credential definition is refused 400, key variables are named as ignored")
            .profiles(&[Profile::NoSecrets])
            .run(|cx| async move {
                let bucket = fake_bucket(&cx).await?;
                let hie = cx.hie("hie").env("HIE_SECRET_KEY", &new_key()).start().await?;
                let h = hie.get_json("/health").await?;
                cx.check_eq("secrets.no_backend.health", h["secrets"].clone(), json!({"backend": "none", "available": false, "key_id": null}))?;
                cx.wait_log(&hie, "HIE_SECRET_KEY set but ignored", Duration::from_secs(5)).await?;
                let body = json!({"name": "lab", "kind": "aws", "value": aws("AKID", "s")});
                let mut wrong = Vec::new();
                for (m, p, b) in [
                    ("GET", "/api/secrets", None),
                    ("POST", "/api/secrets", Some(body.clone())),
                    ("GET", "/api/secrets/sec_0123456789abcdef", None),
                    ("PUT", "/api/secrets/sec_0123456789abcdef", Some(json!({"value": aws("A", "b")}))),
                    ("DELETE", "/api/secrets/sec_0123456789abcdef", None),
                ] {
                    let r = hie.send(m, p, b.map(crate::target::Body::Json), &[]).await?;
                    if r.status != 503 || r.json().unwrap_or(Value::Null) != json!({"error": NO_BACKEND, "code": "secrets_unavailable"}) {
                        wrong.push(format!("{m} {p}: {} {}", r.status, r.text()));
                    }
                }
                cx.check("secrets.no_backend.routes_503", wrong.is_empty(), format!("{wrong:#?}"))?;
                let def = s3_source("drops", &bucket, json!({"credential": "lab"}), 3600);
                let r = hie.post("/api/sources", def.clone()).await?;
                let v = r.json()?;
                cx.check(
                    "secrets.no_backend.definition_refused",
                    r.status == 400 && v["code"] == "invalid_definition" && v["error"].as_str().is_some_and(|e| e.contains("needs a secret store")),
                    v.to_string(),
                )?;
                let r = hie.post("/api/sources/test", json!({"source": def["source"]})).await?;
                cx.check_eq("secrets.no_backend.test_503", (r.status, r.json()?["code"].clone()), (503, json!("secrets_unavailable")))?;
                let r = hie.post("/api/sources", s3_source("open", &bucket, json!({"anonymous": true}), 3600)).await?;
                cx.check_eq("secrets.no_backend.anonymous_allowed", r.status, 201)?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.no_backend.skipped_file")
            .caps(&["secrets.no_backend.skipped"])
            .about("a build without a secret backend skips a source file that names a credential: hie check lists it, the start raises a definition alert naming the file, and the first clean start clears it")
            .profiles(&[Profile::NoSecrets])
            .run(|cx| async move {
                let check = cx
                    .hie("check")
                    .source_file("private.yaml", PRIVATE_S3)
                    .source_file("inbox.yaml", INBOX)
                    .args(&["check"])
                    .run_to_end()
                    .await?;
                cx.check(
                    "secrets.no_backend.check_lists_skipped",
                    check.code == Some(0)
                        && check.stdout.lines().any(|l| l.starts_with("skipped ") && l.contains("private.yaml") && l.contains("needs a secret store")),
                    check.all(),
                )?;
                let hie = cx
                    .hie("hie")
                    .source_file("private.yaml", PRIVATE_S3)
                    .source_file("inbox.yaml", INBOX)
                    .start()
                    .await?;
                let sources = hie.get_json("/api/sources").await?;
                let ids: Vec<&str> = sources["sources"].as_array().map(|a| a.iter().filter_map(|s| s["id"].as_str()).collect()).unwrap_or_default();
                cx.check_eq("secrets.no_backend.others_start", ids, vec!["inbox"])?;
                let raised = open_alerts(&hie, "private", "definition").await?;
                cx.check(
                    "secrets.no_backend.definition_alert",
                    raised.len() == 1
                        && raised[0]["message"].as_str().is_some_and(|m| m.contains("private.yaml") && m.contains("needs a secret store") && m.ends_with("the file is skipped")),
                    format!("{raised:?}"),
                )?;
                cx.check(
                    "secrets.no_backend.skip_logged",
                    hie.log().contains("private.yaml") && hie.log().contains("the file is skipped"),
                    "the skip is not in the log",
                )?;
                // A restart that still skips it keeps the one alert.
                hie.restart().await?;
                let again = alerts_of(&hie, "private", "definition").await?;
                cx.check_eq("secrets.no_backend.one_alert_per_instance", again.len(), 1)?;
                std::fs::write(hie.path("sources/private.yaml"), PRIVATE_FOLDER)?;
                hie.restart().await?;
                let after = alerts_of(&hie, "private", "definition").await?;
                cx.check(
                    "secrets.no_backend.cleared_on_clean_start",
                    after.len() == 1
                        && after[0]["id"] == raised[0]["id"]
                        && !after[0]["cleared_at"].is_null()
                        && after[0]["cleared_reason"] == "private: its definition is no longer skipped",
                    format!("{after:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.no_backend.per_instance")
            .caps(&["secrets.no_backend.skipped"])
            .about("each instance raises its own definition alert for a file it skips, and only the instance that raised one clears it")
            .profiles(&[Profile::NoSecrets])
            .run(|cx| async move {
                let a = cx
                    .hie("hie-a")
                    .source_file("private.yaml", PRIVATE_S3)
                    .source_file("inbox.yaml", INBOX)
                    .start()
                    .await?;
                a.stop().await?;
                let b = cx.hie("hie-b").same_dir_as(&a).start().await?;
                let open = open_alerts(&b, "private", "definition").await?;
                cx.check_eq("secrets.no_backend.one_alert_each", open.len(), 2)?;
                b.stop().await?;
                std::fs::write(a.path("sources/private.yaml"), PRIVATE_FOLDER)?;
                a.start().await?;
                let open = open_alerts(&a, "private", "definition").await?;
                let all = alerts_of(&a, "private", "definition").await?;
                cx.check(
                    "secrets.no_backend.only_own_cleared",
                    open.len() == 1 && all.len() == 2 && all.iter().filter(|x| !x["cleared_at"].is_null()).count() == 1,
                    format!("open {open:?}\nall {all:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("secrets.canary.trace")
            .caps(&["secrets.canary"])
            .about("a credential's value appears in no answer, log line (at trace), source file or store byte, through create, refusals, replace, a connection test and signed passes; nor does the key")
            .budget(60)
            .run(|cx| async move {
                let bucket = fake_bucket(&cx).await?;
                let key = new_key();
                let hie = cx.hie("hie").env("HIE_SECRET_KEY", &key).log("trace").start().await?;
                let c = cx.canary("trace-secret");
                let id = create(&hie, "lab", aws("AKIDCANARY", &c)).await?;
                for body in [
                    format!(r#"{{"name": "bad", "kind": "aws", "value": {{"secret_access_key": "{c}", "x": 1}}}}"#),
                    format!(r#"{{"name": "bad", "kind": "aws", "value": {{"secret_access_key": "{c}""#),
                ] {
                    let r = hie.send("POST", "/api/secrets", Some(crate::target::Body::Raw { bytes: body.into_bytes(), content_type: Some("application/json".into()) }), &[]).await?;
                    cx.check_eq("secrets.canary.refused", r.status, 400)?;
                }
                let c2 = cx.canary("trace-secret-2");
                hie.put(&format!("/api/secrets/{id}"), json!({"value": aws("AKIDCANARY2", &c2)})).await?.ok_json(200)?;
                let def = s3_source("lab-s3", &bucket, json!({"credential": "lab"}), 1);
                hie.post("/api/sources/test", json!({"source": def["source"]})).await?;
                hie.post("/api/sources", def).await?.ok_json(201)?;
                let b = bucket.clone();
                cx.wait_until("two signed passes", Duration::from_secs(20), move || {
                    let b = b.clone();
                    async move { Ok((signers(&b).iter().filter(|s| *s == "AKIDCANARY2").count() >= 2).then_some(())) }
                })
                .await?;
                for path in ["/api/secrets", &format!("/api/secrets/{id}"), "/api/sources", "/api/sources/lab-s3", "/api/alerts", "/api/events?limit=1000", "/api/monitoring/status", "/health", "/metrics"] {
                    hie.get(path).await?;
                }
                cx.check("secrets.canary.log_at_trace", hie.log().contains("TRACE"), "the log is not at trace")?;
                cx.check("secrets.canary.revision_logged", hie.log().contains("using the credential's current revision"), "no credential pickup logged")?;
                let log = hie.log().snapshot().join("\n");
                cx.check("secrets.canary.key_not_logged", !log.contains(&key) && !log.contains(key.trim_end_matches('=')), "the key appears in the log")?;
                if !cx.is_postgres() {
                    let mut store = Vec::new();
                    for f in ["data/hie.db", "data/hie.db-wal"] {
                        store.extend(std::fs::read(hie.path(f)).unwrap_or_default());
                    }
                    cx.check("secrets.canary.key_not_stored", !store.windows(key.len()).any(|w| w == key.as_bytes()), "the key is in the store")?;
                }
                // The value itself is swept by the canary oracle in every channel.
                cx.passed("secrets.canary.swept");
                Ok(())
            }),
    );
    // scaffold: new scenarios go above this line
}

/// A restart with another key: what it is, the variables set and unset, and
/// the ids the refusal must name.
type KeyCase<'a> = (
    &'static str,
    Vec<(&'static str, &'a str)>,
    Vec<&'static str>,
    String,
);

#[cfg(test)]
mod tests {
    #[test]
    fn key_id_matches_the_known_answer_in_every_spelling() {
        let key = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
        assert_eq!(super::key_id(key), "d024517e26f979f8");
        assert_eq!(super::key_id(key.trim_end_matches('=')), "d024517e26f979f8");
        assert_eq!(super::key_id(&format!(" {key}\n")), "d024517e26f979f8");
    }
}
