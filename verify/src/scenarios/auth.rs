//! Scenario group: auth. The API behind bearer tokens (auth off, `401` on every
//! `/api` route, the scope matrix across `scope`/`scp`/`roles`, the token
//! checks, JWKS refresh and rotation, the pause's subject) and the engine's own
//! client-credentials identity towards HFS (refused partial settings, caching,
//! renewal, discard on `401`/`403`, outage, echoed secrets).

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Result;
use jsonwebtoken::Algorithm;
use serde_json::{Value, json};

use crate::fakes::idp::{
    AUDIENCE, CLIENT_ID, DEFAULT_KID, FakeIdp, ISSUER, RsaKey, SigningKey, TokenMode, tamper,
};
use crate::fakes::{Fault, Req};
use crate::harness::{Ctx, InstanceBuilder, lab_folder_source};
use crate::instance::Hie;
use crate::registry::{Allow, Registry};
use crate::scenarios::secrets::refused_start;
use crate::scn;

const READ: &str = "hie/read";
const MANAGE: &str = "hie/manage";
const TRANSFORMS: &str = "hie/transforms";
const ALL: &str = "hie/*";

/// An instance that requires bearer tokens from `idp`, refreshing its JWKS
/// at most once per second unless the scenario sets a longer interval.
fn with_auth(b: InstanceBuilder, idp: &FakeIdp) -> InstanceBuilder {
    let observer = idp.clone();
    b.observer(move || observer.current_token(READ))
        .env("HIE_AUTH_ENABLED", "true")
        .env("HIE_AUTH_JWKS_URL", &idp.jwks_url())
        .env("HIE_AUTH_ISSUER", ISSUER)
        .env("HIE_AUTH_AUDIENCE", AUDIENCE)
        .env("HIE_AUTH_JWKS_MIN_REFRESH_INTERVAL", "1")
}

/// The scope a request needs, as `docs/api.md` states it: every method on
/// `/api/secrets` needs `hie/manage`; other reads `hie/read`; saving a
/// transform `hie/transforms`; every other change `hie/manage`.
fn required(method: &str, template: &str) -> &'static str {
    if template == "/api/secrets" || template.starts_with("/api/secrets/") {
        return MANAGE;
    }
    if method == "GET" {
        return READ;
    }
    if method == "PUT" && template == "/api/transforms/{name}" {
        return TRANSFORMS;
    }
    MANAGE
}

/// Whether `scopes` grant `required`: `hie/*` everything, either write scope
/// also reads.
fn grants(scopes: &[&str], required: &str) -> bool {
    scopes.iter().any(|s| {
        *s == ALL || *s == required || (required == READ && (*s == MANAGE || *s == TRANSFORMS))
    })
}

/// Every `/api` method and path the router declares, from the engine's source.
fn api_routes(cx: &Ctx) -> Result<Vec<(String, String)>> {
    let surface = crate::coverage::extract(&cx.env().repo)?;
    let routes: Vec<(String, String)> = surface
        .decls
        .keys()
        .filter_map(|k| k.strip_prefix("route:"))
        .filter_map(|r| r.split_once(' '))
        .filter(|(_, p)| p.starts_with("/api"))
        .map(|(m, p)| (m.to_string(), p.to_string()))
        .collect();
    Ok(routes)
}

/// A concrete path for a route template: the named source, transform, rule
/// and credential exist where `ids` says so; other ids are unknown.
fn concrete(template: &str, ids: &BTreeMap<&str, String>) -> String {
    let mut out = Vec::new();
    let segs: Vec<&str> = template.split('/').collect();
    for (i, seg) in segs.iter().enumerate() {
        if seg.starts_with('{') {
            let family = segs.get(i - 1).copied().unwrap_or_default();
            let v = ids
                .get(family)
                .cloned()
                .unwrap_or_else(|| "999999".to_string());
            out.push(v);
        } else {
            out.push(seg.to_string());
        }
    }
    out.join("/")
}

/// A body that would change something if the request were let through.
fn body_for(method: &str, template: &str) -> Option<Value> {
    let src = json!({"id": "hv-created", "name": "Created by a refused request",
        "source": {"type": "folder", "path": "inbox/hv-created", "pattern": "*.csv", "poll_seconds": 3600},
        "format": "csv", "transform": "transforms/lab_results.py"});
    Some(match (method, template) {
        ("POST", "/api/sources") => src,
        ("PUT", "/api/sources/{id}") => {
            let mut d = lab_folder_source("hv-src");
            d["name"] = "Renamed by a refused request".into();
            d
        }
        ("POST", "/api/sources/test") => json!({"source": {"type": "folder", "path": "inbox"}}),
        ("POST", "/api/sources/{id}/pause") => json!({"by": "a refused request"}),
        ("POST", "/api/sources/{id}/manifests") => {
            json!({"manifest_url": "http://127.0.0.1:9/manifest.json"})
        }
        ("PUT", "/api/transforms/{name}") => {
            json!({"code": "def transform(record, context):\n    return []\n"})
        }
        ("POST", "/api/transforms/{name}/try") => json!({"records": [{"a": "1"}]}),
        ("POST", "/api/alert-rules") => {
            json!({"source_id": "hv-src", "condition": "silence", "threshold": "2h"})
        }
        ("PUT", "/api/alert-rules/{id}") => {
            json!({"source_id": "hv-src", "condition": "silence", "threshold": "9h", "enabled": false})
        }
        ("POST", "/api/secrets") => json!({"name": "hv-refused", "kind": "aws",
            "value": {"access_key_id": "AKIDREFUSED", "secret_access_key": "refused-value"}}),
        ("PUT", "/api/secrets/{id}") => json!({"value": {"access_key_id": "AKIDREFUSED2",
            "secret_access_key": "refused-value-2"}}),
        ("POST", "/api/records/{id}/reprocess") => json!({}),
        ("POST", "/api/loads/{file_id}/retry") => json!({}),
        _ => return None,
    })
}

async fn send(
    api: &crate::target::ApiClient,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> Result<crate::target::Resp> {
    api.send(method, path, body.map(crate::target::Body::Json), &[])
        .await
}

/// What a client with every scope sees: the state a refused request must not
/// change.
async fn snapshot(hie: &Hie, admin: &crate::target::ApiClient) -> Result<Value> {
    let sources = admin.get_json("/api/sources").await?;
    let sources: Vec<Value> = sources["sources"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|s| json!({"id": s["id"], "name": s["name"], "paused": s["paused"], "definition": s["definition"]}))
        .collect();
    let transforms = admin.get_json("/api/transforms").await?;
    let rules = admin.get_json("/api/alert-rules").await?;
    let secrets = admin.get_json("/api/secrets").await?;
    let mut files = BTreeMap::new();
    for dir in ["sources", "transforms"] {
        for f in hie.list(dir).await {
            let bytes = hie
                .read_file(&format!("{dir}/{f}"))
                .await
                .unwrap_or_default();
            files.insert(
                format!("{dir}/{f}"),
                crate::scenarios::secrets::sha256_hex(&bytes),
            );
        }
    }
    Ok(
        json!({"sources": sources, "transforms": transforms, "rules": rules,
              "secrets": secrets, "files": files}),
    )
}

fn bearer_of(r: &Req) -> Option<String> {
    r.bearer().map(str::to_string)
}

pub fn register(r: &mut Registry) {
    r.add(
        scn!("auth.off.warns_and_stays_open")
            .caps(&["auth.off"])
            .about("without HIE_AUTH_ENABLED=true the API is open and the start logs a warning")
            .smoke()
            .no_secrets_too()
            .run(|cx| async move {
                let hie = cx.hie("hie").start().await?;
                cx.wait_log(&hie, "API authentication is off", Duration::from_secs(10))
                    .await?;
                cx.passed("auth.off.warning");
                let r = hie.get("/api/sources").await?;
                cx.check_eq("auth.off.api_open", r.status, 200)?;
                // A value other than true or 1 leaves it off too.
                let other = cx
                    .hie("hie-yes")
                    .env("HIE_AUTH_ENABLED", "yes")
                    .env("HIE_AUTH_JWKS_URL", "http://127.0.0.1:9/jwks")
                    .start()
                    .await?;
                cx.wait_log(&other, "API authentication is off", Duration::from_secs(10))
                    .await?;
                let r = other.get("/api/sources").await?;
                cx.check_eq("auth.off.only_true_enables", r.status, 200)?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.bearer.every_api_route")
            .caps(&["auth.bearer.required"])
            .about("with auth on, every /api route answers 401 with WWW-Authenticate: Bearer without a token; /health and /metrics stay open")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                let hie = with_auth(cx.hie("hie"), &idp).start().await?;
                cx.wait_log(&hie, "API authentication on", Duration::from_secs(10))
                    .await?;
                cx.passed("auth.bearer.on_logged");
                let routes = api_routes(&cx)?;
                cx.check(
                    "auth.bearer.routes_found",
                    routes.len() >= 30 && routes.iter().any(|(_, p)| p == "/api/secrets/{id}"),
                    format!("the router's /api routes were not all found: {routes:?}"),
                )?;
                let ids = BTreeMap::new();
                let mut wrong = Vec::new();
                for (method, template) in &routes {
                    let path = concrete(template, &ids);
                    let r = send(&hie.api(), method, &path, body_for(method, template)).await?;
                    let body = r.json().unwrap_or(Value::Null);
                    if r.status != 401
                        || r.header("www-authenticate") != Some("Bearer")
                        || body["error"] != "missing bearer token"
                    {
                        wrong.push(format!("{method} {path} → {} {:?} {body}", r.status, r.header("www-authenticate")));
                    }
                }
                cx.check("auth.bearer.missing_401", wrong.is_empty(), format!("{wrong:#?}"))?;
                // Another scheme, or an empty bearer, is not a token either.
                for (what, value) in [("basic", "Basic aGllOmhpZQ=="), ("empty", "Bearer "), ("lowercase scheme", "bearer x.y.z")] {
                    let r = hie.send("GET", "/api/sources", None, &[("authorization", value)]).await?;
                    cx.check(
                        "auth.bearer.not_a_bearer_401",
                        r.status == 401 && r.header("www-authenticate") == Some("Bearer"),
                        format!("{what}: {} {}", r.status, r.text()),
                    )?;
                }
                let health = hie.get("/health").await?;
                let metrics = hie.get("/metrics").await?;
                cx.check_eq("auth.bearer.probes_open", (health.status, metrics.status), (200, 200))?;
                let r = hie.as_token(&idp.token(READ)).get("/api/sources").await?;
                cx.check_eq("auth.bearer.valid_token_200", r.status, 200)?;
                cx.golden("missing_token", json!({"status": 401, "www-authenticate": "Bearer",
                    "body": hie.get("/api/loads").await?.json()?}));
                Ok(())
            }),
    );

    r.add(
        scn!("auth.scope.matrix")
            .caps(&["auth.scope.matrix", "auth.scope.no_side_effects"])
            .about("every /api route against hie/read, hie/manage, hie/transforms, hie/*, an HFS-only scope and no scope: 403 with required when not granted, and nothing changes")
            .budget(60)
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                let hie = with_auth(cx.hie("hie"), &idp)
                    .source(lab_folder_source("hv-src"))
                    .start()
                    .await?;
                let admin = hie.as_token(&idp.token(ALL));
                // Something for every family to aim at.
                let rule = admin
                    .get_json("/api/alert-rules?source=hv-src")
                    .await?;
                let rule_id = rule["rules"][0]["id"].as_i64().or_else(|| rule[0]["id"].as_i64());
                let secret = admin
                    .post("/api/secrets", json!({"name": "hv-kept", "kind": "aws",
                        "value": {"access_key_id": "AKIDKEPT", "secret_access_key": cx.canary("matrix-secret")}}))
                    .await?;
                cx.check_eq("auth.scope.setup_secret", secret.status, 201)?;
                let mut ids = BTreeMap::new();
                ids.insert("sources", "hv-src".to_string());
                ids.insert("transforms", "lab_results".to_string());
                ids.insert("secrets", secret.json()?["id"].as_str().unwrap_or_default().to_string());
                if let Some(id) = rule_id {
                    ids.insert("alert-rules", id.to_string());
                }
                let routes = api_routes(&cx)?;
                let tokens: Vec<(&str, Vec<&str>, String)> = vec![
                    ("read", vec!["openid", READ], idp.token(&format!("openid {READ}"))),
                    ("manage", vec![MANAGE], idp.token(MANAGE)),
                    ("transforms", vec![TRANSFORMS], idp.token(TRANSFORMS)),
                    ("all", vec![ALL], idp.token(ALL)),
                    ("hfs-only", vec!["system/*.cruds"], idp.token("system/*.cruds")),
                    ("none", vec![], idp.jwt().sign()),
                ];
                let before = snapshot(&hie, &admin).await?;
                let mut wrong = Vec::new();
                let mut refused = 0;
                for (name, scopes, token) in &tokens {
                    let api = hie.as_token(token);
                    for (method, template) in &routes {
                        let need = required(method, template);
                        if grants(scopes, need) {
                            continue;
                        }
                        refused += 1;
                        let path = concrete(template, &ids);
                        let r = send(&api, method, &path, body_for(method, template)).await?;
                        let body = r.json().unwrap_or(Value::Null);
                        let held: Vec<&&str> = scopes.iter().filter(|s| s.starts_with("hie/")).collect();
                        let sentence_ok = body["error"].as_str().is_some_and(|e| {
                            e.contains(&format!("needs the {need} scope"))
                                && if held.is_empty() { e.contains("no hie/ scope") } else { held.iter().all(|s| e.contains(**s)) }
                        });
                        if r.status != 403 || body["required"] != need || !sentence_ok {
                            wrong.push(format!("{name}: {method} {path} → {} {body} (wanted 403 required {need})", r.status));
                        }
                    }
                }
                cx.check("auth.scope.refused_403_required", wrong.is_empty() && refused > 100, format!("{refused} refused; {wrong:#?}"))?;
                let after = snapshot(&hie, &admin).await?;
                cx.check_eq("auth.scope.refusals_change_nothing", &after, &before)?;
                // The same requests from tokens that hold the scope get past
                // the check (to whatever the handler answers).
                let mut wrong = Vec::new();
                for (name, scopes, token) in &tokens {
                    let api = hie.as_token(token);
                    for (method, template) in &routes {
                        if !grants(scopes, required(method, template)) {
                            continue;
                        }
                        let path = concrete(template, &ids);
                        let r = send(&api, method, &path, body_for(method, template)).await?;
                        if matches!(r.status, 401 | 403) {
                            wrong.push(format!("{name}: {method} {path} → {} {}", r.status, r.text()));
                        }
                    }
                }
                cx.check("auth.scope.granted_passes", wrong.is_empty(), format!("{wrong:#?}"))?;
                // The fixed sentences, one per kind of refusal.
                let mut sentences = Vec::new();
                for (scope, method, path, body) in [
                    (format!("openid {READ}"), "POST", "/api/sources".to_string(), body_for("POST", "/api/sources")),
                    (format!("openid {READ}"), "GET", "/api/secrets".to_string(), None),
                    (MANAGE.to_string(), "PUT", "/api/transforms/hv_new".to_string(), body_for("PUT", "/api/transforms/{name}")),
                    (TRANSFORMS.to_string(), "POST", "/api/sources/hv-src/pause".to_string(), None),
                    ("system/*.cruds".to_string(), "GET", "/api/sources".to_string(), None),
                ] {
                    let r = send(&hie.as_token(&idp.token(&scope)), method, &path, body).await?;
                    sentences.push(json!({"scope": scope, "request": format!("{method} {path}"), "status": r.status, "body": r.json()?}));
                }
                cx.golden("refusals", Value::Array(sentences));
                Ok(())
            }),
    );

    r.add(
        scn!("auth.scope.claim_forms")
            .caps(&["auth.scope.claims"])
            .about("scopes are read from scope (a string), scp (an array or a string) and roles, merged; values that are not strings are ignored")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                let hie = with_auth(cx.hie("hie"), &idp)
                    .source(lab_folder_source("hv-src"))
                    .start()
                    .await?;
                let probes: [(&str, &str, &str, Option<Value>); 4] = [
                    (READ, "GET", "/api/sources", None),
                    (MANAGE, "POST", "/api/alert-rules", Some(json!({"source_id": "nope", "condition": "silence", "threshold": "x"}))),
                    (TRANSFORMS, "PUT", "/api/transforms/hv_form", Some(json!({"code": "def transform(record, context):\n    return []\n"}))),
                    (MANAGE, "GET", "/api/secrets", None),
                ];
                let forms: [ClaimForm; 4] = [
                    ("scp array", |s| json!({"scp": ["openid", s]})),
                    ("scp string", |s| json!({"scp": format!("openid {s}")})),
                    ("roles", |s| json!({"roles": [s]})),
                    ("scope and roles merged", |s| json!({"scope": "openid", "roles": ["offline_access", s]})),
                ];
                let mut wrong = Vec::new();
                for (form, claims) in &forms {
                    for held in [READ, MANAGE, TRANSFORMS, ALL] {
                        let mut jwt = idp.jwt();
                        for (k, v) in claims(held).as_object().unwrap() {
                            jwt = jwt.claim(k, v.clone());
                        }
                        let api = hie.as_token(&jwt.sign());
                        for (need, method, path, body) in &probes {
                            let r = send(&api, method, path, body.clone()).await?;
                            let granted = grants(&[held], need);
                            let ok = if granted {
                                !matches!(r.status, 401 | 403)
                            } else {
                                r.status == 403 && r.json().map(|b| b["required"] == *need).unwrap_or(false)
                            };
                            if !ok {
                                wrong.push(format!("{form} {held}: {method} {path} → {} {}", r.status, r.text()));
                            }
                        }
                    }
                }
                cx.check("auth.scope.claims_read", wrong.is_empty(), format!("{wrong:#?}"))?;
                // Claims that are not strings grant nothing.
                let jwt = idp.jwt().claim("scope", 1).claim("scp", json!([true, null])).claim("roles", json!({"hie/*": true}));
                let r = hie.as_token(&jwt.sign()).get("/api/sources").await?;
                cx.check(
                    "auth.scope.non_strings_ignored",
                    r.status == 403 && r.json()?["required"] == READ,
                    format!("{} {}", r.status, r.text()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.token.checks")
            .caps(&["auth.token.checks"])
            .about("issuer, audience, expiry, not-before, subject, kid, signature and token shape are each checked: 401 with WWW-Authenticate")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.add_key(SigningKey::rsa("hv-rs-b", RsaKey::B, Algorithm::RS256)?);
                let hie = with_auth(cx.hie("hie"), &idp).start().await?;
                let good = idp.jwt().claim("scope", READ);
                let r = hie.as_token(&good.sign()).get("/api/sources").await?;
                cx.check_eq("auth.token.valid_accepted", r.status, 200)?;
                let now = chrono::Utc::now().timestamp();
                let cases: Vec<(&str, String)> = vec![
                    ("garbage", "not-a-jwt".to_string()),
                    ("wrong issuer", idp.jwt().claim("scope", READ).claim("iss", "https://other.hie-verify.test").sign()),
                    ("no issuer", idp.jwt().claim("scope", READ).without("iss").sign()),
                    ("wrong audience", idp.jwt().claim("scope", READ).claim("aud", "another-api").sign()),
                    ("no audience", idp.jwt().claim("scope", READ).without("aud").sign()),
                    ("expired", idp.jwt().claim("scope", READ).expires_in(-600).sign()),
                    ("no expiry", idp.jwt().claim("scope", READ).without("exp").sign()),
                    ("not yet valid", idp.jwt().claim("scope", READ).claim("nbf", now + 600).sign()),
                    ("no subject", idp.jwt().claim("scope", READ).without("sub").sign()),
                    ("empty subject", idp.jwt().claim("scope", READ).claim("sub", "").sign()),
                    ("no kid", idp.jwt().claim("scope", READ).no_kid().sign()),
                    ("unknown kid", idp.jwt().claim("scope", READ).kid("hv-unpublished").signed_by(DEFAULT_KID).sign()),
                    ("signed by another key", idp.jwt().claim("scope", READ).kid(DEFAULT_KID).signed_by("hv-rs-b").sign()),
                    ("tampered payload", tamper(&good.sign(), "scope", ALL.into())),
                    ("unsigned", good.unsigned()),
                    ("HS256 with the public key as secret", good.sign_hs256(idp.state.lock().unwrap().keys[DEFAULT_KID].jwk.to_string().as_bytes())),
                ];
                let mut wrong = Vec::new();
                for (what, token) in &cases {
                    let r = hie.as_token(token).get("/api/sources").await?;
                    if r.status != 401 || r.header("www-authenticate") != Some("Bearer") || !r.json().map(|b| b["error"].is_string()).unwrap_or(false) {
                        wrong.push(format!("{what}: {} {}", r.status, r.text()));
                    }
                }
                cx.check("auth.token.invalid_401", wrong.is_empty(), format!("{wrong:#?}"))?;
                // Without HIE_AUTH_AUDIENCE, the audience is not checked.
                let open = cx
                    .hie("hie-no-aud")
                    .observer({
                        let idp = idp.clone();
                        move || idp.current_token(READ)
                    })
                    .env("HIE_AUTH_ENABLED", "1")
                    .env("HIE_AUTH_JWKS_URL", &idp.jwks_url())
                    .env("HIE_AUTH_ISSUER", ISSUER)
                    .start()
                    .await?;
                let mut statuses = Vec::new();
                for t in [
                    idp.jwt().claim("scope", READ).without("aud").sign(),
                    idp.jwt().claim("scope", READ).claim("aud", "another-api").sign(),
                ] {
                    statuses.push(open.as_token(&t).get("/api/sources").await?.status);
                }
                cx.check_eq("auth.token.audience_optional", statuses, vec![200, 200])?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.token.algorithms")
            .caps(&["auth.token.algorithms"])
            .about("RS256, RS384, ES256 and ES384 are accepted by default; HIE_AUTH_ALGORITHMS narrows the list")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                for k in [
                    SigningKey::rsa("hv-rs384", RsaKey::B, Algorithm::RS384)?,
                    SigningKey::rsa("hv-rs512", RsaKey::B, Algorithm::RS512)?,
                    SigningKey::ec("hv-es256", Algorithm::ES256)?,
                    SigningKey::ec("hv-es384", Algorithm::ES384)?,
                ] {
                    idp.add_key(k);
                }
                idp.publish(&[DEFAULT_KID, "hv-rs384", "hv-rs512", "hv-es256", "hv-es384"]);
                let hie = with_auth(cx.hie("hie"), &idp).start().await?;
                let mut got = BTreeMap::new();
                for kid in [DEFAULT_KID, "hv-rs384", "hv-es256", "hv-es384", "hv-rs512"] {
                    let t = idp.jwt().kid(kid).claim("scope", READ).sign();
                    got.insert(kid, hie.as_token(&t).get("/api/sources").await?.status);
                }
                cx.check_eq(
                    "auth.token.default_algorithms",
                    got,
                    BTreeMap::from([(DEFAULT_KID, 200), ("hv-rs384", 200), ("hv-es256", 200), ("hv-es384", 200), ("hv-rs512", 401)]),
                )?;
                let narrow = with_auth(cx.hie("hie-es256"), &idp)
                    .observer({
                        let idp = idp.clone();
                        move || idp.jwt().kid("hv-es256").claim("scope", READ).sign()
                    })
                    .env("HIE_AUTH_ALGORITHMS", "ES256")
                    .start()
                    .await?;
                let mut got = BTreeMap::new();
                for kid in [DEFAULT_KID, "hv-es256", "hv-es384"] {
                    let t = idp.jwt().kid(kid).claim("scope", READ).sign();
                    got.insert(kid, narrow.as_token(&t).get("/api/sources").await?.status);
                }
                cx.check_eq(
                    "auth.token.algorithms_narrowed",
                    got,
                    BTreeMap::from([(DEFAULT_KID, 401), ("hv-es256", 200), ("hv-es384", 401)]),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.jwks.rotation_on_unknown_kid")
            .caps(&["auth.jwks.rotation"])
            .about("a token with a kid the engine has not seen makes it fetch the JWKS again: a new key works, a retired one stops working")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.add_key(SigningKey::ec("hv-next", Algorithm::ES256)?);
                let hie = with_auth(cx.hie("hie"), &idp).start().await?;
                let fetched = idp.jwks_fetches();
                cx.check_eq("auth.jwks.fetched_at_start", fetched, 1)?;
                let old = idp.jwt().claim("scope", READ).sign();
                cx.check_eq("auth.jwks.old_key_works", hie.as_token(&old).get("/api/sources").await?.status, 200)?;
                // The provider rotates: the next key is published beside the old one.
                idp.publish(&[DEFAULT_KID, "hv-next"]);
                let next = idp.jwt().kid("hv-next").claim("scope", READ).sign();
                cx.wait_until("new signing key accepted", Duration::from_secs(5), || async {
                    let status = hie.as_token(&next).get("/api/sources").await?.status;
                    Ok((status == 200).then_some(()))
                }).await?;
                cx.passed("auth.jwks.new_key_after_refresh");
                cx.check_eq("auth.jwks.refetched_on_unknown_kid", idp.jwks_fetches(), 2)?;
                // Then retires the old one. The engine learns it at its next
                // refresh, which an unknown kid triggers.
                idp.publish(&["hv-next"]);
                let stray = idp.jwt().kid("hv-stray").signed_by("hv-next").claim("scope", READ).sign();
                let status = cx.wait_until("unknown kid triggers the next refresh", Duration::from_secs(5), || async {
                    let status = hie.as_token(&stray).get("/api/sources").await?.status;
                    Ok((idp.jwks_fetches() > 2).then_some(status))
                }).await?;
                cx.check_eq("auth.jwks.unknown_kid_401", status, 401)?;
                let r = hie.as_token(&old).get("/api/sources").await?;
                cx.check_eq("auth.jwks.retired_key_401", r.status, 401)?;
                cx.check_eq("auth.jwks.next_key_still_works", hie.as_token(&next).get("/api/sources").await?.status, 200)?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.jwks.min_refresh_interval")
            .caps(&["auth.jwks.min_refresh"])
            .about("HIE_AUTH_JWKS_MIN_REFRESH_INTERVAL bounds how often an unknown kid refetches the JWKS")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.add_key(SigningKey::ec("hv-next", Algorithm::ES256)?);
                // The engine never learns the new key here: the guard reads
                // with the one it cached.
                let hie = with_auth(cx.hie("hie"), &idp)
                    .observer({
                        let idp = idp.clone();
                        move || idp.token(READ)
                    })
                    .env("HIE_AUTH_JWKS_MIN_REFRESH_INTERVAL", "3600")
                    .start()
                    .await?;
                idp.publish(&[DEFAULT_KID, "hv-next"]);
                let next = idp.jwt().kid("hv-next").claim("scope", READ).sign();
                for _ in 0..3 {
                    let r = hie.as_token(&next).get("/api/sources").await?;
                    cx.check_eq("auth.jwks.rate_limited_401", r.status, 401)?;
                }
                cx.check_eq("auth.jwks.no_refetch_within_interval", idp.jwks_fetches(), 1)?;
                let old = idp.jwt().claim("scope", READ).sign();
                cx.check_eq("auth.jwks.cached_key_still_works", hie.as_token(&old).get("/api/sources").await?.status, 200)?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.jwks.refresh_by_max_age")
            .caps(&["auth.jwks.refresh"])
            .about("the JWKS is refreshed in the background as its Cache-Control max-age runs out, so a rotation reaches the engine without an unknown kid")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.add_key(SigningKey::rsa("hv-next", RsaKey::B, Algorithm::RS256)?);
                idp.set_jwks_max_age(Some(1));
                let hie = with_auth(cx.hie("hie"), &idp)
                    .start()
                    .await?;
                let i = idp.clone();
                cx.wait_until("background JWKS refreshes", Duration::from_secs(15), move || {
                    let i = i.clone();
                    async move { Ok((i.jwks_fetches() >= 3).then_some(())) }
                })
                .await?;
                cx.passed("auth.jwks.background_refresh");
                idp.publish(&["hv-next"]);
                let seen = idp.jwks_fetches();
                let i = idp.clone();
                cx.wait_until("a refresh after the rotation", Duration::from_secs(15), move || {
                    let i = i.clone();
                    async move { Ok((i.jwks_fetches() >= seen + 2).then_some(())) }
                })
                .await?;
                // Only the background task could have installed the rotated key:
                // a lookup triggered by either request can no longer fetch it.
                idp.faults.on("GET", "/jwks", None, Fault::Status(503));
                let next = idp.jwt().kid("hv-next").claim("scope", READ).sign();
                let old = idp.jwt().claim("scope", READ).sign();
                let statuses = (
                    hie.as_token(&next).get("/api/sources").await?.status,
                    hie.as_token(&old).get("/api/sources").await?.status,
                );
                cx.check_eq("auth.jwks.rotated_in_background", statuses, (200, 401))?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.startup.refusals")
            .caps(&["auth.startup"])
            .about("auth on without a JWKS URL or issuer, or with a JWKS that cannot be fetched, refuses to start")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.faults.on("GET", "/jwks-broken", None, Fault::Status(500));
                let cases: Vec<StartCase> = vec![
                    ("no JWKS URL", vec![("HIE_AUTH_ISSUER", ISSUER.into())], "HIE_AUTH_* configuration"),
                    ("no issuer", vec![("HIE_AUTH_JWKS_URL", idp.jwks_url())], "HIE_AUTH_* configuration"),
                    ("empty issuer", vec![("HIE_AUTH_JWKS_URL", idp.jwks_url()), ("HIE_AUTH_ISSUER", "  ".into())], "HIE_AUTH_* configuration"),
                    ("no algorithm", vec![("HIE_AUTH_JWKS_URL", idp.jwks_url()), ("HIE_AUTH_ISSUER", ISSUER.into()), ("HIE_AUTH_ALGORITHMS", " , ".into())], "HIE_AUTH_* configuration"),
                    ("zero refresh interval", vec![("HIE_AUTH_JWKS_URL", idp.jwks_url()), ("HIE_AUTH_ISSUER", ISSUER.into()), ("HIE_AUTH_JWKS_MIN_REFRESH_INTERVAL", "0".into())], "must be at least 1 second"),
                    ("JWKS unreachable", vec![("HIE_AUTH_JWKS_URL", "http://127.0.0.1:9/jwks".into()), ("HIE_AUTH_ISSUER", ISSUER.into())], "fetching the JWKS at"),
                    ("JWKS answers 500", vec![("HIE_AUTH_JWKS_URL", format!("{}-broken", idp.jwks_url())), ("HIE_AUTH_ISSUER", ISSUER.into())], "fetching the JWKS at"),
                ];
                for (i, (what, env, needle)) in cases.iter().enumerate() {
                    let mut b = cx.hie(&format!("hie-{i}")).env("HIE_AUTH_ENABLED", "true");
                    for (k, v) in env {
                        b = b.env(k, v);
                    }
                    let (code, log) = refused_start(&cx, b, needle).await?;
                    cx.check(
                        "auth.startup.refused",
                        code.is_some_and(|c| c != 0) && log.contains(needle),
                        format!("{what}: exit {code:?}, log:\n{log}"),
                    )?;
                }
                Ok(())
            }),
    );

    r.add(
        scn!("auth.pause.records_subject")
            .caps(&["auth.pause.subject"])
            .about("a pause without `by` records the token's subject; a `by` in the body wins")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                let hie = with_auth(cx.hie("hie"), &idp)
                    .source(lab_folder_source("hv-src"))
                    .start()
                    .await?;
                let alice = hie.as_token(
                    &idp.jwt()
                        .claim("sub", "alice@clinic.example")
                        .claim("scope", MANAGE)
                        .sign(),
                );
                let r = alice.post_empty("/api/sources/hv-src/pause").await?;
                let v = r.ok_json(200)?;
                cx.check_eq(
                    "auth.pause.subject_recorded",
                    v["paused"]["by"].as_str(),
                    Some("alice@clinic.example"),
                )?;
                alice
                    .post_empty("/api/sources/hv-src/resume")
                    .await?
                    .ok_json(200)?;
                let r = alice
                    .post("/api/sources/hv-src/pause", json!({"by": "Ops desk"}))
                    .await?;
                cx.check_eq(
                    "auth.pause.body_wins",
                    r.ok_json(200)?["paused"]["by"].as_str(),
                    Some("Ops desk"),
                )?;
                let r = hie.post_empty("/api/sources/hv-src/resume").await?;
                cx.check_eq("auth.pause.resume_needs_token", r.status, 401)?;
                Ok(())
            }),
    );

    // ---- the engine's identity towards HFS ------------------------------

    r.add(
        scn!("auth.hfs_identity.partial_refused")
            .caps(&["auth.hfs_identity.settings"])
            .about("setting some but not all of HIE_FHIR_TOKEN_URL, _CLIENT_ID and _CLIENT_SECRET refuses the start, naming the missing ones and never the secret")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let secret = cx.canary("partial-client-secret");
                let url = "http://127.0.0.1:9/token".to_string();
                let cases: Vec<(Vec<(&str, String)>, &str)> = vec![
                    (vec![("HIE_FHIR_TOKEN_URL", url.clone())], "HIE_FHIR_CLIENT_ID, HIE_FHIR_CLIENT_SECRET not set"),
                    (vec![("HIE_FHIR_CLIENT_ID", CLIENT_ID.into())], "HIE_FHIR_TOKEN_URL, HIE_FHIR_CLIENT_SECRET not set"),
                    (vec![("HIE_FHIR_CLIENT_SECRET", secret.clone())], "HIE_FHIR_TOKEN_URL, HIE_FHIR_CLIENT_ID not set"),
                    (vec![("HIE_FHIR_TOKEN_URL", url.clone()), ("HIE_FHIR_CLIENT_ID", CLIENT_ID.into())], "HIE_FHIR_CLIENT_SECRET not set"),
                    (vec![("HIE_FHIR_TOKEN_URL", url.clone()), ("HIE_FHIR_CLIENT_SECRET", secret.clone())], "HIE_FHIR_CLIENT_ID not set"),
                    (vec![("HIE_FHIR_CLIENT_ID", CLIENT_ID.into()), ("HIE_FHIR_CLIENT_SECRET", secret.clone()), ("HIE_FHIR_SCOPE", "system/*.cruds".into())], "HIE_FHIR_TOKEN_URL not set"),
                    // A blank value counts as unset.
                    (vec![("HIE_FHIR_TOKEN_URL", " ".into()), ("HIE_FHIR_CLIENT_ID", CLIENT_ID.into()), ("HIE_FHIR_CLIENT_SECRET", secret.clone())], "HIE_FHIR_TOKEN_URL not set"),
                ];
                for (i, (env, needle)) in cases.iter().enumerate() {
                    let mut b = cx.hie(&format!("hie-{i}"));
                    for (k, v) in env {
                        b = b.env(k, v);
                    }
                    let (code, log) = refused_start(&cx, b, needle).await?;
                    cx.check(
                        "auth.hfs_identity.partial_refused",
                        code.is_some_and(|c| c != 0) && log.contains("HIE_FHIR_* credentials are incomplete") && log.contains(needle),
                        format!("{env:?}: exit {code:?}, log:\n{log}"),
                    )?;
                }
                Ok(())
            }),
    );

    r.add(
        scn!("auth.hfs_identity.startup_check")
            .caps(&["auth.hfs_identity.startup"])
            .about("a wrong client secret or an unreachable token endpoint fails at startup; with no HIE_FHIR_* the engine calls HFS anonymously and says so")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                let wrong = cx
                    .hie("hie-wrong")
                    .env("HIE_FHIR_TOKEN_URL", &idp.token_url())
                    .env("HIE_FHIR_CLIENT_ID", CLIENT_ID)
                    .env("HIE_FHIR_CLIENT_SECRET", &cx.canary("wrong-client-secret"));
                let (code, log) = refused_start(&cx, wrong, "token endpoint answered 401").await?;
                cx.check(
                    "auth.hfs_identity.wrong_secret_refused",
                    code.is_some_and(|c| c != 0) && log.contains(&format!("for client {CLIENT_ID}")),
                    format!("exit {code:?}: {log}"),
                )?;
                let unreachable = cx
                    .hie("hie-unreachable")
                    .env("HIE_FHIR_TOKEN_URL", "http://127.0.0.1:9/token")
                    .env("HIE_FHIR_CLIENT_ID", CLIENT_ID)
                    .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret);
                let (code, log) = refused_start(&cx, unreachable, "cannot reach the token endpoint").await?;
                cx.check("auth.hfs_identity.unreachable_refused", code.is_some_and(|c| c != 0), format!("exit {code:?}: {log}"))?;
                // Anonymous: no variable, a warning, and no Authorization towards HFS.
                let hfs = cx.fake_hfs().await?;
                let hie = cx.hie("hie").hfs(&hfs).source(lab_folder_source("lab")).start().await?;
                cx.wait_log(&hie, "calling HFS anonymously", Duration::from_secs(10)).await?;
                cx.passed("auth.hfs_identity.anonymous_warned");
                deliver(&cx, &hie, "lab", "labs.csv").await?;
                let batches = hfs.batches();
                cx.check(
                    "auth.hfs_identity.anonymous_no_authorization",
                    !batches.is_empty() && batches.iter().all(|r| r.header("authorization").is_none()),
                    format!("{:?}", batches.iter().map(|r| r.header("authorization")).collect::<Vec<_>>()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.hfs_identity.cached")
            .caps(&["auth.hfs_identity.caching"])
            .about("the engine fetches one client-credentials token at start (with HIE_FHIR_SCOPE) and reuses it while it has more than a minute left")
            .smoke()
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.set_expires_in(3600);
                let hfs = cx.fake_hfs().await?;
                let hie = identity(cx.hie("hie"), &idp)
                    .env("HIE_FHIR_SCOPE", "system/*.cruds")
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                cx.wait_log(&hie, "calling HFS as the engine", Duration::from_secs(10)).await?;
                let forms = idp.token_requests();
                cx.check_eq(
                    "auth.hfs_identity.token_form",
                    forms.first().cloned(),
                    Some(vec![
                        ("grant_type".to_string(), "client_credentials".to_string()),
                        ("client_id".to_string(), CLIENT_ID.to_string()),
                        ("client_secret".to_string(), idp.client_secret.clone()),
                        ("scope".to_string(), "system/*.cruds".to_string()),
                    ]),
                )?;
                deliver(&cx, &hie, "lab", "labs.csv").await?;
                deliver_variant(&cx, &hie, "lab", "labs2.csv", "Patient/2").await?;
                let bearers: Vec<Option<String>> = hfs.batches().iter().map(bearer_of).collect();
                let issued = idp.issued();
                cx.check_eq("auth.hfs_identity.one_token", issued.len(), 1)?;
                cx.check(
                    "auth.hfs_identity.token_reused",
                    bearers.len() >= 2 && bearers.iter().all(|b| b.as_deref() == Some(issued[0].as_str())),
                    format!("bearers {bearers:?}, issued {issued:?}"),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.hfs_identity.renewal")
            .caps(&["auth.hfs_identity.renewal"])
            .about("a token with a minute or less left is not reused: each delivery asks for a fresh one; without HIE_FHIR_SCOPE no scope is asked for")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.set_expires_in(45);
                let hfs = cx.fake_hfs().await?;
                let hie = identity(cx.hie("hie"), &idp)
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                deliver(&cx, &hie, "lab", "labs.csv").await?;
                deliver_variant(&cx, &hie, "lab", "labs2.csv", "Patient/2").await?;
                let bearers: Vec<String> = hfs.batches().iter().filter_map(bearer_of).collect();
                let issued = idp.issued();
                let distinct: std::collections::BTreeSet<&String> = bearers.iter().collect();
                cx.check(
                    "auth.hfs_identity.renewed_before_expiry",
                    bearers.len() >= 2
                        && distinct.len() == bearers.len()
                        && !bearers.contains(&issued[0])
                        && bearers.iter().all(|b| issued.contains(b)),
                    format!("bearers {bearers:?}, issued {issued:?}"),
                )?;
                cx.check(
                    "auth.hfs_identity.no_scope_when_unset",
                    idp.token_requests().iter().all(|f| !f.iter().any(|(k, _)| k == "scope")),
                    format!("{:?}", idp.token_requests()),
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.hfs_identity.discard_on_refusal")
            .caps(&["auth.hfs_identity.discard"])
            .about("a 401 or 403 from HFS discards the engine's token: the rows wait and go out again with a fresh one")
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.set_expires_in(3600);
                let hfs = cx.fake_hfs().await?;
                let hie = identity(cx.hie("hie"), &idp)
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                for (round, status) in [(0usize, 401u16), (1, 403)] {
                    let refused = idp.issued()[round].clone();
                    let t = refused.clone();
                    hfs.faults.push(
                        move |r| r.method == "POST" && r.bearer() == Some(t.as_str()),
                        None,
                        Fault::StatusBody {
                            status,
                            content_type: "application/fhir+json".into(),
                            body: json!({"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "security", "diagnostics": "token refused"}]}).to_string(),
                            headers: vec![],
                        },
                    );
                    let file = format!("labs{round}.csv");
                    deliver_variant(&cx, &hie, "lab", &file, &format!("Patient/{round}x")).await?;
                    let batches = hfs.batches();
                    let with_refused = batches.iter().filter(|r| r.bearer() == Some(refused.as_str())).count();
                    let issued = idp.issued();
                    cx.check(
                        "auth.hfs_identity.refused_token_discarded",
                        with_refused >= 1 && issued.len() == round + 2,
                        format!("{status}: {with_refused} batch(es) with the refused token, issued {issued:?}"),
                    )?;
                    let last = batches.last().and_then(bearer_of);
                    cx.check_eq("auth.hfs_identity.fresh_token_used", last.as_deref(), Some(issued[round + 1].as_str()))?;
                }
                cx.check_eq("auth.hfs_identity.all_delivered", hfs.ledger_len(), 6)?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.hfs_identity.outage")
            .caps(&["auth.hfs_identity.outage"])
            .about("a token endpoint that fails or is slow is a transient delivery failure: nothing goes to HFS without a token, the data waits, an outage alert says why, and it all delivers once the endpoint answers")
            .budget(60)
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.set_expires_in(30);
                let hfs = cx.fake_hfs().await?;
                let hie = identity(cx.hie("hie"), &idp)
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                idp.set_token_mode(TokenMode::Refuse(500));
                let asked = idp.token_requests().len();
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv).await?;
                hie.check_now("lab").await?;
                let h = hie.clone();
                let alert = cx
                    .wait_until("an open delivery alert of lab", Duration::from_secs(30), move || {
                        let h = h.clone();
                        async move {
                            let v = h.get_json("/api/alerts?source=lab&open=true").await?;
                            Ok(v["alerts"].as_array().and_then(|a| a.iter().find(|x| x["kind"] == "delivery").cloned()))
                        }
                    })
                    .await?;
                cx.check(
                    "auth.hfs_identity.outage_alert",
                    alert["message"].as_str().is_some_and(|m| m.contains("token")),
                    format!("{alert}"),
                )?;
                cx.check(
                    "auth.hfs_identity.outage_retried",
                    idp.token_requests().len() > asked + 1,
                    format!("{} token requests", idp.token_requests().len()),
                )?;
                cx.check_eq("auth.hfs_identity.nothing_without_token", hfs.batches().len(), 0)?;
                let pending = hie.get_json("/api/records?source=lab&status=pending").await?;
                cx.check(
                    "auth.hfs_identity.data_waits",
                    pending["records"].as_array().is_some_and(|r| r.len() == 3),
                    format!("{pending}"),
                )?;
                // Back, but slow: still within the engine's limit.
                idp.faults.on("POST", "/token", Some(1), Fault::Delay(Duration::from_millis(1500)));
                idp.set_token_mode(TokenMode::Issue);
                let loads = cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(30)).await?;
                cx.check_eq("auth.hfs_identity.delivered_after_outage", (loads[0]["status"].as_str(), loads[0]["sent"].as_i64()), (Some("done"), Some(3)))?;
                let h = hie.clone();
                cx.wait_until("the delivery alert to clear", Duration::from_secs(20), move || {
                    let h = h.clone();
                    async move {
                        let v = h.get_json("/api/alerts?source=lab&open=true").await?;
                        Ok(v["alerts"].as_array().is_some_and(|a| !a.iter().any(|x| x["kind"] == "delivery")).then_some(()))
                    }
                })
                .await?;
                cx.passed("auth.hfs_identity.outage_cleared");
                let issued = idp.issued();
                cx.check(
                    "auth.hfs_identity.batches_carry_issued_tokens",
                    hfs.batches().iter().all(|r| r.bearer().is_some_and(|b| issued.iter().any(|i| i == b))),
                    "a batch went out without a token the provider issued",
                )?;
                Ok(())
            }),
    );

    // The two scenarios below assert the documented redaction of a token
    // endpoint's refusal.
    r.add(
        scn!("auth.hfs_identity.echoed_secret_at_start")
            .caps(&["auth.hfs_identity.startup"])
            .about("a token endpoint whose error body repeats the client secret refuses the start without carrying the secret into the log")
            .allow(Allow::NonZeroExit)
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.set_token_mode(TokenMode::EchoSecret(401));
                let b = identity(cx.hie("hie-refused"), &idp);
                let (code, log) = refused_start(&cx, b, "token endpoint answered 401").await?;
                cx.check("auth.hfs_identity.echo_refused_start", code.is_some_and(|c| c != 0), format!("exit {code:?}: {log}"))?;
                cx.check(
                    "auth.hfs_identity.echo_not_in_refusal",
                    !log.contains(&idp.client_secret),
                    "the refused start's log carries the client secret the provider echoed",
                )?;
                Ok(())
            }),
    );

    r.add(
        scn!("auth.hfs_identity.echoed_secret")
            .caps(&["auth.hfs_identity.outage"])
            .about("a token endpoint whose error body repeats the client secret while the engine runs: the delivery failures carry it into no log, answer or store")
            .budget(60)
            .run(|cx| async move {
                let idp = cx.fake_idp().await?;
                idp.set_expires_in(30);
                let hfs = cx.fake_hfs().await?;
                let hie = identity(cx.hie("hie"), &idp)
                    .hfs(&hfs)
                    .source(lab_folder_source("lab"))
                    .start()
                    .await?;
                idp.set_token_mode(TokenMode::EchoSecret(400));
                let asked = idp.token_requests().len();
                let csv = cx.repo_file("examples/data/labs.csv")?;
                cx.drop_file(&hie, "lab", "inbox/lab/labs.csv", &csv).await?;
                hie.check_now("lab").await?;
                let i = idp.clone();
                cx.wait_until("failed token requests", Duration::from_secs(30), move || {
                    let i = i.clone();
                    async move { Ok((i.token_requests().len() >= asked + 3).then_some(())) }
                })
                .await?;
                // Every observation the engine offers, read while it fails.
                for path in ["/api/alerts", "/api/events?limit=1000", "/api/records?source=lab", "/api/sources/lab", "/api/monitoring/status"] {
                    hie.get(path).await?;
                }
                idp.set_token_mode(TokenMode::Issue);
                cx.wait_loads_settled(&hie, "lab", 1, Duration::from_secs(30)).await?;
                let log = hie.log().snapshot().join("\n");
                cx.check(
                    "auth.hfs_identity.echo_not_logged",
                    !log.contains(&idp.client_secret),
                    "the engine's log carries the client secret the provider echoed",
                )?;
                Ok(())
            }),
    );
    // scaffold: new scenarios go above this line
}

/// A way of carrying a scope in claims: its name and the claims for a scope.
type ClaimForm = (&'static str, fn(&str) -> Value);

/// A refused start: what it is, its environment, and the refusal to expect.
type StartCase = (&'static str, Vec<(&'static str, String)>, &'static str);

/// An instance calling HFS as `idp`'s client.
fn identity(b: InstanceBuilder, idp: &FakeIdp) -> InstanceBuilder {
    b.env("HIE_FHIR_TOKEN_URL", &idp.token_url())
        .env("HIE_FHIR_CLIENT_ID", CLIENT_ID)
        .env("HIE_FHIR_CLIENT_SECRET", &idp.client_secret)
}

/// Drops the example lab file and waits until its load settles as `done`.
async fn deliver(cx: &Ctx, hie: &Hie, source: &str, name: &str) -> Result<()> {
    deliver_variant(cx, hie, source, name, "Patient/").await
}

/// Like `deliver`, with the patient references rewritten so the rows are new.
async fn deliver_variant(
    cx: &Ctx,
    hie: &Hie,
    source: &str,
    name: &str,
    patient: &str,
) -> Result<()> {
    let csv =
        String::from_utf8(cx.repo_file("examples/data/labs.csv")?)?.replace("Patient/", patient);
    let before = hie
        .get_json(&format!("/api/sources/{source}/loads?limit=1000"))
        .await
        .ok()
        .and_then(|v| v["loads"].as_array().map(Vec::len))
        .unwrap_or(0);
    cx.drop_file(
        hie,
        source,
        &format!("inbox/{source}/{name}"),
        csv.as_bytes(),
    )
    .await?;
    hie.check_now(source).await?;
    let loads = cx
        .wait_loads_settled(hie, source, before + 1, Duration::from_secs(30))
        .await?;
    let load = loads
        .iter()
        .find(|l| {
            l["file"].as_str().is_some_and(|f| f.ends_with(name))
                || l["name"].as_str().is_some_and(|f| f.ends_with(name))
        })
        .unwrap_or(&loads[0]);
    cx.check_eq(
        "auth.hfs_identity.load_done",
        load["status"].as_str(),
        Some("done"),
    )?;
    Ok(())
}
