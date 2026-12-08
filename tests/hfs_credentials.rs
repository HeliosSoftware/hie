//! The engine calling HFS as itself: a token from a stand-in identity provider,
//! cached, refreshed when it expires, and dropped when HFS stops accepting it.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Form, Json, Router};
use hie::credentials::{CredentialSettings, TokenSource};
use hie::pipeline::FeedRunner;
use serde_json::{Value, json};

#[derive(Default)]
struct World {
    /// Every token the provider issued, in order.
    issued: Vec<String>,
    /// What the form of the last token request carried.
    last_form: Vec<(String, String)>,
    /// Lifetime the provider announces for the next token.
    expires_in: u64,
    /// Tokens HFS still accepts.
    accepted: Vec<String>,
    /// Bundles HFS stored, with the token each came with.
    stored: Vec<String>,
}

type Shared = Arc<Mutex<World>>;

async fn token(State(w): State<Shared>, Form(form): Form<Vec<(String, String)>>) -> Json<Value> {
    let mut w = w.lock().unwrap();
    let t = format!("t{}", w.issued.len() + 1);
    w.issued.push(t.clone());
    w.accepted.push(t.clone());
    w.last_form = form;
    Json(json!({"access_token": t, "token_type": "Bearer", "expires_in": w.expires_in}))
}

async fn batch(
    State(w): State<Shared>,
    headers: HeaderMap,
    Json(bundle): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut w = w.lock().unwrap();
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_string);
    let Some(t) = bearer.filter(|t| w.accepted.contains(t)) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"resourceType": "OperationOutcome"})),
        );
    };
    w.stored.push(t);
    let entries: Vec<Value> = bundle["entry"]
        .as_array()
        .unwrap()
        .iter()
        .map(|_| json!({"response": {"status": "201 Created"}}))
        .collect();
    (
        StatusCode::OK,
        Json(json!({"resourceType": "Bundle", "type": "batch-response", "entry": entries})),
    )
}

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

fn python() -> Option<String> {
    let candidates = match std::env::var("HIE_TEST_PYTHON") {
        Ok(p) => vec![p],
        Err(_) => vec!["py".into(), "python3".into(), "python".into()],
    };
    candidates.into_iter().find(|p| {
        std::process::Command::new(p)
            .arg("-c")
            .arg("import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)")
            .output()
            .is_ok_and(|o| o.status.success())
    })
}

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn drop_file(inbox: &Path, name: &str, content: &str) {
    std::fs::create_dir_all(inbox).unwrap();
    std::fs::write(inbox.join(name), content).unwrap();
}

fn count(state: &hie::api::AppState, status: &str) -> i64 {
    state.db.feed_counts("lab-results").unwrap()[status]
        .as_i64()
        .unwrap_or(0)
}

/// Ends the backoff of the source's deferred rows, as the time running out would.
fn make_pending_due(database: &Path, expected: usize) {
    let conn = rusqlite::Connection::open(database).unwrap();
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let n = conn
        .execute(
            "UPDATE records SET next_attempt_at = 0 WHERE feed_id = 'lab-results' AND status = 'pending'",
            [],
        )
        .unwrap();
    assert_eq!(n, expected);
}

#[tokio::test]
async fn the_engine_fetches_caches_refreshes_and_drops_its_token() {
    let Some(python) = python() else {
        eprintln!("skipping: no Python 3.9+ found (set HIE_TEST_PYTHON)");
        return;
    };
    let world: Shared = Arc::new(Mutex::new(World {
        expires_in: 3600,
        ..World::default()
    }));
    let idp = serve(
        Router::new()
            .route("/token", post(token))
            .with_state(world.clone()),
    )
    .await;
    let hfs = serve(
        Router::new()
            .route("/", post(batch))
            .with_state(world.clone()),
    )
    .await;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("sources")).unwrap();
    std::fs::create_dir_all(root.join("transforms")).unwrap();
    std::fs::copy(
        repo().join("transforms/lab_results.py"),
        root.join("transforms/lab_results.py"),
    )
    .unwrap();
    std::fs::write(
        root.join("hie.yaml"),
        format!("fhir_base_url: {hfs}\ndatabase: data/hie.db\npython: {python}\n"),
    )
    .unwrap();
    std::fs::write(
        root.join("sources/lab-results.yaml"),
        "id: lab-results\nname: Lab results\nsource:\n  type: folder\n  path: inbox\n  pattern: \"*.csv\"\n  min_file_age_ms: 0\n\
         transform: transforms/lab_results.py\ndelivery:\n  initial_backoff_ms: 3600000\n  max_backoff_ms: 3600000\n  alert_after_attempts: 2\n",
    )
    .unwrap();
    let source = Arc::new(TokenSource::new(CredentialSettings {
        token_url: format!("{idp}/token"),
        client_id: "hie".into(),
        client_secret: "s3cret".into(),
        scope: Some("system/*.cruds".into()),
    }));
    source.check().await.unwrap();
    {
        let w = world.lock().unwrap();
        assert_eq!(w.issued, ["t1"]);
        let form: Vec<(&str, &str)> = w
            .last_form
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(
            form,
            [
                ("grant_type", "client_credentials"),
                ("client_id", "hie"),
                ("client_secret", "s3cret"),
                ("scope", "system/*.cruds"),
            ]
        );
    }

    let (config, feeds) = hie::config::load(&root.join("hie.yaml")).unwrap();
    let (manager, state) = hie::build(
        &config,
        feeds,
        &repo().join("hie_runtime"),
        None,
        Some(source.clone()),
    )
    .unwrap();
    let runner: Arc<FeedRunner> = manager.runner("lab-results").unwrap();
    manager.pause("lab-results", None).unwrap();
    let inbox = root.join("inbox");
    let labs = std::fs::read_to_string(repo().join("examples/data/labs.csv")).unwrap();

    // First load: the check's token is still good, so no second request to the provider.
    drop_file(&inbox, "labs.csv", &labs);
    runner.tick().await.unwrap();
    assert_eq!(count(&state, "sent"), 3);
    {
        let w = world.lock().unwrap();
        assert_eq!(w.issued, ["t1"]);
        assert_eq!(w.stored, ["t1"]);
    }

    // HFS stops accepting the token (revoked, rotated): the rows wait, the engine
    // forgets the token and the next pass goes out with a fresh one.
    world.lock().unwrap().accepted.clear();
    drop_file(&inbox, "labs2.csv", &labs.replace("Patient/", "Patient/2"));
    runner.tick().await.unwrap();
    assert_eq!(
        count(&state, "pending"),
        3,
        "{:?}",
        state.db.feed_counts("lab-results")
    );
    assert_eq!(count(&state, "rejected"), 0);
    let pending = state
        .db
        .query_json("SELECT error FROM records WHERE status = 'pending'", [])
        .unwrap();
    assert!(
        pending[0]["error"]
            .as_str()
            .unwrap()
            .contains("did not accept the engine's token"),
        "{pending:?}"
    );
    // The backoff is an hour, so the refused rows cannot come due inside the
    // tick that deferred them (its final drain would send them with a fresh
    // token); they are made due here instead.
    make_pending_due(&root.join("data/hie.db"), 3);
    runner.tick().await.unwrap();
    assert_eq!(count(&state, "sent"), 6);
    {
        let w = world.lock().unwrap();
        assert_eq!(w.issued, ["t1", "t2"]);
        assert_eq!(w.stored, ["t1", "t2"]);
    }

    // A token announced as expiring at once is not reused.
    world.lock().unwrap().expires_in = 1;
    source.invalidate().await;
    assert_eq!(source.bearer().await.unwrap(), "t3");
    assert_eq!(source.bearer().await.unwrap(), "t4");
    world.lock().unwrap().expires_in = 3600;
    assert_eq!(source.bearer().await.unwrap(), "t5");
    assert_eq!(source.bearer().await.unwrap(), "t5");
}

#[tokio::test]
async fn an_unreachable_or_refusing_provider_is_a_transient_failure() {
    let world: Shared = Arc::default();
    let idp = serve(
        Router::new()
            .route(
                "/token",
                post(|| async {
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({"error": "invalid_client"})),
                    )
                }),
            )
            .with_state(world),
    )
    .await;
    let refusing = TokenSource::new(CredentialSettings {
        token_url: format!("{idp}/token"),
        client_id: "hie".into(),
        client_secret: "wrong".into(),
        scope: None,
    });
    let err = refusing.check().await.unwrap_err();
    assert!(format!("{err:#}").contains("401"), "{err:#}");
    match refusing.bearer().await {
        Err(hie::fhir::SendError::Transient(m)) => assert!(m.contains("invalid_client"), "{m}"),
        other => panic!("expected a transient failure, got {other:?}"),
    }

    let unreachable = TokenSource::new(CredentialSettings {
        token_url: "http://127.0.0.1:9/token".into(),
        client_id: "hie".into(),
        client_secret: "x".into(),
        scope: None,
    });
    match unreachable.bearer().await {
        Err(hie::fhir::SendError::Transient(m)) => assert!(m.contains("cannot reach"), "{m}"),
        other => panic!("expected a transient failure, got {other:?}"),
    }
}

/// A token endpoint that repeats the client secret, as sent, escaped in JSON,
/// percent-encoded in either case, across the point where a body would be cut,
/// or in a success it cannot be read from: the error the engine keeps, at start
/// and while it runs, carries none of it, and a refusal keeps its OAuth2 code.
#[tokio::test]
async fn a_token_endpoint_that_echoes_the_client_secret_keeps_it_out_of_the_error() {
    const SECRET: &str = r#"CANARY-0b6c2f4e"+client/secret=&"#;
    let json = serde_json::to_string(SECRET).unwrap();
    let escaped = &json[1..json.len() - 1];
    let cases = [
        (
            StatusCode::UNAUTHORIZED,
            format!(
                r#"{{"error": "invalid_client", "error_description": "secret {escaped} is wrong"}}"#
            ),
            "invalid_client",
        ),
        (
            StatusCode::BAD_REQUEST,
            "client_secret=CANARY-0b6c2f4e%22%2bclient%2fsecret%3d%26 refused".to_string(),
            "a body of",
        ),
        (
            StatusCode::UNAUTHORIZED,
            format!("{}{SECRET}", "x".repeat(195)),
            "a body of",
        ),
        (
            StatusCode::UNAUTHORIZED,
            format!(r#"{{"error": {json}}}"#),
            "a body of",
        ),
        (
            StatusCode::OK,
            format!(r#"{{"access_token": "t", "expires_in": {json}}}"#),
            "without an access_token",
        ),
    ];
    for (status, body, reason) in cases {
        let idp = serve(
            Router::new()
                .route("/token", post(move || async move { (status, body) }))
                .with_state(Shared::default()),
        )
        .await;
        let echoing = TokenSource::new(CredentialSettings {
            token_url: format!("{idp}/token"),
            client_id: "hie".into(),
            client_secret: SECRET.into(),
            scope: None,
        });
        let at_start = format!("{:#}", echoing.check().await.unwrap_err());
        let running = match echoing.bearer().await {
            Err(hie::fhir::SendError::Transient(m)) => m,
            other => panic!("expected a transient failure, got {other:?}"),
        };
        for text in [&at_start, &running] {
            assert!(text.contains(reason), "{text}");
            assert!(!text.contains("CANARY"), "{text}");
        }
    }
}

#[test]
fn incomplete_settings_are_refused_and_absent_ones_mean_anonymous() {
    // Environment variables are process-wide; this test owns the HIE_FHIR_* ones.
    for v in [
        "HIE_FHIR_TOKEN_URL",
        "HIE_FHIR_CLIENT_ID",
        "HIE_FHIR_CLIENT_SECRET",
        "HIE_FHIR_SCOPE",
    ] {
        unsafe { std::env::remove_var(v) };
    }
    assert!(CredentialSettings::from_env().unwrap().is_none());
    unsafe { std::env::set_var("HIE_FHIR_TOKEN_URL", "http://idp/token") };
    let err = CredentialSettings::from_env().unwrap_err().to_string();
    assert!(
        err.contains("HIE_FHIR_CLIENT_ID, HIE_FHIR_CLIENT_SECRET"),
        "{err}"
    );
    unsafe {
        std::env::set_var("HIE_FHIR_CLIENT_ID", "hie");
        std::env::set_var("HIE_FHIR_CLIENT_SECRET", "s");
    }
    let s = CredentialSettings::from_env().unwrap().unwrap();
    assert_eq!((s.client_id.as_str(), s.scope), ("hie", None));
    for v in [
        "HIE_FHIR_TOKEN_URL",
        "HIE_FHIR_CLIENT_ID",
        "HIE_FHIR_CLIENT_SECRET",
    ] {
        unsafe { std::env::remove_var(v) };
    }
}

/// What the stand-ins of a bulk poll saw: which host, which path, with which bearer.
#[derive(Default)]
struct Polled {
    /// `name` to base URL of each stand-in.
    urls: std::collections::HashMap<&'static str, String>,
    /// `(name, path and query, bearer)` of every request, in order.
    seen: Vec<(&'static str, String, Option<String>)>,
}

/// One stand-in of a bulk poll, `name` among `fhir` (the FHIR base), `status`
/// (where the status URL is) and `store` (a pre-signed object store).
async fn polled(
    State((name, p)): State<(&'static str, Arc<Mutex<Polled>>)>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let mut p = p.lock().unwrap();
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_string);
    let target = uri
        .path_and_query()
        .map(|t| t.to_string())
        .unwrap_or_default();
    p.seen.push((name, target, bearer.clone()));
    let (fhir, status, store) = (&p.urls["fhir"], &p.urls["status"], &p.urls["store"]);
    let redirect =
        |to: String| (StatusCode::TEMPORARY_REDIRECT, [("location", to)]).into_response();
    match (name, uri.path()) {
        ("status", "/status") => Json(json!({
            "output": [
                {"type": "Patient", "url": format!("{fhir}/receipts/1")},
                {"type": "Patient", "url": format!("{status}/receipts/2")},
                {"type": "Patient", "url": format!("{store}/signed/3?X-Amz-Signature=abc")},
                {"type": "Patient", "url": format!("{status}/moved/4")},
                {"type": "Patient", "url": format!("{status}/moved/6")},
            ],
            "outcome": [{"type": "OperationOutcome", "url": format!("{store}/signed/errors?X-Amz-Signature=def")}],
            "link": [{"relation": "next", "url": format!("{store}/pages/2?X-Amz-Signature=ghi")}],
        }))
        .into_response(),
        ("store", "/pages/2") => Json(json!({
            "output": [{"type": "Patient", "url": format!("{status}/receipts/5")}],
        }))
        .into_response(),
        ("status", "/expired") => Json(json!({
            "output": [],
            "link": [{"relation": "next", "url": format!("{store}/pages/expired?X-Amz-Signature=jkl")}],
        }))
        .into_response(),
        ("store", "/pages/expired") => StatusCode::FORBIDDEN.into_response(),
        ("status", "/moved/4") => redirect(format!("{store}/signed/4?X-Amz-Signature=mno")),
        ("status", "/moved/6") => redirect(format!("{fhir}/receipts/6")),
        // The FHIR server names its status URL, or sends the status request
        // on to the store, which sends it on within itself and names one of
        // its own.
        ("fhir", "/direct/$bulk-submit-status") => (
            StatusCode::ACCEPTED,
            [("content-location", format!("{status}/status"))],
        )
            .into_response(),
        ("fhir", "/fhir/$bulk-submit-status") => redirect(format!("{store}/status-request")),
        ("store", "/status-request") => redirect(format!("{store}/status-request/2")),
        ("store", "/status-request/2") => (
            StatusCode::ACCEPTED,
            [("content-location", format!("{store}/pages/stolen"))],
        )
            .into_response(),
        // The FHIR server's own receipts need the token.
        ("fhir", _) if bearer.is_none() => StatusCode::UNAUTHORIZED.into_response(),
        ("store", "/signed/errors") => {
            "{\"resourceType\": \"OperationOutcome\", \"issue\": [{\"severity\": \"error\", \"code\": \"invalid\", \"diagnostics\": \"bad line\"}]}\n".into_response()
        }
        (_, path) => format!(
            "{{\"reference\": \"Patient/{}\"}}\n",
            path.rsplit('/').next().unwrap()
        )
        .into_response(),
    }
}

/// The outbound `$bulk-submit` path reads its status pages and receipt files with
/// the engine's token only on the FHIR server's origin and the status URL's,
/// each redirect hop judged on its own: a page or receipt on any other origin
/// (a pre-signed store URL) is read without it, and a refusal from such a
/// page, which had no token to refuse, keeps the token. A request to the FHIR
/// server follows no redirect to another origin, so a status URL is only ever
/// one the FHIR server named.
#[tokio::test]
async fn a_bulk_poll_sends_the_token_only_to_the_fhir_server_and_status_origins() {
    let world: Shared = Arc::new(Mutex::new(World {
        expires_in: 3600,
        ..World::default()
    }));
    let idp = serve(
        Router::new()
            .route("/token", post(token))
            .with_state(world.clone()),
    )
    .await;
    let p = Arc::new(Mutex::new(Polled::default()));
    for name in ["fhir", "status", "store"] {
        let url = serve(Router::new().fallback(polled).with_state((name, p.clone()))).await;
        p.lock().unwrap().urls.insert(name, url);
    }
    let (fhir, status) = {
        let p = p.lock().unwrap();
        (p.urls["fhir"].clone(), p.urls["status"].clone())
    };
    let source = Arc::new(TokenSource::new(CredentialSettings {
        token_url: format!("{idp}/token"),
        client_id: "hie".into(),
        client_secret: "s3cret".into(),
        scope: None,
    }));
    let bulk = hie::bulk::BulkSubmitter::new(&format!("{fhir}/fhir"), "http://engine.test")
        .with_credentials(Some(source.clone()));

    // The status URL the FHIR server names is the one polled below; a status
    // request it redirects to another origin is not sent there.
    let direct = hie::bulk::BulkSubmitter::new(&format!("{fhir}/direct"), "http://engine.test")
        .with_credentials(Some(source.clone()));
    assert_eq!(
        direct.status_url("lab", "sub").await.unwrap(),
        format!("{status}/status")
    );
    let redirected = bulk.status_url("lab", "sub").await;
    assert_eq!(
        std::mem::take(&mut p.lock().unwrap().seen),
        [
            (
                "fhir",
                "/direct/$bulk-submit-status".to_string(),
                Some("t1".to_string())
            ),
            (
                "fhir",
                "/fhir/$bulk-submit-status".to_string(),
                Some("t1".to_string())
            ),
        ]
    );
    match redirected {
        Err(hie::fhir::SendError::Transient(m)) => {
            assert!(
                m.contains("redirect to another origin is not followed"),
                "{m}"
            );
        }
        other => panic!("expected a transient failure, got {other:?}"),
    }

    let answer = bulk.poll(&format!("{status}/status")).await;
    let token = || Some("t1".to_string());
    let seen = std::mem::take(&mut p.lock().unwrap().seen);
    assert_eq!(
        seen,
        [
            ("status", "/status".to_string(), token()),
            ("fhir", "/receipts/1".to_string(), token()),
            ("status", "/receipts/2".to_string(), token()),
            ("store", "/signed/3?X-Amz-Signature=abc".to_string(), None),
            ("status", "/moved/4".to_string(), token()),
            ("store", "/signed/4?X-Amz-Signature=mno".to_string(), None),
            ("status", "/moved/6".to_string(), token()),
            ("fhir", "/receipts/6".to_string(), token()),
            (
                "store",
                "/signed/errors?X-Amz-Signature=def".to_string(),
                None
            ),
            ("store", "/pages/2?X-Amz-Signature=ghi".to_string(), None),
            ("status", "/receipts/5".to_string(), token()),
        ]
    );

    match answer.unwrap() {
        hie::bulk::Poll::Done {
            references, errors, ..
        } => {
            let mut references: Vec<String> = references.into_iter().collect();
            references.sort();
            assert_eq!(
                references,
                [
                    "Patient/1",
                    "Patient/2",
                    "Patient/3",
                    "Patient/4",
                    "Patient/5",
                    "Patient/6"
                ]
            );
            assert_eq!(errors, 1);
        }
        other => panic!("expected the poll to finish, got {other:?}"),
    }

    // A next page on the store whose signature expired answers 403 to a request
    // that carried no token: the poll is tried again later, with the same token.
    match bulk.poll(&format!("{status}/expired")).await {
        Err(hie::fhir::SendError::Transient(m)) => {
            assert!(!m.contains("did not accept the engine's token"), "{m}");
        }
        other => panic!("expected a transient failure, got {other:?}"),
    }
    assert_eq!(
        std::mem::take(&mut p.lock().unwrap().seen),
        [
            ("status", "/expired".to_string(), token()),
            (
                "store",
                "/pages/expired?X-Amz-Signature=jkl".to_string(),
                None
            ),
        ]
    );
    assert_eq!(source.bearer().await.unwrap(), "t1");
    assert_eq!(world.lock().unwrap().issued, ["t1"]);
}
