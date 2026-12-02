//! What is verified: a built binary (with the runtime next to it), a release
//! archive, or a Docker image. The harness only ever takes a path or a tag.

pub mod binary;
pub mod docker;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;

use crate::report::Failure;

/// The program under test.
#[derive(Clone, Debug)]
pub enum TargetKind {
    /// A binary and the directory that holds `hie_runtime/`, `transforms/`,
    /// `sources/` and `examples/` (a checkout or an unpacked release archive).
    Binary { bin: PathBuf, bundle: PathBuf },
    /// A Docker image tag.
    Image { tag: String },
}

#[derive(Clone, Debug)]
pub struct Target {
    pub kind: TargetKind,
    /// The `--no-default-features` binary, for the `no-secrets` profile.
    pub no_secrets_bin: Option<PathBuf>,
    pub label: String,
}

impl Target {
    pub fn binary(bin: PathBuf, bundle: PathBuf) -> Target {
        let label = bin.display().to_string();
        Target {
            kind: TargetKind::Binary { bin, bundle },
            no_secrets_bin: None,
            label,
        }
    }

    pub fn image(tag: String) -> Target {
        Target {
            label: format!("image {tag}"),
            kind: TargetKind::Image { tag },
            no_secrets_bin: None,
        }
    }

    /// The directory holding `hie_runtime/`, `transforms/`, `sources/`.
    pub fn bundle(&self) -> Option<&Path> {
        match &self.kind {
            TargetKind::Binary { bundle, .. } => Some(bundle),
            TargetKind::Image { .. } => None,
        }
    }

    pub fn bin(&self) -> Option<&Path> {
        match &self.kind {
            TargetKind::Binary { bin, .. } => Some(bin),
            TargetKind::Image { .. } => None,
        }
    }
}

/// One HTTP exchange with an instance's API, kept for the oracles and the
/// `api_trace.jsonl` artifact. Bodies are raw (before normalisation).
#[derive(Clone, Debug, Serialize)]
pub struct ApiCall {
    pub instance: String,
    pub method: String,
    pub path: String,
    pub request_body: Option<String>,
    pub status: u16,
    pub response_headers: BTreeMap<String, String>,
    pub response_body: String,
    pub elapsed_ms: u128,
}

/// A response from the engine.
#[derive(Clone, Debug)]
pub struct Resp {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Bytes,
    pub method: String,
    pub path: String,
}

impl Resp {
    pub fn json(&self) -> Result<Value> {
        serde_json::from_slice(&self.body).with_context(|| {
            format!(
                "{} {} answered {} with a body that is not JSON: {}",
                self.method,
                self.path,
                self.status,
                self.text().chars().take(300).collect::<String>()
            )
        })
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// The JSON body, or a failure naming the status when it is not `status`.
    #[track_caller]
    pub fn ok_json(&self, status: u16) -> Result<Value> {
        let loc = std::panic::Location::caller();
        if self.status != status {
            return Err(Failure::new(
                crate::report::FailureKind::Assertion,
                format!(
                    "{} {} answered {} (expected {}): {}",
                    self.method,
                    self.path,
                    self.status,
                    status,
                    self.text().chars().take(500).collect::<String>()
                ),
            )
            .named(format!("http-status:{} {}", self.method, self.path))
            .at(format!("{}:{}", loc.file(), loc.line()))
            .into());
        }
        self.json()
    }
}

/// The shared HTTP trace of a scenario.
pub type Trace = Arc<Mutex<Vec<ApiCall>>>;

/// Lines an instance wrote (stdout and stderr), kept in memory and in a file.
#[derive(Clone, Default)]
pub struct LogBuf {
    pub lines: Arc<Mutex<Vec<String>>>,
    /// Output pipes still being read.
    open: Arc<std::sync::atomic::AtomicUsize>,
}

impl LogBuf {
    pub fn pipe_opened(&self) {
        self.open.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn pipe_closed(&self) {
        self.open.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Waits (at most `limit`) until every pipe of an ended process was read
    /// to its end, so its last lines are in the buffer. A worker that outlived
    /// the engine may hold a pipe open: the wait is bounded.
    pub async fn drained(&self, limit: std::time::Duration) {
        let deadline = std::time::Instant::now() + limit;
        while self.open.load(std::sync::atomic::Ordering::SeqCst) > 0
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    pub fn push(&self, line: String) {
        self.lines.lock().unwrap().push(line);
    }

    pub fn snapshot(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }

    pub fn contains(&self, needle: &str) -> bool {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .any(|l| l.contains(needle))
    }

    pub fn count(&self, needle: &str) -> usize {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains(needle))
            .count()
    }

    pub fn len(&self) -> usize {
        self.lines.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Strips ANSI escapes (a log may be coloured although `NO_COLOR` is set).
pub fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            if chars.peek() == Some(&'[') {
                chars.next();
                for c in chars.by_ref() {
                    if c.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

/// An HTTP client for one instance's API that records every exchange.
#[derive(Clone)]
pub struct ApiClient {
    pub instance: String,
    pub base: String,
    pub http: reqwest::Client,
    pub trace: Trace,
    pub token: Option<String>,
}

impl ApiClient {
    pub fn new(instance: &str, base: String, trace: Trace) -> ApiClient {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(4)
            .build()
            .expect("http client");
        ApiClient {
            instance: instance.to_string(),
            base,
            http,
            trace,
            token: None,
        }
    }

    /// The same client sending `Authorization: Bearer <token>`.
    pub fn with_token(&self, token: impl Into<String>) -> ApiClient {
        let mut c = self.clone();
        c.token = Some(token.into());
        c
    }

    pub async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<Body>,
        headers: &[(&str, &str)],
    ) -> Result<Resp> {
        let url = format!("{}{}", self.base, path);
        let m = reqwest::Method::from_bytes(method.as_bytes())?;
        let mut req = self.http.request(m, &url);
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        let mut request_body = None;
        match body {
            Some(Body::Json(v)) => {
                let s = serde_json::to_string(&v)?;
                request_body = Some(s.clone());
                req = req.header("content-type", "application/json").body(s);
            }
            Some(Body::Raw {
                bytes,
                content_type,
            }) => {
                request_body = Some(String::from_utf8_lossy(&bytes).into_owned());
                if let Some(ct) = content_type {
                    req = req.header("content-type", ct);
                }
                req = req.body(bytes);
            }
            None => {}
        }
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let started = Instant::now();
        let resp = req
            .send()
            .await
            .with_context(|| format!("{method} {path} on {}", self.instance))?;
        let status = resp.status().as_u16();
        let mut hs = BTreeMap::new();
        for (k, v) in resp.headers() {
            hs.insert(
                k.as_str().to_ascii_lowercase(),
                String::from_utf8_lossy(v.as_bytes()).into_owned(),
            );
        }
        let body = resp
            .bytes()
            .await
            .with_context(|| format!("reading {method} {path}"))?;
        self.trace.lock().unwrap().push(ApiCall {
            instance: self.instance.clone(),
            method: method.to_string(),
            path: path.to_string(),
            request_body,
            status,
            response_headers: hs.clone(),
            response_body: String::from_utf8_lossy(&body).into_owned(),
            elapsed_ms: started.elapsed().as_millis(),
        });
        Ok(Resp {
            status,
            headers: hs,
            body,
            method: method.to_string(),
            path: path.to_string(),
        })
    }

    pub async fn get(&self, path: &str) -> Result<Resp> {
        self.send("GET", path, None, &[]).await
    }

    pub async fn post(&self, path: &str, v: Value) -> Result<Resp> {
        self.send("POST", path, Some(Body::Json(v)), &[]).await
    }

    pub async fn post_empty(&self, path: &str) -> Result<Resp> {
        self.send("POST", path, None, &[]).await
    }

    pub async fn put(&self, path: &str, v: Value) -> Result<Resp> {
        self.send("PUT", path, Some(Body::Json(v)), &[]).await
    }

    pub async fn delete(&self, path: &str) -> Result<Resp> {
        self.send("DELETE", path, None, &[]).await
    }

    /// `GET` that must answer 200 with JSON.
    #[track_caller]
    pub fn get_json<'a>(
        &'a self,
        path: &'a str,
    ) -> impl std::future::Future<Output = Result<Value>> + Send + 'a {
        let loc = std::panic::Location::caller();
        async move {
            let r = self.get(path).await?;
            if r.status != 200 {
                bail!(
                    "GET {path} answered {} ({}:{}): {}",
                    r.status,
                    loc.file(),
                    loc.line(),
                    r.text().chars().take(400).collect::<String>()
                );
            }
            r.json()
        }
    }
}

/// A request body.
pub enum Body {
    Json(Value),
    Raw {
        bytes: Vec<u8>,
        content_type: Option<String>,
    },
}
