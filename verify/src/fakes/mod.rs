//! Programmable in-process stand-ins for everything the engine talks to. Each
//! records a request in its journal **before** applying an injected fault, so
//! "refused", "never reached" and "committed but the answer was lost" stay
//! distinguishable.

pub mod hfs;
pub mod hfs_bulk;
pub mod hts;
pub mod idp;
pub mod mllp;
pub mod s3;
pub mod sigv4;
pub mod source_fhir;
pub mod sqs;
pub mod webhook;

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, StreamBody, combinators::BoxBody};
use hyper::body::{Frame, Incoming};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::Value;

/// Milliseconds of `CLOCK_MONOTONIC`: shared by every process on the host,
/// never stepped.
pub fn monotonic_ms() -> i64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid timespec for clock_gettime to fill.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec * 1000 + ts.tv_nsec / 1_000_000
}

/// One request a stand-in received, as received.
#[derive(Clone, Debug, Serialize)]
pub struct Req {
    pub seq: u64,
    /// The stand-in's name (`hfs`, `hfs-status`, `webhook`, ...).
    pub server: String,
    /// `http://127.0.0.1:port` of the listener that took it.
    pub origin: String,
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: BTreeMap<String, String>,
    #[serde(serialize_with = "ser_body")]
    pub body: Bytes,
    pub at: String,
    /// When it arrived on the monotonic clock. Intervals between requests
    /// are measured on it: a wall clock that is stepped (a VM's time sync)
    /// would stretch or shrink them.
    #[serde(skip)]
    pub received: Instant,
    /// The same instant as milliseconds of Linux's `CLOCK_MONOTONIC`, which
    /// other processes read too (Python's `time.monotonic_ns()`).
    #[serde(skip)]
    pub mono_ms: i64,
    #[serde(skip)]
    pub fd: i32,
}

fn ser_body<S: serde::Serializer>(b: &Bytes, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&String::from_utf8_lossy(b))
}

impl Req {
    /// Milliseconds from `earlier`'s arrival to this one's, on the monotonic clock.
    pub fn ms_after(&self, earlier: &Req) -> i64 {
        let ms = |d: Duration| d.as_millis() as i64;
        match self.received.checked_duration_since(earlier.received) {
            Some(d) => ms(d),
            None => -ms(earlier.received - self.received),
        }
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    pub fn bearer(&self) -> Option<&str> {
        self.header("authorization").and_then(|h| {
            h.strip_prefix("Bearer ")
                .or_else(|| h.strip_prefix("bearer "))
        })
    }

    pub fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// Decoded query pairs, in order.
    pub fn query_pairs(&self) -> Vec<(String, String)> {
        url::form_urlencoded::parse(self.query.as_bytes())
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect()
    }

    pub fn query_param(&self, name: &str) -> Option<String> {
        self.query_pairs()
            .into_iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v)
    }

    pub fn target(&self) -> String {
        if self.query.is_empty() {
            self.path.clone()
        } else {
            format!("{}?{}", self.path, self.query)
        }
    }

    /// Sets `SO_LINGER` to zero so dropping the connection sends a RST.
    pub fn arm_rst(&self) {
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        // SAFETY: setsockopt on a socket fd this server owns, still open while
        // its request is handled.
        unsafe {
            libc::setsockopt(
                self.fd,
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                &linger as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::linger>() as libc::socklen_t,
            );
        }
    }
}

type Body = BoxBody<Bytes, std::io::Error>;

/// What a stand-in answers.
pub enum Reply {
    Http {
        status: u16,
        headers: Vec<(String, String)>,
        body: Bytes,
    },
    /// Close the connection without an answer (the request was received).
    Close,
    /// Reset the connection without an answer.
    Rst,
    /// Hold the connection for a while, then close it without an answer.
    Hang(Duration),
    /// Send the status, headers and `Content-Length` of `body`, then only its
    /// first `cut` bytes, then reset.
    Truncated {
        status: u16,
        headers: Vec<(String, String)>,
        body: Bytes,
        cut: usize,
    },
    /// Send the answer slowly: each chunk after its delay.
    Slow {
        status: u16,
        headers: Vec<(String, String)>,
        chunks: Vec<(Duration, Bytes)>,
    },
}

impl Reply {
    pub fn status(status: u16) -> Reply {
        Reply::Http {
            status,
            headers: vec![],
            body: Bytes::new(),
        }
    }

    pub fn json(status: u16, v: &Value) -> Reply {
        Reply::Http {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body: Bytes::from(serde_json::to_vec(v).unwrap()),
        }
    }

    pub fn fhir(status: u16, v: &Value) -> Reply {
        Reply::Http {
            status,
            headers: vec![("content-type".into(), "application/fhir+json".into())],
            body: Bytes::from(serde_json::to_vec(v).unwrap()),
        }
    }

    pub fn bytes(status: u16, content_type: &str, body: impl Into<Bytes>) -> Reply {
        Reply::Http {
            status,
            headers: vec![("content-type".into(), content_type.into())],
            body: body.into(),
        }
    }

    pub fn text(status: u16, body: &str) -> Reply {
        Reply::bytes(status, "text/plain", body.to_string())
    }

    pub fn header(mut self, k: &str, v: &str) -> Reply {
        if let Reply::Http { headers, .. }
        | Reply::Truncated { headers, .. }
        | Reply::Slow { headers, .. } = &mut self
        {
            headers.push((k.to_string(), v.to_string()));
        }
        self
    }

    /// A FHIR `OperationOutcome` with one issue.
    pub fn outcome(status: u16, code: &str, text: &str) -> Reply {
        Reply::fhir(
            status,
            &serde_json::json!({
                "resourceType": "OperationOutcome",
                "issue": [{"severity": "error", "code": code, "diagnostics": text}]
            }),
        )
    }
}

/// An injected fault: replaces the stand-in's own answer for matching requests.
#[derive(Clone, Debug)]
pub enum Fault {
    Status(u16),
    StatusBody {
        status: u16,
        content_type: String,
        body: String,
        headers: Vec<(String, String)>,
    },
    Close,
    Rst,
    Hang(Duration),
    /// Wait, then answer normally.
    Delay(Duration),
    /// Apply the request (the stand-in's own effect happens), then lose the
    /// answer: "committed but the answer was lost".
    CommitThenClose,
    /// Answer normally but cut the body after `n` bytes and reset.
    TruncateAfter(usize),
}

impl Fault {
    pub fn to_reply(&self) -> Option<Reply> {
        Some(match self {
            Fault::Status(s) => Reply::status(*s),
            Fault::StatusBody {
                status,
                content_type,
                body,
                headers,
            } => {
                let mut r = Reply::bytes(*status, content_type, body.clone());
                for (k, v) in headers {
                    r = r.header(k, v);
                }
                r
            }
            Fault::Close => Reply::Close,
            Fault::Rst => Reply::Rst,
            Fault::Hang(d) => Reply::Hang(*d),
            Fault::Delay(_) | Fault::CommitThenClose | Fault::TruncateAfter(_) => return None,
        })
    }
}

type Matcher = Arc<dyn Fn(&Req) -> bool + Send + Sync>;

struct FaultRule {
    matcher: Matcher,
    remaining: Option<u32>,
    fault: Fault,
}

/// A queue of faults by request matcher. The first rule that matches and has
/// uses left applies, once per request.
#[derive(Clone, Default)]
pub struct Faults {
    rules: Arc<Mutex<Vec<FaultRule>>>,
}

impl Faults {
    /// `times: None` applies until cleared.
    pub fn push(
        &self,
        matcher: impl Fn(&Req) -> bool + Send + Sync + 'static,
        times: Option<u32>,
        fault: Fault,
    ) {
        self.rules.lock().unwrap().push(FaultRule {
            matcher: Arc::new(matcher),
            remaining: times,
            fault,
        });
    }

    /// Fault every request whose method is `method` and path starts with `prefix`.
    pub fn on(&self, method: &'static str, prefix: &'static str, times: Option<u32>, fault: Fault) {
        self.push(
            move |r| (method == "*" || r.method == method) && r.path.starts_with(prefix),
            times,
            fault,
        );
    }

    pub fn clear(&self) {
        self.rules.lock().unwrap().clear();
    }

    pub fn take(&self, req: &Req) -> Option<Fault> {
        let mut rules = self.rules.lock().unwrap();
        for rule in rules.iter_mut() {
            if rule.remaining == Some(0) || !(rule.matcher)(req) {
                continue;
            }
            if let Some(n) = rule.remaining.as_mut() {
                *n -= 1;
            }
            return Some(rule.fault.clone());
        }
        None
    }
}

/// Every request a stand-in received, in arrival order.
#[derive(Clone, Default)]
pub struct Journal {
    reqs: Arc<Mutex<Vec<Req>>>,
}

impl Journal {
    pub fn push(&self, r: Req) {
        self.reqs.lock().unwrap().push(r);
    }

    pub fn all(&self) -> Vec<Req> {
        self.reqs.lock().unwrap().clone()
    }

    pub fn len(&self) -> usize {
        self.reqs.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn matching(&self, f: impl Fn(&Req) -> bool) -> Vec<Req> {
        self.reqs
            .lock()
            .unwrap()
            .iter()
            .filter(|r| f(r))
            .cloned()
            .collect()
    }

    pub fn count(&self, f: impl Fn(&Req) -> bool) -> usize {
        self.reqs.lock().unwrap().iter().filter(|r| f(r)).count()
    }

    pub fn clear(&self) {
        self.reqs.lock().unwrap().clear();
    }
}

pub type HandlerFn = Arc<dyn Fn(Req) -> Pin<Box<dyn Future<Output = Reply> + Send>> + Send + Sync>;

static SEQ: AtomicU64 = AtomicU64::new(1);

/// The stand-ins one scenario started, stopped together when it ends.
#[derive(Default)]
pub struct Owned {
    stops: Mutex<Vec<Arc<tokio::sync::watch::Sender<bool>>>>,
}

impl Owned {
    /// Closes every listener and every open connection of the scenario's
    /// stand-ins (a connection held by a `Hang` fault included).
    pub fn stop_all(&self) {
        // Also called while unwinding (Drop): a poisoned lock still stops.
        let mut stops = self.stops.lock().unwrap_or_else(|e| e.into_inner());
        for s in stops.drain(..) {
            let _ = s.send(true);
        }
    }
}

/// A scenario that panicked never reaches `stop_all`: its stand-ins stop
/// when the registry goes.
impl Drop for Owned {
    fn drop(&mut self) {
        self.stop_all();
    }
}

tokio::task_local! {
    static OWNER: Arc<Owned>;
}

/// Runs `f` with the stand-ins it starts registered in `owned`.
pub async fn scoped<F: std::future::Future>(owned: Arc<Owned>, f: F) -> F::Output {
    OWNER.scope(owned, f).await
}

/// An HTTP/1.1 listener feeding a handler, journaling every request first.
#[derive(Clone)]
pub struct Server {
    pub name: String,
    pub addr: SocketAddr,
    pub journal: Journal,
    /// The host the engine reaches stand-ins at (loopback, or the container
    /// callback host).
    pub engine_host: String,
    shutdown: Arc<tokio::sync::watch::Sender<bool>>,
}

impl Server {
    pub async fn start(
        name: &str,
        bind: &str,
        engine_host: &str,
        handler: HandlerFn,
    ) -> Result<Server> {
        let listener = tokio::net::TcpListener::bind(format!("{bind}:0"))
            .await
            .with_context(|| format!("binding the {name} stand-in"))?;
        let addr = listener.local_addr()?;
        let journal = Journal::default();
        let (tx, stop_rx) = tokio::sync::watch::channel(false);
        let shutdown = Arc::new(tx);
        let _ = OWNER.try_with(|o| o.stops.lock().unwrap().push(shutdown.clone()));
        let server = Server {
            name: name.to_string(),
            addr,
            journal: journal.clone(),
            engine_host: engine_host.to_string(),
            shutdown: shutdown.clone(),
        };
        let origin = format!("http://127.0.0.1:{}", addr.port());
        let name = name.to_string();
        tokio::spawn(async move {
            let mut stopped = stop_rx.clone();
            loop {
                let accepted = tokio::select! {
                    a = listener.accept() => a,
                    _ = stopped.wait_for(|s| *s) => break,
                };
                let Ok((stream, _peer)) = accepted else {
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let fd = stream.as_raw_fd();
                let handler = handler.clone();
                let journal = journal.clone();
                let origin = origin.clone();
                let name = name.clone();
                let mut conn_stopped = stop_rx.clone();
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let handler = handler.clone();
                        let journal = journal.clone();
                        let origin = origin.clone();
                        let name = name.clone();
                        async move { serve_one(req, fd, &name, &origin, journal, handler).await }
                    });
                    let conn = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(TokioIo::new(stream), svc);
                    tokio::select! {
                        _ = conn => {}
                        _ = conn_stopped.wait_for(|s| *s) => {}
                    }
                });
            }
        });
        Ok(server)
    }

    /// The URL this harness uses.
    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }

    /// The URL the engine uses.
    pub fn engine_url(&self) -> String {
        format!("http://{}:{}", self.engine_host, self.addr.port())
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn stop(&self) {
        let _ = self.shutdown.send(true);
    }
}

#[derive(Debug)]
struct Dropped;
impl std::fmt::Display for Dropped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("connection dropped by the stand-in")
    }
}
impl std::error::Error for Dropped {}

async fn serve_one(
    req: Request<Incoming>,
    fd: i32,
    name: &str,
    origin: &str,
    journal: Journal,
    handler: HandlerFn,
) -> Result<Response<Body>, Dropped> {
    let (parts, body) = req.into_parts();
    let body = body
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();
    let mut headers = BTreeMap::new();
    for (k, v) in &parts.headers {
        let v = String::from_utf8_lossy(v.as_bytes()).into_owned();
        headers
            .entry(k.as_str().to_ascii_lowercase())
            .and_modify(|e: &mut String| {
                e.push_str(", ");
                e.push_str(&v);
            })
            .or_insert(v);
    }
    let r = Req {
        seq: SEQ.fetch_add(1, Ordering::SeqCst),
        server: name.to_string(),
        origin: origin.to_string(),
        method: parts.method.as_str().to_string(),
        path: parts.uri.path().to_string(),
        query: parts.uri.query().unwrap_or_default().to_string(),
        headers,
        body,
        at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        received: Instant::now(),
        mono_ms: monotonic_ms(),
        fd,
    };
    journal.push(r.clone());
    let reply = handler(r.clone()).await;
    to_response(reply, &r).await
}

fn full(b: Bytes) -> Body {
    Full::new(b).map_err(|e: Infallible| match e {}).boxed()
}

fn build(status: u16, headers: &[(String, String)], body: Body) -> Response<Body> {
    let mut resp = Response::builder().status(status);
    for (k, v) in headers {
        resp = resp.header(k.as_str(), v.as_str());
    }
    resp.body(body)
        .unwrap_or_else(|_| Response::new(full(Bytes::new())))
}

async fn to_response(reply: Reply, req: &Req) -> Result<Response<Body>, Dropped> {
    match reply {
        Reply::Http {
            status,
            headers,
            body,
        } => Ok(build(status, &headers, full(body))),
        Reply::Close => Err(Dropped),
        Reply::Rst => {
            req.arm_rst();
            Err(Dropped)
        }
        Reply::Hang(d) => {
            tokio::time::sleep(d).await;
            Err(Dropped)
        }
        Reply::Truncated {
            status,
            mut headers,
            body,
            cut,
        } => {
            headers.push(("content-length".into(), body.len().to_string()));
            let fd = req.fd;
            let first = body.slice(..cut.min(body.len()));
            let stream = futures::stream::iter(vec![
                Ok::<_, std::io::Error>(Frame::data(first)),
                Err(std::io::Error::other("cut by the stand-in")),
            ]);
            let armed = Req { fd, ..req.clone() };
            armed.arm_rst();
            Ok(build(
                status,
                &headers,
                BodyExt::boxed(StreamBody::new(stream)),
            ))
        }
        Reply::Slow {
            status,
            headers,
            chunks,
        } => {
            let stream = futures::stream::unfold(chunks.into_iter(), |mut it| async move {
                let (d, b) = it.next()?;
                tokio::time::sleep(d).await;
                Some((Ok::<_, std::io::Error>(Frame::data(b)), it))
            });
            Ok(build(
                status,
                &headers,
                BodyExt::boxed(StreamBody::new(stream)),
            ))
        }
    }
}

/// Wraps an async closure as a handler.
pub fn handler<F, Fut>(f: F) -> HandlerFn
where
    F: Fn(Req) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Reply> + Send + 'static,
{
    Arc::new(move |r| Box::pin(f(r)))
}

/// Applies an injected fault around a stand-in's normal answer.
pub async fn with_fault<F, Fut>(faults: &Faults, req: &Req, normal: F) -> Reply
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Reply>,
{
    match faults.take(req) {
        None => normal().await,
        Some(Fault::Delay(d)) => {
            tokio::time::sleep(d).await;
            normal().await
        }
        Some(Fault::CommitThenClose) => {
            let _ = normal().await;
            Reply::Close
        }
        Some(Fault::TruncateAfter(n)) => match normal().await {
            Reply::Http {
                status,
                headers,
                body,
            } => Reply::Truncated {
                status,
                headers,
                body,
                cut: n,
            },
            other => other,
        },
        Some(f) => f.to_reply().unwrap_or(Reply::Close),
    }
}

/// Every stand-in a scenario started, for the oracles and the artifacts.
pub trait Observed: Send + Sync {
    fn name(&self) -> String;
    fn requests(&self) -> Vec<Req>;
}

impl Observed for Server {
    fn name(&self) -> String {
        self.name.clone()
    }
    fn requests(&self) -> Vec<Req> {
        self.journal.all()
    }
}
