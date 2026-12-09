//! The `$bulk-submit` delivery path: HFS fetches the source objects itself from a
//! manifest the engine serves, and the engine reads HFS's receipts back.
//!
//! HFS publishes one `{"reference": "Type/id"}` line per resource it stored and one
//! `OperationOutcome` per line it could not, without the input line number. Receipts
//! are therefore mapped to records by `Type/id`, which every pass-through record
//! carries.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::credentials::Credentials;
use crate::destination::Destination;
use crate::fhir::{self, SendError};
use crate::manifest::{LINE_MAX, origin};

/// Whether `path` lies inside `dir`, as the filesystem resolves both (symbolic
/// links and `..` included). A path that cannot be resolved, because it is missing
/// or unreadable, is not inside. A recorded path is otherwise used exactly as
/// stored, so reading or removing it reaches the same file.
pub fn is_within(path: &Path, dir: &Path) -> bool {
    match (std::fs::canonicalize(path), std::fs::canonicalize(dir)) {
        (Ok(path), Ok(dir)) => path.starts_with(dir),
        _ => false,
    }
}

/// The origin of a kept file recorded before origins were stored, decided once
/// at start-up. A store object's name is its basename, so only an entry the
/// engine unpacked is named `zip!/entry`; with its file under the engine's bulk
/// directory, it is one the engine staged itself.
pub fn historical_origin(
    name: &str,
    key: &str,
    local_source: bool,
    bulk_dir: &Path,
) -> &'static str {
    if name.contains("!/") && is_within(Path::new(key), bulk_dir) {
        "staged"
    } else if local_source {
        "local"
    } else {
        "store"
    }
}

/// A bulk failure reason as it may be logged, alerted or stored. Every URL in it
/// (`http://` or `https://`, in any case, up to whitespace, a quote, `<` or `>`)
/// becomes its origin followed by `/…`: its path, query, fragment and user
/// information may carry signatures and tokens. Brackets and parentheses are
/// part of a URL, so a bracketed IPv6 host or a path with parentheses goes with
/// it. Any other word with a query, a `?` followed later in the word by `=`
/// (a relative target such as `/receipts/1?sig=…`, as a server may echo one),
/// loses what follows the `?`: `/receipts/1?…`.
/// The rest of the reason, the operation, the HTTP status and the error, is
/// kept.
pub fn safe_reason(reason: &str) -> String {
    let lower = reason.to_ascii_lowercase();
    let mut out = String::with_capacity(reason.len());
    let mut at = 0;
    while let Some(start) = ["http://", "https://"]
        .iter()
        .filter_map(|scheme| lower[at..].find(scheme).map(|n| at + n))
        .min()
    {
        out.push_str(&reason[at..start]);
        let end = reason[start..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '`' | '<' | '>'))
            .map_or(reason.len(), |n| start + n);
        out.push_str(&origin_of(&reason[start..end]));
        at = end;
    }
    out.push_str(&reason[at..]);
    cut_relative_queries(&out)
}

/// Every word (up to whitespace, a quote, `<` or `>`) that has a `?` followed
/// later in the word by `=` loses what follows that `?`.
fn cut_relative_queries(text: &str) -> String {
    let stop = |c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '`' | '<' | '>');
    let mut out = String::with_capacity(text.len());
    let mut word = String::new();
    let flush = |word: &mut String, out: &mut String| {
        match word.find('?') {
            Some(query) if word[query..].contains('=') => {
                out.push_str(&word[..query]);
                out.push_str("?…");
            }
            _ => out.push_str(word),
        }
        word.clear();
    };
    for c in text.chars() {
        if stop(c) {
            flush(&mut word, &mut out);
            out.push(c);
        } else {
            word.push(c);
        }
    }
    flush(&mut word, &mut out);
    out
}

/// `safe_reason`, with a submission's token replaced by `<token>` wherever it
/// still appears (a path echoed without its scheme, for instance): what the bulk
/// paths store and log about a submission.
pub fn scrub(reason: &str, token: &str) -> String {
    let safe = safe_reason(reason);
    if token.is_empty() {
        safe
    } else {
        safe.replace(token, "<token>")
    }
}

/// A server's answer about a submission, as it is stored: every string in it
/// passed through `scrub`, its structure kept.
pub fn scrub_value(value: &Value, token: &str) -> Value {
    match value {
        Value::String(s) => Value::String(scrub(s, token)),
        Value::Array(items) => Value::Array(items.iter().map(|v| scrub_value(v, token)).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (scrub(k, token), scrub_value(v, token)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// A public key for one submission run: the first 16 hex characters of the
/// SHA-256 of its token. It tells runs apart in the event log and grants nothing.
pub fn run_key(token: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(token.as_bytes()))[..16].to_string()
}

/// A request target as a failure reason may name it: the origin of an absolute
/// URL followed by `/…`, or `<URL>` for anything else (a relative target, or text
/// that does not parse). Never the path, query or user information, which may
/// carry signatures and tokens.
pub fn shown(target: &str) -> String {
    let lower = target.trim_start().to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        origin_of(target.trim())
    } else {
        "<URL>".into()
    }
}

/// `scheme://host[:port]/…` of a URL, or `<URL>` when it has no host.
fn origin_of(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(parsed) => match (parsed.host_str(), parsed.port()) {
            (Some(host), Some(port)) => format!("{}://{host}:{port}/…", parsed.scheme()),
            (Some(host), None) => format!("{}://{host}/…", parsed.scheme()),
            (None, _) => "<URL>".into(),
        },
        Err(_) => "<URL>".into(),
    }
}

/// Redirects followed by a request to HFS, a status page or a receipt file:
/// the HTTP client's own limit, which they had before they were judged hop
/// by hop.
const REDIRECTS: usize = 10;

/// Whether the engine's token may go with a request to `url`: only when it is
/// on the FHIR server's origin or on the origin of the status URL that server
/// gave (where HFS also serves its receipt files), as on the manifest path.
/// Any other origin, such as a pre-signed receipt URL, is read without it.
fn token_goes_to(url: &str, fhir_base: &str, status_url: &str) -> bool {
    let Some(target) = origin(url) else {
        return false;
    };
    origin(fhir_base).as_deref() == Some(target.as_str())
        || origin(status_url).as_deref() == Some(target.as_str())
}

/// Where a redirect from `from` points, its `Location` read against `from`.
fn redirected_to(response: &reqwest::Response, from: &str) -> Option<String> {
    let location = response
        .headers()
        .get(reqwest::header::LOCATION)?
        .to_str()
        .ok()?;
    Some(url::Url::parse(from).ok()?.join(location).ok()?.to_string())
}

/// What a status poll found.
#[derive(Debug)]
pub enum Poll {
    InProgress,
    Done {
        /// `Type/id` of every resource HFS stored.
        references: HashSet<String>,
        /// How many outcomes HFS gave about lines it could not store.
        errors: usize,
        /// The first of them.
        first_error: Option<String>,
    },
}

/// The most of a refusal's body kept: an OperationOutcome is far smaller,
/// and a longer body (a proxy's page) is drained but not kept.
const KEPT_BODY: usize = 1 << 20;

/// Reads an answer's body to its end, keeping up to `KEPT_BODY` of it only
/// when `keep`: the engine reads nothing from a success, a `429` or a `5xx`
/// but its status and headers.
async fn read_whole(mut response: reqwest::Response, keep: bool) -> reqwest::Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if keep && body.len() + chunk.len() <= KEPT_BODY {
            body.extend_from_slice(&chunk);
        }
    }
    Ok(body)
}

/// An answer of HFS to a post, read whole (its body kept only for a refusal).
struct Answer {
    status: u16,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

pub struct BulkSubmitter {
    http: reqwest::Client,
    /// Reads the status pages and receipt files. It follows no redirect: `get`
    /// follows them by hand, so that each hop decides on its own whether it
    /// gets the token.
    pages: reqwest::Client,
    fhir_base: String,
    public_url: String,
    credentials: Credentials,
    /// Told how each request under the base went; the status pages and receipt
    /// files, whose URLs HFS chooses, are not observed.
    destination: Option<Arc<Destination>>,
}

/// The identifier system the engine submits under; the value is the source id.
/// The same string as the source tag's system (`fhir::SOURCE_TAG_SYSTEM`): both
/// name an engine source, but who submitted a manifest and which source a
/// resource came from are separate facts, so they stay separate constants.
pub const SUBMITTER_SYSTEM: &str = "urn:helios:hie:source";

impl BulkSubmitter {
    pub fn new(fhir_base: &str, public_url: &str) -> Self {
        // The HTTP client sends a request's own headers, the token included,
        // again on every hop it follows, and drops them only on a hop to
        // another host than the one before: a kick-off or status request
        // redirected to another origin, then within it, would carry the token
        // there. So the posts follow a redirect only within the origin they
        // were sent to; another one is the answer (`classify`).
        let http = reqwest::Client::builder()
            .timeout(crate::fhir::HTTP_TIMEOUT)
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                let start = attempt.previous().first().map(|u| u.as_str());
                if attempt.previous().len() > REDIRECTS {
                    attempt.error("too many redirects")
                } else if start.and_then(origin) == origin(attempt.url().as_str()) {
                    attempt.follow()
                } else {
                    attempt.stop()
                }
            }))
            .build()
            .expect("HTTP client");
        let pages = reqwest::Client::builder()
            .timeout(crate::fhir::HTTP_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("HTTP client");
        Self {
            http,
            pages,
            fhir_base: fhir_base.trim_end_matches('/').to_string(),
            public_url: public_url.trim_end_matches('/').to_string(),
            credentials: None,
            destination: None,
        }
    }

    /// The same submitter, telling `destination` how its requests to HFS went.
    pub fn with_destination(mut self, destination: Arc<Destination>) -> Self {
        self.destination = Some(destination);
        self
    }

    /// The same submitter, calling HFS with the engine's token.
    pub fn with_credentials(mut self, credentials: Credentials) -> Self {
        self.credentials = credentials;
        self
    }

    pub fn manifest_url(&self, token: &str) -> String {
        format!("{}/bulk/{token}/manifest.json", self.public_url)
    }

    pub fn file_url(&self, token: &str, file_id: i64) -> String {
        format!("{}/bulk/{token}/files/{file_id}", self.public_url)
    }

    /// The manifest HFS reads: one output entry per object.
    pub fn manifest(&self, entries: &[(String, String, usize)]) -> Value {
        let output: Vec<Value> = entries
            .iter()
            .map(|(resource_type, url, count)| json!({"type": resource_type, "url": url, "count": count}))
            .collect();
        json!({
            "transactionTime": chrono::Utc::now().to_rfc3339(),
            "request": self.public_url,
            "requiresAccessToken": false,
            "outputFormat": "application/fhir+ndjson",
            "output": output,
            "deleted": [],
            "error": [],
        })
    }

    fn parameters(source_id: &str, submission_id: &str, more: Vec<Value>) -> Value {
        let mut parameter = vec![
            json!({"name": "submitter", "valueIdentifier": {"system": SUBMITTER_SYSTEM, "value": source_id}}),
            json!({"name": "submissionId", "valueString": submission_id}),
        ];
        parameter.extend(more);
        json!({"resourceType": "Parameters", "parameter": parameter})
    }

    /// Posts to HFS under the base and reads the answer whole. The answer
    /// counts for the destination once its body has arrived: a connection
    /// that breaks or times out while it is read is the server not
    /// answering, and the attempt may pass.
    async fn post(&self, path: &str, body: &Value) -> Result<Answer, SendError> {
        let request = self
            .http
            .post(format!("{}/{path}", self.fhir_base))
            .header("Content-Type", "application/fhir+json")
            .header("Accept", "application/fhir+json")
            .json(body);
        // Built before it counts as a request to the server.
        let request = fhir::authorize(request, &self.credentials)
            .await?
            .build()
            .map_err(|e| {
                SendError::Transient(format!(
                    "the request to {} could not be built: {}",
                    shown(&self.fhir_base),
                    crate::destination::send_detail(&e)
                ))
            })?;
        // Held until the answer has been read: the destination is not idle
        // while it downloads.
        let exchange = self.destination.as_ref().map(|d| d.start());
        let sent = self.http.execute(request).await;
        if sent.is_err()
            && let Some(exchange) = &exchange
        {
            exchange.observe_send(&sent);
        }
        let response = sent.map_err(|e| {
            SendError::Transient(format!(
                "cannot reach {}: {}",
                shown(&self.fhir_base),
                e.without_url()
            ))
        })?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        // Only a refusal's body is read by the engine (`classify`).
        let used = !matches!(status, 200..=299 | 429 | 500..=599);
        match read_whole(response, used).await {
            Ok(body) => {
                if let Some(exchange) = &exchange {
                    exchange.observe(
                        crate::destination::status_outcome(status),
                        &format!("HTTP {status}"),
                    );
                }
                Ok(Answer {
                    status,
                    headers,
                    body,
                })
            }
            Err(e) => {
                let failure = crate::destination::send_failure(&e)
                    .unwrap_or(crate::destination::Failure::Lost);
                if let Some(exchange) = exchange {
                    exchange.observe(Err(failure), &crate::destination::send_detail(&e));
                }
                // The status line still said the token was refused.
                if matches!(status, 401 | 403) && self.credentials.is_some() {
                    return Err(fhir::refused_token(status, &self.credentials).await);
                }
                Err(SendError::Transient(format!(
                    "reading the answer of {}: {}",
                    shown(&self.fhir_base),
                    failure.sentence()
                )))
            }
        }
    }

    /// GET `url`, following redirects by hand: each hop gets the engine's token
    /// only when it is on the FHIR server's origin or the status URL's
    /// (`token_goes_to`), so a status page or receipt file on any other origin
    /// (a pre-signed URL) is read without it. The whole chain, the answer's
    /// body included, has `HTTP_TIMEOUT`. Also says whether the answering hop
    /// was sent the token.
    async fn get(
        &self,
        url: &str,
        status_url: &str,
        accept: &str,
    ) -> Result<(reqwest::Response, bool), SendError> {
        let deadline = std::time::Instant::now() + crate::fhir::HTTP_TIMEOUT;
        let mut target = url.to_string();
        for _ in 0..=REDIRECTS {
            let mut request = self
                .pages
                .get(&target)
                .header("Accept", accept)
                .timeout(deadline.saturating_duration_since(std::time::Instant::now()));
            let authorized =
                self.credentials.is_some() && token_goes_to(&target, &self.fhir_base, status_url);
            if authorized {
                request = fhir::authorize(request, &self.credentials).await?;
            }
            let response = request.send().await.map_err(|e| {
                SendError::Transient(format!("fetching {}: {}", shown(&target), e.without_url()))
            })?;
            // The redirects the HTTP client followed; another `3xx`, or one
            // without a `Location`, is the answer, as the client took it.
            if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308)
                && let Some(next) = redirected_to(&response, &target)
            {
                target = next;
                continue;
            }
            return Ok((response, authorized));
        }
        Err(SendError::Transient(format!(
            "more than {REDIRECTS} redirects from {}",
            shown(url)
        )))
    }

    async fn classify(&self, answer: Answer) -> Result<Answer, SendError> {
        match answer.status {
            200..=299 => Ok(answer),
            status @ (429 | 500..=599) => Err(SendError::Transient(format!("HTTP {status}"))),
            // A redirect to another origin is not followed: the FHIR server's
            // address is wrong or moved, which may be set right.
            status @ 300..=399 => Err(SendError::Transient(format!(
                "HTTP {status}: the FHIR server redirected the request, and a redirect to another origin is not followed"
            ))),
            status @ (401 | 403) if self.credentials.is_some() => {
                Err(fhir::refused_token(status, &self.credentials).await)
            }
            status => {
                let body: Value = serde_json::from_slice(&answer.body).unwrap_or(Value::Null);
                Err(SendError::Refused(status, body))
            }
        }
    }

    /// Hands the manifest to HFS and closes the submission: nothing more will be sent under it.
    pub async fn kickoff(
        &self,
        source_id: &str,
        submission_id: &str,
        manifest_url: &str,
    ) -> Result<(), SendError> {
        let body = Self::parameters(
            source_id,
            submission_id,
            vec![
                json!({"name": "manifestUrl", "valueUrl": manifest_url}),
                json!({"name": "fhirBaseUrl", "valueUrl": self.public_url}),
                json!({"name": "submissionStatus", "valueCoding": {"system": "http://hl7.org/fhir/event-status", "code": "completed"}}),
            ],
        );
        let answer = self.post("$bulk-submit", &body).await?;
        self.classify(answer).await?;
        Ok(())
    }

    /// Asks HFS where this submission's status can be polled.
    pub async fn status_url(
        &self,
        source_id: &str,
        submission_id: &str,
    ) -> Result<String, SendError> {
        let body = Self::parameters(source_id, submission_id, vec![]);
        let answer = self.post("$bulk-submit-status", &body).await?;
        let answer = self.classify(answer).await?;
        answer
            .headers
            .get("content-location")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
            .ok_or_else(|| {
                SendError::Transient("no Content-Location on the status kick-off".into())
            })
    }

    /// One poll of the status URL. Done means every page of the status manifest and
    /// every receipt file were read.
    pub async fn poll(&self, status_url: &str) -> Result<Poll, SendError> {
        let mut references = HashSet::new();
        let mut errors = 0;
        let mut first_error = None;
        let mut next = Some(status_url.to_string());
        while let Some(url) = next.take() {
            let (response, authorized) = self.get(&url, status_url, "application/json").await?;
            match response.status().as_u16() {
                202 | 429 => return Ok(Poll::InProgress),
                200 => {}
                status @ (401 | 403) if authorized => {
                    return Err(fhir::refused_token(status, &self.credentials).await);
                }
                // A page on another origin was sent no token (an expired
                // signed URL): the token is kept, and the poll is tried again.
                status @ (401 | 403) if self.credentials.is_some() => {
                    return Err(SendError::Transient(format!(
                        "HTTP {status} polling {}",
                        shown(&url)
                    )));
                }
                status @ (500..=599) => {
                    return Err(SendError::Transient(format!(
                        "HTTP {status} polling {}",
                        shown(&url)
                    )));
                }
                status => {
                    let body: Value = response.json().await.unwrap_or(Value::Null);
                    return Err(SendError::Refused(status, body));
                }
            }
            let manifest: Value = response.json().await.map_err(|e| {
                SendError::Transient(format!(
                    "status manifest at {}: {}",
                    shown(&url),
                    e.without_url()
                ))
            })?;
            let hinted: usize = manifest["output"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|entry| entry["count"].as_u64())
                .fold(0usize, |acc, n| {
                    acc.saturating_add(usize::try_from(n).unwrap_or(usize::MAX))
                })
                .min(500_000);
            references.reserve(hinted);
            for entry in manifest["output"].as_array().into_iter().flatten() {
                if let Some(file_url) = entry["url"].as_str() {
                    self.lines(file_url, status_url, |line| {
                        if let Some(line) = line
                            && let Ok(ReceiptLine {
                                reference: Some(reference),
                            }) = serde_json::from_str::<ReceiptLine>(line)
                        {
                            references.insert(reference);
                        }
                    })
                    .await?;
                }
            }
            for entry in manifest["outcome"].as_array().into_iter().flatten() {
                if let Some(file_url) = entry["url"].as_str() {
                    self.lines(file_url, status_url, |line| {
                        let outcome = match line {
                            // A line that is not JSON is no outcome.
                            Some(line) => match serde_json::from_str::<Value>(line) {
                                Ok(outcome) => Some(outcome),
                                Err(_) => return,
                            },
                            None => None,
                        };
                        errors += 1;
                        first_error.get_or_insert_with(|| match &outcome {
                            Some(outcome) => fhir::outcome_text(outcome),
                            None => format!("an outcome longer than {LINE_MAX} bytes"),
                        });
                    })
                    .await?;
                }
            }
            next = manifest["link"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|l| l["relation"] == "next")
                .and_then(|l| l["url"].as_str())
                .map(str::to_string);
        }
        Ok(Poll::Done {
            references,
            errors,
            first_error,
        })
    }

    /// Reads a receipt file as it arrives, giving each line that is not blank
    /// to `each` as text: a submission's receipts name every resource, so the
    /// file is never held whole. A line over `LINE_MAX` is dropped as it
    /// arrives, and given as `None`.
    async fn lines(
        &self,
        url: &str,
        status_url: &str,
        mut each: impl FnMut(Option<&str>),
    ) -> Result<(), SendError> {
        let mut response = self
            .get(
                url,
                status_url,
                "application/fhir+ndjson, application/x-ndjson, */*",
            )
            .await?
            .0
            .error_for_status()
            .map_err(|e| {
                SendError::Transient(format!("fetching {}: {}", shown(url), e.without_url()))
            })?;
        let mut each = |line: Option<&str>| {
            if line.is_none() {
                tracing::warn!(
                    "a receipt line at {} is longer than {LINE_MAX} bytes; dropped",
                    shown(url)
                );
            }
            each(line);
        };
        let mut splitter = NdjsonChunkSplitter::default();
        while let Some(chunk) = response.chunk().await.map_err(|e| {
            SendError::Transient(format!("reading {}: {}", shown(url), e.without_url()))
        })? {
            splitter.push(&chunk, &mut each);
        }
        splitter.finish(&mut each);
        Ok(())
    }
}

/// One line `Lines` cuts.
pub(crate) enum Line<'a> {
    /// A line that is not blank, without its line feed.
    Text(&'a [u8]),
    /// A line longer than the maximum, told as soon as it is, once: the rest
    /// of it is dropped as it arrives.
    TooLong,
}

/// Cuts a stream of bytes into lines, holding only the unfinished one, and
/// that only up to a maximum. Blank lines are skipped.
pub(crate) struct Lines {
    line: Vec<u8>,
    max: usize,
    /// Within a line already told as too long.
    dropping: bool,
}

impl Lines {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            line: Vec::new(),
            max,
            dropping: false,
        }
    }

    /// Gives `each` every line `chunk` finishes, and any line it makes too
    /// long. Stops at the first error `each` returns.
    pub(crate) fn push<E>(
        &mut self,
        mut chunk: &[u8],
        each: &mut impl FnMut(Line) -> Result<(), E>,
    ) -> Result<(), E> {
        loop {
            let end = chunk.iter().position(|b| *b == b'\n');
            let piece = &chunk[..end.unwrap_or(chunk.len())];
            if !self.dropping {
                if self.line.len() + piece.len() > self.max {
                    self.line.clear();
                    self.dropping = true;
                    each(Line::TooLong)?;
                } else {
                    self.line.extend_from_slice(piece);
                }
            }
            let Some(end) = end else {
                return Ok(());
            };
            if !std::mem::take(&mut self.dropping) {
                self.emit(each)?;
            }
            chunk = &chunk[end + 1..];
        }
    }

    /// The last line, when no line feed ended it.
    pub(crate) fn end<E>(mut self, each: &mut impl FnMut(Line) -> Result<(), E>) -> Result<(), E> {
        if self.dropping {
            return Ok(());
        }
        self.emit(each)
    }

    fn emit<E>(&mut self, each: &mut impl FnMut(Line) -> Result<(), E>) -> Result<(), E> {
        let blank = self.line.iter().all(u8::is_ascii_whitespace);
        let told = if blank {
            Ok(())
        } else {
            each(Line::Text(&self.line))
        };
        self.line.clear();
        told
    }
}

struct ReceiptLine {
    reference: Option<String>,
}

impl<'de> serde::Deserialize<'de> for ReceiptLine {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        use crate::reader::{OptString, StrCow, ValidatingAny};
        use serde::de::{MapAccess, SeqAccess, Visitor};

        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ReceiptLine;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a receipt JSON value")
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_i64<E>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_u64<E>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ReceiptLine { reference: None })
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<ValidatingAny>()?.is_some() {}
                Ok(ReceiptLine { reference: None })
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut reference = None;
                while let Some(key) = map.next_key::<StrCow<'de>>()? {
                    if key.0.as_ref() == "reference" {
                        reference = map.next_value::<OptString>()?.0;
                    } else {
                        let _ = map.next_value::<ValidatingAny>()?;
                    }
                }
                Ok(ReceiptLine { reference })
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// Splits arbitrarily chunked HTTP response bytes into non-empty NDJSON lines
/// without buffering the whole receipt file in memory: the lines `Lines` cuts
/// (at most `LINE_MAX` bytes), as text, without a carriage return before the
/// line feed or a byte-order mark before the first. A line too long is given
/// as `None`.
struct NdjsonChunkSplitter {
    lines: Lines,
    first_line: bool,
}

impl Default for NdjsonChunkSplitter {
    fn default() -> Self {
        Self {
            lines: Lines::new(LINE_MAX),
            first_line: true,
        }
    }
}

impl NdjsonChunkSplitter {
    fn push(&mut self, rest: &[u8], on_line: &mut impl FnMut(Option<&str>)) {
        let first_line = &mut self.first_line;
        let _ = self.lines.push(rest, &mut |line| {
            Self::emit(first_line, line, on_line);
            Ok::<(), std::convert::Infallible>(())
        });
    }

    fn finish(self, on_line: &mut impl FnMut(Option<&str>)) {
        let mut first_line = self.first_line;
        let _ = self.lines.end(&mut |line| {
            Self::emit(&mut first_line, line, on_line);
            Ok::<(), std::convert::Infallible>(())
        });
    }

    fn emit(first_line: &mut bool, line: Line, on_line: &mut impl FnMut(Option<&str>)) {
        let first = std::mem::take(first_line);
        let Line::Text(raw) = line else {
            on_line(None);
            return;
        };
        let mut slice = raw.strip_suffix(b"\r").unwrap_or(raw);
        if first {
            slice = slice.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(slice);
        }
        let text = String::from_utf8_lossy(slice);
        if !text.trim().is_empty() {
            on_line(Some(&text));
        }
    }
}

/// A stable id for a drop: the same files submitted again get the same id, so HFS
/// refuses the repeat instead of ingesting it twice.
pub fn submission_id(source_id: &str, file_hashes: &[&str]) -> String {
    use sha2::Digest;
    let mut hasher = sha2::Sha256::new();
    hasher.update(source_id.as_bytes());
    for h in file_hashes {
        hasher.update(b"\n");
        hasher.update(h.as_bytes());
    }
    format!("hie-{}", &hex::encode(hasher.finalize())[..16])
}

/// The id of a submission over transformed records `first..=last`. One whose
/// NDJSON carries the source tag also hashes its own `token`, so it never shares
/// an id with an earlier submission of the same records: HFS would refuse it as
/// a repeat, and its records would be settled by that earlier one's receipts,
/// for resources sent without the tag (or with it, then without).
pub fn transformed_submission_id(
    source_id: &str,
    first: i64,
    last: i64,
    stamped_token: Option<&str>,
) -> String {
    let span = format!("records {first}-{last}");
    match stamped_token {
        None => submission_id(source_id, &[span.as_str()]),
        Some(token) => submission_id(source_id, &[span.as_str(), "stamped", token]),
    }
}

/// An unguessable token for the manifest and file URLs the engine serves.
pub fn token() -> String {
    hex::encode(rand::random::<[u8; 16]>())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The token goes by origin: scheme, host and port all count, the path does not.
    #[test]
    fn the_token_goes_only_to_the_fhir_server_and_status_origins() {
        let base = "https://hfs.example:8443/fhir";
        let status = "https://status.example/bulk/1";
        assert!(token_goes_to(
            "https://hfs.example:8443/receipts/1",
            base,
            status
        ));
        assert!(token_goes_to(
            "https://status.example:443/r/2",
            base,
            status
        ));
        assert!(!token_goes_to(
            "http://hfs.example:8443/receipts/1",
            base,
            status
        ));
        assert!(!token_goes_to(
            "https://hfs.example/receipts/1",
            base,
            status
        ));
        assert!(!token_goes_to(
            "https://hfs.example:8444/receipts/1",
            base,
            status
        ));
        assert!(!token_goes_to(
            "https://store.example/k?X-Amz-Signature=a",
            base,
            status
        ));
        assert!(!token_goes_to("/receipts/1", base, status));
    }

    /// Every line of `file` cut by `Lines` (at most 8 bytes) from pieces of
    /// `size` bytes; `None` for one too long.
    fn cut(file: &[u8], size: usize) -> Vec<Option<Vec<u8>>> {
        let mut got = Vec::new();
        let mut each = |line: Line| -> Result<(), ()> {
            got.push(match line {
                Line::Text(text) => Some(text.to_vec()),
                Line::TooLong => None,
            });
            Ok(())
        };
        let mut lines = Lines::new(8);
        for piece in file.chunks(size) {
            lines.push(piece, &mut each).unwrap();
        }
        lines.end(&mut each).unwrap();
        got
    }

    #[test]
    fn receipt_lines_are_the_same_however_the_bytes_arrive() {
        let file = b"{\"a\":1}\r\n\n \r\n{\"b\":2}\n123456789\n12345678\n123456789last\nend";
        for size in 1..=file.len() {
            let line = |text: &[u8]| Some(text.to_vec());
            assert_eq!(
                cut(file, size),
                [
                    line(b"{\"a\":1}\r"),
                    line(b"{\"b\":2}"),
                    None,
                    line(b"12345678"),
                    None,
                    line(b"end"),
                ],
                "in pieces of {size}"
            );
        }
        // Told once, as soon as it is too long, even with no line feed after it.
        assert_eq!(cut(&[b'x'; 100], 3), [None]);
        // An error from `each` stops the cut.
        let mut told = 0;
        let stopped = Lines::new(8).push(b"a\nb\nc\n", &mut |_| {
            told += 1;
            Err("stop")
        });
        assert_eq!((stopped, told), (Err("stop"), 1));
    }

    /// A receipt line too long to read does not hold the submission back: it
    /// is dropped, and counts as an error in an outcome file.
    #[tokio::test]
    async fn a_receipt_line_over_the_limit_is_dropped() {
        use axum::routing::get;
        let long = format!("{{\"reference\":\"Patient/{}\"}}", "x".repeat(LINE_MAX));
        let output = format!("{long}\n{{\"reference\":\"Patient/a\"}}\n");
        let outcome = format!(
            "{long}\n{{\"resourceType\":\"OperationOutcome\",\"issue\":[{{\"diagnostics\":\"bad\"}}]}}\n"
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let manifest = json!({
            "output": [{"url": format!("{base}/output")}],
            "outcome": [{"url": format!("{base}/outcome")}],
        });
        let app = axum::Router::new()
            .route("/status", get(move || async move { axum::Json(manifest) }))
            .route("/output", get(move || async move { output }))
            .route("/outcome", get(move || async move { outcome }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let bulk = BulkSubmitter::new(&base, "http://engine.test");
        let polled = bulk.poll(&format!("{base}/status")).await.unwrap();
        let Poll::Done {
            references,
            errors,
            first_error,
        } = polled
        else {
            panic!("{polled:?}");
        };
        assert_eq!(references, HashSet::from(["Patient/a".to_string()]));
        assert_eq!(errors, 2);
        let first_error = first_error.unwrap();
        assert!(first_error.contains("longer than"), "{first_error}");
    }

    /// A server that answers every request with `answer`, then closes.
    async fn cut_off_server(answer: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let n = socket.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&request);
                        if let Some(end) = text.find("\r\n\r\n") {
                            let length = text[..end]
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            if request.len() >= end + 4 + length {
                                break;
                            }
                        }
                    }
                    let _ = socket.write_all(answer.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        format!("http://{addr}")
    }

    /// A kick-off whose answer is cut off while its body is read is the server
    /// not answering: the destination counts it as lost, and the attempt may
    /// pass. One read whole counts as an answer.
    #[tokio::test]
    async fn a_kickoff_answer_counts_once_read_whole() {
        let base = cut_off_server(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/fhir+json\r\nContent-Length: 5000\r\n\r\n{\"resourceType\": \"OperationOutcome\"",
        )
        .await;
        let destination = Arc::new(Destination::new(&base));
        let bulk =
            BulkSubmitter::new(&base, "http://engine.test").with_destination(destination.clone());
        let sent = bulk.kickoff("lab", "sub", "http://engine.test/m").await;
        assert!(matches!(sent, Err(SendError::Transient(_))), "{sent:?}");
        let d = destination.snapshot();
        assert_eq!(d.reachable, Some(false));
        assert_eq!(
            d.last_error,
            Some(crate::destination::Failure::Lost.sentence())
        );

        let base = cut_off_server(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/fhir+json\r\nContent-Length: 2\r\n\r\n{}",
        )
        .await;
        let destination = Arc::new(Destination::new(&base));
        let bulk =
            BulkSubmitter::new(&base, "http://engine.test").with_destination(destination.clone());
        let sent = bulk.kickoff("lab", "sub", "http://engine.test/m").await;
        assert!(matches!(sent, Err(SendError::Refused(400, _))), "{sent:?}");
        assert_eq!(destination.snapshot().reachable, Some(true));

        // A success is drained without being kept, and still counts only
        // once it has arrived whole.
        let base = cut_off_server(
            "HTTP/1.1 200 OK\r\nContent-Type: application/fhir+json\r\nContent-Length: 5000\r\n\r\n{\"resourceType\": \"OperationOutcome\"",
        )
        .await;
        let destination = Arc::new(Destination::new(&base));
        let bulk =
            BulkSubmitter::new(&base, "http://engine.test").with_destination(destination.clone());
        let sent = bulk.kickoff("lab", "sub", "http://engine.test/m").await;
        assert!(matches!(sent, Err(SendError::Transient(_))), "{sent:?}");
        assert_eq!(destination.snapshot().reachable, Some(false));
    }

    #[test]
    fn submission_ids_are_stable_for_the_same_drop() {
        assert_eq!(
            submission_id("lab", &["a", "b"]),
            submission_id("lab", &["a", "b"])
        );
        assert_ne!(
            submission_id("lab", &["a", "b"]),
            submission_id("lab", &["b"])
        );
        assert_ne!(submission_id("lab", &["a"]), submission_id("other", &["a"]));
        assert!(submission_id("lab", &[]).starts_with("hie-"));
    }

    #[test]
    fn a_stamped_submission_never_reuses_an_earlier_id() {
        let unstamped = transformed_submission_id("lab", 1, 9, None);
        // Unstamped ids are what they always were: the same records, the same id.
        assert_eq!(unstamped, submission_id("lab", &["records 1-9"]));
        assert_eq!(unstamped, transformed_submission_id("lab", 1, 9, None));
        let a = transformed_submission_id("lab", 1, 9, Some("t1"));
        let b = transformed_submission_id("lab", 1, 9, Some("t2"));
        assert_ne!(a, unstamped);
        assert_ne!(a, b);
    }

    #[test]
    fn failure_reasons_keep_only_the_origin_of_each_url() {
        assert_eq!(
            safe_reason(
                "HTTP 500 polling https://user:pw@b.s3.amazonaws.com/k/a.ndjson?X-Amz-Signature=s#f"
            ),
            "HTTP 500 polling https://b.s3.amazonaws.com/…"
        );
        // Any case; a comma inside the query does not end the URL; a path that
        // carries a credential (padding, an encoded slash) goes with the path.
        assert_eq!(
            safe_reason("failed HTTPS://h/status?sig=CANARY-UPPERCASE"),
            "failed https://h/…"
        );
        assert_eq!(
            safe_reason("fetching https://h/status?sig=abc,CANARY-COMMA-TAIL: 503"),
            "fetching https://h/… 503"
        );
        assert_eq!(
            safe_reason("reading http://h:8080/t/CANARY-PATH==/x%2FCANARY-ENC/r (timed out)"),
            "reading http://h:8080/… (timed out)"
        );
        // Quotes end a URL; the rest of the reason stays. A bracket does not:
        // it may be part of the host or the path.
        assert_eq!(
            safe_reason(r#"HTTP 400: could not fetch "https://h/o?t=x" [see https://h2/d?k=y]"#),
            r#"HTTP 400: could not fetch "https://h/…" [see https://h2/…"#
        );
        assert_eq!(
            safe_reason("polling https://[::1]:8080/s?X-Amz-Signature=CANARY-V6 failed"),
            "polling https://[::1]:8080/… failed"
        );
        assert_eq!(
            safe_reason("fetching <https://h/a(CANARY-PAREN)/b?sig=x>: 503"),
            "fetching <https://h/…>: 503"
        );
        assert_eq!(
            safe_reason("no URL here, HTTP 503"),
            "no URL here, HTTP 503"
        );
        // A relative target keeps its path, not its query.
        assert_eq!(
            safe_reason(r#"cannot read "/receipts/1?X-Amz-Signature=CANARY" (or ./r?sig=x): 404"#),
            r#"cannot read "/receipts/1?…" (or ./r?… 404"#
        );
        assert_eq!(
            safe_reason("receipts.ndjson?X-Amz-Signature=CANARY and manifest.json?sig=CANARY"),
            "receipts.ndjson?… and manifest.json?…"
        );
        assert_eq!(safe_reason("token ?sig=CANARY"), "token ?…");
        // A question is not a query.
        for text in ["Was it A/B?", "and/or?", "mg/dL?", "is it done? yes"] {
            assert_eq!(safe_reason(text), text);
        }
    }

    #[test]
    fn a_request_target_is_shown_by_its_origin_or_not_at_all() {
        assert_eq!(
            shown("https://h:8443/s?X-Amz-Signature=CANARY"),
            "https://h:8443/…"
        );
        assert_eq!(shown("/status/1?X-Amz-Signature=CANARY"), "<URL>");
        assert_eq!(shown("status/1?sig=CANARY"), "<URL>");
        assert_eq!(shown("https://[::1]/a(b)?sig=CANARY"), "https://[::1]/…");
    }

    #[test]
    fn a_token_is_scrubbed_by_value_and_a_run_key_does_not_reveal_it() {
        let token = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            scrub(&format!("cannot read /bulk/{token}/files/2: 404"), token),
            "cannot read /bulk/<token>/files/2: 404"
        );
        let answer = json!({"issue": [{"diagnostics": format!("GET /bulk/{token}/manifest.json at https://h/x?sig=s"), "n": 1}]});
        assert_eq!(
            scrub_value(&answer, token),
            json!({"issue": [{"diagnostics": "GET /bulk/<token>/manifest.json at https://h/…", "n": 1}]})
        );
        let run = run_key(token);
        assert_eq!(run.len(), 16);
        assert!(!token.contains(&run));
    }

    #[test]
    fn a_manifest_lists_each_object_once() {
        let s = BulkSubmitter::new("http://hfs", "http://hie/");
        let m = s.manifest(&[("Patient".into(), "http://hie/bulk/t/files/1".into(), 3)]);
        assert_eq!(m["output"][0]["type"], "Patient");
        assert_eq!(m["output"][0]["count"], 3);
        assert_eq!(m["requiresAccessToken"], false);
        assert_eq!(s.manifest_url("t"), "http://hie/bulk/t/manifest.json");
    }

    #[test]
    fn streaming_receipt_splitter_handles_arbitrary_chunk_boundaries() {
        let body = concat!(
            "\u{FEFF}{\"reference\":\"Patient/p-1\",\"extra\":{\"nested\":[1,2]}}\r\n",
            "   \n",
            "{\"reference\":\"Observation/obs-\u{00E9}-\u{1F600}\"}\n",
            "{\"reference\":\"Patient/dup-1\",\"reference\":\"Patient/dup-2\"}\n",
            "[\"Patient/array-ignored\"]\n",
            "{\"reference\":\"Patient/bad-num\",\"x\":1e400}\n",
            "{\"reference\":123}\n",
            "not json\n",
            "{\"reference\":\"Encounter/e-last\"}",
        );
        for chunk_size in [1, 2, 3, 5, 11, 32, 1024] {
            let mut splitter = NdjsonChunkSplitter::default();
            let mut refs = Vec::new();
            for chunk in body.as_bytes().chunks(chunk_size) {
                splitter.push(chunk, &mut |line| {
                    if let Ok(ReceiptLine { reference: Some(r) }) =
                        serde_json::from_str::<ReceiptLine>(line.unwrap())
                    {
                        refs.push(r);
                    }
                });
            }
            splitter.finish(&mut |line| {
                if let Ok(ReceiptLine { reference: Some(r) }) =
                    serde_json::from_str::<ReceiptLine>(line.unwrap())
                {
                    refs.push(r);
                }
            });
            assert_eq!(
                refs,
                [
                    "Patient/p-1",
                    "Observation/obs-\u{00E9}-\u{1F600}",
                    "Patient/dup-2",
                    "Encounter/e-last",
                ],
                "chunk_size={chunk_size}"
            );
        }
    }
}
