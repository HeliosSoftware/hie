use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use secrecy::ExposeSecret;
use serde::{Deserialize, Serialize};

use crate::db::is_postgres_url;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub fhir_base_url: String,
    #[serde(default = "default_database")]
    pub database: PathBuf,
    #[serde(default = "default_listen")]
    pub listen: String,
    /// The URL HFS reaches this engine at: manifests and folder-sourced files for
    /// `$bulk-submit` are served from it.
    #[serde(default = "default_public_url")]
    pub public_url: String,
    #[serde(default = "default_python")]
    pub python: String,
    /// The terminology server (HTS) transforms may ask through `lookup` and
    /// `translate`; `HIE_TERMINOLOGY_SERVER` overrides it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminology_url: Option<String>,
    /// One YAML file per source. The engine writes here when a source is created
    /// through the API, so the definitions stay files under version control.
    #[serde(default = "default_sources_dir", alias = "feeds_dir")]
    pub sources_dir: PathBuf,
    /// One Python file per transform; the API lists, edits and tries them here.
    #[serde(default = "default_transforms_dir")]
    pub transforms_dir: PathBuf,
    #[serde(default)]
    pub alerts: AlertConfig,
    /// How the engine delivers, for every source.
    #[serde(default)]
    pub delivery: EngineDeliveryConfig,
    /// How the engine watches whether the FHIR server answers.
    #[serde(default)]
    pub destination: DestinationConfig,
    /// What each transform's worker process may use and how long it may take.
    #[serde(default)]
    pub worker: WorkerConfig,
    /// Where the key that seals connector credentials comes from, when it is
    /// not in the environment.
    #[serde(default)]
    pub secrets: SecretsConfig,
    /// How long the engine keeps its history (events and alerts).
    #[serde(default)]
    pub retention: RetentionConfig,
    /// The directory holding `hie.yaml`; relative paths in source files resolve against it.
    #[serde(skip)]
    pub base_dir: PathBuf,
    /// The configuration file itself, as loaded.
    #[serde(skip)]
    pub path: PathBuf,
    /// Source files left out at load because this build cannot run them.
    #[serde(skip)]
    pub skipped: Vec<SkippedSource>,
}

/// A source file `load` left out, and why: it names a credential and this
/// build has no secret store.
#[derive(Debug, Clone)]
pub struct SkippedSource {
    pub file: PathBuf,
    pub source_id: String,
    /// The `name` the file gives the source.
    pub source_name: String,
    pub reason: String,
}

/// A source that names a credential, in a build without a secret store.
#[derive(Debug, Clone)]
pub struct NeedsSecretBackend {
    pub source: String,
    pub credential: String,
}

impl std::fmt::Display for NeedsSecretBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "source {}: credential {:?} needs a secret store, and this build has none (built without the secrets-native feature)",
            self.source, self.credential
        )
    }
}

impl std::error::Error for NeedsSecretBackend {}

/// The `secrets:` block. It holds a path, never a key.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretsConfig {
    /// A file holding the secret key (base64 of 32 bytes), relative to the
    /// directory holding `hie.yaml`; `HIE_SECRET_KEY_FILE` names one too.
    pub key_file: Option<PathBuf>,
}

/// The `delivery:` block of `hie.yaml`: delivery settings that apply to every
/// source. A source's own `delivery:` is something else (`DeliveryConfig`).
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct EngineDeliveryConfig {
    /// Tag every resource delivered by REST or by `$bulk-submit` from transformed
    /// records with `meta.tag` `urn:helios:hie:source|<source id>`.
    pub stamp_source: bool,
}

/// The `retention:` block: how long the engine keeps its history.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionConfig {
    /// Events and stored alerts, from `1d` to `3650d`. Records, loads and
    /// submissions are not purged.
    pub history: String,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            history: "30d".into(),
        }
    }
}

impl RetentionConfig {
    const MIN: Duration = Duration::from_secs(86_400);
    const MAX: Duration = Duration::from_secs(3650 * 86_400);

    pub fn check(&self) -> Result<()> {
        let history = parse_duration(&self.history).context("retention.history")?;
        if !(Self::MIN..=Self::MAX).contains(&history) {
            bail!(
                "retention.history must be from 1d to 3650d, not {:?}",
                self.history
            );
        }
        Ok(())
    }

    /// The history setting as a duration; the default when it does not parse,
    /// which `check` refuses at load.
    pub fn history(&self) -> Duration {
        parse_duration(&self.history)
            .ok()
            .filter(|d| (Self::MIN..=Self::MAX).contains(d))
            .unwrap_or(Duration::from_secs(30 * 86_400))
    }
}

/// The `alerts:` block: where the alert webhook posts, the secret it signs
/// with, and how long it waits before retrying. `Debug` and every error leave
/// the URL and the secret out: a chat webhook's URL is itself a credential.
#[derive(Clone, Default)]
pub struct AlertConfig {
    /// Trimmed; `None` when unset or blank.
    pub webhook_url: Option<String>,
    /// Trimmed of leading and trailing whitespace when read.
    pub webhook_secret: Option<secrecy::SecretString>,
    /// The wait before the first retry, doubling for each one after it.
    /// `None` means `AlertConfig::DEFAULT_BACKOFF_MS`.
    pub webhook_backoff_ms: Option<u64>,
}

impl std::fmt::Debug for AlertConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlertConfig")
            .field(
                "webhook_url",
                &self.webhook_url.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "webhook_secret",
                &self.webhook_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("webhook_backoff_ms", &self.webhook_backoff_ms)
            .finish()
    }
}

fn is_http_url(text: &str) -> bool {
    url::Url::parse(text)
        .ok()
        .is_some_and(|u| matches!(u.scheme(), "http" | "https") && u.host().is_some())
}

/// `text` without the whitespace around it, in a string of its own exact
/// size; the buffer `text` held is wiped. (The parsed YAML that `text` was
/// copied from is not this function's to wipe.)
fn trimmed(mut text: String) -> String {
    use zeroize::Zeroize;
    let out = text.trim().to_owned();
    text.zeroize();
    out
}

/// What a malformed `alerts:` block is refused with: the keys it may have and
/// nothing of the values it has.
const ALERTS_SHAPE: &str = "alerts: expected a mapping with webhook_url (an http or https URL), webhook_secret (text) and webhook_backoff_ms (milliseconds)";

impl<'de> Deserialize<'de> for AlertConfig {
    /// Every error here is a fixed sentence: the YAML parser's own messages
    /// quote the offending value, which may be the URL or the secret.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value =
            serde_yaml::Value::deserialize(d).map_err(|_| D::Error::custom(ALERTS_SHAPE))?;
        let mut config = AlertConfig::default();
        let map = match value {
            serde_yaml::Value::Null => return Ok(config),
            serde_yaml::Value::Mapping(map) => map,
            _ => return Err(D::Error::custom(ALERTS_SHAPE)),
        };
        for (key, value) in map {
            let text = |what: &str| match &value {
                serde_yaml::Value::Null => Ok(None),
                serde_yaml::Value::String(s) => Ok(Some(s.clone())),
                _ => Err(D::Error::custom(format!("alerts.{what} must be text"))),
            };
            match key.as_str() {
                Some("webhook_url") => {
                    config.webhook_url = text("webhook_url")?
                        .map(|u| u.trim().to_string())
                        .filter(|u| !u.is_empty());
                }
                Some("webhook_secret") => {
                    config.webhook_secret = match text("webhook_secret")? {
                        Some(s) if s.trim().is_empty() => {
                            return Err(D::Error::custom("alerts.webhook_secret is blank"));
                        }
                        // A secret file with a trailing newline signs with
                        // the secret it holds, not with the newline too.
                        other => other.map(|s| secrecy::SecretString::from(trimmed(s))),
                    };
                }
                Some("webhook_backoff_ms") => {
                    config.webhook_backoff_ms = match &value {
                        serde_yaml::Value::Null => None,
                        serde_yaml::Value::Number(n) => Some(n.as_u64().ok_or_else(|| {
                            D::Error::custom(
                                "alerts.webhook_backoff_ms must be a whole number of milliseconds",
                            )
                        })?),
                        _ => {
                            return Err(D::Error::custom(
                                "alerts.webhook_backoff_ms must be a whole number of milliseconds",
                            ));
                        }
                    };
                }
                Some(other) => {
                    // A key that looks like a key is named; anything else
                    // (a pasted URL, say) is not.
                    let named = other.len() <= 64
                        && other.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
                    let which = if named {
                        format!(" {other:?}")
                    } else {
                        String::new()
                    };
                    return Err(D::Error::custom(format!(
                        "alerts: unknown key{which} (use webhook_url, webhook_secret or webhook_backoff_ms)"
                    )));
                }
                None => return Err(D::Error::custom(ALERTS_SHAPE)),
            }
        }
        Ok(config)
    }
}

impl AlertConfig {
    /// Ten seconds: retries after 10, 20, 40, 80 and 160 seconds.
    pub const DEFAULT_BACKOFF_MS: u64 = 10_000;
    /// An hour.
    pub const MAX_BACKOFF_MS: u64 = 3_600_000;

    pub fn backoff_ms(&self) -> u64 {
        self.webhook_backoff_ms.unwrap_or(Self::DEFAULT_BACKOFF_MS)
    }

    /// `HIE_ALERT_WEBHOOK_URL` and `HIE_ALERT_WEBHOOK_SECRET` from `lookup`
    /// (the process environment in `hie`): an unset or blank variable leaves
    /// the file's value; one that is not UTF-8 is refused.
    pub fn apply_env(&mut self, lookup: impl Fn(&str) -> Option<std::ffi::OsString>) -> Result<()> {
        let read = |name: &str| -> Result<Option<String>> {
            match lookup(name) {
                None => Ok(None),
                Some(v) => {
                    let v = v
                        .into_string()
                        .map_err(|_| anyhow::anyhow!("{name} is not valid UTF-8"))?;
                    Ok((!v.trim().is_empty()).then_some(v))
                }
            }
        };
        if let Some(url) = read("HIE_ALERT_WEBHOOK_URL")? {
            let url = url.trim().to_string();
            if !is_http_url(&url) {
                bail!(
                    "HIE_ALERT_WEBHOOK_URL (overriding alerts.webhook_url) is not an http or https URL"
                );
            }
            self.webhook_url = Some(url);
        }
        if let Some(secret) = read("HIE_ALERT_WEBHOOK_SECRET")? {
            self.webhook_secret = Some(secrecy::SecretString::from(trimmed(secret)));
        }
        Ok(())
    }

    /// Refuses a blank secret, a URL that is not http or https, and a backoff
    /// out of range.
    /// The messages never quote the URL.
    pub fn validate(&self) -> Result<()> {
        if self
            .webhook_secret
            .as_ref()
            .is_some_and(|s| s.expose_secret().trim().is_empty())
        {
            bail!("alerts.webhook_secret is blank");
        }
        if self.webhook_url.as_deref().is_some_and(|u| !is_http_url(u)) {
            bail!("alerts.webhook_url is not an http or https URL");
        }
        if !(1..=Self::MAX_BACKOFF_MS).contains(&self.backoff_ms()) {
            bail!(
                "alerts.webhook_backoff_ms must be from 1 to {}",
                Self::MAX_BACKOFF_MS
            );
        }
        Ok(())
    }
}

/// The `destination:` block.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct DestinationConfig {
    /// Seconds without any request to the FHIR server after which the engine
    /// probes its `/metadata`; `0` turns the probe off.
    pub probe_seconds: u64,
}

impl Default for DestinationConfig {
    fn default() -> Self {
        Self { probe_seconds: 60 }
    }
}

impl DestinationConfig {
    pub fn check(&self) -> Result<()> {
        if self.probe_seconds > crate::destination::MAX_PROBE_SECONDS {
            bail!(
                "destination.probe_seconds must be at most {} (0 turns the probe off)",
                crate::destination::MAX_PROBE_SECONDS
            );
        }
        Ok(())
    }

    /// How long the destination stays idle before a probe; zero when off.
    pub fn probe_every(&self) -> Duration {
        Duration::from_secs(self.probe_seconds)
    }
}

/// The `worker:` block: the limits every transform worker process runs under.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerConfig {
    /// Address space per process, in MiB (`RLIMIT_AS` on Linux).
    pub memory_mib: u64,
    /// The largest file a transform may write, in MiB.
    pub file_mib: u64,
    /// Open file descriptors per process.
    pub open_files: u64,
    /// Per record, from before it is written to the worker until the reply line.
    pub request_seconds: u64,
    /// From starting the worker until it is ready.
    pub startup_seconds: u64,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        let limits = crate::worker::WorkerLimits::default();
        Self {
            memory_mib: limits.memory_mib,
            file_mib: limits.file_mib,
            open_files: limits.open_files,
            request_seconds: limits.request.as_secs(),
            startup_seconds: limits.startup.as_secs(),
        }
    }
}

impl WorkerConfig {
    pub fn check(&self) -> Result<()> {
        for (name, value) in [
            ("memory_mib", self.memory_mib),
            ("file_mib", self.file_mib),
            ("open_files", self.open_files),
            ("request_seconds", self.request_seconds),
            ("startup_seconds", self.startup_seconds),
        ] {
            if value < 1 {
                bail!("worker.{name} must be at least 1");
            }
        }
        Ok(())
    }

    pub fn limits(&self) -> crate::worker::WorkerLimits {
        crate::worker::WorkerLimits {
            memory_mib: self.memory_mib,
            file_mib: self.file_mib,
            open_files: self.open_files,
            request: Duration::from_secs(self.request_seconds),
            startup: Duration::from_secs(self.startup_seconds),
        }
    }
}

/// A source: one connection, its format, its transform, how it is delivered and
/// how often data is expected. Serialized as the source's YAML file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedConfig {
    pub id: String,
    pub name: String,
    /// Who to call about this source: one line of display text, never
    /// interpreted. Blank means none.
    #[serde(
        default,
        deserialize_with = "contact_text",
        skip_serializing_if = "Option::is_none"
    )]
    pub contact: Option<String>,
    pub source: SourceConfig,
    #[serde(default)]
    pub format: Format,
    pub transform: PathBuf,
    #[serde(default)]
    pub delivery: DeliveryConfig,
    #[serde(
        default,
        rename = "expect_every",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) expect_every_text: Option<String>,
    #[serde(skip)]
    pub expect_every: Option<Duration>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SourceConfig {
    Folder {
        path: PathBuf,
        #[serde(default = "default_pattern")]
        pattern: String,
        #[serde(default = "default_poll_seconds")]
        poll_seconds: u64,
        #[serde(default = "default_min_file_age_ms")]
        min_file_age_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        archive: Option<PathBuf>,
    },
    /// An S3 bucket, read with the stored credential `credential` names, or
    /// unsigned when `anonymous`.
    S3 {
        bucket: String,
        #[serde(default)]
        prefix: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        /// For S3-compatible stores such as MinIO.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(default = "default_pattern")]
        pattern: String,
        #[serde(default = "default_poll_seconds")]
        poll_seconds: u64,
        #[serde(default = "default_min_file_age_ms")]
        min_file_age_ms: u64,
        #[serde(default = "default_archive_prefix")]
        archive_prefix: String,
        /// A public bucket: no credentials, requests are not signed.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        anonymous: bool,
        /// The stored credential (`/api/secrets`) the bucket and its queue are
        /// read with, by name or id; always its current revision.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        credential: Option<String>,
        /// Someone else's bucket: nothing is moved or written there. Objects the
        /// engine has already taken are recognised by content and left alone.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        read_only: bool,
        /// An SQS queue the bucket's `s3:ObjectCreated:*` notifications go to.
        /// With one, a pass reads the queue instead of listing the bucket; the
        /// bucket is still listed at start and every `relist_seconds`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        queue: Option<String>,
        #[serde(default = "default_relist_seconds")]
        relist_seconds: u64,
        /// The most, in MiB, that is read into memory as a whole: an object that
        /// is not UTF-8 NDJSON, or what a zip unpacks to. A larger one is
        /// refused as unreadable. UTF-8 NDJSON objects are streamed.
        #[serde(
            default = "default_max_whole_object_mib",
            skip_serializing_if = "is_default_max_whole_object_mib"
        )]
        max_whole_object_mib: u64,
    },
    /// Another FHIR server, pulled by `_lastUpdated`: each pass takes what changed
    /// since the last one, per resource type, and hands it on as NDJSON.
    FhirServer {
        url: String,
        /// Resource types to pull, each with its own cursor.
        types: Vec<String>,
        #[serde(default = "default_poll_seconds")]
        poll_seconds: u64,
        /// `_count` per page.
        #[serde(default = "default_page_size")]
        page_size: usize,
        /// Pages per type per pass; the rest waits for the next pass.
        #[serde(default = "default_max_pages")]
        max_pages: usize,
        /// Where to start the first time, as a FHIR instant; everything when unset.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
        /// How to authenticate to that server; anonymous when unset.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth: Option<RemoteAuth>,
    },
    /// A SQL database, read with a query that follows a cursor column: each pass
    /// binds the cursor where the query says `{cursor}` and takes the rows past it.
    Database {
        /// Environment variable holding the connection URL
        /// (`postgres://user:pass@host/db`, `mysql://...`, `sqlite://path`).
        url_env: String,
        /// The query, with `{cursor}` where the cursor value goes and an
        /// `ORDER BY` on the cursor column; a `LIMIT` bounds each run.
        query: String,
        /// The column the cursor follows: its largest value in a run becomes the
        /// next cursor. A monotonic column (an id, an updated-at with a sequence).
        cursor_column: String,
        /// The first cursor value, when the table should not be read from the start.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor_start: Option<String>,
        #[serde(default = "default_poll_seconds")]
        poll_seconds: u64,
        /// Runs of the query per pass; the rest waits for the next pass.
        #[serde(default = "default_max_pages")]
        max_runs: usize,
    },
    /// FHIR Bulk Data manifests a user sends (`POST /api/sources/{id}/manifests`),
    /// by URL or uploaded: each one is handed to the FHIR server with
    /// `$bulk-submit`, which fetches the files itself, and recorded as one load
    /// from its receipts. Nothing is listed or read on a schedule; see
    /// `crate::manifest`.
    Manifest {
        /// Forwarded as `oauthMetadataUrl` in every kick-off of the source.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        oauth_metadata_url: Option<String>,
        /// How often the source polls the FHIR server about its open loads.
        #[serde(default = "default_manifest_poll_seconds")]
        poll_seconds: u64,
    },
    /// An MLLP listener for HL7 v2: every message received is written to `spool`
    /// before it is acknowledged, then picked up from there like a file.
    Mllp {
        /// Address to listen on, e.g. `0.0.0.0:2575`.
        listen: String,
        /// Where received messages wait as files; relative to `hie.yaml`.
        #[serde(default = "default_spool")]
        spool: PathBuf,
        /// How often the spool is picked up.
        #[serde(default = "default_mllp_poll_seconds")]
        poll_seconds: u64,
    },
}

/// The longest contact a source may have, in characters.
pub const CONTACT_MAX_CHARS: usize = 500;

/// A contact as text, or none: a string, or null. A blank one (empty or only
/// whitespace) is none, so it is never written. Anything else is refused,
/// whatever the format: a bare `5550100` in YAML is a number, not text, and
/// would come back as a number in `definition`.
fn contact_text<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    struct Text;
    impl<'de> serde::de::Visitor<'de> for Text {
        type Value = Option<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a contact as text, or null (in a YAML file, quote one that reads as a number or true/false)")
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok((!v.trim().is_empty()).then(|| v.to_string()))
        }
        fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok((!v.trim().is_empty()).then_some(v))
        }
        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
    }
    d.deserialize_any(Text)
}

/// Whether a character would break a contact's single line or reorder the
/// text around it: control characters, the Unicode line and paragraph
/// separators, the bidirectional marks and embedding, override and isolate
/// controls. Refused wherever a contact is read.
fn breaks_contact_line(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061C}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// Whether a character would hide in a contact: the invisible format
/// characters (zero width space, word joiner and invisible operators, the
/// deprecated shaping controls, the byte order mark). The zero width joiner
/// and non-joiner stay: scripts and emoji need them. Refused when a contact
/// is written through the API; a source file that already holds one is
/// loaded, with a warning, so that one saved contact does not stop the start.
fn hides_in_contact(c: char) -> bool {
    matches!(
        c,
        '\u{200B}' | '\u{2060}'..='\u{2064}' | '\u{206A}'..='\u{206F}' | '\u{FEFF}'
    )
}

fn default_spool() -> PathBuf {
    PathBuf::from("spool")
}

fn default_mllp_poll_seconds() -> u64 {
    2
}

fn default_manifest_poll_seconds() -> u64 {
    MANIFEST_POLL_SECONDS
}

/// How often a `manifest` source polls its open loads unless it says.
pub const MANIFEST_POLL_SECONDS: u64 = 10;

/// The longest URL a `manifest` source or submission takes, in characters.
pub const MANIFEST_URL_MAX_CHARS: usize = 2048;

/// Whether `text` is an absolute `http` or `https` URL with a host, of at most
/// `MANIFEST_URL_MAX_CHARS` characters.
pub fn absolute_http_url(text: &str) -> bool {
    text.chars().count() <= MANIFEST_URL_MAX_CHARS && absolute_http_url_any_length(text)
}

/// Whether `text` is an absolute `http` or `https` URL with a host, however long.
pub fn absolute_http_url_any_length(text: &str) -> bool {
    url::Url::parse(text).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https") && u.host_str().is_some_and(|h| !h.is_empty())
    })
}

/// Credentials for a remote FHIR server. Secrets are named by environment
/// variable, never written in the source file.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum RemoteAuth {
    /// An OAuth2 client-credentials grant at the server's identity provider.
    ClientCredentials {
        token_url: String,
        client_id: String,
        client_secret_env: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    /// A fixed bearer token.
    Bearer { token_env: String },
}

fn default_page_size() -> usize {
    200
}

fn default_max_pages() -> usize {
    20
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    #[default]
    Csv,
    Ndjson,
    FhirBundle,
    /// HL7 v2 messages, one or more per file, each starting with `MSH`.
    Hl7v2,
    /// FHIR JSON files read by their extension: `.ndjson` and `.jsonl` as
    /// NDJSON, `.json` as a Bundle (or a single resource). Passthrough only.
    Fhir,
}

impl Format {
    /// The reader a file or zip entry of this name is read with: in a `fhir`
    /// source the one its extension picks, `None` for any other extension;
    /// otherwise the source's format, whatever the name.
    pub fn reader_for(self, name: &str) -> Option<Format> {
        if self != Format::Fhir {
            return Some(self);
        }
        let base = name.rsplit('/').next().unwrap_or(name);
        let (_, extension) = base.rsplit_once('.')?;
        match extension.to_ascii_lowercase().as_str() {
            "ndjson" | "jsonl" => Some(Format::Ndjson),
            "json" => Some(Format::FhirBundle),
            _ => None,
        }
    }

    /// The format as a source file writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Format::Csv => "csv",
            Format::Ndjson => "ndjson",
            Format::FhirBundle => "fhir_bundle",
            Format::Hl7v2 => "hl7v2",
            Format::Fhir => "fhir",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryConfig {
    /// `rest`: batch Bundles, one PUT per record. `bulk_submit`: the source objects
    /// are handed to HFS through a `$bulk-submit` manifest, without a transform.
    #[serde(default)]
    pub method: DeliveryMethod,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_initial_backoff_ms")]
    pub initial_backoff_ms: u64,
    #[serde(default = "default_max_backoff_ms")]
    pub max_backoff_ms: u64,
    #[serde(default = "default_alert_after_attempts")]
    pub alert_after_attempts: u32,
    /// How long the URLs in a manifest stay valid for HFS to fetch the objects.
    #[serde(default = "default_url_ttl_seconds")]
    pub url_ttl_seconds: u64,
    /// Objects per manifest; a larger drop is split into several submissions.
    #[serde(default = "default_manifest_objects_max")]
    pub manifest_objects_max: usize,
    /// What a `$bulk-submit` manifest points at. `source_objects`: the files as
    /// they arrived, read by HFS straight from the source (FHIR NDJSON with ids,
    /// no transform). `transformed`: the engine runs the transform, writes the
    /// resources as NDJSON per resource type and hands those over; a resource
    /// without an `id` gets one derived from its identifier. `auto` (default) is
    /// `source_objects` for NDJSON or Bundle files with the passthrough transform
    /// and `transformed` for everything else, `fhir` included (which refuses
    /// `source_objects`).
    #[serde(default)]
    pub bulk_from: BulkFrom,
    /// Records per submission on the `transformed` path.
    #[serde(default = "default_bulk_records_max")]
    pub bulk_records_max: usize,
    /// Whether the definition names `stamp_source`, whatever its value: that is
    /// an engine setting (`delivery.stamp_source` in `hie.yaml`), refused here
    /// rather than silently ignored. Never written back.
    #[serde(
        default,
        rename = "stamp_source",
        deserialize_with = "present",
        skip_serializing
    )]
    pub misplaced_stamp_source: bool,
}

/// True for any value, `null` included: the key is there.
fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(d)?;
    Ok(true)
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BulkFrom {
    #[default]
    Auto,
    SourceObjects,
    Transformed,
}

fn default_bulk_records_max() -> usize {
    10_000
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMethod {
    #[default]
    Rest,
    BulkSubmit,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            method: DeliveryMethod::Rest,
            batch_size: default_batch_size(),
            initial_backoff_ms: default_initial_backoff_ms(),
            max_backoff_ms: default_max_backoff_ms(),
            alert_after_attempts: default_alert_after_attempts(),
            url_ttl_seconds: default_url_ttl_seconds(),
            manifest_objects_max: default_manifest_objects_max(),
            bulk_from: BulkFrom::Auto,
            bulk_records_max: default_bulk_records_max(),
            misplaced_stamp_source: false,
        }
    }
}

fn default_database() -> PathBuf {
    PathBuf::from("data/hie.db")
}
fn default_listen() -> String {
    "127.0.0.1:8090".into()
}
fn default_python() -> String {
    if cfg!(windows) {
        "py".into()
    } else {
        "python3".into()
    }
}
fn default_sources_dir() -> PathBuf {
    PathBuf::from("sources")
}
fn default_transforms_dir() -> PathBuf {
    PathBuf::from("transforms")
}
fn default_pattern() -> String {
    "*".into()
}
fn default_relist_seconds() -> u64 {
    3600
}
fn default_poll_seconds() -> u64 {
    5
}
fn default_max_whole_object_mib() -> u64 {
    512
}

fn is_default_max_whole_object_mib(mib: &u64) -> bool {
    *mib == default_max_whole_object_mib()
}

fn default_min_file_age_ms() -> u64 {
    1000
}
fn default_archive_prefix() -> String {
    "processed".into()
}
fn default_batch_size() -> usize {
    100
}
fn default_initial_backoff_ms() -> u64 {
    2000
}
fn default_max_backoff_ms() -> u64 {
    300_000
}
fn default_alert_after_attempts() -> u32 {
    5
}
fn default_url_ttl_seconds() -> u64 {
    86_400
}
fn default_manifest_objects_max() -> usize {
    50
}
fn default_public_url() -> String {
    "http://127.0.0.1:8090".into()
}

impl SourceConfig {
    /// Where the source reads from, for logs and the API.
    pub fn describe(&self) -> String {
        match self {
            SourceConfig::Folder { path, .. } => path.display().to_string(),
            SourceConfig::S3 { bucket, prefix, .. } => format!("s3://{bucket}/{prefix}"),
            SourceConfig::FhirServer { url, types, .. } => {
                format!("{url} ({})", types.join(", "))
            }
            SourceConfig::Database {
                url_env,
                cursor_column,
                ..
            } => format!("database ${url_env} by {cursor_column}"),
            SourceConfig::Mllp { listen, spool, .. } => {
                format!("mllp://{listen} (spool {})", spool.display())
            }
            SourceConfig::Manifest { .. } => "manifest".into(),
        }
    }

    pub fn poll_interval(&self) -> Duration {
        match self {
            SourceConfig::Folder { poll_seconds, .. }
            | SourceConfig::S3 { poll_seconds, .. }
            | SourceConfig::FhirServer { poll_seconds, .. }
            | SourceConfig::Database { poll_seconds, .. }
            | SourceConfig::Mllp { poll_seconds, .. }
            | SourceConfig::Manifest { poll_seconds, .. } => Duration::from_secs(*poll_seconds),
        }
    }

    /// The source's `type`, as its definition names it.
    pub fn type_name(&self) -> &'static str {
        match self {
            SourceConfig::Folder { .. } => "folder",
            SourceConfig::S3 { .. } => "s3",
            SourceConfig::FhirServer { .. } => "fhir_server",
            SourceConfig::Database { .. } => "database",
            SourceConfig::Mllp { .. } => "mllp",
            SourceConfig::Manifest { .. } => "manifest",
        }
    }

    /// Whether this is a `manifest` source.
    pub fn is_manifest(&self) -> bool {
        matches!(self, SourceConfig::Manifest { .. })
    }

    /// The stored credential an S3 source is read with, as its definition names it.
    pub fn credential(&self) -> Option<&str> {
        match self {
            SourceConfig::S3 { credential, .. } => credential.as_deref(),
            _ => None,
        }
    }

    /// Checks what the type itself cannot: a FHIR server source needs at least one
    /// resource type, sane paging, and a URL that looks like one; an S3 source
    /// says how it reaches its bucket.
    pub fn check(&self) -> Result<()> {
        if let SourceConfig::FhirServer {
            url,
            types,
            page_size,
            max_pages,
            ..
        } = self
        {
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                bail!("fhir_server url must start with http:// or https://");
            }
            if types.is_empty() {
                bail!("fhir_server needs at least one resource type in types");
            }
            if let Some(bad) = types
                .iter()
                .find(|t| t.is_empty() || !t.chars().all(|c| c.is_ascii_alphanumeric()))
            {
                bail!("fhir_server: {bad:?} is not a resource type");
            }
            if *page_size == 0 || *max_pages == 0 {
                bail!("fhir_server: page_size and max_pages must be at least 1");
            }
        }
        if let SourceConfig::Database {
            url_env,
            query,
            cursor_column,
            max_runs,
            ..
        } = self
        {
            if url_env.trim().is_empty() {
                bail!(
                    "database: url_env names the environment variable holding the connection URL"
                );
            }
            if !query.contains("{cursor}") {
                bail!(
                    "database: the query must use {{cursor}} where the cursor value goes, e.g. WHERE updated_at > {{cursor}}"
                );
            }
            if cursor_column.trim().is_empty()
                || !cursor_column
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                bail!("database: cursor_column must be a column name");
            }
            if *max_runs == 0 {
                bail!("database: max_runs must be at least 1");
            }
        }
        if let SourceConfig::Manifest {
            oauth_metadata_url,
            poll_seconds,
        } = self
        {
            if !(1..=3600).contains(poll_seconds) {
                bail!("manifest: source.poll_seconds must be a whole number from 1 to 3600");
            }
            if let Some(url) = oauth_metadata_url
                && !absolute_http_url(url)
            {
                bail!(
                    "manifest: source.oauth_metadata_url must be an absolute http or https URL of at most {MANIFEST_URL_MAX_CHARS} characters"
                );
            }
        }
        if let SourceConfig::Mllp { listen, .. } = self
            && listen.parse::<std::net::SocketAddr>().is_err()
        {
            bail!("mllp: listen must be an address such as 0.0.0.0:2575, not {listen:?}");
        }
        if let SourceConfig::S3 {
            anonymous,
            credential,
            max_whole_object_mib,
            ..
        } = self
        {
            // None would make every object that is not UTF-8 NDJSON unreadable.
            if *max_whole_object_mib == 0 {
                bail!("s3: max_whole_object_mib must be at least 1");
            }
            match (anonymous, credential) {
                (true, Some(_)) => bail!(
                    "s3: anonymous and credential do not go together: a public bucket is read without credentials"
                ),
                (false, None) => bail!(
                    "s3: say how to reach the bucket: credential: <name or id> of a credential stored through /api/secrets, or anonymous: true for a public bucket. AWS_* credentials from the environment are no longer read"
                ),
                (_, Some(c)) if c.trim().is_empty() || c.chars().count() > 64 => bail!(
                    "s3: credential must be the name (1 to 64 characters) or the id of a stored credential"
                ),
                _ => {}
            }
        }
        if let SourceConfig::S3 {
            queue: Some(queue),
            anonymous,
            relist_seconds,
            ..
        } = self
        {
            if !(queue.starts_with("http://") || queue.starts_with("https://")) {
                bail!("s3: queue must be the SQS queue URL, not {queue:?}");
            }
            if *anonymous {
                bail!(
                    "s3: a queue is read with credentials; anonymous and queue do not go together"
                );
            }
            if *relist_seconds == 0 {
                bail!("s3: relist_seconds must be at least 1");
            }
        }
        Ok(())
    }

    /// Makes a folder's paths absolute against the directory holding `hie.yaml`.
    pub fn resolve(&mut self, base: &Path) {
        if let SourceConfig::Folder { path, archive, .. } = self {
            *path = base.join(&*path);
            if let Some(a) = archive {
                *a = base.join(&*a);
            }
        }
        if let SourceConfig::Mllp { spool, .. } = self {
            *spool = base.join(&*spool);
        }
    }
}

impl FeedConfig {
    /// What a definition written through the API must meet beyond what a load
    /// checks: its contact holds no invisible format character.
    pub fn check_written(&self) -> Result<()> {
        if self
            .contact
            .as_deref()
            .is_some_and(|c| c.chars().any(hides_in_contact))
        {
            bail!(
                "source {}: contact must be one line of plain text, without invisible format characters (such as U+200B or U+FEFF)",
                self.id
            );
        }
        Ok(())
    }

    /// Makes the paths absolute, checks the transform exists and parses `expect_every`.
    pub fn resolve(&mut self, base: &Path) -> Result<()> {
        if self.id.is_empty()
            || !self
                .id
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        {
            bail!(
                "source id {:?} must be lowercase letters, digits and dashes",
                self.id
            );
        }
        if self.name.trim().is_empty() {
            bail!("source {}: name is required", self.id);
        }
        if self.delivery.misplaced_stamp_source {
            bail!(
                "source {}: delivery.stamp_source is an engine setting: set it in the delivery: block of hie.yaml, not in a source",
                self.id
            );
        }
        // Before anything that can skip the file, so an invalid contact is
        // refused in every build.
        if let Some(contact) = &self.contact {
            if contact.chars().count() > CONTACT_MAX_CHARS {
                bail!(
                    "source {}: contact must be at most {CONTACT_MAX_CHARS} characters",
                    self.id
                );
            }
            if contact.chars().any(breaks_contact_line) {
                bail!(
                    "source {}: contact must be one line of plain text, without control, line separator or text direction characters",
                    self.id
                );
            }
            if contact.chars().any(hides_in_contact) {
                tracing::warn!(
                    source = %self.id,
                    "the source's contact holds an invisible format character (such as U+200B or U+FEFF): it is kept as saved, and a change through the API refuses it until it is removed"
                );
            }
        }
        // Also before the early return without a secret backend. A source that
        // is not read from files has its format fixed below, whatever it says.
        if self.format == Format::Fhir
            && matches!(
                self.source,
                SourceConfig::Folder { .. } | SourceConfig::S3 { .. }
            )
        {
            if !self.passthrough() {
                bail!(
                    "source {}: format fhir reads FHIR resources as they are and needs the passthrough transform (fhir_passthrough.py), not {}",
                    self.id,
                    self.transform.display()
                );
            }
            if self.delivery.method == DeliveryMethod::BulkSubmit
                && self.delivery.bulk_from == BulkFrom::SourceObjects
            {
                bail!(
                    "source {}: format fhir hands HFS the transformed resources; bulk_from source_objects cannot take its Bundle files, use transformed or auto",
                    self.id
                );
            }
        }
        self.source.resolve(base);
        self.source
            .check()
            .with_context(|| format!("source {}", self.id))?;
        #[cfg(not(feature = "secrets-native"))]
        if let Some(credential) = self.source.credential() {
            return Err(anyhow::Error::new(NeedsSecretBackend {
                source: self.id.clone(),
                credential: credential.to_string(),
            }));
        }
        // What a server, a query or an MLLP sender hands over has its own shape,
        // whatever the file says; and there is no object for $bulk-submit to fetch.
        // A manifest source has no transform and one delivery: what the FHIR
        // server fetches is the provider's NDJSON, loaded as it is.
        if self.source.is_manifest() {
            self.format = Format::Ndjson;
            self.delivery = DeliveryConfig {
                method: DeliveryMethod::BulkSubmit,
                ..DeliveryConfig::default()
            };
            self.transform = PathBuf::new();
            self.expect_every = None;
            return Ok(());
        }
        let fixed = match self.source {
            SourceConfig::FhirServer { .. } => Some(("fhir_server", Format::Ndjson)),
            SourceConfig::Database { .. } => Some(("database", Format::Ndjson)),
            SourceConfig::Mllp { .. } => Some(("mllp", Format::Hl7v2)),
            _ => None,
        };
        if let Some((kind, format)) = fixed {
            self.format = format;
            if self.delivery.method == DeliveryMethod::BulkSubmit
                && self.delivery.bulk_from == BulkFrom::SourceObjects
            {
                bail!(
                    "source {}: a {kind} source has no file for HFS to fetch; use bulk_from: transformed (the default) or rest",
                    self.id
                );
            }
        }
        self.transform = base.join(&self.transform);
        if !self.transform.is_file() {
            bail!(
                "source {}: transform {} not found",
                self.id,
                self.transform.display()
            );
        }
        self.expect_every = self
            .expect_every_text
            .as_deref()
            .map(parse_duration)
            .transpose()
            .with_context(|| format!("source {}: expect_every", self.id))?;
        Ok(())
    }
}

impl Config {
    /// Where the engine writes the NDJSON it serves for transformed submissions:
    /// next to the SQLite file, or under `data/bulk` when the store is PostgreSQL.
    /// Absolute, so what the engine stages there is recognised wherever it runs.
    pub fn bulk_dir(&self) -> PathBuf {
        let spec = self.database.to_string_lossy();
        let dir = if is_postgres_url(&spec) {
            self.base_dir.join("data").join("bulk")
        } else {
            self.database
                .parent()
                .map(|p| p.join("bulk"))
                .unwrap_or_else(|| PathBuf::from("bulk"))
        };
        std::path::absolute(&dir).unwrap_or(dir)
    }
}

impl FeedConfig {
    /// Whether `$bulk-submit` hands HFS the source objects themselves, which
    /// the engine cannot tag with the source.
    pub fn direct_bulk(&self) -> bool {
        self.delivery.method == DeliveryMethod::BulkSubmit && !self.bulk_transformed()
    }

    /// Whether this is a `manifest` source: no transform, no files of its own.
    pub fn is_manifest(&self) -> bool {
        self.source.is_manifest()
    }

    /// Whether `$bulk-submit` hands HFS the engine's transformed NDJSON rather
    /// than the source objects.
    pub fn bulk_transformed(&self) -> bool {
        if self.delivery.method != DeliveryMethod::BulkSubmit || self.is_manifest() {
            return false;
        }
        match self.delivery.bulk_from {
            BulkFrom::Transformed => true,
            BulkFrom::SourceObjects => false,
            BulkFrom::Auto => {
                !(matches!(self.format, Format::Ndjson | Format::FhirBundle) && self.passthrough())
            }
        }
    }

    /// Whether the transform is the passthrough, which hands FHIR resources on
    /// as they are.
    pub fn passthrough(&self) -> bool {
        self.transform
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == "fhir_passthrough.py")
    }

    /// The source's YAML file, as submitted (paths as given, not resolved). A
    /// `manifest` source is written in its one canonical form: id, name,
    /// contact when set, its `source` block, `format: ndjson` and
    /// `delivery: {method: bulk_submit}`, and nothing else.
    pub fn to_yaml(&self) -> Result<String> {
        if let SourceConfig::Manifest {
            oauth_metadata_url,
            poll_seconds,
        } = &self.source
        {
            use serde_yaml::{Mapping, Value};
            let mut source = Mapping::new();
            source.insert("type".into(), "manifest".into());
            source.insert("poll_seconds".into(), Value::from(*poll_seconds));
            if let Some(url) = oauth_metadata_url {
                source.insert("oauth_metadata_url".into(), url.as_str().into());
            }
            let mut delivery = Mapping::new();
            delivery.insert("method".into(), "bulk_submit".into());
            let mut top = Mapping::new();
            top.insert("id".into(), self.id.as_str().into());
            top.insert("name".into(), self.name.as_str().into());
            if let Some(contact) = &self.contact {
                top.insert("contact".into(), contact.as_str().into());
            }
            top.insert("source".into(), Value::Mapping(source));
            top.insert("format".into(), "ndjson".into());
            top.insert("delivery".into(), Value::Mapping(delivery));
            return Ok(serde_yaml::to_string(&Value::Mapping(top))?);
        }
        Ok(serde_yaml::to_string(self)?)
    }
}

/// Reads a source definition as the API sends it: a `manifest` source by its
/// own rules (`manifest_definition`), any other as it always was.
pub fn definition_from_json(body: &serde_json::Value) -> Result<FeedConfig> {
    if is_manifest_definition(body) {
        return manifest_definition(body);
    }
    Ok(serde_json::from_value(body.clone())?)
}

/// Reads a source file: a `manifest` source by its own rules
/// (`manifest_definition`), any other as it always was.
pub fn definition_from_yaml(text: &str) -> Result<FeedConfig> {
    // A manifest source is told by its YAML, before anything is converted:
    // a file that cannot be read as JSON is refused, never read leniently.
    if let Ok(raw) = serde_yaml::from_str::<serde_yaml::Value>(text)
        && raw
            .get("source")
            .and_then(|s| s.get("type"))
            .and_then(serde_yaml::Value::as_str)
            == Some("manifest")
    {
        let json = serde_json::to_value(&raw).context(
            "a manifest source's definition must hold only what JSON can (string keys, no tags)",
        )?;
        return manifest_definition(&json);
    }
    Ok(serde_yaml::from_str(text)?)
}

fn is_manifest_definition(body: &serde_json::Value) -> bool {
    body.pointer("/source/type").and_then(|t| t.as_str()) == Some("manifest")
}

/// A `manifest` source's definition, checked on what it holds, before any
/// default fills it in: no `transform` and no `expect_every` (not even null),
/// `format` absent or `ndjson`, `delivery` absent or `{method: bulk_submit}`
/// and nothing else, and only the source members it knows. The same rules
/// for the API and for files on disk.
fn manifest_definition(body: &serde_json::Value) -> Result<FeedConfig> {
    use serde_json::{Value, json};
    let Some(top) = body.as_object() else {
        bail!("a source definition is an object");
    };
    let id = top.get("id").and_then(Value::as_str).unwrap_or("?");
    for member in ["transform", "expect_every"] {
        if top.contains_key(member) {
            let why = match member {
                "transform" => {
                    "a manifest source has no transform: the FHIR server loads the provider's NDJSON as it is"
                }
                _ => "no rule is made for a manifest source; create one through /api/alert-rules",
            };
            bail!("source {id}: {member} must be absent ({why})");
        }
    }
    match top.get("format") {
        None => {}
        Some(Value::String(f)) if f == "ndjson" => {}
        Some(_) => bail!("source {id}: format must be absent or ndjson for a manifest source"),
    }
    match top.get("delivery") {
        None => {}
        Some(Value::Object(d)) => {
            if d.is_empty() {
                bail!(
                    "source {id}: delivery must be absent or exactly {{method: bulk_submit}}, not empty"
                );
            }
            for (key, value) in d {
                if key != "method" {
                    bail!(
                        "source {id}: delivery.{key} is not accepted: a manifest source's delivery is exactly {{method: bulk_submit}}"
                    );
                }
                if value != "bulk_submit" {
                    bail!(
                        "source {id}: delivery.method must be bulk_submit: a manifest source is always delivered with $bulk-submit"
                    );
                }
            }
        }
        Some(_) => bail!("source {id}: delivery must be absent or {{method: bulk_submit}}"),
    }
    let Some(source) = top.get("source").and_then(Value::as_object) else {
        bail!("source {id}: source must be an object");
    };
    for key in source.keys() {
        if !matches!(key.as_str(), "type" | "oauth_metadata_url" | "poll_seconds") {
            bail!(
                "source {id}: source.{key} is an unknown member of a manifest source (use oauth_metadata_url or poll_seconds)"
            );
        }
    }
    let oauth_metadata_url = match source.get("oauth_metadata_url") {
        None => None,
        Some(Value::String(url)) => Some(url.clone()),
        Some(_) => {
            bail!("source {id}: source.oauth_metadata_url must be an absolute http or https URL")
        }
    };
    let poll_seconds = match source.get("poll_seconds") {
        None => MANIFEST_POLL_SECONDS,
        Some(v) => v.as_u64().with_context(|| {
            format!("source {id}: source.poll_seconds must be a whole number from 1 to 3600")
        })?,
    };
    // Identity and contact are read as for every source; the rest is the
    // source's one form.
    let mut typed = serde_json::Map::new();
    for member in ["id", "name", "contact"] {
        if let Some(v) = top.get(member) {
            typed.insert(member.into(), v.clone());
        }
    }
    typed.insert("source".into(), json!({"type": "manifest"}));
    typed.insert("transform".into(), json!(""));
    let mut feed: FeedConfig = serde_json::from_value(Value::Object(typed))?;
    feed.source = SourceConfig::Manifest {
        oauth_metadata_url,
        poll_seconds,
    };
    feed.format = Format::Ndjson;
    feed.delivery = DeliveryConfig {
        method: DeliveryMethod::BulkSubmit,
        ..DeliveryConfig::default()
    };
    feed.source
        .check()
        .with_context(|| format!("source {}", feed.id))?;
    Ok(feed)
}

/// Loads `hie.yaml` and every source definition in its `sources_dir`.
/// Relative paths resolve against the directory holding `hie.yaml`.
pub fn load(path: &Path) -> Result<(Config, Vec<FeedConfig>)> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    // The `runtime:` backend is gone. A leftover key would otherwise be ignored
    // and its transforms run in the local worker instead: refuse to start, whatever
    // its value (`runtime: null` and a bare `runtime:` included) and however the
    // key is tagged (`as_str` sees through YAML tags).
    // Its errors may quote anything in the file, a webhook secret included.
    let raw: serde_yaml::Value =
        serde_yaml::from_str(&text).map_err(|e| parse_error(path, true, e))?;
    if raw
        .as_mapping()
        .is_some_and(|m| m.keys().any(|k| k.as_str() == Some("runtime")))
    {
        bail!(
            "`runtime:` in {} is no longer supported: transforms run in the local worker; remove it",
            path.display()
        );
    }
    let mut config: Config = serde_yaml::from_str(&text)
        .map_err(|e| parse_error(path, holds_alert_settings(&raw), e))?;
    config
        .worker
        .check()
        .with_context(|| format!("checking {}", path.display()))?;
    config
        .retention
        .check()
        .with_context(|| format!("checking {}", path.display()))?;
    config
        .destination
        .check()
        .with_context(|| format!("checking {}", path.display()))?;
    let base = path.parent().map(Path::to_path_buf).unwrap_or_default();
    config.base_dir = base.clone();
    config.path = path.to_path_buf();
    if let Some(key_file) = &config.secrets.key_file {
        config.secrets.key_file = Some(base.join(key_file));
    }
    // A PostgreSQL URL is not a path: joining it would turn it into a SQLite
    // file inside a folder named after the URL (password included).
    if !is_postgres_url(&config.database.to_string_lossy()) {
        config.database = base.join(&config.database);
    }
    config.sources_dir = base.join(&config.sources_dir);
    config.transforms_dir = base.join(&config.transforms_dir);
    std::fs::create_dir_all(&config.sources_dir)
        .with_context(|| format!("creating {}", config.sources_dir.display()))?;

    let mut feeds = Vec::new();
    let mut ids = HashSet::new();
    for feed_path in source_files(&config.sources_dir)? {
        let text = std::fs::read_to_string(&feed_path)?;
        let mut feed = definition_from_yaml(&text)
            .with_context(|| format!("parsing {}", feed_path.display()))?;
        if let Err(e) = feed
            .resolve(&base)
            .with_context(|| format!("loading {}", feed_path.display()))
        {
            // A build without a secret store still starts: it leaves out what
            // it cannot run, and says so.
            if let Some(needs) = e.downcast_ref::<NeedsSecretBackend>() {
                tracing::error!(
                    "{}: {needs}; the file is skipped and the engine starts without it",
                    feed_path.display()
                );
                config.skipped.push(SkippedSource {
                    file: feed_path.clone(),
                    source_id: needs.source.clone(),
                    source_name: feed.name.clone(),
                    reason: needs.to_string(),
                });
                continue;
            }
            return Err(e);
        }
        if !ids.insert(feed.id.clone()) {
            bail!("duplicate source id {}", feed.id);
        }
        feeds.push(feed);
    }
    Ok((config, feeds))
}

/// A YAML error in `hie.yaml`; with `hide`, without whatever the parser quotes.
/// YAML lets a value reach an error from anywhere in the file (an alias of the
/// secret used in another field, a repeated key), so no line is safe to quote
/// while the file may hold the webhook's URL or secret.
fn parse_error(path: &Path, hide: bool, e: serde_yaml::Error) -> anyhow::Error {
    if !hide {
        return anyhow::Error::new(e).context(format!("parsing {}", path.display()));
    }
    anyhow::anyhow!(
        "parsing {}: {} (quoted values are not shown: the file may hold the alert webhook's URL or secret)",
        path.display(),
        unquoted(&e.to_string())
    )
}

/// Whether the parsed file gives `alerts:` anything but blank values, keys
/// taken as YAML decodes them.
fn holds_alert_settings(raw: &serde_yaml::Value) -> bool {
    use serde_yaml::Value;
    let blank = |v: &Value| match v {
        Value::Null => true,
        Value::String(s) => s.trim().is_empty(),
        _ => false,
    };
    let Some(top) = raw.as_mapping() else {
        return false;
    };
    top.iter()
        .filter(|(k, _)| k.as_str() == Some("alerts"))
        .any(|(_, alerts)| match alerts {
            Value::Null => false,
            Value::Mapping(m) => m.values().any(|v| !blank(v)),
            _ => true,
        })
}

/// `text` with whatever stands between double quotes or backticks replaced by `…`.
fn unquoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        out.push(c);
        let close = match c {
            '"' => '"',
            '`' => '`',
            _ => continue,
        };
        out.push('…');
        let mut escaped = false;
        for d in chars.by_ref() {
            if escaped {
                escaped = false;
            } else if d == '\\' && close == '"' {
                escaped = true;
            } else if d == close {
                out.push(d);
                break;
            }
        }
    }
    out
}

/// The source files in `dir`, in the order `load` reads them: every `*.yaml`
/// and `*.yml`, whatever its name (a source's id is in its body).
pub fn source_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<std::io::Result<_>>()
        .with_context(|| format!("reading {}", dir.display()))?;
    entries.retain(|p| matches!(p.extension().and_then(|e| e.to_str()), Some("yaml" | "yml")));
    entries.sort();
    Ok(entries)
}

/// The definition of source `id` as `load` would find it in `dir`, resolved
/// against `base`: the one file whose body has that id, whatever the file is
/// called. `None` when no file has it; an error, as at load, when that file
/// does not parse or when two files have it. A file with another id is passed
/// over. So is a file with no id a definition could have (not UTF-8, not YAML,
/// no text `id`), as no start could run it, unless `strict`: then it fails the
/// lookup, as at load. Only the files with that id are parsed as a definition;
/// the id of each other file is read once per content, kept in `ids`.
pub fn find_source(
    dir: &Path,
    base: &Path,
    id: &str,
    ids: &SourceIds,
    strict: bool,
) -> Result<Option<FeedConfig>> {
    let files = source_files(dir)?;
    let mut known = ids.known.lock().expect("source ids lock");
    let present: HashSet<&PathBuf> = files.iter().collect();
    known.retain(|path, _| present.contains(path));
    let mut found = None;
    for path in files {
        let bytes = std::fs::read(&path)?;
        match ids.id_of(&mut known, &path, &bytes) {
            FileId::Source(of) if of == id => {}
            FileId::Source(_) => continue,
            FileId::NotASource(why) if strict => bail!("parsing {}: {why}", path.display()),
            FileId::NotASource(_) => continue,
        }
        let text = String::from_utf8(bytes).expect("an id was read from it as text");
        // Parsed as `load` parses it: a manifest source by its own rules.
        let mut feed =
            definition_from_yaml(&text).with_context(|| format!("parsing {}", path.display()))?;
        if found.is_some() {
            bail!("duplicate source id {id}");
        }
        feed.resolve(base)
            .with_context(|| format!("loading {}", path.display()))?;
        found = Some(feed);
    }
    Ok(found)
}

/// The ids the files in `dir` give, whatever each file is called and whether or
/// not a start could run it: the sources that have a definition on disk. None
/// when there is no such folder.
pub fn defined_ids(dir: &Path, ids: &SourceIds) -> Result<HashSet<String>> {
    let there = dir
        .try_exists()
        .with_context(|| format!("reading {}", dir.display()))?;
    if !there {
        return Ok(HashSet::new());
    }
    let mut known = ids.known.lock().expect("source ids lock");
    let mut defined = HashSet::new();
    for path in source_files(dir)? {
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            // Removed since the folder was listed.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        if let FileId::Source(id) = ids.id_of(&mut known, &path, &bytes) {
            defined.insert(id);
        }
    }
    Ok(defined)
}

/// By path, a hash of the content last read and the id it held.
type KnownIds = std::collections::HashMap<PathBuf, (u64, FileId)>;

/// The id each source file held when `find_source` last read it, by path and
/// a hash of its content: a file is read again only once its content changes.
#[derive(Default)]
pub struct SourceIds {
    known: std::sync::Mutex<KnownIds>,
    /// Files whose id was read, for tests.
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
}

/// What a source file says about its id.
#[derive(Clone)]
enum FileId {
    /// Its `id`, decoded as a definition's is (`id: 123` is `"123"`).
    Source(String),
    /// No id a definition could have (not UTF-8, not YAML, or no text `id`),
    /// and why: no start could load it.
    NotASource(String),
}

impl SourceIds {
    /// The id the file at `path` gives, read again only when its content is
    /// not the one in `known`.
    fn id_of(&self, known: &mut KnownIds, path: &Path, bytes: &[u8]) -> FileId {
        let hash = {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            bytes.hash(&mut h);
            h.finish()
        };
        match known.get(path) {
            Some((seen, id)) if *seen == hash => id.clone(),
            _ => {
                let id = self.read(path, bytes);
                known.insert(path.to_path_buf(), (hash, id.clone()));
                id
            }
        }
    }

    fn read(&self, path: &Path, bytes: &[u8]) -> FileId {
        #[cfg(test)]
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[derive(Deserialize)]
        struct IdOnly {
            id: String,
        }
        let read = std::str::from_utf8(bytes)
            .map_err(|e| e.to_string())
            .and_then(|text| serde_yaml::from_str::<IdOnly>(text).map_err(|e| e.to_string()));
        match read {
            Ok(file) => FileId::Source(file.id),
            Err(why) => {
                tracing::warn!(
                    "{}: no source id read ({why}); the file is passed over until it changes",
                    path.display()
                );
                FileId::NotASource(why)
            }
        }
    }
}

/// Parses `90s`, `30m`, `24h` or `7d`.
pub fn parse_duration(text: &str) -> Result<Duration> {
    let text = text.trim();
    let (number, unit) = text.split_at(
        text.find(|c: char| !c.is_ascii_digit())
            .unwrap_or(text.len()),
    );
    let n: u64 = number
        .parse()
        .with_context(|| format!("invalid duration {text:?}"))?;
    let unit = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => bail!("invalid duration unit in {text:?} (use s, m, h or d)"),
    };
    let secs = n
        .checked_mul(unit)
        .with_context(|| format!("duration {text:?} is too long"))?;
    Ok(Duration::from_secs(secs))
}

/// Matches a file name against a pattern with at most one `*`, ignoring case.
pub fn glob_match(pattern: &str, name: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern.eq_ignore_ascii_case(name),
        Some((prefix, suffix)) => {
            let (n, p, s) = (
                name.to_ascii_lowercase(),
                prefix.to_ascii_lowercase(),
                suffix.to_ascii_lowercase(),
            );
            n.len() >= p.len() + s.len() && n.starts_with(&p) && n.ends_with(&s)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn alerts_from(yaml: &str) -> Result<AlertConfig, String> {
        serde_yaml::from_str::<Config>(&format!("fhir_base_url: http://hfs\n{yaml}"))
            .map(|c| c.alerts)
            .map_err(|e| e.to_string())
    }

    #[test]
    fn alert_settings_default_without_a_block() {
        let alerts = alerts_from("").unwrap();
        assert!(alerts.webhook_url.is_none() && alerts.webhook_secret.is_none());
        assert_eq!(alerts.backoff_ms(), 10_000);
        assert!(alerts.validate().is_ok());
        let alerts = alerts_from("alerts:\n  webhook_url: '  '\n").unwrap();
        assert!(alerts.webhook_url.is_none(), "a blank URL is no URL");
    }

    #[test]
    fn alert_settings_are_read_and_checked() {
        let alerts = alerts_from(
            "alerts:\n  webhook_url: ' https://hooks.example.org/x '\n  webhook_secret: s3cr3t\n  webhook_backoff_ms: 50\n",
        )
        .unwrap();
        assert_eq!(
            alerts.webhook_url.as_deref(),
            Some("https://hooks.example.org/x")
        );
        assert_eq!(
            alerts.webhook_secret.as_ref().unwrap().expose_secret(),
            "s3cr3t"
        );
        assert_eq!(alerts.backoff_ms(), 50);
        assert!(alerts.validate().is_ok());
        let debug = format!("{alerts:?}");
        assert!(
            !debug.contains("hooks.example.org") && !debug.contains("s3cr3t"),
            "{debug}"
        );

        for (yaml, canary) in [
            (
                "alerts:\n  webhook_url: ftp://canary.example.org/x\n",
                "canary",
            ),
            ("alerts:\n  webhook_url: not a url canary\n", "canary"),
            ("alerts:\n  webhook_backoff_ms: 0\n", "webhook_backoff_ms"),
        ] {
            let e = alerts_from(yaml)
                .unwrap()
                .validate()
                .unwrap_err()
                .to_string();
            if canary == "canary" {
                assert!(!e.contains(canary), "{e}");
            }
        }
    }

    #[test]
    fn malformed_alert_settings_never_echo_their_values() {
        for yaml in [
            "alerts: https://canary.example.org/hook\n",
            "alerts:\n  webhook_url: [https://canary.example.org/hook]\n",
            "alerts:\n  webhook_secret: {canary: 1}\n",
            "alerts:\n  webhook_secret: 123456789\n",
            "alerts:\n  webhook_backoff_ms: canary\n",
            "alerts:\n  webhook_backoff_ms: -5\n",
        ] {
            let e = alerts_from(yaml).unwrap_err();
            assert!(!e.contains("canary") && !e.contains("123456789"), "{e}");
        }
        assert!(
            alerts_from("alerts:\n  webhook_secret: '  '\n")
                .unwrap_err()
                .contains("blank")
        );
        let typo = alerts_from("alerts:\n  webhook_secrt: x\n").unwrap_err();
        assert!(typo.contains("webhook_secrt"), "{typo}");
    }

    #[test]
    fn quoted_values_can_be_left_out_of_errors() {
        assert_eq!(
            unquoted(r#"invalid type: string "s3c\"ret", expected `u64` at line 3"#),
            "invalid type: string \"…\", expected `…` at line 3"
        );
    }

    #[test]
    fn a_blank_secret_is_refused_on_every_path() {
        let alerts = AlertConfig {
            webhook_url: Some("https://hooks.example.org/x".into()),
            webhook_secret: Some(secrecy::SecretString::from(" ".to_string())),
            webhook_backoff_ms: None,
        };
        assert!(alerts.validate().unwrap_err().to_string().contains("blank"));
    }

    #[test]
    fn alert_settings_from_the_environment() {
        use std::ffi::OsString;
        let mut alerts =
            alerts_from("alerts:\n  webhook_url: https://file.example.org/x\n").unwrap();
        let env = |pairs: Vec<(&'static str, OsString)>| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| v.clone())
            }
        };
        alerts
            .apply_env(env(vec![("HIE_ALERT_WEBHOOK_URL", " ".into())]))
            .unwrap();
        assert_eq!(
            alerts.webhook_url.as_deref(),
            Some("https://file.example.org/x"),
            "blank is ignored"
        );
        alerts
            .apply_env(env(vec![
                (
                    "HIE_ALERT_WEBHOOK_URL",
                    " https://env.example.org/y ".into(),
                ),
                ("HIE_ALERT_WEBHOOK_SECRET", "from-env".into()),
            ]))
            .unwrap();
        assert_eq!(
            alerts.webhook_url.as_deref(),
            Some("https://env.example.org/y")
        );
        assert_eq!(
            alerts.webhook_secret.as_ref().unwrap().expose_secret(),
            "from-env"
        );
        // A secret read from a file keeps no trailing newline, from either place.
        alerts
            .apply_env(env(vec![(
                "HIE_ALERT_WEBHOOK_SECRET",
                " from-file\n".into(),
            )]))
            .unwrap();
        assert_eq!(
            alerts.webhook_secret.as_ref().unwrap().expose_secret(),
            "from-file"
        );
        let block = alerts_from("alerts:\n  webhook_secret: |\n    from-a-block\n").unwrap();
        assert_eq!(
            block.webhook_secret.as_ref().unwrap().expose_secret(),
            "from-a-block"
        );
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let e = alerts
                .apply_env(env(vec![(
                    "HIE_ALERT_WEBHOOK_SECRET",
                    OsString::from_vec(vec![0xff, 0xfe]),
                )]))
                .unwrap_err();
            assert!(e.to_string().contains("not valid UTF-8"));
        }
    }

    #[test]
    fn durations_parse_with_units() {
        assert_eq!(parse_duration("90s").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("24h").unwrap(), Duration::from_secs(86_400));
        assert!(parse_duration("5 weeks").is_err());
    }

    #[test]
    fn patterns_match_by_prefix_and_suffix() {
        assert!(glob_match("*.csv", "labs.CSV"));
        assert!(glob_match("lab_*.csv", "lab_2026-10-18.csv"));
        assert!(!glob_match("*.csv", "labs.csv.tmp"));
        assert!(glob_match("*", "anything"));
    }

    #[test]
    fn an_s3_source_parses_with_defaults_and_round_trips() {
        let feed: FeedConfig = serde_yaml::from_str(
            "id: x\nname: X\nsource:\n  type: s3\n  bucket: lab\n  prefix: results/\nformat: ndjson\ntransform: t.py\nexpect_every: 24h\n",
        )
        .unwrap();
        assert_eq!(feed.format, Format::Ndjson);
        assert_eq!(feed.source.describe(), "s3://lab/results/");
        let yaml = feed.to_yaml().unwrap();
        let again: FeedConfig = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(again.source.describe(), "s3://lab/results/");
        assert!(yaml.contains("expect_every: 24h"));
        assert!(!yaml.contains("region"));
        assert!(!yaml.contains("max_whole_object_mib"));
        match feed.source {
            SourceConfig::S3 {
                pattern,
                archive_prefix,
                max_whole_object_mib,
                ..
            } => assert_eq!(
                (
                    pattern.as_str(),
                    archive_prefix.as_str(),
                    max_whole_object_mib
                ),
                ("*", "processed", 512)
            ),
            _ => panic!("expected s3"),
        }
    }

    #[test]
    fn source_ids_are_checked_on_resolve() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.py"), "def transform(r, c): return r\n").unwrap();
        let mut feed: FeedConfig = serde_yaml::from_str(
            "id: Bad Id\nname: X\nsource:\n  type: folder\n  path: inbox\ntransform: t.py\n",
        )
        .unwrap();
        assert!(
            feed.resolve(dir.path())
                .unwrap_err()
                .to_string()
                .contains("lowercase")
        );
        feed.id = "good-id".into();
        feed.resolve(dir.path()).unwrap();
        assert!(feed.transform.is_absolute());
    }

    const CONTACT_BASE: &str =
        "id: lab\nname: Lab\nsource:\n  type: folder\n  path: inbox\ntransform: t.py\n";

    fn contact_yaml(line: &str) -> Result<FeedConfig, serde_yaml::Error> {
        serde_yaml::from_str(&format!("{CONTACT_BASE}{line}"))
    }

    #[test]
    fn a_source_hands_over_its_objects_with_auto_for_passthrough_ndjson_and_bundles() {
        let feed = |format: &str, transform: &str, delivery: Value| -> FeedConfig {
            serde_json::from_value(json!({
                "id": "lab", "name": "Lab",
                "source": {"type": "folder", "path": "inbox"}, "format": format,
                "transform": transform, "delivery": delivery,
            }))
            .unwrap()
        };
        let bulk = |from: Option<&str>| match from {
            Some(from) => json!({"method": "bulk_submit", "bulk_from": from}),
            None => json!({"method": "bulk_submit"}),
        };
        let passthrough = "transforms/fhir_passthrough.py";
        assert!(feed("ndjson", passthrough, bulk(None)).direct_bulk());
        assert!(feed("fhir_bundle", passthrough, bulk(None)).direct_bulk());
        assert!(feed("ndjson", "t.py", bulk(Some("source_objects"))).direct_bulk());
        assert!(!feed("ndjson", "t.py", bulk(None)).direct_bulk());
        assert!(!feed("ndjson", passthrough, bulk(Some("transformed"))).direct_bulk());
        assert!(!feed("csv", passthrough, bulk(None)).direct_bulk());
        assert!(!feed("ndjson", passthrough, json!({"method": "rest"})).direct_bulk());
        // Its Bundle files are not NDJSON: the engine writes the resources out.
        assert!(feed("fhir", passthrough, bulk(None)).bulk_transformed());
    }

    #[test]
    fn a_fhir_source_reads_each_file_by_its_extension() {
        for (name, reader) in [
            ("Patient.ndjson", Some(Format::Ndjson)),
            ("drop.zip!/out/Observation.JSONL", Some(Format::Ndjson)),
            ("bundle.json", Some(Format::FhirBundle)),
            ("export.v2/notes.txt", None),
            ("json", None),
        ] {
            assert_eq!(Format::Fhir.reader_for(name), reader, "{name}");
        }
        assert_eq!(Format::Csv.reader_for("x.json"), Some(Format::Csv));
    }

    #[test]
    fn a_format_is_named_as_a_source_file_writes_it() {
        use Format::*;
        for format in [Csv, Ndjson, FhirBundle, Hl7v2, Fhir] {
            assert_eq!(serde_json::to_value(format).unwrap(), format.as_str());
        }
    }

    #[test]
    fn a_fhir_file_source_takes_only_the_passthrough_and_transformed_bulk() {
        let dir = tempfile::tempdir().unwrap();
        for t in ["lab_results.py", "fhir_passthrough.py"] {
            std::fs::write(dir.path().join(t), "def transform(r, c): return r\n").unwrap();
        }
        let resolve = |source: Value, transform: &str, delivery: Value| {
            let mut feed: FeedConfig = serde_json::from_value(json!({
                "id": "drops", "name": "Drops", "source": source, "format": "fhir",
                "transform": transform, "delivery": delivery,
            }))
            .unwrap();
            feed.resolve(dir.path()).map(|()| feed)
        };
        let folder = json!({"type": "folder", "path": "inbox"});
        let s3 = json!({"type": "s3", "bucket": "b", "anonymous": true});
        for source in [&folder, &s3] {
            let err = resolve(source.clone(), "lab_results.py", json!({})).unwrap_err();
            assert_eq!(
                err.to_string(),
                "source drops: format fhir reads FHIR resources as they are and needs the passthrough transform (fhir_passthrough.py), not lab_results.py"
            );
        }
        let err = resolve(
            folder.clone(),
            "fhir_passthrough.py",
            json!({"method": "bulk_submit", "bulk_from": "source_objects"}),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("bulk_from source_objects"),
            "{err}"
        );
        let feed = resolve(folder, "fhir_passthrough.py", json!({})).unwrap();
        assert_eq!(feed.format, Format::Fhir);
        // A database has its own shape, whatever the file says.
        let database = json!({
            "type": "database", "url_env": "DB_URL", "cursor_column": "id",
            "query": "SELECT * FROM labs WHERE id > {cursor} ORDER BY id",
        });
        let feed = resolve(database, "lab_results.py", json!({})).unwrap();
        assert_eq!(feed.format, Format::Ndjson);
    }

    fn contact_json(contact: Value) -> Result<FeedConfig, serde_json::Error> {
        serde_json::from_value(json!({
            "id": "lab", "name": "Lab",
            "source": {"type": "folder", "path": "inbox"},
            "transform": "t.py", "contact": contact,
        }))
    }

    fn resolved(mut feed: FeedConfig) -> Result<FeedConfig> {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.py"), "def transform(r, c): return r\n").unwrap();
        feed.resolve(dir.path()).map(|()| feed)
    }

    #[test]
    fn a_contact_is_read_kept_as_given_and_written_only_when_there_is_one() {
        let feed = contact_yaml("contact: \" Lab IT on-call, +1 555 0100 \"\n").unwrap();
        assert_eq!(
            feed.contact.as_deref(),
            Some(" Lab IT on-call, +1 555 0100 ")
        );
        let yaml = feed.to_yaml().unwrap();
        let again: FeedConfig = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(again.contact, feed.contact);
        // A quoted number is text, and stays text through YAML and JSON.
        let feed = contact_yaml("contact: \"5550100\"\n").unwrap();
        assert_eq!(feed.contact.as_deref(), Some("5550100"));
        let again: FeedConfig = serde_yaml::from_str(&feed.to_yaml().unwrap()).unwrap();
        assert_eq!(again.contact.as_deref(), Some("5550100"));
        let as_json = serde_json::to_value(
            serde_yaml::from_str::<serde_yaml::Value>(&feed.to_yaml().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(as_json["contact"], "5550100");
        // None, null and blank are all no contact, and no key is written.
        for line in [
            "",
            "contact: null\n",
            "contact: ~\n",
            "contact: \"\"\n",
            "contact: \"   \"\n",
            "contact: \"\\n\\t\"\n",
        ] {
            let feed = contact_yaml(line).unwrap();
            assert_eq!(feed.contact, None, "{line:?}");
            assert!(!feed.to_yaml().unwrap().contains("contact"), "{line:?}");
        }
        for blank in [Value::Null, json!(""), json!("  "), json!("\n")] {
            assert_eq!(
                contact_json(blank.clone()).unwrap().contact,
                None,
                "{blank}"
            );
        }
    }

    #[test]
    fn a_contact_that_is_not_text_is_refused() {
        for line in [
            "contact: 5550100\n",
            "contact: true\n",
            "contact: [a]\n",
            "contact:\n  name: x\n",
        ] {
            let err = contact_yaml(line).unwrap_err().to_string();
            assert!(err.starts_with("contact: invalid type"), "{line:?}: {err}");
        }
        for value in [
            json!(5550100),
            json!(true),
            json!(["a"]),
            json!({"name": "x"}),
        ] {
            let err = contact_json(value.clone()).unwrap_err().to_string();
            assert!(
                err.starts_with("invalid type") && err.contains("a contact as text, or null"),
                "{value}: {err}"
            );
        }
    }

    #[test]
    fn a_contact_is_bounded_and_one_line_of_plain_text() {
        let longest = "é".repeat(CONTACT_MAX_CHARS);
        assert!(resolved(contact_json(json!(longest)).unwrap()).is_ok());
        let err = format!(
            "{:#}",
            resolved(contact_json(json!(format!("{longest}x"))).unwrap()).unwrap_err()
        );
        assert!(
            err.contains("source lab: contact must be at most 500 characters"),
            "{err}"
        );
        for bad in [
            "a\nb",
            "a\rb",
            "a\tb",
            "a\u{1b}[31mb",
            "a\u{85}b",
            "a\u{7f}b",
            "a\u{2028}b",
            "a\u{2029}b",
            "a\u{202e}b",
            "a\u{2066}b",
            "a\u{061c}b",
            "a\u{200e}b",
            "a\u{200f}b",
            "a\u{2069}b",
        ] {
            let err = format!(
                "{:#}",
                resolved(contact_json(json!(bad)).unwrap()).unwrap_err()
            );
            assert!(
                err.contains("contact must be one line of plain text"),
                "{bad:?}: {err}"
            );
        }
        // The invisible format characters: a saved file that holds one loads,
        // as it is; a definition written through the API is refused.
        for hidden in [
            "a\u{200b}b",
            "a\u{2060}b",
            "a\u{2064}b",
            "a\u{206a}b",
            "a\u{206f}b",
            "a\u{feff}b",
        ] {
            let feed = resolved(contact_json(json!(hidden)).unwrap()).unwrap();
            assert_eq!(feed.contact.as_deref(), Some(hidden));
            let err = format!("{:#}", feed.check_written().unwrap_err());
            assert!(
                err.contains("source lab: contact must be one line of plain text"),
                "{hidden:?}: {err}"
            );
        }
        // The joiners scripts and emoji need are text.
        for good in [
            "\u{0645}\u{200c}\u{06cc}",
            "\u{1f468}\u{200d}\u{1f4bb} on call",
        ] {
            assert!(
                resolved(contact_json(json!(good)).unwrap()).is_ok(),
                "{good:?}"
            );
        }
        // A block scalar keeps its line breaks; a plain one folded over lines is one line.
        assert!(resolved(contact_yaml("contact: |\n  Lab IT\n  +1 555 0100\n").unwrap()).is_err());
        let folded = resolved(contact_yaml("contact: Lab IT\n  +1 555 0100\n").unwrap()).unwrap();
        assert_eq!(folded.contact.as_deref(), Some("Lab IT +1 555 0100"));
    }

    fn load_engine_yaml(yaml: &str) -> Result<(Config, Vec<FeedConfig>)> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("prod-engine.yaml");
        std::fs::write(&path, yaml).unwrap();
        load(&path)
    }

    #[test]
    fn a_postgres_url_in_database_is_kept_as_it_is() {
        for url in [
            "postgres://hie:secret@db:5432/hie",
            "postgresql://hie:secret@db:5432/hie",
            "POSTGRES://hie:secret@db:5432/hie",
            "PostgreSQL://hie:secret@db:5432/hie",
        ] {
            let (config, _) =
                load_engine_yaml(&format!("fhir_base_url: http://hfs\ndatabase: {url}\n")).unwrap();
            assert_eq!(config.database, PathBuf::from(url));
            let bulk = config.bulk_dir();
            assert!(bulk.ends_with("data/bulk"), "{}", bulk.display());
            assert!(!bulk.to_string_lossy().contains("://"));
        }
    }

    #[test]
    fn a_sqlite_path_in_database_is_resolved_against_the_config_folder() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("prod-engine.yaml");
        std::fs::write(&path, "fhir_base_url: http://hfs\ndatabase: data/x.db\n").unwrap();
        let (config, _) = load(&path).unwrap();
        assert_eq!(config.database, dir.path().join("data/x.db"));

        let abs = dir.path().join("abs").join("y.db");
        std::fs::write(
            &path,
            format!("fhir_base_url: http://hfs\ndatabase: {}\n", abs.display()),
        )
        .unwrap();
        let (config, _) = load(&path).unwrap();
        assert_eq!(config.database, abs);
    }

    #[test]
    fn a_config_without_runtime_loads() {
        let (config, feeds) = load_engine_yaml("fhir_base_url: http://hfs\n").unwrap();
        assert_eq!(config.fhir_base_url, "http://hfs");
        assert!(feeds.is_empty());
    }

    #[test]
    fn the_worker_block_has_defaults_and_is_checked() {
        let (config, _) = load_engine_yaml("fhir_base_url: http://hfs\n").unwrap();
        assert_eq!(
            config.worker.limits(),
            crate::worker::WorkerLimits::default()
        );
        let (config, _) = load_engine_yaml(
            "fhir_base_url: http://hfs\nworker:\n  memory_mib: 4096\n  request_seconds: 5\n",
        )
        .unwrap();
        assert_eq!(config.worker.memory_mib, 4096);
        assert_eq!(config.worker.request_seconds, 5);
        assert_eq!(config.worker.file_mib, 256);
        let err =
            load_engine_yaml("fhir_base_url: http://hfs\nworker:\n  open_files: 0\n").unwrap_err();
        assert!(
            format!("{err:#}").contains("worker.open_files must be at least 1"),
            "{err:#}"
        );
        // A misspelt key is refused, not silently left at its default.
        let err =
            load_engine_yaml("fhir_base_url: http://hfs\nworker:\n  memroy_mib: 1\n").unwrap_err();
        assert!(format!("{err:#}").contains("memroy_mib"), "{err:#}");
    }

    #[test]
    fn stamping_is_an_engine_setting_off_by_default() {
        let (config, _) = load_engine_yaml("fhir_base_url: http://hfs\n").unwrap();
        assert!(!config.delivery.stamp_source);
        let (config, _) =
            load_engine_yaml("fhir_base_url: http://hfs\ndelivery:\n  stamp_source: true\n")
                .unwrap();
        assert!(config.delivery.stamp_source);
        // The block takes nothing else: a source's delivery keys there are refused.
        let err =
            load_engine_yaml("fhir_base_url: http://hfs\ndelivery:\n  method: rest\n").unwrap_err();
        assert!(format!("{err:#}").contains("method"), "{err:#}");
    }

    #[test]
    fn a_source_that_names_stamp_source_is_refused_whatever_its_value() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.py"), "def transform(r, c): return r\n").unwrap();
        let base = "id: lab\nname: Lab\nsource:\n  type: folder\n  path: inbox\ntransform: t.py\n";
        for value in ["true", "false", "null", ""] {
            let yaml = format!("{base}delivery:\n  stamp_source: {value}\n");
            let mut feed: FeedConfig = serde_yaml::from_str(&yaml).unwrap();
            let err = feed.resolve(dir.path()).unwrap_err().to_string();
            assert!(err.contains("engine setting"), "{value:?}: {err}");
        }
        let mut feed: FeedConfig = serde_json::from_value(serde_json::json!({
            "id": "lab", "name": "Lab", "source": {"type": "folder", "path": "inbox"},
            "transform": "t.py", "delivery": {"stamp_source": null}
        }))
        .unwrap();
        assert!(feed.resolve(dir.path()).is_err());
        // Without it, the definition loads and is written back without it.
        let mut feed: FeedConfig = serde_yaml::from_str(base).unwrap();
        feed.resolve(dir.path()).unwrap();
        assert!(!feed.to_yaml().unwrap().contains("stamp_source"));
        assert!(
            !serde_json::to_string(&feed)
                .unwrap()
                .contains("stamp_source")
        );
    }

    #[test]
    fn the_retention_block_has_a_default_and_is_checked() {
        let (config, _) = load_engine_yaml("fhir_base_url: http://hfs\n").unwrap();
        assert_eq!(config.retention.history(), Duration::from_secs(30 * 86_400));
        let (config, _) =
            load_engine_yaml("fhir_base_url: http://hfs\nretention:\n  history: 7d\n").unwrap();
        assert_eq!(config.retention.history(), Duration::from_secs(7 * 86_400));
        for (history, says) in [
            ("12h", "from 1d to 3650d"),
            ("0d", "from 1d to 3650d"),
            ("3651d", "from 1d to 3650d"),
            ("soon", "invalid duration"),
            ("99999999999999999999d", "invalid duration"),
            ("9999999999999999d", "too long"),
        ] {
            let err = load_engine_yaml(&format!(
                "fhir_base_url: http://hfs\nretention:\n  history: {history}\n"
            ))
            .unwrap_err();
            assert!(format!("{err:#}").contains(says), "{history}: {err:#}");
        }
        let err =
            load_engine_yaml("fhir_base_url: http://hfs\nretention:\n  records: 7d\n").unwrap_err();
        assert!(format!("{err:#}").contains("records"), "{err:#}");
    }

    #[test]
    fn a_leftover_runtime_key_stops_the_load() {
        for yaml in [
            "fhir_base_url: http://hfs\nruntime:\n  url: http://127.0.0.1:8790\n",
            "fhir_base_url: http://hfs\nruntime: null\n",
            "fhir_base_url: http://hfs\nruntime:\n",
            "fhir_base_url: http://hfs\nruntime: http://127.0.0.1:8790\n",
            "fhir_base_url: http://hfs\n!legacy runtime:\n  url: http://127.0.0.1:8790\n",
        ] {
            let err = load_engine_yaml(yaml).unwrap_err().to_string();
            assert!(
                err.contains("is no longer supported") && err.contains("prod-engine.yaml"),
                "{yaml}: {err}"
            );
        }
    }

    fn s3(extra: &str) -> SourceConfig {
        serde_yaml::from_str(&format!("type: s3\nbucket: lab\n{extra}")).unwrap()
    }

    fn check_error(source: SourceConfig) -> String {
        format!("{:#}", source.check().unwrap_err())
    }

    #[test]
    fn an_s3_source_says_how_it_reaches_its_bucket() {
        assert!(check_error(s3("")).contains("say how to reach the bucket"));
        assert!(
            check_error(s3("anonymous: true\ncredential: lab\n")).contains("do not go together")
        );
        for bad in ["\"  \"", &"x".repeat(65)] {
            assert!(
                check_error(s3(&format!("credential: {bad}\n")))
                    .contains("credential must be the name"),
                "{bad}"
            );
        }
        assert!(s3("anonymous: true\n").check().is_ok());
        assert!(s3("credential: lab\n").check().is_ok());
        assert!(s3("credential: sec_0123456789abcdef\n").check().is_ok());
        // A queue is read with credentials: with a credential, not anonymously.
        let queue = "queue: https://sqs.eu-west-1.amazonaws.com/1/q\n";
        assert!(s3(&format!("credential: lab\n{queue}")).check().is_ok());
        assert!(
            check_error(s3(&format!("anonymous: true\n{queue}"))).contains("anonymous and queue")
        );
        assert!(
            check_error(s3("credential: lab\nmax_whole_object_mib: 0\n"))
                .contains("max_whole_object_mib must be at least 1")
        );
        assert!(
            s3("credential: lab\nmax_whole_object_mib: 1\n")
                .check()
                .is_ok()
        );
        assert_eq!(s3("credential: lab\n").credential(), Some("lab"));
        let yaml = serde_yaml::to_string(&s3("credential: lab\n")).unwrap();
        assert!(yaml.contains("credential: lab"), "{yaml}");
        assert!(
            !serde_yaml::to_string(&s3("anonymous: true\n"))
                .unwrap()
                .contains("credential")
        );
    }

    fn root_with(source_files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.py"), "def transform(r, c): return r\n").unwrap();
        std::fs::write(dir.path().join("hie.yaml"), "fhir_base_url: http://hfs\n").unwrap();
        std::fs::create_dir_all(dir.path().join("sources")).unwrap();
        for (name, text) in source_files {
            std::fs::write(dir.path().join("sources").join(name), text).unwrap();
        }
        dir
    }

    const LEGACY_S3: &str =
        "id: legacy\nname: L\nsource:\n  type: s3\n  bucket: b\nformat: ndjson\ntransform: t.py\n";
    const CREDENTIAL_S3: &str = "id: private\nname: P\nsource:\n  type: s3\n  bucket: b\n  credential: lab\nformat: ndjson\ntransform: t.py\n";
    const FOLDER: &str =
        "id: inbox\nname: I\nsource:\n  type: folder\n  path: inbox\ntransform: t.py\n";

    #[test]
    fn a_source_is_found_reading_each_unchanged_file_once() {
        let numbered = FOLDER.replace("id: inbox", "id: 123");
        let dir = root_with(&[
            ("inbox.yaml", FOLDER),
            ("notes.yaml", "id: other\nname: N\n"),
            ("numbered.yml", &numbered),
        ]);
        let (sources, base) = (dir.path().join("sources"), dir.path().to_path_buf());
        let ids = SourceIds::default();
        let reads = || ids.reads.load(std::sync::atomic::Ordering::Relaxed);
        let found = find_source(&sources, &base, "inbox", &ids, false).unwrap();
        assert_eq!(found.unwrap().id, "inbox");
        assert_eq!(reads(), 3);
        assert!(
            find_source(&sources, &base, "inbox", &ids, false)
                .unwrap()
                .is_some()
        );
        assert_eq!(reads(), 3, "unchanged files are not read again");
        // `id: 123` is source "123", as `load` reads it.
        let found = find_source(&sources, &base, "123", &ids, false).unwrap();
        assert_eq!(found.unwrap().id, "123");
        assert_eq!(reads(), 3);
        // A hand edit is seen.
        std::fs::write(sources.join("notes.yaml"), FOLDER).unwrap();
        let err = find_source(&sources, &base, "inbox", &ids, false).unwrap_err();
        assert!(
            format!("{err:#}").contains("duplicate source id inbox"),
            "{err:#}"
        );
        assert_eq!(reads(), 4);
        // Not YAML: no start could load it, so it is no source's file.
        std::fs::write(sources.join("notes.yaml"), "id: [inbox\n").unwrap();
        assert!(
            find_source(&sources, &base, "inbox", &ids, false)
                .unwrap()
                .is_some()
        );
        assert_eq!(reads(), 5);
        // Nor is a file that is not UTF-8. A strict lookup (a transform save)
        // still fails on either, as a start would.
        std::fs::write(sources.join("notes.yaml"), [0xff, 0xfe, b'i', 0, b'd', 0]).unwrap();
        assert!(
            find_source(&sources, &base, "inbox", &ids, false)
                .unwrap()
                .is_some()
        );
        let err = find_source(&sources, &base, "inbox", &ids, true).unwrap_err();
        assert!(format!("{err:#}").contains("notes.yaml"), "{err:#}");
        assert_eq!(reads(), 6);
    }

    #[test]
    fn a_legacy_s3_file_refuses_the_load_naming_the_file() {
        let dir = root_with(&[("legacy.yaml", LEGACY_S3)]);
        let err = format!("{:#}", load(&dir.path().join("hie.yaml")).unwrap_err());
        assert!(
            err.contains("legacy.yaml") && err.contains("source legacy"),
            "{err}"
        );
        assert!(err.contains("say how to reach the bucket"), "{err}");
    }

    #[cfg(feature = "secrets-native")]
    #[test]
    fn a_credential_file_loads_with_a_secret_store() {
        let dir = root_with(&[("private.yaml", CREDENTIAL_S3), ("inbox.yaml", FOLDER)]);
        let (config, feeds) = load(&dir.path().join("hie.yaml")).unwrap();
        assert_eq!(feeds.len(), 2);
        assert!(config.skipped.is_empty());
    }

    #[cfg(not(feature = "secrets-native"))]
    #[test]
    fn a_credential_file_is_skipped_without_a_secret_store() {
        let dir = root_with(&[("private.yaml", CREDENTIAL_S3), ("inbox.yaml", FOLDER)]);
        let (config, feeds) = load(&dir.path().join("hie.yaml")).unwrap();
        assert_eq!(
            feeds.iter().map(|f| f.id.as_str()).collect::<Vec<_>>(),
            ["inbox"]
        );
        assert_eq!(config.skipped.len(), 1);
        assert_eq!(config.skipped[0].source_id, "private");
        assert!(config.skipped[0].file.ends_with("private.yaml"));
        assert!(config.skipped[0].reason.contains("needs a secret store"));
        // Anything else still refuses the load.
        let dir = root_with(&[("private.yaml", CREDENTIAL_S3), ("legacy.yaml", LEGACY_S3)]);
        assert!(load(&dir.path().join("hie.yaml")).is_err());
    }
}
