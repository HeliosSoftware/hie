use std::collections::{HashMap, HashSet};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredential, AwsCredentialProvider};
use object_store::path::Path as ObjectPath;
use object_store::signer::Signer;
use object_store::{CredentialProvider, ObjectStore, ObjectStoreExt};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use secrecy::ExposeSecret;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::config::{FeedConfig, RemoteAuth, SourceConfig, glob_match};
use crate::credentials::{CredentialSettings, Credentials, TokenSource};
use crate::database::DatabaseSource;
use crate::db::Db;
use crate::reader::{StreamedEncoding, Utf8StreamValidator};
use crate::secrets::Revealed;
use crate::sqs::SqsQueue;

/// Notices taken from a queue in one pass.
const NOTICES_PER_PASS: usize = 1000;

/// One object fetched from a source: a file, an S3 object.
pub struct Incoming {
    /// The source's own handle: a file path, an object key.
    pub key: String,
    /// The human-readable name kept with every record.
    pub name: String,
    pub bytes: Vec<u8>,
}

/// An object whose body is on disk instead of in memory.
pub struct Spooled {
    pub key: String,
    pub name: String,
    /// Removed when dropped. Left at its end once written: whoever reads it
    /// rewinds a handle cloned from it first.
    pub file: NamedTempFile,
    /// SHA-256 of the body in hex, as `reader::sha256_hex` gives it.
    pub sha: String,
    pub size: u64,
}

/// What `Source::fetch_to` hands back.
pub enum Fetched {
    /// A source that holds the whole object in memory anyway.
    Memory(Incoming),
    Spooled(Spooled),
}

/// The body could not be written to the spool directory: a local failure, not
/// the store's. Kept opaque (no `io::Error` source) so that `scan()` never
/// takes a local "not found" or "permission denied" for the store's.
#[derive(Debug)]
pub struct SpoolError(pub(crate) String);

impl SpoolError {
    pub fn new(dir: &Path, why: &str) -> Self {
        SpoolError(format!("unpacking to {}: {why}", dir.display()))
    }
}

impl std::fmt::Display for SpoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SpoolError {}

/// One object fetched without buffering its bytes in memory: hashed and
/// encoding-checked while streaming to a local file descriptor (the original
/// file for folder sources, or an unlinked spool file for object stores).
pub struct StreamedIncoming {
    pub key: String,
    pub name: String,
    pub sha256: String,
    pub size: u64,
    pub encoding: std::result::Result<StreamedEncoding, String>,
    pub file: std::fs::File,
    /// True for live local folder files whose bytes may change between the
    /// pre-check pass and admission; false for immutable unlinked spool files.
    pub verify_hash_on_read: bool,
}

/// Where a feed's objects come from. `list` names what is waiting, `fetch` reads
/// one object, and `acknowledge` moves it out of the way once its records are stored.
pub enum Source {
    Folder(FolderSource),
    Object(ObjectSource),
    FhirServer(FhirServerSource),
    Database(DatabaseSource),
    Mllp(MllpSource),
    /// A `manifest` source: manifests arrive through the API, never from a
    /// listing, so there is nothing to list, read or acknowledge.
    Manifest,
}

impl Source {
    /// The source a definition describes. An S3 source that names a credential
    /// is built without it: it cannot sign until `from_config_with` gives it one.
    pub fn from_config(feed: &FeedConfig) -> Result<Self> {
        Self::from_config_with(feed, None)
    }

    /// The source a definition describes, an S3 source signing with `credential`
    /// (the current revision of the one its definition names).
    pub fn from_config_with(feed: &FeedConfig, credential: Option<&Revealed>) -> Result<Self> {
        Ok(match &feed.source {
            SourceConfig::Folder {
                path,
                pattern,
                min_file_age_ms,
                archive,
                ..
            } => Source::Folder(FolderSource {
                dir: path.clone(),
                pattern: pattern.clone(),
                min_age: Duration::from_millis(*min_file_age_ms),
                archive: archive.clone().unwrap_or_else(|| path.join("processed")),
            }),
            SourceConfig::S3 { .. } => Source::Object(object_source_from(
                feed,
                routing_env(|name| std::env::var(name).ok()),
                credential,
            )?),
            SourceConfig::Mllp { listen, spool, .. } => Source::Mllp(MllpSource {
                feed_id: feed.id.clone(),
                listen: listen.clone(),
                folder: FolderSource {
                    dir: spool.clone(),
                    pattern: "*.hl7".into(),
                    min_age: Duration::ZERO,
                    archive: spool.join("processed"),
                },
                listener: std::sync::Mutex::default(),
            }),
            SourceConfig::Database {
                url_env,
                query,
                cursor_column,
                cursor_start,
                max_runs,
                ..
            } => Source::Database(DatabaseSource::new(
                &feed.id,
                url_env,
                query,
                cursor_column,
                cursor_start.clone(),
                *max_runs,
            )?),
            SourceConfig::Manifest { .. } => Source::Manifest,
            SourceConfig::FhirServer {
                url,
                types,
                page_size,
                max_pages,
                since,
                auth,
                ..
            } => Source::FhirServer(FhirServerSource::new(
                &feed.id,
                url,
                types,
                *page_size,
                *max_pages,
                since.clone(),
                auth.as_ref(),
            )?),
        })
    }

    /// Whether objects stay where they are once taken (someone else's bucket).
    pub fn is_read_only(&self) -> bool {
        matches!(self, Source::Object(o) if o.read_only)
    }

    /// Deletes the queue messages of a pass whose every announced object is in
    /// `done`; nothing to do for sources without a queue.
    pub async fn settle_notifications(
        &self,
        notifications: &Notifications,
        done: &HashSet<String>,
    ) -> Result<()> {
        match self {
            Source::Object(o) => o.settle_notifications(notifications, done).await,
            _ => Ok(()),
        }
    }

    /// Starts whatever listens: the MLLP port, once the listeners of earlier
    /// definitions of the source have ended. Other sources have nothing to
    /// start. Safe to call again; a port that cannot be bound is reported and
    /// tried again on the next call. A source told to stop never listens again.
    pub async fn start(&self) -> Result<()> {
        let Source::Mllp(m) = self else {
            return Ok(());
        };
        let earlier = {
            let slot = m.listener.lock().expect("mllp mutex");
            if !slot.idle() {
                return Ok(());
            }
            slot.earlier.clone()
        };
        all_ended(earlier).await;
        // Bound under the lock `stop_listening` takes: a source told to stop
        // holds no port afterwards.
        let mut slot = m.listener.lock().expect("mllp mutex");
        if !slot.idle() {
            return Ok(());
        }
        let listener = bind_now(&m.listen)
            .with_context(|| format!("cannot listen for MLLP on {}", m.listen))?;
        slot.earlier.clear();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (ended_tx, ended) = tokio::sync::watch::channel(());
        let (feed_id, listen, spool) = (m.feed_id.clone(), m.listen.clone(), m.folder.dir.clone());
        tokio::spawn(async move {
            crate::hl7::serve_until(feed_id.clone(), listener, spool, async move {
                // A send or a dropped sender, the same: stop.
                let _ = stopped.await;
            })
            .await;
            tracing::info!(feed = %feed_id, %listen, "stopped listening for MLLP");
            drop(ended_tx);
        });
        slot.running = Some(Listener {
            stop: Some(stop),
            ended,
        });
        tracing::info!(feed = %m.feed_id, listen = %m.listen, spool = %m.folder.dir.display(), "listening for MLLP");
        Ok(())
    }

    /// Tells whatever listens to stop, without waiting for it: the MLLP port
    /// closes and the connections it accepted end at once, while the runner may
    /// still finish what it was doing. The source never listens again. `stop`
    /// waits for it. Other sources have nothing to stop.
    pub(crate) fn stop_listening(&self) {
        if let Source::Mllp(m) = self {
            let mut slot = m.listener.lock().expect("mllp mutex");
            slot.halted = true;
            if let Some(listener) = slot.running.as_mut() {
                listener.stop.take();
            }
        }
    }

    /// Stops whatever listens: once this returns, the MLLP port is closed and
    /// the connections it accepted are ended, those of the listeners of earlier
    /// definitions of the source included, so nothing acknowledges a message
    /// for the source any more and another source may bind the port. Other
    /// sources have nothing to stop. Safe to call again, and before `start`.
    pub async fn stop(&self) {
        self.stop_listening();
        let Source::Mllp(m) = self else {
            return;
        };
        let listening = {
            let slot = m.listener.lock().expect("mllp mutex");
            let mut listening = slot.earlier.clone();
            listening.extend(slot.running.as_ref().map(|l| l.ended.clone()));
            listening
        };
        all_ended(listening).await;
    }

    /// Follows `previous`, an earlier definition of this source that is being
    /// replaced. When both listen on the same address and spool to the same
    /// folder, this source takes over its listener: the port goes on accepting
    /// while the runner of `previous` finishes, and `previous` never listens
    /// again. Otherwise this source listens only once the listener of
    /// `previous` has ended, and its `stop` waits for that listener too. Either
    /// way `previous` is told to stop and never listens again.
    pub(crate) fn follow(&self, previous: &Source) {
        let (Source::Mllp(to), Source::Mllp(from)) = (self, previous) else {
            return;
        };
        if std::ptr::eq(to, from) {
            return;
        }
        let mut theirs = from.listener.lock().expect("mllp mutex");
        let mut ours = to.listener.lock().expect("mllp mutex");
        ours.earlier.append(&mut theirs.earlier);
        let same = to.feed_id == from.feed_id
            && same_address(&to.listen, &from.listen)
            && to.folder.dir == from.folder.dir;
        if same && !theirs.halted && ours.idle() {
            ours.running = theirs.running.take();
        } else if let Some(listener) = theirs.running.as_mut() {
            // Told to stop here, under its lock, so it cannot start a
            // listener this one would not wait for.
            listener.stop.take();
            ours.earlier.push(listener.ended.clone());
        }
        theirs.halted = true;
    }

    /// Gives a pulling source the store its cursors live in. Sources that take
    /// files need none.
    pub fn with_db(self, db: Arc<Db>) -> Self {
        match self {
            Source::FhirServer(mut f) => {
                f.db = Some(db);
                Source::FhirServer(f)
            }
            Source::Database(mut d) => {
                d.db = Some(db);
                Source::Database(d)
            }
            other => other,
        }
    }

    /// What a pass would take, with each object's name and size, so a source
    /// that is never moved (read-only) can be skipped without downloading what
    /// was already taken. Sources without sizes answer 0. With a queue, the
    /// messages that announced them come with them, for this pass to settle.
    pub async fn list_meta(&self) -> Result<(Vec<(String, String, u64)>, Notifications)> {
        match self {
            Source::Object(o) => o.list_meta().await,
            other => Ok((
                other
                    .list()
                    .await?
                    .into_iter()
                    .map(|k| {
                        let name = k.rsplit(['/', '\\']).next().unwrap_or(&k).to_string();
                        (k, name, 0)
                    })
                    .collect(),
                Notifications::default(),
            )),
        }
    }

    pub async fn list(&self) -> Result<Vec<String>> {
        match self {
            Source::Folder(f) => f.list(),
            Source::Object(o) => o.list().await,
            Source::FhirServer(r) => r.list().await,
            Source::Database(d) => d.list().await,
            Source::Mllp(m) => m.folder.list(),
            Source::Manifest => Ok(Vec::new()),
        }
    }

    pub async fn fetch(&self, key: &str) -> Result<Incoming> {
        match self {
            Source::Folder(f) => f.fetch(key),
            Source::Object(o) => o.fetch(key).await,
            Source::FhirServer(r) => r.fetch(key),
            Source::Database(d) => d.fetch(key),
            Source::Mllp(m) => m.folder.fetch(key),
            Source::Manifest => bail!("a manifest source has no object {key}"),
        }
    }

    /// Like `fetch`, but an object store's body is streamed into a temporary
    /// file under `spool_dir`, so it is never held in memory as a whole.
    pub async fn fetch_to(&self, key: &str, spool_dir: &Path) -> Result<Fetched> {
        match self {
            Source::Object(o) => o.fetch_to(key, spool_dir).await.map(Fetched::Spooled),
            _ => self.fetch(key).await.map(Fetched::Memory),
        }
    }

    /// Streams an object without loading its whole payload into RAM. Returns
    /// `Ok(None)` for sources that only support in-memory `fetch`.
    pub async fn fetch_streamed(
        &self,
        key: &str,
        spool_dir: &Path,
    ) -> Result<Option<StreamedIncoming>> {
        match self {
            Source::Folder(f) => f.fetch_streamed(key).map(Some),
            Source::Object(o) => o.fetch_streamed(key, spool_dir).await.map(Some),
            _ => Ok(None),
        }
    }

    /// Moves the object out of the way and returns where it is now.
    pub async fn acknowledge(&self, key: &str, archived_name: &str) -> Result<String> {
        match self {
            Source::Folder(f) => f.acknowledge(key, archived_name),
            Source::Object(o) => o.acknowledge(key, archived_name).await,
            Source::FhirServer(r) => r.acknowledge(key),
            Source::Database(d) => d.acknowledge(key),
            Source::Mllp(m) => m.folder.acknowledge(key, archived_name),
            Source::Manifest => bail!("a manifest source has no object {key}"),
        }
    }
}

/// The AWS variables an S3 source still inherits when it does not set its own
/// region or endpoint: where the bucket is, never how to sign. `DefaultRegion`
/// only fills a region nothing else set, and `AWS_ENDPOINT_URL` wins over
/// `AWS_ENDPOINT`.
const ROUTING_ENV: &[(&str, AmazonS3ConfigKey)] = &[
    ("AWS_REGION", AmazonS3ConfigKey::Region),
    ("AWS_DEFAULT_REGION", AmazonS3ConfigKey::DefaultRegion),
    ("AWS_ENDPOINT_URL", AmazonS3ConfigKey::Endpoint),
    ("AWS_ENDPOINT", AmazonS3ConfigKey::Endpoint),
    (
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
        AmazonS3ConfigKey::VirtualHostedStyleRequest,
    ),
];

/// A builder with the routing variables `var` gives (the process environment in
/// production), and nothing else: no credentials, tokens, profiles or metadata
/// endpoints. An empty value counts as unset.
pub(crate) fn routing_env(var: impl Fn(&str) -> Option<String>) -> AmazonS3Builder {
    let mut builder = AmazonS3Builder::new();
    let mut applied: Vec<AmazonS3ConfigKey> = Vec::new();
    for (name, key) in ROUTING_ENV {
        if applied.contains(key) {
            continue;
        }
        if let Some(value) = var(name).filter(|v| !v.trim().is_empty()) {
            builder = builder.with_config(*key, value);
            applied.push(*key);
        }
    }
    builder
}

/// Signs with one revision of a stored credential.
struct RevisionCredentials {
    credential: Arc<AwsCredential>,
    /// The credential's name and revision, for debug output.
    label: String,
}

impl std::fmt::Debug for RevisionCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RevisionCredentials({}, ..)", self.label)
    }
}

#[async_trait::async_trait]
impl CredentialProvider for RevisionCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        Ok(self.credential.clone())
    }
}

/// Never signs: an anonymous source, or a credential not loaded yet.
#[derive(Debug)]
struct NoCredentials(&'static str);

#[async_trait::async_trait]
impl CredentialProvider for NoCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        Err(object_store::Error::Generic {
            store: "S3",
            source: self.0.into(),
        })
    }
}

/// The provider an S3 source signs with: always set, so the client never falls
/// back to credentials from the environment, a profile or instance metadata.
fn s3_credentials(
    feed: &FeedConfig,
    credential: Option<&Revealed>,
) -> Result<AwsCredentialProvider> {
    let SourceConfig::S3 {
        anonymous,
        credential: named,
        ..
    } = &feed.source
    else {
        bail!("feed {}: not an S3 source", feed.id);
    };
    if *anonymous {
        return Ok(Arc::new(NoCredentials("an anonymous source is not signed")));
    }
    if named.is_none() {
        bail!(
            "feed {}: s3: say how to reach the bucket: credential: <name or id> of a credential stored through /api/secrets, or anonymous: true for a public bucket",
            feed.id
        );
    }
    let Some(revealed) = credential else {
        return Ok(Arc::new(NoCredentials("the credential is not loaded yet")));
    };
    let field = |name: &str| {
        revealed
            .value
            .field(name)
            .map(|v| v.expose_secret().to_string())
            .with_context(|| {
                format!(
                    "feed {}: credential {} has no {name}",
                    feed.id, revealed.meta.name
                )
            })
    };
    Ok(Arc::new(RevisionCredentials {
        credential: Arc::new(AwsCredential {
            key_id: field("access_key_id")?,
            secret_key: field("secret_access_key")?,
            token: None,
        }),
        label: format!("{} rev {}", revealed.meta.name, revealed.meta.revision),
    }))
}

/// Builds an S3 source on `seed` (the routing environment in production:
/// `routing_env`), so tests can seed inherited values without touching the
/// process environment, signing with `credential` when the source names one.
pub(crate) fn object_source_from(
    feed: &FeedConfig,
    seed: AmazonS3Builder,
    credential: Option<&Revealed>,
) -> Result<ObjectSource> {
    let SourceConfig::S3 {
        bucket,
        prefix,
        region,
        endpoint,
        pattern,
        min_file_age_ms,
        archive_prefix,
        anonymous,
        read_only,
        queue,
        relist_seconds,
        ..
    } = &feed.source
    else {
        bail!("feed {}: not an S3 source", feed.id);
    };
    let provider = s3_credentials(feed, credential)?;
    // Objects of hundreds of megabytes take minutes to fetch. Objects are removed
    // one DELETE at a time: `DeleteObjects`, the default since `object_store`
    // 0.12, is missing from some S3-compatible stores.
    let mut builder = seed
        .with_bucket_name(bucket)
        .with_credentials(provider.clone())
        .with_disable_bulk_delete(true)
        .with_client_options(
            object_store::ClientOptions::new().with_timeout(Duration::from_secs(1800)),
        );
    if *anonymous {
        builder = builder.with_skip_signature(true);
    }
    if let Some(region) = region.as_deref().filter(|r| !r.is_empty()) {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = endpoint.as_deref().filter(|e| !e.is_empty()) {
        builder = builder
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false);
    }
    // What is in effect once the environment is taken into account. The builder
    // cannot unset a value, and with an empty one the store and the public URL
    // would address different hosts: refuse it.
    let effective_region = builder.get_config_value(&AmazonS3ConfigKey::Region);
    if effective_region.as_deref() == Some("") {
        bail!(
            "feed {}: s3: the region in effect is empty (an empty AWS_REGION or AWS_DEFAULT_REGION?); set it in the source or unset the variable",
            feed.id
        );
    }
    let effective_endpoint = builder.get_config_value(&AmazonS3ConfigKey::Endpoint);
    if effective_endpoint.as_deref() == Some("") {
        bail!(
            "feed {}: s3: the endpoint in effect is empty (an empty AWS_ENDPOINT?); set it in the source or unset the variable",
            feed.id
        );
    }
    let virtual_hosted = builder
        .get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest)
        .is_some_and(|v| {
            matches!(
                v.to_ascii_lowercase().as_str(),
                "1" | "true" | "on" | "yes" | "y"
            )
        });
    let public = anonymous.then(|| {
        PublicBucket::new(
            bucket,
            effective_region.as_deref(),
            effective_endpoint.as_deref(),
            virtual_hosted,
        )
    });
    let store = Arc::new(
        builder
            .build()
            .with_context(|| format!("feed {}: S3 source", feed.id))?,
    );
    let mut source = ObjectSource::new(
        store.clone(),
        prefix,
        archive_prefix,
        pattern,
        Duration::from_millis(*min_file_age_ms),
    )
    .read_only(*read_only);
    if let Some(queue) = queue {
        // The queue URL's region, else the bucket's in effect (the source's, then
        // the routing environment's).
        let region = SqsQueue::region_of(queue)
            .or(effective_region)
            .unwrap_or_else(|| "us-east-1".into());
        source = source
            .with_queue(SqsQueue::new(queue, &region, provider))
            .relist_every(Duration::from_secs(*relist_seconds));
    }
    Ok(match public {
        Some(public) => source.with_public_urls(public),
        None => source.with_signer(store),
    })
}

/// A key as the store lists it (raw UTF-8), or one the engine composed, as a
/// store path, unescaped.
fn object_path(key: &str) -> Result<ObjectPath> {
    ObjectPath::parse(key).map_err(|e| {
        anyhow::Error::new(Unshareable(format!(
            "{key:?} is not a valid object key: {e}"
        )))
    })
}

/// A store object that can never be handed over as configured. Terminal:
/// retrying cannot help.
#[derive(Debug)]
pub struct Unshareable(pub String);

impl std::fmt::Display for Unshareable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unshareable {}

/// What a key segment keeps unescaped in a URL: RFC 3986's unreserved characters.
const KEY_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// A bucket anyone may read: where a third party fetches its objects without
/// credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicBucket {
    base: String,
}

impl PublicBucket {
    /// `region` and `endpoint` are the values in effect (`None` = unset).
    ///
    /// Without an endpoint, AWS virtual-hosted style,
    /// `https://{bucket}.s3.{region}.amazonaws.com`, or path style,
    /// `https://s3.{region}.amazonaws.com/{bucket}`, for a bucket name with a dot,
    /// which AWS's wildcard certificate does not cover. The region defaults to
    /// `us-east-1`.
    ///
    /// With an endpoint, `{endpoint}/{bucket}`; or, when `virtual_hosted`, the
    /// endpoint unchanged (it already names the bucket), as the store client does.
    pub fn new(
        bucket: &str,
        region: Option<&str>,
        endpoint: Option<&str>,
        virtual_hosted: bool,
    ) -> Self {
        let base = match endpoint {
            Some(endpoint) if virtual_hosted => endpoint.to_string(),
            Some(endpoint) => format!("{}/{bucket}", endpoint.trim_end_matches('/')),
            None => {
                let region = region.unwrap_or("us-east-1");
                if bucket.contains('.') {
                    format!("https://s3.{region}.amazonaws.com/{bucket}")
                } else {
                    format!("https://{bucket}.s3.{region}.amazonaws.com")
                }
            }
        };
        Self { base }
    }

    /// The object's URL: the key encoded once, segment by segment.
    pub fn url(&self, key: &ObjectPath) -> String {
        let key: Vec<String> = key
            .as_ref()
            .split('/')
            .map(|segment| utf8_percent_encode(segment, KEY_SEGMENT).to_string())
            .collect();
        format!("{}/{}", self.base, key.join("/"))
    }
}

/// An MLLP listener whose messages wait in a spool folder: the listener writes
/// them, the folder source takes them.
pub struct MllpSource {
    feed_id: String,
    listen: String,
    folder: FolderSource,
    listener: std::sync::Mutex<ListenerSlot>,
}

/// The listener of an MLLP source, once started; whether the source was told
/// to stop, after which it never listens again; and the listeners of earlier
/// definitions of the source, which it waits for.
#[derive(Default)]
struct ListenerSlot {
    running: Option<Listener>,
    halted: bool,
    earlier: Vec<tokio::sync::watch::Receiver<()>>,
}

impl ListenerSlot {
    /// Neither listening nor told to stop: `start` may bind the port.
    fn idle(&self) -> bool {
        self.running.is_none() && !self.halted
    }

    /// Listening, and not told to stop.
    fn listening(&self) -> bool {
        self.running.is_some() && !self.halted
    }
}

/// Waits until every listener whose channel is in `ended` has ended.
async fn all_ended(ended: Vec<tokio::sync::watch::Receiver<()>>) {
    for mut ended in ended {
        // Closed when the listener's task ends, however it ends.
        while ended.changed().await.is_ok() {}
    }
}

/// Binds `listen` without awaiting, as `TcpListener::bind` does for an
/// address, so the port is taken under the lock the caller holds.
fn bind_now(listen: &str) -> std::io::Result<tokio::net::TcpListener> {
    let address: std::net::SocketAddr = listen
        .parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let socket = if address.is_ipv4() {
        tokio::net::TcpSocket::new_v4()?
    } else {
        tokio::net::TcpSocket::new_v6()?
    };
    #[cfg(unix)]
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(1024)
}

/// A running MLLP listener: the sender that stops it, taken once it was told
/// to, and a channel closed once its task has ended. A source dropped without
/// `Source::stop` drops the sender, which stops the listener too, only without
/// waiting for it.
struct Listener {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    ended: tokio::sync::watch::Receiver<()>,
}

/// A local folder, polled. A file is taken once it has not changed for `min_age`,
/// so a file still being written is left alone.
pub struct FolderSource {
    dir: PathBuf,
    pattern: String,
    min_age: Duration,
    archive: PathBuf,
}

impl FolderSource {
    fn list(&self) -> Result<Vec<String>> {
        std::fs::create_dir_all(&self.dir)
            .with_context(|| format!("creating {}", self.dir.display()))?;
        let mut keys = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let path = entry?.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !glob_match(&self.pattern, name) {
                continue;
            }
            let age = std::fs::metadata(&path)?
                .modified()
                .ok()
                .and_then(|m| SystemTime::now().duration_since(m).ok())
                .unwrap_or_default();
            if age < self.min_age {
                continue;
            }
            keys.push(path.to_string_lossy().into_owned());
        }
        keys.sort();
        Ok(keys)
    }

    fn fetch(&self, key: &str) -> Result<Incoming> {
        let path = Path::new(key);
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file")
            .to_string();
        let bytes = std::fs::read(path).with_context(|| format!("reading {key}"))?;
        Ok(Incoming {
            key: key.to_string(),
            name,
            bytes,
        })
    }

    fn fetch_streamed(&self, key: &str) -> Result<StreamedIncoming> {
        let path = Path::new(key);
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file")
            .to_string();
        let mut file = std::fs::File::open(path).with_context(|| format!("reading {key}"))?;
        let mut hasher = Sha256::new();
        let mut validator = Utf8StreamValidator::new();
        let mut size = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = file
                .read(&mut buf)
                .with_context(|| format!("reading {key}"))?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            validator.push(&buf[..n]);
            size += n as u64;
        }
        file.seek(SeekFrom::Start(0))
            .with_context(|| format!("rewinding {key}"))?;
        Ok(StreamedIncoming {
            key: key.to_string(),
            name,
            sha256: hex::encode(hasher.finalize()),
            size,
            encoding: validator.finish(),
            file,
            verify_hash_on_read: true,
        })
    }

    fn acknowledge(&self, key: &str, archived_name: &str) -> Result<String> {
        std::fs::create_dir_all(&self.archive)?;
        let target = self.archive.join(archived_name);
        if std::fs::rename(key, &target).is_err() {
            std::fs::copy(key, &target)?;
            std::fs::remove_file(key)?;
        }
        Ok(target.to_string_lossy().into_owned())
    }
}

/// An object store (S3 in production, in-memory in tests), polled by listing a prefix.
/// Acknowledged objects are renamed under the archive prefix.
pub struct ObjectSource {
    store: Arc<dyn ObjectStore>,
    /// Mints pre-signed URLs; set for S3, absent for stores that cannot sign.
    signer: Option<Arc<dyn Signer>>,
    /// Where anyone reads the objects of a public bucket, which is never signed.
    public: Option<PublicBucket>,
    prefix: Option<ObjectPath>,
    archive: ObjectPath,
    pattern: String,
    min_age: TimeDelta,
    /// Nothing is moved or written in the bucket.
    read_only: bool,
    /// Where the bucket announces new objects; without one every pass lists.
    queue: Option<SqsQueue>,
    /// How often the bucket is listed anyway when a queue announces objects.
    relist: Duration,
    last_listed: std::sync::Mutex<Option<Instant>>,
}

/// The queue messages a pass received, each with the object it announced, so
/// the pass deletes only the messages of the objects it dealt with. They belong
/// to that pass alone: what it does not settle comes back from the queue.
#[derive(Debug, Default)]
pub struct Notifications {
    /// Receipt and announced key; no key for an announcement the source does
    /// not take, which needs nothing more.
    announced: Vec<(String, Option<String>)>,
    /// The pass read the queue instead of listing the source.
    from_queue: bool,
}

impl Notifications {
    /// Whether the pass listed every object the source holds: it did not read
    /// a queue, whose messages for objects not taken come back later.
    pub fn listed(&self) -> bool {
        !self.from_queue
    }

    /// The receipts whose every announced object is in `done`.
    fn settled(&self, done: &HashSet<String>) -> Vec<String> {
        let waiting: HashSet<&str> = self
            .announced
            .iter()
            .filter(|(_, key)| key.as_ref().is_some_and(|k| !done.contains(k)))
            .map(|(receipt, _)| receipt.as_str())
            .collect();
        let mut receipts: Vec<String> = self
            .announced
            .iter()
            .map(|(receipt, _)| receipt)
            .filter(|receipt| !waiting.contains(receipt.as_str()))
            .cloned()
            .collect();
        receipts.sort();
        receipts.dedup();
        receipts
    }
}

impl ObjectSource {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        archive_prefix: &str,
        pattern: &str,
        min_age: Duration,
    ) -> Self {
        let prefix = prefix.trim_matches('/');
        Self {
            store,
            signer: None,
            public: None,
            prefix: (!prefix.is_empty()).then(|| ObjectPath::from(prefix)),
            archive: ObjectPath::from(archive_prefix.trim_matches('/')),
            pattern: pattern.to_string(),
            min_age: TimeDelta::from_std(min_age).unwrap_or_default(),
            read_only: false,
            queue: None,
            relist: Duration::from_secs(3600),
            last_listed: std::sync::Mutex::new(None),
        }
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Reads new objects from the bucket's notification queue instead of
    /// listing on every pass.
    pub fn with_queue(mut self, queue: SqsQueue) -> Self {
        self.queue = Some(queue);
        self
    }

    /// With a queue, how often the bucket is still listed in full.
    pub fn relist_every(mut self, every: Duration) -> Self {
        self.relist = every;
        self
    }

    /// Whether a key is one this source takes: under its prefix, not archived,
    /// named by its pattern.
    fn wants(&self, key: &str) -> bool {
        if let Some(prefix) = &self.prefix
            && !key.starts_with(&format!("{prefix}/"))
        {
            return false;
        }
        if key.starts_with(&format!("{}/", self.archive)) {
            return false;
        }
        key.rsplit('/')
            .next()
            .is_some_and(|name| glob_match(&self.pattern, name))
    }

    /// What the queue announced since the last pass, as `list_meta` shapes it.
    async fn announced(
        &self,
        queue: &SqsQueue,
    ) -> Result<(Vec<(String, String, u64)>, Notifications)> {
        let notices = queue.receive(NOTICES_PER_PASS).await?;
        let mut keys = Vec::new();
        let mut notifications = Notifications {
            from_queue: true,
            ..Notifications::default()
        };
        for notice in notices {
            if !self.wants(&notice.key) {
                notifications.announced.push((notice.receipt, None));
                continue;
            }
            if let Err(e) = object_path(&notice.key) {
                tracing::warn!("announced object skipped: {e:#}");
                notifications.announced.push((notice.receipt, None));
                continue;
            }
            notifications
                .announced
                .push((notice.receipt, Some(notice.key.clone())));
            let name = notice
                .key
                .rsplit('/')
                .next()
                .unwrap_or("object")
                .to_string();
            keys.push((notice.key, name, notice.size.unwrap_or(0)));
        }
        keys.sort();
        keys.dedup_by(|a, b| a.0 == b.0);
        Ok((keys, notifications))
    }

    /// Deletes the messages of a pass whose every announced object is in `done`.
    async fn settle_notifications(
        &self,
        notifications: &Notifications,
        done: &HashSet<String>,
    ) -> Result<()> {
        let Some(queue) = &self.queue else {
            return Ok(());
        };
        let receipts = notifications.settled(done);
        if receipts.is_empty() {
            return Ok(());
        }
        queue
            .delete(&receipts)
            .await
            .context("acknowledging notifications")
    }

    async fn list(&self) -> Result<Vec<String>> {
        Ok(self
            .list_meta()
            .await?
            .0
            .into_iter()
            .map(|(k, _, _)| k)
            .collect())
    }

    /// Every object the source would take: key, file name and size. With a
    /// queue, what it announced, except at start and every `relist` when the
    /// bucket is listed in full so nothing announced badly is missed for good.
    async fn list_meta(&self) -> Result<(Vec<(String, String, u64)>, Notifications)> {
        if let Some(queue) = &self.queue {
            let listing_due = self
                .last_listed
                .lock()
                .expect("last_listed")
                .is_none_or(|at| at.elapsed() >= self.relist);
            if !listing_due {
                return self.announced(queue).await;
            }
        }
        let listed = self.list_all().await?;
        *self.last_listed.lock().expect("last_listed") = Some(Instant::now());
        Ok((listed, Notifications::default()))
    }

    async fn list_all(&self) -> Result<Vec<(String, String, u64)>> {
        let archive_prefix = format!("{}/", self.archive);
        let mut stream = self.store.list(self.prefix.as_ref());
        let mut keys = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta = meta.context("listing objects")?;
            let key = meta.location.to_string();
            if key.starts_with(&archive_prefix) {
                continue;
            }
            let Some(name) = meta.location.filename() else {
                continue;
            };
            if !glob_match(&self.pattern, name) {
                continue;
            }
            if Utc::now().signed_duration_since(meta.last_modified) < self.min_age {
                continue;
            }
            keys.push((key, name.to_string(), meta.size));
        }
        keys.sort();
        Ok(keys)
    }

    async fn fetch(&self, key: &str) -> Result<Incoming> {
        let path = object_path(key)?;
        let bytes = self
            .store
            .get(&path)
            .await
            .with_context(|| format!("fetching {key}"))?
            .bytes()
            .await?
            .to_vec();
        Ok(Incoming {
            key: key.to_string(),
            name: path.filename().unwrap_or("object").to_string(),
            bytes,
        })
    }

    async fn fetch_to(&self, key: &str, spool_dir: &Path) -> Result<Spooled> {
        let path = object_path(key)?;
        let got = self
            .store
            .get(&path)
            .await
            .with_context(|| format!("fetching {key}"))?;
        // Logged before the body is read, so a process that dies during the
        // download or the load can be tied to an object.
        tracing::info!(key, size = got.meta.size, "downloading object");
        let spooling = |e: std::io::Error| {
            SpoolError(format!("spooling {key} to {}: {e}", spool_dir.display()))
        };
        std::fs::create_dir_all(spool_dir).map_err(spooling)?;
        let mut file = NamedTempFile::new_in(spool_dir).map_err(spooling)?;
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        let mut body = got.into_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.with_context(|| format!("fetching {key}"))?;
            file.write_all(&chunk).map_err(spooling)?;
            hasher.update(&chunk);
            size += chunk.len() as u64;
        }
        Ok(Spooled {
            key: key.to_string(),
            name: path.filename().unwrap_or("object").to_string(),
            file,
            sha: hex::encode(hasher.finalize()),
            size,
        })
    }

    async fn fetch_streamed(&self, key: &str, spool_dir: &Path) -> Result<StreamedIncoming> {
        let path = object_path(key)?;
        let mut stream = self
            .store
            .get(&path)
            .await
            .with_context(|| format!("fetching {key}"))?
            .into_stream();
        std::fs::create_dir_all(spool_dir)
            .map_err(|e| SpoolError(format!("creating {}: {e}", spool_dir.display())))?;
        let tmp = tempfile::tempfile_in(spool_dir).map_err(|e| {
            SpoolError(format!(
                "creating spool file in {}: {e}",
                spool_dir.display()
            ))
        })?;
        let mut writer = BufWriter::with_capacity(64 * 1024, tmp);
        let mut hasher = Sha256::new();
        let mut validator = Utf8StreamValidator::new();
        let mut size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.with_context(|| format!("fetching {key}"))?;
            hasher.update(&chunk);
            validator.push(&chunk);
            writer
                .write_all(&chunk)
                .map_err(|e| SpoolError(format!("spooling {key}: {e}")))?;
            size += chunk.len() as u64;
        }
        let mut file = writer
            .into_inner()
            .map_err(|e| SpoolError(format!("flushing spool for {key}: {}", e.into_error())))?;
        file.seek(SeekFrom::Start(0))
            .map_err(|e| SpoolError(format!("rewinding spool for {key}: {e}")))?;
        Ok(StreamedIncoming {
            key: key.to_string(),
            name: path.filename().unwrap_or("object").to_string(),
            sha256: hex::encode(hasher.finalize()),
            size,
            encoding: validator.finish(),
            file,
            verify_hash_on_read: false,
        })
    }

    async fn acknowledge(&self, key: &str, archived_name: &str) -> Result<String> {
        if self.read_only {
            return Ok(key.to_string());
        }
        let to = object_path(&format!("{}/{archived_name}", self.archive))?;
        self.store
            .rename(&object_path(key)?, &to)
            .await
            .with_context(|| format!("archiving {key}"))?;
        Ok(to.to_string())
    }
}

impl ObjectSource {
    pub fn with_signer(mut self, signer: Arc<dyn Signer>) -> Self {
        self.signer = Some(signer);
        self
    }

    /// Hands objects over by their public URL: a bucket anyone may read.
    pub fn with_public_urls(mut self, public: PublicBucket) -> Self {
        self.public = Some(public);
        self
    }

    fn submission_prefix(&self, token: &str) -> String {
        format!("{}/submissions/{token}", self.archive)
    }
}

impl Source {
    /// Writes a file the engine produced for a submission next to the archive, so
    /// HFS can fetch it from the store by a pre-signed URL. `None` when the
    /// source has no store (a folder): the engine then serves the file itself.
    pub async fn put_submission_file(
        &self,
        token: &str,
        name: &str,
        bytes: Vec<u8>,
    ) -> Result<Option<String>> {
        let Source::Object(o) = self else {
            return Ok(None);
        };
        if o.signer.is_none() || o.read_only {
            return Ok(None);
        }
        let key = format!("{}/{name}", o.submission_prefix(token));
        o.store
            .put(&object_path(&key)?, bytes.into())
            .await
            .with_context(|| format!("writing {key}"))?;
        Ok(Some(key))
    }

    /// Writes an entry unpacked from a zip, kept in a file, next to the archive,
    /// so HFS can fetch it by a pre-signed URL on the `source_objects` bulk path.
    /// `None` when the store cannot be written or cannot sign: the engine then
    /// keeps the entry itself and serves it. The file is streamed, not held.
    pub async fn put_unpacked(
        &self,
        container: i64,
        name: &str,
        file: &Path,
    ) -> Result<Option<String>> {
        let Source::Object(o) = self else {
            return Ok(None);
        };
        if o.signer.is_none() || o.read_only {
            return Ok(None);
        }
        let key = format!("{}/unpacked/{container}/{name}", o.archive);
        let mut from = tokio::fs::File::open(file)
            .await
            .with_context(|| format!("reading {}", file.display()))?;
        let mut to = object_store::buffered::BufWriter::new(o.store.clone(), object_path(&key)?);
        let copied = tokio::io::copy(&mut from, &mut to).await;
        let done = match copied {
            Ok(_) => tokio::io::AsyncWriteExt::shutdown(&mut to).await,
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            let _ = to.abort().await;
            return Err(anyhow::Error::new(e)).with_context(|| format!("writing {key}"));
        }
        Ok(Some(key))
    }

    /// Removes what `put_submission_file` wrote for a submission, once HFS has
    /// read it and answered.
    pub async fn remove_submission_files(&self, token: &str) -> Result<()> {
        let Source::Object(o) = self else {
            return Ok(());
        };
        if o.read_only {
            return Ok(());
        }
        let prefix = object_path(&o.submission_prefix(token))?;
        let mut stream = o.store.list(Some(&prefix));
        let mut keys = Vec::new();
        while let Some(meta) = stream.next().await {
            keys.push(meta.context("listing submission files")?.location);
        }
        for key in keys {
            o.store
                .delete(&key)
                .await
                .with_context(|| format!("removing {key}"))?;
        }
        Ok(())
    }
}

impl Source {
    /// A URL a third party (HFS) can read the object from for `ttl`: a pre-signed
    /// GET, or the object's public URL in a public bucket.
    ///
    /// `None` only for a source with no store; the engine serves its files itself.
    /// A store object answers a URL in its store, or an error: `Unshareable` when
    /// no configuration can ever hand it over, any other error when a retry may
    /// succeed (signing).
    pub async fn share(&self, key: &str, ttl: Duration) -> Result<Option<String>> {
        match self {
            Source::Folder(_)
            | Source::FhirServer(_)
            | Source::Database(_)
            | Source::Mllp(_)
            | Source::Manifest => Ok(None),
            Source::Object(o) => {
                let path = object_path(key)?;
                match (&o.signer, &o.public) {
                    (Some(signer), _) => {
                        let url = signer
                            .signed_url(http::Method::GET, &path, ttl)
                            .await
                            .with_context(|| format!("signing a URL for {key}"))?;
                        Ok(Some(url.to_string()))
                    }
                    (None, Some(public)) => Ok(Some(public.url(&path))),
                    (None, None) => Err(anyhow::Error::new(Unshareable(format!(
                        "cannot hand {key} over: this store neither signs URLs nor is a public bucket"
                    )))),
                }
            }
        }
    }
}

/// What a connection test found: the evidence the UI keeps on the page.
#[derive(Debug, Clone, Serialize)]
pub struct Probe {
    pub reachable: bool,
    pub elapsed_ms: u64,
    /// Objects matching the pattern, whatever their age.
    pub objects: usize,
    pub newest: Option<String>,
    pub newest_at: Option<String>,
}

impl Source {
    /// Lists the source once and reports what is there, without taking anything.
    pub async fn probe(&self) -> Result<Probe> {
        self.probe_holding(None).await
    }

    /// Lists the source once, as `probe` does, for a definition of the source
    /// `running`, which runs: an MLLP port its listener already holds is that
    /// source's own, so it is not tried again.
    pub async fn probe_beside(&self, running: &Source) -> Result<Probe> {
        self.probe_holding(running.listening_on()).await
    }

    /// The address an MLLP source listens on, once its listener has started.
    fn listening_on(&self) -> Option<&str> {
        match self {
            Source::Mllp(m) if m.listener.lock().expect("mllp mutex").listening() => {
                Some(&m.listen)
            }
            _ => None,
        }
    }

    /// `held`: the address a running source of this definition listens on.
    async fn probe_holding(&self, held: Option<&str>) -> Result<Probe> {
        let started = Instant::now();
        let found = match self {
            Source::Folder(f) => f.probe()?,
            Source::Object(o) => o.probe().await?,
            Source::FhirServer(r) => return r.probe(started).await,
            Source::Database(d) => return d.probe(started).await,
            Source::Manifest => bail!("a manifest source has no connection to test"),
            Source::Mllp(m) => {
                // Can the port be taken, unless the source already listens on
                // it? Then what waits in the spool.
                let listening = m.listener.lock().expect("mllp mutex").listening()
                    || held.is_some_and(|held| same_address(held, &m.listen));
                if !listening {
                    drop(
                        tokio::net::TcpListener::bind(&m.listen)
                            .await
                            .with_context(|| format!("cannot listen on {}", m.listen))?,
                    );
                }
                // The spool is made by the listener's first message or the
                // source's first pass: until then nothing waits. Any other
                // error reading it fails the test.
                match std::fs::metadata(&m.folder.dir) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                    _ => m.folder.probe()?,
                }
            }
        };
        let newest = found.iter().max_by_key(|(_, at)| *at);
        Ok(Probe {
            reachable: true,
            elapsed_ms: started.elapsed().as_millis() as u64,
            objects: found.len(),
            newest: newest.map(|(k, _)| k.clone()),
            newest_at: newest.map(|(_, at)| at.to_rfc3339()),
        })
    }
}

/// Whether two `listen` values name the same address: `[::1]:2575` and
/// `[0:0:0:0:0:0:0:1]:2575` do; `0.0.0.0:2575` and `127.0.0.1:2575` do not.
fn same_address(a: &str, b: &str) -> bool {
    match (
        a.parse::<std::net::SocketAddr>(),
        b.parse::<std::net::SocketAddr>(),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

#[cfg(test)]
mod listen_tests {
    use super::same_address;

    #[test]
    fn listen_values_are_compared_as_addresses() {
        assert!(same_address("127.0.0.1:2575", "127.0.0.1:2575"));
        assert!(same_address("[::1]:2575", "[0:0:0:0:0:0:0:1]:2575"));
        assert!(!same_address("0.0.0.0:2575", "127.0.0.1:2575"));
        assert!(!same_address("127.0.0.1:2575", "127.0.0.1:2576"));
    }
}

impl FolderSource {
    fn probe(&self) -> Result<Vec<(String, DateTime<Utc>)>> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir(&self.dir)
            .with_context(|| format!("reading {}", self.dir.display()))?
        {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if !path.is_file() || !glob_match(&self.pattern, name) {
                continue;
            }
            let modified = match std::fs::metadata(&path) {
                Ok(meta) => meta
                    .modified()
                    .map(DateTime::<Utc>::from)
                    .unwrap_or_default(),
                // Taken by a pass of the running source while this one lists.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            found.push((name.to_string(), modified));
        }
        Ok(found)
    }
}

impl ObjectSource {
    async fn probe(&self) -> Result<Vec<(String, DateTime<Utc>)>> {
        let archive_prefix = format!("{}/", self.archive);
        let mut stream = self.store.list(self.prefix.as_ref());
        let mut found = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta = meta.context("listing objects")?;
            let key = meta.location.to_string();
            if key.starts_with(&archive_prefix) {
                continue;
            }
            let Some(name) = meta.location.filename() else {
                continue;
            };
            if !glob_match(&self.pattern, name) {
                continue;
            }
            found.push((key, meta.last_modified));
        }
        Ok(found)
    }
}

/// Another FHIR server, pulled by `_lastUpdated`. Each resource type is a key: a
/// pass searches it for what changed after the type's cursor, in pages sorted by
/// `_lastUpdated`, and hands the resources on as one NDJSON "file". The cursor
/// moves to the newest `meta.lastUpdated` handed on once the engine has stored
/// the records, so a crash in between pulls the same resources again
/// (idempotent `PUT`s) rather than skipping any.
pub struct FhirServerSource {
    feed_id: String,
    base: String,
    types: Vec<String>,
    page_size: usize,
    max_pages: usize,
    since: Option<String>,
    http: reqwest::Client,
    credentials: Credentials,
    bearer: Option<String>,
    pub(crate) db: Option<Arc<Db>>,
    /// What `list` pulled, waiting for `fetch` and `acknowledge`.
    pulled: std::sync::Mutex<HashMap<String, Pulled>>,
}

struct Pulled {
    bytes: Vec<u8>,
    count: usize,
    newest: String,
}

/// The largest error answer read as an `OperationOutcome`: one is far smaller,
/// and a longer body is named by its length without being parsed.
const OUTCOME_MAX: usize = 64 * 1024;

/// What a FHIR server's error answer leaves in the source's error: each
/// `OperationOutcome` issue's severity and code, when they are FHIR's own
/// (the IssueSeverity and IssueType code systems, R4 to R6) and none of
/// `withheld`, at most 10 issues; otherwise the body's length. Nothing else of
/// the body is kept: a server may repeat the token it was sent, escaped in ways
/// no search for the token would find. `withheld` holds the source's own
/// secrets, for one that happens to be a FHIR code.
fn error_issues(body: &[u8], withheld: &[&str]) -> String {
    const SEVERITIES: [&str; 5] = ["fatal", "error", "warning", "information", "success"];
    const CODES: [&str; 33] = [
        "invalid",
        "structure",
        "required",
        "value",
        "invariant",
        "security",
        "login",
        "unknown",
        "expired",
        "forbidden",
        "suppressed",
        "processing",
        "not-supported",
        "duplicate",
        "multiple-matches",
        "not-found",
        "deleted",
        "too-long",
        "code-invalid",
        "extension",
        "too-costly",
        "business-rule",
        "conflict",
        "limited-filter",
        "transient",
        "lock-error",
        "no-store",
        "exception",
        "timeout",
        "incomplete",
        "throttled",
        "informational",
        "success",
    ];
    let outcome = (body.len() <= OUTCOME_MAX)
        .then(|| serde_json::from_slice::<serde_json::Value>(body).ok())
        .flatten()
        .filter(|v| v["resourceType"] == "OperationOutcome");
    let issues: Vec<String> = outcome
        .iter()
        .flat_map(|v| v["issue"].as_array().into_iter().flatten())
        .filter_map(|issue| {
            let known = |key: &str, set: &[&str]| {
                issue[key]
                    .as_str()
                    .filter(|v| set.contains(v) && !withheld.contains(v))
            };
            let words: Vec<&str> = [known("severity", &SEVERITIES), known("code", &CODES)]
                .into_iter()
                .flatten()
                .collect();
            (!words.is_empty()).then(|| words.join(" "))
        })
        .take(10)
        .collect();
    if issues.is_empty() {
        format!("a body of {} bytes", body.len())
    } else {
        issues.join("; ")
    }
}

impl FhirServerSource {
    pub fn new(
        feed_id: &str,
        url: &str,
        types: &[String],
        page_size: usize,
        max_pages: usize,
        since: Option<String>,
        auth: Option<&RemoteAuth>,
    ) -> Result<Self> {
        let env = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .with_context(|| {
                    format!("environment variable {name} (named in the source's auth) is not set")
                })
        };
        let (credentials, bearer) = match auth {
            None => (None, None),
            Some(RemoteAuth::Bearer { token_env }) => (None, Some(env(token_env)?)),
            Some(RemoteAuth::ClientCredentials {
                token_url,
                client_id,
                client_secret_env,
                scope,
            }) => (
                Some(Arc::new(TokenSource::new(CredentialSettings {
                    token_url: token_url.clone(),
                    client_id: client_id.clone(),
                    client_secret: env(client_secret_env)?,
                    scope: scope.clone(),
                }))),
                None,
            ),
        };
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .build()
            .expect("HTTP client");
        Ok(Self {
            feed_id: feed_id.to_string(),
            base: url.trim_end_matches('/').to_string(),
            types: types.to_vec(),
            page_size,
            max_pages,
            since,
            http,
            credentials,
            bearer,
            db: None,
            pulled: std::sync::Mutex::new(HashMap::new()),
        })
    }

    fn cursor(&self, resource_type: &str) -> Result<Option<String>> {
        match &self.db {
            Some(db) => Ok(db
                .cursor(&self.feed_id, resource_type)?
                .or_else(|| self.since.clone())),
            None => Ok(self.since.clone()),
        }
    }

    async fn get(&self, url: &str) -> Result<serde_json::Value> {
        let refused = |status: reqwest::StatusCode| matches!(status.as_u16(), 401 | 403);
        let mut response = self.send(url).await?;
        // A token can be revoked, rotated or given other grants before it
        // expires. A refused one is dropped and the request goes once more with
        // a fresh one; a fixed bearer token has no fresh one to fetch.
        if refused(response.status())
            && let Some(source) = &self.credentials
        {
            drop(response);
            source.invalidate().await;
            tracing::info!(feed = %self.feed_id, "the server refused the source's token; fetching a new one");
            response = self.send(url).await?;
            // Refused again: the next pass starts from another fresh token.
            if refused(response.status()) {
                source.invalidate().await;
            }
        }
        let status = response.status();
        if !status.is_success() {
            let body = response.bytes().await.unwrap_or_default();
            let withheld: Vec<&str> = self
                .bearer
                .iter()
                .map(String::as_str)
                .chain(
                    self.credentials
                        .iter()
                        .map(|c| c.settings().client_secret.as_str()),
                )
                .collect();
            bail!(
                "{url} answered {status}: {}",
                error_issues(&body, &withheld)
            );
        }
        response
            .json()
            .await
            .with_context(|| format!("{url} did not answer with JSON"))
    }

    /// One request with the source's token, the cached one when it has one.
    async fn send(&self, url: &str) -> Result<reqwest::Response> {
        let mut request = self.http.get(url).header("Accept", "application/fhir+json");
        if let Some(token) = &self.bearer {
            request = request.bearer_auth(token);
        }
        if let Some(source) = &self.credentials {
            let token = source
                .bearer()
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            request = request.bearer_auth(token);
        }
        request
            .send()
            .await
            .with_context(|| format!("cannot reach {url}"))
    }

    /// Searches one type for what changed after its cursor, page by page. The
    /// next pass asks for what is strictly newer than the cursor, so a pass that
    /// stops with pages left must not move the cursor to an instant whose
    /// resources it has not all read: the resources sharing the newest
    /// `meta.lastUpdated` it read wait for the next pass, and the cursor stops
    /// at the instant before them. So a pass stops after `max_pages` pages only
    /// once it has read an instant past the cursor older than the newest one;
    /// until then (every resource past the cursor sharing one instant, or none
    /// read yet) waiting would never move the cursor, and it reads on.
    async fn pull(&self, resource_type: &str) -> Result<Pulled> {
        let cursor = self.cursor(resource_type)?;
        let mut url = format!(
            "{}/{resource_type}?_sort=_lastUpdated&_count={}",
            self.base, self.page_size
        );
        if let Some(c) = &cursor {
            url.push_str(&format!("&_lastUpdated=gt{c}"));
        }
        // Each resource read, as an NDJSON line, with its `meta.lastUpdated`.
        let mut read: Vec<(Option<String>, String)> = Vec::new();
        // The newest instant read past the cursor, and whether one older than
        // it was read past the cursor too.
        let mut newest: Option<String> = None;
        let mut older = false;
        let mut held: Option<String> = None;
        let mut followed = std::collections::HashSet::new();
        let mut next = Some(url);
        let mut pages = 0;
        while let Some(url) = next.take() {
            if pages >= self.max_pages && older {
                held = newest.clone();
                break;
            }
            // A server that links back to a page already read would keep the
            // pass reading forever.
            if !followed.insert(url.clone()) {
                break;
            }
            pages += 1;
            let bundle = self.get(&url).await?;
            for entry in bundle["entry"].as_array().into_iter().flatten() {
                let resource = &entry["resource"];
                if resource.get("resourceType").and_then(|t| t.as_str()) != Some(resource_type) {
                    continue;
                }
                let at = resource["meta"]["lastUpdated"].as_str().map(str::to_string);
                // One at the cursor's own instant (a server that writes an
                // instant less precisely than it compares) is handed on but
                // decides nothing.
                if let Some(at) = at
                    .as_deref()
                    .filter(|at| cursor.as_deref().is_none_or(|c| later(at, c)))
                {
                    match &newest {
                        None => newest = Some(at.to_string()),
                        Some(n) if later(at, n) => {
                            newest = Some(at.to_string());
                            older = true;
                        }
                        Some(n) => older |= !same_instant(at, n),
                    }
                }
                read.push((at, resource.to_string()));
            }
            next = bundle["link"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|l| l["relation"] == "next")
                .and_then(|l| l["url"].as_str())
                .map(str::to_string);
        }
        let mut bytes = Vec::new();
        let mut count = 0;
        let mut moved = cursor.unwrap_or_default();
        for (at, line) in read {
            if let (Some(at), Some(held)) = (&at, &held)
                && same_instant(at, held)
            {
                continue;
            }
            if let Some(at) = at
                && later(&at, &moved)
            {
                moved = at;
            }
            bytes.extend_from_slice(line.as_bytes());
            bytes.push(b'\n');
            count += 1;
        }
        if let Some(held) = &held {
            tracing::debug!(feed = %self.feed_id, resource_type, lastupdated = %held, "the pass stopped among resources that share one lastUpdated; they wait for the next pass");
        }
        Ok(Pulled {
            bytes,
            count,
            newest: moved,
        })
    }

    async fn list(&self) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        for resource_type in &self.types {
            let pulled = self.pull(resource_type).await?;
            if pulled.count == 0 {
                continue;
            }
            tracing::debug!(feed = %self.feed_id, resource_type, resources = pulled.count, newest = %pulled.newest, "pulled");
            self.pulled
                .lock()
                .expect("pulled mutex")
                .insert(resource_type.clone(), pulled);
            keys.push(resource_type.clone());
        }
        Ok(keys)
    }

    fn fetch(&self, key: &str) -> Result<Incoming> {
        let pulled = self.pulled.lock().expect("pulled mutex");
        let p = pulled
            .get(key)
            .with_context(|| format!("{key} was not pulled in this pass"))?;
        Ok(Incoming {
            key: key.to_string(),
            name: format!("{key}-{}.ndjson", Utc::now().format("%Y%m%dT%H%M%SZ")),
            bytes: p.bytes.clone(),
        })
    }

    /// The records are stored: the cursor may move past them.
    fn acknowledge(&self, key: &str) -> Result<String> {
        let newest = self
            .pulled
            .lock()
            .expect("pulled mutex")
            .remove(key)
            .map(|p| p.newest)
            .with_context(|| format!("{key} was not pulled in this pass"))?;
        if let Some(db) = &self.db
            && !newest.is_empty()
        {
            db.set_cursor(&self.feed_id, key, &newest)?;
        }
        Ok(format!("cursor {newest}"))
    }

    /// The server's capability statement, then what each type holds past its cursor.
    async fn probe(&self, started: Instant) -> Result<Probe> {
        self.get(&format!("{}/metadata", self.base)).await?;
        let mut objects = 0;
        let mut newest: Option<(String, String)> = None;
        for resource_type in &self.types {
            let mut url = format!("{}/{resource_type}?_sort=-_lastUpdated&_count=1", self.base);
            if let Some(c) = self.cursor(resource_type)? {
                url.push_str(&format!("&_lastUpdated=gt{c}"));
            }
            let bundle = self.get(&url).await?;
            // Not every server puts a total on a page (HFS does not); ask for it.
            let total = match bundle["total"].as_u64() {
                Some(t) => t,
                None => self
                    .get(&url.replace("&_count=1", "&_summary=count"))
                    .await?["total"]
                    .as_u64()
                    .unwrap_or(bundle["entry"].as_array().map_or(0, Vec::len) as u64),
            };
            objects += total as usize;
            if let Some(at) = bundle["entry"][0]["resource"]["meta"]["lastUpdated"].as_str()
                && newest.as_ref().is_none_or(|(_, n)| later(at, n))
            {
                newest = Some((resource_type.clone(), at.to_string()));
            }
        }
        Ok(Probe {
            reachable: true,
            elapsed_ms: started.elapsed().as_millis() as u64,
            objects,
            newest: newest.as_ref().map(|(t, _)| t.clone()),
            newest_at: newest.map(|(_, at)| at),
        })
    }
}

/// Whether instant `a` is after `b`, comparing as instants when both parse and as
/// text otherwise (an empty `b` is before everything).
fn later(a: &str, b: &str) -> bool {
    if b.is_empty() {
        return true;
    }
    match (
        DateTime::parse_from_rfc3339(a),
        DateTime::parse_from_rfc3339(b),
    ) {
        (Ok(a), Ok(b)) => a > b,
        _ => a > b,
    }
}

/// Whether instants `a` and `b` are the same, comparing as `later` does.
fn same_instant(a: &str, b: &str) -> bool {
    match (
        DateTime::parse_from_rfc3339(a),
        DateTime::parse_from_rfc3339(b),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

#[cfg(test)]
mod routing_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::PutPayload;
    use object_store::memory::InMemory;

    #[test]
    fn a_message_is_settled_once_every_object_it_announced_is_done() {
        let notifications = Notifications {
            announced: vec![
                ("m1".into(), Some("a".into())),
                ("m1".into(), Some("b".into())),
                ("m2".into(), Some("b".into())),
                ("m3".into(), None),
                ("m4".into(), Some("c".into())),
            ],
            from_queue: true,
        };
        let done: HashSet<String> = ["a".to_string(), "b".to_string()].into();
        assert_eq!(notifications.settled(&done), ["m1", "m2", "m3"]);
        let only_a: HashSet<String> = ["a".to_string()].into();
        assert_eq!(notifications.settled(&only_a), ["m3"]);
    }

    #[tokio::test]
    async fn objects_are_listed_fetched_and_archived() {
        let store = Arc::new(InMemory::new());
        for key in [
            "in/b.csv",
            "in/a.csv",
            "in/notes.txt",
            "in/processed/old.csv",
            "elsewhere/c.csv",
        ] {
            store
                .put(&ObjectPath::from(key), PutPayload::from_static(b"x"))
                .await
                .unwrap();
        }
        let source =
            ObjectSource::new(store.clone(), "in", "in/processed", "*.csv", Duration::ZERO);
        assert_eq!(source.list().await.unwrap(), ["in/a.csv", "in/b.csv"]);

        let got = source.fetch("in/a.csv").await.unwrap();
        assert_eq!(
            (got.name.as_str(), got.bytes.as_slice()),
            ("a.csv", &b"x"[..])
        );

        source.acknowledge("in/a.csv", "7-a.csv").await.unwrap();
        assert_eq!(source.list().await.unwrap(), ["in/b.csv"]);
        assert!(
            store
                .head(&ObjectPath::from("in/processed/7-a.csv"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn an_object_is_spooled_to_disk_with_its_hash_and_size() {
        let store = Arc::new(InMemory::new());
        let body: Vec<u8> = (0..100_000u32).flat_map(u32::to_le_bytes).collect();
        store
            .put(&ObjectPath::from("in/a.ndjson"), body.clone().into())
            .await
            .unwrap();
        let source = Source::Object(ObjectSource::new(
            store,
            "in",
            "in/processed",
            "*",
            Duration::ZERO,
        ));
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");

        let Fetched::Spooled(got) = source.fetch_to("in/a.ndjson", &spool).await.unwrap() else {
            panic!("an object store spools");
        };
        assert_eq!(
            (got.key.as_str(), got.name.as_str()),
            ("in/a.ndjson", "a.ndjson")
        );
        assert_eq!(got.size, body.len() as u64);
        assert_eq!(got.sha, crate::reader::sha256_hex(&body));
        assert_eq!(std::fs::read(got.file.path()).unwrap(), body);

        drop(got);
        assert_eq!(std::fs::read_dir(&spool).unwrap().count(), 0);

        // A spool directory that cannot be created is told apart from the store failing.
        let blocked = dir.path().join("blocked");
        std::fs::write(&blocked, "a file").unwrap();
        let Err(error) = source.fetch_to("in/a.ndjson", &blocked).await else {
            panic!("spooling under a file fails");
        };
        assert!(error.downcast_ref::<SpoolError>().is_some(), "{error:#}");
    }

    #[tokio::test]
    async fn a_fresh_object_waits_for_the_age_guard() {
        let store = Arc::new(InMemory::new());
        store
            .put(&ObjectPath::from("x.csv"), PutPayload::from_static(b"x"))
            .await
            .unwrap();
        let waits = ObjectSource::new(store.clone(), "", "processed", "*", Duration::from_secs(60));
        assert!(waits.list().await.unwrap().is_empty());
        let takes = ObjectSource::new(store, "", "processed", "*", Duration::ZERO);
        assert_eq!(takes.list().await.unwrap(), ["x.csv"]);
    }
    fn key(raw: &str) -> ObjectPath {
        ObjectPath::parse(raw).unwrap()
    }

    #[test]
    fn public_urls_on_aws() {
        let at = |bucket, region, vh| {
            PublicBucket::new(bucket, region, None, vh).url(&key("in/a.ndjson"))
        };
        assert_eq!(
            at("hfs-test", Some("eu-west-1"), false),
            "https://hfs-test.s3.eu-west-1.amazonaws.com/in/a.ndjson"
        );
        assert_eq!(
            at("hfs-test", None, false),
            "https://hfs-test.s3.us-east-1.amazonaws.com/in/a.ndjson"
        );
        assert_eq!(
            at("hfs-test", None, true),
            "https://hfs-test.s3.us-east-1.amazonaws.com/in/a.ndjson"
        );
        // A dotted bucket name is not covered by AWS's wildcard certificate.
        assert_eq!(
            at("logs.example", Some("us-east-1"), false),
            "https://s3.us-east-1.amazonaws.com/logs.example/in/a.ndjson"
        );
    }

    #[test]
    fn public_urls_follow_the_endpoint_style() {
        let at = |endpoint, vh| {
            PublicBucket::new("files", Some("us-east-1"), Some(endpoint), vh).url(&key("a.ndjson"))
        };
        assert_eq!(
            at("https://store:9000/", false),
            "https://store:9000/files/a.ndjson"
        );
        assert_eq!(
            at("https://host/base", false),
            "https://host/base/files/a.ndjson"
        );
        // Virtual-hosted under an endpoint: the endpoint already names the bucket,
        // and is kept exactly as the store client sends it.
        assert_eq!(
            at("https://files.store:9000", true),
            "https://files.store:9000/a.ndjson"
        );
        assert_eq!(
            at("https://files.store:9000/", true),
            "https://files.store:9000//a.ndjson"
        );
    }

    #[test]
    fn public_url_keys_are_encoded_once() {
        let bucket = PublicBucket::new("b", None, Some("https://store"), false);
        assert_eq!(
            bucket.url(&key("a b/Obs+1 é 50%~x.ndjson")),
            "https://store/b/a%20b/Obs%2B1%20%C3%A9%2050%25~x.ndjson"
        );
    }

    fn s3_feed(extra: &str) -> FeedConfig {
        serde_yaml::from_str(&format!(
            "id: x\nname: X\nsource:\n  type: s3\n  bucket: b\n  anonymous: true\n{extra}format: ndjson\ntransform: t.py\n"
        ))
        .unwrap()
    }

    async fn shared(feed: &FeedConfig, seed: AmazonS3Builder) -> Result<String> {
        let source = Source::Object(object_source_from(feed, seed, None)?);
        Ok(source
            .share("a.ndjson", Duration::from_secs(60))
            .await?
            .expect("a store object has a URL"))
    }

    #[tokio::test]
    async fn effective_settings_come_from_the_seed_and_the_source_wins() {
        use AmazonS3ConfigKey::*;
        // The source's endpoint wins over an inherited one, and forces path style.
        let seed = AmazonS3Builder::new()
            .with_config(Endpoint, "https://inherited:9000")
            .with_config(VirtualHostedStyleRequest, "true");
        assert_eq!(
            shared(&s3_feed("  endpoint: https://store:9000\n"), seed)
                .await
                .unwrap(),
            "https://store:9000/b/a.ndjson"
        );
        // An inherited default region is the region in effect.
        let seed = AmazonS3Builder::new().with_config(DefaultRegion, "eu-west-2");
        assert_eq!(
            shared(&s3_feed(""), seed).await.unwrap(),
            "https://b.s3.eu-west-2.amazonaws.com/a.ndjson"
        );
        // An empty inherited region or endpoint cannot be unset: refused.
        let seed = AmazonS3Builder::new().with_config(Region, "");
        let err = shared(&s3_feed(""), seed).await.unwrap_err().to_string();
        assert!(err.contains("the region in effect is empty"), "{err}");
        let seed = AmazonS3Builder::new().with_config(Endpoint, "");
        let err = shared(&s3_feed(""), seed).await.unwrap_err().to_string();
        assert!(err.contains("the endpoint in effect is empty"), "{err}");
        // The source's own region replaces an empty inherited one.
        let seed = AmazonS3Builder::new().with_config(Region, "");
        assert_eq!(
            shared(&s3_feed("  region: us-east-1\n"), seed)
                .await
                .unwrap(),
            "https://b.s3.us-east-1.amazonaws.com/a.ndjson"
        );
    }

    #[test]
    fn an_error_answer_keeps_only_fhir_severities_and_codes() {
        let reason = |body: &str| error_issues(body.as_bytes(), &[]);
        assert_eq!(
            reason(
                r#"{"resourceType": "OperationOutcome", "text": {"div": "<div>s3cr3t</div>"}, "issue": [
                    {"severity": "error", "code": "login", "diagnostics": "token s3cr3t is not valid"},
                    {"severity": "s3cr3t", "code": "not-supported", "details": {"text": "s3cr3t"}},
                    {"severity": "s3cr3t", "code": "s3cr3t"}]}"#
            ),
            "error login; not-supported"
        );
        // At most 10 issues.
        let many = format!(
            r#"{{"resourceType": "OperationOutcome", "issue": [{}]}}"#,
            [r#"{"severity": "warning", "code": "too-costly"}"#; 12].join(",")
        );
        assert_eq!(reason(&many), ["warning too-costly"; 10].join("; "));
        // A source secret that happens to be a FHIR word is not repeated.
        let echoed = r#"{"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "timeout"}]}"#;
        assert_eq!(error_issues(echoed.as_bytes(), &["timeout"]), "error");
        assert_eq!(
            error_issues(echoed.as_bytes(), &["error", "timeout"]),
            format!("a body of {} bytes", echoed.len())
        );
        // An outcome too long to be one is not read.
        let long = format!(
            r#"{{"resourceType": "OperationOutcome", "issue": [{{"severity": "error", "code": "login", "diagnostics": "{}"}}]}}"#,
            "x".repeat(OUTCOME_MAX)
        );
        assert_eq!(reason(&long), format!("a body of {} bytes", long.len()));
        // Anything else, or an outcome with nothing FHIR defines, by its length.
        for body in [
            r#"{"resourceType": "Bundle", "issue": [{"severity": "error", "code": "login"}]}"#,
            r#"{"resourceType": "OperationOutcome", "issue": [{"diagnostics": "s3cr3t"}]}"#,
            "Bearer s3cr3t",
            "",
        ] {
            assert_eq!(reason(body), format!("a body of {} bytes", body.len()));
        }
    }
    #[test]
    fn instants_are_the_same_whatever_their_offset_or_fraction() {
        // A server may write one instant in several forms; the resources held
        // back at a cut are the newest instant's, however each is written.
        assert!(same_instant(
            "2026-10-01T10:00:00Z",
            "2026-10-01T10:00:00+00:00"
        ));
        assert!(same_instant(
            "2026-10-01T10:00:00Z",
            "2026-10-01T12:00:00.000+02:00"
        ));
        assert!(!same_instant(
            "2026-10-01T10:00:00Z",
            "2026-10-01T10:00:00.001Z"
        ));
        // Text that is not an instant is compared as text, as `later` does.
        assert!(same_instant("yesterday", "yesterday"));
        assert!(!same_instant("yesterday", "2026-10-01T10:00:00Z"));
    }
}
