use std::collections::HashSet;
use std::fs::File;
use std::io::{BufReader, Cursor, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::alerts::Alerter;
use crate::bulk::{self, BulkSubmitter, Poll};
use crate::config::{DeliveryMethod, FeedConfig, Format, SourceConfig, parse_duration};
use crate::db::{Admission, CheckFailure, Db, Delivery, NewFile, Rule, WorkItem, now_ms};
use crate::fhir::{self, DeliveryKey, EntryResult, FhirClient, SendError};
use crate::reader;
use crate::secrets::Secrets;
use crate::source::{Fetched, Incoming, Source, SpoolError, StreamedIncoming, Unshareable};
use crate::transform::{self, Outcome, Transformer};
use crate::worker::WorkerLimits;
use tempfile::NamedTempFile;
use tokio::sync::Notify;

mod manifest;

const TRANSFORM_CHUNK: usize = 200;
/// Records of a spooled NDJSON object held in memory at a time while it is admitted.
const ADMIT_CHUNK: usize = 1_000;
/// Records preflighted per batch on the passthrough bulk path.
const PREFLIGHT_CHUNK: usize = 5_000;
/// Records settled per page when a submission's receipts come back.
const SETTLE_PAGE: usize = 5_000;

/// Where the content of a fetched object is.
enum Body {
    Memory(Vec<u8>),
    /// On disk; the file goes when this is dropped.
    Spooled(NamedTempFile),
}

/// A handle on a spooled body, at its start. Cloned from the open file rather
/// than opened by path, so it reads on even if the name is gone.
fn rewound(spooled: &NamedTempFile) -> Result<File> {
    let mut file = spooled
        .as_file()
        .try_clone()
        .context("opening the spooled object")?;
    file.rewind().context("rewinding the spooled object")?;
    Ok(file)
}

/// Removes what a killed process left in a source's spool directory. The
/// directory itself stays, so a download starting in it cannot lose it.
fn clear_spool(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if let Err(e) = std::fs::remove_file(entry.path()) {
            tracing::warn!("cannot remove {}: {e}", entry.path().display());
        }
    }
}

/// What a zip is read from: the spooled file, or the bytes of a folder source.
trait ZipInput: Read + Seek + Send {}
impl<T: Read + Seek + Send> ZipInput for T {}

/// How many times `max_whole_object_mib` a zip may unpack to in all. Entries are
/// unpacked to disk one at a time and removed once admitted, so this bounds the
/// work a zip bomb can cause, not memory.
const ZIP_UNPACK_FACTOR: u64 = 64;

/// The files of a zip, without folders and macOS metadata, as (index, path,
/// size the zip declares).
fn zip_listing(
    archive: &mut zip::ZipArchive<Box<dyn ZipInput>>,
) -> Result<Vec<(usize, String, u64)>> {
    let mut out = Vec::new();
    for i in 0..archive.len() {
        let entry = archive.by_index(i)?;
        if entry.is_dir() {
            continue;
        }
        let path = entry.name()?.to_string();
        let base = path.rsplit('/').next().unwrap_or(&path);
        if base.starts_with('.') || path.starts_with("__MACOSX") {
            continue;
        }
        out.push((i, path, entry.size()));
    }
    Ok(out)
}

/// A zip entry unpacked to a file of its own in the spool.
struct Unpacked {
    file: NamedTempFile,
    sha: String,
    size: u64,
}

/// Unpacks one entry to a new file in `dir`, hashing it as it is written. The
/// size the zip declares is not trusted: `left`, what the zip may still unpack
/// to, bounds what is written.
fn unpack_entry(
    archive: &mut zip::ZipArchive<Box<dyn ZipInput>>,
    index: usize,
    dir: &Path,
    left: &mut u64,
    total: u64,
) -> Result<Unpacked> {
    use sha2::{Digest, Sha256};
    let mut entry = archive.by_index(index)?;
    let mut file = NamedTempFile::new_in(dir)
        .map_err(|e| anyhow::Error::new(SpoolError::new(dir, &e.to_string())))?;
    let mut hash = Sha256::new();
    let mut buf = vec![0u8; 64 << 10];
    let mut size = 0u64;
    let mut input = (&mut entry).take(left.saturating_add(1));
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        size += n as u64;
        if size > *left {
            return Err(ZipOverLimit(total).into());
        }
        hash.update(&buf[..n]);
        file.write_all(&buf[..n])
            .map_err(|e| anyhow::Error::new(SpoolError::new(dir, &e.to_string())))?;
    }
    file.flush()?;
    *left -= size;
    Ok(Unpacked {
        file,
        sha: hex::encode(hash.finalize()),
        size,
    })
}

/// A zip whose files unpack to more than `ZIP_UNPACK_FACTOR` times the source's
/// limit: refused for its size, so it is retried when the limit is raised.
#[derive(Debug)]
struct ZipOverLimit(u64);

impl std::fmt::Display for ZipOverLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "its files unpack to more than {} MiB, {ZIP_UNPACK_FACTOR} times max_whole_object_mib",
            self.0 >> 20
        )
    }
}

impl std::error::Error for ZipOverLimit {}

fn over_limit(limit: u64) -> String {
    format!(
        "more than {} MiB, the most read into memory as a whole (max_whole_object_mib)",
        limit >> 20
    )
}

/// Whether the text starts with a UTF-16 byte-order mark: it is decoded whole.
fn is_utf16(spooled: &NamedTempFile) -> Result<bool> {
    let mut start = Vec::with_capacity(2);
    rewound(spooled)?
        .take(2)
        .read_to_end(&mut start)
        .context("reading the spooled object")?;
    Ok(start == [0xFF, 0xFE] || start == [0xFE, 0xFF])
}

/// The copy of a zip entry HFS is handed when the entry's own bytes are not
/// readable by it (see `reader::handover_bytes`), next to the entry on disk. A
/// marked UTF-8 entry is copied without the mark; a UTF-16 one is decoded
/// whole, so only within `limit` (over it, the entry is refused anyway).
fn handover_copy(spooled: &NamedTempFile, size: u64, limit: u64) -> Result<Option<NamedTempFile>> {
    let mut start = Vec::with_capacity(3);
    rewound(spooled)?
        .take(3)
        .read_to_end(&mut start)
        .context("reading the unpacked entry")?;
    let marked_utf8 = start == [0xEF, 0xBB, 0xBF];
    if !marked_utf8 && (!is_utf16(spooled)? || size > limit) {
        return Ok(None);
    }
    let dir = spooled.path().parent().unwrap_or(Path::new("."));
    let failed = |e: std::io::Error| anyhow::Error::new(SpoolError::new(dir, &e.to_string()));
    let mut copy = NamedTempFile::new_in(dir).map_err(failed)?;
    let mut from = rewound(spooled)?;
    if marked_utf8 {
        from.seek(std::io::SeekFrom::Start(3)).map_err(failed)?;
        std::io::copy(&mut from, &mut copy).map_err(failed)?;
    } else {
        let mut bytes = Vec::with_capacity(size as usize);
        from.read_to_end(&mut bytes)
            .context("reading the unpacked entry")?;
        // Unreadable text has no records to hand over.
        let Some(text) = reader::handover_bytes(&bytes) else {
            return Ok(None);
        };
        copy.write_all(&text).map_err(failed)?;
    }
    copy.flush().map_err(failed)?;
    Ok(Some(copy))
}

/// Runs work that blocks for as long as a large file takes. On the engine's
/// runtime the thread's other tasks move elsewhere meanwhile.
fn blocking<T>(work: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::current().runtime_flavor() {
        RuntimeFlavor::MultiThread => tokio::task::block_in_place(work),
        _ => work(),
    }
}

/// A scan that failed: at which step, for the check it answers, and why, for the log.
struct ScanError(CheckFailure, anyhow::Error);

/// How a scan that did not fail ended.
enum Scanned {
    /// Every object was dealt with, or will be by a later pass.
    Whole,
    /// It stopped part way: the runner was stopped, or another instance took
    /// the source. Its checks are left to whoever holds the source.
    Stopped,
}

/// How the manager drives a running feed: `poke` makes it pass now, `stopped` ends it.
#[derive(Default)]
pub struct RunnerControl {
    pub poke: tokio::sync::Notify,
    pub stopped: AtomicBool,
}

/// Moves one feed's data through: source -> stored rows -> transform -> HFS.
/// Every row is in the database before its object leaves the source, so a crash or an
/// HFS outage never loses data, and every row keeps its object name and line number.
pub struct FeedRunner {
    pub feed: FeedConfig,
    /// The source as built from the definition, rebuilt when the current
    /// revision of its credential changes.
    source: std::sync::RwLock<Arc<Source>>,
    /// Where the source's credential comes from; `None` for runners over a
    /// given source, which never rebuild it.
    secrets: Option<Secrets>,
    /// The credential (id, revision) the source signs with, once loaded.
    loaded: std::sync::Mutex<Option<(String, u32)>>,
    /// Whether this runner raised a `credential` alert that is still open.
    credential_alert: AtomicBool,
    /// What a test runs at this runner's pause points.
    #[cfg(all(test, feature = "secrets-native"))]
    pause: Option<crate::AsyncPause>,
    db: Arc<Db>,
    fhir: Arc<FhirClient>,
    bulk: Option<BulkSubmitter>,
    /// The FHIR server's side of a `manifest` source's loads.
    manifest: Option<crate::manifest::Client>,
    transformer: Transformer,
    alerts: Arc<Alerter>,
    started_at: i64,
    /// Which engine instance this runner acts as, for the source's lease.
    instance: String,
    /// Where transformed submissions are written when the engine serves them.
    bulk_dir: PathBuf,
    /// `$bulk-submit` over the engine's transformed NDJSON, not the source objects.
    bulk_transformed: bool,
    /// Tag what this runner delivers with its source (`delivery.stamp_source`).
    stamp_source: bool,
    /// Whether this runner runs its passes under the source's lease
    /// (`pass`): its submission claims then need that lease still held.
    leased: std::sync::atomic::AtomicBool,
    /// How the manager drives this runner, once it runs: a halt is seen between records.
    control: std::sync::OnceLock<Arc<RunnerControl>>,
    /// The last record the transform could not finish now, as (id, revision,
    /// reason): its `record.attempt_failed` is written once, not on every pass.
    last_transient: std::sync::Mutex<Option<(i64, i64, String)>>,
}

/// This process's name among the instances sharing a store: `HIE_INSTANCE_ID`,
/// or the host, the process id and a random tail.
pub fn instance_id() -> &'static str {
    static ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        std::env::var("HIE_INSTANCE_ID")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| {
                use rand::Rng;
                let host = std::env::var("COMPUTERNAME")
                    .or_else(|_| std::env::var("HOSTNAME"))
                    .unwrap_or_else(|_| "hie".into());
                format!(
                    "{host}-{}-{:04x}",
                    std::process::id(),
                    rand::thread_rng().r#gen::<u16>()
                )
            })
    })
}

/// Which earlier file names count as the same as a file's (`Db::find_file_by_hash`).
type SameName = Box<dyn Fn(&str) -> bool>;

impl FeedRunner {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        feed: FeedConfig,
        db: Arc<Db>,
        fhir: Arc<FhirClient>,
        alerts: Arc<Alerter>,
        python: &str,
        runtime_dir: &Path,
        fhir_base_url: &str,
        public_url: &str,
    ) -> Result<Self> {
        let source = Source::from_config(&feed)?.with_db(db.clone());
        Ok(Self::with_source(
            feed,
            source,
            db,
            fhir,
            alerts,
            python,
            runtime_dir,
            fhir_base_url,
            public_url,
        ))
    }

    /// Builds a runner over a given source, for tests and for sources that are
    /// not configured from a file.
    #[allow(clippy::too_many_arguments)]
    pub fn with_source(
        feed: FeedConfig,
        source: Source,
        db: Arc<Db>,
        fhir: Arc<FhirClient>,
        alerts: Arc<Alerter>,
        python: &str,
        runtime_dir: &Path,
        fhir_base_url: &str,
        public_url: &str,
    ) -> Self {
        let transformer = Transformer::new(python, runtime_dir, &feed.transform);
        alerts.know_source(&feed.id, &feed.name);
        let feed_bulk_transformed = feed.bulk_transformed();
        let bulk = (feed.delivery.method == DeliveryMethod::BulkSubmit && !feed.is_manifest())
            .then(|| {
                BulkSubmitter::new(fhir_base_url, public_url)
                    .with_credentials(fhir.credentials().clone())
                    .with_destination(fhir.destination().clone())
            });
        let manifest = feed.is_manifest().then(|| {
            crate::manifest::Client::new(fhir_base_url, public_url, fhir.credentials().clone())
                .with_destination(fhir.destination().clone())
        });
        Self {
            feed,
            source: std::sync::RwLock::new(Arc::new(source)),
            secrets: None,
            loaded: std::sync::Mutex::new(None),
            credential_alert: AtomicBool::new(false),
            #[cfg(all(test, feature = "secrets-native"))]
            pause: None,
            db,
            fhir,
            bulk,
            manifest,
            transformer,
            alerts,
            started_at: now_ms(),
            instance: instance_id().to_string(),
            bulk_dir: std::env::temp_dir().join("hie-bulk"),
            bulk_transformed: feed_bulk_transformed,
            stamp_source: false,
            leased: std::sync::atomic::AtomicBool::new(false),
            control: std::sync::OnceLock::new(),
            last_transient: std::sync::Mutex::new(None),
        }
    }

    /// The source this pass reads: the one built from the definition, or the
    /// rebuild for the credential's current revision.
    pub fn source(&self) -> Arc<Source> {
        self.source.read().expect("source lock").clone()
    }

    /// Reads the credential the definition names from `secrets`, rebuilding the
    /// source whenever its current revision changes.
    pub fn with_secrets(mut self, secrets: Secrets) -> Self {
        self.secrets = Some(secrets);
        self
    }

    #[cfg(all(test, feature = "secrets-native"))]
    pub(crate) fn with_pause(mut self, pause: Option<crate::AsyncPause>) -> Self {
        self.pause = pause;
        self
    }

    #[cfg(all(test, feature = "secrets-native"))]
    async fn pause_at(&self, name: &'static str) {
        if let Some(pause) = &self.pause {
            pause(name).await;
        }
    }

    /// When this runner started: the reference for silence until data arrives.
    pub fn started_at(&self) -> i64 {
        self.started_at
    }

    /// Runs the passes as this instance instead of the process-wide one; for
    /// tests that put two instances on one store.
    pub fn as_instance(mut self, id: &str) -> Self {
        self.instance = id.to_string();
        self
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// Where this runner writes the NDJSON of transformed submissions.
    pub fn with_bulk_dir(mut self, dir: &Path) -> Self {
        self.bulk_dir = dir.to_path_buf();
        self
    }

    /// The terminology server the transform may ask.
    pub fn with_terminology(mut self, url: Option<&str>) -> Self {
        self.transformer.set_terminology(url);
        self
    }

    /// The limits the transform's worker runs under.
    pub fn with_worker_limits(mut self, limits: WorkerLimits) -> Self {
        self.transformer.set_limits(limits);
        self
    }

    /// Tags every resource this runner delivers by REST or in a transformed
    /// submission with its source (`delivery.stamp_source` in `hie.yaml`).
    pub fn with_stamp_source(mut self, on: bool) -> Self {
        self.stamp_source = on;
        self
    }

    /// The resources of one record as they are sent: tagged copies when
    /// stamping is on, the stored ones, borrowed, otherwise.
    fn outgoing<'a>(
        &self,
        resources: Option<&'a Value>,
    ) -> Result<Vec<std::borrow::Cow<'a, Value>>, String> {
        use std::borrow::Cow;
        resources
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|r| {
                if self.stamp_source {
                    fhir::stamp_source(r, &self.feed.id).map(Cow::Owned)
                } else {
                    Ok(Cow::Borrowed(r))
                }
            })
            .collect()
    }

    fn halted(&self) -> bool {
        self.control
            .get()
            .is_some_and(|c| c.stopped.load(Ordering::Acquire))
    }

    /// How long a pass may hold the source before another instance may take it:
    /// a few polls, and never less than half a minute.
    fn lease_ttl_ms(&self) -> i64 {
        (self.feed.source.poll_interval().as_millis() as i64 * 3).max(30_000)
    }

    /// One pass as this instance: takes or renews the source's lease, then runs
    /// the pipeline unless the source is paused. `false` when another instance
    /// holds the source, in which case nothing ran.
    pub async fn pass(&self) -> Result<bool> {
        if !self
            .db
            .acquire_lease(&self.feed.id, &self.instance, self.lease_ttl_ms())?
        {
            tracing::debug!(feed = %self.feed.id, "held by another instance; standing by");
            return Ok(false);
        }
        self.leased
            .store(true, std::sync::atomic::Ordering::Release);
        if let Err(e) = self.source().start().await {
            tracing::error!(feed = %self.feed.id, "{e:#}");
            self.alerts.raise(
                Some(&self.feed.id),
                "listener",
                &format!("{}: {e:#}", self.feed.name),
            )?;
        }
        if self.db.is_paused(&self.feed.id)? {
            // A pause still in place once the waiting checks are read fails
            // them. Resumed meanwhile, they are left to the pass the resume
            // starts, which scans.
            let snapshot = self.pending_checks();
            if !snapshot.is_empty() && self.db.is_paused(&self.feed.id)? {
                self.answer_checks(&snapshot, Some(CheckFailure::Paused));
            }
        } else {
            self.ensure_credential().await;
            // Read here, after the credential, so the snapshot is taken just
            // before the scan; `tick_with` directly keeps this future shallow.
            let snapshot = self.pending_checks();
            // Paused while the credential was loaded: the checks read after
            // the pause fail, and the pass stops here.
            if !snapshot.is_empty() && self.db.is_paused(&self.feed.id)? {
                self.answer_checks(&snapshot, Some(CheckFailure::Paused));
                return Ok(true);
            }
            self.tick_with(&snapshot).await?;
        }
        Ok(true)
    }

    /// The source's checks waiting now, which the scan about to start answers;
    /// none for a runner that is being replaced or stopped, so its successor
    /// answers them. A store error is logged: the scan runs anyway. Public for
    /// tests that drive a scan by hand.
    pub fn pending_checks(&self) -> Vec<i64> {
        if self.halted() {
            return Vec::new();
        }
        let snapshot = self.db.pending_checks(&self.feed.id).unwrap_or_else(|e| {
            tracing::error!(feed = %self.feed.id, "reading the pending checks: {e:#}");
            Vec::new()
        });
        // Stopped while they were read: a check asked for after the replace
        // may be among them, and is the successor's to answer.
        if self.halted() {
            return Vec::new();
        }
        snapshot
    }

    /// Answers the checks of `snapshot`. A store error is logged: they stay
    /// pending, and the next scan answers them with every load since each was
    /// asked for, so nothing taken meanwhile is left out.
    fn answer_checks(&self, snapshot: &[i64], failure: Option<CheckFailure>) {
        if let Err(e) = self.db.answer_checks(&self.feed.id, snapshot, failure) {
            tracing::error!(feed = %self.feed.id, "answering checks {snapshot:?}: {e:#}");
        }
    }

    /// Whether the source can read its store: it names no credential, or it is
    /// a given source, or the credential's current revision is loaded.
    fn credential_ready(&self) -> bool {
        self.secrets.is_none()
            || self.feed.source.credential().is_none()
            || self.loaded.lock().expect("loaded lock").is_some()
    }

    /// Loads the current revision of the credential the definition names when it
    /// is not the one in use: registers the source for it first (so it cannot be
    /// deleted while used), then rebuilds the source with it. On any problem the
    /// source keeps what it had, a `credential` alert is open, and the next pass
    /// tries again; once loaded, the alert is cleared.
    pub(crate) async fn ensure_credential(&self) {
        let Some(secrets) = &self.secrets else {
            return;
        };
        let Some(reference) = self.feed.source.credential() else {
            return;
        };
        let store = match secrets.store() {
            Ok(store) => store,
            Err(e) => {
                secrets.recheck_once().await;
                let reason = secrets
                    .store()
                    .err()
                    .map_or_else(|| e.to_string(), |e| e.to_string());
                self.credential_problem(reference, &reason);
                return;
            }
        };
        let meta = match store.find(reference).await {
            Ok(Some(meta)) => meta,
            Ok(None) => {
                // Gone: nothing may sign with it any more.
                if self.loaded.lock().expect("loaded lock").take().is_some()
                    && let Ok(source) = Source::from_config(&self.feed)
                {
                    *self.source.write().expect("source lock") =
                        Arc::new(source.with_db(self.db.clone()));
                }
                self.credential_problem(
                    reference,
                    "does not exist; store it with POST /api/secrets",
                );
                return;
            }
            Err(e) => {
                self.credential_problem(reference, &e.to_string());
                return;
            }
        };
        let current = (meta.id.clone(), meta.revision);
        if self.loaded.lock().expect("loaded lock").as_ref() == Some(&current) {
            if self.credential_alert.swap(false, Ordering::AcqRel) {
                self.credential_loaded();
            }
            return;
        }
        pause_point!(await self, "runner:credential:before-hold");
        #[cfg(feature = "secrets-native")]
        if let Err(e) = self
            .db
            .secret_hold(&meta.id, &self.feed.id, secrets.owner())
        {
            // The source keeps what it had; nothing is released.
            self.credential_problem(reference, &e.to_string());
            return;
        }
        let revealed = match store.reveal(&meta.id).await {
            Ok(revealed) => revealed,
            Err(e) => {
                self.credential_problem(reference, &e.to_string());
                return;
            }
        };
        let source = match Source::from_config_with(&self.feed, Some(&revealed)) {
            Ok(source) => source.with_db(self.db.clone()),
            Err(e) => {
                self.credential_problem(reference, &format!("{e:#}"));
                return;
            }
        };
        *self.source.write().expect("source lock") = Arc::new(source);
        *self.loaded.lock().expect("loaded lock") =
            Some((revealed.meta.id.clone(), revealed.meta.revision));
        tracing::info!(
            feed = %self.feed.id,
            credential = %revealed.meta.name,
            revision = revealed.meta.revision,
            "using the credential's current revision"
        );
        self.credential_alert.store(false, Ordering::Release);
        self.credential_loaded();
    }

    /// Clears every open `credential` alert of the source, an earlier
    /// definition's included: the credential works.
    fn credential_loaded(&self) {
        let cleared = self
            .db
            .open_alert_ids(&self.feed.id, "credential")
            .and_then(|open| {
                open.into_iter().try_for_each(|id| {
                    self.alerts
                        .clear(id, &self.feed.id, "credential", "credential loaded")
                        .map(drop)
                })
            });
        if let Err(e) = cleared {
            tracing::error!(feed = %self.feed.id, "{e:#}");
        }
    }

    /// Logs why the credential cannot be used, and opens a `credential` alert
    /// unless one is open for the source.
    fn credential_problem(&self, reference: &str, message: &str) {
        let message = format!("{}: credential {reference}: {message}", self.feed.name);
        tracing::error!(feed = %self.feed.id, "{message}");
        // A runner stopped (its source deleted or replaced) raises nothing
        // more: its successor, if any, finds the same problem.
        if self.halted() {
            return;
        }
        // One an earlier definition of the id left open does not stand for
        // this one's: the delete that ended it clears it.
        let open = match self.db.open_alert_since_birth(&self.feed.id, "credential") {
            Ok(open) => open,
            Err(e) => {
                tracing::error!(feed = %self.feed.id, "{e:#}");
                return;
            }
        };
        if !open
            && let Err(e) = self
                .alerts
                .raise(Some(&self.feed.id), "credential", &message)
        {
            tracing::error!(feed = %self.feed.id, "{e:#}");
        }
        self.credential_alert.store(true, Ordering::Release);
    }

    /// The feed's loop: a pass every poll interval, or sooner when poked; nothing
    /// while the source is paused or held by another instance; until stopped.
    pub async fn run(self: Arc<Self>, control: Arc<RunnerControl>) {
        tracing::info!(feed = %self.feed.id, source = %self.feed.source.describe(), instance = %self.instance, "watching");
        let _ = self.control.set(control.clone());
        loop {
            if control.stopped.load(Ordering::Acquire) {
                // What listens has ended before the runner does, so the runner
                // replacing this one can bind its port.
                self.source().stop().await;
                self.transformer.close().await;
                if let Err(e) = self.db.release_lease(&self.feed.id, &self.instance) {
                    tracing::error!(feed = %self.feed.id, "{e:#}");
                }
                tracing::info!(feed = %self.feed.id, "stopped");
                return;
            }
            if let Err(e) = self.pass().await {
                tracing::error!(feed = %self.feed.id, "{e:#}");
            }
            tokio::select! {
                _ = tokio::time::sleep(self.feed.source.poll_interval()) => {}
                _ = control.poke.notified() => {}
            }
        }
    }

    /// One pass of the whole pipeline. Each step picks up whatever the previous
    /// passes left, so a step that fails is simply retried on the next pass.
    pub async fn tick(&self) -> Result<()> {
        let snapshot = self.pending_checks();
        self.tick_with(&snapshot).await
    }

    /// A pass that answers the checks of `snapshot`, taken before it started.
    /// Public for tests that drive a scan by hand.
    pub async fn tick_with(&self, snapshot: &[i64]) -> Result<()> {
        if self.feed.is_manifest() {
            return self.manifest_pass(snapshot).await;
        }
        // Without its credential loaded, a source cannot read its store: nothing
        // is listed and nothing is handed over this pass, but what is open is
        // still polled and settled.
        let ready = self.credential_ready();
        // A source that cannot be read this pass must not hold back what is
        // already in the store: the rest of the pass runs, the scan is retried next.
        // The checks are answered by the scan, before anything is delivered.
        if ready {
            match self.scan().await {
                Ok(Scanned::Whole) => self.answer_checks(snapshot, None),
                // Left to whoever holds the source now.
                Ok(Scanned::Stopped) => {}
                Err(ScanError(failure, e)) => {
                    tracing::error!(feed = %self.feed.id, "scan failed, will retry next pass: {e:#}");
                    self.answer_checks(snapshot, Some(failure));
                }
            }
        } else {
            self.answer_checks(snapshot, Some(CheckFailure::CredentialNotLoaded));
        }
        if self.bulk.is_some() {
            if self.bulk_transformed {
                self.transform_received(None).await?;
            } else {
                self.preflight_received()?;
            }
            // A submission that cannot be opened this pass must not hold back the
            // ones already open: they are polled anyway.
            if ready && let Err(e) = self.submit_pending().await {
                let reason = bulk::safe_reason(&format!("{e:#}"));
                tracing::error!(feed = %self.feed.id, "opening submissions failed, will retry next pass: {reason}");
            }
            self.poll_submissions().await?;
        } else {
            self.transform_and_deliver().await?;
        }
        self.finish()?;
        self.check_silence()?;
        Ok(())
    }

    async fn scan(&self) -> Result<Scanned, ScanError> {
        use CheckFailure::*;
        let source = self.source();
        let read_only = source.is_read_only();
        let (listed, notifications) = source
            .list_meta()
            .await
            .map_err(|e| ScanError(Listing, e))?;
        let leased = self.leased.load(Ordering::Acquire);
        // What an earlier run left half admitted is taken again from the start.
        let discarded = self
            .db
            .discard_unfinished(&self.feed.id)
            .map_err(|e| ScanError(Listing, e))?;
        if discarded > 0 {
            tracing::warn!(feed = %self.feed.id, files = discarded, "files left half admitted were discarded");
        }
        // The objects this pass dealt with: taken, already taken, or gone.
        let mut done = HashSet::new();
        // The first object this pass could not fetch.
        let mut unfetched = None;
        // The first one whose body could not be written to disk.
        let mut unspooled = None;
        // The smallest size, known from the listing, of an object that could
        // not be written to disk: one at least as large is not tried again.
        let mut too_large: Option<u64> = None;
        // Whether every object listed was taken, already taken, gone, or not
        // written to disk (the pass then fails), and whether the pass stopped
        // because the runner was stopped or the source taken.
        let mut whole = true;
        let mut stopped = false;
        // Object bodies wait on disk, not in memory, while they are taken.
        let spool = self.bulk_dir.join("spool").join(&self.feed.id);
        clear_spool(&spool);
        for (key, name, size) in listed {
            // A runner stopped meanwhile (its source deleted or replaced)
            // takes nothing more: its successor, if any, does.
            if self.halted() {
                tracing::info!(feed = %self.feed.id, "stopped during the scan; the rest is left to its successor");
                stopped = true;
                break;
            }
            // Its message, if any, stays in the queue, and the pass still fails.
            if size > 0 && too_large.is_some_and(|failed| size >= failed) {
                tracing::debug!(feed = %self.feed.id, key, "object not tried: one as large could not be written to disk this pass");
                continue;
            }
            // Someone else's bucket keeps what we took: known by name and size,
            // it is not downloaded again just to recognise its hash.
            if read_only
                && size > 0
                && self
                    .db
                    .has_file(&self.feed.id, &name, size)
                    .map_err(|e| ScanError(Taking, e))?
            {
                done.insert(key);
                continue;
            }
            // Refused for its size under a limit this large, it stays where it
            // is and is not downloaded again; a raised limit takes it.
            if let Some(mib) = self.whole_limit_mib().filter(|_| size > 0) {
                let known = self
                    .db
                    .refused_for_size(&self.feed.id, &name, size, mib)
                    .map_err(|e| ScanError(Taking, e))?;
                if !known && self.refused_by_listing(&name, size, mib) {
                    self.refuse_by_listing(&name, size, mib)
                        .map_err(|e| ScanError(Taking, e))?;
                }
                if known || self.refused_by_listing(&name, size, mib) {
                    done.insert(key);
                    continue;
                }
            }
            // Under the lease, it is renewed before each download: a pass over
            // large objects outlives it, and another instance would take the
            // source and download the same ones. One that took it stops here.
            if leased
                && !self
                    .db
                    .acquire_lease(&self.feed.id, &self.instance, self.lease_ttl_ms())
                    .map_err(|e| ScanError(Taking, e))?
            {
                tracing::info!(feed = %self.feed.id, "another instance took the source during the scan; the rest is left to it");
                stopped = true;
                break;
            }
            // Passthrough NDJSON on `$bulk-submit` streams directly from disk
            // or an unlinked spool file with inline preflight, keeping peak
            // memory bounded even on multi-gigabyte objects.
            if self.bulk.is_some()
                && !self.bulk_transformed
                && !name.to_ascii_lowercase().ends_with(".zip")
                && self.feed.format.reader_for(&name) == Some(Format::Ndjson)
            {
                match source.fetch_streamed(&key, &spool).await {
                    Ok(Some(streamed)) => {
                        self.ingest_streamed_ndjson(streamed)
                            .await
                            .map_err(|e| ScanError(Taking, e))?;
                        done.insert(key);
                        continue;
                    }
                    Ok(None) => {}
                    Err(e) if is_not_found(&e) => {
                        tracing::warn!(feed = %self.feed.id, key, "object no longer there, skipped");
                        done.insert(key);
                        continue;
                    }
                    Err(e) if e.downcast_ref::<SpoolError>().is_some() => {
                        tracing::warn!(feed = %self.feed.id, key, "object not taken, will retry: {e:#}");
                        unspooled.get_or_insert(e);
                        if size > 0 {
                            too_large = Some(too_large.map_or(size, |failed| failed.min(size)));
                        }
                        continue;
                    }
                    Err(e) if is_refused(&e) => {
                        tracing::warn!(feed = %self.feed.id, key, "object refused, will retry: {e:#}");
                        unfetched.get_or_insert(e);
                        whole = false;
                        continue;
                    }
                    Err(e) => {
                        unfetched.get_or_insert(e);
                        whole = false;
                        break;
                    }
                }
            }
            let fetched = match source.fetch_to(&key, &spool).await {
                Ok(fetched) => fetched,
                // The local disk, not the store: a smaller object may still
                // fit, so the pass goes on, and fails at the end.
                Err(e) if e.downcast_ref::<SpoolError>().is_some() => {
                    tracing::warn!(feed = %self.feed.id, key, "object not taken, will retry: {e:#}");
                    unspooled.get_or_insert(e);
                    if size > 0 {
                        too_large = Some(too_large.map_or(size, |failed| failed.min(size)));
                    }
                    continue;
                }
                // Announced, then gone before this pass reached it: nothing to take.
                Err(e) if is_not_found(&e) => {
                    tracing::warn!(feed = %self.feed.id, key, "object no longer there, skipped");
                    done.insert(key);
                    continue;
                }
                // An object the store refuses to hand over holds back no other:
                // the pass goes on, and fails at the end.
                Err(e) if is_refused(&e) => {
                    tracing::warn!(feed = %self.feed.id, key, "object refused, will retry: {e:#}");
                    unfetched.get_or_insert(e);
                    whole = false;
                    continue;
                }
                // Anything else (the store unreachable, slow, failing) would fail
                // every object after its retries: the pass stops here.
                Err(e) => {
                    unfetched.get_or_insert(e);
                    whole = false;
                    break;
                }
            };
            self.ingest(fetched)
                .await
                .map_err(|e| ScanError(Taking, e))?;
            done.insert(key);
        }
        // A message is deleted only once every object it announced was dealt with;
        // any message left in the queue (that of an object this pass could not
        // fetch, every message of a pass that failed before this) comes back.
        let settled = source.settle_notifications(&notifications, &done).await;
        // Only a listing of the whole bucket, every object in it dealt with,
        // shows that no object waits for the disk any more (taken, or gone).
        // A pass that reads the queue sees only what it announced: the
        // message of the object that did not fit is invisible meanwhile. With
        // a queue, the alert therefore clears at the next full listing
        // (`relist_seconds`).
        let cleared =
            matches!(*source, Source::Object(_)) && notifications.listed() && whole && !stopped;
        self.spool_state(unspooled.as_ref(), cleared)
            .map_err(|e| ScanError(Taking, e))?;
        if stopped {
            for e in [unspooled, unfetched].into_iter().flatten() {
                tracing::warn!(feed = %self.feed.id, "before the scan stopped: {e:#}");
            }
            if let Err(settling) = settled {
                tracing::error!(feed = %self.feed.id, "acknowledging notifications failed: {settling:#}");
            }
            return Ok(Scanned::Stopped);
        }
        if let Some(e) = unspooled {
            if let Err(settling) = settled {
                tracing::error!(feed = %self.feed.id, "acknowledging notifications failed: {settling:#}");
            }
            return Err(ScanError(Taking, e));
        }
        if let Some(e) = unfetched {
            if let Err(settling) = settled {
                tracing::error!(feed = %self.feed.id, "acknowledging notifications failed: {settling:#}");
            }
            return Err(ScanError(Fetching, e));
        }
        settled
            .map(|()| Scanned::Whole)
            .map_err(|e| ScanError(Notifications, e))
    }

    /// Opens a `spool` alert when a pass could not write an object to disk, and
    /// clears it once a pass with no such failure has `cleared` it: it listed
    /// the whole bucket and dealt with every object in it.
    fn spool_state(&self, failure: Option<&anyhow::Error>, cleared: bool) -> Result<()> {
        let feed = &self.feed.id;
        match failure {
            Some(e) => {
                if !self.halted() && !self.db.open_alert_since_birth(feed, "spool")? {
                    let message = format!("{}: {e:#}", self.feed.name);
                    self.alerts.raise(Some(feed), "spool", &message)?;
                }
            }
            None if cleared => {
                for id in self.db.open_alert_ids(feed, "spool")? {
                    let reason = format!(
                        "{}: no object is waiting to be written to disk",
                        self.feed.name
                    );
                    self.alerts.clear(id, feed, "spool", &reason)?;
                }
            }
            None => {}
        }
        Ok(())
    }

    /// The most of an object of this source that is read into memory as a whole.
    /// Only object stores have a limit.
    fn whole_limit(&self) -> u64 {
        match &self.feed.source {
            SourceConfig::S3 {
                max_whole_object_mib,
                ..
            } => max_whole_object_mib.saturating_mul(1 << 20),
            _ => u64::MAX,
        }
    }

    /// The source's limit in MiB, `None` where there is none (`whole_limit`).
    fn whole_limit_mib(&self) -> Option<u64> {
        match &self.feed.source {
            SourceConfig::S3 {
                max_whole_object_mib,
                ..
            } => Some(*max_whole_object_mib),
            _ => None,
        }
    }

    /// Whether an object of this name and size, as the listing gives it, is
    /// certain to be refused for its size without being downloaded: it is read
    /// whole whatever it holds. UTF-8 NDJSON streams and a zip is measured by
    /// what it unpacks to, so neither can be told from the listing.
    fn refused_by_listing(&self, name: &str, size: u64, mib: u64) -> bool {
        size > mib.saturating_mul(1 << 20)
            && !name.to_ascii_lowercase().ends_with(".zip")
            && self
                .feed
                .format
                .reader_for(name)
                .is_some_and(|f| f != Format::Ndjson)
    }

    /// Records an object refused for its size, from its listing alone: it is
    /// left where it is, and not looked at again until the limit is raised.
    fn refuse_by_listing(&self, name: &str, size: u64, mib: u64) -> Result<()> {
        let sha = reader::sha256_hex(format!("refused:{name}:{size}").as_bytes());
        let file = NewFile {
            feed: &self.feed.id,
            source_name: &self.feed.name,
            name,
            sha: &sha,
            size,
            source_key: None,
            origin: None,
        };
        let why = anyhow::anyhow!("the object is {}", over_limit(mib << 20));
        if let (Admission::Admitted(id), _) = self.admit(&file, Err(why))? {
            self.db.mark_refused(id, mib)?;
        }
        Ok(())
    }

    /// Transforms and delivers at the same time: HFS takes each transformed
    /// batch while Python works on the next, instead of after the whole file.
    async fn transform_and_deliver(&self) -> Result<()> {
        let progress = Notify::new();
        let done = AtomicBool::new(false);
        let transform = async {
            let result = self.transform_received(Some(&progress)).await;
            done.store(true, Ordering::SeqCst);
            progress.notify_one();
            result
        };
        let deliver = async {
            loop {
                self.deliver_due().await?;
                if done.load(Ordering::SeqCst) {
                    return self.deliver_due().await;
                }
                progress.notified().await;
            }
        };
        let (transformed, delivered) = tokio::join!(transform, deliver);
        transformed?;
        delivered
    }

    async fn ingest(&self, fetched: Fetched) -> Result<()> {
        let feed = &self.feed.id;
        let (key, name, sha, size, body) = match fetched {
            Fetched::Memory(Incoming { key, name, bytes }) => {
                let sha = reader::sha256_hex(&bytes);
                let size = bytes.len() as u64;
                (key, name, sha, size, Body::Memory(bytes))
            }
            Fetched::Spooled(o) => (o.key, o.name, o.sha, o.size, Body::Spooled(o.file)),
        };
        let found = self
            .db
            .find_file_by_hash(feed, &sha, self.same_reader(&name).as_deref())?;
        if let Some(original) = found {
            return self.duplicate(&key, &name, &sha, size, original).await;
        }

        if name.to_ascii_lowercase().ends_with(".zip") {
            return self.unpack(&key, &name, &sha, size, body).await;
        }

        // On the bulk path the object stays at its source until HFS has read it.
        let keep = self.bulk.is_some() && !self.bulk_transformed;
        let origin = if matches!(*self.source(), Source::Object(_)) {
            "store"
        } else {
            "local"
        };
        let file = NewFile {
            feed,
            source_name: &self.feed.name,
            name: &name,
            sha: &sha,
            size,
            source_key: keep.then_some(key.as_str()),
            origin: keep.then_some(origin),
        };
        let (admission, readable) = match body {
            Body::Memory(bytes) => self.admit(&file, self.read(&name, &bytes))?,
            Body::Spooled(spooled) => blocking(|| self.admit_spooled(&file, &spooled))?,
        };
        let file_id = match admission {
            Admission::Admitted(id) => id,
            // Taken meanwhile, by an instance that held the source before.
            Admission::AlreadyTaken(original) => {
                return self.duplicate(&key, &name, &sha, size, original).await;
            }
        };
        if keep && readable {
            return Ok(());
        }
        // Refused for its size: it stays at its source, to be taken when the
        // limit is raised.
        if !readable && self.db.refused_over(file_id)?.is_some() {
            return Ok(());
        }
        let archived = self
            .source()
            .acknowledge(&key, &format!("{file_id}-{name}"))
            .await?;
        self.db.mark_file_archived(file_id, &archived)
    }

    /// Streams a passthrough NDJSON file straight into the store with inline
    /// `$bulk-submit` preflight so valid rows land as `pending` with
    /// `resource_ref` in a single pass and invalid rows keep identical errors
    /// and events.
    async fn ingest_streamed_ndjson(&self, streamed: StreamedIncoming) -> Result<()> {
        let feed = &self.feed.id;
        let StreamedIncoming {
            key,
            name,
            sha256: sha,
            size,
            encoding,
            mut file,
            verify_hash_on_read,
        } = streamed;
        let found = self
            .db
            .find_file_by_hash(feed, &sha, self.same_reader(&name).as_deref())?;
        if let Some(original) = found {
            return self.duplicate(&key, &name, &sha, size, original).await;
        }
        let origin = if matches!(*self.source(), Source::Object(_)) {
            "store"
        } else {
            "local"
        };
        let new_file = NewFile {
            feed,
            source_name: &self.feed.name,
            name: &name,
            sha: &sha,
            size,
            source_key: Some(key.as_str()),
            origin: Some(origin),
        };
        // UTF-16 is decoded whole, so the source's limit applies to it: over it
        // the object stays where it is until the limit is raised.
        let limit = self.whole_limit();
        if matches!(
            encoding,
            Ok(reader::StreamedEncoding::Utf16Le | reader::StreamedEncoding::Utf16Be)
        ) && size > limit
        {
            let why = anyhow::anyhow!("the object is {}", over_limit(limit));
            let (admission, _) = self.admit(&new_file, Err(why))?;
            match (admission, self.whole_limit_mib()) {
                (Admission::Admitted(id), Some(mib)) => self.db.mark_refused(id, mib)?,
                (Admission::AlreadyTaken(original), _) => {
                    return self.duplicate(&key, &name, &sha, size, original).await;
                }
                _ => {}
            }
            return Ok(());
        }
        // Under the lease, each chunk of the admission renews it.
        let fence = self.fence();
        // HFS reads each line of what it is handed as UTF-8 and keeps a
        // byte-order mark in the first line: a marked or UTF-16 file is read
        // as it is, and handed over as a copy in UTF-8 without the mark.
        let mut staged: Option<PathBuf> = None;
        let (admission, readable) = match encoding {
            Ok(reader::StreamedEncoding::Utf8 { skip_bom: false }) => {
                let (admission, count) = self.db.admit_file_passthrough_chunked(
                    &new_file,
                    self.same_reader(&name).as_deref(),
                    fence,
                    |emit| {
                        if verify_hash_on_read {
                            let hashing = reader::HashingReader::new(file);
                            let mut buffered = BufReader::with_capacity(64 * 1024, hashing);
                            let count = reader::stream_passthrough_ndjson(&mut buffered, emit)?;
                            let (pass2_sha, pass2_size) = buffered.into_inner().finish();
                            if pass2_size != size || pass2_sha != sha {
                                anyhow::bail!("file changed while reading: {name}");
                            }
                            Ok(count)
                        } else {
                            let mut buffered = BufReader::with_capacity(64 * 1024, file);
                            reader::stream_passthrough_ndjson(&mut buffered, emit)
                        }
                    },
                )?;
                if let Admission::Admitted(_) = admission {
                    tracing::info!(feed, file = %name, records = count, "received");
                }
                (admission, true)
            }
            Ok(reader::StreamedEncoding::Utf8 { skip_bom: true }) => {
                // The copy is written as the file is read again, and checked
                // against what the first read hashed.
                let copy = self.stage_handover(&sha, |out| {
                    let mut hashing = reader::HashingReader::new(&mut file);
                    let mut bom = [0u8; 3];
                    if hashing.read_exact(&mut bom).is_err() || bom != [0xEF, 0xBB, 0xBF] {
                        anyhow::bail!("file changed while reading: {name}");
                    }
                    std::io::copy(&mut hashing, out)?;
                    let (pass2_sha, pass2_size) = hashing.finish();
                    if pass2_size != size || pass2_sha != sha {
                        anyhow::bail!("file changed while reading: {name}");
                    }
                    Ok(())
                })?;
                let key = copy.to_string_lossy().into_owned();
                staged = Some(copy.clone());
                let admitted = self.db.admit_file_passthrough_chunked(
                    &NewFile {
                        source_key: Some(&key),
                        origin: Some("staged"),
                        ..new_file
                    },
                    self.same_reader(&name).as_deref(),
                    fence,
                    |emit| {
                        let f = std::fs::File::open(&copy)
                            .with_context(|| format!("reading {}", copy.display()))?;
                        reader::stream_passthrough_ndjson(
                            BufReader::with_capacity(64 * 1024, f),
                            emit,
                        )
                    },
                );
                let (admission, count) = self.unstage_on_error(admitted, &staged)?;
                if let Admission::Admitted(_) = admission {
                    tracing::info!(feed, file = %name, records = count, "received");
                }
                (admission, true)
            }
            Ok(reader::StreamedEncoding::Utf16Le | reader::StreamedEncoding::Utf16Be) => {
                let mut bytes = Vec::with_capacity(size as usize);
                file.read_to_end(&mut bytes)?;
                if verify_hash_on_read
                    && (bytes.len() as u64 != size || reader::sha256_hex(&bytes) != sha)
                {
                    anyhow::bail!("file changed while reading: {name}");
                }
                match reader::decode_text(&bytes) {
                    Ok(text) => {
                        drop(bytes);
                        let copy = self.stage_handover(&sha, |out| {
                            std::io::Write::write_all(out, text.as_bytes())?;
                            Ok(())
                        })?;
                        let key = copy.to_string_lossy().into_owned();
                        staged = Some(copy);
                        let admitted = self.db.admit_file_passthrough_chunked(
                            &NewFile {
                                source_key: Some(&key),
                                origin: Some("staged"),
                                ..new_file
                            },
                            self.same_reader(&name).as_deref(),
                            fence,
                            |emit| {
                                reader::stream_passthrough_ndjson(
                                    Cursor::new(text.as_bytes()),
                                    emit,
                                )
                            },
                        );
                        let (admission, count) = self.unstage_on_error(admitted, &staged)?;
                        if let Admission::Admitted(_) = admission {
                            tracing::info!(feed, file = %name, records = count, "received");
                        }
                        (admission, true)
                    }
                    Err(e) => self.admit(&new_file, Err(e))?,
                }
            }
            Err(err_msg) => self.admit(&new_file, Err(anyhow::anyhow!(err_msg)))?,
        };
        let file_id = match admission {
            Admission::Admitted(id) => id,
            Admission::AlreadyTaken(original) => {
                if let Some(copy) = &staged {
                    Self::remove_staged(copy);
                }
                return self.duplicate(&key, &name, &sha, size, original).await;
            }
        };
        if staged.is_some() {
            // HFS reads the copy, which goes once the receipts are in: the
            // file itself is archived now, as a zip is once unpacked.
            let archived = self
                .source()
                .acknowledge(&key, &format!("{file_id}-{name}"))
                .await?;
            tracing::info!(feed, file = %name, archived = %archived, "handed over as a UTF-8 copy without a byte-order mark");
            return Ok(());
        }
        if readable {
            return Ok(());
        }
        let archived = self
            .source()
            .acknowledge(&key, &format!("{file_id}-{name}"))
            .await?;
        self.db.mark_file_archived(file_id, &archived)
    }

    /// Writes the copy of a file HFS is handed instead of the file itself
    /// (see `reader::handover_bytes`) under the bulk directory, where the
    /// engine serves it and removes it once the receipts are in. Each copy
    /// has a name of its own, so two runners never share one.
    fn stage_handover(
        &self,
        sha: &str,
        write: impl FnOnce(&mut std::fs::File) -> Result<()>,
    ) -> Result<PathBuf> {
        let dir = self.bulk_dir.join("handover");
        std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        let path = dir.join(format!("{sha}-{}.ndjson", bulk::token()));
        let mut out =
            std::fs::File::create(&path).with_context(|| format!("writing {}", path.display()))?;
        let written = write(&mut out).and_then(|()| {
            out.sync_all()
                .with_context(|| format!("writing {}", path.display()))
        });
        if let Err(e) = written {
            Self::remove_staged(&path);
            return Err(e);
        }
        Ok(path)
    }

    /// An admission that failed leaves no copy behind.
    fn unstage_on_error<T>(&self, admitted: Result<T>, staged: &Option<PathBuf>) -> Result<T> {
        if admitted.is_err()
            && let Some(copy) = staged
        {
            Self::remove_staged(copy);
        }
        admitted
    }

    /// Removes a copy the engine staged under its bulk directory, and the
    /// directory with its last copy.
    fn remove_staged(path: &Path) {
        if let Err(e) = std::fs::remove_file(path) {
            tracing::warn!("cannot remove {}: {e}", path.display());
        } else if let Some(dir) = path.parent() {
            let _ = std::fs::remove_dir(dir);
        }
    }

    /// A file whose content was already taken, as `original`.
    async fn duplicate(
        &self,
        key: &str,
        name: &str,
        sha: &str,
        size: u64,
        original: i64,
    ) -> Result<()> {
        let feed = &self.feed.id;
        if self.source().is_read_only() {
            // Someone else's bucket: the object stays, and was already taken.
            return Ok(());
        }
        if self.bulk.is_some() && self.db.file_source(original)?.is_some() {
            // The same object, still waiting for HFS to fetch it: leave it alone.
            return Ok(());
        }
        let id = self
            .db
            .insert_duplicate(feed, &self.feed.name, name, sha, size, original)?;
        tracing::info!(feed, file = %name, duplicate_of = original, "same content already received; not reprocessed");
        let archived = self
            .source()
            .acknowledge(key, &format!("{id}-{name}"))
            .await?;
        self.db.mark_file_archived(id, &archived)
    }

    /// Reads a file or zip entry with the reader its name picks: `None` for a
    /// bulk export manifest in a `fhir` source, which holds no resources.
    fn read(&self, name: &str, bytes: &[u8]) -> Result<Option<Vec<reader::SourceRecord>>> {
        match self.feed.format.reader_for(name) {
            None => anyhow::bail!("not an NDJSON (.ndjson, .jsonl) or JSON (.json) file"),
            Some(Format::FhirBundle) if self.feed.format == Format::Fhir => {
                reader::read_fhir_json(bytes)
            }
            Some(format) => reader::read(format, bytes).map(Some),
        }
    }

    /// In a `fhir` source the name picks the reader, so content taken before
    /// counts only under a name read the same way: renaming a file is how one
    /// read wrongly is sent again.
    fn same_reader(&self, name: &str) -> Option<SameName> {
        if self.feed.format != Format::Fhir {
            return None;
        }
        let kind = |name: &str| {
            let zip = name.to_ascii_lowercase().ends_with(".zip");
            (zip, Format::Fhir.reader_for(name).filter(|_| !zip))
        };
        let this = kind(name);
        Some(Box::new(move |other| kind(other) == this))
    }

    /// Records a file and the records read from it into the store, in one
    /// transaction (`Db::admit_file`). Returns what was done with it, and `false`
    /// when it could not be read.
    fn admit(
        &self,
        file: &NewFile,
        read: Result<Option<Vec<reader::SourceRecord>>>,
    ) -> Result<(Admission, bool)> {
        let feed = &self.feed.id;
        let name = file.name;
        let same = self.same_reader(name);
        match read {
            Ok(records) => {
                let manifest = records.is_none();
                let rows: Vec<_> = records
                    .unwrap_or_default()
                    .into_iter()
                    .map(|r| (r.line, r.raw, r.parse_error))
                    .collect();
                let admission = self.db.admit_file(file, Ok(&rows), same.as_deref())?;
                if let Admission::Admitted(_) = admission {
                    if manifest {
                        tracing::info!(feed, file = %name, "received a bulk export manifest: no resources to read");
                    } else {
                        tracing::info!(feed, file = %name, records = rows.len(), "received");
                    }
                }
                Ok((admission, true))
            }
            Err(e) => {
                let admission =
                    self.db
                        .admit_file(file, Err(&format!("{e:#}")), same.as_deref())?;
                if let Admission::Admitted(_) = admission {
                    self.alert_unreadable(name, &format!("{e:#}"))?;
                }
                Ok((admission, false))
            }
        }
    }

    /// `admit` for an object on disk: NDJSON is streamed, anything else is read
    /// whole, within the source's limit.
    fn admit_spooled(&self, file: &NewFile, spooled: &NamedTempFile) -> Result<(Admission, bool)> {
        let reader = self.feed.format.reader_for(file.name);
        if reader == Some(Format::Ndjson) && !is_utf16(spooled)? {
            return self.admit_ndjson(file, BufReader::new(rewound(spooled)?));
        }
        // A name no reader takes is refused by `read` whatever it holds.
        if reader.is_none() {
            return self.admit(file, self.read(file.name, &[]));
        }
        let limit = self.whole_limit();
        if file.size > limit {
            let why = anyhow::anyhow!("the object is {}", over_limit(limit));
            let (admission, readable) = self.admit(file, Err(why))?;
            if let (Admission::Admitted(id), Some(mib)) = (admission, self.whole_limit_mib()) {
                self.db.mark_refused(id, mib)?;
            }
            return Ok((admission, readable));
        }
        let mut bytes = Vec::with_capacity(file.size as usize);
        rewound(spooled)?
            .read_to_end(&mut bytes)
            .context("reading the spooled object")?;
        self.admit(file, self.read(file.name, &bytes))
    }

    /// What an admission by chunks renews, under the lease: an admission of a
    /// large object outlives it, and one that lost the source stops.
    fn fence(&self) -> Option<crate::db::Fence<'_>> {
        self.leased
            .load(Ordering::Acquire)
            .then(|| crate::db::Fence {
                owner: &self.instance,
                ttl_ms: self.lease_ttl_ms(),
            })
    }

    /// Like `admit`, for NDJSON read from a stream: the records go into the
    /// store a chunk at a time, so memory does not grow with the file.
    fn admit_ndjson(
        &self,
        file: &NewFile,
        body: impl std::io::BufRead,
    ) -> Result<(Admission, bool)> {
        let feed = &self.feed.id;
        let name = file.name;
        let same = self.same_reader(name);
        let mut chunks = reader::NdjsonChunks::new(body)
            .handed_over(self.bulk.is_some() && !self.bulk_transformed);
        let mut records = 0usize;
        let fence = self.fence();
        let (admission, unreadable) = self.db.admit_chunked(
            file,
            &mut || {
                let chunk = chunks
                    .next_chunk(ADMIT_CHUNK)
                    .map_err(|e| format!("{e:#}"))?;
                Ok(chunk.map(|chunk| {
                    records += chunk.len();
                    chunk
                        .into_iter()
                        .map(|r| (r.line, r.raw, r.parse_error))
                        .collect()
                }))
            },
            same.as_deref(),
            fence,
        )?;
        if let Admission::Admitted(_) = admission {
            match &unreadable {
                None => tracing::info!(feed, file = %name, records, "received"),
                Some(why) => self.alert_unreadable(name, why)?,
            }
        }
        Ok((admission, unreadable.is_none()))
    }

    fn alert_unreadable(&self, name: &str, why: &str) -> Result<()> {
        self.alerts.raise(
            Some(&self.feed.id),
            "unreadable_file",
            &format!("{}: cannot read {name}: {why}", self.feed.name),
        )?;
        Ok(())
    }

    /// A zip is a drop of several files: every entry whose extension fits the
    /// source's format becomes a load of its own, named `drop.zip!/entry`; the
    /// zip is recorded as `unpacked` (so it is not read twice) and archived. In
    /// a `fhir` source a bulk export manifest is skipped like any other entry.
    async fn unpack(&self, key: &str, name: &str, sha: &str, size: u64, body: Body) -> Result<()> {
        let feed = &self.feed.id;
        // Opened first: a spool that cannot be read leaves no container behind.
        let input: Box<dyn ZipInput> = match &body {
            Body::Memory(bytes) => Box::new(std::io::Cursor::new(bytes.clone())),
            Body::Spooled(file) => Box::new(BufReader::new(rewound(file)?)),
        };
        let container = self
            .db
            .insert_container(feed, &self.feed.name, name, sha, size)?;
        let wanted = match self.feed.format {
            Format::Csv => &["csv"][..],
            Format::Ndjson => &["ndjson", "jsonl"][..],
            Format::FhirBundle => &["json"][..],
            Format::Hl7v2 => &["hl7", "txt"][..],
            // By its reader, below.
            Format::Fhir => &[][..],
        };
        // Each entry is unpacked to a file of its own, one at a time, and the
        // file goes once the entry is admitted. The limit is on each entry read
        // whole (`admit_spooled`); a zip may unpack to a multiple of it in all.
        let limit = self.whole_limit();
        let total = limit.saturating_mul(ZIP_UNPACK_FACTOR);
        let dir = self.bulk_dir.join("spool").join(feed);
        let listed = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut archive = zip::ZipArchive::new(input)?;
            let listing = zip_listing(&mut archive)?;
            Ok((archive, listing))
        })
        .await?
        .and_then(|(archive, listing)| {
            // The declared sizes are not trusted, but a zip declaring too much
            // is refused before anything is unpacked.
            let declared = listing.iter().fold(0u64, |n, e| n.saturating_add(e.2));
            if declared > total {
                return Err(ZipOverLimit(total).into());
            }
            std::fs::create_dir_all(&dir)
                .map_err(|e| anyhow::Error::new(SpoolError::new(&dir, &e.to_string())))?;
            Ok((archive, listing))
        });
        let (mut archive, listing) = match listed {
            Ok(ok) => ok,
            Err(e) => return self.zip_failed(key, name, container, e).await,
        };
        let mut left = total;
        let mut refused = false;
        let mut taken = 0;
        let mut stage_count = 0usize;
        for (index, path, _) in listing {
            let extension = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
            let reader = self.feed.format.reader_for(&path);
            let fits = match self.feed.format {
                Format::Fhir => reader.is_some(),
                _ => wanted.contains(&extension.as_str()),
            };
            if !fits {
                tracing::debug!(feed, file = %name, entry = %path, "entry skipped: not a {} file", self.feed.format.as_str());
                continue;
            }
            let (back, unpacked) = {
                let dir = dir.clone();
                let mut remaining = left;
                tokio::task::spawn_blocking(move || {
                    let r = unpack_entry(&mut archive, index, &dir, &mut remaining, total);
                    (archive, r.map(|u| (u, remaining)))
                })
                .await?
            };
            archive = back;
            let (entry, remaining) = match unpacked {
                Ok(ok) => ok,
                Err(e) => return self.zip_failed(key, name, container, e).await,
            };
            left = remaining;
            let Unpacked {
                file: spooled,
                sha: entry_sha,
                size: entry_size,
            } = entry;
            // A `.json` entry is read first: a manifest is not a load at all.
            let mut read = None;
            if self.feed.format == Format::Fhir
                && reader == Some(Format::FhirBundle)
                && entry_size <= limit
            {
                let mut bytes = Vec::with_capacity(entry_size as usize);
                rewound(&spooled)?
                    .read_to_end(&mut bytes)
                    .context("reading the unpacked entry")?;
                let early = self.read(&path, &bytes);
                if matches!(early, Ok(None)) {
                    tracing::debug!(feed, file = %name, entry = %path, "entry skipped: a bulk export manifest");
                    continue;
                }
                read = Some(early);
            }
            let entry_name = format!("{name}!/{path}");
            let found = self.db.find_file_by_hash(
                feed,
                &entry_sha,
                self.same_reader(&entry_name).as_deref(),
            )?;
            if let Some(original) = found {
                self.db.insert_duplicate(
                    feed,
                    &self.feed.name,
                    &entry_name,
                    &entry_sha,
                    entry_size,
                    original,
                )?;
                continue;
            }
            // On the source_objects bulk path HFS reads the entry, not the zip: the
            // entry is staged where HFS can fetch it and kept until the receipts.
            let staged = if self.bulk.is_some() && !self.bulk_transformed {
                // Each entry staged gets a name of its own, also after one that
                // turned out to be taken already.
                stage_count += 1;
                let base = format!("{stage_count}.ndjson");
                // A disk that cannot take the copy: the zip is taken again, like
                // one whose entry could not be unpacked.
                let handed = match handover_copy(&spooled, entry_size, limit) {
                    Ok(handed) => handed,
                    Err(e) => return self.zip_failed(key, name, container, e).await,
                };
                let handed = handed.as_ref().unwrap_or(&spooled).path();
                match self.source().put_unpacked(container, &base, handed).await? {
                    Some(key) => Some((key, "store")),
                    None => {
                        let dir = self.bulk_dir.join("unpacked").join(container.to_string());
                        std::fs::create_dir_all(&dir)
                            .with_context(|| format!("creating {}", dir.display()))?;
                        let local = dir.join(&base);
                        std::fs::copy(handed, &local)
                            .with_context(|| format!("writing {}", local.display()))?;
                        Some((local.to_string_lossy().into_owned(), "staged"))
                    }
                }
            } else {
                None
            };
            // Each entry is admitted in a transaction of its own; one that fails
            // part way leaves the container recognised by its hash next time.
            let file = NewFile {
                feed,
                source_name: &self.feed.name,
                name: &entry_name,
                sha: &entry_sha,
                size: entry_size,
                source_key: staged.as_ref().map(|(key, _)| key.as_str()),
                origin: staged.as_ref().map(|(_, origin)| *origin),
            };
            let (admission, readable) = match read {
                Some(read) => self.admit(&file, read)?,
                None => blocking(|| self.admit_spooled(&file, &spooled))?,
            };
            let unstage = |staged: &Option<(String, &str)>| {
                // A copy staged on disk goes; one staged in the store stays where
                // it was written (the source has no way to remove a single
                // object), under a name not used again.
                if let Some((path, "staged")) = staged {
                    let _ = std::fs::remove_file(path);
                }
            };
            match admission {
                Admission::AlreadyTaken(original) => {
                    // Taken meanwhile: a duplicate.
                    unstage(&staged);
                    self.db.insert_duplicate(
                        feed,
                        &self.feed.name,
                        &entry_name,
                        &entry_sha,
                        entry_size,
                        original,
                    )?;
                }
                Admission::Admitted(id) => {
                    if !readable && self.db.refused_over(id)?.is_some() {
                        // Too large to read whole: the zip is taken again, and
                        // this entry with it, when the limit is raised.
                        refused = true;
                        unstage(&staged);
                    }
                    taken += 1;
                }
            }
        }
        tracing::info!(feed, file = %name, entries = taken, "unpacked");
        if let (true, Some(mib)) = (refused, self.whole_limit_mib()) {
            // It stays at its source, to be taken when the limit is raised.
            return self.db.mark_refused(container, mib);
        }
        let archived = self
            .source()
            .acknowledge(key, &format!("{container}-{name}"))
            .await?;
        self.db.mark_file_archived(container, &archived)
    }

    /// A zip that cannot be unpacked: unreadable. Refused for its size, or for
    /// a spool that could not be written, it stays at its source to be taken
    /// again; any other is archived.
    async fn zip_failed(
        &self,
        key: &str,
        name: &str,
        container: i64,
        e: anyhow::Error,
    ) -> Result<()> {
        let feed = &self.feed.id;
        self.db.fail_file(container, &format!("{e:#}"))?;
        self.alerts.raise(
            Some(feed),
            "unreadable_file",
            &format!("{}: cannot open {name}: {e:#}", self.feed.name),
        )?;
        if e.downcast_ref::<ZipOverLimit>().is_some() {
            if let Some(mib) = self.whole_limit_mib() {
                return self.db.mark_refused(container, mib);
            }
        } else if e.downcast_ref::<SpoolError>().is_some() {
            // Not the zip's fault: taken again by a later pass (a limit of 0 is
            // never reached by the source's).
            return self.db.mark_refused(container, 0);
        }
        let archived = self
            .source()
            .acknowledge(key, &format!("{container}-{name}"))
            .await?;
        self.db.mark_file_archived(container, &archived)
    }

    /// Transforms what was received, one record at a time, each outcome stored
    /// before the next record is sent, so a decided record is never sent again;
    /// `progress` is told after each chunk so delivery can start on it.
    async fn transform_received(&self, progress: Option<&Notify>) -> Result<()> {
        loop {
            let items = self.db.received_records(&self.feed.id, TRANSFORM_CHUNK)?;
            if items.is_empty() {
                return Ok(());
            }
            for item in &items {
                // A halted or replaced source stops after its current record.
                if self.halted() {
                    return Ok(());
                }
                let context =
                    json!({"feed": self.feed.id, "file": item.file_name, "line": item.line});
                let (outcome, code) = match self.transformer.run(&item.raw, &context).await {
                    Ok(ran) => (ran.outcome, ran.transform_sha256),
                    Err(e) => {
                        tracing::error!(feed = %self.feed.id, "transform unavailable, will retry: {e:#}");
                        return Ok(());
                    }
                };
                // Every outcome below is stored with the code that produced it.
                let code = code.as_deref();
                // Each outcome changes the record only while it is still at the
                // revision it was selected at; a person may have put it back since.
                match outcome {
                    Outcome::Transient(message) => {
                        // Not the row's fault: leave it and the rest for the next pass.
                        tracing::warn!(feed = %self.feed.id, line = item.line, "transform cannot finish now, will retry: {message}");
                        // Logged once for the record and reason while this runner
                        // runs; again when the reason changes. Remembered only once
                        // stored, so an event that could not be is tried again.
                        let seen = (item.id, item.revision, message);
                        let repeat = self.last_transient.lock().expect("transient lock").as_ref()
                            == Some(&seen);
                        if !repeat && self.db.transform_deferred(item, &seen.2)? {
                            *self.last_transient.lock().expect("transient lock") = Some(seen);
                        }
                        return Ok(());
                    }
                    Outcome::Rejected { kind, message } => {
                        self.db
                            .reject_item(item, "received", &kind, &message, code)?;
                    }
                    Outcome::Resources(resources) if resources.is_empty() => {
                        self.db.reject_item(
                            item,
                            "received",
                            "filtered",
                            "transform returned no resources",
                            code,
                        )?;
                    }
                    Outcome::Resources(mut resources) => {
                        // On the transformed bulk path a resource must carry an id:
                        // one is derived from the identifier when there is none.
                        let checked = if self.bulk_transformed {
                            resources
                                .iter_mut()
                                .map(transform::derive_id)
                                .collect::<Result<Vec<_>, _>>()
                        } else {
                            resources
                                .iter()
                                .map(transform::check_resource)
                                .collect::<Result<Vec<_>, _>>()
                        };
                        match checked {
                            Ok(_) => {
                                self.db
                                    .mark_transformed(item, &Value::Array(resources), code)?;
                            }
                            Err(msg) => {
                                self.db
                                    .reject_item(item, "received", "validation", &msg, code)?;
                            }
                        }
                    }
                }
            }
            if let Some(progress) = progress {
                progress.notify_one();
            }
        }
    }

    /// The bulk path has no transform: a record is the resource HFS will read. The
    /// engine only predicts what HFS will refuse (no resourceType, no id); the receipt
    /// is what decides.
    fn preflight_received(&self) -> Result<()> {
        loop {
            let items = self
                .db
                .received_for_preflight(&self.feed.id, PREFLIGHT_CHUNK)?;
            if items.is_empty() {
                return Ok(());
            }
            let mut good = Vec::with_capacity(items.len());
            for (id, revision, raw_json) in items {
                let raw: Value = serde_json::from_str(&raw_json).unwrap_or(Value::Null);
                let checked = transform::check_resource(&raw)
                    .or_else(|e| reader::not_kept_key(&raw).ok_or(e));
                match checked {
                    Ok(key @ DeliveryKey::Id { .. }) => {
                        good.push((id, revision, fhir::request_url(&key)));
                    }
                    Ok(DeliveryKey::Identifier { resource_type, .. }) => {
                        self.db.reject_record(
                            id,
                            revision,
                            "received",
                            "validation",
                            &format!(
                                "{resource_type} has no id; $bulk-submit stores resources by id"
                            ),
                            None,
                        )?;
                    }
                    Err(msg) => {
                        self.db.reject_record(
                            id,
                            revision,
                            "received",
                            "validation",
                            &msg,
                            None,
                        )?;
                    }
                }
            }
            self.db.mark_passthrough_with_refs(&good)?;
        }
    }

    /// Opens one submission per drop: the files with pending records, up to the
    /// manifest cap, handed to HFS through a manifest the engine serves.
    async fn submit_pending(&self) -> Result<()> {
        let Some(bulk) = &self.bulk else {
            return Ok(());
        };
        if self.bulk_transformed {
            return self.submit_transformed(bulk).await;
        }
        loop {
            // A halted or replaced source opens no more submissions.
            if self.halted() {
                return Ok(());
            }
            let files = self
                .db
                .submittable_files(&self.feed.id, self.feed.delivery.manifest_objects_max)?;
            if files.is_empty() {
                return Ok(());
            }
            let token = bulk::token();
            let ttl = Duration::from_secs(self.feed.delivery.url_ttl_seconds);
            let mut entries = Vec::new();
            let mut claims = Vec::new();
            let mut records = 0usize;
            let mut identities = Vec::new();
            for file in &files {
                let url = match (file.origin.as_deref(), &file.source_key) {
                    // A file the engine keeps or reads from disk is served by it.
                    (Some("staged" | "local"), _) | (_, None) => {
                        bulk.file_url(&token, file.file_id)
                    }
                    // A store object is always read from its store, never served by
                    // the engine, even when the source no longer reads from one.
                    (_, Some(key)) => match self.source().share(key, ttl).await.and_then(|url| {
                        url.ok_or_else(|| {
                            anyhow::Error::new(Unshareable(format!(
                                "cannot hand {key} over: the source no longer reads from a store"
                            )))
                        })
                    }) {
                        Ok(url) => url,
                        Err(e) if e.downcast_ref::<Unshareable>().is_some() => {
                            // No retry can help: the file's records are settled.
                            let reason = bulk::safe_reason(&format!(
                                "cannot be handed over to the FHIR server: {e:#}"
                            ));
                            tracing::error!(feed = %self.feed.id, file = %file.name, "{reason}");
                            if self
                                .db
                                .reject_unsubmitted(file.file_id, "server", &reason)?
                                == 0
                            {
                                return Err(e);
                            }
                            continue;
                        }
                        // Signing may succeed later: the records stay pending, and
                        // nothing of this submission was written yet.
                        Err(e) => return Err(e),
                    },
                };
                entries.push((file.resource_type.clone(), url, file.count));
                claims.push((file.file_id, file.count));
                records += file.count;
                // Each file by its content and its name, in JSON so that no name
                // can pass for a boundary: the same files taken again get the
                // same id, and HFS refuses the repeat; a new drop under a name
                // already delivered gets one of its own.
                identities.push(json!([file.sha256, file.name]).to_string());
            }
            if entries.is_empty() {
                continue;
            }
            // In any order the files were taken in.
            identities.sort();
            let identity_refs: Vec<&str> = identities.iter().map(String::as_str).collect();
            let submission_id = bulk::submission_id(&self.feed.id, &identity_refs);
            let manifest = bulk.manifest(&entries);
            if !self.db.create_submission_for_files(
                &token,
                &self.feed.id,
                &submission_id,
                &manifest,
                &claims,
            )? {
                // A record changed after the manifest was built for it: nothing
                // was opened, and it is built again from what is pending now.
                tracing::info!(feed = %self.feed.id, "a record changed while its submission was built; building it again");
                continue;
            }
            tracing::info!(feed = %self.feed.id, submission = %submission_id, files = files.len(), records, "submission opened");
        }
    }

    /// Moves every open submission one step: kick-off, then status polls until the
    /// receipts arrive, then the records' dispositions and the objects' archive.
    async fn poll_submissions(&self) -> Result<()> {
        let Some(bulk) = &self.bulk else {
            return Ok(());
        };
        let leased = self.leased.load(std::sync::atomic::Ordering::Acquire);
        for sub in self.db.submissions_due(&self.feed.id)? {
            // A runner stopped meanwhile (its source deleted or replaced) sends
            // nothing more, and takes no lease again: its successor, if any,
            // moves the submissions.
            if self.halted() {
                tracing::info!(feed = %self.feed.id, "stopped during the pass; its submissions are left to its successor");
                return Ok(());
            }
            // Under the lease, it is renewed right before each claim: a pass
            // that ran past it (a large file transformed, a slow answer for
            // an earlier submission) would otherwise claim nothing more. One
            // another instance took meanwhile stops here.
            if leased
                && !self
                    .db
                    .acquire_lease(&self.feed.id, &self.instance, self.lease_ttl_ms())?
            {
                tracing::info!(feed = %self.feed.id, "another instance took the source during the pass; its submissions are left to it");
                return Ok(());
            }
            // Claimed before its request: only while it is still as read here,
            // so a request is never built from a row another runner has moved
            // on, and the answer to any earlier claim changes nothing.
            let Some(claim) = self.db.claim_submission(&sub, &self.instance, leased)? else {
                match self.db.lease(&self.feed.id)? {
                    Some(l) if l.owner != self.instance => {
                        tracing::info!(feed = %self.feed.id, submission = %sub.submission_id, "not claimed: another instance holds the source");
                    }
                    // Renewed just before, yet run out by the claim (a long
                    // wait for the store).
                    None if leased => {
                        tracing::info!(feed = %self.feed.id, submission = %sub.submission_id, "not claimed: this instance's lease on the source ran out");
                    }
                    _ => {
                        tracing::debug!(feed = %self.feed.id, submission = %sub.submission_id, "not claimed: another runner moved it");
                    }
                }
                continue;
            };
            // Stopped while it was claimed: nothing is sent. The claim only
            // moved the epoch; the successor claims it again.
            if self.halted() {
                tracing::info!(feed = %self.feed.id, "stopped during the pass; its submissions are left to its successor");
                return Ok(());
            }
            let step = match sub.status.as_str() {
                "kickoff" => {
                    match bulk
                        .kickoff(
                            &self.feed.id,
                            &sub.submission_id,
                            &bulk.manifest_url(&sub.token),
                        )
                        .await
                    {
                        Ok(()) => match bulk.status_url(&self.feed.id, &sub.submission_id).await {
                            Ok(url) => Ok(Some(("running", Some(url)))),
                            Err(e) => Err(e),
                        },
                        // HFS already holds this drop: a repeat of the same files.
                        Err(SendError::Refused(409, _)) => {
                            match bulk.status_url(&self.feed.id, &sub.submission_id).await {
                                Ok(url) => Ok(Some(("running", Some(url)))),
                                Err(e) => Err(e),
                            }
                        }
                        Err(e) => Err(e),
                    }
                }
                _ => match sub.status_url.as_deref() {
                    None => Ok(Some(("kickoff", None))),
                    Some(url) => match bulk.poll_in(url, &self.bulk_dir.join(&sub.token)).await {
                        Ok(Poll::InProgress) => Ok(None),
                        Ok(Poll::Done {
                            references,
                            errors,
                            first_error,
                        }) => {
                            if self
                                .settle(&sub.token, claim, references, errors, first_error)
                                .await?
                            {
                                Ok(Some(("done", None)))
                            } else {
                                Ok(Some(("stale", None)))
                            }
                        }
                        Err(e) => Err(e),
                    },
                },
            };
            // Each write below holds only while the submission is still under
            // this request's claim: an older runner's answer (a progress, a
            // failure, a refusal or the receipts) changes nothing.
            match step {
                // Answered for an older attempt: the current runner decides.
                Ok(Some(("stale", _))) => {}
                Ok(None) => {
                    self.db.progress_submission(
                        &sub.token,
                        Some(claim),
                        &sub.status,
                        None,
                        sub.attempts,
                        now_ms() + 2000,
                        None,
                    )?;
                }
                Ok(Some(("done", _))) => {
                    if self.db.settle_submission(&sub.token, claim)? {
                        self.recovered()?;
                    }
                }
                Ok(Some((status, url))) => {
                    self.db.progress_submission(
                        &sub.token,
                        Some(claim),
                        status,
                        url.as_deref(),
                        0,
                        0,
                        None,
                    )?;
                }
                Err(SendError::Refused(status, body)) => {
                    // What the server said may echo signed URLs or the engine's
                    // own paths: scrubbed before it is logged or stored.
                    let reason = bulk::scrub(
                        &format!("HTTP {status}: {}", fhir::outcome_text(&body)),
                        &sub.token,
                    );
                    if self
                        .db
                        .reject_submission(
                            &sub.token,
                            claim,
                            "server",
                            &reason,
                            &bulk::scrub_value(&body, &sub.token),
                        )?
                        .is_some()
                    {
                        // Logged only when it took: an older request's refusal
                        // changed nothing.
                        tracing::warn!(feed = %self.feed.id, submission = %sub.submission_id, "refused: {reason}");
                        self.archive_submission(&sub.token).await?;
                    }
                }
                Err(SendError::Transient(reason)) => {
                    let reason = bulk::scrub(&reason, &sub.token);
                    let attempts = claim.attempts + 1;
                    let d = &self.feed.delivery;
                    let backoff = d
                        .initial_backoff_ms
                        .saturating_mul(1u64 << (attempts - 1).min(20))
                        .min(d.max_backoff_ms);
                    if self.db.submission_attempt_failed(
                        &sub.token,
                        claim,
                        now_ms() + backoff as i64,
                        &reason,
                    )? {
                        self.outage(attempts, &reason)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Gives every submitted record its disposition from the receipts, then archives
    /// the objects HFS has read. Only while the submission is still under the
    /// poll's `claim`: `false` when it moved, with the pages already applied
    /// kept and the rest, and the archive, left to the runner that moved it.
    async fn settle(
        &self,
        token: &str,
        claim: crate::db::Claim,
        references: bulk::references::References,
        errors: usize,
        first_error: Option<String>,
    ) -> Result<bool> {
        let hint = match first_error {
            None => String::new(),
            Some(first) => format!(" HFS reported {errors} error(s); the first: {first}"),
        };
        let missing_reason = bulk::scrub(
            &format!("no receipt from HFS for this resource.{hint}"),
            token,
        );
        // Page through the submission: a large one holds a million records, and
        // each page's receipts are applied in sets.
        let mut after_id = 0;
        loop {
            let page = self
                .db
                .submitted_record_refs_after(token, after_id, SETTLE_PAGE)?;
            if page.is_empty() {
                break;
            }
            let mut sent = Vec::with_capacity(page.len());
            let mut missing = Vec::new();
            let wanted: Vec<(i64, Option<String>)> = page
                .into_iter()
                .map(|row| {
                    let reference = row.resource_ref.or_else(|| {
                        row.fallback_resources
                            .as_deref()
                            .and_then(|s| serde_json::from_str::<Value>(s).ok())
                            .and_then(|resources| {
                                resources
                                    .get(0)
                                    .and_then(|r| transform::check_resource(r).ok())
                                    .map(|key| fhir::request_url(&key))
                            })
                    });
                    (row.id, reference)
                })
                .collect();
            let candidates: Vec<String> = wanted.iter().filter_map(|(_, r)| r.clone()).collect();
            let found = references.contains_many(&candidates)?;
            for (record_id, reference) in wanted {
                match reference {
                    Some(r) if found.contains(&r) => {
                        let ref_json = serde_json::to_string(&r)?;
                        sent.push((
                            record_id,
                            format!(r#"[{{"reference":{ref_json},"via":"$bulk-submit"}}]"#),
                        ));
                    }
                    _ => missing.push(record_id),
                }
                after_id = record_id;
            }
            // The page's outcomes, its tallies and its events in one transaction.
            if !self
                .db
                .settle_page_json(token, claim, &sent, &missing, &missing_reason)?
            {
                return Ok(false);
            }
        }
        // Nothing is archived for an answer to an older poll.
        if !self.db.submission_open_at(token, claim)? {
            return Ok(false);
        }
        self.archive_submission(token).await?;
        self.remove_submission_files(token).await;
        Ok(true)
    }

    /// Drops what the engine wrote for a transformed submission, now that HFS has
    /// read it and answered.
    async fn remove_submission_files(&self, token: &str) {
        // The token names the directory and the objects: never logged.
        let dir = self.bulk_dir.join(token);
        if dir.is_dir()
            && let Err(e) = std::fs::remove_dir_all(&dir)
        {
            let reason = bulk::scrub(&format!("cannot remove {}: {e}", dir.display()), token);
            tracing::warn!(feed = %self.feed.id, "{reason}");
        }
        if let Err(e) = self.source().remove_submission_files(token).await {
            let reason = bulk::scrub(
                &format!("cannot remove submission files at the source: {e:#}"),
                token,
            );
            tracing::warn!(feed = %self.feed.id, "{reason}");
        }
    }

    /// Writes the pending records' resources as NDJSON per resource type, in the
    /// source's store when it can sign URLs (HFS fetches from there) or under
    /// `bulk_dir` served by the engine, and opens one submission over them.
    async fn submit_transformed(&self, bulk: &BulkSubmitter) -> Result<()> {
        loop {
            if self.halted() {
                return Ok(());
            }
            let records = self
                .db
                .submittable_records(&self.feed.id, self.feed.delivery.bulk_records_max)?;
            if records.is_empty() {
                return Ok(());
            }
            // Tagged here, just before they are written: a record whose
            // resources cannot carry the tag is rejected and left out.
            let mut records_out = Vec::with_capacity(records.len());
            for (id, revision, resources) in &records {
                match self.outgoing(Some(resources)) {
                    Ok(resources) => records_out.push((*id, *revision, resources)),
                    Err(msg) => {
                        self.db
                            .reject_before_submission(*id, *revision, "validation", &msg)?;
                    }
                }
            }
            if records_out.is_empty() {
                continue;
            }
            let token = bulk::token();
            let ttl = Duration::from_secs(self.feed.delivery.url_ttl_seconds);
            let mut by_type: std::collections::BTreeMap<String, Vec<u8>> = Default::default();
            let mut counts: std::collections::BTreeMap<String, usize> = Default::default();
            for (_, _, resources) in &records_out {
                for resource in resources.iter().map(|r| &**r) {
                    let kind = resource["resourceType"]
                        .as_str()
                        .unwrap_or("Resource")
                        .to_string();
                    let lines = by_type.entry(kind.clone()).or_default();
                    lines.extend_from_slice(resource.to_string().as_bytes());
                    lines.push(b'\n');
                    *counts.entry(kind).or_default() += 1;
                }
            }
            let written = async {
                let mut entries = Vec::new();
                for (n, (kind, bytes)) in by_type.into_iter().enumerate() {
                    let n = n as i64 + 1;
                    let name = format!("{n}.ndjson");
                    let shared = match self
                        .source()
                        .put_submission_file(&token, &name, bytes.clone())
                        .await?
                    {
                        Some(key) => self.source().share(&key, ttl).await?,
                        None => None,
                    };
                    let url = match shared {
                        Some(url) => url,
                        None => {
                            let dir = self.bulk_dir.join(&token);
                            std::fs::create_dir_all(&dir)
                                .with_context(|| format!("creating {}", dir.display()))?;
                            std::fs::write(dir.join(&name), &bytes).with_context(|| {
                                format!("writing {}", dir.join(&name).display())
                            })?;
                            bulk.file_url(&token, n)
                        }
                    };
                    entries.push((kind.clone(), url, counts[&kind]));
                }
                Ok::<_, anyhow::Error>(entries)
            }
            .await;
            // The paths and keys written are named after the token: an error
            // about them never carries it.
            let entries =
                written.map_err(|e| anyhow::anyhow!(bulk::scrub(&format!("{e:#}"), &token)))?;
            let claims: Vec<(i64, i64)> =
                records_out.iter().map(|(id, rev, _)| (*id, *rev)).collect();
            let submission_id = bulk::transformed_submission_id(
                &self.feed.id,
                claims[0].0,
                claims[claims.len() - 1].0,
                self.stamp_source.then_some(token.as_str()),
            );
            let manifest = bulk.manifest(&entries);
            if !self.db.create_submission(
                &token,
                &self.feed.id,
                &submission_id,
                &manifest,
                &claims,
                self.stamp_source,
            )? {
                // A record changed while its file was written (a person put it
                // back), or another runner took one: nothing was opened; the
                // files go, and the submission is built again from what is
                // pending now.
                tracing::info!(feed = %self.feed.id, "a record changed while its submission was written; building it again");
                self.remove_submission_files(&token).await;
                continue;
            }
            tracing::info!(feed = %self.feed.id, submission = %submission_id, files = entries.len(), records = claims.len(), "submission opened (transformed)");
        }
    }

    async fn archive_submission(&self, token: &str) -> Result<()> {
        for file in self.db.submission_files_to_archive(&self.feed.id, token)? {
            let file_id = file.file_id;
            let key = file.source_key;
            let name = file.name;
            let origin = file.origin;
            let archived = if origin.as_deref() == Some("staged") {
                // An unpacked entry the engine served: nothing to move, it goes,
                // but only from inside the bulk directory.
                if !bulk::is_within(Path::new(&key), &self.bulk_dir) {
                    tracing::warn!(feed = %self.feed.id, "{key} is not inside the bulk directory; left in place");
                } else if let Err(e) = std::fs::remove_file(&key) {
                    tracing::warn!(feed = %self.feed.id, "cannot remove {key}: {e}");
                } else if let Some(dir) = Path::new(&key).parent() {
                    // The container's directory goes with its last entry.
                    let _ = std::fs::remove_dir(dir);
                }
                format!("removed {key}")
            } else {
                self.source()
                    .acknowledge(&key, &format!("{file_id}-{name}"))
                    .await?
            };
            self.db.mark_file_archived(file_id, &archived)?;
        }
        Ok(())
    }

    async fn deliver_due(&self) -> Result<()> {
        loop {
            // A halted or replaced source stops between batches: what is due stays
            // for the runner that replaces it.
            if self.halted() {
                return Ok(());
            }
            let items = self
                .db
                .due_records(&self.feed.id, self.feed.delivery.batch_size)?;
            if items.is_empty() {
                return Ok(());
            }
            if !self.deliver(&items).await? {
                return Ok(());
            }
        }
    }

    /// Sends `items` in one batch Bundle. Returns false when HFS is unavailable,
    /// so the caller stops until the next pass instead of hammering it.
    async fn deliver(&self, items: &[WorkItem]) -> Result<bool> {
        // A record whose resources cannot carry the source tag is rejected as a
        // whole and goes no further: not in the Bundle, not in what is settled.
        let mut kept: Vec<&WorkItem> = Vec::with_capacity(items.len());
        let mut untaggable = Vec::new();
        let mut entries = Vec::new();
        let mut owner = Vec::new();
        for item in items {
            match self.outgoing(item.resources.as_ref()) {
                Ok(resources) => {
                    for resource in resources {
                        let key =
                            transform::check_resource(&resource).map_err(anyhow::Error::msg)?;
                        entries.push((fhir::request_url(&key), resource.into_owned()));
                        owner.push(kept.len());
                    }
                    kept.push(item);
                }
                Err(msg) => untaggable.push((item, msg)),
            }
        }
        if !untaggable.is_empty() {
            let rejected: Vec<(&WorkItem, Delivery)> = untaggable
                .iter()
                .map(|(item, msg)| {
                    (
                        *item,
                        Delivery::Rejected {
                            kind: "validation",
                            error: msg,
                            response: None,
                        },
                    )
                })
                .collect();
            self.db.delivered(&rejected)?;
        }
        if kept.is_empty() {
            return Ok(true);
        }
        let items = &kept[..];
        // Untagged, HFS may hold what this request writes until well after it
        // was sent: the bound is stored before it leaves, once the token is in
        // hand, and never cleared, so neither a crash nor another instance's
        // request can make it earlier. A store that cannot take it in time
        // fails the pass, as any store failure does: nothing is sent.
        let untagged = !self.stamp_source;
        let sent = self
            .fhir
            .post_bundle_with(&fhir::batch_bundle(&entries), || {
                if untagged {
                    // A write slower than its slack (the store was held, by a
                    // large file's rows, say) is taken again from a fresh instant:
                    // the bound only grows, and the second write rarely waits.
                    // The slack runs from when the store's connection is held,
                    // not from when it was asked for, and ends here, right
                    // before the request leaves.
                    let slack =
                        std::time::Duration::from_millis(crate::db::UNTAGGED_WRITE_SLACK_MS as u64);
                    for _ in 0..2 {
                        let started = self
                            .db
                            .mark_untagged_from_now(&self.feed.id, crate::db::UNTAGGED_MARGIN_MS)
                            .context("recording an untagged delivery before sending it")?;
                        if started.elapsed() <= slack {
                            return Ok(());
                        }
                    }
                    anyhow::bail!(
                        "recording an untagged delivery took longer than its slack twice; not sent"
                    );
                }
                Ok(())
            })
            .await?;
        match sent {
            Err(SendError::Transient(reason)) => {
                let deferred: Vec<_> = items
                    .iter()
                    .map(|item| (*item, self.defer(item, &reason)))
                    .collect();
                self.db.delivered(&deferred)?;
                let worst = items.iter().map(|i| i.attempts + 1).max().unwrap_or(0);
                self.outage(worst, &reason)?;
                Ok(false)
            }
            Err(SendError::Refused(status, _)) if items.len() > 1 => {
                tracing::warn!(feed = %self.feed.id, status, "batch refused as a whole; sending records one by one");
                for item in items {
                    // Halted: the rest stays due, for the runner that replaces this one.
                    if self.halted() {
                        break;
                    }
                    if !Box::pin(self.deliver(std::slice::from_ref(item))).await? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Err(SendError::Refused(status, body)) => {
                let reason = format!("HTTP {status}: {}", fhir::outcome_text(&body));
                self.db.delivered(&[(
                    items[0],
                    Delivery::Rejected {
                        kind: "server",
                        error: &reason,
                        response: Some(&body),
                    },
                )])?;
                Ok(true)
            }
            Ok(response) => {
                let results = fhir::entry_results(&response, entries.len());
                // HFS answered, but delivery recovered only if it decided at
                // least one entry: a batch whose every entry is to be retried
                // is still an outage for this source.
                if results
                    .iter()
                    .any(|r| matches!(r, EntryResult::Ok(_) | EntryResult::Rejected(..)))
                {
                    self.recovered()?;
                }
                // Each record's outcome, worked out first, then stored together
                // with their events before the next batch is sent.
                let mut decided: Vec<(&WorkItem, Decided)> = Vec::with_capacity(items.len());
                for (i, item) in items.iter().enumerate() {
                    let mine: Vec<&EntryResult> = results
                        .iter()
                        .zip(&owner)
                        .filter(|(_, o)| **o == i)
                        .map(|(r, _)| r)
                        .collect();
                    let responses: Vec<Value> = mine
                        .iter()
                        .map(|r| match r {
                            EntryResult::Ok(v)
                            | EntryResult::Rejected(_, v)
                            | EntryResult::Transient(_, v) => v.clone(),
                        })
                        .collect();
                    let responses = Value::Array(responses);
                    if let Some(EntryResult::Rejected(status, v)) =
                        mine.iter().find(|r| matches!(r, EntryResult::Rejected(..)))
                    {
                        let reason = format!("HTTP {status}: {}", fhir::outcome_text(v));
                        decided.push((item, Decided::Rejected(reason, responses)));
                    } else if let Some(EntryResult::Transient(status, _)) = mine
                        .iter()
                        .find(|r| matches!(r, EntryResult::Transient(..)))
                    {
                        decided.push((
                            item,
                            Decided::Deferred(format!("HTTP {status} for this entry")),
                        ));
                    } else {
                        decided.push((item, Decided::Sent(responses)));
                    }
                }
                let outcomes: Vec<(&WorkItem, Delivery)> = decided
                    .iter()
                    .map(|(item, d)| {
                        let outcome = match d {
                            Decided::Sent(responses) => Delivery::Sent(responses),
                            Decided::Rejected(reason, responses) => Delivery::Rejected {
                                kind: "server",
                                error: reason,
                                response: Some(responses),
                            },
                            Decided::Deferred(reason) => self.defer(item, reason),
                        };
                        (*item, outcome)
                    })
                    .collect();
                self.db.delivered(&outcomes)?;
                Ok(true)
            }
        }
    }

    /// The next attempt of a record whose delivery failed for a reason that may pass.
    fn defer<'a>(&self, item: &WorkItem, reason: &'a str) -> Delivery<'a> {
        let attempts = item.attempts + 1;
        let d = &self.feed.delivery;
        let backoff = d
            .initial_backoff_ms
            .saturating_mul(1u64 << (attempts - 1).min(20))
            .min(d.max_backoff_ms);
        Delivery::Deferred {
            attempts,
            next_attempt_at: now_ms() + backoff as i64,
            error: reason,
        }
    }

    /// Finishes each file that looks finished, one at a time, and weighs its
    /// alerts right after it is stored: a later file that fails to finish never
    /// leaves an earlier one without them.
    fn finish(&self) -> Result<()> {
        for candidate in self.db.finish_candidates(&self.feed.id)? {
            let Some(f) = self.db.finish_file(&self.feed.id, candidate)? else {
                continue;
            };
            tracing::info!(feed = %self.feed.id, file = %f.name, total = f.total, sent = f.sent, rejected = f.rejected, failing = f.failing, "file done");
            // Rows a transform filtered out on purpose are not failures: they
            // neither raise these alerts nor count in a share.
            let filtered = f.rejected - f.failing;
            // The filtered rows, named apart from the failing ones.
            let others = |before: &str, after: &str| match filtered {
                0 => String::new(),
                1 => format!("{before}1 other was filtered out by its transform{after}"),
                n => format!("{before}{n} others were filtered out by its transform{after}"),
            };
            // The rules say whether a few failing rows are worth an alert; without
            // one, every failing row is.
            let share_rules = self.rules("rejected_share")?;
            if f.newly_failing > 0 && share_rules.is_empty() {
                let first = f
                    .first_failure
                    .as_ref()
                    .map(|(line, err)| {
                        format!(
                            " First: line {line}: {}",
                            err.lines().next().unwrap_or_default()
                        )
                    })
                    .unwrap_or_default();
                let note = others(" ", ".");
                self.alerts.raise(
                    Some(&self.feed.id),
                    "rejected_records",
                    &format!(
                        "{}: {} of {} records failed in {}.{note}{first}",
                        self.feed.name, f.failing, f.total, f.name
                    ),
                )?;
            }
            // "More than N% of the rows a load kept fail": fires on this load,
            // clears on the next load within the limit. A load that kept no row
            // (all filtered out, or none at all, as a zip of entries) says nothing
            // either way.
            let kept = f.total - filtered;
            if kept <= 0 {
                continue;
            }
            let share = f.failing as f64 * 100.0 / kept as f64;
            for rule in share_rules {
                let limit: f64 = rule.threshold.trim_end_matches('%').parse().unwrap_or(1.0);
                if share > limit {
                    self.alerts.fire_once(
                        &self.feed.id,
                        "rejected_share",
                        &rule,
                        &format!(
                            "{}: {}% of the rows kept from {} failed, more than the {limit}% allowed ({} of {}{})",
                            self.feed.name,
                            above(share, limit),
                            f.name,
                            f.failing,
                            kept,
                            others(", ", "")
                        ),
                    )?;
                } else {
                    self.alerts.clear_open(
                        &self.feed.id,
                        "rejected_share",
                        Some(rule.id),
                        &format!(
                            "{}: {} loaded with {}% failed, within the limit",
                            self.feed.name,
                            f.name,
                            within(share, limit)
                        ),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn rules(&self, condition: &str) -> Result<Vec<Rule>> {
        Ok(self
            .db
            .rules_for(&self.feed.id)?
            .into_iter()
            .filter(|r| r.condition == condition)
            .collect())
    }

    /// Delivery failed `attempts` times in a row. The unreachable rules say when to
    /// tell someone; without one, the source's `alert_after_attempts` does, once
    /// per outage: no second alert while one is open, whichever process raised it.
    fn outage(&self, attempts: u32, reason: &str) -> Result<()> {
        // A runner stopped while its request was in flight (its source
        // deleted or replaced) raises nothing: a deleted source's alert would
        // outlive it, and a successor sees the same outage at its next attempt.
        if self.halted() {
            return Ok(());
        }
        let message = format!(
            "{}: cannot deliver to HFS after {attempts} attempts ({reason}); data is kept and retried",
            self.feed.name
        );
        let rules = self.rules("unreachable")?;
        if rules.is_empty() {
            // An open one left by an earlier definition of this id (deleted
            // and created again) does not stand for this outage; this
            // definition's next recovery clears both.
            if attempts >= self.feed.delivery.alert_after_attempts
                && !self.db.open_alert_since_birth(&self.feed.id, "delivery")?
            {
                self.alerts
                    .raise(Some(&self.feed.id), "delivery", &message)?;
            }
            return Ok(());
        }
        for rule in &rules {
            if attempts >= rule.threshold.parse().unwrap_or(5) {
                self.alerts
                    .fire_once(&self.feed.id, "delivery", rule, &message)?;
            }
        }
        Ok(())
    }

    /// Delivery works again: every open `delivery` alert of the source is
    /// cleared, with a rule or without, and whether or not its rule still
    /// exists. The cleared alert is the recovery notice.
    fn recovered(&self) -> Result<()> {
        let open = self.db.open_alert_ids(&self.feed.id, "delivery")?;
        if open.is_empty() {
            return Ok(());
        }
        let message = format!("{}: delivery to HFS recovered", self.feed.name);
        for id in open {
            self.alerts.clear(id, &self.feed.id, "delivery", &message)?;
        }
        Ok(())
    }

    /// The rules that watch time rather than loads: silence, and a file expected by
    /// a time of day (in the rule's zone). Each fires once and clears itself when
    /// data arrives.
    fn check_silence(&self) -> Result<()> {
        let last = self.db.last_received_at(&self.feed.id)?;
        let since = last.unwrap_or(self.started_at);
        let now = now_ms();
        for rule in self.db.rules_for(&self.feed.id)? {
            match rule.condition.as_str() {
                "silence" => {
                    let Ok(window) = parse_duration(&rule.threshold) else {
                        continue;
                    };
                    let silent_for = now - since;
                    if silent_for > window.as_millis() as i64 {
                        self.alerts.fire_once(
                            &self.feed.id,
                            "silence",
                            &rule,
                            &format!(
                                "{}: nothing received for {} (expected at least every {})",
                                self.feed.name,
                                human(Duration::from_millis(silent_for as u64)),
                                human(window)
                            ),
                        )?;
                    } else {
                        self.alerts.clear_open(
                            &self.feed.id,
                            "silence",
                            Some(rule.id),
                            &format!("{}: data arrived", self.feed.name),
                        )?;
                    }
                }
                "missing_by" => {
                    self.alerts.check_missing_by(
                        &self.feed.id,
                        &self.feed.name,
                        &rule,
                        chrono::Utc::now(),
                    )?;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// A record's outcome from a batch answer, before it is stored.
enum Decided {
    Sent(Value),
    Rejected(String, Value),
    Deferred(String),
}

/// A share at or below `limit`, with one decimal or as many more as it takes to
/// read within it: below the limit unless it is the limit, and above 0 unless
/// nothing failed. 9.96% against 10% is 9.96, not 10.0.
fn within(share: f64, limit: f64) -> String {
    (1..=6)
        .map(|decimals| format!("{share:.decimals$}"))
        .find(|shown| {
            shown.parse::<f64>().is_ok_and(|v| {
                (v < limit || (v == limit && share == limit)) && (v > 0.0 || share == 0.0)
            })
        })
        .unwrap_or_else(|| share.to_string())
}

/// A share above `limit`, with one decimal or as many more as it takes to
/// read above it, and below 100 unless every row failed: 1 in 81 against
/// 1.23% is 1.235, not 1.2.
fn above(share: f64, limit: f64) -> String {
    (1..=6)
        .map(|decimals| format!("{share:.decimals$}"))
        .find(|shown| {
            shown
                .parse::<f64>()
                .is_ok_and(|v| v > limit && (v < 100.0 || share >= 100.0))
        })
        .unwrap_or_else(|| share.to_string())
}

pub fn human(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0..=119 => format!("{s}s"),
        120..=7199 => format!("{}m", s / 60),
        7200..=172_799 => format!("{}h", s / 3600),
        _ => format!("{}d", s / 86_400),
    }
}

/// Whether an error from a source says the object is not there any more.
/// Whether the store refused to hand an object over (`403`, or a file the engine
/// may not read): a matter of that object, not of the store.
fn is_refused(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::PermissionDenied { .. })
        ) || cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::PermissionDenied)
    })
}

fn is_not_found(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::NotFound { .. })
        ) || cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
    })
}

#[cfg(all(test, feature = "secrets-native"))]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::secrets::{self, KeySettings, NewSecret, SecretKind, SecretValue};

    fn value(key_id: &str) -> SecretValue {
        SecretValue::new(
            SecretKind::Aws,
            [
                ("access_key_id".to_string(), key_id.to_string().into()),
                (
                    "secret_access_key".to_string(),
                    "generated-secret".to_string().into(),
                ),
            ],
        )
        .unwrap()
    }

    /// Holds a task at `name` until the test lets it go.
    fn pause_at(name: &'static str) -> (crate::AsyncPause, Arc<Notify>, Arc<Notify>) {
        let reached = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let once = Arc::new(AtomicBool::new(false));
        let (r, l) = (reached.clone(), release.clone());
        let hook: crate::AsyncPause = Arc::new(move |at| {
            let (r, l, once) = (r.clone(), l.clone(), once.clone());
            Box::pin(async move {
                if at == name && !once.swap(true, Ordering::SeqCst) {
                    r.notify_one();
                    l.notified().await;
                }
            })
        });
        (hook, reached, release)
    }

    async fn signed_with(runner: &FeedRunner) -> String {
        let url = runner
            .source()
            .share("a.ndjson", Duration::from_secs(60))
            .await
            .unwrap()
            .unwrap();
        let at = url.find("X-Amz-Credential=").unwrap() + "X-Amz-Credential=".len();
        url[at..].split("%2F").next().unwrap().to_string()
    }

    /// A source created again whose credential is missing raises its own
    /// `credential` alert, though one an earlier definition of its id left is
    /// still open; once the credential loads, both are cleared.
    #[tokio::test]
    async fn a_source_created_again_raises_its_own_credential_alert() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("hie.yaml"),
            "fhir_base_url: http://127.0.0.1:9\ndatabase: data/hie.db\n",
        )
        .unwrap();
        let (config, _) = crate::config::load(&dir.path().join("hie.yaml")).unwrap();
        let db = Arc::new(Db::open(&config.database).unwrap());
        let key = {
            let k = crate::crypto::MasterKey::generate().unwrap();
            String::from_utf8(k.to_line()[..44].to_vec()).unwrap()
        };
        let secrets = secrets::open(&config, &db, KeySettings::inline(&key)).unwrap();
        let feed: FeedConfig = serde_yaml::from_str(
            "id: s\nname: S\nsource:\n  type: s3\n  bucket: b\n  region: us-east-1\n  endpoint: http://127.0.0.1:9\n  credential: lab\nformat: ndjson\ntransform: t.py\n",
        )
        .unwrap();
        // The earlier definition's alert, open; then the id is born again.
        let born = now_ms();
        let earlier = db
            .query_json(
                "INSERT INTO alerts (feed_id, kind, message, created_at) VALUES ('s', 'credential', 'old', $1) RETURNING id",
                vec![crate::db::Param::Int(born - 1000)],
            )
            .unwrap()[0]["id"]
            .as_i64()
            .unwrap();
        db.query_json(
            "INSERT INTO source_births (feed_id, born_at) VALUES ('s', $1) RETURNING feed_id",
            vec![crate::db::Param::Int(born)],
        )
        .unwrap();
        let runner = FeedRunner::new(
            feed,
            db.clone(),
            Arc::new(FhirClient::with_credentials("http://127.0.0.1:9", None)),
            Arc::new(Alerter::new(db.clone(), None)),
            "python3",
            dir.path(),
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
        )
        .unwrap()
        .with_secrets(secrets.clone());

        runner.ensure_credential().await;
        let open = db.open_alert_ids("s", "credential").unwrap();
        assert_eq!(open.len(), 2, "its own beside the earlier one: {open:?}");
        assert_eq!(open[0], earlier);
        // A second pass raises no more.
        runner.ensure_credential().await;
        assert_eq!(db.open_alert_ids("s", "credential").unwrap().len(), 2);

        secrets
            .store()
            .unwrap()
            .create(NewSecret {
                name: "lab".into(),
                kind: SecretKind::Aws,
                value: value("AKIDFIRST"),
            })
            .await
            .unwrap();
        runner.ensure_credential().await;
        assert!(db.open_alert_ids("s", "credential").unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_credential_is_registered_before_use_and_a_failed_registration_keeps_the_old_one() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("hie.yaml"),
            "fhir_base_url: http://127.0.0.1:9\ndatabase: data/hie.db\n",
        )
        .unwrap();
        let (config, _) = crate::config::load(&dir.path().join("hie.yaml")).unwrap();
        let db = Arc::new(Db::open(&config.database).unwrap());
        let key = {
            let k = crate::crypto::MasterKey::generate().unwrap();
            String::from_utf8(k.to_line()[..44].to_vec()).unwrap()
        };
        let secrets = secrets::open(&config, &db, KeySettings::inline(&key)).unwrap();
        let store = secrets.store().unwrap().clone();
        let id = store
            .create(NewSecret {
                name: "lab".into(),
                kind: SecretKind::Aws,
                value: value("AKIDFIRST"),
            })
            .await
            .unwrap()
            .id;
        let feed: FeedConfig = serde_yaml::from_str(
            "id: s\nname: S\nsource:\n  type: s3\n  bucket: b\n  region: us-east-1\n  endpoint: http://127.0.0.1:9\n  credential: lab\nformat: ndjson\ntransform: t.py\n",
        )
        .unwrap();
        let alerts = Arc::new(Alerter::new(db.clone(), None));
        let (hook, reached, release) = pause_at("runner:credential:before-hold");
        let runner = Arc::new(
            FeedRunner::new(
                feed,
                db.clone(),
                Arc::new(FhirClient::with_credentials("http://127.0.0.1:9", None)),
                alerts,
                "python3",
                dir.path(),
                "http://127.0.0.1:9",
                "http://127.0.0.1:9",
            )
            .unwrap()
            .with_secrets(secrets.clone())
            .with_pause(Some(hook)),
        );
        let owner = secrets.owner().to_string();

        // The registration comes before the credential is used.
        assert!(!runner.credential_ready());
        let loading = tokio::spawn({
            let runner = runner.clone();
            async move { runner.ensure_credential().await }
        });
        reached.notified().await;
        assert!(db.secret_holds_of(&owner).unwrap().is_empty());
        assert!(!runner.credential_ready());
        release.notify_one();
        loading.await.unwrap();
        assert_eq!(
            db.secret_holds_of(&owner).unwrap(),
            [("s".to_string(), id.clone())]
        );
        assert!(runner.credential_ready());
        assert_eq!(signed_with(&runner).await, "AKIDFIRST");

        // A new revision whose registration cannot be taken (the lock wait runs
        // out): the old client stays, no row is removed, a credential alert opens.
        store.replace(&id, value("AKIDSECOND")).await.unwrap();
        let other = Arc::new(Db::open(&config.database).unwrap());
        let held = Arc::new(std::sync::Barrier::new(2));
        let go = Arc::new(std::sync::Barrier::new(2));
        {
            let (held, go) = (held.clone(), go.clone());
            other.on_pause(Arc::new(move |at| {
                if at == "ref:hold:after-lock" {
                    held.wait();
                    go.wait();
                }
            }));
        }
        let blocker = {
            let (other, id) = (other.clone(), id.clone());
            std::thread::spawn(move || other.secret_hold(&id, "t", "another-instance"))
        };
        held.wait();
        if db.is_postgres() {
            db.query_json("SET lock_timeout = '50ms'", Vec::new())
                .unwrap();
        } else {
            db.set_busy_timeout(Duration::from_millis(50));
        }
        runner.ensure_credential().await;
        assert_eq!(signed_with(&runner).await, "AKIDFIRST");
        assert_eq!(
            db.secret_holds_of(&owner).unwrap(),
            [("s".to_string(), id.clone())]
        );
        // On SQLite the same write lock keeps the alert from being stored; on
        // PostgreSQL only the secret's row is locked.
        if db.is_postgres() {
            assert!(db.open_alert("s", "credential", None).unwrap().is_some());
        }
        assert!(runner.credential_alert.load(Ordering::Acquire));
        go.wait();
        blocker.join().unwrap().unwrap();
        if db.is_postgres() {
            db.query_json("SET lock_timeout = 0", Vec::new()).unwrap();
        } else {
            db.set_busy_timeout(Duration::from_secs(5));
        }

        // Next pass: the new revision is used, and the alert is cleared.
        runner.ensure_credential().await;
        assert_eq!(signed_with(&runner).await, "AKIDSECOND");
        assert!(db.open_alert("s", "credential", None).unwrap().is_none());
        drop(other);
    }
}

#[cfg(test)]
mod share_tests {
    use super::{above, within};

    #[test]
    fn a_share_reads_within_the_limit_it_keeps() {
        assert_eq!(within(9.96, 10.0), "9.96");
        assert_eq!(within(10.0, 10.0), "10.0");
        assert_eq!(within(0.0, 10.0), "0.0");
        assert_eq!(within(0.04, 10.0), "0.04");
        assert_eq!(within(500.0 / 6.0, 90.0), "83.3");
        // Closer than six decimals: shown in full, still not above.
        let shown = within(9.999_999_9, 10.0);
        assert!(shown.parse::<f64>().unwrap() < 10.0, "{shown}");
    }

    #[test]
    fn a_share_reads_above_the_limit_it_exceeds() {
        assert_eq!(above(500.0 / 6.0, 10.0), "83.3");
        assert_eq!(above(100.0 / 81.0, 1.23), "1.235");
        assert_eq!(above(100.0, 99.99), "100.0");
        assert_eq!(above(9996.0 / 100.0, 99.95), "99.96");
        // Closer than six decimals: shown in full, still above.
        let shown = above(100.0 / 3.0, 33.333_333_3);
        assert!(shown.parse::<f64>().unwrap() > 33.333_333_3, "{shown}");
    }

    #[test]
    fn spool_errors_are_not_misclassified_as_not_found_or_refused() {
        let not_found_like = anyhow::Error::new(crate::source::SpoolError(
            "creating spool directory: No such file or directory (os error 2)".into(),
        ));
        assert!(!super::is_not_found(&not_found_like));
        assert!(!super::is_refused(&not_found_like));

        let refused_like = anyhow::Error::new(crate::source::SpoolError(
            "creating spool file: Permission denied (os error 13)".into(),
        ));
        assert!(!super::is_not_found(&refused_like));
        assert!(!super::is_refused(&refused_like));
    }
}
