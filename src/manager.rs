//! Sources and transforms as resources: created, replaced, paused and tested
//! through the API, persisted as the files `config::load` reads, and run without
//! a restart.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use crate::alerts::Alerter;
use crate::config::{Config, FeedConfig, SourceConfig};
use crate::db::{Db, Rule};
use crate::fhir::FhirClient;
use crate::pipeline::{FeedRunner, RunnerControl};
use crate::secrets::{SecretError, SecretKind, Secrets};
use crate::source::{Probe, Source};
use crate::transform::{Outcome, Transformer, check_resource};
use crate::worker::WorkerLimits;

/// Transform tries that may run at once, each with its own worker process.
const TRY_CONCURRENCY: usize = 4;
/// How long a try waits for its turn before it is turned away.
const TRY_WAIT: Duration = Duration::from_secs(10);
/// Beyond the longest single step (one record, or one HTTP call to FHIR), how
/// long a replaced runner has to store its outcome and stop before it is aborted.
const HANDOVER_SLACK: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub enum ManagerError {
    Invalid(String),
    /// A source definition that cannot run as submitted: its shape, its paths,
    /// or the credential it names.
    InvalidDefinition(String),
    NotFound(String),
    Conflict(String),
    /// The rows are those of a source that was deleted: nothing would run them.
    SourceDeleted(String),
    /// The rows' source is now of a kind that runs no rows.
    NotRetryable(String),
    /// What the request asks has no meaning for this kind of source.
    NotSupported(String),
    /// Too much running already; the same request may succeed later.
    Busy(String),
    /// The store's write lock was not free; the same request may succeed later.
    StoreBusy,
    /// The source names a credential and there is no secret store: the cause's
    /// sentence only. The same request may succeed once the key is fixed.
    SecretsUnavailable(String),
    /// The definition was saved, but its source did not start.
    NotStarted(String),
    Internal(anyhow::Error),
}

impl ManagerError {
    /// A secret store error met while checking or registering a credential.
    fn from_secret(source: &str, reference: &str, e: SecretError) -> Self {
        match e {
            SecretError::Unavailable(cause) => ManagerError::SecretsUnavailable(format!(
                "source {source}: credential {reference}: {}",
                cause.sentence()
            )),
            SecretError::NotFound => ManagerError::InvalidDefinition(format!(
                "source {source}: no credential named {reference}; store it first with POST /api/secrets"
            )),
            SecretError::Busy => ManagerError::StoreBusy,
            other => ManagerError::Internal(anyhow::Error::new(other)),
        }
    }
}

impl From<anyhow::Error> for ManagerError {
    fn from(e: anyhow::Error) -> Self {
        ManagerError::Internal(e)
    }
}

struct Managed {
    feed: FeedConfig,
    runner: Arc<FeedRunner>,
    control: Arc<RunnerControl>,
}

/// A runner task of a source that may not have finished yet.
#[derive(Clone)]
struct RunnerTask {
    /// Closed when the task ends, aborted or not: its sender lives in the task.
    done: tokio::sync::watch::Receiver<()>,
    abort: tokio::task::AbortHandle,
}

impl RunnerTask {
    fn finished(&self) -> bool {
        self.done.has_changed().is_err()
    }
}

/// The per-source locks of a manager, by source id.
type LockMap = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;

/// A handle to the lock of one source's changes. The last handle to go takes
/// the lock out of the map; the next change of the source makes a new one.
struct SourceLock<'a> {
    map: &'a LockMap,
    id: String,
    /// `None` only while the handle is dropped.
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl std::ops::Deref for SourceLock<'_> {
    type Target = tokio::sync::Mutex<()>;

    fn deref(&self) -> &Self::Target {
        self.lock.as_deref().expect("a live handle holds its lock")
    }
}

impl Drop for SourceLock<'_> {
    fn drop(&mut self) {
        let mut map = self
            .map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Let go of this handle's reference under the map's lock: handles are
        // made and dropped only under it, so the count read next is exact, and
        // the map's own reference alone means no change holds or waits for it.
        drop(self.lock.take());
        if map.get(&self.id).is_some_and(|l| Arc::strong_count(l) == 1) {
            map.remove(&self.id);
        }
    }
}

/// Returns once every task in `tasks` has ended.
async fn all_ended(tasks: &mut [RunnerTask]) {
    for task in tasks {
        // Nothing is ever sent: `changed` returns only once the task has ended.
        while task.done.changed().await.is_ok() {}
    }
}

/// Waits until every runner in `predecessors` has ended. After each `grace`, the
/// ones still running are aborted and waited for again: an aborted task ends at
/// its next await, so only one blocked inside a synchronous call stays, and the
/// warning repeats while it does.
async fn hand_over(id: &str, mut predecessors: Vec<RunnerTask>, grace: Duration) {
    predecessors.retain(|p| !p.finished());
    if predecessors.is_empty() {
        return;
    }
    tracing::info!(feed = %id, "waiting for the previous runner to stop");
    while tokio::time::timeout(grace, all_ended(&mut predecessors))
        .await
        .is_err()
    {
        tracing::warn!(feed = %id, "the previous runner did not stop within {}; aborting it", crate::pipeline::human(grace));
        for p in predecessors.iter().filter(|p| !p.finished()) {
            p.abort.abort();
        }
    }
}

/// The sweeps of a source's deletes that may still run, by source id.
type SweepMap = Mutex<HashMap<String, Vec<tokio::sync::watch::Receiver<()>>>>;

/// A delete's sweep of the alerts its runner leaves open, not done yet. Its
/// end, in whatever way, signals the runners of the source created again and
/// takes its entry out of the map.
struct Sweep {
    manager: Weak<SourceManager>,
    id: String,
    /// Nothing is ever sent: it closes. `None` only while this is dropped.
    done: Option<tokio::sync::watch::Sender<()>>,
}

impl Drop for Sweep {
    fn drop(&mut self) {
        drop(self.done.take());
        let Some(manager) = self.manager.upgrade() else {
            return;
        };
        let mut sweeps = manager
            .sweeps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(left) = sweeps.get_mut(&self.id) {
            left.retain(|s| s.has_changed().is_ok());
            if left.is_empty() {
                sweeps.remove(&self.id);
            }
        }
    }
}

pub struct SourceManager {
    python: String,
    runtime_dir: PathBuf,
    fhir_base_url: String,
    public_url: String,
    sources_dir: PathBuf,
    transforms_dir: PathBuf,
    base_dir: PathBuf,
    bulk_dir: PathBuf,
    terminology_url: Option<String>,
    worker_limits: WorkerLimits,
    /// `delivery.stamp_source`: every runner tags what it delivers.
    stamp_source: bool,
    tries: tokio::sync::Semaphore,
    db: Arc<Db>,
    fhir: Arc<FhirClient>,
    alerts: Arc<Alerter>,
    /// Connector credentials, or why there are none.
    secrets: Secrets,
    sources: Mutex<BTreeMap<String, Managed>>,
    /// Per source id, in the order they were started, the runner tasks that may
    /// still run, deleted sources included. Locked only inside `sources`.
    runners: Mutex<HashMap<String, Vec<RunnerTask>>>,
    /// Per source id, the deletes whose sweep of its alerts has not run yet:
    /// a runner of the source created again makes no pass before them. Apart
    /// from `runners`, whose tasks are aborted when they take too long. Locked
    /// inside `sources` or alone, and nothing else inside it.
    sweeps: SweepMap,
    handover_grace_ms: AtomicU64,
    /// Set by `stop`, under `sources`: no runner starts after it.
    stopping: AtomicBool,
    /// The alert webhook's sender task, stopped when the manager is dropped.
    webhook_sender: Mutex<Option<crate::alerts::SenderGuard>>,
    /// Per source id, held across a change of the source: checking its
    /// credential, registering it, publishing the definition, starting it, and
    /// cleaning up the registrations it no longer needs.
    /// A source's entry stays only while a change holds or waits for it.
    locks: LockMap,
    /// The id each file in the sources directory holds, read once per content.
    source_ids: crate::config::SourceIds,
    /// What a test runs at the manager's and its runners' pause points.
    #[cfg(all(test, feature = "secrets-native"))]
    pause: Mutex<Option<crate::AsyncPause>>,
    /// Makes the next start after a definition is published fail, for tests.
    #[cfg(all(test, feature = "secrets-native"))]
    fail_next_start: std::sync::atomic::AtomicBool,
    /// Makes the next definition write fail, for tests.
    #[cfg(all(test, feature = "secrets-native"))]
    fail_next_write: std::sync::atomic::AtomicBool,
    /// Makes the next record of a source's birth fail, for tests.
    #[cfg(all(test, feature = "secrets-native"))]
    fail_next_birth: std::sync::atomic::AtomicBool,
    /// What `manifest` sources' kick-offs are sent with.
    manifest_client: Arc<crate::manifest::Client>,
}

impl SourceManager {
    pub fn new(
        config: &Config,
        runtime_dir: &Path,
        db: Arc<Db>,
        fhir: Arc<FhirClient>,
        alerts: Arc<Alerter>,
        secrets: Secrets,
    ) -> Arc<Self> {
        let manifest_client = Arc::new(
            crate::manifest::Client::new(
                &config.fhir_base_url,
                &config.public_url,
                fhir.credentials().clone(),
            )
            .with_destination(fhir.destination().clone()),
        );
        Arc::new(Self {
            python: config.python.clone(),
            runtime_dir: runtime_dir.to_path_buf(),
            fhir_base_url: config.fhir_base_url.clone(),
            public_url: config.public_url.clone(),
            sources_dir: config.sources_dir.clone(),
            transforms_dir: config.transforms_dir.clone(),
            base_dir: config.base_dir.clone(),
            bulk_dir: config.bulk_dir(),
            terminology_url: config.terminology_url.clone(),
            worker_limits: config.worker.limits(),
            stamp_source: config.delivery.stamp_source,
            tries: tokio::sync::Semaphore::new(TRY_CONCURRENCY),
            db,
            fhir,
            alerts,
            secrets,
            sources: Mutex::new(BTreeMap::new()),
            runners: Mutex::new(HashMap::new()),
            sweeps: Mutex::new(HashMap::new()),
            locks: Mutex::new(HashMap::new()),
            source_ids: Default::default(),
            webhook_sender: Mutex::new(None),
            #[cfg(all(test, feature = "secrets-native"))]
            pause: Mutex::new(None),
            #[cfg(all(test, feature = "secrets-native"))]
            fail_next_start: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(test, feature = "secrets-native"))]
            fail_next_write: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(test, feature = "secrets-native"))]
            fail_next_birth: std::sync::atomic::AtomicBool::new(false),
            manifest_client,
            handover_grace_ms: AtomicU64::new(
                (config
                    .worker
                    .limits()
                    .request
                    .max(crate::fhir::HTTP_TIMEOUT)
                    + HANDOVER_SLACK)
                    .as_millis() as u64,
            ),
            stopping: AtomicBool::new(false),
        })
    }

    /// Whether this engine tags delivered resources with their source.
    pub fn stamp_source(&self) -> bool {
        self.stamp_source
    }

    /// What a `manifest` source's kick-offs go through.
    pub fn manifest_client(&self) -> Arc<crate::manifest::Client> {
        self.manifest_client.clone()
    }

    /// Runs `admit` with source `id` as it is, under the source's lock: a
    /// delete or replace of the source comes before it or after it, never
    /// during. `NotFound` when there is no such source.
    pub async fn with_source_locked<T>(
        &self,
        id: &str,
        admit: impl FnOnce(&FeedConfig) -> T,
    ) -> Result<T, ManagerError> {
        let lock = self.source_lock(id);
        let _changing = lock.lock().await;
        let feed = self
            .source(id)
            .ok_or_else(|| ManagerError::NotFound(format!("source {id} not found")))?;
        Ok(admit(&feed))
    }

    /// Those of `ids` whose source was deleted, as this instance sees it: it has
    /// no such source, no other instance runs one, and no file in the sources
    /// folder has the id (a definition that waits for the next start). A folder
    /// that cannot be read leaves that unknown: an error when `strict`, and
    /// otherwise none of them is called deleted. Reads files: not for an async
    /// worker.
    pub fn deleted_sources<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
        strict: bool,
    ) -> Result<HashSet<String>> {
        let mut absent: HashSet<&str> = ids.into_iter().collect();
        {
            let sources = self.sources.lock().expect("manager mutex");
            absent.retain(|id| !sources.contains_key(*id));
        }
        let mut deleted = HashSet::new();
        for id in absent {
            if !self.db.runs_elsewhere(id, crate::pipeline::instance_id())? {
                deleted.insert(id.to_string());
            }
        }
        if deleted.is_empty() {
            return Ok(deleted);
        }
        match crate::config::defined_ids(&self.sources_dir, &self.source_ids) {
            Ok(defined) => deleted.retain(|id| !defined.contains(id)),
            Err(e) => {
                tracing::warn!("which sources are deleted cannot be told: {e:#}");
                anyhow::ensure!(
                    !strict,
                    "the sources folder cannot be read, so whether the source was deleted is not known; nothing was changed"
                );
                deleted.clear();
            }
        }
        Ok(deleted)
    }

    /// Runs `put_back`, which puts rows of source `id` back at the start,
    /// unless nothing would run them: the source was deleted (`SourceDeleted`),
    /// or its id is now a `manifest` source's here (`NotRetryable`). Then, and
    /// when it cannot be told, nothing changes. Under the source's lock: a
    /// delete or a create through this instance comes before it or after it,
    /// never during.
    pub async fn put_rows_back<T>(
        self: &Arc<Self>,
        id: &str,
        put_back: impl FnOnce() -> Result<T>,
    ) -> Result<T, ManagerError> {
        let of_store = |e: anyhow::Error| {
            if crate::db::is_busy(&e) {
                ManagerError::StoreBusy
            } else {
                ManagerError::Internal(e)
            }
        };
        let lock = self.source_lock(id);
        let _changing = lock.lock().await;
        if self.source(id).is_some_and(|feed| feed.is_manifest()) {
            return Err(ManagerError::NotRetryable(format!(
                "source {id} is now of type manifest, which runs no rows; they stay as they are"
            )));
        }
        let (manager, source) = (self.clone(), id.to_string());
        let deleted = tokio::task::spawn_blocking(move || {
            manager
                .deleted_sources([source.as_str()], true)
                .map(|deleted| !deleted.is_empty())
        })
        .await
        .map_err(anyhow::Error::new)?
        .map_err(of_store)?;
        if deleted {
            return Err(ManagerError::SourceDeleted(format!(
                "source {id} was deleted, so nothing would run the rows again; they stay as they are"
            )));
        }
        put_back().map_err(of_store)
    }

    /// Whether the FHIR server answers, as this engine sees it.
    pub fn destination(&self) -> Arc<crate::destination::Destination> {
        self.fhir.destination().clone()
    }

    /// How long a replacement waits for the runner it replaces before aborting it.
    pub fn set_handover_grace(&self, grace: Duration) {
        self.handover_grace_ms
            .store(grace.as_millis() as u64, Ordering::Relaxed);
    }

    /// Source ids that still have runners: the live sources, and deleted ones
    /// whose runner has not stopped yet. Also forgets the runners that have
    /// finished.
    pub fn runner_slots(&self) -> usize {
        let sources = self.sources.lock().expect("manager mutex");
        let mut runners = self.runners.lock().expect("manager mutex");
        Self::reap(&mut runners, &sources);
        runners.len()
    }

    /// The runners of a source that have not finished: more than one while a
    /// replacement waits for the runner it replaces. Also forgets the runners
    /// that have finished.
    pub fn unfinished_runners(&self, id: &str) -> usize {
        let sources = self.sources.lock().expect("manager mutex");
        let mut runners = self.runners.lock().expect("manager mutex");
        Self::reap(&mut runners, &sources);
        runners.get(id).map_or(0, Vec::len)
    }

    /// Forgets the runners that have finished, and the ids of deleted sources
    /// that have none left.
    fn reap(runners: &mut HashMap<String, Vec<RunnerTask>>, sources: &BTreeMap<String, Managed>) {
        runners.retain(|id, tasks| {
            tasks.retain(|t| !t.finished());
            !tasks.is_empty() || sources.contains_key(id)
        });
    }

    /// Announces the sweep of a delete of source `id`, over when dropped.
    fn sweep(self: &Arc<Self>, id: &str) -> Sweep {
        let (done, over) = tokio::sync::watch::channel(());
        self.sweeps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(id.to_string())
            .or_default()
            .push(over);
        Sweep {
            manager: Arc::downgrade(self),
            id: id.to_string(),
            done: Some(done),
        }
    }

    /// The sweeps of source `id` that may still run.
    fn sweeps_of(&self, id: &str) -> Vec<tokio::sync::watch::Receiver<()>> {
        self.sweeps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    /// The lock a change of source `id` holds. The map keeps it while a handle
    /// to it exists, so a deleted source's lock goes with its last change.
    fn source_lock(&self, id: &str) -> SourceLock<'_> {
        let lock = self
            .locks
            .lock()
            .expect("manager mutex")
            .entry(id.to_string())
            .or_default()
            .clone();
        SourceLock {
            map: &self.locks,
            id: id.to_string(),
            lock: Some(lock),
        }
    }

    #[cfg(all(test, feature = "secrets-native"))]
    pub(crate) fn on_pause(&self, hook: crate::AsyncPause) {
        *self.pause.lock().expect("pause mutex") = Some(hook);
    }

    #[cfg(all(test, feature = "secrets-native"))]
    async fn pause_at(&self, name: &'static str) {
        let hook = self.pause.lock().expect("pause mutex").clone();
        if let Some(hook) = hook {
            hook(name).await;
        }
    }

    /// Keeps the alert webhook's sender for as long as the manager lives.
    pub fn keep_webhook_sender(&self, sender: Option<crate::alerts::SenderGuard>) {
        *self.webhook_sender.lock().expect("manager mutex") = sender;
    }

    /// Builds and spawns the runner for a resolved definition, replacing a running one.
    pub fn start(self: &Arc<Self>, feed: FeedConfig) -> Result<()> {
        // Files recorded before origins were: decided once, here, before
        // the runner can hand any of them over. A stored origin never follows
        // later edits of the definition.
        self.db.backfill_file_origins(
            &feed.id,
            matches!(
                feed.source,
                SourceConfig::Folder { .. } | SourceConfig::Mllp { .. }
            ),
            &self.bulk_dir,
        )?;
        // Created again after a delete here, whose runner may still be ending.
        self.db
            .source_starts(&feed.id, crate::pipeline::instance_id())?;
        if self.stamp_source && feed.direct_bulk() && !feed.is_manifest() {
            tracing::warn!(
                feed = %feed.id,
                "delivery.stamp_source is on, but this source hands HFS its objects untouched ($bulk-submit from the source objects): what it delivers is not tagged; use bulk_from: transformed to tag it"
            );
        }
        let runner = FeedRunner::new(
            feed.clone(),
            self.db.clone(),
            self.fhir.clone(),
            self.alerts.clone(),
            &self.python,
            &self.runtime_dir,
            &self.fhir_base_url,
            &self.public_url,
        )?
        .with_bulk_dir(&self.bulk_dir)
        .with_terminology(self.terminology_url.as_deref())
        .with_worker_limits(self.worker_limits.clone())
        .with_stamp_source(self.stamp_source)
        .with_secrets(self.secrets.clone());
        #[cfg(all(test, feature = "secrets-native"))]
        let runner = runner.with_pause(self.pause.lock().expect("pause mutex").clone());
        let runner = Arc::new(runner);
        let id = feed.id.clone();
        let grace = Duration::from_millis(self.handover_grace_ms.load(Ordering::Relaxed));
        let mut sources = self.sources.lock().expect("manager mutex");
        if self.stopping.load(Ordering::Acquire) {
            anyhow::bail!("the engine is stopping");
        }
        let control = Arc::new(sources.get(&id).map_or_else(RunnerControl::default, |p| {
            RunnerControl::replacing(&p.control)
        }));
        let previous = sources.insert(
            id.clone(),
            Managed {
                feed,
                runner: runner.clone(),
                control: control.clone(),
            },
        );
        if let Some(p) = previous {
            // A listener on the same address and spool goes on with the new
            // definition, accepting while the old runner finishes; another
            // one is waited for before the new definition listens.
            runner.source().follow(&p.runner.source());
            Self::halt(&p);
        }
        let mut runners = self.runners.lock().expect("manager mutex");
        Self::reap(&mut runners, &sources);
        let tasks = runners.entry(id.clone()).or_default();
        // The call returns at once. The runner starts when every runner of the
        // source started before it has ended: after its current record, or
        // aborted after `grace`. Spawned here, so the order is the order of `start`.
        let predecessors = tasks.clone();
        let sweeps = self.sweeps_of(&id);
        let (done, ended) = tokio::sync::watch::channel(());
        let manager = Arc::downgrade(self);
        let task = tokio::spawn(async move {
            let _done = done;
            hand_over(&id, predecessors, grace).await;
            // What a delete of the source has still to clear goes first: a
            // pass would take an alert about to end for its own.
            for mut sweep in sweeps {
                while sweep.changed().await.is_ok() {}
            }
            // Every earlier runner has ended: the registrations the current
            // definition does not need can go.
            if let Some(manager) = manager.upgrade() {
                manager.cleanup_refs(&id).await;
            }
            runner.run(control).await;
        });
        tasks.push(RunnerTask {
            done: ended,
            abort: task.abort_handle(),
        });
        Ok(())
    }

    /// The engine's clean stop: every runner, of a live, replaced or deleted
    /// source, is stopped as at the engine's exit (its call in flight is
    /// cancelled, and its record stays received), and once it has ended, the
    /// lease of its source is released, so another instance takes the source
    /// at its next pass instead of waiting for the lease to lapse. No runner
    /// starts afterwards. A runner that has not ended within `wait` (one
    /// blocked inside a call to the store) keeps its source's lease, which
    /// then lapses: released earlier, the lease could be taken again by that
    /// runner. An error names what was not released.
    pub async fn stop(&self, wait: Duration) -> Result<()> {
        let mut listening: HashMap<String, Arc<Source>> = HashMap::new();
        let by_source: BTreeMap<String, Vec<RunnerTask>> = {
            let sources = self.sources.lock().expect("manager mutex");
            listening.extend(
                sources
                    .iter()
                    .map(|(id, managed)| (id.clone(), managed.runner.source())),
            );
            self.stopping.store(true, Ordering::Release);
            for managed in sources.values() {
                Self::halt(managed);
            }
            let runners = self.runners.lock().expect("manager mutex");
            let mut by_source: BTreeMap<String, Vec<RunnerTask>> =
                sources.keys().map(|id| (id.clone(), Vec::new())).collect();
            for (id, tasks) in runners.iter() {
                by_source
                    .entry(id.clone())
                    .or_default()
                    .extend(tasks.iter().cloned());
            }
            by_source
        };
        for task in by_source.values().flatten() {
            task.abort.abort();
        }
        // Each source is released as soon as its runners have ended, not
        // after a source listed before it.
        let deadline = tokio::time::Instant::now() + wait;
        let mut ending = tokio::task::JoinSet::new();
        for (id, mut tasks) in by_source {
            // An aborted runner does not wait for its listener: the lease
            // goes once the port is free too, for an instance taking it here.
            let source = listening.remove(&id);
            ending.spawn(async move {
                let ended = tokio::time::timeout_at(deadline, async {
                    all_ended(&mut tasks).await;
                    if let Some(source) = source {
                        source.stop().await;
                    }
                })
                .await
                .is_ok();
                (id, ended)
            });
        }
        let instance = crate::pipeline::instance_id();
        let mut left = Vec::new();
        while let Some(joined) = ending.join_next().await {
            let (id, ended) = joined.context("waiting for a runner to stop")?;
            if !ended {
                tracing::warn!(feed = %id, "the runner did not stop within {}; the source's lease is left to lapse", crate::pipeline::human(wait));
                left.push(id);
                continue;
            }
            if let Err(e) = self.db.release_lease(&id, instance) {
                tracing::error!(feed = %id, "releasing the source's lease: {e:#}");
                left.push(id);
            }
        }
        if !left.is_empty() {
            left.sort();
            anyhow::bail!(
                "the lease of {} was not released: another instance takes the source once its lease lapses",
                left.join(", ")
            );
        }
        tracing::info!("every source stopped; their leases are released");
        Ok(())
    }

    fn halt(managed: &Managed) {
        managed.control.stopped.store(true, Ordering::Release);
        // What listens stops now, not once the runner has finished its record:
        // nothing is acknowledged for a source that was deleted or replaced.
        managed.runner.source().stop_listening();
        managed.control.poke.notify_one();
    }

    pub fn start_all(self: &Arc<Self>, feeds: Vec<FeedConfig>) -> Result<()> {
        // Before any runner: what an earlier run of this instance left behind.
        self.reconcile_refs(&feeds);
        for feed in feeds {
            // Only a source this store has never seen gets the default rule.
            self.give_default_rule(&feed, None, false)?;
            self.start(feed)?;
        }
        Ok(())
    }

    pub fn sources(&self) -> Vec<FeedConfig> {
        self.sources
            .lock()
            .expect("manager mutex")
            .values()
            .map(|m| m.feed.clone())
            .collect()
    }

    pub fn source(&self, id: &str) -> Option<FeedConfig> {
        self.sources
            .lock()
            .expect("manager mutex")
            .get(id)
            .map(|m| m.feed.clone())
    }

    pub fn runner(&self, id: &str) -> Option<Arc<FeedRunner>> {
        self.sources
            .lock()
            .expect("manager mutex")
            .get(id)
            .map(|m| m.runner.clone())
    }

    fn file_for(&self, id: &str) -> PathBuf {
        self.sources_dir.join(format!("{id}.yaml"))
    }

    /// The source's definition as its file holds it: paths as written, nothing resolved.
    pub fn definition(&self, id: &str) -> Result<Option<Value>> {
        let path = self.file_for(id);
        if !path.exists() {
            return Ok(None);
        }
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        let yaml: serde_yaml::Value = serde_yaml::from_str(&text)?;
        Ok(Some(serde_json::to_value(yaml)?))
    }

    /// Parses a submitted definition, validates it against the base directory and
    /// returns both the form to write (as submitted) and the resolved form to run.
    fn parse(&self, body: &Value) -> Result<(FeedConfig, FeedConfig), ManagerError> {
        let submitted = crate::config::definition_from_json(body)
            .map_err(|e| ManagerError::InvalidDefinition(format!("{e:#}")))?;
        submitted
            .check_written()
            .map_err(|e| ManagerError::InvalidDefinition(format!("{e:#}")))?;
        let mut resolved = submitted.clone();
        resolved
            .resolve(&self.base_dir)
            .map_err(|e| ManagerError::InvalidDefinition(format!("{e:#}")))?;
        Source::from_config(&resolved)
            .map_err(|e| ManagerError::InvalidDefinition(format!("{e:#}")))?;
        Ok((submitted, resolved))
    }

    /// The id of the stored credential a definition names, after checking it
    /// exists and fits an S3 source; `None` when it names none.
    async fn credential_of(&self, feed: &FeedConfig) -> Result<Option<String>, ManagerError> {
        let Some(reference) = feed.source.credential() else {
            return Ok(None);
        };
        let store = match self.secrets.store() {
            Ok(store) => store,
            Err(_) => {
                self.secrets.recheck_once().await;
                let e = self.secrets.store().err().unwrap_or(SecretError::NotFound);
                return Err(ManagerError::from_secret(&feed.id, reference, e));
            }
        };
        let meta = store
            .find(reference)
            .await
            .map_err(|e| ManagerError::from_secret(&feed.id, reference, e))?
            .ok_or_else(|| ManagerError::from_secret(&feed.id, reference, SecretError::NotFound))?;
        match meta.kind {
            SecretKind::Aws => Ok(Some(meta.id)),
        }
    }

    /// Registers source `id`, as this instance, for the credential `secret_id`:
    /// `true` when this call made the registration, `false` when it existed.
    fn hold(&self, feed: &FeedConfig, secret_id: &str) -> Result<bool, ManagerError> {
        #[cfg(feature = "secrets-native")]
        {
            self.db
                .secret_hold(secret_id, &feed.id, self.secrets.owner())
                .map_err(|e| {
                    ManagerError::from_secret(
                        &feed.id,
                        feed.source.credential().unwrap_or(secret_id),
                        e,
                    )
                })
        }
        #[cfg(not(feature = "secrets-native"))]
        {
            let _ = (feed, secret_id);
            Ok(false)
        }
    }

    /// Takes back the registration a change made, when the change then failed
    /// before publishing its definition. Any registration that existed before
    /// the change stays: an earlier runner may still be using it, and only the
    /// cleanup after its handover, or the next start, may release it.
    fn take_back(&self, id: &str, secret: Option<&str>, made: bool) {
        #[cfg(feature = "secrets-native")]
        if let (Some(secret), true) = (secret, made)
            && let Err(e) = self.db.secret_unhold(secret, id, self.secrets.owner())
        {
            tracing::warn!(feed = %id, "a registration stays until the next start: {e}");
        }
        #[cfg(not(feature = "secrets-native"))]
        let _ = (id, secret, made);
    }

    /// Removes this instance's registrations of source `id`, except `keep`.
    #[cfg(feature = "secrets-native")]
    fn release(&self, id: &str, keep: Option<&str>) -> Result<(), SecretError> {
        self.db.secret_release(id, self.secrets.owner(), keep)
    }

    /// The runner of a definition that was just published: a failure here
    /// leaves the definition saved and the registrations kept.
    fn start_published(self: &Arc<Self>, feed: &FeedConfig) -> Result<(), ManagerError> {
        #[cfg(all(test, feature = "secrets-native"))]
        if self
            .fail_next_start
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(ManagerError::NotStarted(
                "the definition was saved, but the source could not be started: a test made the start fail; it starts with this definition at the next start of the engine".into(),
            ));
        }
        self.start(feed.clone()).map_err(|e| {
            if self.stopping.load(Ordering::Acquire) {
                tracing::info!(feed = %feed.id, "the definition was saved; the source starts with it at the next start of the engine: {e:#}");
            } else {
                tracing::error!(feed = %feed.id, "the definition was saved, but the source did not start: {e:#}");
            }
            ManagerError::NotStarted(format!(
                "the definition was saved, but the source could not be started: {e:#}; it starts with this definition at the next start of the engine"
            ))
        })
    }

    /// Publishes the definition all at once: written to a temporary file of its
    /// own, then renamed over the source's file, so a failed write leaves the
    /// previous definition in place. `config::load` reads only `*.yaml` and
    /// `*.yml`, never the temporary file.
    fn write(&self, submitted: &FeedConfig) -> Result<()> {
        use std::io::Write;
        #[cfg(all(test, feature = "secrets-native"))]
        if self
            .fail_next_write
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            anyhow::bail!("writing {}: a test made the write fail", submitted.id);
        }
        std::fs::create_dir_all(&self.sources_dir)?;
        let path = self.file_for(&submitted.id);
        let yaml = submitted.to_yaml()?;
        let temp = self.sources_dir.join(format!(
            ".{}.yaml.{:08x}.tmp",
            submitted.id,
            rand::random::<u32>()
        ));
        let written = std::fs::File::create_new(&temp).and_then(|mut file| {
            file.write_all(yaml.as_bytes())?;
            file.sync_all()?;
            std::fs::rename(&temp, &path)
        });
        if written.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        written.with_context(|| format!("writing {}", path.display()))
    }

    pub async fn create(
        self: &Arc<Self>,
        body: &Value,
        by: Option<&str>,
    ) -> Result<FeedConfig, ManagerError> {
        let (submitted, resolved) = self.parse(body)?;
        let lock = self.source_lock(&submitted.id);
        let _changing = lock.lock().await;
        if self.source(&submitted.id).is_some() || self.file_for(&submitted.id).exists() {
            return Err(ManagerError::Conflict(format!(
                "source {} already exists",
                submitted.id
            )));
        }
        let secret = self.credential_of(&resolved).await?;
        pause_point!(await self, "manager:after-find");
        // Nothing is published and nothing released when this fails.
        let made = match &secret {
            Some(secret) => self.hold(&resolved, secret)?,
            None => false,
        };
        pause_point!(await self, "manager:after-hold");
        // A create is always a creation: the default rule comes before the
        // definition is published, so a start that fails cannot lose it. A write
        // that fails keeps it: another create, here or on another instance, may
        // already count on it, and a create sent again uses it.
        if let Err(e) = self.give_default_rule(&resolved, by, true) {
            self.take_back(&submitted.id, secret.as_deref(), made);
            return Err(if crate::db::is_busy(&e) {
                ManagerError::StoreBusy
            } else {
                e.into()
            });
        }
        if let Err(e) = self.write(&submitted) {
            self.take_back(&submitted.id, secret.as_deref(), made);
            return Err(e.into());
        }
        pause_point!(await self, "manager:after-publish");
        self.start_published(&resolved)?;
        Ok(resolved)
    }

    /// A source is born with one silence rule, so nobody has to remember to
    /// watch it: `expect_every` when the definition says so, two hours
    /// otherwise. Only at its birth (`Db::give_default_rule`): a replace, a
    /// restart or a re-read never brings back a rule someone deleted.
    fn give_default_rule(
        &self,
        feed: &FeedConfig,
        by: Option<&str>,
        force: bool,
    ) -> Result<Option<i64>> {
        #[cfg(all(test, feature = "secrets-native"))]
        if self
            .fail_next_birth
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            anyhow::bail!("recording the birth of {}: a test made it fail", feed.id);
        }
        // Manifests arrive when someone sends one, not on a schedule: the
        // source is born without a rule, its birth still recorded.
        if feed.is_manifest() {
            self.db.record_birth(&feed.id, force)?;
            return Ok(None);
        }
        let rule = Rule {
            id: 0,
            source_id: Some(feed.id.clone()),
            condition: "silence".into(),
            threshold: feed
                .expect_every_text
                .clone()
                .unwrap_or_else(|| "2h".into()),
            notify: vec![],
            channels: vec!["app".into(), "webhook".into()],
            enabled: true,
            created_by: by.map(str::to_string),
            tz: None,
            created_at: None,
        };
        self.db.give_default_rule(&rule, force)
    }

    pub async fn replace(
        self: &Arc<Self>,
        id: &str,
        body: &Value,
    ) -> Result<FeedConfig, ManagerError> {
        if self.source(id).is_none() {
            return Err(ManagerError::NotFound(format!("source {id} not found")));
        }
        let (submitted, resolved) = self.parse(body)?;
        if submitted.id != id {
            return Err(ManagerError::Invalid(format!(
                "the body's id {:?} does not match {id:?}",
                submitted.id
            )));
        }
        // A manifest source's loads are polled by a manifest source only: the
        // kind stays what it was. One that runs keeps its kind; checked again
        // under the lock.
        let changes_kind = |running: &FeedConfig| running.is_manifest() != submitted.is_manifest();
        if self.source(id).as_ref().is_some_and(changes_kind) {
            return Err(Self::kind_change(id));
        }
        let lock = self.source_lock(id);
        let _changing = lock.lock().await;
        // Deleted while this waited for the lock: a replace would publish it
        // again without its birth.
        match self.source(id) {
            None => return Err(ManagerError::NotFound(format!("source {id} not found"))),
            Some(running) if changes_kind(&running) => return Err(Self::kind_change(id)),
            Some(_) => {}
        }
        let secret = self.credential_of(&resolved).await?;
        pause_point!(await self, "manager:after-find");
        // The old registrations and definition stay untouched when this fails.
        let made = match &secret {
            Some(secret) => self.hold(&resolved, secret)?,
            None => false,
        };
        pause_point!(await self, "manager:after-hold");
        if let Err(e) = self.write(&submitted) {
            self.take_back(id, secret.as_deref(), made);
            return Err(e.into());
        }
        pause_point!(await self, "manager:after-publish");
        // The old credential's registration goes once the new runner has taken
        // over (`cleanup_refs`).
        self.start_published(&resolved)?;
        Ok(resolved)
    }

    fn kind_change(id: &str) -> ManagerError {
        ManagerError::InvalidDefinition(format!(
            "source {id}: a replace cannot change the type to or from manifest; delete the source and create one with a new id"
        ))
    }

    /// The definition of `id` as its file holds it, resolved, found as `load`
    /// finds it (any `*.yaml` or `*.yml` whose body has that id): what the source
    /// runs once a start succeeds, which may differ from the running one after
    /// a start that failed. `None` once the file is gone.
    /// A file no start could load, which may be any source's, fails the lookup
    /// when `strict`, and is passed over otherwise.
    fn published(&self, id: &str, strict: bool) -> Result<Option<FeedConfig>> {
        crate::config::find_source(
            &self.sources_dir,
            &self.base_dir,
            id,
            &self.source_ids,
            strict,
        )
        .with_context(|| format!("reading the definition of {id}"))
    }

    /// Stops the source and removes its definition. Its records and alerts stay.
    /// Its registrations go once its runner has ended.
    pub async fn delete(self: &Arc<Self>, id: &str) -> Result<(), ManagerError> {
        let lock = self.source_lock(id);
        let _changing = lock.lock().await;
        let control = {
            let sources = self.sources.lock().expect("manager mutex");
            sources.get(id).map(|managed| managed.control.clone())
        }
        .ok_or_else(|| ManagerError::NotFound(format!("source {id} not found")))?;
        // Its waiting checks will not be answered here, so they fail first: a
        // store that refuses leaves the source as it was, for the delete to be
        // sent again. Another instance holding the source may still run its own
        // definition of it, and keeps them. The other instances are told with it
        // that this one takes no more rows, though its runner may hold the lease
        // until it has ended; the runner stops with it, so it takes no lease
        // that does not say so.
        control
            .stop_recorded(|| self.db.delete_source(id, crate::pipeline::instance_id()))
            .map_err(|e| {
                if crate::db::is_busy(&e) {
                    ManagerError::StoreBusy
                } else {
                    ManagerError::Internal(e)
                }
            })?;
        let (removed, halted, sweep) = {
            let mut sources = self.sources.lock().expect("manager mutex");
            let removed = sources.remove(id);
            // Known as soon as the source is gone, so any start after it waits;
            // over if this returns before the sweep is handed to its task.
            let sweep = removed.is_some().then(|| self.sweep(id));
            let mut runners = self.runners.lock().expect("manager mutex");
            Self::reap(&mut runners, &sources);
            let halted = runners.get(id).cloned().unwrap_or_default();
            (removed, halted, sweep)
        };
        let Some(managed) = removed else {
            return Err(ManagerError::NotFound(format!("source {id} not found")));
        };
        Self::halt(&managed);
        let path = self.file_for(id);
        if path.exists() {
            std::fs::remove_file(&path).with_context(|| format!("removing {}", path.display()))?;
        }
        let manager = Arc::downgrade(self);
        let grace = Duration::from_millis(self.handover_grace_ms.load(Ordering::Relaxed));
        let id = id.to_string();
        tokio::spawn(async move {
            hand_over(&id, halted, grace).await;
            let Some(manager) = manager.upgrade() else {
                return;
            };
            pause_point!(await manager, "manager:sweep:before");
            // The runner has ended, and what only it would clear is no one's
            // any more, the alerts it raised while it drained included. A
            // runner of the source created again makes its first pass only
            // once this is done.
            let ended_at = crate::db::now_ms();
            manager
                .alerts
                .end_orphans(&id, ended_at, crate::pipeline::instance_id());
            drop(sweep);
            manager.cleanup_refs(&id).await;
        });
        // Answered once its port is closed and its connections ended: nothing
        // is acknowledged for the source after the delete. Waited for last,
        // so a delete whose caller goes away meanwhile is still complete.
        managed.runner.source().stop().await;
        Ok(())
    }

    /// Removes this instance's registrations of source `id` that its current
    /// definition does not need: all of them once it is deleted. Runs only when
    /// no earlier runner of the source is left, so nothing still signs with a
    /// credential it releases. While the published definition and the running
    /// one name different credentials (a start that failed after publishing),
    /// nothing is released: both stay until a start of the published one
    /// succeeds. Retried a few times; what is left is cleaned at the next start.
    async fn cleanup_refs(&self, id: &str) {
        #[cfg(feature = "secrets-native")]
        for attempt in 0..3u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
            }
            let lock = self.source_lock(id);
            let _changing = lock.lock().await;
            pause_point!(await self, "manager:cleanup:before");
            let running = self.source(id);
            let published = match self.published(id, false) {
                Ok(published) => published,
                Err(e) => {
                    tracing::warn!(feed = %id, "credential registrations kept: {e:#}");
                    return;
                }
            };
            if running.as_ref().map(|f| f.source.credential())
                != published.as_ref().map(|f| f.source.credential())
            {
                tracing::info!(feed = %id, "credential registrations kept until the saved definition starts");
                return;
            }
            let keep = match running {
                None => None,
                Some(feed) => match feed.source.credential() {
                    None => None,
                    Some(reference) => match self.db.secret_id_for(reference) {
                        Ok(keep) => keep,
                        Err(e) => {
                            tracing::warn!(feed = %id, "cleaning up credential registrations: {e}");
                            continue;
                        }
                    },
                },
            };
            match self.release(id, keep.as_deref()) {
                Ok(()) => return,
                Err(e) => {
                    tracing::warn!(feed = %id, "cleaning up credential registrations: {e}")
                }
            }
        }
        #[cfg(not(feature = "secrets-native"))]
        let _ = id;
    }

    /// At start, before any runner: makes this instance's registrations match the
    /// definitions it loaded, as a crash may have left them (a registration
    /// without a published file, a file removed without its cleanup, a replace
    /// whose old registration was not released yet). Other instances' rows are
    /// never touched; a failure leaves a row, which only keeps a secret.
    fn reconcile_refs(&self, feeds: &[FeedConfig]) {
        #[cfg(feature = "secrets-native")]
        {
            let owner = self.secrets.owner();
            if owner.is_empty() {
                return;
            }
            let loaded: std::collections::HashSet<&str> =
                feeds.iter().map(|f| f.id.as_str()).collect();
            for feed in feeds {
                let keep = match feed.source.credential() {
                    None => None,
                    Some(reference) => match self.db.secret_id_for(reference) {
                        Ok(keep) => keep,
                        Err(e) => {
                            tracing::warn!(feed = %feed.id, "reconciling credential registrations: {e}");
                            continue;
                        }
                    },
                };
                if let Some(secret) = &keep
                    && let Err(e) = self.db.secret_hold(secret, &feed.id, owner)
                {
                    tracing::warn!(feed = %feed.id, "reconciling credential registrations: {e}");
                    continue;
                }
                if let Err(e) = self.db.secret_release(&feed.id, owner, keep.as_deref()) {
                    tracing::warn!(feed = %feed.id, "reconciling credential registrations: {e}");
                }
            }
            match self.db.secret_holds_of(owner) {
                Ok(holds) => {
                    for (source, _) in holds {
                        if !loaded.contains(source.as_str())
                            && let Err(e) = self.db.secret_release(&source, owner, None)
                        {
                            tracing::warn!(feed = %source, "reconciling credential registrations: {e}");
                        }
                    }
                }
                Err(e) => tracing::warn!("reconciling credential registrations: {e}"),
            }
        }
        #[cfg(not(feature = "secrets-native"))]
        let _ = feeds;
    }

    pub fn pause(&self, id: &str, by: Option<&str>) -> Result<(), ManagerError> {
        self.require(id)?;
        self.db.set_paused(id, true, by)?;
        Ok(())
    }

    pub fn resume(&self, id: &str) -> Result<(), ManagerError> {
        self.require(id)?;
        self.db.set_paused(id, false, None)?;
        self.check_now(id)
    }

    /// Records a check of the source and makes it pass now: the check's id,
    /// answered by the first scan of the source that starts after it. Under the
    /// source's lock, so a delete either refuses it or answers it.
    pub async fn request_check(&self, id: &str) -> Result<i64, ManagerError> {
        let lock = self.source_lock(id);
        let _changing = lock.lock().await;
        self.require(id)?;
        let check = self.db.insert_check(id).map_err(|e| {
            if crate::db::is_busy(&e) {
                ManagerError::StoreBusy
            } else {
                ManagerError::Internal(e)
            }
        })?;
        // Gone only if the source was removed without its lock; the check is
        // then left to the retention purge.
        let _ = self.check_now(id);
        Ok(check)
    }

    /// Makes the source pass now instead of at its next poll.
    pub fn check_now(&self, id: &str) -> Result<(), ManagerError> {
        let sources = self.sources.lock().expect("manager mutex");
        let managed = sources
            .get(id)
            .ok_or_else(|| ManagerError::NotFound(format!("source {id} not found")))?;
        managed.control.poke.notify_one();
        Ok(())
    }

    fn require(&self, id: &str) -> Result<(), ManagerError> {
        if self.source(id).is_none() {
            return Err(ManagerError::NotFound(format!("source {id} not found")));
        }
        Ok(())
    }

    /// Tests a connection before a source exists, or for a source that runs: the
    /// body is a full definition or just `{"source": {...}}`. Nothing is taken
    /// from the source.
    pub async fn test(&self, body: &Value) -> Result<Probe, ManagerError> {
        let source_value = body.get("source").unwrap_or(body);
        if source_value.get("type").and_then(Value::as_str) == Some("manifest") {
            return Err(ManagerError::NotSupported(
                "a manifest source has no connection to test: manifests are sent to it with POST /api/sources/{id}/manifests".into(),
            ));
        }
        let mut source: SourceConfig = serde_json::from_value(source_value.clone())
            .map_err(|e| ManagerError::InvalidDefinition(e.to_string()))?;
        source.resolve(&self.base_dir);
        source
            .check()
            .map_err(|e| ManagerError::InvalidDefinition(format!("source test: {e:#}")))?;
        let feed = FeedConfig {
            id: "test".into(),
            name: "test".into(),
            contact: None,
            source,
            format: Default::default(),
            transform: PathBuf::new(),
            delivery: Default::default(),
            expect_every_text: None,
            expect_every: None,
        };
        // The credential's current revision, revealed for this probe only: a
        // test registers nothing.
        let revealed = match feed.source.credential() {
            None => None,
            Some(reference) => {
                let store = match self.secrets.store() {
                    Ok(store) => store,
                    Err(_) => {
                        self.secrets.recheck_once().await;
                        let e = self.secrets.store().err().unwrap_or(SecretError::NotFound);
                        return Err(ManagerError::from_secret("test", reference, e));
                    }
                };
                Some(
                    store
                        .reveal(reference)
                        .await
                        .map_err(|e| ManagerError::from_secret("test", reference, e))?,
                )
            }
        };
        let source = Source::from_config_with(&feed, revealed.as_ref())
            .map_err(|e| ManagerError::InvalidDefinition(format!("{e:#}")))?;
        // A full definition names its source. When that source runs here, the
        // MLLP port its listener holds is its own and is not tried again.
        let running = body
            .get("source")
            .and(body.get("id"))
            .and_then(Value::as_str)
            .and_then(|id| self.runner(id))
            .map(|runner| runner.source());
        let probed = match &running {
            Some(running) => source.probe_beside(running).await,
            None => source.probe().await,
        };
        match probed {
            Ok(probe) => Ok(probe),
            Err(e) => Ok(Probe {
                reachable: false,
                elapsed_ms: 0,
                objects: 0,
                newest: None,
                newest_at: Some(format!("{e:#}")),
            }),
        }
    }

    // ---- transforms --------------------------------------------------------

    fn transform_path(&self, name: &str) -> Result<PathBuf, ManagerError> {
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(ManagerError::Invalid(format!(
                "transform name {name:?} must be letters, digits, underscores and dashes"
            )));
        }
        Ok(self.transforms_dir.join(format!("{name}.py")))
    }

    fn transform_name(path: &Path) -> Option<String> {
        (path.extension().and_then(|e| e.to_str()) == Some("py"))
            .then(|| path.file_stem()?.to_str().map(str::to_string))
            .flatten()
    }

    /// Every transform file, with the sources that use it.
    pub fn transforms(&self) -> Result<Vec<Value>> {
        std::fs::create_dir_all(&self.transforms_dir)?;
        let sources = self.sources();
        let mut entries: Vec<PathBuf> = std::fs::read_dir(&self.transforms_dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && Self::transform_name(p).is_some())
            .collect();
        entries.sort();
        let mut out = Vec::new();
        for path in entries {
            let name = Self::transform_name(&path).unwrap_or_default();
            let meta = std::fs::metadata(&path)?;
            let modified = meta
                .modified()
                .ok()
                .map(|m| DateTime::<Utc>::from(m).to_rfc3339());
            let canonical = path.canonicalize().unwrap_or(path.clone());
            let used_by: Vec<&str> = sources
                .iter()
                .filter(|f| f.transform.canonicalize().ok().as_ref() == Some(&canonical))
                .map(|f| f.id.as_str())
                .collect();
            let relative = path
                .strip_prefix(&self.base_dir)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            out.push(json!({
                "name": name,
                "path": relative,
                "size": meta.len(),
                "modified_at": modified,
                "used_by": used_by,
            }));
        }
        Ok(out)
    }

    pub fn transform_code(&self, name: &str) -> Result<Option<String>, ManagerError> {
        let path = self.transform_path(name)?;
        if !path.is_file() {
            return Ok(None);
        }
        Ok(Some(
            std::fs::read_to_string(&path)
                .with_context(|| format!("reading {}", path.display()))?,
        ))
    }

    /// Writes the transform's code and restarts the sources that use it, so their
    /// Python workers load the new version.
    ///
    /// Each source restarts under its own lock with the definition its file
    /// holds, so a definition saved by a change whose start failed is the one
    /// that runs, not the older one still running.
    pub async fn save_transform(
        self: &Arc<Self>,
        name: &str,
        code: &str,
    ) -> Result<bool, ManagerError> {
        let path = self.transform_path(name)?;
        std::fs::create_dir_all(&self.transforms_dir).map_err(anyhow::Error::from)?;
        let existed = path.exists();
        std::fs::write(&path, code).with_context(|| format!("writing {}", path.display()))?;
        let canonical = path.canonicalize().unwrap_or(path);
        let using: Vec<FeedConfig> = self
            .sources()
            .into_iter()
            .filter(|running| running.transform.canonicalize().ok().as_ref() == Some(&canonical))
            .collect();
        // Fails before restarting any source when a definition it would
        // restart cannot be read now (the code is already written).
        for running in &using {
            self.published(&running.id, true)?;
        }
        for running in using {
            let lock = self.source_lock(&running.id);
            let _changing = lock.lock().await;
            if self.source(&running.id).is_none() {
                continue; // deleted meanwhile
            }
            let feed = match self.published(&running.id, true)? {
                Some(feed) => feed,
                None => continue,
            };
            self.start(feed)?;
        }
        Ok(existed)
    }

    /// Runs a transform on supplied records without loading anything: what each
    /// record became, or why it was rejected.
    pub async fn try_transform(
        &self,
        name: &str,
        records: &[Value],
    ) -> Result<Vec<Value>, ManagerError> {
        let path = self.transform_path(name)?;
        if !path.is_file() {
            return Err(ManagerError::NotFound(format!(
                "transform {name} not found"
            )));
        }
        let _permit = tokio::time::timeout(TRY_WAIT, self.tries.acquire())
            .await
            .map_err(|_| ManagerError::Busy("too many transform tries at once, try again".into()))?
            .map_err(|e| ManagerError::Internal(e.into()))?;
        let mut transformer = Transformer::new(&self.python, &self.runtime_dir, &path);
        transformer.set_terminology(self.terminology_url.as_deref());
        transformer.set_limits(self.worker_limits.clone());
        let items: Vec<(Value, Value)> = records
            .iter()
            .enumerate()
            .map(|(i, record)| {
                (
                    record.clone(),
                    json!({"feed": "try", "file": "try", "line": i + 1}),
                )
            })
            .collect();
        let outcomes = transformer.transform_many(&items).await;
        transformer.close().await;
        let outcomes = outcomes
            .map_err(|e| ManagerError::Invalid(format!("transform failed to run: {e:#}")))?;
        let mut out = Vec::with_capacity(records.len());
        for (record, outcome) in records.iter().zip(outcomes) {
            out.push(match outcome {
                Outcome::Rejected { kind, message } => {
                    json!({"record": record, "error": {"kind": kind, "message": message}})
                }
                Outcome::Transient(message) => {
                    json!({"record": record, "error": {"kind": "transient", "message": message}})
                }
                Outcome::Resources(resources) => {
                    let problem = resources.iter().find_map(|r| check_resource(r).err());
                    match problem {
                        Some(message) => json!({"record": record, "resources": resources,
                            "error": {"kind": "validation", "message": message}}),
                        None => json!({"record": record, "resources": resources}),
                    }
                }
            });
        }
        Ok(out)
    }
}

#[cfg(all(test, feature = "secrets-native"))]
mod reference_tests;
