//! The scenario context: ports, instances, stand-ins, named assertions,
//! waiting on public conditions, canaries, the fake clock and goldens.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::fakes::hfs::FakeHfs;
use crate::fakes::idp::FakeIdp;
use crate::fakes::webhook::FakeWebhook;
use crate::fakes::{Observed, Server};
use crate::instance::{CONTAINER_WORK, Hie, Launch, Mode};
use crate::normalize::Normalizer;
use crate::registry::{Profile, Scenario};
use crate::report::{AssertionRec, Failure, FailureKind};
use crate::target::{Target, TargetKind, Trace};

/// Settings shared by every scenario of one invocation.
pub struct RunEnv {
    pub target: Target,
    /// The workspace root: `verify/fixtures`, `verify/goldens`, `transforms/`.
    pub repo: PathBuf,
    /// Where this invocation writes its work directories and artifacts.
    pub out: PathBuf,
    /// Scenario ids whose goldens may be rewritten (`--update-goldens`).
    pub update_goldens: BTreeSet<String>,
    pub update_all_goldens: bool,
    pub log_level: String,
    pub pg: Option<Arc<crate::pg::Pg>>,
    pub faketime_lib: Option<PathBuf>,
    /// Where stand-ins listen (`127.0.0.1`, or `0.0.0.0` for containers).
    pub fake_bind: String,
    /// The host the engine reaches stand-ins at.
    pub engine_host: String,
    /// Keep work directories of passing scenarios.
    pub keep: bool,
    /// Compare goldens (off in differential runs, which compare transcripts).
    pub check_goldens: bool,
    /// The command line that reproduces this invocation's selection.
    pub repro_prefix: String,
}

/// Ports handed out in this process, never twice.
#[derive(Clone, Default)]
pub struct Ports {
    given: Arc<Mutex<BTreeSet<u16>>>,
}

static GLOBAL_PORTS: std::sync::OnceLock<Ports> = std::sync::OnceLock::new();

impl Ports {
    pub fn global() -> Ports {
        GLOBAL_PORTS.get_or_init(Ports::default).clone()
    }

    /// A free TCP port that this process has not given before. It is taken
    /// below the kernel's ephemeral range when there is room: stand-ins
    /// (bound to port 0) and outgoing connections draw from that range, so a
    /// port given here and released until the engine binds it cannot be
    /// handed to one of them meanwhile.
    pub fn alloc(&self) -> Result<u16> {
        if let Some((lo, hi)) = below_ephemeral() {
            let span = u32::from(hi - lo);
            // Concurrent runs on one host start at different places.
            let mut at = std::process::id().wrapping_mul(7919) % span;
            for _ in 0..span.min(4000) {
                let p = lo + at as u16;
                at = (at + 1) % span;
                if self.given.lock().unwrap().contains(&p) {
                    continue;
                }
                if std::net::TcpListener::bind(("0.0.0.0", p)).is_ok()
                    && self.given.lock().unwrap().insert(p)
                {
                    return Ok(p);
                }
            }
        }
        for _ in 0..200 {
            let l = std::net::TcpListener::bind("127.0.0.1:0")?;
            let p = l.local_addr()?.port();
            drop(l);
            if self.given.lock().unwrap().insert(p) {
                return Ok(p);
            }
        }
        bail!("no free port")
    }
}

/// `[10000, start of the ephemeral range)`, when that leaves a useful span.
fn below_ephemeral() -> Option<(u16, u16)> {
    let range = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").ok()?;
    let lo: u16 = range.split_whitespace().next()?.parse().ok()?;
    (lo >= 12_000).then_some((10_000, lo))
}

/// A synthetic secret the oracles look for in every observation.
#[derive(Clone, Debug)]
pub struct Canary {
    pub label: String,
    pub value: String,
}

/// A file the scenario handed the engine, for input accounting.
#[derive(Clone, Debug)]
pub struct Input {
    pub instance: String,
    pub source: String,
    pub name: String,
    /// The scenario declared it will not become a load.
    pub ignored: bool,
}

struct Inner {
    env: Arc<RunEnv>,
    scenario: Scenario,
    profile: Profile,
    root: PathBuf,
    artifacts: PathBuf,
    ports: Ports,
    trace: Trace,
    assertions: Mutex<Vec<AssertionRec>>,
    canaries: Mutex<Vec<Canary>>,
    instances: Mutex<Vec<Hie>>,
    servers: Mutex<Vec<Arc<dyn Observed>>>,
    hfs: Mutex<Vec<FakeHfs>>,
    webhooks: Mutex<Vec<FakeWebhook>>,
    idps: Mutex<Vec<FakeIdp>>,
    goldens: Mutex<BTreeMap<String, Value>>,
    transcripts: Mutex<BTreeMap<String, Value>>,
    normalizer: Mutex<Normalizer>,
    inputs: Mutex<Vec<Input>>,
    metric_scrapes: Mutex<Vec<(String, String)>>,
    pg_db: Mutex<Option<String>>,
    notes: Mutex<Vec<String>>,
    secret_key: String,
    /// Origins (aliases) the engine's HFS bearer may reach besides HFS's.
    credential_origins: Mutex<BTreeSet<String>>,
    /// Port aliases for the normaliser and the credential-origin oracle.
    port_names: Mutex<BTreeMap<u16, String>>,
}

/// A scenario's handle on everything it uses. Cheap to clone.
#[derive(Clone)]
pub struct Ctx {
    inner: Arc<Inner>,
}

impl Ctx {
    pub(crate) fn new(
        env: Arc<RunEnv>,
        scenario: Scenario,
        profile: Profile,
        root: PathBuf,
        artifacts: PathBuf,
        pg_db: Option<String>,
    ) -> Ctx {
        let mut normalizer = Normalizer::default();
        normalizer.path(&root.display().to_string(), "<ROOT>");
        normalizer.path(&env.repo.display().to_string(), "<REPO>");
        // A baseline's runtime lives in its own checkout: its paths (in a
        // transform's traceback, say) read the same as the candidate's.
        if let Some(bundle) = env.target.bundle() {
            normalizer.path(&bundle.display().to_string(), "<REPO>");
        }
        use base64::Engine;
        let key: [u8; 32] = rand::random();
        let secret_key = base64::engine::general_purpose::STANDARD.encode(key);
        Ctx {
            inner: Arc::new(Inner {
                env,
                scenario,
                profile,
                root,
                artifacts,
                ports: Ports::global(),
                trace: Trace::default(),
                assertions: Mutex::new(Vec::new()),
                canaries: Mutex::new(Vec::new()),
                instances: Mutex::new(Vec::new()),
                servers: Mutex::new(Vec::new()),
                hfs: Mutex::new(Vec::new()),
                webhooks: Mutex::new(Vec::new()),
                idps: Mutex::new(Vec::new()),
                goldens: Mutex::new(BTreeMap::new()),
                transcripts: Mutex::new(BTreeMap::new()),
                normalizer: Mutex::new(normalizer),
                inputs: Mutex::new(Vec::new()),
                metric_scrapes: Mutex::new(Vec::new()),
                pg_db: Mutex::new(pg_db),
                notes: Mutex::new(Vec::new()),
                secret_key,
                credential_origins: Mutex::new(BTreeSet::new()),
                port_names: Mutex::new(BTreeMap::new()),
            }),
        }
    }

    // ---- identity -------------------------------------------------------

    pub fn scenario(&self) -> &Scenario {
        &self.inner.scenario
    }

    pub fn id(&self) -> &'static str {
        self.inner.scenario.id
    }

    pub fn profile(&self) -> Profile {
        self.inner.profile
    }

    pub fn env(&self) -> &RunEnv {
        &self.inner.env
    }

    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    pub fn artifacts(&self) -> &Path {
        &self.inner.artifacts
    }

    pub fn trace(&self) -> Trace {
        self.inner.trace.clone()
    }

    pub fn note(&self, s: impl Into<String>) {
        self.inner.notes.lock().unwrap().push(s.into());
    }

    pub fn notes(&self) -> Vec<String> {
        self.inner.notes.lock().unwrap().clone()
    }

    pub fn is_postgres(&self) -> bool {
        self.inner.profile.uses_postgres()
    }

    pub fn is_container(&self) -> bool {
        matches!(self.inner.env.target.kind, TargetKind::Image { .. })
    }

    /// The scenario's PostgreSQL database URL (postgres profile only).
    pub fn pg_url(&self) -> Option<String> {
        self.inner.pg_db.lock().unwrap().clone()
    }

    /// The scenario's secret key (base64 of 32 random bytes).
    pub fn secret_key(&self) -> String {
        self.inner.secret_key.clone()
    }

    pub fn ports(&self) -> &Ports {
        &self.inner.ports
    }

    /// A free port, named for the normaliser (`<PORT:name>`).
    pub fn port(&self, name: &str) -> Result<u16> {
        let p = self.inner.ports.alloc()?;
        self.name_port(p, name);
        Ok(p)
    }

    pub fn name_port(&self, port: u16, name: &str) {
        self.inner
            .port_names
            .lock()
            .unwrap()
            .insert(port, name.to_string());
        self.inner.normalizer.lock().unwrap().port(port, name);
    }

    pub fn port_names(&self) -> BTreeMap<u16, String> {
        self.inner.port_names.lock().unwrap().clone()
    }

    // ---- fixtures -------------------------------------------------------

    pub fn fixture_path(&self, rel: &str) -> PathBuf {
        self.inner.env.repo.join("verify/fixtures").join(rel)
    }

    pub fn fixture(&self, rel: &str) -> Result<Vec<u8>> {
        let p = self.fixture_path(rel);
        std::fs::read(&p).with_context(|| format!("reading fixture {}", p.display()))
    }

    pub fn fixture_str(&self, rel: &str) -> Result<String> {
        Ok(String::from_utf8(self.fixture(rel)?)?)
    }

    /// The workspace's bundled file (`transforms/lab_results.py`, `examples/...`).
    pub fn repo_file(&self, rel: &str) -> Result<Vec<u8>> {
        let base = self
            .inner
            .env
            .target
            .bundle()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| self.inner.env.repo.clone());
        let p = base.join(rel);
        std::fs::read(&p).with_context(|| format!("reading {}", p.display()))
    }

    // ---- stand-ins ------------------------------------------------------

    pub fn fake_bind(&self) -> &str {
        &self.inner.env.fake_bind
    }

    pub fn engine_host(&self) -> &str {
        &self.inner.env.engine_host
    }

    /// Registers a stand-in's journal for the oracles and the artifacts, and
    /// names its port.
    pub fn observe(&self, server: &Server) {
        self.name_port(server.port(), &server.name);
        self.inner
            .servers
            .lock()
            .unwrap()
            .push(Arc::new(server.clone()));
    }

    pub fn servers(&self) -> Vec<Arc<dyn Observed>> {
        self.inner.servers.lock().unwrap().clone()
    }

    pub async fn fake_hfs(&self) -> Result<FakeHfs> {
        let hfs = FakeHfs::start(self.fake_bind(), self.engine_host()).await?;
        self.observe(&hfs.base);
        self.observe(&hfs.status);
        self.observe(&hfs.receipts);
        self.inner.hfs.lock().unwrap().push(hfs.clone());
        Ok(hfs)
    }

    pub fn hfs_list(&self) -> Vec<FakeHfs> {
        self.inner.hfs.lock().unwrap().clone()
    }

    pub async fn fake_webhook(&self) -> Result<FakeWebhook> {
        let w = FakeWebhook::start(self.fake_bind(), self.engine_host()).await?;
        self.observe(&w.server);
        self.inner.webhooks.lock().unwrap().push(w.clone());
        Ok(w)
    }

    pub fn webhooks(&self) -> Vec<FakeWebhook> {
        self.inner.webhooks.lock().unwrap().clone()
    }

    /// The identity provider; its client secret becomes a canary.
    pub async fn fake_idp(&self) -> Result<FakeIdp> {
        let secret = self.canary("idp-client-secret");
        let idp = FakeIdp::start(self.fake_bind(), self.engine_host(), &secret).await?;
        self.observe(&idp.server);
        self.inner.idps.lock().unwrap().push(idp.clone());
        Ok(idp)
    }

    pub fn idps(&self) -> Vec<FakeIdp> {
        self.inner.idps.lock().unwrap().clone()
    }

    /// The engine's HFS bearer may also reach this stand-in (by name).
    pub fn allow_credential_origin(&self, server_name: &str) {
        self.inner
            .credential_origins
            .lock()
            .unwrap()
            .insert(server_name.to_string());
    }

    pub fn credential_origins(&self) -> BTreeSet<String> {
        self.inner.credential_origins.lock().unwrap().clone()
    }

    // ---- canaries -------------------------------------------------------

    /// A synthetic secret, unique to this run, that no observation may show
    /// except where the scenario allows it.
    pub fn canary(&self, label: &str) -> String {
        let value = format!("hvcanary{:016x}{}", rand::random::<u64>(), label.len());
        self.inner.canaries.lock().unwrap().push(Canary {
            label: label.to_string(),
            value: value.clone(),
        });
        self.inner
            .normalizer
            .lock()
            .unwrap()
            .literal(&value, &format!("<CANARY:{label}>"));
        value
    }

    pub fn canaries(&self) -> Vec<Canary> {
        self.inner.canaries.lock().unwrap().clone()
    }

    // ---- instances ------------------------------------------------------

    /// Starts describing an engine instance named `name` (`hie`, `hie-b`).
    pub fn hie(&self, name: &str) -> InstanceBuilder {
        InstanceBuilder::new(self.clone(), name)
    }

    pub fn instances(&self) -> Vec<Hie> {
        self.inner.instances.lock().unwrap().clone()
    }

    pub(crate) fn add_instance(&self, h: Hie) {
        self.inner.instances.lock().unwrap().push(h);
    }

    // ---- inputs ---------------------------------------------------------

    /// Writes a file into an instance (atomically) and records it as an
    /// input of `source` that must end as a load.
    pub async fn drop_file(&self, hie: &Hie, source: &str, rel: &str, bytes: &[u8]) -> Result<()> {
        hie.write_file(rel, bytes).await?;
        let name = rel.rsplit('/').next().unwrap_or(rel).to_string();
        self.inner.inputs.lock().unwrap().push(Input {
            instance: hie.name().to_string(),
            source: source.to_string(),
            name,
            ignored: false,
        });
        Ok(())
    }

    /// Records an input that is expected not to become a load (a pattern
    /// mismatch, a paused source).
    pub fn expect_ignored(&self, source: &str, name: &str) {
        let mut inputs = self.inner.inputs.lock().unwrap();
        for i in inputs.iter_mut() {
            if i.source == source && i.name == name {
                i.ignored = true;
            }
        }
    }

    pub fn inputs(&self) -> Vec<Input> {
        self.inner.inputs.lock().unwrap().clone()
    }

    // ---- metrics --------------------------------------------------------

    /// Scrapes `/metrics` and keeps the text for the monotonicity oracle.
    pub async fn metrics(&self, hie: &Hie) -> Result<String> {
        let r = hie.get("/metrics").await?;
        let text = r.text();
        self.inner
            .metric_scrapes
            .lock()
            .unwrap()
            .push((hie.name().to_string(), text.clone()));
        Ok(text)
    }

    pub fn metric_scrapes(&self) -> Vec<(String, String)> {
        self.inner.metric_scrapes.lock().unwrap().clone()
    }

    // ---- assertions -----------------------------------------------------

    fn record(&self, name: &str, passed: bool) {
        self.inner.assertions.lock().unwrap().push(AssertionRec {
            name: name.to_string(),
            passed,
        });
    }

    pub fn assertions(&self) -> Vec<AssertionRec> {
        self.inner.assertions.lock().unwrap().clone()
    }

    /// A named assertion. Its name is what `capabilities.toml` maps to.
    #[track_caller]
    pub fn check(&self, name: &str, cond: bool, msg: impl std::fmt::Display) -> Result<()> {
        let loc = std::panic::Location::caller();
        self.record(name, cond);
        if cond {
            Ok(())
        } else {
            Err(Failure::new(FailureKind::Assertion, msg.to_string())
                .named(name)
                .at(format!("{}:{}", loc.file(), loc.line()))
                .into())
        }
    }

    /// A named equality assertion with a JSON-path diff.
    #[track_caller]
    pub fn check_eq<T: serde::Serialize + PartialEq + std::fmt::Debug>(
        &self,
        name: &str,
        actual: T,
        expected: T,
    ) -> Result<()> {
        let loc = std::panic::Location::caller();
        let ok = actual == expected;
        self.record(name, ok);
        if ok {
            return Ok(());
        }
        let a = serde_json::to_value(&actual).unwrap_or(Value::Null);
        let e = serde_json::to_value(&expected).unwrap_or(Value::Null);
        let diff = crate::diff::json_diff(&e, &a);
        Err(Failure::new(
            FailureKind::Assertion,
            format!("expected {expected:?}, got {actual:?}"),
        )
        .named(name)
        .at(format!("{}:{}", loc.file(), loc.line()))
        .diff(diff)
        .into())
    }

    /// A named assertion that every member of `expected` appears in `actual`
    /// with the same value (objects compared recursively; arrays exactly).
    #[track_caller]
    pub fn check_subset(&self, name: &str, actual: &Value, expected: &Value) -> Result<()> {
        let loc = std::panic::Location::caller();
        let mut diffs = Vec::new();
        crate::diff::subset_diff("$", expected, actual, &mut diffs);
        let ok = diffs.is_empty();
        self.record(name, ok);
        if ok {
            return Ok(());
        }
        Err(
            Failure::new(FailureKind::Assertion, "the answer lacks expected members")
                .named(name)
                .at(format!("{}:{}", loc.file(), loc.line()))
                .diff(diffs)
                .into(),
        )
    }

    /// Records a named assertion as passed without a condition (used when a
    /// previous step already proved it, such as an awaited condition).
    pub fn passed(&self, name: &str) {
        self.record(name, true);
    }

    // ---- waiting --------------------------------------------------------

    /// Polls `probe` until it yields `Some`, with a monotonic deadline. Never
    /// a bare sleep: the probe reads a public condition.
    #[track_caller]
    pub fn wait_until<'a, T, F, Fut>(
        &'a self,
        what: &'a str,
        limit: Duration,
        mut probe: F,
    ) -> impl Future<Output = Result<T>> + Send + 'a
    where
        T: Send + 'a,
        F: FnMut() -> Fut + Send + 'a,
        Fut: Future<Output = Result<Option<T>>> + Send + 'a,
    {
        let loc = std::panic::Location::caller();
        async move {
            let deadline = Instant::now() + limit;
            let mut last_err = None;
            let mut delay = Duration::from_millis(20);
            loop {
                // A probe still running at the deadline does not count: a
                // condition met only after it is not met in time.
                let left = deadline.saturating_duration_since(Instant::now());
                match tokio::time::timeout(left, probe()).await {
                    Ok(Ok(Some(v))) => return Ok(v),
                    Ok(Ok(None)) => {}
                    Ok(Err(e)) => last_err = Some(format!("{e:#}")),
                    Err(_) => last_err = Some("a probe was still running at the deadline".into()),
                }
                if Instant::now() >= deadline {
                    let mut msg = format!("timed out after {limit:?} waiting for {what}");
                    if let Some(e) = last_err {
                        msg.push_str(&format!(" (last error: {e})"));
                    }
                    return Err(Failure::timeout(msg)
                        .named(format!("wait:{what}"))
                        .at(format!("{}:{}", loc.file(), loc.line()))
                        .into());
                }
                tokio::time::sleep(delay.min(deadline.saturating_duration_since(Instant::now())))
                    .await;
                delay = (delay * 2).min(Duration::from_millis(200));
            }
        }
    }

    /// Waits until every load of `source` is settled (not `processing` or
    /// `unpacked`) and there are at least `min` of them. Returns the loads.
    pub async fn wait_loads_settled(
        &self,
        hie: &Hie,
        source: &str,
        min: usize,
        limit: Duration,
    ) -> Result<Vec<Value>> {
        let what = format!("{min} settled load(s) of {source}");
        let h = hie.clone();
        let source = source.to_string();
        self.wait_until(&what, limit, move || {
            let h = h.clone();
            let source = source.clone();
            async move {
                let v = h
                    .get_json(&format!("/api/sources/{source}/loads?limit=1000"))
                    .await?;
                let loads = v
                    .get("loads")
                    .and_then(Value::as_array)
                    .cloned()
                    .or_else(|| v.as_array().cloned())
                    .unwrap_or_default();
                let settled = loads.iter().all(|l| {
                    !matches!(l["status"].as_str(), Some("processing") | Some("unpacked"))
                });
                Ok((loads.len() >= min && settled).then_some(loads))
            }
        })
        .await
    }

    /// Waits until a log line of `hie` contains `needle`.
    pub async fn wait_log(&self, hie: &Hie, needle: &str, limit: Duration) -> Result<()> {
        let what = format!("log line containing {needle:?}");
        let h = hie.clone();
        let n = needle.to_string();
        self.wait_until(&what, limit, move || {
            let h = h.clone();
            let n = n.clone();
            async move { Ok(h.log().contains(&n).then_some(())) }
        })
        .await
    }

    // ---- goldens and transcripts ---------------------------------------

    /// Normalises `value` with this scenario's aliases.
    pub fn normalize(&self, value: &Value) -> Value {
        self.inner.normalizer.lock().unwrap().normalize(value)
    }

    pub fn normalize_str(&self, s: &str) -> String {
        self.inner.normalizer.lock().unwrap().normalize_str(s)
    }

    /// Names a value for the normaliser (`<SHA256:lab_results.py>`).
    pub fn alias(&self, raw: &str, alias: &str) {
        self.inner.normalizer.lock().unwrap().literal(raw, alias);
    }

    /// Records a normalised transcript compared with
    /// `verify/goldens/<scenario>.snap.json` (and kept for differential runs).
    pub fn golden(&self, name: &str, value: Value) {
        let n = self.normalize(&value);
        self.inner
            .goldens
            .lock()
            .unwrap()
            .insert(name.to_string(), n.clone());
        self.inner
            .transcripts
            .lock()
            .unwrap()
            .insert(format!("golden.{name}"), n);
    }

    /// Records a normalised transcript for differential runs only.
    pub fn transcript(&self, name: &str, value: Value) {
        let n = self.normalize(&value);
        self.inner
            .transcripts
            .lock()
            .unwrap()
            .insert(name.to_string(), n);
    }

    pub fn goldens(&self) -> BTreeMap<String, Value> {
        self.inner.goldens.lock().unwrap().clone()
    }

    pub fn transcripts(&self) -> BTreeMap<String, Value> {
        self.inner.transcripts.lock().unwrap().clone()
    }

    // ---- clock ----------------------------------------------------------

    /// The fake clock of an instance started with `.faketime(...)`.
    pub fn clock(&self, hie: &Hie) -> FakeClock {
        FakeClock {
            file: hie.path("faketime.rc"),
        }
    }
}

/// Controls `libfaketime` for one instance through its timestamp file. The
/// offset is relative to the real clock, so time keeps running.
#[derive(Clone)]
pub struct FakeClock {
    file: PathBuf,
}

impl FakeClock {
    /// Makes the instance's wall clock read `at` now.
    pub fn set(&self, at: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let offset = at - chrono::Utc::now();
        let secs = offset.num_milliseconds() as f64 / 1000.0;
        // The engine reads the file on every clock call: it must never see
        // it empty, so the new offset replaces it whole.
        let tmp = self.file.with_extension("rc.tmp");
        std::fs::write(&tmp, format!("{secs:+.3}s\n"))?;
        std::fs::rename(&tmp, &self.file)?;
        Ok(())
    }

    /// Moves the instance's clock forward by `d` from where it is.
    pub fn advance(&self, d: Duration) -> Result<()> {
        let now = self.now()?;
        self.set(now + chrono::Duration::from_std(d)?)
    }

    /// What the instance's clock reads now.
    pub fn now(&self) -> Result<chrono::DateTime<chrono::Utc>> {
        let text = std::fs::read_to_string(&self.file).unwrap_or_default();
        let secs: f64 = text.trim().trim_end_matches('s').parse().unwrap_or(0.0);
        Ok(chrono::Utc::now() + chrono::Duration::milliseconds((secs * 1000.0) as i64))
    }
}

/// Describes one engine instance before it starts.
pub struct InstanceBuilder {
    cx: Ctx,
    name: String,
    yaml: serde_yaml::Mapping,
    sources: Vec<(String, String)>,
    files: Vec<(String, Vec<u8>)>,
    env: BTreeMap<String, String>,
    remove_env: Vec<String>,
    args: Vec<String>,
    faketime: Option<chrono::DateTime<chrono::Utc>>,
    log: Option<String>,
    bin: Option<PathBuf>,
    wait_ready: bool,
    share_dir: Option<Hie>,
    own_port: bool,
    docker_args: Vec<String>,
    copy_transforms: bool,
    observer: Option<crate::instance::Observer>,
}

impl InstanceBuilder {
    fn new(cx: Ctx, name: &str) -> InstanceBuilder {
        let mut yaml = serde_yaml::Mapping::new();
        yaml.insert("fhir_base_url".into(), "http://127.0.0.1:9".into());
        yaml.insert("database".into(), "data/hie.db".into());
        yaml.insert("sources_dir".into(), "sources".into());
        yaml.insert("transforms_dir".into(), "transforms".into());
        yaml.insert("python".into(), "python3".into());
        let mut dest = serde_yaml::Mapping::new();
        dest.insert("probe_seconds".into(), 0.into());
        yaml.insert("destination".into(), dest.into());
        InstanceBuilder {
            cx,
            name: name.to_string(),
            yaml,
            sources: Vec::new(),
            files: Vec::new(),
            env: BTreeMap::new(),
            remove_env: Vec::new(),
            args: vec!["run".into()],
            faketime: None,
            log: None,
            bin: None,
            wait_ready: true,
            share_dir: None,
            own_port: true,
            docker_args: Vec::new(),
            copy_transforms: true,
            observer: None,
        }
    }

    /// The token the guard reads this instance's API with, when the
    /// instance requires bearer tokens (minted at each read).
    pub fn observer(mut self, mint: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.observer = Some(Arc::new(mint));
        self
    }

    /// Delivers to this stand-in (`fhir_base_url`).
    pub fn hfs(mut self, hfs: &FakeHfs) -> Self {
        self.yaml
            .insert("fhir_base_url".into(), hfs.engine_url().into());
        self
    }

    /// Sets a top-level or dotted key of `hie.yaml` (`destination.probe_seconds`).
    pub fn set(mut self, key: &str, value: impl Into<serde_yaml::Value>) -> Self {
        set_path(&mut self.yaml, key, value.into());
        self
    }

    /// Removes a key of `hie.yaml`.
    pub fn unset(mut self, key: &str) -> Self {
        self.yaml.remove(key);
        self
    }

    /// Replaces the whole `hie.yaml` (the harness still sets `listen`).
    pub fn yaml_text(mut self, text: &str) -> Self {
        self.yaml = serde_yaml::from_str(text).expect("valid YAML for hie.yaml");
        self
    }

    /// A source definition file `sources/<file>` (YAML text).
    pub fn source_file(mut self, file: &str, yaml: &str) -> Self {
        self.sources.push((file.to_string(), yaml.to_string()));
        self
    }

    /// A source definition `sources/<id>.yaml` from JSON.
    pub fn source(self, def: Value) -> Self {
        let id = def["id"].as_str().expect("source id").to_string();
        let text = serde_yaml::to_string(&def).expect("yaml");
        self.source_file(&format!("{id}.yaml"), &text)
    }

    /// Any other file in the instance directory before start.
    pub fn file(mut self, rel: &str, bytes: impl Into<Vec<u8>>) -> Self {
        self.files.push((rel.to_string(), bytes.into()));
        self
    }

    pub fn env(mut self, k: &str, v: &str) -> Self {
        self.env.insert(k.to_string(), v.to_string());
        self
    }

    /// Leaves a variable the harness would set by default unset.
    pub fn no_env(mut self, k: &str) -> Self {
        self.remove_env.push(k.to_string());
        self
    }

    pub fn args(mut self, args: &[&str]) -> Self {
        self.args = args.iter().map(|s| s.to_string()).collect();
        self
    }

    /// Runs under `libfaketime`, the wall clock starting at `at`.
    pub fn faketime(mut self, at: chrono::DateTime<chrono::Utc>) -> Self {
        self.faketime = Some(at);
        self
    }

    pub fn log(mut self, filter: &str) -> Self {
        self.log = Some(filter.to_string());
        self
    }

    /// Another binary (the `no-secrets` build, a baseline).
    pub fn binary(mut self, bin: PathBuf) -> Self {
        self.bin = Some(bin);
        self
    }

    /// Do not wait for `/health` (a start expected to fail).
    pub fn no_wait(mut self) -> Self {
        self.wait_ready = false;
        self
    }

    /// The configuration's own `listen` stays as given.
    pub fn fixed_listen(mut self) -> Self {
        self.own_port = false;
        self
    }

    /// Uses the directory of another instance (same sources and data).
    pub fn same_dir_as(mut self, other: &Hie) -> Self {
        self.share_dir = Some(other.clone());
        self
    }

    pub fn docker_arg(mut self, a: &str) -> Self {
        self.docker_args.push(a.to_string());
        self
    }

    /// Leaves `transforms/` empty.
    pub fn no_transforms(mut self) -> Self {
        self.copy_transforms = false;
        self
    }

    fn engine_path(&self, dir: &Path, rel: &str) -> String {
        if self.cx.is_container() {
            format!("{CONTAINER_WORK}/{rel}")
        } else {
            dir.join(rel).display().to_string()
        }
    }

    /// Prepares the directory and environment without starting.
    pub async fn prepare(self) -> Result<Hie> {
        let cx = self.cx.clone();
        let dir = match &self.share_dir {
            Some(h) => h.dir().to_path_buf(),
            None => cx.root().join(&self.name),
        };
        for d in ["sources", "transforms", "data", "inbox", "tmp"] {
            std::fs::create_dir_all(dir.join(d))?;
        }
        if self.share_dir.is_none() && self.copy_transforms {
            let bundle_transforms = cx
                .env()
                .target
                .bundle()
                .map(|b| b.join("transforms"))
                .unwrap_or_else(|| cx.env().repo.join("transforms"));
            copy_dir_files(&bundle_transforms, &dir.join("transforms"))?;
            let extra = cx.env().repo.join("verify/fixtures/transforms");
            if extra.is_dir() {
                copy_dir_files(&extra, &dir.join("transforms"))?;
            }
        }
        for (file, text) in &self.sources {
            std::fs::write(dir.join("sources").join(file), text)?;
        }
        for (rel, bytes) in &self.files {
            let p = dir.join(rel);
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(p, bytes)?;
        }

        let mut env = BTreeMap::new();
        env.insert(
            "PATH".into(),
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".into(),
        );
        env.insert("LANG".into(), "C.UTF-8".into());
        env.insert("NO_COLOR".into(), "1".into());
        env.insert("TMPDIR".into(), self.engine_path(&dir, "tmp"));
        env.insert("HOME".into(), self.engine_path(&dir, "tmp"));
        env.insert(
            "HIE_LOG".into(),
            self.log
                .clone()
                .unwrap_or_else(|| cx.env().log_level.clone()),
        );
        env.insert("HIE_INSTANCE_ID".into(), format!("hv-{}", self.name));
        if let Some(b) = cx.env().target.bundle() {
            env.insert(
                "HIE_RUNTIME_DIR".into(),
                b.join("hie_runtime").display().to_string(),
            );
        }
        if cx.is_postgres() {
            if let Some(url) = cx.pg_url() {
                env.insert("HIE_DATABASE_URL".into(), url);
            }
            env.insert("HIE_SECRET_KEY".into(), cx.secret_key());
        }
        if let Some(at) = self.faketime {
            let lib = cx.env().faketime_lib.clone().ok_or_else(|| {
                Failure::setup("libfaketime is required by this scenario and was not found (install faketime / libfaketime)")
            })?;
            let clock = FakeClock {
                file: dir.join("faketime.rc"),
            };
            clock.set(at)?;
            env.insert("LD_PRELOAD".into(), lib.display().to_string());
            env.insert(
                "FAKETIME_TIMESTAMP_FILE".into(),
                self.engine_path(&dir, "faketime.rc"),
            );
            env.insert("FAKETIME_NO_CACHE".into(), "1".into());
            env.insert("FAKETIME_DONT_FAKE_MONOTONIC".into(), "1".into());
            env.insert("FAKETIME_DONT_RESET".into(), "1".into());
        }
        for k in &self.remove_env {
            env.remove(k);
        }
        for (k, v) in &self.env {
            env.insert(k.clone(), v.clone());
        }

        let (mode, port) = match &cx.env().target.kind {
            TargetKind::Binary { bin, .. } => {
                let bin = match (&self.bin, cx.profile()) {
                    (Some(b), _) => b.clone(),
                    (None, Profile::NoSecrets) => {
                        cx.env().target.no_secrets_bin.clone().ok_or_else(|| {
                            Failure::setup(
                                "the no-secrets profile needs a --no-default-features build",
                            )
                        })?
                    }
                    (None, _) => bin.clone(),
                };
                (Mode::Local { bin }, cx.port(&self.name)?)
            }
            // The host port is chosen here and published explicitly, so the
            // configuration's public_url can name it before the start.
            TargetKind::Image { tag } => (
                Mode::Docker {
                    image: tag.clone(),
                    remote: crate::target::docker::is_remote(),
                },
                cx.port(&self.name)?,
            ),
        };
        let launch = Launch {
            mode,
            args: self.args.clone(),
            env,
            yaml: self.yaml.clone(),
            own_port: self.own_port,
            wait_ready: self.wait_ready,
            docker_args: self.docker_args.clone(),
        };
        let hie = Hie::new(
            &self.name,
            dir,
            cx.artifacts().to_path_buf(),
            launch,
            port,
            cx.trace(),
            cx.ports().clone(),
        );
        if let Some(m) = &self.observer {
            hie.set_observer(m.clone());
        }
        cx.add_instance(hie.clone());
        Ok(hie)
    }

    /// Prepares and starts the instance, waiting for `/health`.
    pub async fn start(self) -> Result<Hie> {
        let hie = self.prepare().await?;
        hie.start().await?;
        Ok(hie)
    }

    /// Runs the binary to completion with these settings (`check`,
    /// `--help`, `--version`), returning status, stdout and stderr.
    pub async fn run_to_end(self) -> Result<CmdOutput> {
        let cx = self.cx.clone();
        let hie = self.prepare().await?;
        let launch = hie.launch();
        let mut yaml = launch.yaml.clone();
        if launch.own_port {
            let p = hie.port();
            yaml.insert("listen".into(), format!("127.0.0.1:{p}").into());
        }
        std::fs::write(hie.path("hie.yaml"), serde_yaml::to_string(&yaml)?)?;
        let out = match &launch.mode {
            Mode::Local { bin } => {
                let mut args = vec!["--config".to_string(), "hie.yaml".to_string()];
                args.extend(launch.args.iter().cloned());
                crate::target::binary::run_to_end(bin, &args, hie.dir(), &launch.env).await?
            }
            Mode::Docker { image, remote } => {
                // A remote daemon cannot mount this directory: create the
                // container, copy the directory in, then run it attached.
                let mut a: Vec<String> = vec![
                    if *remote { "create" } else { "run" }.into(),
                    "--label".into(),
                    "hie-verify=1".into(),
                    "-w".into(),
                    CONTAINER_WORK.into(),
                    "-e".into(),
                    format!("HIE_CONFIG={CONTAINER_WORK}/hie.yaml"),
                ];
                if !remote {
                    a.push("--rm".into());
                    a.push("-v".into());
                    a.push(format!("{}:{CONTAINER_WORK}", hie.dir().display()));
                }
                for (k, v) in &launch.env {
                    a.push("-e".into());
                    a.push(format!("{k}={v}"));
                }
                a.extend(launch.docker_args.iter().cloned());
                a.push(image.clone());
                a.extend(launch.args.iter().cloned());
                if *remote {
                    let refs: Vec<&str> = a.iter().map(String::as_str).collect();
                    let id = crate::target::docker::run(&refs).await?;
                    let copied = crate::target::docker::run(&[
                        "cp",
                        &format!("{}/.", hie.dir().display()),
                        &format!("{id}:{CONTAINER_WORK}"),
                    ])
                    .await;
                    let out = match copied {
                        Ok(_) => crate::target::docker::docker()
                            .args(["start", "-a", &id])
                            .output()
                            .await
                            .map_err(anyhow::Error::from),
                        Err(e) => Err(e),
                    };
                    let code =
                        crate::target::docker::run(&["inspect", "-f", "{{.State.ExitCode}}", &id])
                            .await
                            .ok()
                            .and_then(|c| c.parse::<i32>().ok());
                    crate::target::docker::remove(&id).await;
                    let mut out = out?;
                    if let Some(c) = code {
                        use std::os::unix::process::ExitStatusExt;
                        out.status = std::process::ExitStatus::from_raw(c << 8);
                    }
                    out
                } else {
                    crate::target::docker::docker().args(&a).output().await?
                }
            }
        };
        let res = CmdOutput {
            code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: crate::target::strip_ansi(&String::from_utf8_lossy(&out.stderr)),
        };
        std::fs::write(
            cx.artifacts().join(format!("{}.cmd.txt", hie.name())),
            format!(
                "args: {:?}\nexit: {:?}\n--- stdout\n{}\n--- stderr\n{}\n",
                launch.args, res.code, res.stdout, res.stderr
            ),
        )?;
        for line in res.stderr.lines().chain(res.stdout.lines()) {
            hie.log().push(line.to_string());
        }
        Ok(res)
    }
}

/// What a command that ran to its end printed.
#[derive(Clone, Debug)]
pub struct CmdOutput {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl CmdOutput {
    pub fn all(&self) -> String {
        format!("{}{}", self.stdout, self.stderr)
    }
}

fn set_path(map: &mut serde_yaml::Mapping, key: &str, value: serde_yaml::Value) {
    match key.split_once('.') {
        None => {
            map.insert(key.into(), value);
        }
        Some((head, rest)) => {
            let entry = map
                .entry(head.into())
                .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
            if !entry.is_mapping() {
                *entry = serde_yaml::Value::Mapping(Default::default());
            }
            set_path(entry.as_mapping_mut().unwrap(), rest, value);
        }
    }
}

fn copy_dir_files(from: &Path, to: &Path) -> Result<()> {
    if !from.is_dir() {
        return Ok(());
    }
    for e in std::fs::read_dir(from)? {
        let e = e?;
        if e.file_type()?.is_file() {
            std::fs::copy(e.path(), to.join(e.file_name()))?;
        }
    }
    Ok(())
}

/// A source definition for a folder of CSV lab results, with fast settings.
pub fn lab_folder_source(id: &str) -> Value {
    json!({
        "id": id,
        "name": format!("Lab {id}"),
        "source": {"type": "folder", "path": format!("inbox/{id}"), "pattern": "*.csv",
                   "poll_seconds": 1, "min_file_age_ms": 0},
        "format": "csv",
        "transform": "transforms/lab_results.py",
        "delivery": {"batch_size": 100, "initial_backoff_ms": 100, "max_backoff_ms": 400,
                     "alert_after_attempts": 3}
    })
}
