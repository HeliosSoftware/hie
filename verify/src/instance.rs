//! One running engine: its directory, process or container, API client, log,
//! and how it stopped.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use crate::report::Failure;
use crate::target::{ApiClient, Body, LogBuf, Resp, Trace, binary, docker};

/// How an instance is run.
#[derive(Clone, Debug)]
pub enum Mode {
    Local { bin: PathBuf },
    Docker { image: String, remote: bool },
}

/// Everything needed to (re)start an instance.
#[derive(Clone, Debug)]
pub struct Launch {
    pub mode: Mode,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    /// The engine's `hie.yaml`, rewritten with the port on each start.
    pub yaml: serde_yaml::Mapping,
    /// Whether the harness chose `listen` (and may move it on a collision).
    pub own_port: bool,
    pub wait_ready: bool,
    /// Container: extra `docker run` arguments (mounts, env files).
    pub docker_args: Vec<String>,
}

/// How a run of the process ended.
#[derive(Clone, Debug)]
pub struct ExitRec {
    pub how: &'static str,
    pub code: Option<i32>,
    pub signal: Option<i32>,
    pub took: Duration,
    pub clean: bool,
}

enum Proc {
    Local(tokio::process::Child),
    Docker(String),
}

struct Inner {
    name: String,
    dir: PathBuf,
    artifacts: PathBuf,
    launch: Mutex<Launch>,
    port: Mutex<u16>,
    api: Mutex<ApiClient>,
    log: LogBuf,
    proc: tokio::sync::Mutex<Option<Proc>>,
    exits: Mutex<Vec<ExitRec>>,
    trace: Trace,
    ports: crate::harness::Ports,
    starts: Mutex<u32>,
    observer: Mutex<Option<Observer>>,
}

/// Mints the token the guard reads an auth-enabled instance with.
pub type Observer = Arc<dyn Fn() -> String + Send + Sync>;

/// A handle on one engine instance. Cheap to clone.
#[derive(Clone)]
pub struct Hie {
    inner: Arc<Inner>,
}

/// The container port the engine listens on inside the image.
pub const CONTAINER_PORT: u16 = 8090;
/// Where an instance's directory is mounted or copied in a container.
pub const CONTAINER_WORK: &str = "/hie/work";

impl Hie {
    pub(crate) fn new(
        name: &str,
        dir: PathBuf,
        artifacts: PathBuf,
        launch: Launch,
        port: u16,
        trace: Trace,
        ports: crate::harness::Ports,
    ) -> Hie {
        // A container on a remote daemon publishes its port there.
        let host = match launch.mode {
            Mode::Docker { .. } => docker::daemon_host(),
            Mode::Local { .. } => "127.0.0.1".to_string(),
        };
        let api = ApiClient::new(name, format!("http://{host}:{port}"), trace.clone());
        Hie {
            inner: Arc::new(Inner {
                name: name.to_string(),
                dir,
                artifacts,
                launch: Mutex::new(launch),
                port: Mutex::new(port),
                api: Mutex::new(api),
                log: LogBuf::default(),
                proc: tokio::sync::Mutex::new(None),
                exits: Mutex::new(Vec::new()),
                trace,
                ports,
                starts: Mutex::new(0),
                observer: Mutex::new(None),
            }),
        }
    }

    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// The instance's directory: `hie.yaml`, `sources/`, `transforms/`,
    /// `data/`, `inbox/`, `tmp/` (its `TMPDIR`).
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    pub fn path(&self, rel: &str) -> PathBuf {
        self.inner.dir.join(rel)
    }

    pub fn port(&self) -> u16 {
        *self.inner.port.lock().unwrap()
    }

    pub fn url(&self) -> String {
        self.api().base
    }

    pub fn api(&self) -> ApiClient {
        self.inner.api.lock().unwrap().clone()
    }

    pub fn log(&self) -> &LogBuf {
        &self.inner.log
    }

    pub fn log_file(&self) -> PathBuf {
        self.inner
            .artifacts
            .join(format!("{}.log", self.inner.name))
    }

    pub fn exits(&self) -> Vec<ExitRec> {
        self.inner.exits.lock().unwrap().clone()
    }

    pub fn starts(&self) -> u32 {
        *self.inner.starts.lock().unwrap()
    }

    pub fn launch(&self) -> Launch {
        self.inner.launch.lock().unwrap().clone()
    }

    /// Changes the configuration or environment for the next start.
    pub fn update_launch(&self, f: impl FnOnce(&mut Launch)) {
        f(&mut self.inner.launch.lock().unwrap());
    }

    pub fn is_container(&self) -> bool {
        matches!(self.launch().mode, Mode::Docker { .. })
    }

    /// The same API with a bearer token.
    pub fn as_token(&self, token: &str) -> ApiClient {
        self.api().with_token(token)
    }

    /// How the guard gets a token for this instance's API (an instance that
    /// requires bearer tokens).
    pub fn set_observer(&self, mint: Observer) {
        *self.inner.observer.lock().unwrap() = Some(mint);
    }

    /// The API the guard reads with: a fresh observer token when the
    /// instance requires one.
    pub fn observer_api(&self) -> ApiClient {
        let mint = self.inner.observer.lock().unwrap().clone();
        match mint {
            Some(m) => self.api().with_token(m()),
            None => self.api(),
        }
    }

    pub async fn get(&self, path: &str) -> Result<Resp> {
        self.api().get(path).await
    }
    pub async fn post(&self, path: &str, v: Value) -> Result<Resp> {
        self.api().post(path, v).await
    }
    pub async fn post_empty(&self, path: &str) -> Result<Resp> {
        self.api().post_empty(path).await
    }
    pub async fn put(&self, path: &str, v: Value) -> Result<Resp> {
        self.api().put(path, v).await
    }
    pub async fn delete(&self, path: &str) -> Result<Resp> {
        self.api().delete(path).await
    }
    pub async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<Body>,
        headers: &[(&str, &str)],
    ) -> Result<Resp> {
        self.api().send(method, path, body, headers).await
    }

    /// `GET` answering 200 with JSON.
    pub async fn get_json(&self, path: &str) -> Result<Value> {
        let r = self.get(path).await?;
        if r.status != 200 {
            bail!(
                "GET {path} on {} answered {}: {}",
                self.name(),
                r.status,
                r.text().chars().take(400).collect::<String>()
            );
        }
        r.json()
    }

    /// `POST /api/sources/{id}/check-now`, returning the check id.
    pub async fn check_now(&self, source: &str) -> Result<i64> {
        let r = self
            .post_empty(&format!("/api/sources/{source}/check-now"))
            .await?;
        if r.status != 202 {
            bail!("check-now {source} answered {}: {}", r.status, r.text());
        }
        Ok(r.json()?["check_id"].as_i64().unwrap_or_default())
    }

    /// Writes the configuration with the current port.
    fn write_config(&self, launch: &Launch, port: u16) -> Result<()> {
        let mut yaml = launch.yaml.clone();
        if launch.own_port {
            let (listen, public) = match launch.mode {
                Mode::Local { .. } => (
                    format!("127.0.0.1:{port}"),
                    format!("http://127.0.0.1:{port}"),
                ),
                Mode::Docker { .. } => (
                    format!("0.0.0.0:{CONTAINER_PORT}"),
                    // The consumer reaches the engine at the published port.
                    format!("http://{}:{port}", crate::target::docker::daemon_host()),
                ),
            };
            yaml.insert("listen".into(), listen.into());
            if !yaml.contains_key("public_url") {
                yaml.insert("public_url".into(), public.into());
            }
        }
        let text = serde_yaml::to_string(&yaml)?;
        std::fs::write(self.path("hie.yaml"), text)?;
        Ok(())
    }

    /// Starts the process (or container) and waits until `/health` answers,
    /// moving to a new port when the chosen one was taken meanwhile.
    pub async fn start(&self) -> Result<()> {
        let launch = self.launch();
        for attempt in 0..4 {
            let port = self.port();
            self.write_config(&launch, port)?;
            let started = Instant::now();
            let log_mark = self.log().len();
            let exits_mark = self.inner.exits.lock().unwrap().len();
            match &launch.mode {
                Mode::Local { bin } => {
                    let mut args = vec!["--config".to_string(), "hie.yaml".to_string()];
                    args.extend(launch.args.iter().cloned());
                    let child = binary::spawn(
                        bin,
                        &args,
                        self.dir(),
                        &launch.env,
                        self.log().clone(),
                        &self.log_file(),
                    )
                    .await?;
                    *self.inner.proc.lock().await = Some(Proc::Local(child));
                }
                Mode::Docker { image, remote } => {
                    match self.start_container(image, *remote, &launch, port).await {
                        Ok(id) => {
                            *self.inner.proc.lock().await = Some(Proc::Docker(id));
                        }
                        Err(e) => {
                            let text = format!("{e:#}");
                            let collided = text.contains("port is already allocated")
                                || text.contains("address already in use");
                            if collided && launch.own_port && attempt < 3 {
                                let p = self.inner.ports.alloc()?;
                                self.set_port(p);
                                continue;
                            }
                            return Err(e);
                        }
                    }
                }
            }
            *self.inner.starts.lock().unwrap() += 1;
            if !launch.wait_ready {
                return Ok(());
            }
            match self.wait_ready(Duration::from_secs(30)).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    let collided = self.log().snapshot()[log_mark..].iter().any(|l| {
                        l.contains("Address already in use") || l.contains("address in use")
                    });
                    if collided && launch.own_port && attempt < 3 {
                        self.reap("bind-collision", started).await;
                        // The port race is the harness's: the exit of the
                        // attempt that lost it is not the engine's to answer for.
                        self.inner.exits.lock().unwrap().truncate(exits_mark);
                        let p = self.inner.ports.alloc()?;
                        self.set_port(p);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        bail!("{} could not bind a port after 4 attempts", self.name())
    }

    fn set_port(&self, port: u16) {
        *self.inner.port.lock().unwrap() = port;
        let host = match self.launch().mode {
            Mode::Docker { .. } => docker::daemon_host(),
            Mode::Local { .. } => "127.0.0.1".to_string(),
        };
        let mut api = self.inner.api.lock().unwrap();
        *api = ApiClient::new(
            &self.inner.name,
            format!("http://{host}:{port}"),
            self.inner.trace.clone(),
        );
    }

    async fn start_container(
        &self,
        image: &str,
        remote: bool,
        launch: &Launch,
        port: u16,
    ) -> Result<String> {
        let name = format!(
            "hie-verify-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        );
        let mut args: Vec<String> = vec![
            "create".into(),
            "--name".into(),
            name.clone(),
            "--label".into(),
            "hie-verify=1".into(),
            "-w".into(),
            CONTAINER_WORK.into(),
            "-e".into(),
            format!("HIE_CONFIG={CONTAINER_WORK}/hie.yaml"),
        ];
        if launch.own_port {
            args.push("-p".into());
            args.push(if remote {
                format!("{port}:{CONTAINER_PORT}")
            } else {
                format!("127.0.0.1:{port}:{CONTAINER_PORT}")
            });
        }
        if !remote {
            args.push("--add-host=host.docker.internal:host-gateway".into());
            args.push("-v".into());
            args.push(format!("{}:{CONTAINER_WORK}", self.dir().display()));
        }
        for (k, v) in &launch.env {
            args.push("-e".into());
            args.push(format!("{k}={v}"));
        }
        args.extend(launch.docker_args.iter().cloned());
        args.push(image.to_string());
        args.extend(launch.args.iter().cloned());
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let id = docker::run(&refs).await?;
        if remote
            && let Err(e) = docker::run(&[
                "cp",
                &format!("{}/.", self.dir().display()),
                &format!("{id}:{CONTAINER_WORK}"),
            ])
            .await
        {
            docker::remove(&id).await;
            return Err(e);
        }
        if let Err(e) = docker::run(&["start", &id]).await {
            docker::remove(&id).await;
            return Err(e);
        }
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_file())
            .await?;
        docker::follow_logs(
            &id,
            self.log().clone(),
            Arc::new(tokio::sync::Mutex::new(file)),
        );
        Ok(id)
    }

    /// Waits until `/health` answers 200, failing if the process exits first.
    pub async fn wait_ready(&self, limit: Duration) -> Result<()> {
        let deadline = Instant::now() + limit;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()?;
        loop {
            if let Some(code) = self.exited().await {
                let tail: Vec<String> = self.log().snapshot().into_iter().rev().take(15).collect();
                let tail: Vec<String> = tail.into_iter().rev().collect();
                return Err(Failure::setup(format!(
                    "{} exited ({code:?}) before answering /health:\n{}",
                    self.name(),
                    tail.join("\n")
                ))
                .into());
            }
            let url = format!("{}/health", self.url());
            if let Ok(r) = client.get(&url).send().await
                && r.status().as_u16() == 200
            {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(Failure::timeout(format!(
                    "{} did not answer /health within {limit:?}",
                    self.name()
                ))
                .into());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// The exit status if the process has ended (recording it once). For a
    /// scenario that expects the process to end.
    pub async fn exited(&self) -> Option<Option<i32>> {
        self.reap_as("exited").await
    }

    /// Records an ended process as `how`: `exited` when the scenario waits
    /// for the end, `died` when it is found ended while still in use.
    async fn reap_as(&self, how: &'static str) -> Option<Option<i32>> {
        let mut guard = self.inner.proc.lock().await;
        match guard.as_mut() {
            Some(Proc::Local(child)) => match child.try_wait() {
                Ok(Some(status)) => {
                    use std::os::unix::process::ExitStatusExt;
                    self.inner.log.drained(Duration::from_secs(2)).await;
                    let rec = ExitRec {
                        how,
                        code: status.code(),
                        signal: status.signal(),
                        took: Duration::ZERO,
                        clean: status.success(),
                    };
                    self.inner.exits.lock().unwrap().push(rec);
                    *guard = None;
                    Some(status.code())
                }
                _ => None,
            },
            Some(Proc::Docker(id)) => {
                if docker::running(id).await {
                    None
                } else {
                    let code = docker::wait_exit(id, 5).await;
                    self.inner.exits.lock().unwrap().push(ExitRec {
                        how,
                        code,
                        signal: None,
                        took: Duration::ZERO,
                        clean: code == Some(0),
                    });
                    let id = id.clone();
                    *guard = None;
                    self.cleanup_container(&id).await;
                    Some(code)
                }
            }
            None => Some(None),
        }
    }

    pub async fn is_running(&self) -> bool {
        self.reap_as("died").await.is_none()
    }

    /// The container id of an instance running from an image.
    pub async fn container_id(&self) -> Option<String> {
        match self.inner.proc.lock().await.as_ref() {
            Some(Proc::Docker(id)) => Some(id.clone()),
            _ => None,
        }
    }

    /// The pid of the local process.
    pub async fn pid(&self) -> Option<u32> {
        match self.inner.proc.lock().await.as_ref() {
            Some(Proc::Local(c)) => c.id(),
            _ => None,
        }
    }

    /// Sends `sig` and waits up to `limit` for the process to end.
    pub async fn signal_and_wait(
        &self,
        sig: i32,
        how: &'static str,
        limit: Duration,
    ) -> Result<ExitRec> {
        let started = Instant::now();
        let mut guard = self.inner.proc.lock().await;
        let Some(proc) = guard.take() else {
            bail!("{} is not running", self.name());
        };
        let rec = match proc {
            Proc::Local(mut child) => {
                if let Some(pid) = child.id() {
                    binary::signal(pid, sig);
                }
                match tokio::time::timeout(limit, child.wait()).await {
                    Ok(Ok(status)) => {
                        use std::os::unix::process::ExitStatusExt;
                        self.inner.log.drained(Duration::from_secs(2)).await;
                        ExitRec {
                            how,
                            code: status.code(),
                            signal: status.signal(),
                            took: started.elapsed(),
                            clean: status.success(),
                        }
                    }
                    _ => {
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                        ExitRec {
                            how,
                            code: None,
                            signal: Some(libc::SIGKILL),
                            took: started.elapsed(),
                            clean: false,
                        }
                    }
                }
            }
            Proc::Docker(id) => {
                let sig_name = match sig {
                    libc::SIGTERM => "TERM",
                    libc::SIGINT => "INT",
                    libc::SIGKILL => "KILL",
                    _ => "TERM",
                };
                let _ = docker::run(&["kill", "--signal", sig_name, &id]).await;
                let code = docker::wait_exit(&id, limit.as_secs().max(1)).await;
                let rec = ExitRec {
                    how,
                    code,
                    signal: None,
                    took: started.elapsed(),
                    clean: code == Some(0),
                };
                if code.is_none() {
                    let _ = docker::run(&["kill", &id]).await;
                }
                self.cleanup_container(&id).await;
                rec
            }
        };
        self.inner.exits.lock().unwrap().push(rec.clone());
        Ok(rec)
    }

    /// SIGTERM, then waits (10 s by default).
    pub async fn stop(&self) -> Result<ExitRec> {
        self.signal_and_wait(libc::SIGTERM, "sigterm", Duration::from_secs(10))
            .await
    }

    /// SIGKILL: no clean-up by the engine.
    pub async fn kill(&self) -> Result<ExitRec> {
        self.signal_and_wait(libc::SIGKILL, "sigkill", Duration::from_secs(10))
            .await
    }

    /// Stops cleanly and starts again on the same directory and port.
    pub async fn restart(&self) -> Result<()> {
        if self.is_running().await {
            let rec = self.stop().await?;
            if !rec.clean {
                bail!(
                    "{} did not stop cleanly before its restart: {rec:?}",
                    self.name()
                );
            }
        }
        self.start().await
    }

    async fn reap(&self, how: &'static str, started: Instant) {
        let mut guard = self.inner.proc.lock().await;
        match guard.take() {
            Some(Proc::Local(mut child)) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
            Some(Proc::Docker(id)) => {
                let _ = docker::run(&["kill", &id]).await;
                self.cleanup_container(&id).await;
            }
            None => {}
        }
        self.inner.exits.lock().unwrap().push(ExitRec {
            how,
            code: None,
            signal: None,
            took: started.elapsed(),
            clean: true,
        });
    }

    async fn cleanup_container(&self, id: &str) {
        if let Mode::Docker { remote: true, .. } = self.launch().mode {
            // Copy the work directory back for the oracles and artifacts.
            let _ = docker::run(&[
                "cp",
                &format!("{id}:{CONTAINER_WORK}/."),
                &self.dir().display().to_string(),
            ])
            .await;
        }
        docker::remove(id).await;
    }

    /// Ends the instance at the end of a scenario if it still runs: SIGTERM and
    /// a clean exit within 10 s, recorded for the process-hygiene oracle.
    pub async fn finish(&self) -> Option<ExitRec> {
        let rec = if self.is_running().await {
            self.stop().await.ok()
        } else {
            None
        };
        self.hand_back_files().await;
        rec
    }

    /// Files a local container wrote as root in the bind mount go back to
    /// this user once the scenario is over (not between restarts: the
    /// engine refuses a key file that belongs to someone else).
    async fn hand_back_files(&self) {
        if let Mode::Docker {
            image,
            remote: false,
        } = self.launch().mode
        {
            // Files written as root in the bind mount: hand them back.
            let uid = unsafe { libc::getuid() };
            let gid = unsafe { libc::getgid() };
            let _ = docker::run(&[
                "run",
                "--rm",
                "--entrypoint",
                "sh",
                "-v",
                &format!("{}:/w", self.dir().display()),
                &image,
                "-c",
                &format!("chown -R {uid}:{gid} /w"),
            ])
            .await;
        }
    }

    // ---- files inside the instance -------------------------------------

    pub async fn write_file(&self, rel: &str, bytes: &[u8]) -> Result<()> {
        // A running container owns its work directory (it runs as root, and
        // a remote one has no bind mount): write through it.
        if let Some(id) = self.running_container().await {
            let upload =
                std::env::temp_dir().join(format!("hie-verify-upload-{}", rand::random::<u64>()));
            std::fs::write(&upload, bytes)?;
            let dst = format!("{CONTAINER_WORK}/{rel}");
            let part = format!("{dst}.part{}", rand::random::<u32>());
            if let Some(parent) = Path::new(&dst).parent() {
                let _ = docker::exec(&id, &["mkdir", "-p", &parent.display().to_string()]).await;
            }
            let copied =
                docker::run(&["cp", &upload.display().to_string(), &format!("{id}:{part}")]).await;
            let _ = std::fs::remove_file(&upload);
            copied?;
            // Renamed in place, so a poll never sees half a file.
            let mv = docker::exec(&id, &["mv", "-f", &part, &dst]).await?;
            if !mv.status.success() {
                bail!("moving {rel} into place in the container failed");
            }
            return Ok(());
        }
        let p = self.path(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Written aside and renamed, so a poll never sees half a file.
        let tmp = p.with_file_name(format!(
            ".{}.part{}",
            p.file_name().unwrap().to_string_lossy(),
            rand::random::<u32>()
        ));
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, &p).with_context(|| format!("writing {}", p.display()))?;
        Ok(())
    }

    pub async fn read_file(&self, rel: &str) -> Result<Vec<u8>> {
        if let Some(id) = self.remote_container().await {
            let out = docker::exec(&id, &["cat", &format!("{CONTAINER_WORK}/{rel}")]).await?;
            if !out.status.success() {
                bail!("{rel} cannot be read in the container");
            }
            return Ok(out.stdout);
        }
        std::fs::read(self.path(rel)).with_context(|| format!("reading {rel}"))
    }

    pub async fn exists(&self, rel: &str) -> bool {
        if let Some(id) = self.remote_container().await {
            return docker::exec(&id, &["test", "-e", &format!("{CONTAINER_WORK}/{rel}")])
                .await
                .map(|o| o.status.success())
                .unwrap_or(false);
        }
        self.path(rel).exists()
    }

    /// File names (not directories) directly under `rel`, sorted.
    pub async fn list(&self, rel: &str) -> Vec<String> {
        if let Some(id) = self.remote_container().await {
            let out = docker::exec(
                &id,
                &[
                    "find",
                    &format!("{CONTAINER_WORK}/{rel}"),
                    "-maxdepth",
                    "1",
                    "-type",
                    "f",
                    "-printf",
                    "%f\\n",
                ],
            )
            .await;
            let mut v: Vec<String> = out
                .map(|o| {
                    String::from_utf8_lossy(&o.stdout)
                        .lines()
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            v.sort();
            return v;
        }
        let mut v: Vec<String> = std::fs::read_dir(self.path(rel))
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .filter(|e| e.file_type().map(|t| t.is_file()).unwrap_or(false))
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        v.sort();
        v
    }

    pub async fn remove_file(&self, rel: &str) -> Result<()> {
        if let Some(id) = self.running_container().await {
            docker::exec(&id, &["rm", "-f", &format!("{CONTAINER_WORK}/{rel}")]).await?;
            return Ok(());
        }
        std::fs::remove_file(self.path(rel))?;
        Ok(())
    }

    async fn running_container(&self) -> Option<String> {
        match self.inner.proc.lock().await.as_ref() {
            Some(Proc::Docker(id)) => Some(id.clone()),
            _ => None,
        }
    }

    async fn remote_container(&self) -> Option<String> {
        if let Mode::Docker { remote: true, .. } = self.launch().mode
            && let Some(Proc::Docker(id)) = self.inner.proc.lock().await.as_ref()
        {
            return Some(id.clone());
        }
        None
    }

    /// The engine's source definition file as it is on disk.
    pub async fn source_file(&self, id: &str) -> Option<String> {
        self.read_file(&format!("sources/{id}.yaml"))
            .await
            .ok()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    }

    /// Pause body helper.
    pub async fn pause(&self, source: &str, by: &str) -> Result<Resp> {
        self.post(&format!("/api/sources/{source}/pause"), json!({"by": by}))
            .await
    }

    pub async fn resume(&self, source: &str) -> Result<Resp> {
        self.post_empty(&format!("/api/sources/{source}/resume"))
            .await
    }
}
