//! The pinned real services of the `real-services` profile
//! (`verify/services/compose.yaml`, `verify/services/images.lock`).
//!
//! The stack is brought up once per run under its own Compose project,
//! `hie-verify-rs-<pid>` (with a random tail on a remote daemon), and taken down with its volumes at the end. Setting
//! `HIE_VERIFY_SERVICES_PROJECT` to the name of a project this tool started
//! earlier (and left running) reuses it instead; a reused stack is left as it
//! is. A missing Docker daemon or Compose plugin is a setup failure.
//!
//! The stack works with a local daemon and with a remote one named by
//! `DOCKER_HOST`: ports are published ephemerally and found with
//! `docker compose port`, nothing is bind-mounted (the Keycloak realm is copied
//! in), and three addresses are kept apart:
//! - `host`: where this process (and the engine it starts) reaches published ports;
//! - `shared_host`: where both this host and the containers reach published
//!   ports (a pre-signed MinIO URL the engine makes and HFS fetches);
//! - `engine_host`: where the containers reach a process on this host (the
//!   engine's `public_url`, which HFS fetches manifests and files from).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

use crate::harness::Ctx;
use crate::report::Failure;
use crate::target::docker;

/// Reuse a running stack instead of starting one.
pub const PROJECT_ENV: &str = "HIE_VERIFY_SERVICES_PROJECT";

/// The Keycloak realm's issuer as tokens carry it: Keycloak's hostname is
/// fixed to its in-network name, whatever address the token was asked at.
pub const KEYCLOAK_ISSUER: &str = "http://keycloak:8080/realms/fhir";

/// The services and the container ports they publish.
const PUBLISHED: &[(&str, u16)] = &[
    ("hfs", 8080),
    ("hfs-auth", 8080),
    ("keycloak", 8080),
    ("minio", 9000),
    ("elasticmq", 9324),
    ("postgres", 5432),
    ("mysql", 3306),
    ("mariadb", 3306),
    ("mssql", 1433),
    ("hapi", 8080),
];

/// The variables `images.lock` must pin, one per image.
const IMAGES: &[&str] = &[
    "HV_IMAGE_HFS",
    "HV_IMAGE_MINIO",
    "HV_IMAGE_ELASTICMQ",
    "HV_IMAGE_POSTGRES",
    "HV_IMAGE_MYSQL",
    "HV_IMAGE_MARIADB",
    "HV_IMAGE_MSSQL",
    "HV_IMAGE_KEYCLOAK",
    "HV_IMAGE_HAPI",
];

/// The MinIO administrator (its password is the run's password).
pub const MINIO_ROOT_USER: &str = "hvadmin";

static SERVICES: OnceLock<Arc<Services>> = OnceLock::new();

/// One running stack.
pub struct Services {
    project: String,
    owned: bool,
    compose: PathBuf,
    env: Vec<(String, String)>,
    password: String,
    host: String,
    shared_host: String,
    engine_host: String,
    ports: BTreeMap<String, u16>,
    scratch: PathBuf,
    http: reqwest::Client,
}

/// The stack this run uses, once started.
pub fn get() -> Option<Arc<Services>> {
    SERVICES.get().cloned()
}

/// Starts (or reuses) the stack for this run. A setup failure when Docker,
/// Compose or the pins are missing, or a service does not come up.
pub async fn provision(repo: &Path) -> Result<Arc<Services>> {
    if let Some(s) = get() {
        return Ok(s);
    }
    let s = Arc::new(Services::start(repo).await?);
    let _ = SERVICES.set(s.clone());
    Ok(s)
}

/// Takes the stack down when this run started it.
pub async fn shutdown() {
    if let Some(s) = get() {
        s.down().await;
    }
}

/// Reads `images.lock`: `NAME=image@sha256:digest` lines, `#` comments.
pub fn read_lock(path: &Path) -> Result<Vec<(String, String)>> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            bail!(
                "{}:{}: expected NAME=image@sha256:digest",
                path.display(),
                n + 1
            );
        };
        let (k, v) = (k.trim(), v.trim());
        let digest = v.rsplit_once("@sha256:").map(|(_, d)| d).unwrap_or("");
        if digest.len() != 64 || !digest.chars().all(|c| c.is_ascii_hexdigit()) {
            bail!(
                "{}:{}: {k} is not pinned by digest (image@sha256:<64 hex>): {v}",
                path.display(),
                n + 1
            );
        }
        out.push((k.to_string(), v.to_string()));
    }
    for want in IMAGES {
        if !out.iter().any(|(k, _)| k == want) {
            bail!("{}: no pin for {want}", path.display());
        }
    }
    Ok(out)
}

fn setup(msg: impl Into<String>) -> anyhow::Error {
    Failure::setup(msg).into()
}

impl Services {
    async fn start(repo: &Path) -> Result<Services> {
        docker::available().await.map_err(|e| {
            setup(format!(
                "the real-services profile needs a Docker daemon: {e:#}"
            ))
        })?;
        let v = docker::run(&["compose", "version", "--short"])
            .await
            .map_err(|e| {
                setup(format!(
                    "the real-services profile needs Docker Compose v2 (`docker compose`): {e:#}"
                ))
            })?;
        if v.trim_start_matches('v').starts_with('1') {
            return Err(setup(format!(
                "the real-services profile needs Docker Compose v2, found {v}"
            )));
        }
        let dir = repo.join("verify/services");
        let compose = dir.join("compose.yaml");
        let images = read_lock(&dir.join("images.lock")).map_err(|e| setup(format!("{e:#}")))?;
        let remote = docker::is_remote();
        let host = if remote {
            docker::daemon_host()
        } else {
            "127.0.0.1".to_string()
        };
        let engine_host = match std::env::var("HIE_VERIFY_CALLBACK_HOST") {
            Ok(h) if !h.is_empty() => h,
            _ if remote => docker::callback_host(),
            _ => bridge_gateway().await,
        };
        let shared_host = if remote {
            host.clone()
        } else {
            engine_host.clone()
        };
        let scratch = repo
            .join("target/hie-verify/services")
            .join(std::process::id().to_string());
        std::fs::create_dir_all(&scratch)?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;

        let reuse = std::env::var(PROJECT_ENV).ok().filter(|p| !p.is_empty());
        let (project, owned) = match &reuse {
            Some(p) => (p.clone(), false),
            // A remote daemon is shared by runners whose pids may collide.
            None if remote => (
                format!(
                    "hie-verify-rs-{}-{:06x}",
                    std::process::id(),
                    rand::random::<u32>() & 0xff_ffff
                ),
                true,
            ),
            None => (format!("hie-verify-rs-{}", std::process::id()), true),
        };
        let mut s = Services {
            project,
            owned,
            compose,
            env: images,
            password: String::new(),
            host,
            shared_host,
            engine_host,
            ports: BTreeMap::new(),
            scratch,
            http,
        };
        let started = Instant::now();
        let res = if owned {
            s.password = format!("Hv1-{:016x}", rand::random::<u64>());
            s.bring_up(repo).await
        } else {
            s.adopt().await
        };
        if let Err(e) = res {
            let logs = s.compose_out(&["logs", "--no-color", "--tail", "30"]).await;
            s.down().await;
            return Err(setup(format!(
                "the real services did not come up: {e:#}\n--- docker compose logs (last lines)\n{}",
                logs.unwrap_or_default()
            )));
        }
        eprintln!(
            "hie-verify: real services up in {:.1} s (project {}{})",
            started.elapsed().as_secs_f64(),
            s.project,
            if owned { "" } else { ", reused" }
        );
        Ok(s)
    }

    /// The environment `docker compose` reads the file with.
    fn compose_env(&self) -> Vec<(String, String)> {
        let mut env = self.env.clone();
        env.push(("HV_PASSWORD".into(), self.password.clone()));
        for (svc, var) in [("hfs", "HFS"), ("hfs-auth", "HFS_AUTH")] {
            if let Some(p) = self.ports.get(&format!("{svc}:8080")) {
                env.push((format!("HV_{var}_PUBLISH"), format!("{p}:8080")));
                env.push((
                    format!("HV_{var}_BASE_URL"),
                    format!("http://{}:{p}", self.host),
                ));
            }
        }
        env
    }

    fn compose_cmd(&self, args: &[&str]) -> tokio::process::Command {
        let mut c = docker::docker();
        c.arg("compose")
            .arg("-p")
            .arg(&self.project)
            .arg("-f")
            .arg(&self.compose)
            .args(args)
            .envs(self.compose_env());
        c
    }

    async fn compose_out(&self, args: &[&str]) -> Result<String> {
        let out = self
            .compose_cmd(args)
            .output()
            .await
            .context("running docker compose")?;
        if !out.status.success() {
            bail!(
                "docker compose {} failed: {}",
                args.first().copied().unwrap_or_default(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    async fn bring_up(&mut self, repo: &Path) -> Result<()> {
        self.compose_out(&["create", "--quiet-pull"]).await?;
        // No bind mounts (a remote daemon cannot see this host's files): the
        // realm goes in by copy before Keycloak first starts.
        let import = self.scratch.join("keycloak-import");
        std::fs::create_dir_all(&import)?;
        std::fs::copy(
            repo.join("docker/keycloak/realm.json"),
            import.join("realm.json"),
        )
        .context("copying docker/keycloak/realm.json")?;
        let import_s = import.display().to_string();
        self.compose_out(&["cp", &import_s, "keycloak:/opt/keycloak/data/import"])
            .await?;
        self.compose_out(&["up", "-d", "--wait", "--wait-timeout", "300"])
            .await?;
        self.discover().await?;
        // HFS writes its own base URL into the status and receipt URLs the
        // engine follows, so it must name the port the engine reaches it at:
        // pin each HFS to the port it was given and restart it with that URL.
        for attempt in 0..3 {
            let before: Vec<u16> = ["hfs:8080", "hfs-auth:8080"]
                .iter()
                .map(|k| self.ports[*k])
                .collect();
            let pinned = self
                .compose_out(&[
                    "up",
                    "-d",
                    "--wait",
                    "--wait-timeout",
                    "120",
                    "--no-deps",
                    "hfs",
                    "hfs-auth",
                ])
                .await;
            match pinned {
                Ok(_) => {
                    self.discover().await?;
                    let after: Vec<u16> = ["hfs:8080", "hfs-auth:8080"]
                        .iter()
                        .map(|k| self.ports[*k])
                        .collect();
                    if after == before {
                        break;
                    }
                    bail!("HFS moved from ports {before:?} to {after:?} when pinned");
                }
                Err(e) if attempt < 2 => {
                    // The port was taken meanwhile: let Docker pick again.
                    eprintln!("hie-verify: pinning the HFS ports failed ({e:#}); retrying");
                    self.ports.remove("hfs:8080");
                    self.ports.remove("hfs-auth:8080");
                    self.compose_out(&["up", "-d", "--wait", "--no-deps", "hfs", "hfs-auth"])
                        .await?;
                    self.discover().await?;
                }
                Err(e) => return Err(e),
            }
        }
        self.wait_http().await
    }

    async fn adopt(&mut self) -> Result<()> {
        let pw = self
            .compose_out(&["exec", "-T", "postgres", "printenv", "POSTGRES_PASSWORD"])
            .await
            .with_context(|| format!("reading the password of project {}", self.project))?;
        self.password = pw.trim().to_string();
        self.discover().await?;
        self.wait_http().await
    }

    async fn discover(&mut self) -> Result<()> {
        for (svc, port) in PUBLISHED {
            let out = self
                .compose_out(&["port", svc, &port.to_string()])
                .await
                .with_context(|| format!("finding the published port of {svc}"))?;
            let line = out.lines().next().unwrap_or_default();
            let p: u16 = line
                .rsplit(':')
                .next()
                .and_then(|p| p.trim().parse().ok())
                .with_context(|| format!("docker compose port {svc} {port}: {out:?}"))?;
            self.ports.insert(format!("{svc}:{port}"), p);
        }
        Ok(())
    }

    /// The services without a usable healthcheck (distroless images) are
    /// waited for over HTTP.
    async fn wait_http(&self) -> Result<()> {
        let checks: Vec<(&str, String, Option<Value>)> = vec![
            ("hfs", format!("{}/metadata", self.hfs_url()), None),
            (
                "hfs-auth",
                format!("{}/metadata", self.hfs_auth_url()),
                None,
            ),
            ("hapi", format!("{}/metadata", self.hapi_url()), None),
            (
                "keycloak",
                format!("{}/.well-known/openid-configuration", self.realm_url()),
                None,
            ),
            (
                "minio",
                format!("{}/minio/health/ready", self.minio_url()),
                None,
            ),
            ("elasticmq", self.elasticmq_url(), Some(json!({}))),
        ];
        let deadline = Instant::now() + Duration::from_secs(240);
        for (name, url, body) in checks {
            loop {
                let req = match &body {
                    None => self.http.get(&url),
                    Some(b) => self
                        .http
                        .post(&url)
                        .header("X-Amz-Target", "AmazonSQS.ListQueues")
                        .header("Content-Type", "application/x-amz-json-1.0")
                        .json(b),
                };
                let ok = matches!(req.send().await, Ok(r) if r.status().is_success());
                if ok {
                    break;
                }
                if Instant::now() > deadline {
                    bail!("{name} did not answer at {url}");
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        Ok(())
    }

    async fn down(&self) {
        if !self.owned {
            return;
        }
        let _ = self
            .compose_out(&["down", "-v", "--remove-orphans", "--timeout", "5"])
            .await;
        let _ = std::fs::remove_dir_all(&self.scratch);
    }

    // ---- addresses ------------------------------------------------------

    pub fn project(&self) -> &str {
        &self.project
    }

    /// Where this host reaches published ports.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Where this host and the containers both reach published ports.
    pub fn shared_host(&self) -> &str {
        &self.shared_host
    }

    /// Where the containers reach a process on this host.
    pub fn engine_host(&self) -> &str {
        &self.engine_host
    }

    /// The run's password: every service's administrator.
    pub fn password(&self) -> &str {
        &self.password
    }

    /// The host port a service's container port is published on.
    pub fn port(&self, service: &str, container_port: u16) -> u16 {
        self.ports
            .get(&format!("{service}:{container_port}"))
            .copied()
            .unwrap_or_else(|| panic!("{service}:{container_port} is not published"))
    }

    /// The anonymous HFS (`fhir_base_url`).
    pub fn hfs_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port("hfs", 8080))
    }

    /// The HFS that requires SMART tokens from the Keycloak realm.
    pub fn hfs_auth_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port("hfs-auth", 8080))
    }

    pub fn keycloak_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port("keycloak", 8080))
    }

    /// The `fhir` realm, as reached from this host.
    pub fn realm_url(&self) -> String {
        format!("{}/realms/fhir", self.keycloak_url())
    }

    pub fn token_url(&self) -> String {
        format!("{}/protocol/openid-connect/token", self.realm_url())
    }

    pub fn jwks_url(&self) -> String {
        format!("{}/protocol/openid-connect/certs", self.realm_url())
    }

    /// The terminology server's FHIR base.
    pub fn hapi_url(&self) -> String {
        format!("http://{}:{}/fhir", self.host, self.port("hapi", 8080))
    }

    /// MinIO as this host reaches it.
    pub fn minio_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port("minio", 9000))
    }

    /// MinIO as both this host and the containers reach it: the `endpoint`
    /// of a source whose pre-signed or public URLs HFS fetches.
    pub fn minio_shared_url(&self) -> String {
        format!("http://{}:{}", self.shared_host, self.port("minio", 9000))
    }

    pub fn elasticmq_url(&self) -> String {
        format!("http://{}:{}", self.host, self.port("elasticmq", 9324))
    }

    /// A queue's URL as the engine reads it.
    pub fn queue_url(&self, name: &str) -> String {
        format!("{}/000000000000/{name}", self.elasticmq_url())
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    // ---- inside the services ---------------------------------------------

    /// Runs a command in a service's container (`docker compose exec -T`),
    /// with `stdin` written to it, and returns its stdout; fails with its
    /// output when it exits non-zero.
    pub async fn exec(
        &self,
        service: &str,
        env: &[(&str, &str)],
        cmd: &[&str],
        stdin: Option<&[u8]>,
    ) -> Result<String> {
        let mut args: Vec<String> = vec!["exec".into(), "-T".into()];
        for (k, v) in env {
            args.push("-e".into());
            args.push(format!("{k}={v}"));
        }
        args.push(service.into());
        args.extend(cmd.iter().map(|s| s.to_string()));
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let mut c = self.compose_cmd(&refs);
        c.stdout(Stdio::piped()).stderr(Stdio::piped());
        if stdin.is_some() {
            c.stdin(Stdio::piped());
        }
        let mut child = c.spawn().context("running docker compose exec")?;
        if let (Some(bytes), Some(mut w)) = (stdin, child.stdin.take()) {
            w.write_all(bytes).await?;
            w.shutdown().await?;
            drop(w);
        }
        let out = child.wait_with_output().await?;
        if !out.status.success() {
            bail!(
                "{service}: {} failed ({}): {}{}",
                cmd.first().copied().unwrap_or_default(),
                out.status,
                String::from_utf8_lossy(&out.stdout).trim(),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// `mc` against the MinIO of the stack, as its administrator.
    pub async fn mc(&self, args: &[&str]) -> Result<String> {
        let alias = format!("http://{MINIO_ROOT_USER}:{}@127.0.0.1:9000", self.password);
        let mut cmd = vec!["mc", "--quiet"];
        cmd.extend_from_slice(args);
        self.exec("minio", &[("MC_HOST_hv", &alias)], &cmd, None)
            .await
    }

    /// Writes an object into MinIO (`hv/<bucket>/<key>`).
    pub async fn put_object(&self, bucket: &str, key: &str, bytes: &[u8]) -> Result<()> {
        let alias = format!("http://{MINIO_ROOT_USER}:{}@127.0.0.1:9000", self.password);
        let tmp = format!("/tmp/hv-object-{:016x}", rand::random::<u64>());
        let script = format!(
            "cat > {tmp} && mc --quiet cp {tmp} 'hv/{bucket}/{key}' >/dev/null && rm -f {tmp}"
        );
        self.exec(
            "minio",
            &[("MC_HOST_hv", &alias)],
            &["sh", "-c", &script],
            Some(bytes),
        )
        .await?;
        Ok(())
    }

    /// The keys under `hv/<bucket>/` (recursive).
    pub async fn list_objects(&self, bucket: &str) -> Result<Vec<String>> {
        let out = self
            .mc(&["ls", "-r", "--json", &format!("hv/{bucket}")])
            .await?;
        Ok(out
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter_map(|v| v["key"].as_str().map(str::to_string))
            .collect())
    }

    /// A client-credentials token of the `fhir` realm.
    pub async fn token(&self, client_id: &str, secret: &str) -> Result<String> {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "client_credentials")
            .append_pair("client_id", client_id)
            .append_pair("client_secret", secret)
            .finish();
        let r = self
            .http
            .post(self.token_url())
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?;
        let status = r.status();
        let v: Value = r.json().await.unwrap_or(Value::Null);
        match v["access_token"].as_str() {
            Some(t) if status.is_success() => Ok(t.to_string()),
            _ => bail!("Keycloak refused a token for {client_id}: {status} {v}"),
        }
    }

    /// An administrator token for Keycloak's admin API.
    pub async fn keycloak_admin_token(&self) -> Result<String> {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "password")
            .append_pair("client_id", "admin-cli")
            .append_pair("username", "admin")
            .append_pair("password", &self.password)
            .finish();
        let r = self
            .http
            .post(format!(
                "{}/realms/master/protocol/openid-connect/token",
                self.keycloak_url()
            ))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?;
        let v: Value = r.json().await?;
        v["access_token"]
            .as_str()
            .map(str::to_string)
            .with_context(|| format!("no Keycloak admin token: {v}"))
    }
}

/// The address of the default bridge's gateway: this host as containers see
/// it (`host-gateway`), and an address of this host that published ports
/// answer on.
async fn bridge_gateway() -> String {
    docker::run(&[
        "network",
        "inspect",
        "bridge",
        "-f",
        "{{(index .IPAM.Config 0).Gateway}}",
    ])
    .await
    .ok()
    .filter(|s| !s.is_empty())
    .unwrap_or_else(|| "172.17.0.1".to_string())
}

impl Ctx {
    /// The real services of this run (the `real-services` profile only).
    pub fn services(&self) -> Result<Arc<Services>> {
        get().ok_or_else(|| {
            Failure::setup("this scenario needs the real services (--tier real-services)").into()
        })
    }
}
