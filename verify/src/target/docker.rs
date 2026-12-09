//! Running the engine's image with the Docker CLI. Works with a local daemon
//! (bind mounts) and with a remote one named by `DOCKER_HOST` (files copied in
//! and out, ports reached on the daemon's host).

use std::process::Stdio;

use anyhow::{Context, Result, bail};
use tokio::process::Command;

use super::LogBuf;

pub fn docker() -> Command {
    let mut c = Command::new("docker");
    c.stdin(Stdio::null()).kill_on_drop(true);
    c
}

/// Runs `docker args...` and returns its stdout, failing with its stderr.
pub async fn run(args: &[&str]) -> Result<String> {
    let out = docker()
        .args(args)
        .output()
        .await
        .context("running docker (is the Docker CLI installed?)")?;
    if !out.status.success() {
        bail!(
            "docker {} failed: {}",
            args.first().copied().unwrap_or_default(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Fails unless a Docker daemon answers.
pub async fn available() -> Result<String> {
    run(&["version", "--format", "{{.Server.Version}}"])
        .await
        .context("no Docker daemon answers (needed by this profile)")
}

/// Whether the daemon is on another host (`DOCKER_HOST=tcp://...` or ssh).
pub fn is_remote() -> bool {
    match std::env::var("DOCKER_HOST") {
        Ok(h) => !(h.is_empty() || h.starts_with("unix://") || h.starts_with("npipe://")),
        Err(_) => false,
    }
}

/// The address published container ports are reached at from here.
pub fn daemon_host() -> String {
    if let Ok(h) = std::env::var("DOCKER_HOST")
        && let Some(rest) = h
            .strip_prefix("tcp://")
            .or_else(|| h.strip_prefix("ssh://"))
    {
        let rest = rest.rsplit('@').next().unwrap_or(rest);
        let host = rest.split(':').next().unwrap_or(rest);
        if !host.is_empty() {
            return host.to_string();
        }
    }
    "127.0.0.1".to_string()
}

/// The address a container reaches this host's stand-ins at.
pub fn callback_host() -> String {
    if let Ok(h) = std::env::var("HIE_VERIFY_CALLBACK_HOST")
        && !h.is_empty()
    {
        return h;
    }
    if is_remote() {
        // The local address used to reach the daemon's host.
        let target = format!("{}:9", daemon_host());
        if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0")
            && sock.connect(&target).is_ok()
            && let Ok(addr) = sock.local_addr()
        {
            return addr.ip().to_string();
        }
    }
    "host.docker.internal".to_string()
}

/// The host port a container port is published on.
pub async fn published_port(id: &str, container_port: u16) -> Result<u16> {
    let out = run(&["port", id, &format!("{container_port}/tcp")]).await?;
    let line = out.lines().next().unwrap_or_default();
    let port = line
        .rsplit(':')
        .next()
        .and_then(|p| p.trim().parse().ok())
        .with_context(|| format!("docker port {id}: unexpected {out:?}"))?;
    Ok(port)
}

/// Follows a container's output into the log buffer and file.
pub fn follow_logs(
    id: &str,
    log: LogBuf,
    file: std::sync::Arc<tokio::sync::Mutex<tokio::fs::File>>,
) {
    let mut cmd = docker();
    cmd.args(["logs", "-f", id])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Ok(mut child) = cmd.spawn() {
        if let Some(o) = child.stdout.take() {
            super::binary::pipe(o, log.clone(), file.clone());
        }
        if let Some(e) = child.stderr.take() {
            super::binary::pipe(e, log, file);
        }
        tokio::spawn(async move {
            let _ = child.wait().await;
        });
    }
}

/// The container's exit code once it stopped, waiting at most `secs`.
pub async fn wait_exit(id: &str, secs: u64) -> Option<i32> {
    let args = ["wait", id];
    let fut = run(&args);
    match tokio::time::timeout(std::time::Duration::from_secs(secs), fut).await {
        Ok(Ok(code)) => code.trim().parse().ok(),
        _ => None,
    }
}

pub async fn running(id: &str) -> bool {
    run(&["inspect", "-f", "{{.State.Running}}", id])
        .await
        .map(|s| s == "true")
        .unwrap_or(false)
}

/// Runs a command inside a running container.
pub async fn exec(id: &str, args: &[&str]) -> Result<std::process::Output> {
    let mut all = vec!["exec", id];
    all.extend_from_slice(args);
    Ok(docker().args(&all).output().await?)
}

pub async fn remove(id: &str) {
    let _ = run(&["rm", "-f", "-v", id]).await;
}
