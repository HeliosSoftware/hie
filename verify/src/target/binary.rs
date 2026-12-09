//! Running the engine as a local process.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

use super::{LogBuf, strip_ansi};

/// Spawns `bin args...` in `dir` with exactly `env` (nothing inherited), its
/// stdout and stderr appended to `log_file` and kept in `log`.
pub async fn spawn(
    bin: &Path,
    args: &[String],
    dir: &Path,
    env: &BTreeMap<String, String>,
    log: LogBuf,
    log_file: &Path,
) -> Result<Child> {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .current_dir(dir)
        .env_clear()
        .envs(env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .with_context(|| format!("starting {}", bin.display()))?;
    let file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_file)
        .await
        .with_context(|| format!("opening {}", log_file.display()))?;
    let file = std::sync::Arc::new(tokio::sync::Mutex::new(file));
    if let Some(out) = child.stdout.take() {
        pipe(out, log.clone(), file.clone());
    }
    if let Some(err) = child.stderr.take() {
        pipe(err, log, file);
    }
    Ok(child)
}

/// Copies lines from a child's pipe into the log buffer and file.
pub fn pipe<R>(r: R, log: LogBuf, file: std::sync::Arc<tokio::sync::Mutex<tokio::fs::File>>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    log.pipe_opened();
    tokio::spawn(async move {
        let mut lines = BufReader::new(r).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let clean = strip_ansi(&line);
            {
                let mut f = file.lock().await;
                let _ = f.write_all(clean.as_bytes()).await;
                let _ = f.write_all(b"\n").await;
                // tokio writes in the background: flush so the artifact
                // holds every line even if the run ends right after.
                let _ = f.flush().await;
            }
            log.push(clean);
        }
        log.pipe_closed();
    });
}

/// Runs a short command to completion (for `hie check`, `--help`, `--version`).
pub async fn run_to_end(
    bin: &Path,
    args: &[String],
    dir: &Path,
    env: &BTreeMap<String, String>,
) -> Result<std::process::Output> {
    let out = Command::new(bin)
        .args(args)
        .current_dir(dir)
        .env_clear()
        .envs(env)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .with_context(|| format!("running {}", bin.display()))?;
    Ok(out)
}

/// Sends a signal to a process.
pub fn signal(pid: u32, sig: i32) {
    // SAFETY: kill(2) with a pid we started and still hold.
    unsafe {
        libc::kill(pid as libc::pid_t, sig);
    }
}
