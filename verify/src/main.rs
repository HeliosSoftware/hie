//! `cargo verify`: black-box verification of HIE. One front door: builds
//! `hie` if needed, runs the `core` tier with the global oracles, then checks
//! capability coverage. Exit 0 pass, 1 regression/oracle/coverage/golden
//! failure, 2 environment or harness error.

mod coverage;
mod diff;
mod fakes;
mod golden;
mod harness;
mod instance;
mod mutate;
mod normalize;
mod oracles;
mod pg;
mod registry;
mod report;
mod runner;
mod scaffold;
mod scenarios;
mod selfcheck;
mod services;
mod target;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};

use crate::harness::RunEnv;
use crate::registry::{Profile, Registry, Tier};
use crate::report::Format;
use crate::target::Target;

#[derive(Parser)]
#[command(
    name = "hie-verify",
    about = "Black-box verification of the HIE binary and image"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Cmd>,
    #[command(flatten)]
    sel: Selection,
}

// Parsed once at start-up; boxing the variants buys nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Subcommand)]
enum Cmd {
    /// Run scenarios (default: the core tier, then coverage).
    Run(RunArgs),
    /// Run the same scenarios against a baseline and the candidate and diff
    /// their normalised transcripts.
    Diff(DiffArgs),
    /// Hand a store written by an older binary to the candidate.
    Upgrade(UpgradeArgs),
    /// Check capability coverage against the catalog and the engine's source.
    Coverage(CoverageArgs),
    /// Apply each curated mutation and require its scenario to fail.
    Mutate(MutateArgs),
    /// Check the tool itself: isolation, normaliser, oracles, stand-ins.
    SelfCheck(SelfCheckArgs),
    /// Create a new scenario skeleton for a capability.
    Scaffold(ScaffoldArgs),
    /// List scenarios (with their capabilities and profiles).
    List(Selection),
}

/// Which scenarios, profiles and target.
#[derive(Args, Clone, Default)]
pub struct Selection {
    /// smoke, core (default), full, container, real-services, elapsed.
    #[arg(long, global = true)]
    tier: Option<String>,
    /// Restrict to profiles (repeatable): sqlite, postgres, no-secrets, ...
    #[arg(long = "profile", global = true)]
    profiles: Vec<String>,
    /// `postgres` is the same as `--profile postgres`.
    #[arg(long, global = true)]
    backend: Option<String>,
    /// Scenario ids or prefixes ending in `*` (repeatable).
    #[arg(long = "scenario", short = 's', global = true)]
    scenarios: Vec<String>,
    /// Capability ids (repeatable): every scenario that names one.
    #[arg(long = "capability", global = true)]
    capabilities: Vec<String>,
    /// A built `hie` binary (its runtime is taken from this checkout or the
    /// directory next to it).
    #[arg(long, global = true, env = "HIE_VERIFY_BINARY")]
    binary: Option<PathBuf>,
    /// A built `--no-default-features` `hie` binary for the no-secrets
    /// profile (default: built from this checkout).
    #[arg(long, global = true, env = "HIE_VERIFY_NO_SECRETS_BINARY")]
    no_secrets_binary: Option<PathBuf>,
    /// A release archive (`hie-<version>-<target>.tar.gz`).
    #[arg(long, global = true)]
    archive: Option<PathBuf>,
    /// A Docker image tag (the container profile).
    #[arg(long, global = true)]
    image: Option<String>,
    /// text (default), json, ndjson.
    #[arg(long, global = true, default_value = "text")]
    format: String,
    /// Also write JUnit XML here.
    #[arg(long, global = true)]
    junit: Option<PathBuf>,
    /// Retries after a failure (CI: 0). A failed first run stays visible.
    #[arg(long, global = true, default_value_t = 0)]
    retries: u32,
    /// Run every selected scenario N times; all must pass.
    #[arg(long, global = true, default_value_t = 1)]
    soak: u32,
    /// Parallel scenarios (default min(cpus, 8)).
    #[arg(long, global = true)]
    jobs: Option<usize>,
    /// Keep the work directories of passing scenarios.
    #[arg(long, global = true)]
    keep: bool,
    /// The engine's log filter (HIE_LOG).
    #[arg(long, global = true, default_value = "info,hie=debug")]
    log: String,
    /// An admin URL for PostgreSQL (else HIE_VERIFY_POSTGRES_URL, else a
    /// container is started).
    #[arg(long, global = true, env = "HIE_VERIFY_POSTGRES_URL")]
    postgres_url: Option<String>,
    /// Rewrite the goldens of these scenarios (comma-separated, or `all`)
    /// after their assertions pass.
    #[arg(long, global = true)]
    update_goldens: Option<String>,
    /// Skip the coverage check after the run.
    #[arg(long, global = true)]
    no_coverage: bool,
    /// List the selection and exit.
    #[arg(long, global = true)]
    list: bool,
}

#[derive(Args)]
struct RunArgs {}

#[derive(Args)]
struct DiffArgs {
    /// A git ref (built in a scratch worktree, cached by SHA), a binary, or a
    /// directory holding `hie`.
    #[arg(long)]
    baseline: String,
    /// Intended differences (scenario, profile, field, old/new values).
    #[arg(long)]
    allow_diff: Option<PathBuf>,
    /// Zero differences unless allowed (the default, for refactors);
    /// `--strict-diff=false` reports differences without failing on them.
    #[arg(
        long,
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    strict_diff: bool,
}

#[derive(Args)]
struct UpgradeArgs {
    /// The older binary or ref that writes the store first.
    #[arg(long)]
    from: String,
}

#[derive(Args)]
struct CoverageArgs {
    /// Fail on any uncovered capability or unknown declaration.
    #[arg(long)]
    strict: bool,
    /// Results files to read (default: every file in target/hie-verify/results).
    #[arg(long = "results")]
    results: Vec<PathBuf>,
    /// Only judge these profiles' requirements (comma-separated).
    #[arg(long)]
    profiles: Option<String>,
    /// Skip the live cross-check against /metrics and `hie --help`.
    #[arg(long)]
    no_live: bool,
}

#[derive(Args)]
struct MutateArgs {
    /// Only this mutation (file stem).
    #[arg(long)]
    only: Vec<String>,
}

#[derive(Args)]
struct SelfCheckArgs {}

#[derive(Args)]
struct ScaffoldArgs {
    /// The scenario id (`group.name`).
    name: String,
    /// The capability it proves (an id in `verify/capabilities.toml`).
    capability: String,
    /// The scenario group file (sources, delivery, ...).
    #[arg(long, default_value = "")]
    group: String,
}

/// The workspace root.
pub fn repo_root() -> PathBuf {
    if let Ok(r) = std::env::var("HIE_VERIFY_REPO") {
        return PathBuf::from(r);
    }
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    here.parent().unwrap_or(here).to_path_buf()
}

/// Raises the soft limit on open files to the hard one: a full tier runs
/// eight scenarios at once, each with its engines' pipes, stand-ins and
/// store connections, and the usual soft limit of 1024 is too low for that.
fn raise_open_files_limit() {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 && lim.rlim_cur < lim.rlim_max {
            lim.rlim_cur = lim.rlim_max.min(65536);
            libc::setrlimit(libc::RLIMIT_NOFILE, &lim);
        }
    }
}

fn main() {
    raise_open_files_limit();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let code = match rt.block_on(real_main()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("hie-verify: {e:#}");
            2
        }
    };
    // Leave no throwaway container behind.
    rt.block_on(async {
        if let Some(pg) = PG.get() {
            pg.shutdown().await;
        }
        services::shutdown().await;
    });
    std::process::exit(code);
}

static PG: std::sync::OnceLock<Arc<pg::Pg>> = std::sync::OnceLock::new();

async fn real_main() -> Result<i32> {
    let mut cli = Cli::parse();
    // Scenarios start the engine from their own directories: a relative path
    // given on the command line is made absolute here.
    for p in [
        &mut cli.sel.binary,
        &mut cli.sel.no_secrets_binary,
        &mut cli.sel.archive,
    ]
    .into_iter()
    .flatten()
    {
        *p = std::path::absolute(&*p).with_context(|| format!("resolving {}", p.display()))?;
    }
    let repo = repo_root();
    match cli.command {
        None => {
            let cov = !cli.sel.no_coverage;
            run_cmd(&repo, cli.sel, cov, None).await
        }
        Some(Cmd::Run(_)) => {
            let cov = !cli.sel.no_coverage;
            run_cmd(&repo, cli.sel, cov, None).await
        }
        Some(Cmd::List(sel)) => {
            let sel = merge(cli.sel, sel);
            list(&sel)
        }
        Some(Cmd::Diff(d)) => diff_cmd(&repo, cli.sel, d).await,
        Some(Cmd::Upgrade(u)) => upgrade_cmd(&repo, cli.sel, u).await,
        Some(Cmd::Coverage(c)) => {
            let profiles = match c.profiles {
                None => None,
                Some(list) => {
                    let mut names = Vec::new();
                    for n in list.split(',').map(str::trim) {
                        if Profile::parse(n).is_none() {
                            anyhow::bail!("unknown profile {n:?} in --profiles");
                        }
                        names.push(n.to_string());
                    }
                    Some(names)
                }
            };
            coverage::run(
                &repo,
                coverage::Check {
                    strict: c.strict,
                    results: &c.results,
                    profiles: profiles.as_deref(),
                    live: (!c.no_live).then_some(cli.sel.binary.as_deref()),
                    ..Default::default()
                },
            )
            .await
        }
        Some(Cmd::Mutate(m)) => mutate::run(&repo, &m.only, &cli.sel.log).await,
        Some(Cmd::SelfCheck(_)) => selfcheck::run(&repo).await,
        Some(Cmd::Scaffold(s)) => scaffold::run(&repo, &s.name, &s.capability, &s.group),
    }
}

fn merge(a: Selection, b: Selection) -> Selection {
    Selection {
        tier: b.tier.or(a.tier),
        profiles: if b.profiles.is_empty() {
            a.profiles
        } else {
            b.profiles
        },
        scenarios: if b.scenarios.is_empty() {
            a.scenarios
        } else {
            b.scenarios
        },
        capabilities: if b.capabilities.is_empty() {
            a.capabilities
        } else {
            b.capabilities
        },
        backend: b.backend.or(a.backend),
        image: b.image.or(a.image),
        ..b
    }
}

fn tier_of(sel: &Selection) -> Result<Tier> {
    match &sel.tier {
        None => Ok(if sel.image.is_some() {
            Tier::Container
        } else {
            Tier::Core
        }),
        Some(t) => Tier::parse(t).with_context(|| format!("unknown tier {t}")),
    }
}

fn profiles_of(sel: &Selection, tier: Tier) -> Result<Vec<Profile>> {
    let mut names = sel.profiles.clone();
    if let Some(b) = &sel.backend {
        names.push(b.clone());
    }
    if names.is_empty() {
        return Ok(tier.profiles().to_vec());
    }
    let mut out: Vec<Profile> = Vec::new();
    for n in &names {
        let p = Profile::parse(n).with_context(|| format!("unknown profile {n}"))?;
        if !out.contains(&p) {
            out.push(p);
        }
    }
    Ok(out)
}

fn matches_id(patterns: &[String], id: &str) -> bool {
    patterns.is_empty()
        || patterns.iter().any(|p| match p.strip_suffix('*') {
            Some(prefix) => id.starts_with(prefix),
            None => p == id,
        })
}

/// The `(scenario, profile)` pairs a selection runs.
pub fn select(
    reg: &Registry,
    sel: &Selection,
) -> Result<(Tier, Vec<(registry::Scenario, Profile)>)> {
    let tier = tier_of(sel)?;
    let profiles = profiles_of(sel, tier)?;
    let explicit = !sel.scenarios.is_empty() || !sel.capabilities.is_empty();
    let mut out = Vec::new();
    for p in &profiles {
        for s in &reg.scenarios {
            if !matches_id(&sel.scenarios, s.id) {
                continue;
            }
            if !sel.capabilities.is_empty()
                && !s
                    .capabilities
                    .iter()
                    .any(|c| sel.capabilities.iter().any(|x| x == c))
            {
                continue;
            }
            // Explicit picks run in any of their profiles; tiers decide otherwise.
            let chosen = if explicit {
                s.profiles.contains(p)
            } else if !sel.profiles.is_empty() || sel.backend.is_some() {
                // A profile of the tier narrows it; any other profile runs
                // its whole `full` set (or, outside `full`, every scenario
                // that runs on it).
                if tier.profiles().contains(p) {
                    s.selected(tier, *p)
                } else if Tier::Full.profiles().contains(p) {
                    s.selected(Tier::Full, *p)
                } else {
                    s.profiles.contains(p)
                }
            } else {
                s.selected(tier, *p)
            };
            if chosen {
                out.push((s.clone(), *p));
            }
        }
    }
    Ok((tier, out))
}

fn list(sel: &Selection) -> Result<i32> {
    let reg = Registry::all();
    let (_, items) = select(&reg, sel)?;
    for (s, p) in items {
        println!(
            "{:<60} {:<10} {}{}  [{}]",
            s.id,
            p.name(),
            if s.smoke { "smoke " } else { "" },
            if s.slow { "slow " } else { "" },
            s.capabilities.join(", ")
        );
    }
    Ok(0)
}

/// Finds `libfaketime.so.1`.
fn faketime_lib() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("HIE_VERIFY_FAKETIME_LIB") {
        return Some(PathBuf::from(p));
    }
    [
        "/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1",
        "/usr/lib/aarch64-linux-gnu/faketime/libfaketime.so.1",
        "/usr/lib/faketime/libfaketime.so.1",
        "/usr/local/lib/faketime/libfaketime.so.1",
        "/usr/lib64/faketime/libfaketime.so.1",
    ]
    .iter()
    .map(PathBuf::from)
    .find(|p| p.exists())
}

/// Builds `hie` (and the no-secrets build when needed) from the workspace.
fn build_engine(repo: &Path, no_secrets: bool) -> Result<(PathBuf, Option<PathBuf>)> {
    let st = std::process::Command::new("cargo")
        .args(["build", "--bin", "hie", "-p", "helios-hie"])
        .current_dir(repo)
        .status()
        .context("running cargo build")?;
    if !st.success() {
        bail!("cargo build --bin hie failed");
    }
    let bin = repo.join("target/debug/hie");
    let ns = if no_secrets {
        let td = repo.join("target/hie-verify/no-secrets");
        let st = std::process::Command::new("cargo")
            .args([
                "build",
                "--bin",
                "hie",
                "-p",
                "helios-hie",
                "--no-default-features",
                "--target-dir",
            ])
            .arg(&td)
            .current_dir(repo)
            .status()?;
        if !st.success() {
            bail!("cargo build --bin hie --no-default-features failed");
        }
        Some(td.join("debug/hie"))
    } else {
        None
    };
    Ok((bin, ns))
}

/// Unpacks a release archive once, cached by its content (two archives of
/// the same name are different targets).
fn unpack_archive(repo: &Path, archive: &Path) -> Result<PathBuf> {
    use sha2::Digest;
    let bytes = std::fs::read(archive).with_context(|| format!("reading {}", archive.display()))?;
    let digest = hex::encode(sha2::Sha256::digest(&bytes));
    let stem = archive
        .file_name()
        .map(|n| n.to_string_lossy().trim_end_matches(".tar.gz").to_string())
        .unwrap_or_else(|| "archive".into());
    // `v2`: entries with a completion marker, published under a lock. An
    // earlier build's entries (no marker, no lock) stay where they are, so
    // a run of it still using one is not disturbed.
    let dir = repo
        .join("target/hie-verify/archives/v2")
        .join(format!("{stem}-{}", &digest[..16]));
    let name = dir
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_string();
    // One run at a time checks, repairs and publishes an entry: another
    // run's half-made or just-published entry is never removed under it.
    std::fs::create_dir_all(dir.parent().unwrap_or(repo))?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.with_file_name(format!("{name}.lock")))?;
    {
        use std::os::fd::AsRawFd;
        // SAFETY: flock on a descriptor this function owns; the lock is
        // released when `lock` is dropped.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
            bail!("could not lock the archive cache entry {}", dir.display());
        }
    }
    // An entry counts only once its completion marker is written, after
    // the whole archive is unpacked.
    const DONE: &str = ".hie-verify-complete";
    let whole = |d: &Path| {
        d.join("hie").is_file() && d.join("hie_runtime").is_dir() && d.join(DONE).is_file()
    };
    if whole(&dir) {
        return Ok(dir);
    }
    // Left half filled by an interrupted unpack: unpack it again.
    let _ = std::fs::remove_dir_all(&dir);
    // Unpacked beside it and renamed into place whole, so a failed or
    // concurrent unpack never leaves a cache entry half filled.
    let tmp = dir.with_file_name(format!("{name}.unpacking-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp)?;
    let st = std::process::Command::new("tar")
        .arg("-xzf")
        .arg(archive)
        .arg("-C")
        .arg(&tmp)
        .arg("--strip-components=1")
        .status()?;
    if !st.success() || !tmp.join("hie").is_file() || !tmp.join("hie_runtime").is_dir() {
        let _ = std::fs::remove_dir_all(&tmp);
        bail!(
            "could not unpack {} (or it holds no hie and hie_runtime/)",
            archive.display()
        );
    }
    // A new file of this run's own: an archive carrying a file or link of
    // that name is refused, never written through.
    let marked = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp.join(DONE))
        .and_then(|mut f| std::io::Write::write_all(&mut f, digest.as_bytes()));
    if let Err(e) = marked {
        let _ = std::fs::remove_dir_all(&tmp);
        bail!(
            "could not mark the unpacked {} complete: {e}",
            archive.display()
        );
    }
    if let Err(e) = std::fs::rename(&tmp, &dir) {
        let _ = std::fs::remove_dir_all(&tmp);
        bail!("could not place the unpacked {}: {e}", archive.display());
    }
    drop(lock);
    Ok(dir)
}

/// Resolves the target and the shared environment for a selection.
async fn prepare_env(
    repo: &Path,
    sel: &Selection,
    profiles: &BTreeSet<Profile>,
) -> Result<Arc<RunEnv>> {
    let need_ns = profiles.contains(&Profile::NoSecrets);
    let mut target = if let Some(img) = &sel.image {
        target::docker::available().await?;
        Target::image(img.clone())
    } else if let Some(a) = &sel.archive {
        let dir = unpack_archive(repo, a)?;
        Target::binary(dir.join("hie"), dir)
    } else if let Some(b) = &sel.binary {
        let bundle = b
            .parent()
            .filter(|d| d.join("hie_runtime").is_dir())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| repo.to_path_buf());
        Target::binary(b.clone(), bundle)
    } else {
        let (bin, _) = build_engine(repo, false)?;
        Target::binary(bin, repo.to_path_buf())
    };
    if need_ns && target.no_secrets_bin.is_none() {
        target.no_secrets_bin = sel.no_secrets_binary.clone();
    }
    if need_ns && target.no_secrets_bin.is_none() && sel.image.is_none() {
        let (_, ns) = build_engine(repo, true)?;
        target.no_secrets_bin = ns;
    }
    // One PostgreSQL per invocation: `diff` prepares two environments.
    let pg = if profiles.iter().any(|p| p.uses_postgres()) {
        match PG.get() {
            Some(pg) => Some(pg.clone()),
            None => {
                let pg = Arc::new(pg::Pg::provision(sel.postgres_url.clone()).await?);
                let _ = PG.set(pg.clone());
                Some(pg)
            }
        }
    } else {
        None
    };
    // The real-services profile: the pinned stack, once per run.
    if profiles.contains(&Profile::RealServices) {
        services::provision(repo).await?;
    }
    let container = sel.image.is_some();
    let (update_goldens, update_all) = match &sel.update_goldens {
        None => (BTreeSet::new(), false),
        Some(s) if s == "all" => (BTreeSet::new(), true),
        Some(s) => (s.split(',').map(str::to_string).collect(), false),
    };
    // A directory per environment, even two prepared in the same second.
    static ENVS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = ENVS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%S").to_string();
    let out = repo
        .join("target/hie-verify/runs")
        .join(format!("{stamp}-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&out)?;
    Ok(Arc::new(RunEnv {
        target,
        repo: repo.to_path_buf(),
        out,
        update_goldens,
        update_all_goldens: update_all,
        log_level: sel.log.clone(),
        pg,
        faketime_lib: faketime_lib(),
        fake_bind: if container {
            "0.0.0.0".into()
        } else {
            "127.0.0.1".into()
        },
        engine_host: if container {
            target::docker::callback_host()
        } else {
            "127.0.0.1".into()
        },
        keep: sel.keep,
        check_goldens: true,
        repro_prefix: repro_prefix(sel),
    }))
}

fn repro_prefix(sel: &Selection) -> String {
    let mut s = "cargo verify run".to_string();
    if let Some(i) = &sel.image {
        s.push_str(&format!(" --image {i}"));
    }
    if let Some(b) = &sel.binary {
        s.push_str(&format!(" --binary {}", b.display()));
    }
    if let Some(a) = &sel.archive {
        s.push_str(&format!(" --archive {}", a.display()));
    }
    s.push_str(" --keep");
    s
}

/// Runs a selection. `lane` names a run that is not a tier (`upgrade`): its
/// results go to their own file, and the coverage check after it judges the
/// capabilities only that lane covers.
async fn run_cmd(
    repo: &Path,
    sel: Selection,
    coverage_after: bool,
    lane: Option<&str>,
) -> Result<i32> {
    let reg = Registry::all();
    let (tier, items) = select(&reg, &sel)?;
    if sel.list {
        return list(&sel);
    }
    if items.is_empty() {
        bail!("the selection holds no scenario");
    }
    let format = Format::parse(&sel.format).context("--format is text, json or ndjson")?;
    let profiles: BTreeSet<Profile> = items.iter().map(|(_, p)| *p).collect();
    let env = prepare_env(repo, &sel, &profiles).await?;
    let opts = runner::RunOpts {
        jobs: sel.jobs.unwrap_or_else(runner::default_jobs),
        retries: sel.retries,
        soak: sel.soak,
        format,
        xfails: runner::ExpectedFailures::load(repo)?,
        stream: true,
    };
    if format == Format::Text {
        println!(
            "hie-verify: {} scenario run(s), {}, target {}, {} job(s){}",
            items.len(),
            lane.map(|l| format!("lane {l}"))
                .unwrap_or_else(|| format!("tier {}", tier.name())),
            env.target.label,
            opts.jobs,
            if sel.soak > 1 {
                format!(", soak {}", sel.soak)
            } else {
                String::new()
            }
        );
    }
    // The (capability, profile) pairs the coverage check after the run
    // judges. A tier that runs its profiles whole (full, container,
    // real-services, elapsed) and a lane answer for every capability the
    // catalog requires of them, so a scenario dropped from the registry
    // shows; smoke and core run part of a profile and answer for the
    // capabilities their scenarios name.
    let catalog = coverage::Catalog::load(repo)?;
    let partial = lane.is_none() && matches!(tier, Tier::Smoke | Tier::Core);
    // The profiles asked for, not only those the selection kept: a profile
    // a scenario lost its registration on still answers for its capabilities.
    let requested = profiles_of(&sel, tier)?;
    let pairs: BTreeSet<(String, String)> = if partial {
        // Only the capabilities this selection runs whole: every scenario
        // that names one on that profile is selected (a capability's
        // assertions may be spread over scenarios of several tiers).
        let chosen: BTreeSet<(&str, Profile)> = items.iter().map(|(s, p)| (s.id, *p)).collect();
        items
            .iter()
            .flat_map(|(s, p)| s.capabilities.iter().map(move |c| (*c, *p)))
            .filter(|(c, p)| {
                catalog.judged_by(c).is_none()
                    && reg
                        .scenarios
                        .iter()
                        .filter(|s| s.profiles.contains(p) && s.capabilities.contains(c))
                        .all(|s| chosen.contains(&(s.id, *p)))
            })
            .map(|(c, p)| (c.to_string(), p.name().to_string()))
            .collect()
    } else {
        catalog
            .capability
            .iter()
            .filter(|c| c.judged_by.as_deref() == lane)
            .flat_map(|c| {
                c.profiles
                    .iter()
                    .filter(|p| requested.iter().any(|q| q.name() == p.as_str()))
                    .map(move |p| (c.id.clone(), p.clone()))
            })
            .collect()
    };
    let started = Instant::now();
    let (results, _) = runner::run_all(env.clone(), items, &opts).await;
    let mut notes = Vec::new();
    let explicit = lane.is_none() && (!sel.scenarios.is_empty() || !sel.capabilities.is_empty());
    let timed = !explicit && lane.is_none();
    if timed
        && sel.soak <= 1
        && let Some(n) = runner::budget_note(tier, started.elapsed())
    {
        notes.push(n);
    }
    let mut report = runner::finish_report(
        results,
        &env.target.label,
        Some(lane.unwrap_or(tier.name())),
        started,
        notes,
    );
    // Results feed `coverage`, one file per tier (or lane) and profile set.
    let tag = if explicit {
        "selection".to_string()
    } else {
        format!(
            "{}-{}",
            lane.unwrap_or(tier.name()),
            profiles
                .iter()
                .map(|p| p.name())
                .collect::<Vec<_>>()
                .join("+")
        )
    };
    report.save(&runner::results_path(repo, &tag))?;
    report.save(&env.out.join("results.json"))?;
    if let Some(j) = &sel.junit {
        report::write_junit(&report, j)?;
    }
    let mut code = report.exit_code();
    if coverage_after && !explicit && code == 0 && sel.soak <= 1 {
        report.notes.push(if partial {
            "coverage: checked for the capabilities this selection runs whole".into()
        } else {
            "coverage: checked for every capability required on these profiles".into()
        });
        let c = coverage::run(
            repo,
            coverage::Check {
                strict: true,
                results: &[runner::results_path(repo, &tag)],
                pairs: Some(&pairs),
                live: None,
                to_stderr: format != Format::Text,
                ..Default::default()
            },
        )
        .await?;
        code = code.max(c);
    }
    report::print_summary(format, &report, if timed { tier.budget() } else { None });
    Ok(code)
}

async fn diff_cmd(repo: &Path, sel: Selection, d: DiffArgs) -> Result<i32> {
    let reg = Registry::all();
    let (tier, items) = select(&reg, &sel)?;
    if items.is_empty() {
        bail!("the selection holds no scenario");
    }
    let format = Format::parse(&sel.format).context("--format")?;
    let profiles: BTreeSet<Profile> = items.iter().map(|(_, p)| *p).collect();
    let allow = diff::load_allow(d.allow_diff.as_deref())?;
    let (bbin, bbundle, label) = diff::resolve_baseline(repo, &d.baseline, false)?;
    let base_ns = if profiles.contains(&Profile::NoSecrets) {
        Some(diff::resolve_baseline(repo, &d.baseline, true)?.0)
    } else {
        None
    };
    let cand_env = prepare_env(repo, &sel, &profiles).await?;
    let mut base_sel = sel.clone();
    base_sel.binary = Some(bbin.clone());
    base_sel.no_secrets_binary = base_ns.clone();
    base_sel.image = None;
    base_sel.archive = None;
    let mut base_env = prepare_env(repo, &base_sel, &profiles).await?;
    {
        let e = Arc::get_mut(&mut base_env).expect("fresh env");
        e.target = Target::binary(bbin, bbundle);
        e.target.label = format!("baseline {label}");
        e.target.no_secrets_bin = base_ns;
        e.check_goldens = false;
    }
    let opts = runner::RunOpts {
        jobs: sel.jobs.unwrap_or_else(runner::default_jobs),
        retries: sel.retries,
        soak: 1,
        format,
        xfails: runner::ExpectedFailures::load(repo)?,
        stream: false,
    };
    // Human-readable progress goes to stderr when stdout carries JSON.
    let text = format == Format::Text;
    let say = |s: String| {
        if text {
            println!("{s}");
        } else {
            eprintln!("{s}");
        }
    };
    say(format!(
        "hie-verify diff: baseline {label} against {}",
        cand_env.target.label
    ));
    let started = Instant::now();
    say("-- baseline".into());
    let (base_results, mut base_tr) = runner::run_all(base_env.clone(), items.clone(), &opts).await;
    // The baseline's results are progress, not the report: text only.
    if text {
        for b in &base_results {
            report::print_result(format, b);
        }
    }
    say("-- candidate".into());
    let (cand_results, cand_tr) = runner::run_all(cand_env.clone(), items, &opts).await;
    // A run that did not pass on the baseline has no transcript to compare
    // with: the candidate's is new there (it must still pass on its own).
    // With --retries, the last attempt of each run decides.
    let mut last: std::collections::BTreeMap<String, &report::ScenarioResult> = Default::default();
    for b in &base_results {
        last.insert(format!("{}/{}", b.scenario, b.profile), b);
    }
    for (key, _) in last.iter().filter(|(_, b)| !b.ok()) {
        base_tr.remove(key);
    }
    let (findings, only) = diff::compare(&base_tr, &cand_tr, &allow);
    // The baseline is not the oracle: the candidate must pass on its own.
    let mut report = runner::finish_report(
        cand_results,
        &cand_env.target.label,
        Some(tier.name()),
        started,
        Vec::new(),
    );
    for b in last.values().filter(|b| !b.ok()) {
        report.notes.push(format!(
            "baseline: {} ({}) did not pass there ({:?}); not compared",
            b.scenario, b.profile, b.status
        ));
    }
    for o in &only {
        report.notes.push(o.clone());
    }
    // A difference is a failure of the candidate's run (unless the diff is
    // not strict), in every report format.
    let mut changed = BTreeSet::new();
    for f in &findings {
        if let Some((i, r)) = report
            .results
            .iter_mut()
            .enumerate()
            .rev()
            .find(|(_, r)| r.scenario == f.scenario && r.profile == f.profile)
        {
            changed.insert(i);
            let mut failure = report::Failure::new(
                report::FailureKind::DiffRegression,
                format!("transcript {} differs from the baseline", f.transcript),
            );
            failure.json_diff = f.differences.clone();
            // When the difference is what fails the run, it comes first
            // (JUnit and the summary name the first failure).
            if d.strict_diff && r.ok() {
                r.status = report::Status::Fail;
                r.failures.insert(0, failure);
            } else {
                r.failures.push(failure);
            }
        }
    }
    // Each changed run's artifact directory keeps the result as reported,
    // written once with all its differences and replaced whole (a failed
    // write leaves the old one, noted).
    let mut unwritten = Vec::new();
    for r in changed.iter().map(|&i| &report.results[i]) {
        if r.artifact_dir.is_empty() {
            continue;
        }
        let path = Path::new(&r.artifact_dir).join("result.json");
        let tmp = path.with_extension("json.tmp");
        let written = serde_json::to_vec_pretty(r)
            .map_err(std::io::Error::other)
            .and_then(|b| std::fs::write(&tmp, b))
            .and_then(|()| std::fs::rename(&tmp, &path));
        if let Err(e) = written {
            let _ = std::fs::remove_file(&tmp);
            unwritten.push(format!(
                "{}: could not update with the diff result: {e}",
                path.display()
            ));
        }
    }
    report.notes.extend(unwritten);
    // A run the baseline cannot start (a scenario for a new configuration
    // key, say) is reported as new; a profile where no transcript at all was
    // compared means the baseline is unusable there: an error result in the
    // report itself, so every format and the exit code agree. A profile
    // whose candidate runs failed already fails the diff, as a failure.
    for p in &profiles {
        if report
            .results
            .iter()
            .any(|r| r.profile == p.name() && !r.ok())
        {
            continue;
        }
        let suffix = format!("/{}", p.name());
        let compared = cand_tr
            .iter()
            .filter(|(k, ct)| {
                k.ends_with(&suffix)
                    && !ct.is_empty()
                    && base_tr.get(*k).is_some_and(|bt| !bt.is_empty())
            })
            .count();
        if compared == 0 {
            report.results.push(report::ScenarioResult::error(
                "diff.baseline_compared",
                p.name(),
                format!(
                    "no {} transcript was compared with the baseline: the diff is incomplete",
                    p.name()
                ),
            ));
        }
    }
    for r in &report.results {
        report::print_result(format, r);
    }
    let code = report.exit_code();
    if !findings.is_empty() {
        say(format!(
            "\n{} transcript difference(s) against the baseline:",
            findings.len()
        ));
        for f in &findings {
            say(format!(
                "DIFF {} {} {}",
                f.scenario, f.profile, f.transcript
            ));
            for line in f.differences.iter().take(30) {
                say(format!("      {line}"));
            }
        }
    }
    let _ = std::fs::write(
        cand_env.out.join("diff.json"),
        serde_json::to_vec_pretty(&serde_json::json!({"findings": findings, "only": only}))?,
    );
    report.save(&runner::results_path(repo, "diff"))?;
    if let Some(j) = &sel.junit {
        report::write_junit(&report, j)?;
    }
    report::print_summary(format, &report, None);
    Ok(code)
}

async fn upgrade_cmd(repo: &Path, sel: Selection, u: UpgradeArgs) -> Result<i32> {
    let (old_bin, old_bundle, label) = diff::resolve_baseline(repo, &u.from, false)?;
    // The upgrade scenarios read the older binary from here.
    let _ = runner::UPGRADE_FROM.set(runner::UpgradeFrom {
        bin: old_bin,
        bundle: old_bundle,
        label,
    });
    let mut sel = sel;
    if sel.scenarios.is_empty() {
        sel.scenarios.push("ingest.upgrade*".into());
    }
    let cov = !sel.no_coverage;
    run_cmd(repo, sel, cov, Some("upgrade")).await
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    /// Every subcommand's arguments are consistent with the global ones.
    #[test]
    fn cli_is_consistent() {
        super::Cli::command().debug_assert();
    }
}
