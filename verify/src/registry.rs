//! Scenarios are typed Rust functions registered with their metadata: id,
//! capabilities, profiles, tiers, budget, allowances and expected-failure link.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;

use crate::harness::Ctx;

/// Where a scenario runs: the store, the build and the lane.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    /// The binary on a SQLite store (default).
    Sqlite,
    /// The binary on PostgreSQL, one isolated database per scenario.
    Postgres,
    /// A `--no-default-features` build: no secret backend.
    NoSecrets,
    /// The Docker image.
    Container,
    /// Pinned real services instead of the in-process stand-ins.
    RealServices,
    /// Real elapsed time (hourly retention and similar).
    Elapsed,
}

impl Profile {
    pub const ALL: [Profile; 6] = [
        Profile::Sqlite,
        Profile::Postgres,
        Profile::NoSecrets,
        Profile::Container,
        Profile::RealServices,
        Profile::Elapsed,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Profile::Sqlite => "sqlite",
            Profile::Postgres => "postgres",
            Profile::NoSecrets => "no-secrets",
            Profile::Container => "container",
            Profile::RealServices => "real-services",
            Profile::Elapsed => "elapsed",
        }
    }

    pub fn parse(s: &str) -> Option<Profile> {
        Profile::ALL.into_iter().find(|p| p.name() == s)
    }

    /// The store this profile's instances use.
    pub fn uses_postgres(self) -> bool {
        matches!(self, Profile::Postgres)
    }
}

impl fmt::Display for Profile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A named selection of scenarios and profiles with a time budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tier {
    Smoke,
    Core,
    Full,
    Container,
    RealServices,
    Elapsed,
}

impl Tier {
    pub fn parse(s: &str) -> Option<Tier> {
        Some(match s {
            "smoke" => Tier::Smoke,
            "core" => Tier::Core,
            "full" => Tier::Full,
            "container" => Tier::Container,
            "real-services" => Tier::RealServices,
            "elapsed" => Tier::Elapsed,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Tier::Smoke => "smoke",
            Tier::Core => "core",
            Tier::Full => "full",
            Tier::Container => "container",
            Tier::RealServices => "real-services",
            Tier::Elapsed => "elapsed",
        }
    }

    /// The warm, parallel budget the tier must meet.
    pub fn budget(self) -> Option<Duration> {
        match self {
            Tier::Smoke => Some(Duration::from_secs(15)),
            Tier::Core => Some(Duration::from_secs(120)),
            Tier::Full => Some(Duration::from_secs(600)),
            _ => None,
        }
    }

    /// The profiles the tier runs, in order.
    pub fn profiles(self) -> &'static [Profile] {
        match self {
            Tier::Smoke | Tier::Core => &[Profile::Sqlite],
            Tier::Full => &[Profile::Sqlite, Profile::Postgres, Profile::NoSecrets],
            Tier::Container => &[Profile::Container],
            Tier::RealServices => &[Profile::RealServices],
            Tier::Elapsed => &[Profile::Elapsed],
        }
    }
}

/// A typed allowance: what a scenario may leave behind or show without the
/// global oracles calling it a violation. Each carries its reason in the
/// scenario's source next to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Allow {
    /// Loads may still be `processing` (or records pending) at the end.
    OutstandingWork,
    /// An instance may exit with a non-zero status (a refused start).
    NonZeroExit,
    /// Files the scenario dropped need not become loads (paused, refused...).
    UnaccountedInputs,
    /// Records may be in HFS twice under different ids, or HFS may hold
    /// resources no record claims (a lost answer, a restart, an external writer).
    ExtraWrites,
    /// The instance is killed (SIGKILL) or does not stop cleanly on purpose.
    UncleanStop,
    /// Process hygiene is checked by the scenario itself.
    ProcessHygiene,
    /// API error bodies may deviate from `{"error", "code"?}` (passthrough).
    ErrorShape,
    /// The cross-API count consistency oracle is skipped (multi-instance or
    /// mid-flight reads that cannot agree).
    CountMismatch,
    /// The named canary may appear in the named observation channel.
    Canary {
        canary: &'static str,
        channel: &'static str,
    },
    /// The engine's bearer may reach the named origin alias.
    CredentialOrigin(&'static str),
    /// Event-log lifecycle pairs may be incomplete (purged, killed mid-pass).
    EventLifecycle,
    /// `/metrics` may disagree with the API (store busy, mid-pass).
    MetricsMismatch,
}

pub type BoxFut = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;
pub type RunFn = Arc<dyn Fn(Ctx) -> BoxFut + Send + Sync>;

/// One runnable scenario.
#[derive(Clone)]
pub struct Scenario {
    pub id: &'static str,
    pub file: &'static str,
    pub line: u32,
    pub capabilities: Vec<&'static str>,
    pub profiles: Vec<Profile>,
    pub smoke: bool,
    /// Needs real wall-clock waits (timeouts): only in `full` and later.
    pub slow: bool,
    /// Needs more than one instance on one store (PostgreSQL only).
    pub multi_instance: bool,
    pub budget: Duration,
    pub allow: Vec<Allow>,
    pub run: Option<RunFn>,
    pub summary: &'static str,
}

impl fmt::Debug for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scenario")
            .field("id", &self.id)
            .field("file", &self.file)
            .field("line", &self.line)
            .finish()
    }
}

/// Starts a scenario's metadata. Use the `scn!` macro to capture its location.
pub fn scenario(id: &'static str, file: &'static str, line: u32) -> Scenario {
    Scenario {
        id,
        file,
        line,
        capabilities: Vec::new(),
        profiles: vec![Profile::Sqlite, Profile::Postgres],
        smoke: false,
        slow: false,
        multi_instance: false,
        budget: Duration::from_secs(30),
        allow: Vec::new(),
        run: None,
        summary: "",
    }
}

/// `scn!("id")` starts a scenario at the macro's location.
#[macro_export]
macro_rules! scn {
    ($id:expr) => {
        $crate::registry::scenario($id, file!(), line!())
    };
}

impl Scenario {
    pub fn caps(mut self, caps: &[&'static str]) -> Self {
        self.capabilities.extend_from_slice(caps);
        self
    }

    pub fn about(mut self, summary: &'static str) -> Self {
        self.summary = summary;
        self
    }

    pub fn profiles(mut self, profiles: &[Profile]) -> Self {
        self.profiles = profiles.to_vec();
        self
    }

    /// Also runs on the `no-secrets` build.
    pub fn no_secrets_too(mut self) -> Self {
        if !self.profiles.contains(&Profile::NoSecrets) {
            self.profiles.push(Profile::NoSecrets);
        }
        self
    }

    pub fn smoke(mut self) -> Self {
        self.smoke = true;
        self
    }

    pub fn slow(mut self) -> Self {
        self.slow = true;
        self
    }

    pub fn multi_instance(mut self) -> Self {
        self.multi_instance = true;
        self.profiles = vec![Profile::Postgres];
        self
    }

    pub fn budget(mut self, secs: u64) -> Self {
        self.budget = Duration::from_secs(secs);
        self
    }

    pub fn allow(mut self, allow: Allow) -> Self {
        self.allow.push(allow);
        self
    }

    pub fn run<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Ctx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.run = Some(Arc::new(move |cx| Box::pin(f(cx))));
        self
    }

    pub fn allows(&self, a: &Allow) -> bool {
        self.allow.contains(a)
    }

    pub fn allows_canary(&self, canary: &str, channel: &str) -> bool {
        self.allow.iter().any(|a| {
            matches!(a, Allow::Canary { canary: c, channel: ch } if *c == canary && *ch == channel)
        })
    }

    /// Whether the scenario runs in `profile` for `tier`.
    pub fn selected(&self, tier: Tier, profile: Profile) -> bool {
        if !self.profiles.contains(&profile) || !tier.profiles().contains(&profile) {
            return false;
        }
        match tier {
            Tier::Smoke => self.smoke && !self.slow && !self.multi_instance,
            Tier::Core => !self.slow && !self.multi_instance,
            _ => true,
        }
    }
}

/// Every scenario of every group, in registration order.
#[derive(Default)]
pub struct Registry {
    pub scenarios: Vec<Scenario>,
}

impl Registry {
    pub fn add(&mut self, s: Scenario) {
        assert!(s.run.is_some(), "scenario {} has no run function", s.id);
        assert!(
            !self.scenarios.iter().any(|o| o.id == s.id),
            "scenario id {} registered twice",
            s.id
        );
        assert!(
            !s.capabilities.is_empty(),
            "scenario {} names no capability",
            s.id
        );
        self.scenarios.push(s);
    }

    pub fn get(&self, id: &str) -> Option<&Scenario> {
        self.scenarios.iter().find(|s| s.id == id)
    }

    pub fn all() -> Registry {
        let mut r = Registry::default();
        crate::scenarios::register(&mut r);
        r
    }
}
