//! Capability coverage. `verify/capabilities.toml` lists every public
//! capability with its required profiles and named assertions. `coverage
//! --strict`:
//! (a) fails when a capability has no executed passing assertion in a required
//!     profile (tags alone, skips and expected failures do not count);
//! (b) extracts the engine's public surface from `src/**/*.rs` with a syntax
//!     tree (routes, event kinds, alert conditions and rule-less kinds, auth
//!     scopes, metrics, CLI subcommands, environment variables, source types,
//!     formats, delivery methods, `bulk_from`, remote auth methods) and fails
//!     when one is not in the catalog, or when a declaration has a shape it
//!     does not recognise (naming its location);
//! (c) cross-checks a live `/metrics` and `hie --help`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;
use syn::spanned::Spanned;
use syn::visit::Visit;

use crate::report::{RunReport, Status};

#[derive(Clone, Debug, Deserialize)]
pub struct Capability {
    pub id: String,
    #[serde(default)]
    pub summary: String,
    pub profiles: Vec<String>,
    pub assertions: Vec<String>,
    /// Engine declarations this capability stands for (`route:GET /api/x`,
    /// `event:load.received`, `env:HIE_LOG`, ...).
    #[serde(default)]
    pub covers: Vec<String>,
    /// Supersedes these `tests/` files (documentation; see README).
    #[serde(default)]
    pub supersedes: Vec<String>,
    /// Judged only from the results of this lane (`upgrade`: `cargo verify
    /// upgrade --from <older>`), which a tier run cannot cover.
    #[serde(default)]
    pub judged_by: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct Catalog {
    #[serde(default)]
    pub capability: Vec<Capability>,
}

impl Catalog {
    pub fn load(repo: &Path) -> Result<Catalog> {
        let p = repo.join("verify/capabilities.toml");
        let text =
            std::fs::read_to_string(&p).with_context(|| format!("reading {}", p.display()))?;
        let c: Catalog =
            toml::from_str(&text).with_context(|| format!("parsing {}", p.display()))?;
        let mut seen = BTreeSet::new();
        for cap in &c.capability {
            if !seen.insert(cap.id.clone()) {
                anyhow::bail!("capability {} is listed twice in capabilities.toml", cap.id);
            }
        }
        Ok(c)
    }

    /// The lane a capability is judged by (`None`: the tiers).
    pub fn judged_by(&self, id: &str) -> Option<&str> {
        self.capability
            .iter()
            .find(|c| c.id == id)
            .and_then(|c| c.judged_by.as_deref())
    }
}

/// What the extractor found, and the shapes it could not read.
#[derive(Default, Debug)]
pub struct Surface {
    pub decls: BTreeMap<String, String>,
    pub unrecognised: Vec<String>,
}

impl Surface {
    fn add(&mut self, key: String, loc: String) {
        self.decls.entry(key).or_insert(loc);
    }
}

fn loc(file: &Path, span: proc_macro2::Span) -> String {
    format!("{}:{}", file.display(), span.start().line)
}

fn snake(ident: &str) -> String {
    let mut out = String::new();
    for (i, c) in ident.chars().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.extend(c.to_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

fn lit_str(e: &syn::Expr) -> Option<String> {
    match e {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(s),
            ..
        }) => Some(s.value()),
        syn::Expr::Reference(r) => lit_str(&r.expr),
        syn::Expr::Group(g) => lit_str(&g.expr),
        syn::Expr::Paren(p) => lit_str(&p.expr),
        _ => None,
    }
}

/// The HTTP methods of an axum handler chain: `get(a).post(b)`.
fn methods_of(e: &syn::Expr, out: &mut Vec<String>) -> bool {
    match e {
        syn::Expr::Call(c) => {
            if let syn::Expr::Path(p) = &*c.func
                && let Some(last) = p.path.segments.last()
            {
                let m = last.ident.to_string();
                if matches!(
                    m.as_str(),
                    "get" | "post" | "put" | "delete" | "patch" | "head" | "options"
                ) {
                    out.push(m.to_uppercase());
                    return true;
                }
            }
            false
        }
        syn::Expr::MethodCall(mc) => {
            let m = mc.method.to_string();
            if !matches!(
                m.as_str(),
                "get" | "post" | "put" | "delete" | "patch" | "head" | "options"
            ) {
                return false;
            }
            out.push(m.to_uppercase());
            methods_of(&mc.receiver, out)
        }
        _ => false,
    }
}

struct V<'a> {
    file: &'a Path,
    rel: String,
    s: &'a mut Surface,
    in_test: usize,
    fn_name: Vec<String>,
}

fn is_test_attr(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|a| {
        let t = tokens(&a.meta);
        t.contains("cfg(test)") || t.contains("cfg (test)") || a.path().is_ident("test")
    })
}

fn tokens<T: quote::ToTokens>(t: &T) -> String {
    t.to_token_stream().to_string()
}

fn serde_rename_all(attrs: &[syn::Attribute]) -> Option<String> {
    for a in attrs {
        if !a.path().is_ident("serde") {
            continue;
        }
        let s = tokens(&a.meta);
        if let Some(i) = s.find("rename_all") {
            let rest = &s[i..];
            if let Some(q) = rest.find('"') {
                let rest = &rest[q + 1..];
                if let Some(e) = rest.find('"') {
                    return Some(rest[..e].to_string());
                }
            }
        }
    }
    None
}

fn serde_rename(attrs: &[syn::Attribute]) -> Option<String> {
    for a in attrs {
        if !a.path().is_ident("serde") {
            continue;
        }
        let s = tokens(&a.meta);
        if let Some(i) = s.find("rename =") {
            let rest = &s[i..];
            if let Some(q) = rest.find('"') {
                let rest = &rest[q + 1..];
                if let Some(e) = rest.find('"') {
                    return Some(rest[..e].to_string());
                }
            }
        }
    }
    None
}

/// Enums whose variants are part of the source definition contract.
const CONFIG_ENUMS: &[(&str, &str)] = &[
    ("SourceConfig", "source_type"),
    ("Format", "format"),
    ("DeliveryMethod", "delivery_method"),
    ("BulkFrom", "bulk_from"),
    ("RemoteAuth", "fhir_auth"),
];

static ENV_RE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"^(HIE|AWS)_[A-Z0-9_]+$").unwrap());
static SCOPE_RE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"^hie/([a-z]+|\*)$").unwrap());
static METRIC_RE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"# TYPE (hie_[a-z0-9_]+) ").unwrap());

impl<'ast> Visit<'ast> for V<'_> {
    fn visit_item_mod(&mut self, m: &'ast syn::ItemMod) {
        let test = is_test_attr(&m.attrs) || m.ident == "tests";
        if test {
            self.in_test += 1;
        }
        syn::visit::visit_item_mod(self, m);
        if test {
            self.in_test -= 1;
        }
    }

    fn visit_item_fn(&mut self, f: &'ast syn::ItemFn) {
        let test = is_test_attr(&f.attrs);
        if test {
            self.in_test += 1;
        }
        self.fn_name.push(f.sig.ident.to_string());
        if self.in_test == 0 && f.sig.ident == "validate_rule" && self.rel.ends_with("alerts.rs") {
            let mut found = false;
            for st in &f.block.stmts {
                let e = match st {
                    syn::Stmt::Expr(e, _) => e,
                    syn::Stmt::Local(_) | syn::Stmt::Item(_) | syn::Stmt::Macro(_) => continue,
                };
                let e = match e {
                    syn::Expr::Try(t) => &*t.expr,
                    other => other,
                };
                if let syn::Expr::Match(m) = e {
                    let scr = quote_like_expr(&m.expr);
                    if scr.contains("condition") {
                        for arm in &m.arms {
                            if let syn::Pat::Lit(l) = &arm.pat
                                && let syn::Lit::Str(s) = &l.lit
                            {
                                self.s.add(
                                    format!("alert_condition:{}", s.value()),
                                    loc(self.file, s.span()),
                                );
                                found = true;
                            }
                        }
                    }
                }
            }
            if !found {
                self.s.unrecognised.push(format!(
                    "{}: validate_rule no longer matches rule.condition against string literals",
                    loc(self.file, f.sig.ident.span())
                ));
            }
        }
        syn::visit::visit_item_fn(self, f);
        self.fn_name.pop();
        if test {
            self.in_test -= 1;
        }
    }

    fn visit_item_enum(&mut self, e: &'ast syn::ItemEnum) {
        let name = e.ident.to_string();
        if self.in_test == 0
            && self.rel.ends_with("config.rs")
            && let Some((_, prefix)) = CONFIG_ENUMS.iter().find(|(n, _)| *n == name)
        {
            let rename_all = serde_rename_all(&e.attrs);
            if rename_all.as_deref() != Some("snake_case") {
                self.s.unrecognised.push(format!(
                    "{}: enum {name} no longer uses #[serde(rename_all = \"snake_case\")]",
                    loc(self.file, e.ident.span())
                ));
            }
            for v in &e.variants {
                let wire = serde_rename(&v.attrs).unwrap_or_else(|| snake(&v.ident.to_string()));
                self.s
                    .add(format!("{prefix}:{wire}"), loc(self.file, v.ident.span()));
            }
        }
        if self.in_test == 0 && self.rel.ends_with("main.rs") && name == "Command" {
            for v in &e.variants {
                self.s.add(
                    format!("cli:{}", snake(&v.ident.to_string()).replace('_', "-")),
                    loc(self.file, v.ident.span()),
                );
            }
        }
        syn::visit::visit_item_enum(self, e);
    }

    fn visit_item_const(&mut self, c: &'ast syn::ItemConst) {
        if self.in_test == 0 && self.rel.ends_with("events.rs") && c.ident == "KINDS" {
            let mut ok = false;
            if let syn::Expr::Reference(r) = &*c.expr
                && let syn::Expr::Array(a) = &*r.expr
            {
                ok = true;
                for el in &a.elems {
                    match lit_str(el) {
                        Some(k) => self.s.add(format!("event:{k}"), loc(self.file, el.span())),
                        None => {
                            ok = false;
                            self.s.unrecognised.push(format!(
                                "{}: an entry of events::KINDS is not a string literal",
                                loc(self.file, el.span())
                            ));
                        }
                    }
                }
            }
            if !ok {
                self.s.unrecognised.push(format!(
                    "{}: events::KINDS is not `&[\"...\", ...]`",
                    loc(self.file, c.ident.span())
                ));
            }
        }
        syn::visit::visit_item_const(self, c);
    }

    fn visit_expr_method_call(&mut self, mc: &'ast syn::ExprMethodCall) {
        if self.in_test == 0 {
            let m = mc.method.to_string();
            if m == "route" && mc.args.len() == 2 {
                let path = lit_str(&mc.args[0]);
                let mut methods = Vec::new();
                let ok = methods_of(&mc.args[1], &mut methods);
                match (path, ok) {
                    (Some(p), true) => {
                        for meth in methods {
                            self.s.add(format!("route:{meth} {p}"), loc(self.file, mc.method.span()));
                        }
                    }
                    _ => self.s.unrecognised.push(format!(
                        "{}: a .route(...) whose path is not a literal or whose handler is not a get/post/put/delete chain",
                        loc(self.file, mc.method.span())
                    )),
                }
            }
            if (m == "raise" || m == "raise_as") && mc.args.len() >= 3 {
                match lit_str(&mc.args[1]) {
                    Some(k) => self
                        .s
                        .add(format!("alert_kind:{k}"), loc(self.file, mc.method.span())),
                    None => self.s.unrecognised.push(format!(
                        "{}: an alert raised with a kind that is not a string literal",
                        loc(self.file, mc.method.span())
                    )),
                }
            }
        }
        syn::visit::visit_expr_method_call(self, mc);
    }

    fn visit_lit_str(&mut self, s: &'ast syn::LitStr) {
        if self.in_test == 0 {
            let v = s.value();
            if ENV_RE.is_match(&v) {
                self.s.add(format!("env:{v}"), loc(self.file, s.span()));
            }
            if SCOPE_RE.is_match(&v) && self.rel.ends_with("auth.rs") {
                self.s.add(format!("scope:{v}"), loc(self.file, s.span()));
            }
            for c in METRIC_RE.captures_iter(&v) {
                self.s
                    .add(format!("metric:{}", &c[1]), loc(self.file, s.span()));
            }
        }
    }

    fn visit_attribute(&mut self, a: &'ast syn::Attribute) {
        if self.in_test == 0 && !a.path().is_ident("doc") {
            use quote::ToTokens;
            scan_tokens(self, a.meta.to_token_stream());
        }
    }

    fn visit_macro(&mut self, m: &'ast syn::Macro) {
        // Strings inside format!/write! are tokens: scan them for metrics and
        // environment variable names too.
        if self.in_test == 0 {
            scan_tokens(self, m.tokens.clone());
        }
        syn::visit::visit_macro(self, m);
    }
}

fn scan_tokens(v: &mut V<'_>, tokens: proc_macro2::TokenStream) {
    for tt in tokens {
        match tt {
            proc_macro2::TokenTree::Literal(l) => {
                if let Ok(s) = syn::parse_str::<syn::LitStr>(&l.to_string()) {
                    // Re-parsing loses the position; keep the token's own.
                    v.visit_lit_str(&syn::LitStr::new(&s.value(), l.span()));
                }
            }
            proc_macro2::TokenTree::Group(g) => scan_tokens(v, g.stream()),
            _ => {}
        }
    }
}

fn quote_like_expr(e: &syn::Expr) -> String {
    tokens(e)
}

/// Extracts the engine's public surface from `src/`.
pub fn extract(repo: &Path) -> Result<Surface> {
    let mut s = Surface::default();
    let src = repo.join("src");
    for entry in walkdir::WalkDir::new(&src)
        .into_iter()
        .filter_map(|e| e.ok())
    {
        let p = entry.path();
        if p.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let name = p.file_name().unwrap().to_string_lossy();
        if name.ends_with("_tests.rs") || name == "tests.rs" {
            continue;
        }
        let text = std::fs::read_to_string(p)?;
        let file = syn::parse_file(&text).with_context(|| format!("parsing {}", p.display()))?;
        let rel = p.strip_prefix(repo).unwrap_or(p).to_path_buf();
        let mut v = V {
            file: &rel,
            rel: rel.display().to_string(),
            s: &mut s,
            in_test: 0,
            fn_name: Vec::new(),
        };
        v.visit_file(&file);
    }
    for must in [
        "route:",
        "event:",
        "alert_condition:",
        "alert_kind:",
        "scope:",
        "metric:",
        "cli:",
        "env:",
        "source_type:",
        "format:",
    ] {
        if !s.decls.keys().any(|k| k.starts_with(must)) {
            s.unrecognised.push(format!(
                "no {must} declaration found in src/: the extractor no longer recognises where they are declared"
            ));
        }
    }
    Ok(s)
}

/// What every capability's coverage is.
pub struct Coverage {
    pub uncovered: Vec<String>,
    pub undeclared: Vec<String>,
    pub stale: Vec<String>,
    pub unrecognised: Vec<String>,
    pub live: Vec<String>,
    /// Capabilities of a lane whose results were not read (not a failure).
    pub unjudged: Vec<String>,
    pub covered: usize,
    pub total: usize,
}

pub fn evaluate(
    catalog: &Catalog,
    reports: &[RunReport],
    surface: &Surface,
    judge: Option<&[String]>,
    pairs: Option<&BTreeSet<(String, String)>>,
) -> Coverage {
    // (scenario capability, profile) -> passing assertion names
    // and, for the lanes, (lane, capability, profile) -> the same: a lane's
    // capability counts only that lane's runs.
    let mut passing: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    let mut by_lane: BTreeMap<(String, String, String), BTreeSet<String>> = BTreeMap::new();
    for rep in reports {
        let lane = rep.tier.clone().unwrap_or_default();
        // A retry or a soak keeps every attempt: a pair that failed once in
        // a report proves nothing there, whatever its other attempts did.
        let failed: BTreeSet<(&str, &str)> = rep
            .results
            .iter()
            .filter(|r| r.status != Status::Pass)
            .map(|r| (r.scenario.as_str(), r.profile.as_str()))
            .collect();
        for r in &rep.results {
            if r.status != Status::Pass
                || failed.contains(&(r.scenario.as_str(), r.profile.as_str()))
            {
                continue;
            }
            for cap in &r.capabilities {
                let names = r
                    .assertions
                    .iter()
                    .filter(|a| a.passed)
                    .map(|a| a.name.clone());
                passing
                    .entry((cap.clone(), r.profile.clone()))
                    .or_default()
                    .extend(names.clone());
                by_lane
                    .entry((lane.clone(), cap.clone(), r.profile.clone()))
                    .or_default()
                    .extend(names);
            }
        }
    }
    let mut uncovered = Vec::new();
    let mut covered = 0;
    let mut total = 0;
    let mut unjudged = Vec::new();
    let lanes: BTreeSet<&str> = reports.iter().filter_map(|r| r.tier.as_deref()).collect();
    for cap in &catalog.capability {
        // A lane's capability is judged when that lane's results are read.
        if let Some(l) = &cap.judged_by
            && pairs.is_none()
            && !lanes.contains(l.as_str())
        {
            unjudged.push(format!(
                "{} (judged by the {l} lane; no results of it read)",
                cap.id
            ));
            continue;
        }
        for p in &cap.profiles {
            if let Some(j) = judge
                && !j.iter().any(|x| x == p)
            {
                continue;
            }
            if let Some(ps) = pairs
                && !ps.contains(&(cap.id.clone(), p.clone()))
            {
                continue;
            }
            total += 1;
            let have = match &cap.judged_by {
                Some(l) => by_lane.get(&(l.clone(), cap.id.clone(), p.clone())),
                None => passing.get(&(cap.id.clone(), p.clone())),
            };
            let missing: Vec<&String> = cap
                .assertions
                .iter()
                .filter(|a| !have.is_some_and(|h| h.contains(*a)))
                .collect();
            if cap.assertions.is_empty() {
                uncovered.push(format!("{} [{p}]: names no assertion", cap.id));
            } else if missing.is_empty() {
                covered += 1;
            } else {
                uncovered.push(format!(
                    "{} [{p}]: no passing run executed {}",
                    cap.id,
                    missing
                        .iter()
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
        }
    }
    let covers: BTreeSet<&String> = catalog
        .capability
        .iter()
        .flat_map(|c| c.covers.iter())
        .collect();
    let undeclared = surface
        .decls
        .iter()
        .filter(|(k, _)| !covers.contains(k))
        .map(|(k, l)| format!("{k} ({l}) has no capability in verify/capabilities.toml"))
        .collect();
    let stale = covers
        .iter()
        .filter(|k| {
            let prefix_known = [
                "route:",
                "event:",
                "alert_condition:",
                "alert_kind:",
                "scope:",
                "metric:",
                "cli:",
                "env:",
                "source_type:",
                "format:",
                "delivery_method:",
                "bulk_from:",
                "fhir_auth:",
            ]
            .iter()
            .any(|p| k.starts_with(p));
            prefix_known && !surface.decls.contains_key(k.as_str())
        })
        .map(|k| format!("{k} is in the catalog but no longer declared in src/"))
        .collect();
    Coverage {
        uncovered,
        undeclared,
        stale,
        unrecognised: surface.unrecognised.clone(),
        live: Vec::new(),
        unjudged,
        covered,
        total,
    }
}

/// Starts the built engine briefly and compares `/metrics` and `--help`
/// with the extracted surface. `binary` is the `--binary` given (else the
/// checkout's debug build).
async fn live_check(repo: &Path, binary: Option<&Path>, surface: &Surface) -> Vec<String> {
    let mut out = Vec::new();
    let bin = binary
        .map(Path::to_path_buf)
        .unwrap_or_else(|| repo.join("target/debug/hie"));
    if !bin.is_file() {
        out.push(format!(
            "live check: {} is not built (run cargo verify first, or pass --binary)",
            bin.display()
        ));
        return out;
    }
    let help = std::process::Command::new(&bin)
        .arg("--help")
        .env_clear()
        .output();
    match help {
        Ok(o) => {
            let text = String::from_utf8_lossy(&o.stdout).into_owned();
            let mut in_cmds = false;
            let mut cmds = BTreeSet::new();
            for line in text.lines() {
                if line.starts_with("Commands:") {
                    in_cmds = true;
                    continue;
                }
                if in_cmds {
                    if line.trim().is_empty() || !line.starts_with("  ") {
                        in_cmds = false;
                        continue;
                    }
                    if let Some(w) = line.split_whitespace().next()
                        && w != "help"
                    {
                        cmds.insert(format!("cli:{w}"));
                    }
                }
            }
            let declared: BTreeSet<String> = surface
                .decls
                .keys()
                .filter(|k| k.starts_with("cli:"))
                .cloned()
                .collect();
            if cmds != declared {
                out.push(format!(
                    "hie --help lists {cmds:?}, the source declares {declared:?}"
                ));
            }
        }
        Err(e) => out.push(format!("hie --help failed: {e}")),
    }
    // /metrics of an engine with one source.
    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(e) => {
            out.push(format!("live check: {e}"));
            return out;
        }
    };
    let port = crate::harness::Ports::global().alloc().unwrap_or(18099);
    let _ = std::fs::create_dir_all(dir.path().join("sources"));
    let _ = std::fs::create_dir_all(dir.path().join("inbox/x"));
    let _ = std::fs::create_dir_all(dir.path().join("data"));
    // Sources name their transform relative to the configuration directory.
    let _ = std::os::unix::fs::symlink(repo.join("transforms"), dir.path().join("transforms"));
    let _ = std::fs::write(
        dir.path().join("hie.yaml"),
        format!(
            "fhir_base_url: http://127.0.0.1:9\ndatabase: data/hie.db\nlisten: 127.0.0.1:{port}\nsources_dir: sources\ntransforms_dir: transforms\npython: python3\n"
        ),
    );
    let _ = std::fs::write(
        dir.path().join("sources/x.yaml"),
        "id: x\nname: X\nsource: {type: folder, path: inbox/x, pattern: \"*.csv\"}\nformat: csv\ntransform: transforms/lab_results.py\n",
    );
    let child = tokio::process::Command::new(&bin)
        .args(["--config", "hie.yaml", "run"])
        .current_dir(dir.path())
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HIE_RUNTIME_DIR", repo.join("hie_runtime"))
        .env("TMPDIR", dir.path())
        .env("HIE_INSTANCE_ID", "hv-coverage")
        .kill_on_drop(true)
        .stdout(std::process::Stdio::null())
        .stderr(match std::fs::File::create(dir.path().join("hie.log")) {
            Ok(f) => std::process::Stdio::from(f),
            Err(_) => std::process::Stdio::null(),
        })
        .spawn();
    let Ok(mut child) = child else {
        out.push("live check: could not start hie".into());
        return out;
    };
    let client = reqwest::Client::new();
    let mut text = None;
    for _ in 0..200 {
        if let Ok(r) = client
            .get(format!("http://127.0.0.1:{port}/metrics"))
            .send()
            .await
            && r.status().is_success()
        {
            text = r.text().await.ok();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    if let Some(pid) = child.id() {
        crate::target::binary::signal(pid, libc::SIGTERM);
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), child.wait()).await;
    match text {
        None => {
            let log = std::fs::read_to_string(dir.path().join("hie.log")).unwrap_or_default();
            let tail: Vec<&str> = log.lines().rev().take(5).collect();
            out.push(format!(
                "live check: /metrics did not answer; engine log ends with: {}",
                crate::target::strip_ansi(&tail.into_iter().rev().collect::<Vec<_>>().join(" | "))
            ));
        }
        Some(t) => {
            let live: BTreeSet<String> = t
                .lines()
                .filter_map(|l| l.strip_prefix("# TYPE "))
                .filter_map(|l| l.split_whitespace().next())
                .map(|n| format!("metric:{n}"))
                .collect();
            let declared: BTreeSet<String> = surface
                .decls
                .keys()
                .filter(|k| k.starts_with("metric:"))
                .cloned()
                .collect();
            if live != declared {
                out.push(format!(
                    "live /metrics has {live:?}, the source declares {declared:?}"
                ));
            }
        }
    }
    out
}

pub fn default_results(repo: &Path) -> Vec<PathBuf> {
    let dir = repo.join("target/hie-verify/results");
    let mut v: Vec<PathBuf> = std::fs::read_dir(&dir)
        .map(|rd| {
            rd.flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|e| e == "json"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// What one coverage check reads and judges.
#[derive(Default)]
pub struct Check<'a> {
    pub strict: bool,
    /// Results files (default: every file in target/hie-verify/results).
    pub results: &'a [PathBuf],
    /// Only these profiles' requirements.
    pub profiles: Option<&'a [String]>,
    /// Only these (capability, profile) pairs: the ones a run selected.
    pub pairs: Option<&'a BTreeSet<(String, String)>>,
    /// Start the engine for the live cross-check (`None`: skip it).
    pub live: Option<Option<&'a Path>>,
    /// Write the summary to stderr (when stdout carries JSON).
    pub to_stderr: bool,
}

pub async fn run(repo: &Path, c: Check<'_>) -> Result<i32> {
    let Check {
        strict,
        results,
        profiles,
        pairs,
        live,
        to_stderr,
    } = c;
    let say = |s: String| {
        if to_stderr {
            eprintln!("{s}");
        } else {
            println!("{s}");
        }
    };
    let catalog = Catalog::load(repo)?;
    let files = if results.is_empty() {
        default_results(repo)
    } else {
        results.to_vec()
    };
    let mut reports = Vec::new();
    for f in &files {
        match RunReport::load(f) {
            Ok(r) => reports.push(r),
            Err(e) => eprintln!("coverage: skipping {}: {e:#}", f.display()),
        }
    }
    let surface = extract(repo)?;
    let mut cov = evaluate(&catalog, &reports, &surface, profiles, pairs);
    if let Some(binary) = live {
        cov.live = live_check(repo, binary, &surface).await;
    }
    say(format!(
        "coverage: {}/{} capability-profile pairs covered by passing assertions ({} capabilities, {} engine declarations, {} result file(s))",
        cov.covered,
        cov.total,
        catalog.capability.len(),
        surface.decls.len(),
        files.len()
    ));
    let sections = [
        ("uncovered", &cov.uncovered),
        ("not in the catalog", &cov.undeclared),
        ("stale catalog entries", &cov.stale),
        ("unrecognised declarations", &cov.unrecognised),
        ("live cross-check", &cov.live),
    ];
    for u in &cov.unjudged {
        say(format!("not judged: {u}"));
    }
    let mut bad = false;
    for (title, items) in sections {
        if items.is_empty() {
            continue;
        }
        bad = true;
        say(format!("{title} ({}):", items.len()));
        for i in items.iter().take(200) {
            say(format!("  {i}"));
        }
    }
    Ok(if strict && bad { 1 } else { 0 })
}
