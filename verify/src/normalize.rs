//! Turns raw observations into stable transcripts: volatile values become
//! consistent per-scenario aliases (`<UUID:1>`, `<TOKEN:2>`, `<PORT:hfs>`,
//! `<SHA256:lab_results.py>`), numbered by first appearance so
//! cross-references and order survive. Time bounds are asserted on raw values
//! before this runs. Normalising twice changes nothing.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

static TS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?").unwrap()
});
/// Compact stamps the engine puts in names it generates: `20261202T223409Z`
/// (database and FHIR-server drops) and `20261202223409.334` (MLLP spool files).
static COMPACT_TS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d{8}T\d{6}Z\b|\b\d{14}\.\d{3}\b").unwrap());
static DATE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b\d{4}-\d{2}-\d{2}\b").unwrap());
static UUID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b").unwrap()
});
static HEX64: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b[0-9a-f]{64}\b").unwrap());
static HEX16: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b[0-9a-f]{16}\b").unwrap());
static BULK_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"/bulk/([A-Za-z0-9_\-]{12,})(/|$)").unwrap());
static RUNDIR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"hie-worker-[A-Za-z0-9]+").unwrap());
static HOSTPORT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(127\.0\.0\.1|localhost|host\.docker\.internal|0\.0\.0\.0|\[::1\]):(\d{2,5})")
        .unwrap()
});
static ENGINE_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"hv-engine-token-\d+-[0-9a-f]{8}").unwrap());
static INSTANCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bhie-\d+-[0-9a-f]{4}\b").unwrap());

/// Keys whose numbers are durations or volatile measurements.
const DURATION_KEYS: &[&str] = &["took_ms", "elapsed_ms", "uptime_seconds", "duration_ms"];

/// The aliases of one scenario.
#[derive(Clone, Debug, Default)]
pub struct Normalizer {
    literals: Vec<(String, String)>,
    ports: BTreeMap<u16, String>,
    seen: BTreeMap<(&'static str, String), usize>,
    counters: BTreeMap<&'static str, usize>,
    /// Keep calendar dates (a scenario on a fixed fake clock).
    pub keep_dates: bool,
}

impl Normalizer {
    /// Replaces `raw` by `alias` wherever it appears (longest first).
    pub fn literal(&mut self, raw: &str, alias: &str) {
        if raw.is_empty() {
            return;
        }
        self.literals.retain(|(r, _)| r != raw);
        self.literals.push((raw.to_string(), alias.to_string()));
        self.literals.sort_by_key(|a| std::cmp::Reverse(a.0.len()));
    }

    pub fn path(&mut self, raw: &str, alias: &str) {
        self.literal(raw, alias);
    }

    pub fn port(&mut self, port: u16, name: &str) {
        self.ports.insert(port, name.to_string());
    }

    fn alias(&mut self, kind: &'static str, raw: &str) -> String {
        if let Some(n) = self.seen.get(&(kind, raw.to_string())) {
            return format!("<{kind}:{n}>");
        }
        let c = self.counters.entry(kind).or_insert(0);
        *c += 1;
        let n = *c;
        self.seen.insert((kind, raw.to_string()), n);
        format!("<{kind}:{n}>")
    }

    pub fn normalize_str(&mut self, s: &str) -> String {
        let mut out = s.to_string();
        for (raw, alias) in &self.literals {
            if out.contains(raw.as_str()) {
                out = out.replace(raw.as_str(), alias);
            }
        }
        out = RUNDIR.replace_all(&out, "<RUNDIR>").into_owned();
        out = ENGINE_TOKEN
            .replace_all(&out, |c: &regex::Captures| self_alias(self, "TOKEN", &c[0]))
            .into_owned();
        out = INSTANCE.replace_all(&out, "<INSTANCE>").into_owned();
        let ports = self.ports.clone();
        out = HOSTPORT
            .replace_all(&out, |c: &regex::Captures| {
                let port: u16 = c[2].parse().unwrap_or(0);
                match ports.get(&port) {
                    Some(name) => format!("{}:<PORT:{name}>", &c[1]),
                    None => format!("{}:<PORT>", &c[1]),
                }
            })
            .into_owned();
        out = BULK_TOKEN
            .replace_all(&out, |c: &regex::Captures| {
                format!("/bulk/{}{}", self_alias(self, "TOKEN", &c[1]), &c[2])
            })
            .into_owned();
        out = TS.replace_all(&out, "<TS>").into_owned();
        out = COMPACT_TS.replace_all(&out, "<TS>").into_owned();
        if !self.keep_dates {
            out = DATE.replace_all(&out, "<DATE>").into_owned();
        }
        out = UUID
            .replace_all(&out, |c: &regex::Captures| self_alias(self, "UUID", &c[0]))
            .into_owned();
        out = HEX64
            .replace_all(&out, |c: &regex::Captures| {
                self_alias(self, "SHA256", &c[0])
            })
            .into_owned();
        out = HEX16
            .replace_all(&out, |c: &regex::Captures| self_alias(self, "HEX16", &c[0]))
            .into_owned();
        out
    }

    pub fn normalize(&mut self, v: &Value) -> Value {
        self.walk(None, v)
    }

    fn walk(&mut self, key: Option<&str>, v: &Value) -> Value {
        match v {
            Value::String(s) => Value::String(self.normalize_str(s)),
            Value::Number(_) if key.is_some_and(|k| DURATION_KEYS.contains(&k)) => {
                Value::String("<DURATION>".into())
            }
            Value::Array(a) => Value::Array(a.iter().map(|x| self.walk(None, x)).collect()),
            Value::Object(o) => {
                let mut m = serde_json::Map::new();
                for (k, x) in o {
                    let nk = self.normalize_str(k);
                    m.insert(nk, self.walk(Some(k), x));
                }
                Value::Object(m)
            }
            other => other.clone(),
        }
    }
}

// A free function so closures borrowing `self` mutably inside `replace_all`
// can be written without double borrows of the regex statics.
fn self_alias(n: &mut Normalizer, kind: &'static str, raw: &str) -> String {
    n.alias(kind, raw)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn idempotent_and_consistent() {
        let mut n = Normalizer::default();
        n.port(41234, "hfs");
        let v = json!({
            "at": "2026-11-20T08:00:03.120Z",
            "url": "http://127.0.0.1:41234/bulk/AbCdEfGhIjKlMnOp/manifest.json",
            "a": "5b0e5a8e-3c1f-4b7a-9a43-0f6f1d1c2e77",
            "b": "5b0e5a8e-3c1f-4b7a-9a43-0f6f1d1c2e77",
            "took_ms": 12
        });
        let once = n.normalize(&v);
        assert_eq!(once["a"], once["b"]);
        assert_eq!(
            once["url"],
            "http://127.0.0.1:<PORT:hfs>/bulk/<TOKEN:1>/manifest.json"
        );
        let mut m = Normalizer::default();
        m.port(41234, "hfs");
        assert_eq!(m.normalize(&once), once);
    }

    #[test]
    fn compact_stamps_in_generated_names() {
        let mut n = Normalizer::default();
        assert_eq!(
            n.normalize_str("labdb-20261202T224021Z.ndjson"),
            "labdb-<TS>.ndjson"
        );
        assert_eq!(
            n.normalize_str("20261202224021.238-0000-HV0001.hl7"),
            "<TS>-0000-HV0001.hl7"
        );
    }
}
