use std::borrow::Cow;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};

use anyhow::{Context, Result, bail};
use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::config::Format;
use crate::fhir::DeliveryKey;

/// One record cut from a source object. `line` is the 1-based line in the file
/// for CSV and NDJSON, and the 1-based entry index for a FHIR Bundle, so a
/// rejection can be reported as "line 3 of labs.csv" or "entry 12 of patient.json".
#[derive(Debug, Clone, PartialEq)]
pub struct SourceRecord {
    pub line: i64,
    pub raw: Value,
    pub parse_error: Option<String>,
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

const NOT_TEXT: &str = "file is not UTF-8 or UTF-16 with a byte-order mark";

/// Decodes UTF-8 (with or without a byte-order mark) and UTF-16 with a byte-order mark.
pub fn decode_text(bytes: &[u8]) -> Result<String> {
    if let Some(rest) = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]) {
        return Ok(String::from_utf8(rest.to_vec())?);
    }
    let utf16 = |rest: &[u8], le: bool| -> Result<String> {
        if !rest.len().is_multiple_of(2) {
            bail!("odd byte length for UTF-16 text");
        }
        let units: Vec<u16> = rest
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| {
                if le {
                    u16::from_le_bytes(*c)
                } else {
                    u16::from_be_bytes(*c)
                }
            })
            .collect();
        Ok(String::from_utf16(&units)?)
    };
    if let Some(rest) = bytes.strip_prefix(&[0xFF, 0xFE]) {
        return utf16(rest, true);
    }
    if let Some(rest) = bytes.strip_prefix(&[0xFE, 0xFF]) {
        return utf16(rest, false);
    }
    match String::from_utf8(bytes.to_vec()) {
        Ok(s) => Ok(s),
        Err(_) => bail!(NOT_TEXT),
    }
}

/// The bytes HFS is handed for a file it reads itself (`$bulk-submit` with
/// `bulk_from: source_objects`) when they are not the file's own: HFS reads
/// each line as UTF-8 and trims only whitespace, so a UTF-8 file with a
/// byte-order mark, or a UTF-16 one, is handed over as UTF-8 without a mark.
/// `None` for a file HFS reads as it is, or one `decode_text` cannot read
/// (it is unreadable, and nothing is handed over).
pub fn handover_bytes(bytes: &[u8]) -> Option<Vec<u8>> {
    let marked = bytes.starts_with(&[0xEF, 0xBB, 0xBF])
        || bytes.starts_with(&[0xFF, 0xFE])
        || bytes.starts_with(&[0xFE, 0xFF]);
    if !marked {
        return None;
    }
    decode_text(bytes).ok().map(String::into_bytes)
}

/// Encoding detected while streaming a source object's bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamedEncoding {
    Utf8 { skip_bom: bool },
    Utf16Le,
    Utf16Be,
}

/// Incremental UTF-8/BOM validator matching `decode_text`'s encoding rules and
/// error messages without buffering the whole file in memory.
#[derive(Debug, Default)]
pub struct Utf8StreamValidator {
    header: Vec<u8>,
    header_done: bool,
    encoding: Option<StreamedEncoding>,
    carry: [u8; 4],
    carry_len: usize,
    offset_after_bom: usize,
    error: Option<String>,
}

impl Utf8StreamValidator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, mut chunk: &[u8]) {
        if self.error.is_some() || chunk.is_empty() {
            return;
        }
        if !self.header_done {
            let need = 3 - self.header.len();
            let take = need.min(chunk.len());
            self.header.extend_from_slice(&chunk[..take]);
            chunk = &chunk[take..];
            if self.header.len() < 3 {
                return;
            }
            self.resolve_header();
        }
        self.push_body(chunk);
    }

    pub fn finish(mut self) -> std::result::Result<StreamedEncoding, String> {
        if let Some(err) = self.error {
            return Err(err);
        }
        if !self.header_done {
            self.resolve_header();
        }
        if let Some(err) = self.error {
            return Err(err);
        }
        let enc = self
            .encoding
            .unwrap_or(StreamedEncoding::Utf8 { skip_bom: false });
        if let StreamedEncoding::Utf8 { skip_bom } = enc
            && self.carry_len > 0
        {
            return Err(if skip_bom {
                format!(
                    "incomplete utf-8 byte sequence from index {}",
                    self.offset_after_bom
                )
            } else {
                "file is not UTF-8 or UTF-16 with a byte-order mark".to_string()
            });
        }
        Ok(enc)
    }

    fn resolve_header(&mut self) {
        self.header_done = true;
        if self.header.starts_with(&[0xEF, 0xBB, 0xBF]) {
            self.encoding = Some(StreamedEncoding::Utf8 { skip_bom: true });
            return;
        }
        if self.header.starts_with(&[0xFF, 0xFE]) {
            self.encoding = Some(StreamedEncoding::Utf16Le);
            return;
        }
        if self.header.starts_with(&[0xFE, 0xFF]) {
            self.encoding = Some(StreamedEncoding::Utf16Be);
            return;
        }
        self.encoding = Some(StreamedEncoding::Utf8 { skip_bom: false });
        let prefix = std::mem::take(&mut self.header);
        self.push_body(&prefix);
    }

    fn push_body(&mut self, mut chunk: &[u8]) {
        if self.error.is_some() || chunk.is_empty() {
            return;
        }
        let Some(StreamedEncoding::Utf8 { skip_bom }) = self.encoding else {
            return;
        };
        if self.carry_len > 0 {
            let mut combined = [0u8; 8];
            combined[..self.carry_len].copy_from_slice(&self.carry[..self.carry_len]);
            let take = (4 - self.carry_len).min(chunk.len());
            combined[self.carry_len..self.carry_len + take].copy_from_slice(&chunk[..take]);
            let total = self.carry_len + take;
            match std::str::from_utf8(&combined[..total]) {
                Ok(_) => {
                    self.offset_after_bom += total;
                    self.carry_len = 0;
                    chunk = &chunk[take..];
                }
                Err(e) => {
                    if e.valid_up_to() > 0 {
                        let consumed_from_chunk = e.valid_up_to().saturating_sub(self.carry_len);
                        self.offset_after_bom += e.valid_up_to();
                        self.carry_len = 0;
                        chunk = &chunk[consumed_from_chunk..];
                    } else if let Some(len) = e.error_len() {
                        self.record_utf8_err(skip_bom, Some(len), self.offset_after_bom);
                        return;
                    } else {
                        // Still incomplete (chunk was tiny); keep combined bytes in carry.
                        self.carry[..total].copy_from_slice(&combined[..total]);
                        self.carry_len = total;
                        return;
                    }
                }
            }
        }
        match std::str::from_utf8(chunk) {
            Ok(_) => {
                self.offset_after_bom += chunk.len();
            }
            Err(e) => {
                let valid = e.valid_up_to();
                self.offset_after_bom += valid;
                if let Some(len) = e.error_len() {
                    self.record_utf8_err(skip_bom, Some(len), self.offset_after_bom);
                } else {
                    let rem = &chunk[valid..];
                    self.carry[..rem.len()].copy_from_slice(rem);
                    self.carry_len = rem.len();
                }
            }
        }
    }

    fn record_utf8_err(&mut self, skip_bom: bool, error_len: Option<usize>, index: usize) {
        self.error = Some(if skip_bom {
            match error_len {
                Some(len) => format!("invalid utf-8 sequence of {len} bytes from index {index}"),
                None => format!("incomplete utf-8 byte sequence from index {index}"),
            }
        } else {
            "file is not UTF-8 or UTF-16 with a byte-order mark".to_string()
        });
    }
}

/// Outcome of streaming NDJSON ingest + inline `$bulk-submit` passthrough preflight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassthroughLine {
    /// Valid FHIR JSON object with non-empty `resourceType` and `id`.
    Ready { raw: String, resource_ref: String },
    /// Invalid JSON or non-object JSON (`error_kind = "parse"`).
    ParseRejected { raw: String, error: String },
    /// Valid JSON object missing `resourceType` or `id` (`error_kind = "validation"`).
    ValidationRejected { raw: String, error: String },
}

/// Zero-copy JSON string (borrows when unescaped, allocates only on escapes).
pub(crate) struct StrCow<'de>(pub(crate) Cow<'de, str>);

impl<'de> Deserialize<'de> for StrCow<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = StrCow<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON string")
            }
            fn visit_borrowed_str<E>(self, v: &'de str) -> std::result::Result<Self::Value, E> {
                Ok(StrCow(Cow::Borrowed(v)))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(StrCow(Cow::Owned(v.to_owned())))
            }
            fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(StrCow(Cow::Owned(v)))
            }
        }
        deserializer.deserialize_str(V)
    }
}

/// Zero-allocation JSON validator driving `deserialize_any` so skipped values
/// enforce the exact same string escape/surrogate, `f64` overflow, and
/// recursion-depth checks as `serde_json::Value`.
pub(crate) struct ValidatingAny;

impl<'de> Deserialize<'de> for ValidatingAny {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ValidatingAny;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_i64<E>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_u64<E>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_borrowed_str<E>(self, _: &'de str) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_string<E>(self, _: String) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ValidatingAny)
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<ValidatingAny>()?.is_some() {}
                Ok(ValidatingAny)
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map.next_entry::<StrCow<'de>, ValidatingAny>()?.is_some() {}
                Ok(ValidatingAny)
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// Extracts an optional string value while validating and ignoring any other JSON type.
pub(crate) struct OptString(pub(crate) Option<String>);

impl<'de> Deserialize<'de> for OptString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = OptString;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(OptString(None))
            }
            fn visit_i64<E>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(OptString(None))
            }
            fn visit_u64<E>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(OptString(None))
            }
            fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(OptString(None))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(OptString(Some(v.to_owned())))
            }
            fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(OptString(Some(v)))
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(OptString(None))
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(OptString(None))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<ValidatingAny>()?.is_some() {}
                Ok(OptString(None))
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map.next_entry::<StrCow<'de>, ValidatingAny>()?.is_some() {}
                Ok(OptString(None))
            }
        }
        deserializer.deserialize_any(V)
    }
}

enum ProbeOutcome {
    Object {
        resource_type: Option<String>,
        id: Option<String>,
    },
    NotObject,
}

impl<'de> Deserialize<'de> for ProbeOutcome {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = ProbeOutcome;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_i64<E>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_u64<E>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<ValidatingAny>()?.is_some() {}
                Ok(ProbeOutcome::NotObject)
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut resource_type = None;
                let mut id = None;
                while let Some(key) = map.next_key::<StrCow<'de>>()? {
                    match key.0.as_ref() {
                        "resourceType" => resource_type = map.next_value::<OptString>()?.0,
                        "id" => id = map.next_value::<OptString>()?.0,
                        _ => {
                            let _ = map.next_value::<ValidatingAny>()?;
                        }
                    }
                }
                Ok(ProbeOutcome::Object { resource_type, id })
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// `Read` adapter that hashes and counts bytes read so a live local file can
/// be verified unchanged between its pre-check pass and its admission pass.
pub struct HashingReader<R> {
    inner: R,
    hasher: Sha256,
    bytes_read: u64,
}

impl<R> HashingReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes_read: 0,
        }
    }

    pub fn finish(self) -> (String, u64) {
        (hex::encode(self.hasher.finalize()), self.bytes_read)
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0 {
            self.hasher.update(&buf[..n]);
            self.bytes_read += n as u64;
        }
        Ok(n)
    }
}

/// Validates one non-empty NDJSON line for the passthrough `$bulk-submit` path
/// without allocating a `serde_json::Value` DOM on valid lines. Any rejected
/// line falls back to the exact `Value` + `check_resource` path so error text
/// and stored `raw` stay byte-for-byte identical.
pub fn analyze_passthrough_ndjson_line(line: &str) -> PassthroughLine {
    if let Ok(ProbeOutcome::Object {
        resource_type: Some(rt),
        id: Some(id),
    }) = serde_json::from_str::<ProbeOutcome>(line)
        && !rt.is_empty()
        && !id.is_empty()
    {
        let key = crate::fhir::DeliveryKey::Id {
            resource_type: rt,
            id,
        };
        return PassthroughLine::Ready {
            raw: line.trim().to_string(),
            resource_ref: crate::fhir::request_url(&key),
        };
    }
    match serde_json::from_str::<Value>(line) {
        Ok(v @ Value::Object(_)) => match crate::transform::check_resource(&v) {
            Ok(key @ crate::fhir::DeliveryKey::Id { .. }) => PassthroughLine::Ready {
                raw: line.trim().to_string(),
                resource_ref: crate::fhir::request_url(&key),
            },
            Ok(crate::fhir::DeliveryKey::Identifier { resource_type, .. }) => {
                PassthroughLine::ValidationRejected {
                    raw: v.to_string(),
                    error: format!(
                        "{resource_type} has no id; $bulk-submit stores resources by id"
                    ),
                }
            }
            Err(msg) => PassthroughLine::ValidationRejected {
                raw: v.to_string(),
                error: msg,
            },
        },
        Ok(_) => PassthroughLine::ParseRejected {
            raw: json!({ "_text": line }).to_string(),
            error: "line is not a JSON object".into(),
        },
        Err(e) => PassthroughLine::ParseRejected {
            raw: json!({ "_text": line }).to_string(),
            error: format!("invalid JSON: {e}"),
        },
    }
}

/// Streams UTF-8 NDJSON lines from `reader`, skipping blank lines while
/// preserving 1-based physical line numbers matching `str::lines().enumerate()`.
pub fn stream_passthrough_ndjson<R: BufRead>(
    reader: R,
    on_row: impl FnMut(i64, PassthroughLine) -> Result<()>,
) -> Result<usize> {
    stream_passthrough_within(reader, MAX_LINE_BYTES, on_row)
}

/// `stream_passthrough_ndjson` with a given longest line: a longer one is not
/// held. HFS reads these lines from the object itself, so one whose
/// `resourceType` and `id` can be read is a row to hand over like any other.
fn stream_passthrough_within<R: BufRead>(
    mut reader: R,
    max_line: usize,
    mut on_row: impl FnMut(i64, PassthroughLine) -> Result<()>,
) -> Result<usize> {
    let mut buf = Vec::new();
    let mut line_no = 0i64;
    let mut count = 0usize;
    loop {
        buf.clear();
        // Room for the terminator past the longest line.
        let n = (&mut reader)
            .take(max_line as u64 + 2)
            .read_until(b'\n', &mut buf)?;
        if n == 0 {
            break;
        }
        line_no += 1;
        let complete = buf.ends_with(b"\n");
        let mut line = buf.as_slice();
        if let Some(rest) = line.strip_suffix(b"\n") {
            line = rest.strip_suffix(b"\r").unwrap_or(rest);
        }
        if line.len() > max_line {
            let long = probe_long_line(&mut reader, line, complete)?;
            count += 1;
            let row = match long.key {
                Some(key) => PassthroughLine::Ready {
                    resource_ref: crate::fhir::request_url(&key),
                    raw: not_kept(line, &key).to_string(),
                },
                None => PassthroughLine::ParseRejected {
                    raw: start_of(line).to_string(),
                    error: format!("line {line_no} is longer than {max_line} bytes{UNIDENTIFIED}"),
                },
            };
            on_row(line_no, row)?;
            continue;
        }
        let line = std::str::from_utf8(line).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream did not contain valid UTF-8",
            )
        })?;
        if line.trim().is_empty() {
            continue;
        }
        count += 1;
        on_row(line_no, analyze_passthrough_ndjson_line(line))?;
    }
    Ok(count)
}

/// Reads past the rest of the current line without keeping it.
fn skip_line(input: &mut impl BufRead) -> Result<()> {
    loop {
        let buf = input.fill_buf().context("reading NDJSON")?;
        if buf.is_empty() {
            return Ok(());
        }
        match buf.iter().position(|&b| b == b'\n') {
            Some(i) => {
                input.consume(i + 1);
                return Ok(());
            }
            None => {
                let n = buf.len();
                input.consume(n);
            }
        }
    }
}

/// The record text of a line that was not kept: its first bytes.
fn start_of(held: &[u8]) -> Value {
    let shown = &held[..held.len().min(REJECTED_PREFIX_BYTES)];
    json!({ "_text": String::from_utf8_lossy(shown) })
}

const NOT_KEPT: &str = "_line_not_kept";
const UNIDENTIFIED: &str = " and no resourceType and id could be read from it";

/// The record of a long line handed to HFS in its object. It has no top-level
/// `resourceType`, so it can never be delivered as if it were the resource.
fn not_kept(held: &[u8], key: &DeliveryKey) -> Value {
    let mut raw = start_of(held);
    if let DeliveryKey::Id { resource_type, id } = key {
        raw[NOT_KEPT] = json!({ "resourceType": resource_type, "id": id });
    }
    raw
}

/// The key a record of a line that was not kept stands for.
pub fn not_kept_key(raw: &Value) -> Option<DeliveryKey> {
    match crate::transform::check_resource(raw.get(NOT_KEPT)?) {
        Ok(key @ DeliveryKey::Id { .. }) => Some(key),
        _ => None,
    }
}

struct LongLine {
    /// Absent when the line is not a JSON object with a `resourceType` and an `id`.
    key: Option<DeliveryKey>,
}

/// Reads a line too long to hold, of which `held` is the start, for its
/// `resourceType` and `id`, and leaves `input` at the next line. Other values
/// are passed over without being kept.
fn probe_long_line(input: &mut impl BufRead, held: &[u8], complete: bool) -> Result<LongLine> {
    let mut rest = RestOfLine {
        input,
        done: complete,
    };
    let probed = {
        let mut json = serde_json::Deserializer::from_reader(BufReader::new(held.chain(&mut rest)));
        (&mut json)
            .deserialize_map(LongLineKey)
            .and_then(|key| json.end().map(|()| key))
    };
    let key = match probed {
        Ok(key) => key,
        Err(e) if e.is_io() => return Err(anyhow::Error::new(e).context("reading NDJSON")),
        Err(_) => None,
    };
    // A line that is not JSON is left part way.
    std::io::copy(&mut rest, &mut std::io::sink()).context("reading NDJSON")?;
    Ok(LongLine { key })
}

struct LongLineKey;

impl<'de> Visitor<'de> for LongLineKey {
    type Value = Option<DeliveryKey>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON object")
    }
    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut resource_type = None;
        let mut id = None;
        while let Some(key) = map.next_key::<StrCow<'de>>()? {
            match key.0.as_ref() {
                "resourceType" => resource_type = map.next_value::<OptString>()?.0,
                "id" => id = map.next_value::<OptString>()?.0,
                // Unlike `ValidatingAny`, this keeps none of a string.
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(resource_type
            .zip(id)
            .filter(|(t, i)| !t.is_empty() && !i.is_empty())
            .map(|(resource_type, id)| DeliveryKey::Id { resource_type, id }))
    }
}

/// What is left of the current line, up to its line feed, which it takes too.
struct RestOfLine<'a, R> {
    input: &'a mut R,
    done: bool,
}

impl<R: BufRead> Read for RestOfLine<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.done || out.is_empty() {
            return Ok(0);
        }
        let buf = self.input.fill_buf()?;
        let window = &buf[..buf.len().min(out.len())];
        let (n, used) = match window.iter().position(|&b| b == b'\n') {
            Some(i) => (i, i + 1),
            None => (window.len(), window.len()),
        };
        out[..n].copy_from_slice(&window[..n]);
        self.done = used != n || used == 0;
        self.input.consume(used);
        // A line feed alone gives nothing to return, which is the end here.
        Ok(n)
    }
}

/// Cuts a source object into records according to the feed's format.
pub fn read(format: Format, bytes: &[u8]) -> Result<Vec<SourceRecord>> {
    let text = decode_text(bytes)?;
    match format {
        Format::Csv => read_csv(&text),
        Format::Ndjson => Ok(read_ndjson(&text)),
        Format::FhirBundle => read_fhir_bundle(&text),
        Format::Hl7v2 => Ok(read_hl7v2(&text)),
        Format::Fhir => {
            bail!("format fhir has no reader of its own: each file is read by its extension")
        }
    }
}

/// Reads a `.json` file of a `fhir` source as a Bundle, or as nothing (`None`)
/// when it is a bulk export manifest: an object with no string `resourceType`,
/// a string `transactionTime` and an array `output`.
pub fn read_fhir_json(bytes: &[u8]) -> Result<Option<Vec<SourceRecord>>> {
    let doc: Value = serde_json::from_str(&decode_text(bytes)?).context("invalid JSON")?;
    let manifest = doc.get("resourceType").and_then(Value::as_str).is_none()
        && doc.get("transactionTime").is_some_and(Value::is_string)
        && doc.get("output").is_some_and(Value::is_array);
    if manifest {
        return Ok(None);
    }
    bundle_records(doc).map(Some)
}

/// Reads HL7 v2 messages, one record each, with the line their `MSH` is on. A
/// message that does not parse is kept as a record with the error, so the file's
/// other messages still go through.
pub fn read_hl7v2(text: &str) -> Vec<SourceRecord> {
    let mut out = Vec::new();
    for (line, message) in crate::hl7::split_messages(text) {
        out.push(match crate::hl7::parse(&message) {
            Ok(m) => SourceRecord {
                line,
                raw: m.to_json(),
                parse_error: None,
            },
            Err(e) => SourceRecord {
                line,
                raw: json!({ "_text": message }),
                parse_error: Some(format!("{e:#}")),
            },
        });
    }
    if out.is_empty() && !text.trim().is_empty() {
        out.push(SourceRecord {
            line: 1,
            raw: json!({ "_text": text }),
            parse_error: Some("no MSH segment: not an HL7 v2 message".into()),
        });
    }
    out
}

/// Reads a CSV with a header row into one JSON object per data row, keyed by column name.
/// A row whose column count differs from the header is kept, marked with a parse error,
/// instead of failing the whole file.
pub fn read_csv(text: &str) -> Result<Vec<SourceRecord>> {
    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .trim(csv::Trim::All)
        .from_reader(text.as_bytes());
    let headers: Vec<String> = reader.headers()?.iter().map(str::to_string).collect();
    if headers.iter().all(String::is_empty) {
        bail!("CSV has no header row");
    }
    let mut out = Vec::new();
    let (mut counted_to, mut line) = (0usize, 1i64);
    for row in reader.records() {
        let row = row?;
        let mut start = row
            .position()
            .map(|p| p.byte() as usize)
            .unwrap_or(counted_to)
            .min(text.len());
        while matches!(text.as_bytes().get(start), Some(b'\n' | b'\r')) {
            start += 1;
        }
        line += text.as_bytes()[counted_to..start]
            .iter()
            .filter(|b| **b == b'\n')
            .count() as i64;
        counted_to = start;
        if row.iter().all(str::is_empty) {
            continue;
        }
        if row.len() != headers.len() {
            let fields: Vec<Value> = row.iter().map(|s| Value::String(s.into())).collect();
            out.push(SourceRecord {
                line,
                raw: Value::Object(Map::from_iter([(
                    "_fields".to_string(),
                    Value::Array(fields),
                )])),
                parse_error: Some(format!(
                    "expected {} columns ({}), found {}",
                    headers.len(),
                    headers.join(","),
                    row.len()
                )),
            });
            continue;
        }
        let obj = headers
            .iter()
            .cloned()
            .zip(row.iter().map(|s| Value::String(s.into())))
            .collect();
        out.push(SourceRecord {
            line,
            raw: Value::Object(obj),
            parse_error: None,
        });
    }
    Ok(out)
}

/// Reads NDJSON: one JSON object per line. A line that is not a JSON object is
/// kept as a record with a parse error, and the rest of the file proceeds.
pub fn read_ndjson(text: &str) -> Vec<SourceRecord> {
    text.lines()
        .enumerate()
        .filter_map(|(i, line)| ndjson_record(i as i64 + 1, line))
        .collect()
}

/// The record of one NDJSON line, without its terminator. A blank line has none.
fn ndjson_record(line_no: i64, line: &str) -> Option<SourceRecord> {
    if line.trim().is_empty() {
        return None;
    }
    let (raw, parse_error) = match serde_json::from_str::<Value>(line) {
        Ok(v @ Value::Object(_)) => (v, None),
        Ok(_) => (
            json!({ "_text": line }),
            Some("line is not a JSON object".into()),
        ),
        Err(e) => (json!({ "_text": line }), Some(format!("invalid JSON: {e}"))),
    };
    Some(SourceRecord {
        line: line_no,
        raw,
        parse_error,
    })
}

/// A chunk of `NdjsonChunks` ends with the line that brings its text to this.
const CHUNK_BYTES: usize = 8 << 20;
/// The longest line `NdjsonChunks` reads: a line is held, and parsed, whole.
const MAX_LINE_BYTES: usize = 64 << 20;
/// How much of a line over the limit is kept, as the text of its rejected record.
const REJECTED_PREFIX_BYTES: usize = 256;

/// Reads NDJSON from a stream a chunk at a time, giving the same records as
/// `read_ndjson` over the decoded file while holding only one chunk of them,
/// bounded in records and in bytes. A line over `MAX_LINE_BYTES` is dropped
/// without being held, and is a rejected record with its first bytes as text;
/// the rest of the file is read. UTF-16 text makes the file unreadable: that is read whole, by `read`, within a
/// limit the caller sets.
pub struct NdjsonChunks<R> {
    input: R,
    line: Vec<u8>,
    line_no: i64,
    done: bool,
    chunk_bytes: usize,
    max_line: usize,
    handed_over: bool,
}

impl<R: BufRead> NdjsonChunks<R> {
    pub fn new(input: R) -> Self {
        Self::with_limits(input, CHUNK_BYTES, MAX_LINE_BYTES)
    }

    fn with_limits(input: R, chunk_bytes: usize, max_line: usize) -> Self {
        Self {
            chunk_bytes,
            max_line,
            input,
            line: Vec::new(),
            line_no: 0,
            done: false,
            handed_over: false,
        }
    }

    /// For records HFS will read from the object itself: a line too long to
    /// hold is a record to hand over when its `resourceType` and `id` can be read.
    pub fn handed_over(mut self, handed_over: bool) -> Self {
        self.handed_over = handed_over;
        self
    }

    /// The next records, at most `max` (and at least one), fewer when their
    /// text reaches the chunk's bytes, or `None` at the end.
    /// An error means the whole file is unreadable, including the records of
    /// earlier chunks.
    pub fn next_chunk(&mut self, max: usize) -> Result<Option<Vec<SourceRecord>>> {
        let max = max.max(1);
        let mut chunk = Vec::new();
        let mut bytes = 0;
        while chunk.len() < max && bytes < self.chunk_bytes && !self.done {
            bytes += self.read_line(&mut chunk)?;
        }
        Ok((!chunk.is_empty()).then_some(chunk))
    }

    /// Drops the rest of the current line, up to and including its line feed,
    /// without keeping any of it.
    /// Reads one line into `chunk`; returns the bytes its record came from.
    fn read_line(&mut self, chunk: &mut Vec<SourceRecord>) -> Result<usize> {
        self.line.clear();
        // Room for a byte-order mark and the terminator past the longest line.
        let read = (&mut self.input)
            .take(self.max_line as u64 + 5)
            .read_until(b'\n', &mut self.line)
            .context("reading NDJSON")?;
        if read == 0 {
            self.done = true;
            return Ok(0);
        }
        self.line_no += 1;
        let mut line = self.line.as_slice();
        if self.line_no == 1 {
            if line.starts_with(&[0xFF, 0xFE]) || line.starts_with(&[0xFE, 0xFF]) {
                bail!("UTF-16 text is not read a chunk at a time");
            }
            line = line.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(line);
        }
        // As `str::lines`: a carriage return belongs to the terminator only
        // before a line feed.
        if let Some(rest) = line.strip_suffix(b"\n") {
            line = rest.strip_suffix(b"\r").unwrap_or(rest);
        }
        if line.len() > self.max_line {
            // Too long to hold: the file goes on.
            let complete = self.line.ends_with(b"\n");
            let mut message = format!(
                "line {} is longer than {} bytes",
                self.line_no, self.max_line
            );
            let mut raw = start_of(line);
            let mut parse_error = true;
            if self.handed_over {
                let long = probe_long_line(&mut self.input, line, complete)?;
                match long.key {
                    Some(key) => {
                        raw = not_kept(line, &key);
                        parse_error = false;
                    }
                    None => message.push_str(UNIDENTIFIED),
                }
            } else if !complete {
                skip_line(&mut self.input)?;
            }
            chunk.push(SourceRecord {
                line: self.line_no,
                raw,
                parse_error: parse_error.then_some(message),
            });
            return Ok(read);
        }
        // A line feed is never part of a longer UTF-8 sequence, so checking
        // line by line accepts exactly what checking the whole file does.
        let text = std::str::from_utf8(line).map_err(|_| anyhow::anyhow!(NOT_TEXT))?;
        let before = chunk.len();
        chunk.extend(ndjson_record(self.line_no, text));
        Ok(if chunk.len() > before { read } else { 0 })
    }
}

/// Reads a FHIR Bundle as one record per entry resource. A file holding a single
/// resource is one record.
///
/// Entries are delivered independently, so references between them that use the
/// entry's `fullUrl` (Synthea writes `urn:uuid:...`) are rewritten to `Type/id`
/// from the referenced entry's resource.
pub fn read_fhir_bundle(text: &str) -> Result<Vec<SourceRecord>> {
    bundle_records(serde_json::from_str(text).context("invalid JSON")?)
}

fn bundle_records(doc: Value) -> Result<Vec<SourceRecord>> {
    let rt = doc.get("resourceType").and_then(Value::as_str);
    match rt {
        None => bail!("JSON has no resourceType"),
        Some("Bundle") => {}
        Some(_) => {
            return Ok(vec![SourceRecord {
                line: 1,
                raw: doc,
                parse_error: None,
            }]);
        }
    }
    let entries = doc
        .get("entry")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut urls: HashMap<String, String> = HashMap::new();
    for e in &entries {
        let full = e.get("fullUrl").and_then(Value::as_str);
        let res = e.get("resource");
        if let (Some(full), Some(res)) = (full, res) {
            let rt = res.get("resourceType").and_then(Value::as_str);
            let id = res.get("id").and_then(Value::as_str);
            if let (Some(rt), Some(id)) = (rt, id) {
                urls.insert(full.to_string(), format!("{rt}/{id}"));
            }
        }
    }
    let mut out = Vec::with_capacity(entries.len());
    for (i, e) in entries.iter().enumerate() {
        let line = i as i64 + 1;
        match e.get("resource") {
            Some(res @ Value::Object(_)) => {
                let mut raw = res.clone();
                if !urls.is_empty() {
                    rewrite_references(&mut raw, &urls);
                }
                out.push(SourceRecord {
                    line,
                    raw,
                    parse_error: None,
                });
            }
            _ => out.push(SourceRecord {
                line,
                raw: e.clone(),
                parse_error: Some("entry has no resource".into()),
            }),
        }
    }
    Ok(out)
}

fn rewrite_references(v: &mut Value, urls: &HashMap<String, String>) {
    match v {
        Value::Object(m) => {
            for (k, val) in m.iter_mut() {
                if k == "reference"
                    && let Value::String(s) = val
                    && let Some(target) = urls.get(s.as_str())
                {
                    *s = target.clone();
                    continue;
                }
                rewrite_references(val, urls);
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|x| rewrite_references(x, urls)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_keyed_by_header_with_file_line_numbers() {
        let recs = read_csv("patient,value\nPatient/1,95\n\nPatient/2,180\n").unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].line, 2);
        assert_eq!(recs[0].raw, json!({"patient": "Patient/1", "value": "95"}));
        assert_eq!(recs[1].line, 4);
    }

    #[test]
    fn a_row_with_an_extra_column_is_rejected_alone() {
        let recs = read_csv("a,b\n1,2\n1,2,3\n4,5\n").unwrap();
        assert_eq!(recs.len(), 3);
        assert!(recs[0].parse_error.is_none());
        assert_eq!(
            recs[1].parse_error.as_deref(),
            Some("expected 2 columns (a,b), found 3")
        );
        assert!(recs[2].parse_error.is_none());
    }

    #[test]
    fn byte_order_marks_are_understood() {
        assert_eq!(decode_text(b"\xEF\xBB\xBFa,b").unwrap(), "a,b");
        let utf16: Vec<u8> = [0xFF, 0xFE]
            .into_iter()
            .chain("a,b".encode_utf16().flat_map(u16::to_le_bytes))
            .collect();
        assert_eq!(decode_text(&utf16).unwrap(), "a,b");
        assert!(decode_text(&[0xC3, 0x28]).is_err());
    }

    #[test]
    fn ndjson_keeps_bad_lines_as_rejected_records() {
        let recs = read_ndjson("{\"resourceType\":\"Patient\",\"id\":\"a\"}\n\nnot json\n[1,2]\n");
        assert_eq!(recs.len(), 3);
        assert_eq!((recs[0].line, recs[0].parse_error.is_none()), (1, true));
        assert_eq!(recs[1].line, 3);
        assert!(
            recs[1]
                .parse_error
                .as_deref()
                .unwrap()
                .starts_with("invalid JSON")
        );
        assert_eq!(
            (recs[2].line, recs[2].parse_error.as_deref()),
            (4, Some("line is not a JSON object"))
        );
    }

    #[test]
    fn bundle_entries_become_records_with_absolute_references() {
        let bundle = json!({
            "resourceType": "Bundle", "type": "transaction",
            "entry": [
                {"fullUrl": "urn:uuid:p1", "resource": {"resourceType": "Patient", "id": "p1"}},
                {"fullUrl": "urn:uuid:o1", "resource": {"resourceType": "Observation", "id": "o1",
                    "subject": {"reference": "urn:uuid:p1"},
                    "performer": [{"reference": "urn:uuid:unknown"}]}},
                {"fullUrl": "urn:uuid:x"}
            ]
        });
        let recs = read_fhir_bundle(&bundle.to_string()).unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[1].line, 2);
        assert_eq!(recs[1].raw["subject"]["reference"], "Patient/p1");
        assert_eq!(recs[1].raw["performer"][0]["reference"], "urn:uuid:unknown");
        assert_eq!(
            recs[2].parse_error.as_deref(),
            Some("entry has no resource")
        );
    }

    #[test]
    fn a_single_resource_file_is_one_record() {
        let recs = read_fhir_bundle(r#"{"resourceType":"Patient","id":"x"}"#).unwrap();
        assert_eq!(recs.len(), 1);
        assert!(read_fhir_bundle(r#"{"a":1}"#).is_err());
    }

    fn chunks_of(bytes: &[u8], max: usize) -> Result<Vec<Vec<SourceRecord>>> {
        // A tiny buffer, so lines span several reads.
        let mut reader = NdjsonChunks::new(std::io::BufReader::with_capacity(3, bytes));
        let mut chunks = Vec::new();
        while let Some(chunk) = reader.next_chunk(max)? {
            chunks.push(chunk);
        }
        assert!(reader.next_chunk(max)?.is_none());
        Ok(chunks)
    }

    #[test]
    fn chunked_ndjson_reads_what_the_whole_reader_reads() {
        let mixed = "{\"a\":1}\r\n\r\n   \nnot json\r\n[1,2]\n{\"b\":\"\u{e9}\"}\n\n{\"c\":3}";
        let utf16 = |bom: [u8; 2], to_bytes: fn(u16) -> [u8; 2]| -> Vec<u8> {
            bom.into_iter()
                .chain(mixed.encode_utf16().flat_map(to_bytes))
                .collect()
        };
        let files = [
            Vec::new(),
            b"\n\n".to_vec(),
            b"\xEF\xBB\xBF".to_vec(),
            mixed.as_bytes().to_vec(),
            format!("\u{feff}{mixed}\n").into_bytes(),
            b"{\"a\":1}\nbare return at the end\r".to_vec(),
        ];
        for file in files {
            let whole = read(Format::Ndjson, &file).unwrap();
            for max in [1, 2, 1000] {
                let chunks = chunks_of(&file, max).unwrap();
                assert!(chunks.iter().all(|c| !c.is_empty() && c.len() <= max));
                assert_eq!(chunks.concat(), whole, "{file:?} in chunks of {max}");
            }
        }
        // UTF-16 is read whole, by `read`, and never a chunk at a time.
        for file in [
            utf16([0xFF, 0xFE], u16::to_le_bytes),
            utf16([0xFE, 0xFF], u16::to_be_bytes),
        ] {
            assert!(!read(Format::Ndjson, &file).unwrap().is_empty());
            let error = chunks_of(&file, 1000).unwrap_err().to_string();
            assert!(error.contains("UTF-16"), "{error}");
        }
    }

    #[test]
    fn a_chunk_ends_at_its_byte_budget() {
        // Eight bytes a line: the third brings a chunk to its 20.
        let file = b"{\"a\":1}\n".repeat(7);
        let mut reader = NdjsonChunks::with_limits(&file[..], 20, 1000);
        let mut sizes = Vec::new();
        while let Some(chunk) = reader.next_chunk(100).unwrap() {
            sizes.push(chunk.len());
        }
        assert_eq!(sizes, [3, 3, 1]);
    }

    #[test]
    fn a_line_over_the_limit_is_one_rejected_record() {
        let read = |file: &str| {
            NdjsonChunks::with_limits(file.as_bytes(), 100, 7)
                .next_chunk(10)
                .unwrap()
                .unwrap()
        };
        // Seven bytes, with and without what is not part of the line.
        for file in ["{\"a\":1}", "{\"a\":1}\r\n", "\u{feff}{\"a\":1}\r\n"] {
            let records = read(file);
            assert_eq!(records.len(), 1, "{file:?}");
            assert!(records[0].parse_error.is_none(), "{file:?}");
        }
        // Over the limit: that line alone is rejected, with or without a final
        // line feed, and the lines around it are read.
        for file in [
            "{}\n{\"a\":\"a much longer line\"}\n{\"b\":1}\n",
            "{}\n{\"a\":\"a much longer line\"}\n{\"b\":1}",
            "{}\n{\"a\":12}\n{\"b\":1}\n",
        ] {
            let records = read(file);
            let lines: Vec<_> = records.iter().map(|r| r.line).collect();
            assert_eq!(lines, [1, 2, 3], "{file:?}");
            assert!(records[0].parse_error.is_none() && records[2].parse_error.is_none());
            let error = records[1].parse_error.as_deref().unwrap();
            assert!(error.contains("line 2 is longer than 7 bytes"), "{error}");
            assert!(
                records[1].raw["_text"]
                    .as_str()
                    .unwrap()
                    .starts_with("{\"a\":")
            );
        }
        // A last line over the limit, without a line feed, ends the file.
        let records = read("{}\n{\"a\":\"a much longer line\"}");
        assert_eq!(records.len(), 2);
        assert!(records[1].parse_error.is_some());
    }

    #[test]
    fn a_line_over_the_limit_is_one_rejected_row_on_the_passthrough_path() {
        let file = "{}\n{\"a\":\"a much longer line\"}\n{\"b\":1}";
        let mut rows = Vec::new();
        let count = stream_passthrough_within(file.as_bytes(), 7, |line, row| {
            rows.push((line, row));
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 3);
        assert!(matches!(
            &rows[1],
            (2, PassthroughLine::ParseRejected { error, .. })
                if error.starts_with("line 2 is longer than 7 bytes")
        ));
        assert_eq!(rows[2].0, 3);
    }

    /// Both readers of a file HFS reads itself, with lines over 40 bytes.
    #[test]
    fn a_long_line_hfs_will_read_is_handed_over_by_its_type_and_id() {
        const MAX: usize = 40;
        let pad = "x".repeat(20_000);
        // Whether the line is identified, as `Binary/b`.
        let cases = [
            (
                format!(r#"{{"resourceType":"Binary","data":"{pad}","id":"b"}}"#),
                true,
            ),
            (
                format!(
                    r#"{{"id":"b","meta":{{"id":"n","a":["{pad}"]}},"resourceType":"Binary"}}"#
                ),
                true,
            ),
            (
                format!(r#"{{"resourceType":"Binary","data":"{pad}"}}"#),
                false,
            ),
            (
                format!(r#"{{"resourceType":"Binary","meta":{{"id":"b"}},"data":"{pad}"}}"#),
                false,
            ),
            (
                format!(r#"{{"resourceType":"Binary","id":"b","data":"{pad}"#),
                false,
            ),
            (
                format!(r#"{{"resourceType":"Binary","id":"b","data":"{pad}"}} x"#),
                false,
            ),
            (format!(r#"["{pad}"]"#), false),
        ];
        for (long, identified) in &cases {
            for end in ["\n", "\r\n", ""] {
                let tail = if end.is_empty() {
                    String::new()
                } else {
                    format!("{{\"resourceType\":\"P\",\"id\":\"z\"}}{end}")
                };
                let file = format!("{long}{end}{tail}");
                let what = format!("{} {end:?}", &long[..40]);

                let mut rows = Vec::new();
                stream_passthrough_within(file.as_bytes(), MAX, |_, row| {
                    rows.push(row);
                    Ok(())
                })
                .unwrap();
                assert_eq!(rows.len(), if end.is_empty() { 1 } else { 2 }, "{what}");
                let records = NdjsonChunks::with_limits(file.as_bytes(), 1 << 20, MAX)
                    .handed_over(true)
                    .next_chunk(10)
                    .unwrap()
                    .unwrap();
                assert_eq!(records.len(), rows.len(), "{what}");
                if !end.is_empty() {
                    assert_eq!(records[1].raw["id"], "z", "{what}");
                    assert!(
                        matches!(&rows[1], PassthroughLine::Ready { resource_ref, .. }
                        if resource_ref == "P/z")
                    );
                }

                let raw = &records[0].raw;
                assert!(raw.get("resourceType").is_none(), "{what}");
                assert!(crate::transform::check_resource(raw).is_err(), "{what}");
                if *identified {
                    assert!(records[0].parse_error.is_none(), "{what}");
                    assert!(not_kept_key(raw).is_some(), "{what}");
                    assert!(
                        matches!(&rows[0], PassthroughLine::Ready { resource_ref, .. }
                        if resource_ref == "Binary/b"),
                        "{what}"
                    );
                } else {
                    let error = records[0].parse_error.as_deref().unwrap();
                    assert!(error.ends_with(UNIDENTIFIED), "{what}: {error}");
                    assert!(not_kept_key(raw).is_none(), "{what}");
                    assert!(matches!(&rows[0], PassthroughLine::ParseRejected { .. }));
                }
            }
        }
    }

    #[test]
    fn chunked_ndjson_fails_the_file_on_text_that_is_not_utf8() {
        let mut reader = NdjsonChunks::new(&b"{}\n{}\n\xC3\x28\n{}\n"[..]);
        assert_eq!(reader.next_chunk(2).unwrap().unwrap().len(), 2);
        let error = reader.next_chunk(2).unwrap_err();
        assert_eq!(error.to_string(), NOT_TEXT);
        assert!(chunks_of(b"\xEF\xBB\xBF\xC3\x28", 2).is_err());
        assert!(chunks_of(&[0xFF, 0xFE, 0x41], 2).is_err());
    }

    #[test]
    fn utf8_stream_validator_matches_decode_text_across_chunk_sizes() {
        let utf16le: Vec<u8> = [0xFF, 0xFE]
            .into_iter()
            .chain("a,b".encode_utf16().flat_map(u16::to_le_bytes))
            .collect();
        let utf16be: Vec<u8> = [0xFE, 0xFF]
            .into_iter()
            .chain("a,b".encode_utf16().flat_map(u16::to_be_bytes))
            .collect();
        let cases: &[(&str, &[u8])] = &[
            ("empty", b""),
            ("ascii", b"{\"resourceType\":\"Patient\",\"id\":\"1\"}\n"),
            (
                "multibyte",
                "{\"name\":\"Jos\u{00E9} \u{1F600}\"}\n".as_bytes(),
            ),
            ("utf8 bom valid", b"\xEF\xBB\xBFhello \xC3\xA9"),
            ("utf8 bom invalid byte", b"\xEF\xBB\xBFhello \xFF world"),
            ("utf8 bom truncated", b"\xEF\xBB\xBFhello \xE2\x82"),
            ("no bom invalid byte", b"hello \xC3\x28 world"),
            ("no bom truncated", b"hello \xF0\x9F\x98"),
            ("utf16le", &utf16le),
            ("utf16be", &utf16be),
        ];
        for (label, data) in cases {
            let expected = decode_text(data);
            for chunk_size in [1, 2, 3, 4, 5, 7, 16, 64] {
                let mut v = Utf8StreamValidator::new();
                for chunk in data.chunks(chunk_size) {
                    v.push(chunk);
                }
                let got = v.finish();
                match (&expected, &got) {
                    (Ok(_), Ok(StreamedEncoding::Utf8 { skip_bom })) => {
                        assert_eq!(*skip_bom, data.starts_with(&[0xEF, 0xBB, 0xBF]), "{label}");
                    }
                    (Ok(_), Ok(StreamedEncoding::Utf16Le)) => {
                        assert!(data.starts_with(&[0xFF, 0xFE]), "{label}");
                    }
                    (Ok(_), Ok(StreamedEncoding::Utf16Be)) => {
                        assert!(data.starts_with(&[0xFE, 0xFF]), "{label}");
                    }
                    (Err(exp_err), Err(got_err)) => {
                        assert_eq!(
                            got_err,
                            &format!("{exp_err:#}"),
                            "{label} (chunk_size={chunk_size})"
                        );
                    }
                    _ => panic!(
                        "{label} (chunk_size={chunk_size}): expected {expected:?}, got {got:?}"
                    ),
                }
            }
        }
    }

    #[test]
    fn passthrough_line_analysis_matches_read_ndjson_and_check_resource() {
        let deep = format!(
            "{{\"resourceType\":\"Patient\",\"id\":\"deep\",\"x\":{}{}}}\n",
            "[".repeat(130),
            "]".repeat(130)
        );
        let input = format!(
            concat!(
                "{{\"resourceType\":\"Patient\",\"id\":\"p1\",\"name\":[{{\"family\":\"O'Brien\"}}]}}\r\n",
                "   \n",
                "  {{\"resourceType\":\"Observation\",\"id\":\"o/1\",\"id\":\"o/2\",\"nested\":{{\"a\":[1,2,true,null]}}}}  \n",
                "{{\"resourceType\":\"Patient\",\"id\":\"1\",\"id\":null}}\n",
                "{{\"resourceType\":\"Patient\",\"id\":\"1\",\"id\":42}}\n",
                "{{\"resourceType\":\"Patient\",\"id\":\"bad-num\",\"x\":1e400}}\n",
                "{{\"resourceType\":\"Patient\",\"id\":\"bad-surr\",\"x\":\"\\udc00x\"}}\n",
                "{deep}",
                "{{\"resourceType\":\"Patient\",\"identifier\":[{{\"system\":\"urn:s\",\"value\":\"v\"}}]}}\n",
                "{{\"resourceType\":\"Patient\",\"identifier\":[{{\"system\":\"urn:s\"}}]}}\n",
                "{{\"resourceType\":\"Observation\"}}\n",
                "{{\"id\":\"no-type\"}}\n",
                "{{\"resourceType\":\"\",\"id\":\"empty-type\"}}\n",
                "{{\"resourceType\":123,\"id\":\"num-type\"}}\n",
                "[1,2,3]\n",
                "\"just a string\"\n",
                "42\n",
                "null\n",
                "   not json at all\n",
                "{{\"resourceType\":\"Patient\",\"id\":\"p1\"}} trailing\n",
                "{{\"resourceType\":\"Patient\",\"id\":\"truncated\"\r",
            ),
            deep = deep
        );

        let mut streamed = Vec::new();
        let count = stream_passthrough_ndjson(std::io::Cursor::new(input.as_bytes()), |line, r| {
            streamed.push((line, r));
            Ok(())
        })
        .unwrap();

        let old = read_ndjson(&input);
        assert_eq!(count, old.len());
        assert_eq!(streamed.len(), old.len());

        for ((line_no, got), rec) in streamed.into_iter().zip(old) {
            assert_eq!(line_no, rec.line);
            if let Some(parse_err) = rec.parse_error {
                match got {
                    PassthroughLine::ParseRejected { raw, error } => {
                        assert_eq!(error, parse_err, "line {line_no}");
                        assert_eq!(
                            serde_json::from_str::<Value>(&raw).unwrap(),
                            rec.raw,
                            "line {line_no}"
                        );
                    }
                    other => panic!("line {line_no}: expected ParseRejected, got {other:?}"),
                }
            } else {
                match crate::transform::check_resource(&rec.raw) {
                    Ok(key @ crate::fhir::DeliveryKey::Id { .. }) => match got {
                        PassthroughLine::Ready { raw, resource_ref } => {
                            assert_eq!(
                                resource_ref,
                                crate::fhir::request_url(&key),
                                "line {line_no}"
                            );
                            assert_eq!(
                                serde_json::from_str::<Value>(&raw).unwrap(),
                                rec.raw,
                                "line {line_no}"
                            );
                        }
                        other => panic!("line {line_no}: expected Ready, got {other:?}"),
                    },
                    Ok(crate::fhir::DeliveryKey::Identifier { resource_type, .. }) => match got {
                        PassthroughLine::ValidationRejected { raw, error } => {
                            assert_eq!(
                                error,
                                format!(
                                    "{resource_type} has no id; $bulk-submit stores resources by id"
                                ),
                                "line {line_no}"
                            );
                            assert_eq!(
                                serde_json::from_str::<Value>(&raw).unwrap(),
                                rec.raw,
                                "line {line_no}"
                            );
                        }
                        other => {
                            panic!("line {line_no}: expected ValidationRejected, got {other:?}")
                        }
                    },
                    Err(msg) => match got {
                        PassthroughLine::ValidationRejected { raw, error } => {
                            assert_eq!(error, msg, "line {line_no}");
                            assert_eq!(
                                serde_json::from_str::<Value>(&raw).unwrap(),
                                rec.raw,
                                "line {line_no}"
                            );
                        }
                        other => {
                            panic!("line {line_no}: expected ValidationRejected, got {other:?}")
                        }
                    },
                }
            }
        }
    }
}
