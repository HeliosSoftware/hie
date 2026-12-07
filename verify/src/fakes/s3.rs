//! `FakeS3`: an S3-compatible bucket on loopback with real SigV4 checks
//! (header-signed and pre-signed), path-style and virtual-hosted addressing,
//! anonymous reads, and a log of every operation with who signed it. Each
//! request is journaled before a fault or a refusal applies.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use bytes::Bytes;
use serde::Serialize;

use super::sigv4::{self, Refusal};
use super::{Faults, Reply, Req, Server, handler, with_fault};

/// One object.
#[derive(Clone, Debug)]
pub struct Object {
    pub bytes: Bytes,
    pub last_modified: chrono::DateTime<chrono::Utc>,
    pub etag: String,
}

/// How the bucket decides who may do what.
#[derive(Clone, Debug)]
pub enum Access {
    /// Every request must carry a valid SigV4 signature by one of these keys
    /// (access key id → secret access key).
    Signed(BTreeMap<String, String>),
    /// Anyone reads without a signature; writes are refused unless allowed.
    Public { writes: bool },
}

/// What one request did, after authentication.
#[derive(Clone, Debug, Serialize)]
pub struct Op {
    pub seq: u64,
    /// `list`, `get`, `head`, `put`, `copy`, `delete`, `refused`.
    pub op: String,
    pub key: String,
    /// The key copied from (`copy`).
    pub from: Option<String>,
    /// The access key id that signed it; `None` for an unsigned request.
    pub access_key: Option<String>,
    pub region: Option<String>,
    pub presigned: bool,
    /// The refusal code when refused.
    pub refused: Option<String>,
    /// `path` or `virtual`.
    pub style: String,
    pub query: String,
}

#[derive(Default)]
pub struct S3State {
    pub objects: BTreeMap<String, Object>,
    pub ops: Vec<Op>,
    /// Objects per list page (S3's `MaxKeys`); 1000 by default.
    pub page_size: usize,
}

#[derive(Clone)]
pub struct FakeS3 {
    pub server: Server,
    pub bucket: String,
    pub faults: Faults,
    pub state: Arc<Mutex<S3State>>,
    pub access: Arc<Mutex<Access>>,
}

/// `LastModified` for a new object: a few seconds in the past. A host
/// whose wall clock is stepped back (a VM's time sync) would otherwise show
/// the engine an object from its future, which it treats as too young to
/// take; real S3 stamps objects with its own, steady clock.
fn stamp() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now() - chrono::Duration::seconds(5)
}

impl FakeS3 {
    pub async fn start(
        name: &str,
        bind: &str,
        engine_host: &str,
        bucket: &str,
        access: Access,
    ) -> Result<FakeS3> {
        let state = Arc::new(Mutex::new(S3State {
            page_size: 1000,
            ..Default::default()
        }));
        let faults = Faults::default();
        let access = Arc::new(Mutex::new(access));
        let (st, f, acc, b) = (
            state.clone(),
            faults.clone(),
            access.clone(),
            bucket.to_string(),
        );
        let server = Server::start(
            name,
            bind,
            engine_host,
            handler(move |req: Req| {
                let (st, f, acc, b) = (st.clone(), f.clone(), acc.clone(), b.clone());
                async move { with_fault(&f, &req, || async { serve(&st, &acc, &b, &req) }).await }
            }),
        )
        .await?;
        Ok(FakeS3 {
            server,
            bucket: bucket.to_string(),
            faults,
            state,
            access,
        })
    }

    /// The endpoint the engine is configured with (`endpoint:`).
    pub fn engine_endpoint(&self) -> String {
        self.server.engine_url()
    }

    pub fn put_object(&self, key: &str, bytes: impl Into<Bytes>) {
        self.put_object_at(key, bytes, stamp());
    }

    pub fn put_object_at(
        &self,
        key: &str,
        bytes: impl Into<Bytes>,
        at: chrono::DateTime<chrono::Utc>,
    ) {
        let bytes = bytes.into();
        let etag = format!("\"{}\"", &sigv4::sha256_hex(&bytes)[..32]);
        self.state.lock().unwrap().objects.insert(
            key.to_string(),
            Object {
                bytes,
                last_modified: at,
                etag,
            },
        );
    }

    pub fn remove_object(&self, key: &str) {
        self.state.lock().unwrap().objects.remove(key);
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|o| o.bytes.clone())
    }

    pub fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    pub fn ops(&self) -> Vec<Op> {
        self.state.lock().unwrap().ops.clone()
    }

    /// Operations of one kind (`get`, `put`, ...).
    pub fn ops_of(&self, op: &str) -> Vec<Op> {
        self.ops().into_iter().filter(|o| o.op == op).collect()
    }

    /// Writes of any kind: puts, copies and deletes.
    pub fn writes(&self) -> Vec<Op> {
        self.ops()
            .into_iter()
            .filter(|o| matches!(o.op.as_str(), "put" | "copy" | "delete"))
            .collect()
    }

    pub fn set_page_size(&self, n: usize) {
        self.state.lock().unwrap().page_size = n.max(1);
    }

    pub fn set_access(&self, access: Access) {
        *self.access.lock().unwrap() = access;
    }

    /// A pre-signed GET URL for `key`, valid `expires` seconds (for tests of
    /// the verifier and for consumers that hand objects over).
    pub fn presign(&self, key: &str, access_key: &str, secret: &str, expires: u64) -> String {
        let path = format!("/{}/{}", self.bucket, encode_key(key));
        let host = format!("127.0.0.1:{}", self.server.port());
        let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let q = sigv4::presign_query(&path, &host, access_key, secret, "us-east-1", &now, expires)
            .expect("presign");
        format!("http://{host}{path}?{q}")
    }
}

/// A key encoded as S3 clients put it in a path: every segment strictly.
pub fn encode_key(key: &str) -> String {
    const SEGMENT: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    key.split('/')
        .map(|s| percent_encoding::utf8_percent_encode(s, SEGMENT).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn error(status: u16, code: &str, message: &str) -> Reply {
    Reply::bytes(
        status,
        "application/xml",
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{}</Message></Error>",
            xml_escape(message)
        ),
    )
}

fn http_date(at: chrono::DateTime<chrono::Utc>) -> String {
    at.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

fn serve(state: &Mutex<S3State>, access: &Mutex<Access>, bucket: &str, req: &Req) -> Reply {
    // Virtual-hosted (`bucket.host`) or path style (`/bucket/key`).
    let host = req.header("host").unwrap_or_default().to_string();
    let (style, rest) = if host.starts_with(&format!("{bucket}.")) {
        ("virtual", req.path.clone())
    } else {
        let Some(rest) = req.path.strip_prefix(&format!("/{bucket}")) else {
            return error(404, "NoSuchBucket", "The specified bucket does not exist");
        };
        ("path", rest.to_string())
    };
    let key = decode(rest.trim_start_matches('/'));
    let mut op = Op {
        seq: req.seq,
        op: String::new(),
        key: key.clone(),
        from: None,
        access_key: None,
        region: None,
        presigned: false,
        refused: None,
        style: style.to_string(),
        query: req.query.clone(),
    };
    let write = matches!(req.method.as_str(), "PUT" | "DELETE" | "POST");
    let access = access.lock().unwrap().clone();
    let auth = match &access {
        Access::Signed(keys) => {
            let lookup = |k: &str| keys.get(k).cloned();
            sigv4::verify(
                &req.method,
                &req.path,
                &req.query,
                &req.headers,
                &req.body,
                &lookup,
            )
            .map(Some)
        }
        Access::Public { writes } => {
            if req.header("authorization").is_some() {
                // A public bucket still checks a signature it is sent; the
                // stand-in has no keys, so any signature is refused.
                Err(Refusal::InvalidAccessKeyId("unexpected signature".into()))
            } else if write && !writes {
                Err(Refusal::Missing)
            } else {
                Ok(None)
            }
        }
    };
    let mut st = state.lock().unwrap();
    match auth {
        Ok(Some(signer)) => {
            if signer.service != "s3" {
                op.op = "refused".into();
                op.refused = Some("SignatureDoesNotMatch".into());
                st.ops.push(op);
                return error(
                    403,
                    "SignatureDoesNotMatch",
                    "the credential scope names another service",
                );
            }
            op.access_key = Some(signer.access_key);
            op.region = Some(signer.region);
            op.presigned = signer.presigned;
        }
        Ok(None) => {}
        Err(r) => {
            op.op = "refused".into();
            op.refused = Some(r.code().to_string());
            let msg = match &r {
                Refusal::SignatureDoesNotMatch(_) => {
                    "The request signature we calculated does not match the signature you provided"
                        .to_string()
                }
                Refusal::InvalidAccessKeyId(_) => {
                    "The AWS Access Key Id you provided does not exist in our records".to_string()
                }
                Refusal::Missing => "Access Denied".to_string(),
                Refusal::Expired => "Request has expired".to_string(),
                Refusal::Malformed(m) => m.clone(),
            };
            st.ops.push(op);
            return error(403, r.code(), &msg);
        }
    }
    match (req.method.as_str(), key.is_empty()) {
        ("GET", true) => {
            op.op = "list".into();
            let q: BTreeMap<String, String> = req.query_pairs().into_iter().collect();
            let prefix = q.get("prefix").cloned().unwrap_or_default();
            let after = q
                .get("continuation-token")
                .or_else(|| q.get("start-after"))
                .cloned()
                .unwrap_or_default();
            let page = st.page_size;
            let matching: Vec<(&String, &Object)> = st
                .objects
                .iter()
                .filter(|(k, _)| {
                    k.starts_with(&prefix) && (after.is_empty() || k.as_str() > after.as_str())
                })
                .collect();
            let truncated = matching.len() > page;
            let shown = &matching[..matching.len().min(page)];
            let mut body = String::from(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            );
            body.push_str(&format!(
                "<Name>{}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{page}</MaxKeys><IsTruncated>{truncated}</IsTruncated>",
                xml_escape(bucket),
                xml_escape(&prefix),
                shown.len()
            ));
            for (k, o) in shown {
                body.push_str(&format!(
                    "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                    xml_escape(k),
                    o.last_modified.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    xml_escape(&o.etag),
                    o.bytes.len()
                ));
            }
            if truncated && let Some((last, _)) = shown.last() {
                body.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    xml_escape(last)
                ));
            }
            body.push_str("</ListBucketResult>");
            st.ops.push(op);
            Reply::bytes(200, "application/xml", body)
        }
        ("GET" | "HEAD", false) => {
            op.op = if req.method == "GET" { "get" } else { "head" }.into();
            let found = st.objects.get(&key).cloned();
            st.ops.push(op);
            match found {
                None => error(404, "NoSuchKey", "The specified key does not exist."),
                Some(o) => {
                    let body = if req.method == "GET" {
                        o.bytes.clone()
                    } else {
                        Bytes::new()
                    };
                    Reply::Http {
                        status: 200,
                        headers: vec![
                            ("content-type".into(), "application/octet-stream".into()),
                            ("etag".into(), o.etag.clone()),
                            ("last-modified".into(), http_date(o.last_modified)),
                        ],
                        body,
                    }
                }
            }
        }
        ("PUT", false) => {
            if let Some(source) = req.header("x-amz-copy-source") {
                op.op = "copy".into();
                let source = decode(source.trim_start_matches('/'));
                let from = source
                    .strip_prefix(&format!("{bucket}/"))
                    .unwrap_or(&source)
                    .to_string();
                op.from = Some(from.clone());
                let found = st.objects.get(&from).cloned();
                st.ops.push(op);
                match found {
                    None => error(404, "NoSuchKey", "The specified key does not exist."),
                    Some(o) => {
                        let now = chrono::Utc::now();
                        let etag = o.etag.clone();
                        st.objects.insert(
                            key,
                            Object {
                                last_modified: stamp(),
                                ..o
                            },
                        );
                        Reply::bytes(
                            200,
                            "application/xml",
                            format!(
                                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult><LastModified>{}</LastModified><ETag>{}</ETag></CopyObjectResult>",
                                now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                                xml_escape(&etag)
                            ),
                        )
                    }
                }
            } else {
                op.op = "put".into();
                st.ops.push(op);
                let etag = format!("\"{}\"", &sigv4::sha256_hex(&req.body)[..32]);
                st.objects.insert(
                    key,
                    Object {
                        bytes: req.body.clone(),
                        last_modified: stamp(),
                        etag: etag.clone(),
                    },
                );
                Reply::status(200).header("etag", &etag)
            }
        }
        ("DELETE", false) => {
            op.op = "delete".into();
            st.ops.push(op);
            st.objects.remove(&key);
            Reply::status(204)
        }
        _ => {
            op.op = "refused".into();
            op.refused = Some("NotImplemented".into());
            st.ops.push(op);
            error(501, "NotImplemented", "not implemented by the stand-in")
        }
    }
}
