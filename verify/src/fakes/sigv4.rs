//! AWS Signature Version 4: the signer and the verifier the S3 and SQS
//! stand-ins use. Verification rebuilds the canonical request from what was
//! received, exactly as AWS does, so a request the engine signed wrongly (the
//! wrong key, region, service, header set or payload hash) is refused as AWS
//! would refuse it.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use hmac::{Hmac, KeyInit, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest, Sha256};

/// What RFC 3986 leaves unreserved; everything else is percent-encoded.
const STRICT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
/// The same, keeping `/` (a path).
const STRICT_PATH: &AsciiSet = &STRICT.remove(b'/');

pub const ALGORITHM: &str = "AWS4-HMAC-SHA256";
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("any key length");
    m.update(data);
    m.finalize().into_bytes().to_vec()
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// The key derived for one day, region and service.
pub fn signing_key(secret: &str, date: &str, region: &str, service: &str) -> Vec<u8> {
    let k = hmac(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k = hmac(&k, region.as_bytes());
    let k = hmac(&k, service.as_bytes());
    hmac(&k, b"aws4_request")
}

/// A request as the signature sees it.
#[derive(Clone, Debug)]
pub struct Signable<'a> {
    pub method: &'a str,
    /// The path as sent (percent-encoded once).
    pub path: &'a str,
    /// The query as sent (undecoded).
    pub query: &'a str,
    /// Lowercase header names.
    pub headers: &'a BTreeMap<String, String>,
    /// The payload hash the canonical request ends with.
    pub payload_hash: String,
}

/// The canonical URI: S3 signs the path as sent; other services encode it
/// once more.
pub fn canonical_uri(service: &str, path: &str) -> String {
    let path = if path.is_empty() { "/" } else { path };
    if service == "s3" {
        path.to_string()
    } else {
        utf8_percent_encode(path, STRICT_PATH).to_string()
    }
}

/// The canonical query: decoded pairs, sorted by name, each re-encoded
/// strictly. `skip` leaves a parameter out (the signature of a pre-signed URL).
pub fn canonical_query(query: &str, skip: Option<&str>) -> String {
    let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .filter(|(k, _)| Some(k.as_str()) != skip)
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| {
            format!(
                "{}={}",
                utf8_percent_encode(k, STRICT),
                utf8_percent_encode(v, STRICT)
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

fn canonical_headers(headers: &BTreeMap<String, String>, signed: &[&str]) -> Result<String> {
    let mut out = String::new();
    for name in signed {
        let Some(value) = headers.get(*name) else {
            bail!("the signed header {name} is missing");
        };
        let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
        out.push_str(name);
        out.push(':');
        out.push_str(&collapsed);
        out.push('\n');
    }
    Ok(out)
}

/// The string to sign, from the canonical request.
pub fn string_to_sign(
    req: &Signable<'_>,
    service: &str,
    amz_date: &str,
    scope: &str,
    signed: &[&str],
    skip_query: Option<&str>,
) -> Result<(String, String)> {
    let canonical = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        req.method,
        canonical_uri(service, req.path),
        canonical_query(req.query, skip_query),
        canonical_headers(req.headers, signed)?,
        signed.join(";"),
        req.payload_hash
    );
    let sts = format!(
        "{ALGORITHM}\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    Ok((canonical, sts))
}

/// Signs a request with header authentication; returns the `Authorization`
/// value. `headers` must already hold every header in `signed`.
pub fn authorization(
    req: &Signable<'_>,
    access_key: &str,
    secret: &str,
    region: &str,
    service: &str,
    amz_date: &str,
    signed: &[&str],
) -> Result<String> {
    let day = &amz_date[..8];
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let (_, sts) = string_to_sign(req, service, amz_date, &scope, signed, None)?;
    let sig = hex::encode(hmac(
        &signing_key(secret, day, region, service),
        sts.as_bytes(),
    ));
    Ok(format!(
        "{ALGORITHM} Credential={access_key}/{scope}, SignedHeaders={}, Signature={sig}",
        signed.join(";")
    ))
}

/// Who signed a request that verified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Signer {
    pub access_key: String,
    pub region: String,
    pub service: String,
    pub presigned: bool,
}

/// Why a request was refused, as AWS names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No signature at all.
    Missing,
    InvalidAccessKeyId(String),
    SignatureDoesNotMatch(String),
    Expired,
    Malformed(String),
}

impl Refusal {
    pub fn code(&self) -> &'static str {
        match self {
            Refusal::Missing => "AccessDenied",
            Refusal::InvalidAccessKeyId(_) => "InvalidAccessKeyId",
            Refusal::SignatureDoesNotMatch(_) => "SignatureDoesNotMatch",
            Refusal::Expired => "AccessDenied",
            Refusal::Malformed(_) => "AuthorizationHeaderMalformed",
        }
    }
}

fn parse_credential(cred: &str) -> Option<(String, String, String, String)> {
    // AKID/20150830/us-east-1/service/aws4_request
    let parts: Vec<&str> = cred.split('/').collect();
    if parts.len() != 5 || parts[4] != "aws4_request" {
        return None;
    }
    Some((
        parts[0].to_string(),
        parts[1].to_string(),
        parts[2].to_string(),
        parts[3].to_string(),
    ))
}

/// Verifies a request signed in its `Authorization` header or as a pre-signed
/// URL. `secret_for` answers the secret of an access key id; `body` is checked
/// against a payload hash that names one.
pub fn verify(
    method: &str,
    path: &str,
    query: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
    secret_for: &dyn Fn(&str) -> Option<String>,
) -> Result<Signer, Refusal> {
    if let Some(auth) = headers.get("authorization") {
        return verify_header(method, path, query, headers, body, auth, secret_for);
    }
    let q: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    if q.contains_key("X-Amz-Signature") {
        return verify_presigned(method, path, query, headers, &q, secret_for);
    }
    Err(Refusal::Missing)
}

fn verify_header(
    method: &str,
    path: &str,
    query: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
    auth: &str,
    secret_for: &dyn Fn(&str) -> Option<String>,
) -> Result<Signer, Refusal> {
    let Some(rest) = auth.strip_prefix(&format!("{ALGORITHM} ")) else {
        return Err(Refusal::Malformed(format!(
            "not {ALGORITHM}: {}",
            auth.split(' ').next().unwrap_or("")
        )));
    };
    let mut fields = BTreeMap::new();
    for part in rest.split(',') {
        if let Some((k, v)) = part.trim().split_once('=') {
            fields.insert(k.to_string(), v.to_string());
        }
    }
    let (Some(cred), Some(signed), Some(sig)) = (
        fields.get("Credential"),
        fields.get("SignedHeaders"),
        fields.get("Signature"),
    ) else {
        return Err(Refusal::Malformed(
            "Credential, SignedHeaders or Signature missing".into(),
        ));
    };
    let Some((access_key, day, region, service)) = parse_credential(cred) else {
        return Err(Refusal::Malformed(format!("bad credential scope {cred}")));
    };
    let Some(amz_date) = headers.get("x-amz-date") else {
        return Err(Refusal::Malformed("no x-amz-date".into()));
    };
    if !amz_date.starts_with(&day) {
        return Err(Refusal::Malformed(
            "the scope's day is not x-amz-date's".into(),
        ));
    }
    let signed: Vec<&str> = signed.split(';').collect();
    if !signed.contains(&"host") {
        return Err(Refusal::Malformed("host is not signed".into()));
    }
    let payload_hash = match headers.get("x-amz-content-sha256") {
        Some(h) => {
            if h != UNSIGNED_PAYLOAD && !h.starts_with("STREAMING-") && *h != sha256_hex(body) {
                return Err(Refusal::SignatureDoesNotMatch(
                    "x-amz-content-sha256 is not the body's hash".into(),
                ));
            }
            h.clone()
        }
        None => sha256_hex(body),
    };
    let Some(secret) = secret_for(&access_key) else {
        return Err(Refusal::InvalidAccessKeyId(access_key));
    };
    let req = Signable {
        method,
        path,
        query,
        headers,
        payload_hash,
    };
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let (canonical, sts) = string_to_sign(&req, &service, amz_date, &scope, &signed, None)
        .map_err(|e| Refusal::Malformed(e.to_string()))?;
    let expected = hex::encode(hmac(
        &signing_key(&secret, &day, &region, &service),
        sts.as_bytes(),
    ));
    if !constant_eq(expected.as_bytes(), sig.as_bytes()) {
        return Err(Refusal::SignatureDoesNotMatch(format!(
            "canonical request was:\n{canonical}"
        )));
    }
    Ok(Signer {
        access_key,
        region,
        service,
        presigned: false,
    })
}

fn verify_presigned(
    method: &str,
    path: &str,
    query: &str,
    headers: &BTreeMap<String, String>,
    q: &BTreeMap<String, String>,
    secret_for: &dyn Fn(&str) -> Option<String>,
) -> Result<Signer, Refusal> {
    if q.get("X-Amz-Algorithm").map(String::as_str) != Some(ALGORITHM) {
        return Err(Refusal::Malformed("X-Amz-Algorithm".into()));
    }
    let (Some(cred), Some(amz_date), Some(expires), Some(signed), Some(sig)) = (
        q.get("X-Amz-Credential"),
        q.get("X-Amz-Date"),
        q.get("X-Amz-Expires"),
        q.get("X-Amz-SignedHeaders"),
        q.get("X-Amz-Signature"),
    ) else {
        return Err(Refusal::Malformed(
            "a pre-signed parameter is missing".into(),
        ));
    };
    let Some((access_key, day, region, service)) = parse_credential(cred) else {
        return Err(Refusal::Malformed(format!("bad credential scope {cred}")));
    };
    let Ok(at) = chrono::NaiveDateTime::parse_from_str(amz_date, "%Y%m%dT%H%M%SZ") else {
        return Err(Refusal::Malformed("X-Amz-Date".into()));
    };
    let Ok(expires) = expires.parse::<i64>() else {
        return Err(Refusal::Malformed("X-Amz-Expires".into()));
    };
    let until = at.and_utc() + chrono::Duration::seconds(expires);
    if chrono::Utc::now() > until {
        return Err(Refusal::Expired);
    }
    let Some(secret) = secret_for(&access_key) else {
        return Err(Refusal::InvalidAccessKeyId(access_key));
    };
    let signed: Vec<&str> = signed.split(';').collect();
    let req = Signable {
        method,
        path,
        query,
        headers,
        payload_hash: UNSIGNED_PAYLOAD.to_string(),
    };
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let (canonical, sts) = string_to_sign(
        &req,
        &service,
        amz_date,
        &scope,
        &signed,
        Some("X-Amz-Signature"),
    )
    .map_err(|e| Refusal::Malformed(e.to_string()))?;
    let expected = hex::encode(hmac(
        &signing_key(&secret, &day, &region, &service),
        sts.as_bytes(),
    ));
    if !constant_eq(expected.as_bytes(), sig.as_bytes()) {
        return Err(Refusal::SignatureDoesNotMatch(format!(
            "canonical request was:\n{canonical}"
        )));
    }
    Ok(Signer {
        access_key,
        region,
        service,
        presigned: true,
    })
}

/// A pre-signed GET URL's query (`X-Amz-*`, signature last), for `host`.
pub fn presign_query(
    path: &str,
    host: &str,
    access_key: &str,
    secret: &str,
    region: &str,
    amz_date: &str,
    expires: u64,
) -> Result<String> {
    let day = &amz_date[..8];
    let scope = format!("{day}/{region}/s3/aws4_request");
    let base = format!(
        "X-Amz-Algorithm={ALGORITHM}&X-Amz-Credential={}&X-Amz-Date={amz_date}&X-Amz-Expires={expires}&X-Amz-SignedHeaders=host",
        utf8_percent_encode(&format!("{access_key}/{scope}"), STRICT)
    );
    let mut headers = BTreeMap::new();
    headers.insert("host".to_string(), host.to_string());
    let req = Signable {
        method: "GET",
        path,
        query: &base,
        headers: &headers,
        payload_hash: UNSIGNED_PAYLOAD.to_string(),
    };
    let (_, sts) = string_to_sign(&req, "s3", amz_date, &scope, &["host"], None)?;
    let sig = hex::encode(hmac(
        &signing_key(secret, day, region, "s3"),
        sts.as_bytes(),
    ));
    Ok(format!("{base}&X-Amz-Signature={sig}"))
}

fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Checks the signer and the verifier against the AWS SigV4 test vectors
/// (`aws-sig-v4-test-suite`: get-vanilla, post-vanilla,
/// get-vanilla-query-order-key-case) and the S3 documentation's examples
/// (header-signed GetObject, pre-signed GET).
pub fn self_test() -> anyhow::Result<()> {
    const AKID: &str = "AKIDEXAMPLE";
    const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
    const DATE: &str = "20150830T123600Z";
    let suite = [
        (
            "get-vanilla",
            "GET",
            "/",
            "",
            "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
        ),
        (
            "post-vanilla",
            "POST",
            "/",
            "",
            "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b",
        ),
        (
            "get-vanilla-query-order-key-case",
            "GET",
            "/",
            "Param2=value2&Param1=value1",
            "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
        ),
    ];
    for (name, method, path, query, want) in suite {
        let mut headers = BTreeMap::new();
        headers.insert("host".to_string(), "example.amazonaws.com".to_string());
        headers.insert("x-amz-date".to_string(), DATE.to_string());
        let req = Signable {
            method,
            path,
            query,
            headers: &headers,
            payload_hash: sha256_hex(b""),
        };
        let auth = authorization(
            &req,
            AKID,
            SECRET,
            "us-east-1",
            "service",
            DATE,
            &["host", "x-amz-date"],
        )?;
        if !auth.ends_with(&format!("Signature={want}")) {
            bail!("SigV4 test vector {name}: signed {auth}, expected signature {want}");
        }
        headers.insert("authorization".into(), auth);
        let secret_for = |k: &str| (k == AKID).then(|| SECRET.to_string());
        // The verifier checks freshness only for pre-signed URLs.
        let got = verify(method, path, query, &headers, b"", &secret_for)
            .map_err(|e| anyhow::anyhow!("SigV4 test vector {name} did not verify: {e:?}"))?;
        if got.access_key != AKID || got.region != "us-east-1" || got.service != "service" {
            bail!("SigV4 test vector {name}: verified as {got:?}");
        }
        // A wrong secret must not verify.
        let wrong = |k: &str| (k == AKID).then(|| "not-the-secret".to_string());
        if verify(method, path, query, &headers, b"", &wrong).is_ok() {
            bail!("SigV4 test vector {name}: verified under the wrong secret");
        }
    }

    // S3: GET /test.txt with a Range header (Amazon S3 API reference,
    // "Signature Calculations for the Authorization Header", example 1).
    const S3_AKID: &str = "AKIAIOSFODNN7EXAMPLE";
    const S3_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    let mut headers = BTreeMap::new();
    headers.insert(
        "host".to_string(),
        "examplebucket.s3.amazonaws.com".to_string(),
    );
    headers.insert("range".to_string(), "bytes=0-9".to_string());
    headers.insert("x-amz-content-sha256".to_string(), sha256_hex(b""));
    headers.insert("x-amz-date".to_string(), "20130524T000000Z".to_string());
    let req = Signable {
        method: "GET",
        path: "/test.txt",
        query: "",
        headers: &headers,
        payload_hash: sha256_hex(b""),
    };
    let auth = authorization(
        &req,
        S3_AKID,
        S3_SECRET,
        "us-east-1",
        "s3",
        "20130524T000000Z",
        &["host", "range", "x-amz-content-sha256", "x-amz-date"],
    )?;
    let want = "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
    if !auth.ends_with(&format!("Signature={want}")) {
        bail!("S3 GetObject example: signed {auth}, expected signature {want}");
    }

    // S3: a pre-signed GET valid for 86400 s (example of the same reference,
    // "Authenticating Requests: Using Query Parameters").
    let q = presign_query(
        "/test.txt",
        "examplebucket.s3.amazonaws.com",
        S3_AKID,
        S3_SECRET,
        "us-east-1",
        "20130524T000000Z",
        86400,
    )?;
    let want = "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
    if !q.ends_with(&format!("X-Amz-Signature={want}")) {
        bail!("S3 pre-signed example: built {q}, expected signature {want}");
    }
    // A fresh pre-signed URL verifies, and a tampered one does not.
    let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let q = presign_query(
        "/b/k.ndjson",
        "127.0.0.1:9",
        S3_AKID,
        S3_SECRET,
        "eu-west-1",
        &now,
        60,
    )?;
    let mut h = BTreeMap::new();
    h.insert("host".to_string(), "127.0.0.1:9".to_string());
    let secret_for = |k: &str| (k == S3_AKID).then(|| S3_SECRET.to_string());
    let ok = verify("GET", "/b/k.ndjson", &q, &h, b"", &secret_for)
        .map_err(|e| anyhow::anyhow!("a fresh pre-signed URL did not verify: {e:?}"))?;
    if !ok.presigned || ok.region != "eu-west-1" {
        bail!("pre-signed URL verified as {ok:?}");
    }
    if verify("GET", "/b/other.ndjson", &q, &h, b"", &secret_for).is_ok() {
        bail!("a pre-signed URL verified for another key");
    }
    Ok(())
}
