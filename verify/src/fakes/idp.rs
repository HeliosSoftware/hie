//! `FakeIdp`: the identity provider.
//!
//! - An OAuth `/token` endpoint for the engine's client-credentials identity
//!   towards HFS: tokens recorded (so the credential-origin oracle knows them),
//!   a programmable `expires_in`, refusals (`401`/`500`), slow answers (through
//!   the faults) and error bodies that echo the submitted client secret.
//! - A JWKS at `/jwks` with RS and ES keys, rotation (which keys are published
//!   is programmable) and an optional `Cache-Control: max-age`.
//! - JWT minting for the API's bearer tokens: `scope`/`scp`/`roles`, `iss`,
//!   `aud`, `sub`, `exp`, `nbf`, any header `kid`/`alg`, a key that is not the
//!   one the `kid` names, and unsigned or HMAC tokens for algorithm confusion.
//!
//! The RSA keys are test-only fixtures (`verify/fixtures/auth-secrets/`); the
//! EC keys are generated per stand-in.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Map, Value, json};

use super::{Faults, Reply, Req, Server, handler, with_fault};

/// The issuer the stand-in signs as (`HIE_AUTH_ISSUER`).
pub const ISSUER: &str = "https://idp.hie-verify.test/realms/hv";
/// The audience its tokens carry (`HIE_AUTH_AUDIENCE`).
pub const AUDIENCE: &str = "hie-api";
/// The client id the engine uses towards it (`HIE_FHIR_CLIENT_ID`).
pub const CLIENT_ID: &str = "hie-engine";

const RSA_A: &str = include_str!("../../fixtures/auth-secrets/rsa-a.pem");
const RSA_B: &str = include_str!("../../fixtures/auth-secrets/rsa-b.pem");

/// Which test-only RSA key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RsaKey {
    A,
    B,
}

/// A key the stand-in can sign with, and its public JWK.
#[derive(Clone)]
pub struct SigningKey {
    pub kid: String,
    pub alg: Algorithm,
    enc: EncodingKey,
    pub jwk: Value,
}

impl SigningKey {
    /// One of the two RSA fixtures, for `RS256`/`RS384`/`RS512`.
    pub fn rsa(kid: &str, which: RsaKey, alg: Algorithm) -> Result<SigningKey> {
        let pem = match which {
            RsaKey::A => RSA_A,
            RsaKey::B => RSA_B,
        };
        let der = pem_der(pem)?;
        let pair = ring::rsa::KeyPair::from_pkcs8(&der)
            .map_err(|e| anyhow::anyhow!("the RSA fixture is not PKCS#8: {e}"))?;
        let parts: ring::rsa::PublicKeyComponents<Vec<u8>> = pair.public().into();
        let jwk = json!({
            "kty": "RSA", "kid": kid, "use": "sig", "alg": format!("{alg:?}"),
            "n": URL_SAFE_NO_PAD.encode(&parts.n), "e": URL_SAFE_NO_PAD.encode(&parts.e),
        });
        Ok(SigningKey {
            kid: kid.to_string(),
            alg,
            enc: EncodingKey::from_rsa_pem(pem.as_bytes())?,
            jwk,
        })
    }

    /// A new EC key: P-256 for `ES256`, P-384 for `ES384`.
    pub fn ec(kid: &str, alg: Algorithm) -> Result<SigningKey> {
        use ring::signature::{
            ECDSA_P256_SHA256_FIXED_SIGNING, ECDSA_P384_SHA384_FIXED_SIGNING, EcdsaKeyPair, KeyPair,
        };
        let (signing, crv, len) = match alg {
            Algorithm::ES256 => (&ECDSA_P256_SHA256_FIXED_SIGNING, "P-256", 32),
            Algorithm::ES384 => (&ECDSA_P384_SHA384_FIXED_SIGNING, "P-384", 48),
            other => bail!("{other:?} is not an EC algorithm"),
        };
        let rng = ring::rand::SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(signing, &rng)
            .map_err(|_| anyhow::anyhow!("generating an EC key"))?;
        let pair = EcdsaKeyPair::from_pkcs8(signing, pkcs8.as_ref(), &rng)
            .map_err(|e| anyhow::anyhow!("reading the EC key: {e}"))?;
        let point = pair.public_key().as_ref();
        if point.len() != 1 + 2 * len || point[0] != 4 {
            bail!("unexpected EC public key encoding");
        }
        let jwk = json!({
            "kty": "EC", "kid": kid, "use": "sig", "alg": format!("{alg:?}"), "crv": crv,
            "x": URL_SAFE_NO_PAD.encode(&point[1..1 + len]),
            "y": URL_SAFE_NO_PAD.encode(&point[1 + len..]),
        });
        Ok(SigningKey {
            kid: kid.to_string(),
            alg,
            enc: EncodingKey::from_ec_der(pkcs8.as_ref()),
            jwk,
        })
    }
}

fn pem_der(pem: &str) -> Result<Vec<u8>> {
    let body: String = pem
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .map(str::trim)
        .collect();
    STANDARD.decode(body).context("decoding a PEM body")
}

/// How `/token` answers a client that presents the right credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokenMode {
    /// A fresh access token.
    Issue,
    /// This status with `{"error": "server_error"}`.
    Refuse(u16),
    /// This status with an error body that repeats the submitted client secret,
    /// as a careless provider might.
    EchoSecret(u16),
}

pub struct IdpState {
    /// Access tokens issued by `/token`, oldest first.
    pub issued: Vec<String>,
    /// `expires_in` of the next tokens.
    pub expires_in: u64,
    pub token_mode: TokenMode,
    /// Every key the stand-in can sign with, by kid.
    pub keys: BTreeMap<String, SigningKey>,
    /// The kids `/jwks` serves, in order.
    pub published: Vec<String>,
    /// `Cache-Control: max-age` on `/jwks`.
    pub jwks_max_age: Option<u64>,
}

#[derive(Clone)]
pub struct FakeIdp {
    pub server: Server,
    pub faults: Faults,
    pub state: Arc<Mutex<IdpState>>,
    pub client_id: String,
    pub client_secret: String,
}

/// The kid of the key every stand-in starts with (RSA fixture A, `RS256`).
pub const DEFAULT_KID: &str = "hv-rs-a";

impl FakeIdp {
    pub async fn start(bind: &str, engine_host: &str, client_secret: &str) -> Result<FakeIdp> {
        let faults = Faults::default();
        let first = SigningKey::rsa(DEFAULT_KID, RsaKey::A, Algorithm::RS256)?;
        let state = Arc::new(Mutex::new(IdpState {
            issued: Vec::new(),
            expires_in: 300,
            token_mode: TokenMode::Issue,
            keys: BTreeMap::from([(DEFAULT_KID.to_string(), first)]),
            published: vec![DEFAULT_KID.to_string()],
            jwks_max_age: None,
        }));
        let (f2, s2) = (faults.clone(), state.clone());
        let client_id = CLIENT_ID.to_string();
        let (cid, csec) = (client_id.clone(), client_secret.to_string());
        let server = Server::start(
            "idp",
            bind,
            engine_host,
            handler(move |req: Req| {
                let (faults, state, cid, csec) =
                    (f2.clone(), s2.clone(), cid.clone(), csec.clone());
                async move {
                    let r = req.clone();
                    with_fault(&faults, &req, || async move {
                        match (r.method.as_str(), r.path.as_str()) {
                            ("POST", "/token") => token(&r, &state, &cid, &csec),
                            ("GET", "/jwks") => jwks(&state),
                            _ => Reply::status(404),
                        }
                    })
                    .await
                }
            }),
        )
        .await?;
        Ok(FakeIdp {
            server,
            faults,
            state,
            client_id,
            client_secret: client_secret.to_string(),
        })
    }

    pub fn token_url(&self) -> String {
        format!("{}/token", self.server.engine_url())
    }

    pub fn jwks_url(&self) -> String {
        format!("{}/jwks", self.server.engine_url())
    }

    pub fn issued(&self) -> Vec<String> {
        self.state.lock().unwrap().issued.clone()
    }

    pub fn set_expires_in(&self, secs: u64) {
        self.state.lock().unwrap().expires_in = secs;
    }

    pub fn set_token_mode(&self, mode: TokenMode) {
        self.state.lock().unwrap().token_mode = mode;
    }

    /// The `/token` requests received, each as its decoded form.
    pub fn token_requests(&self) -> Vec<Vec<(String, String)>> {
        self.server
            .journal
            .matching(|r| r.method == "POST" && r.path == "/token")
            .iter()
            .map(|r| {
                url::form_urlencoded::parse(&r.body)
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect()
            })
            .collect()
    }

    /// How many times `/jwks` was fetched.
    pub fn jwks_fetches(&self) -> usize {
        self.server
            .journal
            .count(|r| r.method == "GET" && r.path == "/jwks")
    }

    /// Adds a signing key (not published until `publish` names it).
    pub fn add_key(&self, key: SigningKey) {
        self.state.lock().unwrap().keys.insert(key.kid.clone(), key);
    }

    /// The kids `/jwks` serves from now on.
    pub fn publish(&self, kids: &[&str]) {
        self.state.lock().unwrap().published = kids.iter().map(|k| k.to_string()).collect();
    }

    pub fn set_jwks_max_age(&self, secs: Option<u64>) {
        self.state.lock().unwrap().jwks_max_age = secs;
    }

    /// A JWT the API accepts by default: this issuer and audience, subject
    /// `hv-user`, ten minutes of life, signed with the default key; no scope.
    pub fn jwt(&self) -> Jwt {
        let now = chrono::Utc::now().timestamp();
        let mut claims = Map::new();
        claims.insert("iss".into(), ISSUER.into());
        claims.insert("aud".into(), AUDIENCE.into());
        claims.insert("sub".into(), "hv-user".into());
        claims.insert("iat".into(), now.into());
        claims.insert("exp".into(), (now + 600).into());
        Jwt {
            state: self.state.clone(),
            claims,
            kid: Some(DEFAULT_KID.to_string()),
            signed_by: None,
            alg: None,
        }
    }

    /// A valid token whose `scope` claim is `scope`.
    pub fn token(&self, scope: &str) -> String {
        self.jwt().claim("scope", scope).sign()
    }

    /// A token with `scope` signed with the most recently published key
    /// (what an engine that followed a rotation accepts).
    pub fn current_token(&self, scope: &str) -> String {
        let kid = self
            .state
            .lock()
            .unwrap()
            .published
            .last()
            .cloned()
            .unwrap_or_else(|| DEFAULT_KID.to_string());
        self.jwt().kid(&kid).claim("scope", scope).sign()
    }
}

/// A JWT being described; `sign` produces it.
pub struct Jwt {
    state: Arc<Mutex<IdpState>>,
    claims: Map<String, Value>,
    kid: Option<String>,
    signed_by: Option<String>,
    alg: Option<Algorithm>,
}

impl Jwt {
    pub fn claim(mut self, k: &str, v: impl Into<Value>) -> Self {
        self.claims.insert(k.to_string(), v.into());
        self
    }

    pub fn without(mut self, k: &str) -> Self {
        self.claims.remove(k);
        self
    }

    /// `exp` this many seconds from now (negative: in the past).
    pub fn expires_in(self, secs: i64) -> Self {
        let now = chrono::Utc::now().timestamp();
        self.claim("exp", now + secs)
    }

    /// The header's `kid`, and the key that signs unless `signed_by` says otherwise.
    pub fn kid(mut self, kid: &str) -> Self {
        self.kid = Some(kid.to_string());
        self
    }

    pub fn no_kid(mut self) -> Self {
        self.kid = None;
        self
    }

    /// Signs with this key whatever the header's `kid` says.
    pub fn signed_by(mut self, kid: &str) -> Self {
        self.signed_by = Some(kid.to_string());
        self
    }

    /// Overrides the header's algorithm (it must suit the signing key).
    pub fn alg(mut self, alg: Algorithm) -> Self {
        self.alg = Some(alg);
        self
    }

    fn header(&self, alg: Algorithm) -> Header {
        Header {
            alg,
            kid: self.kid.clone(),
            ..Default::default()
        }
    }

    /// The signed token.
    pub fn sign(&self) -> String {
        let signer = self
            .signed_by
            .clone()
            .or_else(|| self.kid.clone())
            .unwrap_or_else(|| DEFAULT_KID.to_string());
        let key = self
            .state
            .lock()
            .unwrap()
            .keys
            .get(&signer)
            .cloned()
            .unwrap_or_else(|| panic!("no signing key {signer}"));
        let alg = self.alg.unwrap_or(key.alg);
        jsonwebtoken::encode(&self.header(alg), &self.claims, &key.enc).expect("signing a JWT")
    }

    /// The same claims under `HS256` with `secret` (algorithm confusion).
    pub fn sign_hs256(&self, secret: &[u8]) -> String {
        jsonwebtoken::encode(
            &self.header(Algorithm::HS256),
            &self.claims,
            &EncodingKey::from_secret(secret),
        )
        .expect("signing a JWT")
    }

    /// The claims with `"alg": "none"` and no signature.
    pub fn unsigned(&self) -> String {
        let mut header = json!({"alg": "none", "typ": "JWT"});
        if let Some(k) = &self.kid {
            header["kid"] = k.clone().into();
        }
        format!(
            "{}.{}.",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(Value::Object(self.claims.clone()).to_string())
        )
    }
}

/// The token with one payload claim changed after signing.
pub fn tamper(token: &str, k: &str, v: Value) -> String {
    let parts: Vec<&str> = token.split('.').collect();
    let mut payload: Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap_or_default())
            .unwrap_or(Value::Null);
    payload[k] = v;
    format!(
        "{}.{}.{}",
        parts[0],
        URL_SAFE_NO_PAD.encode(payload.to_string()),
        parts.get(2).unwrap_or(&"")
    )
}

fn jwks(state: &Arc<Mutex<IdpState>>) -> Reply {
    let st = state.lock().unwrap();
    let keys: Vec<Value> = st
        .published
        .iter()
        .filter_map(|k| st.keys.get(k).map(|s| s.jwk.clone()))
        .collect();
    let mut reply = Reply::json(200, &json!({ "keys": keys }));
    if let Some(age) = st.jwks_max_age {
        reply = reply.header("cache-control", &format!("max-age={age}"));
    }
    reply
}

fn token(req: &Req, state: &Arc<Mutex<IdpState>>, cid: &str, csec: &str) -> Reply {
    let form: Vec<(String, String)> = url::form_urlencoded::parse(&req.body)
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let get = |k: &str| form.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    let (mut id, mut secret) = (get("client_id"), get("client_secret"));
    if let Some(basic) = req
        .header("authorization")
        .and_then(|h| h.strip_prefix("Basic "))
        && let Ok(raw) = STANDARD.decode(basic)
    {
        let raw = String::from_utf8_lossy(&raw).into_owned();
        if let Some((u, p)) = raw.split_once(':') {
            let dec = |s: &str| {
                percent_encoding::percent_decode_str(s)
                    .decode_utf8_lossy()
                    .into_owned()
            };
            id = Some(dec(u));
            secret = Some(dec(p));
        }
    }
    let mode = state.lock().unwrap().token_mode.clone();
    if let TokenMode::EchoSecret(status) = mode {
        return Reply::json(
            status,
            &json!({"error": "invalid_client",
                    "error_description": format!("client {} was refused with secret {}",
                        id.unwrap_or_default(), secret.unwrap_or_default())}),
        );
    }
    if get("grant_type").as_deref() != Some("client_credentials")
        || id.as_deref() != Some(cid)
        || secret.as_deref() != Some(csec)
    {
        return Reply::json(401, &json!({"error": "invalid_client"}));
    }
    if let TokenMode::Refuse(status) = mode {
        return Reply::json(status, &json!({"error": "server_error"}));
    }
    let mut st = state.lock().unwrap();
    let tok = format!(
        "hv-engine-token-{}-{:08x}",
        st.issued.len() + 1,
        rand::random::<u32>()
    );
    st.issued.push(tok.clone());
    Reply::json(
        200,
        &json!({"access_token": tok, "token_type": "Bearer", "expires_in": st.expires_in}),
    )
}

/// Mints a JWT per algorithm, serves the keys as a JWKS, fetches it over HTTP
/// and verifies each round trip; a token signed with another key, a tampered
/// payload and an unpublished kid must not verify.
pub async fn self_test() -> Result<()> {
    use jsonwebtoken::{DecodingKey, Validation, jwk::Jwk};
    let idp = FakeIdp::start("127.0.0.1", "127.0.0.1", "hv-self-test-secret").await?;
    let keys = [
        SigningKey::rsa("rs384", RsaKey::B, Algorithm::RS384)?,
        SigningKey::ec("es256", Algorithm::ES256)?,
        SigningKey::ec("es384", Algorithm::ES384)?,
    ];
    let mut kids = vec![DEFAULT_KID.to_string()];
    for k in keys {
        kids.push(k.kid.clone());
        idp.add_key(k);
    }
    idp.publish(&kids.iter().map(String::as_str).collect::<Vec<_>>());
    let body: Value = reqwest::get(format!("{}/jwks", idp.server.url()))
        .await?
        .json()
        .await?;
    let published: BTreeMap<String, Jwk> = body["keys"]
        .as_array()
        .context("the JWKS has no keys array")?
        .iter()
        .map(|k| {
            let jwk: Jwk = serde_json::from_value(k.clone())?;
            Ok((k["kid"].as_str().unwrap_or_default().to_string(), jwk))
        })
        .collect::<Result<_>>()?;
    let verify = |token: &str, kid: &str, alg: Algorithm| -> Result<Value> {
        let jwk = published.get(kid).context("kid not published")?;
        let key = DecodingKey::from_jwk(jwk)?;
        let mut v = Validation::new(alg);
        v.set_audience(&[AUDIENCE]);
        v.set_issuer(&[ISSUER]);
        Ok(jsonwebtoken::decode::<Value>(token, &key, &v)?.claims)
    };
    for kid in &kids {
        let alg = idp.state.lock().unwrap().keys[kid].alg;
        let token = idp.jwt().kid(kid).claim("scp", json!(["hie/read"])).sign();
        let claims = verify(&token, kid, alg).with_context(|| format!("{kid} round trip"))?;
        if claims["scp"] != json!(["hie/read"]) || claims["sub"] != "hv-user" {
            bail!("{kid}: the claims changed on the way: {claims}");
        }
        if verify(&tamper(&token, "sub", "someone-else".into()), kid, alg).is_ok() {
            bail!("{kid}: a tampered payload verified");
        }
    }
    let foreign = idp.jwt().kid("es256").signed_by(DEFAULT_KID).sign();
    if verify(&foreign, "es256", Algorithm::ES256).is_ok() {
        bail!("a token signed with another key verified");
    }
    idp.publish(&[DEFAULT_KID]);
    let body: Value = reqwest::get(format!("{}/jwks", idp.server.url()))
        .await?
        .json()
        .await?;
    if body["keys"].as_array().map(Vec::len) != Some(1) || idp.jwks_fetches() != 2 {
        bail!("rotation did not change the published keys: {body}");
    }
    idp.server.stop();
    Ok(())
}
