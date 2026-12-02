//! `FakeIdp`: the identity provider. An OAuth `/token` endpoint for the
//! engine's client-credentials identity towards HFS (tokens recorded so the
//! credential-origin oracle knows them), and a JWKS with rotation plus JWT
//! minting for the API's bearer tokens.

use std::sync::{Arc, Mutex};

use anyhow::Result;
use serde_json::json;

use super::{Faults, Reply, Req, Server, handler, with_fault};

#[derive(Default)]
pub struct IdpState {
    /// Access tokens issued by `/token`, oldest first.
    pub issued: Vec<String>,
    /// `expires_in` of the next tokens.
    pub expires_in: u64,
}

#[derive(Clone)]
pub struct FakeIdp {
    pub server: Server,
    pub faults: Faults,
    pub state: Arc<Mutex<IdpState>>,
    pub client_id: String,
    pub client_secret: String,
}

impl FakeIdp {
    pub async fn start(bind: &str, engine_host: &str, client_secret: &str) -> Result<FakeIdp> {
        let faults = Faults::default();
        let state = Arc::new(Mutex::new(IdpState {
            issued: Vec::new(),
            expires_in: 300,
        }));
        let (f2, s2) = (faults.clone(), state.clone());
        let client_id = "hie-engine".to_string();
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
                        if r.method == "POST" && r.path == "/token" {
                            return token(&r, &state, &cid, &csec);
                        }
                        Reply::status(404)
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

    pub fn issued(&self) -> Vec<String> {
        self.state.lock().unwrap().issued.clone()
    }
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
    {
        use base64::Engine;
        if let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(basic) {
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
    }
    if get("grant_type").as_deref() != Some("client_credentials")
        || id.as_deref() != Some(cid)
        || secret.as_deref() != Some(csec)
    {
        return Reply::json(401, &json!({"error": "invalid_client"}));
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

/// Mints a JWT, serves it in a JWKS and verifies the round trip.
pub async fn self_test() -> anyhow::Result<()> {
    anyhow::bail!("JWT/JWKS self-test not implemented yet")
}
