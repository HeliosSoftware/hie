//! `FakeWebhook`: the alert webhook receiver. Captures the raw body and
//! headers of every attempt, verifies the HMAC over `{X-HIE-Timestamp}.{raw
//! body}` (or that an unsigned engine sent none), and can answer 503 a number
//! of times, 500, 302 (which must not be followed), hang past the engine's
//! timeout, or lose a 2xx after taking the event. Every attempt is journaled
//! before a fault applies, so a refused attempt and a lost answer stay apart.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use hmac::{KeyInit, Mac};
use serde_json::Value;

use super::{Fault, Faults, Reply, Req, Server, handler, with_fault};

#[derive(Clone)]
pub struct FakeWebhook {
    pub server: Server,
    pub faults: Faults,
    /// Where a 302 points (a second path that must never be reached).
    pub redirect_target: Arc<Mutex<Option<String>>>,
}

impl FakeWebhook {
    pub async fn start(bind: &str, engine_host: &str) -> Result<FakeWebhook> {
        let faults = Faults::default();
        let redirect_target = Arc::new(Mutex::new(None::<String>));
        let f2 = faults.clone();
        let server = Server::start(
            "webhook",
            bind,
            engine_host,
            handler(move |req: Req| {
                let faults = f2.clone();
                async move {
                    if req.path == "/redirected" {
                        return Reply::status(200);
                    }
                    with_fault(&faults, &req, || async { Reply::status(204) }).await
                }
            }),
        )
        .await?;
        Ok(FakeWebhook {
            server,
            faults,
            redirect_target,
        })
    }

    /// The URL the engine posts to.
    pub fn engine_url(&self) -> String {
        format!("{}/hook", self.server.engine_url())
    }

    /// Every attempt received, in order (redirect targets excluded).
    pub fn attempts(&self) -> Vec<Req> {
        self.server.journal.matching(|r| r.path == "/hook")
    }

    /// The attempts of one event (`X-HIE-Event-Id`), in order.
    pub fn attempts_of(&self, event_id: &str) -> Vec<Req> {
        self.attempts()
            .into_iter()
            .filter(|r| r.header("x-hie-event-id") == Some(event_id))
            .collect()
    }

    /// The attempts of events of one kind (`fired` or `cleared`), in order.
    pub fn attempts_for(&self, event: &str) -> Vec<Req> {
        self.attempts()
            .into_iter()
            .filter(|r| r.header("x-hie-event") == Some(event))
            .collect()
    }

    /// Bodies of the attempts, parsed.
    pub fn events(&self) -> Vec<Value> {
        self.attempts().iter().filter_map(|r| r.json()).collect()
    }

    /// Answers the next `n` attempts with `status`.
    pub fn fail_next(&self, n: u32, status: u16) {
        self.faults
            .on("POST", "/hook", Some(n), Fault::Status(status));
    }

    /// Answers `status` to the next `n` attempts (every one with `None`) of
    /// events of one kind, `fired` or `cleared`.
    pub fn fail_event(&self, event: &'static str, n: Option<u32>, status: u16) {
        self.faults.push(
            move |r| r.path == "/hook" && r.header("x-hie-event") == Some(event),
            n,
            Fault::Status(status),
        );
    }

    /// Answers 302 to the next `n` attempts, pointing at `/redirected`.
    pub fn redirect_next(&self, n: u32) {
        let location = format!("{}/redirected", self.server.url());
        *self.redirect_target.lock().unwrap() = Some(location.clone());
        self.faults.on(
            "POST",
            "/hook",
            Some(n),
            Fault::StatusBody {
                status: 302,
                content_type: "text/plain".into(),
                body: String::new(),
                headers: vec![("location".into(), location)],
            },
        );
    }

    /// Holds the next `n` attempts past the engine's 10 s timeout.
    pub fn hang_next(&self, n: u32, d: Duration) {
        self.faults.on("POST", "/hook", Some(n), Fault::Hang(d));
    }

    /// Takes the next `n` attempts and drops the connection before answering:
    /// the receiver has the event, the engine never hears its 2xx.
    pub fn lose_answer_next(&self, n: u32) {
        self.faults
            .on("POST", "/hook", Some(n), Fault::CommitThenClose);
    }

    /// Requests that reached the redirect target (must stay empty).
    pub fn redirected(&self) -> Vec<Req> {
        self.server.journal.matching(|r| r.path == "/redirected")
    }
}

/// Whether `req` carries a valid `X-HIE-Signature` under `secret`: the
/// HMAC-SHA256 of the timestamp header's exact bytes, `.` and the raw body.
pub fn signature_ok(req: &Req, secret: &str) -> bool {
    let (Some(ts), Some(sig)) = (req.header("x-hie-timestamp"), req.header("x-hie-signature"))
    else {
        return false;
    };
    expected_signature(secret, ts, &req.body) == sig
}

/// Whether `req` came unsigned: a timestamp and no signature header.
pub fn unsigned(req: &Req) -> bool {
    req.header("x-hie-signature").is_none() && req.header("x-hie-timestamp").is_some()
}

/// `sha256=<hex>` of HMAC-SHA256(secret, `{ts}.{body}`).
pub fn expected_signature(secret: &str, ts: &str, body: &[u8]) -> String {
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(ts.as_bytes());
    mac.update(b".");
    mac.update(body);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}
