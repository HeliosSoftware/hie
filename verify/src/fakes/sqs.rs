//! `FakeSqs`: one SQS queue speaking the JSON protocol
//! (`x-amz-target: AmazonSQS.ReceiveMessage`, `...DeleteMessageBatch`), every
//! request checked with SigV4 (`service=sqs`). Messages hide for a visibility
//! timeout once received and come back unless deleted; each receive hands a
//! new receipt handle. A hook can run when a delete arrives, before it is
//! applied, so a scenario can read the engine's state at that moment.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::Serialize;
use serde_json::{Value, json};

use super::{Faults, Reply, Req, Server, handler, with_fault};

/// One message in the queue.
#[derive(Clone, Debug)]
pub struct Message {
    pub id: String,
    pub body: String,
    pub receives: u32,
    pub visible_at: Instant,
    pub receipts: Vec<String>,
}

/// What one request did.
#[derive(Clone, Debug, Serialize)]
pub struct SqsOp {
    pub seq: u64,
    /// `receive`, `delete` or `refused`.
    pub op: String,
    pub access_key: Option<String>,
    pub region: Option<String>,
    /// Message ids received, or deleted.
    pub messages: Vec<String>,
    /// For a delete: receipts that matched no message.
    pub unknown_receipts: usize,
    /// For a delete: what the hook observed when it arrived.
    pub observed: Option<Value>,
    pub refused: Option<String>,
}

pub type Hook = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Value> + Send>> + Send + Sync>;

pub struct SqsState {
    pub messages: Vec<Message>,
    pub ops: Vec<SqsOp>,
    pub visibility: Duration,
    pub keys: BTreeMap<String, String>,
    pub next_id: u64,
    pub before_delete: Option<Hook>,
    /// Every receipt handle ever handed out. As on SQS, deleting with one of
    /// them succeeds even when the message is gone already; only a handle the
    /// queue never issued fails.
    pub issued: std::collections::BTreeSet<String>,
}

#[derive(Clone)]
pub struct FakeSqs {
    pub server: Server,
    pub faults: Faults,
    pub state: Arc<Mutex<SqsState>>,
    /// The queue's path (`/123456789012/drops`).
    pub path: String,
}

impl FakeSqs {
    /// A queue that accepts requests signed by `keys` (access key id → secret).
    pub async fn start(
        bind: &str,
        engine_host: &str,
        keys: BTreeMap<String, String>,
    ) -> Result<FakeSqs> {
        let state = Arc::new(Mutex::new(SqsState {
            messages: Vec::new(),
            ops: Vec::new(),
            visibility: Duration::from_secs(30),
            keys,
            next_id: 1,
            before_delete: None,
            issued: Default::default(),
        }));
        let faults = Faults::default();
        let (st, f) = (state.clone(), faults.clone());
        let server = Server::start(
            "sqs",
            bind,
            engine_host,
            handler(move |req: Req| {
                let (st, f) = (st.clone(), f.clone());
                async move { with_fault(&f, &req, || serve(&st, &req)).await }
            }),
        )
        .await?;
        Ok(FakeSqs {
            server,
            faults,
            state,
            path: "/123456789012/drops".into(),
        })
    }

    /// The queue URL the engine is configured with.
    pub fn engine_url(&self) -> String {
        format!("{}{}", self.server.engine_url(), self.path)
    }

    pub fn set_visibility(&self, d: Duration) {
        self.state.lock().unwrap().visibility = d;
    }

    pub fn set_before_delete(&self, hook: Option<Hook>) {
        self.state.lock().unwrap().before_delete = hook;
    }

    /// Enqueues a raw message body; returns its id.
    pub fn send(&self, body: &str) -> String {
        let mut st = self.state.lock().unwrap();
        let id = format!("msg-{:04}", st.next_id);
        st.next_id += 1;
        st.messages.push(Message {
            id: id.clone(),
            body: body.to_string(),
            receives: 0,
            visible_at: Instant::now(),
            receipts: Vec::new(),
        });
        id
    }

    /// Messages still in the queue (not deleted), by id.
    pub fn remaining(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .messages
            .iter()
            .map(|m| m.id.clone())
            .collect()
    }

    /// Whether a message is in the queue and visible now.
    pub fn visible(&self, id: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .messages
            .iter()
            .any(|m| m.id == id && m.visible_at <= Instant::now())
    }

    pub fn receives_of(&self, id: &str) -> u32 {
        self.state
            .lock()
            .unwrap()
            .messages
            .iter()
            .find(|m| m.id == id)
            .map(|m| m.receives)
            .unwrap_or(0)
    }

    pub fn ops(&self) -> Vec<SqsOp> {
        self.state.lock().unwrap().ops.clone()
    }

    /// Message ids every delete removed, in order.
    pub fn deleted(&self) -> Vec<String> {
        self.ops()
            .into_iter()
            .filter(|o| o.op == "delete")
            .flat_map(|o| o.messages)
            .collect()
    }
}

/// An S3 `ObjectCreated:Put` event for `key` (encoded as S3 writes it).
pub fn s3_event(bucket: &str, key: &str, size: usize) -> Value {
    // S3 writes keys form-encoded (`+` for a space), slashes kept.
    let encoded = key
        .split('/')
        .map(|s| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>())
        .collect::<Vec<_>>()
        .join("/");
    json!({"Records": [{
        "eventVersion": "2.1", "eventSource": "aws:s3", "awsRegion": "us-east-1",
        "eventTime": "2026-11-20T10:00:00.000Z", "eventName": "ObjectCreated:Put",
        "s3": {"s3SchemaVersion": "1.0", "bucket": {"name": bucket, "arn": format!("arn:aws:s3:::{bucket}")},
               "object": {"key": encoded, "size": size, "eTag": "0123456789abcdef", "sequencer": "0A1B2C3D4E5F678901"}}
    }]})
}

/// The same event wrapped by SNS.
pub fn sns_wrapped(event: &Value) -> Value {
    json!({"Type": "Notification", "MessageId": "00000000-0000-0000-0000-000000000001",
           "TopicArn": "arn:aws:sns:us-east-1:123456789012:drops",
           "Subject": "Amazon S3 Notification", "Message": event.to_string(),
           "Timestamp": "2026-11-20T10:00:00.000Z"})
}

/// The test event S3 sends when notifications are configured.
pub fn s3_test_event(bucket: &str) -> Value {
    json!({"Service": "Amazon S3", "Event": "s3:TestEvent", "Time": "2026-11-20T10:00:00.000Z",
           "Bucket": bucket, "RequestId": "REQ", "HostId": "HOST"})
}

fn err(status: u16, kind: &str, message: &str) -> Reply {
    Reply::Http {
        status,
        headers: vec![("content-type".into(), "application/x-amz-json-1.0".into())],
        body: serde_json::to_vec(&json!({"__type": kind, "message": message}))
            .unwrap()
            .into(),
    }
}

fn ok(v: &Value) -> Reply {
    Reply::Http {
        status: 200,
        headers: vec![("content-type".into(), "application/x-amz-json-1.0".into())],
        body: serde_json::to_vec(v).unwrap().into(),
    }
}

async fn serve(state: &Arc<Mutex<SqsState>>, req: &Req) -> Reply {
    let keys = state.lock().unwrap().keys.clone();
    let lookup = |k: &str| keys.get(k).cloned();
    let signer = match super::sigv4::verify(
        &req.method,
        &req.path,
        &req.query,
        &req.headers,
        &req.body,
        &lookup,
    ) {
        Ok(s) if s.service == "sqs" => s,
        Ok(_) => {
            refuse(state, req, "SignatureDoesNotMatch");
            return err(
                403,
                "com.amazon.coral.service#IncompleteSignatureException",
                "the credential scope names another service",
            );
        }
        Err(r) => {
            refuse(state, req, r.code());
            return err(
                403,
                "com.amazon.coral.service#UnrecognizedClientException",
                "The security token included in the request is invalid.",
            );
        }
    };
    let target = req.header("x-amz-target").unwrap_or_default().to_string();
    let body = req.json().unwrap_or(Value::Null);
    match target.as_str() {
        "AmazonSQS.ReceiveMessage" => {
            let max = body["MaxNumberOfMessages"]
                .as_u64()
                .unwrap_or(1)
                .clamp(1, 10) as usize;
            let mut st = state.lock().unwrap();
            let now = Instant::now();
            let vis = st.visibility;
            let mut out = Vec::new();
            let mut ids = Vec::new();
            let mut issued = Vec::new();
            for m in st.messages.iter_mut() {
                if out.len() >= max {
                    break;
                }
                if m.visible_at > now {
                    continue;
                }
                m.receives += 1;
                m.visible_at = now + vis;
                let receipt = format!("rh-{}-{}-{:08x}", m.id, m.receives, rand::random::<u32>());
                m.receipts.push(receipt.clone());
                issued.push(receipt.clone());
                ids.push(m.id.clone());
                out.push(json!({"MessageId": m.id, "ReceiptHandle": receipt,
                                "MD5OfBody": "", "Body": m.body}));
            }
            st.issued.extend(issued);
            st.ops.push(SqsOp {
                seq: req.seq,
                op: "receive".into(),
                access_key: Some(signer.access_key),
                region: Some(signer.region),
                messages: ids,
                unknown_receipts: 0,
                observed: None,
                refused: None,
            });
            if out.is_empty() {
                ok(&json!({}))
            } else {
                ok(&json!({ "Messages": out }))
            }
        }
        "AmazonSQS.DeleteMessageBatch" => {
            let hook = state.lock().unwrap().before_delete.clone();
            let observed = match hook {
                Some(h) => Some(h().await),
                None => None,
            };
            let mut st = state.lock().unwrap();
            let mut successful = Vec::new();
            let mut failed = Vec::new();
            let mut ids = Vec::new();
            for e in body["Entries"].as_array().cloned().unwrap_or_default() {
                let entry_id = e["Id"].as_str().unwrap_or_default().to_string();
                let receipt = e["ReceiptHandle"].as_str().unwrap_or_default();
                match st
                    .messages
                    .iter()
                    .position(|m| m.receipts.iter().any(|r| r == receipt))
                {
                    Some(i) => {
                        let m = st.messages.remove(i);
                        ids.push(m.id);
                        successful.push(json!({ "Id": entry_id }));
                    }
                    None if st.issued.contains(receipt) => {
                        successful.push(json!({ "Id": entry_id }))
                    }
                    None => failed.push(json!({"Id": entry_id, "SenderFault": true,
                        "Code": "ReceiptHandleIsInvalid", "Message": "The receipt handle is not valid"})),
                }
            }
            let unknown = failed.len();
            st.ops.push(SqsOp {
                seq: req.seq,
                op: "delete".into(),
                access_key: Some(signer.access_key),
                region: Some(signer.region),
                messages: ids,
                unknown_receipts: unknown,
                observed,
                refused: None,
            });
            ok(&json!({"Successful": successful, "Failed": failed}))
        }
        other => err(
            400,
            "com.amazonaws.sqs#InvalidAction",
            &format!("{other} is not supported by the stand-in"),
        ),
    }
}

fn refuse(state: &Mutex<SqsState>, req: &Req, code: &str) {
    state.lock().unwrap().ops.push(SqsOp {
        seq: req.seq,
        op: "refused".into(),
        access_key: None,
        region: None,
        messages: vec![],
        unknown_receipts: 0,
        observed: None,
        refused: Some(code.to_string()),
    });
}
