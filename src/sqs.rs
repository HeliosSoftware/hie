//! S3 event notifications read from an SQS queue, so a source learns of new
//! objects without listing the bucket on every pass. Messages are the bucket's
//! own `s3:ObjectCreated:*` events, directly or wrapped by SNS; test events and
//! anything else are consumed and ignored. Requests are signed with the
//! source's own AWS credentials (SigV4, service `sqs`), through the signer the
//! S3 client already carries; no SDK is involved.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use object_store::CredentialProvider;
use object_store::aws::{AwsAuthorizer, AwsCredential};
use object_store::client::{HttpRequest, HttpRequestBody};
use serde_json::{Value, json};

/// Messages taken from the queue in one receive.
const RECEIVE_BATCH: usize = 10;

pub type Credentials = Arc<dyn CredentialProvider<Credential = AwsCredential>>;

/// One queue, read as the source's AWS identity.
pub struct SqsQueue {
    url: String,
    region: String,
    credentials: Credentials,
    client: reqwest::Client,
}

/// An object the queue announced, with the message to delete once it is taken.
#[derive(Debug, Clone)]
pub struct Notice {
    pub key: String,
    pub size: Option<u64>,
    pub receipt: String,
}

impl SqsQueue {
    pub fn new(url: &str, region: &str, credentials: Credentials) -> Self {
        Self {
            url: url.to_string(),
            region: region.to_string(),
            credentials,
            client: reqwest::Client::builder()
                .user_agent(concat!("hie/", env!("CARGO_PKG_VERSION")))
                .build()
                .expect("reqwest client"),
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// The region a standard queue URL names (`sqs.<region>.amazonaws.com`).
    pub fn region_of(url: &str) -> Option<String> {
        let host = url.split("://").nth(1)?.split('/').next()?;
        let mut parts = host.split('.');
        if parts.next()? != "sqs" {
            return None;
        }
        parts.next().map(str::to_string)
    }

    /// Takes what the queue holds, up to `max` notices, keeping only object
    /// creations. Messages that announce nothing (test events, other shapes)
    /// are deleted here.
    pub async fn receive(&self, max: usize) -> Result<Vec<Notice>> {
        let mut notices = Vec::new();
        let mut noise = Vec::new();
        while notices.len() < max {
            let answer = self
                .call(
                    "AmazonSQS.ReceiveMessage",
                    json!({
                        "QueueUrl": self.url,
                        "MaxNumberOfMessages": RECEIVE_BATCH,
                        "WaitTimeSeconds": 0,
                    }),
                )
                .await?;
            let messages = answer
                .get("Messages")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if messages.is_empty() {
                break;
            }
            for message in messages {
                let Some(receipt) = message.get("ReceiptHandle").and_then(Value::as_str) else {
                    continue;
                };
                let body = message.get("Body").and_then(Value::as_str).unwrap_or("");
                let keys = created_objects(body);
                if keys.is_empty() {
                    noise.push(receipt.to_string());
                    continue;
                }
                for (key, size) in keys {
                    notices.push(Notice {
                        key,
                        size,
                        receipt: receipt.to_string(),
                    });
                }
            }
        }
        if !noise.is_empty() {
            self.delete(&noise).await?;
        }
        Ok(notices)
    }

    /// Deletes messages by receipt, ten per call.
    pub async fn delete(&self, receipts: &[String]) -> Result<()> {
        let mut unique: Vec<&String> = receipts.iter().collect();
        unique.sort();
        unique.dedup();
        for chunk in unique.chunks(RECEIVE_BATCH) {
            let entries: Vec<Value> = chunk
                .iter()
                .enumerate()
                .map(|(i, r)| json!({"Id": i.to_string(), "ReceiptHandle": r}))
                .collect();
            let answer = self
                .call(
                    "AmazonSQS.DeleteMessageBatch",
                    json!({"QueueUrl": self.url, "Entries": entries}),
                )
                .await?;
            if let Some(failed) = answer.get("Failed").and_then(Value::as_array)
                && !failed.is_empty()
            {
                bail!("{} notifications could not be deleted", failed.len());
            }
        }
        Ok(())
    }

    /// The request for `target`, signed with SigV4. The signer works on
    /// `object_store`'s request type, so a copy is signed and its headers are
    /// moved back onto the request that is sent.
    fn signed_request(
        &self,
        credential: &AwsCredential,
        target: &str,
        body: String,
    ) -> Result<reqwest::Request> {
        let mut request = self
            .client
            .post(&self.url)
            .header("content-type", "application/x-amz-json-1.0")
            .header("x-amz-target", target)
            .body(body.clone())
            .build()?;
        let mut signing = HttpRequest::new(HttpRequestBody::from(body));
        *signing.method_mut() = request.method().clone();
        *signing.uri_mut() = request.url().as_str().parse()?;
        *signing.headers_mut() = request.headers().clone();
        AwsAuthorizer::new(credential, "sqs", &self.region)
            .with_sign_payload(true)
            .try_authorize(&mut signing, None)
            .context("signing the queue request")?;
        *request.headers_mut() = signing.into_parts().0.headers;
        Ok(request)
    }

    async fn call(&self, target: &str, body: Value) -> Result<Value> {
        let credential = self
            .credentials
            .get_credential()
            .await
            .context("AWS credentials for the queue")?;
        let request = self.signed_request(&credential, target, body.to_string())?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|e| anyhow!("queue {}: {e}", self.url))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        let answer: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if !status.is_success() {
            let kind = answer
                .get("__type")
                .and_then(Value::as_str)
                .unwrap_or("error");
            let message = answer
                .get("message")
                .or_else(|| answer.get("Message"))
                .and_then(Value::as_str)
                .unwrap_or(&text);
            bail!(
                "queue {}: {target} answered HTTP {status} {kind}: {message}",
                self.url
            );
        }
        Ok(answer)
    }
}

/// The objects an S3 notification announces as created: `(key, size)` per
/// record, from the event itself or from the SNS envelope around it.
pub fn created_objects(body: &str) -> Vec<(String, Option<u64>)> {
    let Ok(mut event) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    // SNS wraps the event as the string `Message`.
    if let Some(inner) = event.get("Message").and_then(Value::as_str)
        && let Ok(parsed) = serde_json::from_str::<Value>(inner)
    {
        event = parsed;
    }
    let mut keys = Vec::new();
    for record in event
        .get("Records")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let name = record
            .get("eventName")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !name.starts_with("ObjectCreated") && !name.starts_with("s3:ObjectCreated") {
            continue;
        }
        let Some(object) = record.get("s3").and_then(|s| s.get("object")) else {
            continue;
        };
        let Some(key) = object.get("key").and_then(Value::as_str) else {
            continue;
        };
        keys.push((
            percent_decode(key),
            object.get("size").and_then(Value::as_u64),
        ));
    }
    keys
}

/// S3 writes keys URL-encoded in events, with `+` for a space.
fn percent_decode(key: &str) -> String {
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => match u8::from_str_radix(&key[i + 1..i + 3], 16) {
                Ok(b) => {
                    out.push(b);
                    i += 2;
                }
                Err(_) => out.push(b'%'),
            },
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_decoded_from_the_event_or_its_sns_envelope() {
        let event = json!({"Records": [
            {"eventName": "ObjectCreated:Put", "s3": {"object": {"key": "in/lab+results%2Bv2.csv", "size": 12}}},
            {"eventName": "ObjectRemoved:Delete", "s3": {"object": {"key": "in/gone.csv"}}},
        ]});
        assert_eq!(
            created_objects(&event.to_string()),
            vec![("in/lab results+v2.csv".to_string(), Some(12))]
        );
        let sns = json!({"Type": "Notification", "Message": event.to_string()});
        assert_eq!(created_objects(&sns.to_string()).len(), 1);
        assert!(created_objects(r#"{"Service":"Amazon S3","Event":"s3:TestEvent"}"#).is_empty());
        assert!(created_objects("not json").is_empty());
    }

    #[test]
    fn the_signature_covers_the_body_that_is_sent() {
        use object_store::StaticCredentialProvider;
        use sha2::{Digest, Sha256};

        let credential = AwsCredential {
            key_id: "AKIDEXAMPLE".into(),
            secret_key: "secret".into(),
            token: Some("session-token".into()),
        };
        let queue = SqsQueue::new(
            "http://localhost:9324/queue/drops",
            "eu-west-1",
            Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: credential.key_id.clone(),
                secret_key: credential.secret_key.clone(),
                token: credential.token.clone(),
            })),
        );
        let body = json!({"QueueUrl": queue.url()}).to_string();
        let request = queue
            .signed_request(&credential, "AmazonSQS.ReceiveMessage", body.clone())
            .unwrap();

        let sent = request.body().and_then(|b| b.as_bytes()).unwrap();
        assert_eq!(sent, body.as_bytes());
        let header = |name: &str| request.headers()[name].to_str().unwrap();
        assert_eq!(
            header("x-amz-content-sha256"),
            hex::encode(Sha256::digest(sent))
        );
        assert_eq!(header("x-amz-security-token"), "session-token");
        assert!(header("authorization").starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"));
        assert!(header("authorization").contains(
            "/eu-west-1/sqs/aws4_request, SignedHeaders=content-type;host;\
             x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target, "
        ));
    }

    /// The SigV4 signature worked out again from the specification, apart from
    /// `object_store`, out of what the request carries: a wrong header, path,
    /// scope or key would give another value.
    #[test]
    fn the_signature_matches_an_independent_sigv4_computation() {
        use hmac::{Hmac, KeyInit, Mac};
        use object_store::StaticCredentialProvider;
        use sha2::{Digest, Sha256};

        fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
            let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }

        let credential = AwsCredential {
            key_id: "AKIDEXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
            token: Some("session-token".into()),
        };
        let queue = SqsQueue::new(
            "http://localhost:9324/queue/drops",
            "eu-west-1",
            Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: credential.key_id.clone(),
                secret_key: credential.secret_key.clone(),
                token: credential.token.clone(),
            })),
        );
        let body = json!({"QueueUrl": queue.url(), "MaxNumberOfMessages": 10}).to_string();
        let request = queue
            .signed_request(&credential, "AmazonSQS.ReceiveMessage", body.clone())
            .unwrap();
        let header = |name: &str| request.headers()[name].to_str().unwrap().to_string();

        let amz_date = header("x-amz-date");
        let day = &amz_date[..8];
        let signed =
            "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target";
        // The host is signed but not left on the request: the client sets it.
        let canonical_headers: String = [
            ("content-type", header("content-type")),
            ("host", "localhost:9324".to_string()),
            ("x-amz-content-sha256", header("x-amz-content-sha256")),
            ("x-amz-date", amz_date.clone()),
            ("x-amz-security-token", header("x-amz-security-token")),
            ("x-amz-target", header("x-amz-target")),
        ]
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
        let canonical_request = format!(
            "POST\n/queue/drops\n\n{canonical_headers}\n{signed}\n{}",
            hex::encode(Sha256::digest(body.as_bytes()))
        );
        let scope = format!("{day}/eu-west-1/sqs/aws4_request");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );
        let key = [day, "eu-west-1", "sqs", "aws4_request"].iter().fold(
            format!("AWS4{}", credential.secret_key).into_bytes(),
            |key, part| hmac(&key, part.as_bytes()),
        );
        let expected = format!(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/{scope}, SignedHeaders={signed}, Signature={}",
            hex::encode(hmac(&key, to_sign.as_bytes()))
        );
        assert_eq!(header("authorization"), expected);
        assert!(request.headers().get("host").is_none());
    }

    #[test]
    fn the_region_comes_from_a_standard_queue_url() {
        assert_eq!(
            SqsQueue::region_of("https://sqs.eu-west-1.amazonaws.com/123456789012/hie-drops"),
            Some("eu-west-1".into())
        );
        assert_eq!(
            SqsQueue::region_of("http://localhost:9324/queue/drops"),
            None
        );
    }
}
