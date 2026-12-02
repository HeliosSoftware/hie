//! An MLLP client: frames `0x0B <message> 0x1C 0x0D`, writes them whole,
//! fragmented or pipelined, and reads the acknowledgements back.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const START: u8 = 0x0B;
pub const END: [u8; 2] = [0x1C, 0x0D];

/// One message framed.
pub fn frame(message: &str) -> Vec<u8> {
    frame_bytes(message.as_bytes())
}

pub fn frame_bytes(message: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(message.len() + 3);
    out.push(START);
    out.extend_from_slice(message);
    out.extend_from_slice(&END);
    out
}

/// Takes every complete frame off the front of `buf`, leaving the rest.
pub fn deframe(buf: &mut Vec<u8>) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let Some(start) = buf.iter().position(|b| *b == START) else {
            break;
        };
        let Some(end) = buf[start..]
            .windows(2)
            .position(|w| w == END)
            .map(|p| start + p)
        else {
            break;
        };
        out.push(buf[start + 1..end].to_vec());
        buf.drain(..end + 2);
    }
    out
}

/// An acknowledgement, read without parsing more than `MSH` and `MSA`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ack {
    /// `AA`, `AE` or `AR`.
    pub code: String,
    /// `MSA-2`: the control id of the message acknowledged.
    pub control_id: String,
    /// `MSA-3`: the text.
    pub text: String,
    pub raw: String,
}

pub fn parse_ack(bytes: &[u8]) -> Result<Ack> {
    let raw = String::from_utf8(bytes.to_vec()).context("the acknowledgement is not UTF-8")?;
    let normalized = raw.replace("\r\n", "\r").replace('\n', "\r");
    let mut segments = normalized.split('\r').filter(|s| !s.is_empty());
    let msh = segments.next().unwrap_or_default();
    if !msh.starts_with("MSH") || msh.len() < 4 {
        bail!("the acknowledgement does not start with MSH: {raw:?}");
    }
    let sep = &msh[3..4];
    let Some(msa) = segments.find(|s| s.starts_with("MSA")) else {
        bail!("the acknowledgement has no MSA segment: {raw:?}");
    };
    let fields: Vec<&str> = msa.split(sep).collect();
    Ok(Ack {
        code: fields.get(1).copied().unwrap_or_default().to_string(),
        control_id: fields.get(2).copied().unwrap_or_default().to_string(),
        text: fields.get(3).copied().unwrap_or_default().to_string(),
        raw,
    })
}

/// A connection to an MLLP listener.
pub struct MllpClient {
    stream: TcpStream,
    buf: Vec<u8>,
    pub timeout: Duration,
}

impl MllpClient {
    pub async fn connect(port: u16) -> Result<MllpClient> {
        let stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .with_context(|| format!("connecting to MLLP on port {port}"))?;
        stream.set_nodelay(true)?;
        Ok(MllpClient {
            stream,
            buf: Vec::new(),
            timeout: Duration::from_secs(10),
        })
    }

    /// Writes raw bytes as they are.
    pub async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Writes `bytes` in pieces of `piece` bytes, flushing and yielding
    /// between them so they leave as separate segments.
    pub async fn write_fragmented(&mut self, bytes: &[u8], piece: usize) -> Result<()> {
        for chunk in bytes.chunks(piece.max(1)) {
            self.write(chunk).await?;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    }

    /// Reads the next acknowledgement frame.
    pub async fn read_ack(&mut self) -> Result<Ack> {
        let frames = self.read_frames(1).await?;
        parse_ack(&frames[0])
    }

    /// Reads `n` frames (more may stay buffered for the next read).
    pub async fn read_frames(&mut self, n: usize) -> Result<Vec<Vec<u8>>> {
        let mut got: Vec<Vec<u8>> = Vec::new();
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut pending: Vec<Vec<u8>> = Vec::new();
        loop {
            pending.extend(deframe(&mut self.buf));
            while got.len() < n && !pending.is_empty() {
                got.push(pending.remove(0));
            }
            if got.len() >= n {
                // Frames read past `n` go back to the buffer, framed again.
                for f in pending.into_iter().rev() {
                    let mut framed = frame_bytes(&f);
                    framed.extend_from_slice(&self.buf);
                    self.buf = framed;
                }
                return Ok(got);
            }
            let mut chunk = [0u8; 8192];
            let read = tokio::time::timeout_at(deadline, self.stream.read(&mut chunk)).await;
            match read {
                Err(_) => bail!(
                    "no acknowledgement within {:?} ({} of {n} read)",
                    self.timeout,
                    got.len()
                ),
                Ok(Err(e)) => bail!("reading the acknowledgement: {e}"),
                Ok(Ok(0)) => bail!(
                    "the listener closed the connection ({} of {n} acknowledgements read)",
                    got.len()
                ),
                Ok(Ok(k)) => self.buf.extend_from_slice(&chunk[..k]),
            }
        }
    }

    /// Sends one message whole and reads its acknowledgement.
    pub async fn send(&mut self, message: &str) -> Result<Ack> {
        self.write(&frame(message)).await?;
        self.read_ack().await
    }
}

/// Sends one message on a new connection and reads its acknowledgement.
pub async fn send_once(port: u16, message: &str) -> Result<Ack> {
    let mut c = MllpClient::connect(port).await?;
    c.send(message).await
}

/// A synthetic ADT^A01 with the given control id and MRN, segments separated
/// by `\r`.
pub fn adt_a01(control_id: &str, mrn: &str, family: &str) -> String {
    format!(
        "MSH|^~\\&|LAB|NORTH|HIE|HFS|20261021120000||ADT^A01|{control_id}|P|2.5.1\rEVN|A01|20261021120000\rPID|1||{mrn}^^^NORTH^MR||{family}^Alex||19800101|F\r"
    )
}

/// Checks MLLP framing bytes (`0x0B ... 0x1C 0x0D`), deframing across reads,
/// ACK parsing, and a round trip against an in-process listener.
pub async fn self_test() -> anyhow::Result<()> {
    let framed = frame("MSH|^~\\&|A");
    if framed.first() != Some(&0x0B) || !framed.ends_with(&[0x1C, 0x0D]) || framed.len() != 13 {
        bail!("frame bytes: {framed:02x?}");
    }
    // Two frames and a half, cut at every position, come out as two frames.
    let mut stream = frame("ONE");
    stream.extend(frame("TWO"));
    stream.extend(&frame("THREE")[..3]);
    for cut in 0..stream.len() {
        let mut buf = stream[..cut].to_vec();
        let mut got = deframe(&mut buf);
        buf.extend_from_slice(&stream[cut..]);
        got.extend(deframe(&mut buf));
        if got != vec![b"ONE".to_vec(), b"TWO".to_vec()] {
            bail!("deframing cut at {cut}: {got:?}");
        }
        if buf != frame("THREE")[..3] {
            bail!("deframing cut at {cut} left {buf:02x?}");
        }
    }
    let ack = parse_ack(b"MSH|^~\\&|HIE|HIE|LAB|NORTH|20261021||ACK^A01^ACK|X1|P|2.5.1\rMSA|AA|MSG1|\r")?;
    if ack.code != "AA" || ack.control_id != "MSG1" {
        bail!("ACK parsing: {ack:?}");
    }
    // A round trip over TCP, fragmented one byte at a time, then pipelined.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let server = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await?;
        let mut buf = Vec::new();
        let mut answered = 0;
        while answered < 3 {
            let mut chunk = [0u8; 64];
            let n = s.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            for m in deframe(&mut buf) {
                let text = String::from_utf8_lossy(&m).into_owned();
                let id = text.split('|').nth(9).unwrap_or("").to_string();
                let reply = format!("MSH|^~\\&|T|T|||1||ACK|1|P|2.5.1\rMSA|AA|{id}|\r");
                s.write_all(&frame(&reply)).await?;
                answered += 1;
            }
        }
        anyhow::Ok(())
    });
    let mut c = MllpClient::connect(port).await?;
    c.write_fragmented(&frame(&adt_a01("F1", "1", "Doe")), 1)
        .await?;
    let a = c.read_ack().await?;
    if a.control_id != "F1" {
        bail!("fragmented round trip: {a:?}");
    }
    let mut both = frame(&adt_a01("P1", "1", "Doe"));
    both.extend(frame(&adt_a01("P2", "2", "Roe")));
    c.write(&both).await?;
    let frames = c.read_frames(2).await?;
    let ids: Vec<String> = frames
        .iter()
        .map(|f| parse_ack(f).map(|a| a.control_id))
        .collect::<Result<_>>()?;
    if ids != ["P1", "P2"] {
        bail!("pipelined round trip: {ids:?}");
    }
    drop(c);
    server.await??;
    Ok(())
}
