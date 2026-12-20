//! WebSocket transport abstraction for cloud streaming STT providers.
//!
//! Production connects with `tungstenite` over platform TLS (`native-tls`);
//! tests can either connect `TungsteniteTransport` to a local mock WebSocket
//! server (`ws://127.0.0.1:<port>`) or plug in a fake `CloudWsTransport`.
//!
//! Every network step is bounded: the TCP connect, the TLS and HTTP upgrade
//! (on a helper thread the caller abandons by shutting the socket down), and
//! each write once connected. The connect runs on the transcription engine's
//! thread, so an unbounded step would stall every later dictation.

use std::io::ErrorKind;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tungstenite::client::IntoClientRequest;
use tungstenite::handshake::HandshakeError;
use tungstenite::http::header::{HeaderName, HeaderValue};
use tungstenite::protocol::frame::coding::CloseCode;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Error as WsError, Message, WebSocket};

use super::redact_secrets;

/// The whole connect: DNS, TCP, TLS, and the HTTP upgrade.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(6);
/// How long one blocking write may wait once connected. A stalled network
/// fails the stream (which falls back to the batch endpoint) instead of
/// blocking the engine.
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WsIncoming {
    Text(String),
    /// The server closed the socket. `Some` carries a redacted description of
    /// an abnormal close (any code but 1000 Normal), for the user-facing error.
    Closed(Option<String>),
}

pub trait CloudWsTransport: Send {
    fn send_binary(&mut self, data: Vec<u8>) -> Result<(), String>;
    fn send_text(&mut self, text: String) -> Result<(), String>;
    /// Non-blocking poll for any incoming server message already available.
    fn try_recv(&mut self) -> Result<Option<WsIncoming>, String>;
    /// Waits up to `timeout` for the next incoming server message.
    fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<WsIncoming>, String>;
    fn close(&mut self);
}

type Socket = WebSocket<MaybeTlsStream<TcpStream>>;

pub struct TungsteniteTransport {
    socket: WebSocket<MaybeTlsStream<TcpStream>>,
    secrets: Vec<String>,
}

impl TungsteniteTransport {
    pub fn connect(
        url: &str,
        headers: &[(&str, &str)],
        secrets_to_redact: Vec<String>,
    ) -> Result<Self, String> {
        Self::connect_within(url, headers, secrets_to_redact, CONNECT_TIMEOUT)
    }

    pub fn connect_within(
        url: &str,
        headers: &[(&str, &str)],
        secrets_to_redact: Vec<String>,
        timeout: Duration,
    ) -> Result<Self, String> {
        let mut request = url.into_client_request().map_err(|error| {
            redact_with(
                &format!("invalid WebSocket URL: {error}"),
                &secrets_to_redact,
            )
        })?;
        for &(name, value) in headers {
            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                redact_with(&format!("invalid header name: {error}"), &secrets_to_redact)
            })?;
            let header_value = HeaderValue::from_str(value).map_err(|_| {
                format!("invalid header value for {name} (contains disallowed characters)")
            })?;
            request.headers_mut().insert(header_name, header_value);
        }
        let socket = open_bounded(request, timeout).map_err(|detail| {
            redact_with(
                &format!("could not connect to cloud transcription WebSocket: {detail}"),
                &secrets_to_redact,
            )
        })?;
        let transport = Self {
            socket,
            secrets: secrets_to_redact,
        };
        transport.set_nodelay(true);
        transport.set_write_timeout(Some(WRITE_TIMEOUT));
        Ok(transport)
    }

    fn set_nodelay(&self, nodelay: bool) {
        match self.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => {
                let _ = tcp.set_nodelay(nodelay);
            }
            MaybeTlsStream::NativeTls(tls) => {
                let _ = tls.get_ref().set_nodelay(nodelay);
            }
            _ => {}
        }
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) {
        match self.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => {
                let _ = tcp.set_write_timeout(timeout);
            }
            MaybeTlsStream::NativeTls(tls) => {
                let _ = tls.get_ref().set_write_timeout(timeout);
            }
            _ => {}
        }
    }

    fn set_read_timeout(&self, timeout: Option<Duration>) {
        match self.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => {
                let _ = tcp.set_nonblocking(false);
                let _ = tcp.set_read_timeout(timeout);
            }
            MaybeTlsStream::NativeTls(tls) => {
                let _ = tls.get_ref().set_nonblocking(false);
                let _ = tls.get_ref().set_read_timeout(timeout);
            }
            _ => {}
        }
    }

    fn set_nonblocking(&self, nonblocking: bool) {
        match self.socket.get_ref() {
            MaybeTlsStream::Plain(tcp) => {
                let _ = tcp.set_nonblocking(nonblocking);
            }
            MaybeTlsStream::NativeTls(tls) => {
                let _ = tls.get_ref().set_nonblocking(nonblocking);
            }
            _ => {}
        }
    }

    fn redact(&self, text: &str) -> String {
        redact_with(text, &self.secrets)
    }

    fn read_once(&mut self) -> Result<Option<WsIncoming>, String> {
        match self.socket.read() {
            Ok(Message::Text(text)) => Ok(Some(WsIncoming::Text(text.to_string()))),
            Ok(Message::Close(frame)) => {
                // Answer the close now (tungstenite queued the reply), so
                // the server isn't left waiting for the handshake to end.
                let _ = self.socket.flush();
                Ok(Some(WsIncoming::Closed(
                    frame
                        .filter(|frame| frame.code != CloseCode::Normal)
                        .map(|frame| {
                            let code = u16::from(frame.code);
                            let reason = frame.reason.trim();
                            self.redact(&if reason.is_empty() {
                                format!("the server closed the stream (code {code})")
                            } else {
                                format!("the server closed the stream (code {code}: {reason})")
                            })
                        }),
                )))
            }
            Ok(Message::Ping(payload)) => {
                let _ = self.socket.send(Message::Pong(payload));
                Ok(None)
            }
            Ok(Message::Pong(_) | Message::Binary(_) | Message::Frame(_)) => Ok(None),
            Err(WsError::Io(ref io))
                if matches!(io.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
            {
                Ok(None)
            }
            Err(WsError::ConnectionClosed | WsError::AlreadyClosed) => {
                Ok(Some(WsIncoming::Closed(None)))
            }
            Err(error) => Err(self.redact(&format!("WebSocket read failed: {error}"))),
        }
    }
}

impl CloudWsTransport for TungsteniteTransport {
    fn send_binary(&mut self, data: Vec<u8>) -> Result<(), String> {
        self.set_nonblocking(false);
        self.socket
            .send(Message::Binary(data.into()))
            .map_err(|error| self.redact(&format!("WebSocket send failed: {error}")))
    }

    fn send_text(&mut self, text: String) -> Result<(), String> {
        self.set_nonblocking(false);
        self.socket
            .send(Message::Text(text.into()))
            .map_err(|error| self.redact(&format!("WebSocket send failed: {error}")))
    }

    fn try_recv(&mut self) -> Result<Option<WsIncoming>, String> {
        self.set_nonblocking(true);
        let result = self.read_once();
        self.set_nonblocking(false);
        result
    }

    fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<WsIncoming>, String> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            self.set_read_timeout(Some(remaining.min(Duration::from_millis(200))));
            match self.read_once()? {
                Some(message) => return Ok(Some(message)),
                None if Instant::now() >= deadline => return Ok(None),
                None => continue,
            }
        }
    }

    fn close(&mut self) {
        self.set_nonblocking(false);
        let _ = self.socket.close(None);
    }
}

/// Connect helpers still running (most only briefly; one blocked on a
/// stalled resolver until the OS gives up).
static PENDING_CONNECTS: AtomicUsize = AtomicUsize::new(0);
#[cfg(not(test))]
const MAX_PENDING_CONNECTS: usize = 3;
// Tests connect to loopback servers in parallel; the cap guards against a
// stalled resolver, which they never hit.
#[cfg(test)]
const MAX_PENDING_CONNECTS: usize = 64;

struct PendingConnect;

impl PendingConnect {
    fn claim() -> Option<Self> {
        let mut pending = PENDING_CONNECTS.load(Ordering::Acquire);
        loop {
            if pending >= MAX_PENDING_CONNECTS {
                return None;
            }
            match PENDING_CONNECTS.compare_exchange_weak(
                pending,
                pending + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Self),
                Err(now) => pending = now,
            }
        }
    }
}

impl Drop for PendingConnect {
    fn drop(&mut self) {
        PENDING_CONNECTS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Connects `request` within `timeout`. DNS, the TCP connect, and the TLS
/// and HTTP upgrade run on a helper thread on blocking sockets with no
/// timeouts, because tungstenite panics if a read times out mid-handshake.
/// When the deadline passes, the socket is shut down, which fails the
/// helper's blocked read so it ends on its own.
fn open_bounded(
    request: tungstenite::handshake::client::Request,
    timeout: Duration,
) -> Result<Socket, String> {
    let deadline = Instant::now() + timeout;
    let uri = request.uri().clone();
    let host = uri
        .host()
        .ok_or_else(|| "WebSocket URL has no host".to_string())?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = uri
        .port_u16()
        .unwrap_or(if uri.scheme_str() == Some("wss") {
            443
        } else {
            80
        });
    // The helper parks a clone of the socket here so the caller can shut it
    // down; `None` after the caller gave up tells a late helper to stop.
    let abandon: Arc<Mutex<Option<Option<TcpStream>>>> = Arc::new(Mutex::new(Some(None)));
    let helper_abandon = Arc::clone(&abandon);
    let (reply, outcome) = mpsc::channel();
    // A stalled resolver can't be interrupted, so its helper outlives the
    // caller's deadline. Each dictation starts one; cap how many can pile up.
    let Some(pending) = PendingConnect::claim() else {
        return Err("earlier connects are still waiting on the network".into());
    };
    let spawned = std::thread::Builder::new()
        .name("hex-cloud-ws-connect".into())
        .spawn(move || {
            let _pending = pending;
            let result = (|| -> Result<Socket, String> {
                let addrs: Vec<_> = (host.as_str(), port)
                    .to_socket_addrs()
                    .map_err(|error| format!("could not resolve {host}: {error}"))?
                    .collect();
                let mut last = format!("no address found for {host}");
                let mut tcp = None;
                for addr in addrs {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    match TcpStream::connect_timeout(&addr, left) {
                        Ok(stream) => {
                            tcp = Some(stream);
                            break;
                        }
                        Err(error) => last = format!("could not reach {host}: {error}"),
                    }
                }
                let tcp = tcp.ok_or(last)?;
                {
                    // Without a clone the caller could not stop a stalled
                    // handshake, so that is a failed connect.
                    let clone = tcp
                        .try_clone()
                        .map_err(|error| format!("could not prepare the socket: {error}"))?;
                    let mut slot = helper_abandon.lock().unwrap_or_else(|e| e.into_inner());
                    match slot.as_mut() {
                        Some(parked) => *parked = Some(clone),
                        None => return Err("connect abandoned".into()),
                    }
                }
                tungstenite::client_tls_with_config(request, tcp, None, None)
                    .map(|(socket, _response)| socket)
                    .map_err(|error| match error {
                        HandshakeError::Failure(WsError::Http(response)) => format!(
                            "server rejected WebSocket handshake with HTTP {}",
                            response.status()
                        ),
                        HandshakeError::Failure(error) => error.to_string(),
                        HandshakeError::Interrupted(_) => "WebSocket handshake interrupted".into(),
                    })
            })();
            // The caller may have stopped waiting; then this just drops.
            let _ = reply.send(result);
        });
    if let Err(error) = spawned {
        return Err(format!("could not start the connect: {error}"));
    }
    let left = deadline.saturating_duration_since(Instant::now());
    match outcome.recv_timeout(left) {
        Ok(result) => result,
        Err(_) => {
            let parked = abandon.lock().unwrap_or_else(|e| e.into_inner()).take();
            if let Some(Some(tcp)) = parked {
                let _ = tcp.shutdown(Shutdown::Both);
            }
            Err(format!("timed out after {} ms", timeout.as_millis()))
        }
    }
}

fn redact_with(text: &str, secrets: &[String]) -> String {
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    redact_secrets(text, &refs)
}
