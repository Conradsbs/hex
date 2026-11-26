//! WebSocket transport abstraction for cloud streaming STT providers.
//!
//! Production connects with `tungstenite` over platform TLS (`native-tls`);
//! tests can either connect `TungsteniteTransport` to a local mock WebSocket
//! server (`ws://127.0.0.1:<port>`) or plug in a fake `CloudWsTransport`.

use std::io::ErrorKind;
use std::net::TcpStream;
use std::time::{Duration, Instant};

use tungstenite::client::IntoClientRequest;
use tungstenite::http::header::{HeaderName, HeaderValue};
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Error as WsError, Message, WebSocket};

use super::redact_secrets;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WsIncoming {
    Text(String),
    Closed,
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
        let mut request = url.into_client_request().map_err(|error| {
            redact_with(&format!("invalid WebSocket URL: {error}"), &secrets_to_redact)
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
        let (socket, _response) = tungstenite::connect(request).map_err(|error| {
            let detail = match &error {
                WsError::Http(resp) => {
                    format!("server rejected WebSocket handshake with HTTP {}", resp.status())
                }
                _ => error.to_string(),
            };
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
            Ok(Message::Close(_)) => Ok(Some(WsIncoming::Closed)),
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
            Err(WsError::ConnectionClosed | WsError::AlreadyClosed) => Ok(Some(WsIncoming::Closed)),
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

fn redact_with(text: &str, secrets: &[String]) -> String {
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    redact_secrets(text, &refs)
}
