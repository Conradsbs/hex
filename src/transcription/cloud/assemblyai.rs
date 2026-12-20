//! AssemblyAI Streaming v3 WebSocket and pre-recorded REST fallback.
//!
//! Streaming v3 protocol:
//! - Endpoint: `wss://streaming.assemblyai.com/v3/ws?speech_model=assemblyai-stt-3-7-realtime&sample_rate=16000&encoding=pcm_s16le`
//! - Auth header: `Authorization: <API_KEY>` (no `Bearer` prefix)
//! - Audio frames: raw 16 kHz mono signed 16-bit LE PCM binary frames (~50-100 ms)
//! - Server events: `Begin`, `SpeechStarted`, `Turn`, `Termination`, `Error`
//! - Clean end: send `{"type":"Terminate"}` and wait for `Termination`

use std::time::{Duration, Instant};

use serde::Deserialize;

use super::secrets::SecretString;
use super::ws::{CloudWsTransport, TungsteniteTransport, WsIncoming};
use super::{encode_pcm_s16le, encode_wav_16k_mono, join_transcript, redact_secrets};
use crate::transcription::engine::Partial;

pub const DEFAULT_WS_BASE: &str = "wss://streaming.assemblyai.com/v3/ws";
pub const DEFAULT_REST_BASE: &str = "https://api.assemblyai.com/v2";
pub const SPEECH_MODEL: &str = "assemblyai-stt-3-7-realtime";

/// 50 ms of 16 kHz mono PCM (800 samples = 1600 bytes).
const MIN_CHUNK_SAMPLES: usize = 800;
/// 100 ms of 16 kHz mono PCM (1600 samples = 3200 bytes).
const MAX_CHUNK_SAMPLES: usize = 1_600;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const FINALIZE_TIMEOUT: Duration = Duration::from_secs(4);
const REST_POLL_INTERVAL: Duration = Duration::from_millis(300);
const REST_POLL_DEADLINE: Duration = Duration::from_secs(60);
/// One REST request for a short clip; longer clips get more (`batch_timeout`).
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub fn streaming_url(base: &str) -> String {
    let sep = if base.contains('?') { '&' } else { '?' };
    format!("{base}{sep}speech_model={SPEECH_MODEL}&sample_rate=16000&encoding=pcm_s16le")
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum ServerEvent {
    Begin {
        #[allow(dead_code)]
        id: Option<String>,
    },
    SpeechStarted {},
    Turn {
        #[serde(default)]
        transcript: String,
        #[serde(default)]
        end_of_turn: bool,
        /// The turn's position in the session. Every Turn event of one turn
        /// carries the same order, including a formatted restatement of an
        /// already-ended turn.
        #[serde(default)]
        turn_order: Option<u64>,
        #[serde(default)]
        turn_is_formatted: bool,
    },
    Termination {
        #[allow(dead_code)]
        audio_duration_seconds: Option<f64>,
    },
    Error {
        #[serde(default)]
        error: Option<String>,
        #[serde(default)]
        message: Option<String>,
    },
}

/// One ended turn's text, keyed by its `turn_order` when the server sent one.
#[derive(Debug)]
struct EndedTurn {
    order: Option<u64>,
    text: String,
    formatted: bool,
}

pub struct AssemblyAiStream {
    transport: Box<dyn CloudWsTransport>,
    secret: String,
    pcm_buffer: Vec<f32>,
    ended: Vec<EndedTurn>,
    /// The open turn's text so far, and its order.
    tentative: String,
    tentative_order: Option<u64>,
    /// `Terminate` went out: from here a close is the expected end.
    terminate_sent: bool,
    terminated: bool,
    error: Option<String>,
}

impl AssemblyAiStream {
    /// Runs one transport operation, remembering a failure: the socket is
    /// then treated as dead, so later calls and the drop don't block on it.
    fn io<T>(
        &mut self,
        op: impl FnOnce(&mut dyn CloudWsTransport) -> Result<T, String>,
    ) -> Result<T, String> {
        op(self.transport.as_mut()).inspect_err(|error| {
            self.error.get_or_insert_with(|| error.clone());
        })
    }

    pub fn connect(ws_base: &str, api_key: &SecretString) -> Result<Self, String> {
        let url = streaming_url(ws_base);
        let key = api_key.expose();
        // AssemblyAI v3 requires `Authorization: <API_KEY>` with NO Bearer prefix.
        let transport =
            TungsteniteTransport::connect(&url, &[("Authorization", key)], vec![key.to_owned()])?;
        Self::from_transport(Box::new(transport), key.to_owned())
    }

    pub fn from_transport(
        mut transport: Box<dyn CloudWsTransport>,
        secret: String,
    ) -> Result<Self, String> {
        // Wait briefly for the initial `Begin` event if the server sends it
        // right after upgrade; accept `Turn` / `SpeechStarted` too.
        let mut stream = Self {
            transport: Box::new(NoopTransport),
            secret,
            pcm_buffer: Vec::new(),
            ended: Vec::new(),
            tentative: String::new(),
            tentative_order: None,
            terminate_sent: false,
            terminated: false,
            error: None,
        };
        if let Some(msg) = transport.recv_timeout(HANDSHAKE_TIMEOUT)? {
            stream.handle_incoming(msg)?;
        }
        if let Some(error) = &stream.error {
            transport.close();
            return Err(error.clone());
        }
        stream.transport = transport;
        Ok(stream)
    }

    pub fn feed(&mut self, samples: &[f32]) -> Result<(), String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if self.terminated {
            return Err("AssemblyAI stream already terminated".into());
        }
        self.pcm_buffer.extend_from_slice(samples);
        while self.pcm_buffer.len() >= MIN_CHUNK_SAMPLES {
            let take = self.pcm_buffer.len().min(MAX_CHUNK_SAMPLES);
            let chunk: Vec<f32> = self.pcm_buffer.drain(..take).collect();
            let bytes = encode_pcm_s16le(&chunk);
            self.io(|t| t.send_binary(bytes))?;
        }
        self.drain_incoming()
    }

    /// Ends the session and returns its text. Any doubt that the text is
    /// complete is an error, so the caller transcribes the whole clip through
    /// the batch endpoint instead of pasting a truncated dictation: a socket
    /// that closed early, or a session that never sent `Termination` (only it
    /// says the server processed all the audio sent before `Terminate`).
    pub fn finalize(&mut self) -> Result<String, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if self.terminated {
            // Closed before we asked it to end, without an error event.
            return Err(self.early_close_error(None));
        }
        // Flush any remaining buffered samples padded to the 50 ms floor if needed.
        if !self.pcm_buffer.is_empty() {
            let mut rest = std::mem::take(&mut self.pcm_buffer);
            if rest.len() < MIN_CHUNK_SAMPLES {
                rest.resize(MIN_CHUNK_SAMPLES, 0.0);
            }
            for chunk in rest.chunks(MAX_CHUNK_SAMPLES) {
                self.io(|t| t.send_binary(encode_pcm_s16le(chunk)))?;
            }
        }
        self.io(|t| t.send_text(r#"{"type":"Terminate"}"#.to_string()))?;
        self.terminate_sent = true;
        let deadline = Instant::now() + FINALIZE_TIMEOUT;
        let mut confirmed = false;
        while !self.terminated && Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.io(|t| t.recv_timeout(remaining))? {
                Some(WsIncoming::Text(raw)) => {
                    let ended = self.handle_text(&raw)?;
                    confirmed |= ended;
                }
                Some(closed @ WsIncoming::Closed(_)) => self.handle_incoming(closed)?,
                None => break,
            }
        }
        self.transport.close();
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if !confirmed {
            return Err(
                "AssemblyAI did not confirm the end of the session; the transcript may be incomplete"
                    .into(),
            );
        }
        Ok(self.full_text())
    }

    pub fn partial(&self) -> Partial {
        Partial {
            stable: self.stable_text(),
            tentative: self.tentative.clone(),
        }
    }

    fn stable_text(&self) -> String {
        let parts: Vec<String> = self.ended.iter().map(|turn| turn.text.clone()).collect();
        join_transcript(&parts, "")
    }

    fn full_text(&self) -> String {
        let parts: Vec<String> = self.ended.iter().map(|turn| turn.text.clone()).collect();
        join_transcript(&parts, &self.tentative)
    }

    fn early_close_error(&self, detail: Option<String>) -> String {
        match detail {
            Some(detail) => format!("AssemblyAI ended the stream early: {detail}"),
            None => "AssemblyAI closed the stream before the dictation finished".into(),
        }
    }

    fn drain_incoming(&mut self) -> Result<(), String> {
        while let Some(msg) = self.io(|t| t.try_recv())? {
            self.handle_incoming(msg)?;
            if self.terminated {
                break;
            }
        }
        Ok(())
    }

    fn handle_incoming(&mut self, msg: WsIncoming) -> Result<(), String> {
        match msg {
            WsIncoming::Closed(detail) => {
                self.terminated = true;
                if !self.terminate_sent || detail.is_some() {
                    // An unasked-for close (or an abnormal one at any time)
                    // means the text may be missing its end.
                    let error = self.early_close_error(detail);
                    self.error.get_or_insert(error);
                    return Err(self.error.clone().unwrap_or_default());
                }
                Ok(())
            }
            WsIncoming::Text(raw) => self.handle_text(&raw).map(drop),
        }
    }

    /// Applies one server event; true once the session confirmed its end.
    fn handle_text(&mut self, raw: &str) -> Result<bool, String> {
        let Ok(event) = serde_json::from_str::<ServerEvent>(raw) else {
            // Ignore unknown/informational message types rather than breaking the stream.
            return Ok(false);
        };
        match event {
            ServerEvent::Begin { .. } | ServerEvent::SpeechStarted {} => Ok(false),
            ServerEvent::Turn {
                transcript,
                end_of_turn,
                turn_order,
                turn_is_formatted,
            } => {
                let trimmed = transcript.trim();
                if end_of_turn {
                    self.end_turn(turn_order, trimmed, turn_is_formatted);
                } else if turn_order.is_none()
                    || !self.ended.iter().any(|turn| turn.order == turn_order)
                {
                    // A late partial of a turn that already ended is stale.
                    self.tentative = trimmed.to_owned();
                    self.tentative_order = turn_order;
                }
                Ok(false)
            }
            ServerEvent::Termination { .. } => {
                self.terminated = true;
                Ok(true)
            }
            ServerEvent::Error { error, message } => {
                let detail = error
                    .or(message)
                    .unwrap_or_else(|| "AssemblyAI streaming error".to_string());
                let sanitized = redact_secrets(&detail, &[&self.secret]);
                self.error = Some(sanitized.clone());
                Err(sanitized)
            }
        }
    }

    /// Records an ended turn once. The server may end a turn twice (raw, then
    /// formatted); the second restates the first, so it replaces it.
    fn end_turn(&mut self, order: Option<u64>, text: &str, formatted: bool) {
        if self.tentative_order == order || order.is_none() {
            self.tentative.clear();
            self.tentative_order = None;
        }
        let existing = match order {
            Some(_) => self.ended.iter_mut().find(|turn| turn.order == order),
            // No order to match on: only an exact restatement of the last
            // turn is the same turn.
            None => self.ended.last_mut().filter(|turn| {
                turn.order.is_none()
                    && super::normalized_words(&turn.text) == super::normalized_words(text)
            }),
        };
        match existing {
            Some(turn) => {
                if !text.is_empty() && (formatted || !turn.formatted) {
                    turn.text = text.to_owned();
                    turn.formatted = formatted;
                }
            }
            None if text.is_empty() => {}
            None => self.ended.push(EndedTurn {
                order,
                text: text.to_owned(),
                formatted,
            }),
        }
        // Turns arrive in order, but a restatement can trail a newer turn.
        self.ended
            .sort_by_key(|turn| turn.order.unwrap_or(u64::MAX));
    }
}

impl Drop for AssemblyAiStream {
    fn drop(&mut self) {
        // A failed socket gets no goodbye: each write could block for the
        // write timeout on a dead network, ahead of the batch fallback.
        if self.error.is_some() {
            return;
        }
        if !self.terminated && !self.terminate_sent {
            let _ = self
                .transport
                .send_text(r#"{"type":"Terminate"}"#.to_string());
        }
        self.transport.close();
    }
}

struct NoopTransport;

impl CloudWsTransport for NoopTransport {
    fn send_binary(&mut self, _data: Vec<u8>) -> Result<(), String> {
        Ok(())
    }
    fn send_text(&mut self, _text: String) -> Result<(), String> {
        Ok(())
    }
    fn try_recv(&mut self) -> Result<Option<WsIncoming>, String> {
        Ok(None)
    }
    fn recv_timeout(&mut self, _timeout: Duration) -> Result<Option<WsIncoming>, String> {
        Ok(None)
    }
    fn close(&mut self) {}
}

/// Pre-recorded REST batch fallback: uploads 16 kHz WAV audio to `/v2/upload`,
/// creates a transcript job at `/v2/transcript`, and polls until complete.
pub fn transcribe_batch(
    rest_base: &str,
    api_key: &SecretString,
    samples: &[f32],
    language: Option<&str>,
) -> Result<String, String> {
    let key = api_key.expose();
    let wav = encode_wav_16k_mono(samples)?;
    let upload_url = format!("{}/upload", rest_base.trim_end_matches('/'));
    let agent = crate::net::agent(&upload_url, |c| {
        c.timeout_global(Some(super::batch_timeout(
            REST_REQUEST_TIMEOUT,
            samples.len(),
        )))
        .http_status_as_error(false)
    });

    let mut upload_resp = agent
        .post(&upload_url)
        .header("Authorization", key)
        .header("Content-Type", "application/octet-stream")
        .send(wav.as_slice())
        .map_err(|error| {
            redact_secrets(
                &format!("AssemblyAI upload failed: {}", crate::net::reason(&error)),
                &[key],
            )
        })?;
    let status = upload_resp.status().as_u16();
    let upload_body = upload_resp.body_mut().read_to_string().unwrap_or_default();
    if !(200..300).contains(&status) {
        return Err(redact_secrets(
            &format!("AssemblyAI upload returned HTTP {status}: {upload_body}"),
            &[key],
        ));
    }

    #[derive(Deserialize)]
    struct UploadResponse {
        upload_url: String,
    }
    let uploaded: UploadResponse = serde_json::from_str(&upload_body).map_err(|error| {
        redact_secrets(
            &format!("AssemblyAI upload response invalid: {error}"),
            &[key],
        )
    })?;

    let transcript_url = format!("{}/transcript", rest_base.trim_end_matches('/'));
    let mut payload = serde_json::json!({
        "audio_url": uploaded.upload_url,
        "speech_models": ["assemblyai-stt-3-7", "universal-2"],
    });
    if let Some(lang) = language.filter(|l| !l.is_empty() && *l != "auto") {
        payload["language_code"] = serde_json::Value::String(lang.to_owned());
    } else {
        payload["language_detection"] = true.into();
    }
    let body_bytes = serde_json::to_vec(&payload).map_err(|e| e.to_string())?;
    let mut create_resp = agent
        .post(&transcript_url)
        .header("Authorization", key)
        .header("Content-Type", "application/json")
        .send(body_bytes.as_slice())
        .map_err(|error| {
            redact_secrets(
                &format!(
                    "AssemblyAI transcript request failed: {}",
                    crate::net::reason(&error)
                ),
                &[key],
            )
        })?;
    let create_status = create_resp.status().as_u16();
    let create_body = create_resp.body_mut().read_to_string().unwrap_or_default();
    if !(200..300).contains(&create_status) {
        return Err(redact_secrets(
            &format!("AssemblyAI transcript request returned HTTP {create_status}: {create_body}"),
            &[key],
        ));
    }

    #[derive(Deserialize)]
    struct TranscriptResponse {
        id: String,
        status: String,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        error: Option<String>,
    }
    let mut current: TranscriptResponse = serde_json::from_str(&create_body).map_err(|error| {
        redact_secrets(
            &format!("AssemblyAI transcript response invalid: {error}"),
            &[key],
        )
    })?;

    let poll_url = format!(
        "{}/transcript/{}",
        rest_base.trim_end_matches('/'),
        current.id
    );
    let deadline = Instant::now() + super::batch_timeout(REST_POLL_DEADLINE, samples.len());
    while matches!(current.status.as_str(), "queued" | "processing") {
        if Instant::now() >= deadline {
            return Err("AssemblyAI transcription timed out".into());
        }
        std::thread::sleep(REST_POLL_INTERVAL);
        let mut poll_resp = agent
            .get(&poll_url)
            .header("Authorization", key)
            .call()
            .map_err(|error| {
                redact_secrets(
                    &format!("AssemblyAI poll failed: {}", crate::net::reason(&error)),
                    &[key],
                )
            })?;
        let poll_status = poll_resp.status().as_u16();
        let poll_body = poll_resp.body_mut().read_to_string().unwrap_or_default();
        if !(200..300).contains(&poll_status) {
            return Err(redact_secrets(
                &format!("AssemblyAI poll returned HTTP {poll_status}: {poll_body}"),
                &[key],
            ));
        }
        current = serde_json::from_str(&poll_body).map_err(|error| {
            redact_secrets(
                &format!("AssemblyAI poll response invalid: {error}"),
                &[key],
            )
        })?;
    }

    match current.status.as_str() {
        "completed" => Ok(current.text.unwrap_or_default().trim().to_owned()),
        "error" => Err(redact_secrets(
            &current
                .error
                .unwrap_or_else(|| "AssemblyAI transcription failed".to_string()),
            &[key],
        )),
        other => Err(format!("AssemblyAI returned unexpected status: {other}")),
    }
}
