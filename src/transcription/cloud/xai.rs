//! xAI Grok speech-to-text WebSocket streaming and REST multipart fallback.
//!
//! Streaming protocol:
//! - Endpoint: `wss://api.x.ai/v1/stt?model=grok-voice-transcribe-2.0&encoding=pcm&sample_rate=16000&interim_results=true`
//! - Auth header: `Authorization: Bearer <XAI_API_KEY>`
//! - MUST wait for server event `transcript.created` BEFORE sending any audio!
//! - Audio frames: raw 16 kHz mono signed 16-bit LE PCM binary frames
//! - Partial events: `transcript.partial` with `text` and `is_final`/`speech_final`
//! - Clean end: send `{"type":"audio.done"}` and wait for `transcript.done`
//!
//! Batch fallback:
//! - `POST https://api.x.ai/v1/stt` multipart (`model=grok-voice-transcribe-2.0`, `file=@audio.wav`)

use std::time::{Duration, Instant};

use serde::Deserialize;

use super::secrets::SecretString;
use super::ws::{CloudWsTransport, TungsteniteTransport, WsIncoming};
use super::{
    contains_words, encode_pcm_s16le, encode_wav_16k_mono, ends_with_words, join_transcript,
    normalized_words, redact_secrets, starts_with_words,
};
use crate::transcription::engine::Partial;

pub const DEFAULT_WS_BASE: &str = "wss://api.x.ai/v1/stt";
pub const DEFAULT_REST_URL: &str = "https://api.x.ai/v1/stt";
pub const MODEL: &str = "grok-voice-transcribe-2.0";

/// Send raw PCM frames in ~50-100 ms slices.
const MIN_CHUNK_SAMPLES: usize = 800;
const MAX_CHUNK_SAMPLES: usize = 1_600;
const CREATED_TIMEOUT: Duration = Duration::from_secs(6);
const FINALIZE_TIMEOUT: Duration = Duration::from_secs(5);

pub fn streaming_url(base: &str, language: Option<&str>) -> String {
    let sep = if base.contains('?') { '&' } else { '?' };
    let mut url =
        format!("{base}{sep}model={MODEL}&encoding=pcm&sample_rate=16000&interim_results=true");
    if let Some(lang) = language.filter(|l| !l.is_empty() && *l != "auto") {
        url.push_str("&language=");
        url.push_str(lang);
    }
    url
}

#[derive(Debug, Deserialize)]
struct ServerEvent {
    #[serde(rename = "type")]
    event_type: String,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    transcript: Option<String>,
    #[serde(default)]
    is_final: Option<bool>,
    #[serde(default)]
    speech_final: Option<bool>,
    #[serde(default)]
    error: Option<serde_json::Value>,
    #[serde(default)]
    message: Option<String>,
}

impl ServerEvent {
    fn payload_text(&self) -> Option<&str> {
        self.text
            .as_deref()
            .or(self.transcript.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    fn error_message(&self) -> String {
        if let Some(msg) = &self.message {
            return msg.clone();
        }
        if let Some(err) = &self.error {
            if let Some(s) = err.as_str() {
                return s.to_owned();
            }
            if let Some(s) = err.get("message").and_then(|v| v.as_str()) {
                return s.to_owned();
            }
            return err.to_string();
        }
        "xAI Grok STT streaming error".to_string()
    }
}

pub struct XaiGrokStream {
    transport: Box<dyn CloudWsTransport>,
    secret: String,
    created: bool,
    pcm_buffer: Vec<f32>,
    /// Finished utterances, each the server's stitched `speech_final` text
    /// (or its chunk finals, when it ended without one).
    utterances: Vec<String>,
    /// The open utterance's chunk finals: locked text not yet restated by a
    /// `speech_final`.
    chunks: Vec<String>,
    tentative: String,
    final_done_text: Option<String>,
    /// `transcript.done` arrived: the server flushed everything it heard.
    confirmed: bool,
    /// `audio.done` went out: from here a close is the expected end.
    audio_done_sent: bool,
    done: bool,
    error: Option<String>,
}

impl XaiGrokStream {
    /// Runs one transport operation, remembering a failure: the socket is
    /// then treated as dead, so later calls and the drop don't block on it.
    fn io<T>(
        &mut self,
        op: impl FnOnce(&mut dyn CloudWsTransport) -> Result<T, String>,
    ) -> Result<T, String> {
        op(self.transport.as_mut()).map_err(|error| {
            self.error.get_or_insert_with(|| error.clone());
            error
        })
    }

    pub fn connect(
        ws_base: &str,
        api_key: &SecretString,
        language: Option<&str>,
    ) -> Result<Self, String> {
        let url = streaming_url(ws_base, language);
        let key = api_key.expose();
        let auth = format!("Bearer {key}");
        let transport =
            TungsteniteTransport::connect(&url, &[("Authorization", &auth)], vec![key.to_owned()])?;
        Self::from_transport(Box::new(transport), key.to_owned())
    }

    /// Waits for `transcript.created` from the server BEFORE allowing any audio
    /// frames to be transmitted.
    pub fn from_transport(
        mut transport: Box<dyn CloudWsTransport>,
        secret: String,
    ) -> Result<Self, String> {
        let mut stream = Self {
            transport: Box::new(NoopTransport),
            secret,
            created: false,
            pcm_buffer: Vec::new(),
            utterances: Vec::new(),
            chunks: Vec::new(),
            tentative: String::new(),
            final_done_text: None,
            confirmed: false,
            audio_done_sent: false,
            done: false,
            error: None,
        };
        let deadline = Instant::now() + CREATED_TIMEOUT;
        while !stream.created && !stream.done && Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let handled = match transport.recv_timeout(remaining) {
                Ok(Some(msg)) => stream.handle_incoming(msg),
                Ok(None) => break,
                Err(error) => Err(error),
            };
            if let Err(error) = handled {
                transport.close();
                return Err(error);
            }
        }
        if !stream.created {
            transport.close();
            return Err("xAI Grok STT did not send transcript.created before timeout".to_string());
        }
        stream.transport = transport;
        Ok(stream)
    }

    pub fn feed(&mut self, samples: &[f32]) -> Result<(), String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if self.done {
            return Err("xAI Grok STT stream already finished".into());
        }
        self.pcm_buffer.extend_from_slice(samples);
        if self.created {
            while self.pcm_buffer.len() >= MIN_CHUNK_SAMPLES {
                let take = self.pcm_buffer.len().min(MAX_CHUNK_SAMPLES);
                let chunk: Vec<f32> = self.pcm_buffer.drain(..take).collect();
                self.io(|t| t.send_binary(encode_pcm_s16le(&chunk)))?;
            }
        }
        self.drain_incoming()
    }

    /// Ends the session and returns its text. Any doubt that the text is
    /// complete is an error, so the caller transcribes the whole clip through
    /// the batch endpoint instead of pasting a truncated dictation: a socket
    /// that closed early, or no `transcript.done` while an utterance was still
    /// open.
    pub fn finalize(&mut self) -> Result<String, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if self.done {
            return Err(early_close_error(None));
        }
        if self.created && !self.pcm_buffer.is_empty() {
            let rest = std::mem::take(&mut self.pcm_buffer);
            for chunk in rest.chunks(MAX_CHUNK_SAMPLES) {
                self.io(|t| t.send_binary(encode_pcm_s16le(chunk)))?;
            }
        }
        self.io(|t| t.send_text(r#"{"type":"audio.done"}"#.to_string()))?;
        self.audio_done_sent = true;
        let deadline = Instant::now() + FINALIZE_TIMEOUT;
        while !self.done && Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.io(|t| t.recv_timeout(remaining))? {
                Some(msg) => self.handle_incoming(msg)?,
                None => break,
            }
        }
        self.transport.close();
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if !self.confirmed && !(self.chunks.is_empty() && self.tentative.is_empty()) {
            return Err(
                "xAI Grok STT did not confirm the end of the session; the last utterance may be incomplete"
                    .into(),
            );
        }
        Ok(self.assembled_text())
    }

    pub fn partial(&self) -> Partial {
        let mut stable = self.utterances.clone();
        stable.extend(self.chunks.iter().cloned());
        Partial {
            stable: join_transcript(&stable, ""),
            tentative: self.tentative.clone(),
        }
    }

    /// Adds one chunk final to the open utterance. Chunk finals normally
    /// each lock the next few seconds, but one that restates the chunks so
    /// far (cumulative) replaces them, and a repeat of the newest is dropped,
    /// so no shape of the stream pastes words twice.
    fn add_chunk_final(&mut self, text: &str) {
        let text = text.trim();
        if text.is_empty() {
            return;
        }
        let new = normalized_words(text);
        let open = normalized_words(&self.chunks.join(" "));
        if !open.is_empty() && starts_with_words(&new, &open) {
            self.chunks = vec![text.to_owned()];
        } else if !new.is_empty() && ends_with_words(&open, &new) {
            // Already have it.
        } else {
            self.chunks.push(text.to_owned());
        }
        self.tentative.clear();
    }

    /// Closes the open utterance with the server's stitched `speech_final`
    /// text, which restates every chunk final of this utterance. Earlier
    /// utterances stay in place. Should the stitched text somehow not cover
    /// the chunks, the chunks are kept, so nothing heard is lost.
    fn commit_speech_final(&mut self, stitched: &str) {
        let stitched = stitched.trim();
        let open = normalized_words(&self.chunks.join(" "));
        let words = normalized_words(stitched);
        let utterance = if open.is_empty() || contains_words(&words, &open) {
            stitched.to_owned()
        } else if words.is_empty() || contains_words(&open, &words) {
            self.chunks.join(" ")
        } else {
            join_transcript(&self.chunks, stitched)
        };
        if !utterance.trim().is_empty() {
            self.utterances.push(utterance);
        }
        self.chunks.clear();
        self.tentative.clear();
    }

    /// Everything heard: the finished utterances, the open one's chunk
    /// finals, and its unlocked tail.
    fn heard_text(&self) -> String {
        let mut parts = self.utterances.clone();
        parts.extend(self.chunks.iter().cloned());
        join_transcript(&parts, &self.tentative)
    }

    /// The session's text. `transcript.done` is the server's own final
    /// transcript and normally wins: it covers the session and may be
    /// formatted ("one hundred dollars" → "$100"), so its words need not match
    /// the streamed ones. It never wins when it plainly lacks the start of
    /// what was streamed across several utterances: a done event restating
    /// only the last utterance must not drop the earlier ones.
    fn assembled_text(&self) -> String {
        let heard = self.heard_text();
        let Some(done) = self
            .final_done_text
            .as_deref()
            .filter(|text| !text.is_empty())
        else {
            return heard;
        };
        let done_words = normalized_words(done);
        let heard_words = normalized_words(&heard);
        let open = usize::from(!self.chunks.is_empty() || !self.tentative.is_empty());
        let single_utterance = self.utterances.len() + open <= 1;
        let covers_start = done_words.first() == heard_words.first()
            && done_words.len() * 10 >= heard_words.len() * 6;
        if heard_words.is_empty()
            || single_utterance
            || contains_words(&done_words, &heard_words)
            || covers_start
        {
            done.to_owned()
        } else {
            tracing::warn!(
                done_words = done_words.len(),
                heard_words = heard_words.len(),
                "xAI Grok STT's final transcript misses the start of the streamed text; keeping the streamed text"
            );
            heard
        }
    }

    fn drain_incoming(&mut self) -> Result<(), String> {
        while let Some(msg) = self.io(|t| t.try_recv())? {
            self.handle_incoming(msg)?;
            if self.done {
                break;
            }
        }
        Ok(())
    }

    fn handle_incoming(&mut self, msg: WsIncoming) -> Result<(), String> {
        match msg {
            WsIncoming::Closed(detail) => {
                self.done = true;
                if !self.audio_done_sent || detail.is_some() {
                    // An unasked-for close (or an abnormal one at any time)
                    // means the text may be missing its end.
                    let error = early_close_error(detail);
                    self.error.get_or_insert(error);
                    return Err(self.error.clone().unwrap_or_default());
                }
                Ok(())
            }
            WsIncoming::Text(raw) => {
                let Ok(event) = serde_json::from_str::<ServerEvent>(&raw) else {
                    return Ok(());
                };
                match event.event_type.as_str() {
                    "transcript.created" => {
                        self.created = true;
                        Ok(())
                    }
                    "transcript.partial" => {
                        let is_final = event.is_final.unwrap_or(false);
                        let speech_final = event.speech_final.unwrap_or(false);
                        let text = event.payload_text().unwrap_or("");
                        if speech_final {
                            // Utterance final restates the complete
                            // stitched utterance, including every earlier
                            // chunk final from this turn. Appending it
                            // pasted every dictation twice.
                            self.commit_speech_final(text);
                        } else if is_final {
                            self.add_chunk_final(text);
                        } else {
                            self.tentative = text.to_owned();
                        }
                        Ok(())
                    }
                    "transcript.done" => {
                        if let Some(text) = event.payload_text() {
                            self.final_done_text = Some(text.to_owned());
                        }
                        self.confirmed = true;
                        self.done = true;
                        Ok(())
                    }
                    "error" => {
                        let sanitized = redact_secrets(&event.error_message(), &[&self.secret]);
                        self.error = Some(sanitized.clone());
                        Err(sanitized)
                    }
                    _ => Ok(()),
                }
            }
        }
    }
}

fn early_close_error(detail: Option<String>) -> String {
    match detail {
        Some(detail) => format!("xAI Grok STT ended the stream early: {detail}"),
        None => "xAI Grok STT closed the stream before the dictation finished".into(),
    }
}

impl Drop for XaiGrokStream {
    fn drop(&mut self) {
        // A failed socket gets no goodbye: each write could block for the
        // write timeout on a dead network, ahead of the batch fallback.
        if self.error.is_some() {
            return;
        }
        if !self.done && self.created && !self.audio_done_sent {
            let _ = self
                .transport
                .send_text(r#"{"type":"audio.done"}"#.to_string());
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

/// Batch REST fallback: `POST https://api.x.ai/v1/stt` multipart with
/// `model=grok-voice-transcribe-2.0` and `file=@audio.wav`.
pub fn transcribe_batch(
    rest_url: &str,
    api_key: &SecretString,
    samples: &[f32],
    language: Option<&str>,
) -> Result<String, String> {
    let key = api_key.expose();
    let wav = encode_wav_16k_mono(samples)?;
    let boundary = "----HexXaiSttBoundary9f3a8c1e";
    let mut body = Vec::with_capacity(wav.len() + 512);

    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{MODEL}\r\n"
        )
        .as_bytes(),
    );
    if let Some(lang) = language.filter(|l| !l.is_empty() && *l != "auto") {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"language\"\r\n\r\n{lang}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"audio.wav\"\r\nContent-Type: audio/wav\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(&wav);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let agent = crate::net::agent(rest_url, |c| {
        c.timeout_global(Some(super::batch_timeout(
            Duration::from_secs(45),
            samples.len(),
        )))
        .http_status_as_error(false)
    });
    let auth = format!("Bearer {key}");
    let mut resp = agent
        .post(rest_url)
        .header("Authorization", &auth)
        .header(
            "Content-Type",
            &format!("multipart/form-data; boundary={boundary}"),
        )
        .send(body.as_slice())
        .map_err(|error| {
            redact_secrets(
                &format!(
                    "xAI Grok STT request failed: {}",
                    crate::net::reason(&error)
                ),
                &[key],
            )
        })?;
    let status = resp.status().as_u16();
    let resp_body = resp.body_mut().read_to_string().unwrap_or_default();
    if !(200..300).contains(&status) {
        return Err(redact_secrets(
            &format!("xAI Grok STT returned HTTP {status}: {resp_body}"),
            &[key],
        ));
    }

    #[derive(Deserialize)]
    struct BatchResponse {
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        transcript: Option<String>,
    }
    let parsed: BatchResponse = serde_json::from_str(&resp_body).map_err(|error| {
        redact_secrets(&format!("xAI Grok STT response invalid: {error}"), &[key])
    })?;
    Ok(parsed
        .text
        .or(parsed.transcript)
        .unwrap_or_default()
        .trim()
        .to_owned())
}
