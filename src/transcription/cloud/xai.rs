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
use super::{encode_pcm_s16le, encode_wav_16k_mono, join_transcript, redact_secrets};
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
    committed: Vec<String>,
    tentative: String,
    /// Index in `committed` where the current utterance's chunk finals
    /// begin. `speech_final` restates that utterance in full, so those
    /// entries are replaced rather than appended.
    utterance_start: usize,
    final_done_text: Option<String>,
    done: bool,
    error: Option<String>,
}

impl XaiGrokStream {
    pub fn connect(
        ws_base: &str,
        api_key: &SecretString,
        language: Option<&str>,
    ) -> Result<Self, String> {
        let url = streaming_url(ws_base, language);
        let key = api_key.expose();
        let auth = format!("Bearer {key}");
        let transport = TungsteniteTransport::connect(
            &url,
            &[("Authorization", &auth)],
            vec![key.to_owned()],
        )?;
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
            committed: Vec::new(),
            tentative: String::new(),
            utterance_start: 0,
            final_done_text: None,
            done: false,
            error: None,
        };
        let deadline = Instant::now() + CREATED_TIMEOUT;
        while !stream.created && !stream.done && Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match transport.recv_timeout(remaining)? {
                Some(msg) => stream.handle_incoming(msg)?,
                None => break,
            }
        }
        if !stream.created {
            transport.close();
            return Err(
                "xAI Grok STT did not send transcript.created before timeout".to_string(),
            );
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
                self.transport.send_binary(encode_pcm_s16le(&chunk))?;
            }
        }
        self.drain_incoming()
    }

    pub fn finalize(&mut self) -> Result<String, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        if self.created && !self.pcm_buffer.is_empty() {
            let rest = std::mem::take(&mut self.pcm_buffer);
            for chunk in rest.chunks(MAX_CHUNK_SAMPLES) {
                self.transport.send_binary(encode_pcm_s16le(chunk))?;
            }
        }
        if !self.done {
            self.transport
                .send_text(r#"{"type":"audio.done"}"#.to_string())?;
            let deadline = Instant::now() + FINALIZE_TIMEOUT;
            while !self.done && Instant::now() < deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                match self.transport.recv_timeout(remaining)? {
                    Some(msg) => self.handle_incoming(msg)?,
                    None => break,
                }
            }
        }
        self.transport.close();
        Ok(self.assembled_text())
    }

    pub fn partial(&self) -> Partial {
        Partial {
            stable: self.committed.join(" "),
            tentative: self.tentative.clone(),
        }
    }

    /// Replaces this utterance's chunk finals with the stitched
    /// `speech_final` text. Earlier completed utterances stay in place.
    fn commit_speech_final(&mut self, stitched: &str) {
        let stitched = stitched.trim();
        self.committed.truncate(self.utterance_start);
        if !stitched.is_empty() {
            self.committed.push(stitched.to_owned());
        }
        self.utterance_start = self.committed.len();
        self.tentative.clear();
    }

    fn assembled_text(&self) -> String {
        if let Some(done_text) = &self.final_done_text
            && !done_text.is_empty()
        {
            return done_text.clone();
        }
        join_transcript(&self.committed, &self.tentative)
    }

    fn drain_incoming(&mut self) -> Result<(), String> {
        while let Some(msg) = self.transport.try_recv()? {
            self.handle_incoming(msg)?;
            if self.done {
                break;
            }
        }
        Ok(())
    }

    fn handle_incoming(&mut self, msg: WsIncoming) -> Result<(), String> {
        match msg {
            WsIncoming::Closed => {
                self.done = true;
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
                        if let Some(text) = event.payload_text() {
                            if speech_final {
                                // Utterance final restates the complete
                                // stitched utterance, including every earlier
                                // chunk final from this turn. Appending it
                                // pasted every dictation twice.
                                self.commit_speech_final(text);
                            } else if is_final {
                                self.committed.push(text.to_owned());
                                self.tentative.clear();
                            } else {
                                self.tentative = text.to_owned();
                            }
                        } else if speech_final || is_final {
                            if speech_final {
                                self.utterance_start = self.committed.len();
                            }
                            self.tentative.clear();
                        }
                        Ok(())
                    }
                    "transcript.done" => {
                        if let Some(text) = event.payload_text() {
                            self.final_done_text = Some(text.to_owned());
                        }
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

impl Drop for XaiGrokStream {
    fn drop(&mut self) {
        if !self.done && self.created {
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
        c.timeout_global(Some(Duration::from_secs(45)))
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
        redact_secrets(
            &format!("xAI Grok STT response invalid: {error}"),
            &[key],
        )
    })?;
    Ok(parsed
        .text
        .or(parsed.transcript)
        .unwrap_or_default()
        .trim()
        .to_owned())
}

#[cfg(test)]
mod event_assembly_tests {
    use super::*;
    use crate::transcription::cloud::ws::{CloudWsTransport, WsIncoming};
    use std::collections::VecDeque;
    use std::time::Duration;

    struct ScriptedTransport {
        incoming: VecDeque<WsIncoming>,
    }

    impl CloudWsTransport for ScriptedTransport {
        fn send_binary(&mut self, _data: Vec<u8>) -> Result<(), String> {
            Ok(())
        }
        fn send_text(&mut self, _text: String) -> Result<(), String> {
            Ok(())
        }
        fn try_recv(&mut self) -> Result<Option<WsIncoming>, String> {
            Ok(self.incoming.pop_front())
        }
        fn recv_timeout(
            &mut self,
            _timeout: Duration,
        ) -> Result<Option<WsIncoming>, String> {
            Ok(self.incoming.pop_front())
        }
        fn close(&mut self) {}
    }

    fn stream_after(events: &[&str]) -> XaiGrokStream {
        let mut incoming = VecDeque::new();
        incoming.push_back(WsIncoming::Text(
            r#"{"type":"transcript.created"}"#.into(),
        ));
        for event in events {
            incoming.push_back(WsIncoming::Text((*event).into()));
        }
        let mut stream = XaiGrokStream::from_transport(
            Box::new(ScriptedTransport { incoming }),
            "test".into(),
        )
        .unwrap();
        stream.drain_incoming().unwrap();
        stream
    }

    #[test]
    fn speech_final_does_not_restate_a_chunk_final_twice() {
        // The live bug: xAI sends a ~3s chunk final, then an utterance
        // final that restates the same words. Appending both pasted
        // every dictation twice ("What the fuck? What the fuck?").
        let stream = stream_after(&[
            r#"{"type":"transcript.partial","text":"What the fuck?","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.partial","text":"What the fuck?","is_final":true,"speech_final":true}"#,
        ]);
        assert_eq!(stream.assembled_text(), "What the fuck?");
        assert_eq!(stream.partial().stable, "What the fuck?");
        assert!(stream.partial().tentative.is_empty());
    }

    #[test]
    fn speech_final_replaces_chunk_finals_with_the_stitched_utterance() {
        let stream = stream_after(&[
            r#"{"type":"transcript.partial","text":"Go on like smarty, RBX's YouTube channel.","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.partial","text":"Go on like smarty, RBX's YouTube channel. Find like some videos.","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.partial","text":"Go on like smarty, RBX's YouTube channel. Find like some videos. So like, try your best.","is_final":true,"speech_final":true}"#,
        ]);
        assert_eq!(
            stream.assembled_text(),
            "Go on like smarty, RBX's YouTube channel. Find like some videos. So like, try your best."
        );
    }

    #[test]
    fn successive_utterances_are_kept_once_each() {
        let stream = stream_after(&[
            r#"{"type":"transcript.partial","text":"Okay, let's test this.","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.partial","text":"Okay, let's test this.","is_final":true,"speech_final":true}"#,
            r#"{"type":"transcript.partial","text":"This is beautiful.","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.partial","text":"This is beautiful.","is_final":true,"speech_final":true}"#,
        ]);
        assert_eq!(
            stream.assembled_text(),
            "Okay, let's test this. This is beautiful."
        );
    }

    #[test]
    fn chunk_finals_alone_are_joined_when_speech_final_never_arrives() {
        let stream = stream_after(&[
            r#"{"type":"transcript.partial","text":"Hello","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.partial","text":"world","is_final":true,"speech_final":false}"#,
        ]);
        assert_eq!(stream.assembled_text(), "Hello world");
    }

    #[test]
    fn transcript_done_still_wins_when_present() {
        let mut stream = stream_after(&[
            r#"{"type":"transcript.partial","text":"Hello","is_final":true,"speech_final":false}"#,
            r#"{"type":"transcript.done","text":"Hello world."}"#,
        ]);
        assert_eq!(stream.assembled_text(), "Hello world.");
        assert_eq!(stream.finalize().unwrap(), "Hello world.");
    }
}
