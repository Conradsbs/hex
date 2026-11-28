//! Cloud speech-to-text providers (AssemblyAI Streaming v3 and xAI Grok STT)
//! selectable alongside Hex's local GGUF models.
//!
//! - Streaming WebSocket is preferred while dictating so live partials appear
//!   as you speak, integrating directly with [`crate::transcription::engine::StreamFeed`]
//!   and [`crate::transcription::stream::Live`].
//! - Batch REST fallback runs when transcribing an offline clip or if a live
//!   stream drops.
//! - API keys live in macOS Keychain (or 0600 private files on Linux/Windows),
//!   never in `settings.json`, and are redacted from every error string.

pub mod assemblyai;
pub mod secrets;
pub mod ws;
pub mod xai;

use std::io::Cursor;
use std::time::Duration;

use color_eyre::eyre::{Result, eyre};
use serde::{Deserialize, Serialize};

use crate::transcription::SpeechBackend;
use crate::transcription::engine::Partial;
use crate::transcription::models::{TranscriptionModelId, TranscriptionSelection};
use crate::transcription::transcript::{TimestampLevel, Transcript};

#[cfg(test)]
pub use secrets::SecretStore;
pub use secrets::{SecretString, delete_api_key, get_api_key, has_api_key, set_api_key};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloudProvider {
    AssemblyAi,
    XaiGrok,
}

impl CloudProvider {
    #[cfg(test)]
    pub const ALL: [Self; 2] = [Self::AssemblyAi, Self::XaiGrok];

    #[allow(dead_code)]
    pub const fn model_id(self) -> TranscriptionModelId {
        match self {
            Self::AssemblyAi => TranscriptionModelId::AssemblyAiStreaming,
            Self::XaiGrok => TranscriptionModelId::XaiGrokStt,
        }
    }

    pub const fn from_model(id: TranscriptionModelId) -> Option<Self> {
        match id {
            TranscriptionModelId::AssemblyAiStreaming => Some(Self::AssemblyAi),
            TranscriptionModelId::XaiGrokStt => Some(Self::XaiGrok),
            _ => None,
        }
    }

    pub const fn display_name(self) -> &'static str {
        match self {
            Self::AssemblyAi => "AssemblyAI",
            Self::XaiGrok => "xAI Grok",
        }
    }

    pub const fn keychain_account(self) -> &'static str {
        match self {
            Self::AssemblyAi => "assemblyai",
            Self::XaiGrok => "xai_grok",
        }
    }

    pub fn missing_key_error(self) -> String {
        format!(
            "{} API key is required. Add your API key in Settings › General before using this model.",
            self.display_name()
        )
    }
}

/// Configurable endpoints for each cloud provider (defaults to production URLs;
/// tests override them to point at local mock WebSocket and HTTP servers).
#[derive(Clone, Debug)]
pub struct CloudEndpoints {
    pub assemblyai_ws: String,
    pub assemblyai_rest: String,
    pub xai_ws: String,
    pub xai_rest: String,
}

impl Default for CloudEndpoints {
    fn default() -> Self {
        Self {
            assemblyai_ws: assemblyai::DEFAULT_WS_BASE.to_owned(),
            assemblyai_rest: assemblyai::DEFAULT_REST_BASE.to_owned(),
            xai_ws: xai::DEFAULT_WS_BASE.to_owned(),
            xai_rest: xai::DEFAULT_REST_URL.to_owned(),
        }
    }
}

/// Loaded cloud provider selection. Holds no heavy weights and validates that
/// a non-empty API key is stored before starting any session (preventing 401
/// retry loops).
pub struct CloudTranscriber {
    provider: CloudProvider,
    selection: TranscriptionSelection,
    endpoints: CloudEndpoints,
    backend: SpeechBackend,
    #[cfg(test)]
    store: Option<std::sync::Arc<dyn SecretStore>>,
}

impl CloudTranscriber {
    pub fn load(selection: &TranscriptionSelection) -> Result<Self> {
        Self::load_with_endpoints(selection, CloudEndpoints::default())
    }

    pub fn load_with_endpoints(
        selection: &TranscriptionSelection,
        endpoints: CloudEndpoints,
    ) -> Result<Self> {
        let provider = CloudProvider::from_model(selection.model).ok_or_else(|| {
            eyre!(
                "{} is not a cloud transcription model",
                selection.model.as_str()
            )
        })?;
        // Fail fast before opening any network connection if no key is stored.
        let _ = require_api_key(provider).map_err(|e| eyre!(e))?;
        let backend = SpeechBackend {
            kind: "cloud".to_owned(),
            device: provider.display_name().to_owned(),
            crash_fallback: false,
        };
        Ok(Self {
            provider,
            selection: selection.clone(),
            endpoints,
            backend,
            #[cfg(test)]
            store: None,
        })
    }

    #[cfg(test)]
    pub fn load_for_test(
        selection: &TranscriptionSelection,
        endpoints: CloudEndpoints,
        store: std::sync::Arc<dyn SecretStore>,
    ) -> Result<Self> {
        let provider = CloudProvider::from_model(selection.model).ok_or_else(|| {
            eyre!(
                "{} is not a cloud transcription model",
                selection.model.as_str()
            )
        })?;
        let _ = require_api_key_from(provider, store.as_ref()).map_err(|e| eyre!(e))?;
        let backend = SpeechBackend {
            kind: "cloud".to_owned(),
            device: provider.display_name().to_owned(),
            crash_fallback: false,
        };
        Ok(Self {
            provider,
            selection: selection.clone(),
            endpoints,
            backend,
            store: Some(store),
        })
    }

    fn resolve_key(&self) -> Result<SecretString, String> {
        #[cfg(test)]
        if let Some(store) = &self.store {
            return require_api_key_from(self.provider, store.as_ref());
        }
        require_api_key(self.provider)
    }

    pub fn provider(&self) -> CloudProvider {
        self.provider
    }

    pub fn selection(&self) -> &TranscriptionSelection {
        &self.selection
    }

    #[allow(dead_code)]
    pub fn model_id(&self) -> TranscriptionModelId {
        self.selection.model
    }

    #[allow(dead_code)]
    pub fn matches_selection(&self, selection: &TranscriptionSelection) -> bool {
        self.selection == *selection
    }

    pub fn backend(&self) -> &SpeechBackend {
        &self.backend
    }

    pub fn timestamps(&self) -> TimestampLevel {
        TimestampLevel::None
    }

    /// Opens a live streaming WebSocket session for dictation. Checks that an
    /// API key is stored before attempting any handshake.
    pub fn begin_stream(&self) -> Result<CloudStream, String> {
        let key = self.resolve_key()?;
        let lang = (!self.selection.language.is_empty() && self.selection.language != "auto")
            .then_some(self.selection.language.as_str());
        match self.provider {
            CloudProvider::AssemblyAi => {
                let stream =
                    assemblyai::AssemblyAiStream::connect(&self.endpoints.assemblyai_ws, &key)?;
                Ok(CloudStream::AssemblyAi(stream))
            }
            CloudProvider::XaiGrok => {
                let stream = xai::XaiGrokStream::connect(&self.endpoints.xai_ws, &key, lang)?;
                Ok(CloudStream::XaiGrok(stream))
            }
        }
    }

    /// Transcribes a complete 16 kHz mono clip via the provider's REST batch
    /// endpoint (used for offline fallback, meetings, and `/transcribe`).
    pub fn transcribe(&mut self, samples: &[f32]) -> Result<String> {
        let key = self.resolve_key().map_err(|e| eyre!(e))?;
        let lang = (!self.selection.language.is_empty() && self.selection.language != "auto")
            .then_some(self.selection.language.as_str());
        match self.provider {
            CloudProvider::AssemblyAi => {
                assemblyai::transcribe_batch(&self.endpoints.assemblyai_rest, &key, samples, lang)
                    .map_err(|e| eyre!(e))
            }
            CloudProvider::XaiGrok => {
                xai::transcribe_batch(&self.endpoints.xai_rest, &key, samples, lang)
                    .map_err(|e| eyre!(e))
            }
        }
    }

    pub fn transcribe_timed(&mut self, samples: &[f32]) -> Result<Transcript> {
        let text = self.transcribe(samples)?;
        Ok(Transcript {
            text,
            segments: Vec::new(),
            words: Vec::new(),
        })
    }
}

/// Active cloud streaming session (AssemblyAI v3 or xAI Grok STT).
pub enum CloudStream {
    AssemblyAi(assemblyai::AssemblyAiStream),
    XaiGrok(xai::XaiGrokStream),
}

impl CloudStream {
    pub fn feed(&mut self, samples: &[f32]) -> Result<(), String> {
        match self {
            Self::AssemblyAi(s) => s.feed(samples),
            Self::XaiGrok(s) => s.feed(samples),
        }
    }

    pub fn finalize(&mut self) -> Result<String, String> {
        match self {
            Self::AssemblyAi(s) => s.finalize(),
            Self::XaiGrok(s) => s.finalize(),
        }
    }

    pub fn partial(&self) -> Partial {
        match self {
            Self::AssemblyAi(s) => s.partial(),
            Self::XaiGrok(s) => s.partial(),
        }
    }
}

/// Retrieves the stored API key for `provider`, returning a clear user-facing
/// error if missing so callers never open a session that would 401-loop.
pub fn require_api_key(provider: CloudProvider) -> Result<SecretString, String> {
    match get_api_key(provider)? {
        Some(secret) if !secret.is_empty() => Ok(secret),
        _ => Err(provider.missing_key_error()),
    }
}

#[cfg(test)]
pub fn require_api_key_from(
    provider: CloudProvider,
    store: &dyn SecretStore,
) -> Result<SecretString, String> {
    match store.get(provider)? {
        Some(secret) if !secret.is_empty() => Ok(secret),
        _ => Err(provider.missing_key_error()),
    }
}

/// How long one batch request may take for a clip of `samples` (16 kHz): the
/// base for a short dictation, plus a second per second of audio, which
/// allows for uploading the 32 KB/s WAV at well under 1 Mbit/s and for the
/// provider's processing. A fixed bound failed every long clip (a meeting
/// import, a long dictation's fallback) on an ordinary connection.
pub(crate) fn batch_timeout(base: Duration, samples: usize) -> Duration {
    base + Duration::from_secs((samples / 16_000) as u64)
}

/// Converts normalized `[-1.0, 1.0]` f32 samples into signed 16-bit
/// little-endian PCM bytes (`pcm_s16le`).
pub fn encode_pcm_s16le(samples: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(samples.len() * 2);
    for &sample in samples {
        let clamped = if sample.is_finite() {
            sample.clamp(-1.0, 1.0)
        } else {
            0.0
        };
        let quantized = (clamped * 32_767.0).round() as i16;
        out.extend_from_slice(&quantized.to_le_bytes());
    }
    out
}

/// Encodes 16 kHz mono f32 audio into a standard 16-bit PCM WAV byte buffer.
pub fn encode_wav_16k_mono(samples: &[f32]) -> Result<Vec<u8>, String> {
    let spec = hound::WavSpec {
        channels: 1,
        sample_rate: 16_000,
        bits_per_sample: 16,
        sample_format: hound::SampleFormat::Int,
    };
    let mut cursor = Cursor::new(Vec::with_capacity(44 + samples.len() * 2));
    {
        let mut writer = hound::WavWriter::new(&mut cursor, spec)
            .map_err(|e| format!("WAV encode failed: {e}"))?;
        for &sample in samples {
            let clamped = if sample.is_finite() {
                sample.clamp(-1.0, 1.0)
            } else {
                0.0
            };
            let q = (clamped * 32_767.0).round() as i16;
            writer
                .write_sample(q)
                .map_err(|e| format!("WAV write failed: {e}"))?;
        }
        writer
            .finalize()
            .map_err(|e| format!("WAV finalize failed: {e}"))?;
    }
    Ok(cursor.into_inner())
}

pub(crate) fn join_transcript(committed: &[String], tentative: &str) -> String {
    let mut parts: Vec<&str> = committed
        .iter()
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .collect();
    let t = tentative.trim();
    if !t.is_empty() {
        parts.push(t);
    }
    parts.join(" ")
}

/// `text` lowercased into its words, punctuation dropped: what two renderings
/// of the same speech share ("Hello, world." and "hello world").
pub(crate) fn normalized_words(text: &str) -> Vec<String> {
    text.split_whitespace()
        .map(|word| {
            word.chars()
                .filter(|c| c.is_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect::<String>()
        })
        .filter(|word| !word.is_empty())
        .collect()
}

/// Whether `whole` begins with every word of `head`, ignoring case and
/// punctuation. An empty `head` is a prefix of anything.
pub(crate) fn starts_with_words(whole: &[String], head: &[String]) -> bool {
    whole.len() >= head.len() && whole[..head.len()] == *head
}

/// Whether `whole` ends with every word of `tail`.
pub(crate) fn ends_with_words(whole: &[String], tail: &[String]) -> bool {
    whole.len() >= tail.len() && whole[whole.len() - tail.len()..] == *tail
}

/// Whether the words of `needle` appear contiguously in `haystack`.
pub(crate) fn contains_words(haystack: &[String], needle: &[String]) -> bool {
    needle.is_empty()
        || haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

/// Strips known secret values, `Authorization` header values, and `token=` /
/// `api_key=` query parameters from error and log text.
pub fn redact_secrets(input: &str, secrets: &[&str]) -> String {
    let mut out = input.to_owned();
    for secret in secrets {
        let trimmed = secret.trim();
        if !trimmed.is_empty() {
            out = out.replace(trimmed, "[REDACTED]");
        }
    }
    out = redact_auth_headers(&out);
    redact_query_tokens(&out)
}

fn redact_auth_headers(input: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < input.len() {
        if let Some(rel) = lower[i..].find("authorization:") {
            let start = i + rel;
            out.push_str(&input[i..start]);
            out.push_str("Authorization: [REDACTED]");
            let after_label = start + "authorization:".len();
            let rest = &input[after_label..];
            let end_offset = rest
                .find(['\r', '\n', '"', '\'', ',', ';'])
                .unwrap_or(rest.len());
            i = after_label + end_offset;
        } else {
            out.push_str(&input[i..]);
            break;
        }
    }
    out
}

fn redact_query_tokens(input: &str) -> String {
    let mut out = input.to_owned();
    for param in ["token=", "api_key=", "apikey=", "key="] {
        let mut rebuilt = String::with_capacity(out.len());
        let lower = out.to_ascii_lowercase();
        let mut i = 0;
        while i < out.len() {
            if let Some(rel) = lower[i..].find(param) {
                let start = i + rel;
                let prev = if start > 0 {
                    out.as_bytes()[start - 1]
                } else {
                    b'?'
                };
                if matches!(prev, b'?' | b'&' | b' ' | b'"' | b'\'') {
                    rebuilt.push_str(&out[i..start + param.len()]);
                    rebuilt.push_str("[REDACTED]");
                    let after = start + param.len();
                    let rest = &out[after..];
                    let end = rest
                        .find(['&', ' ', '\r', '\n', '"', '\'', ')'])
                        .unwrap_or(rest.len());
                    i = after + end;
                } else {
                    rebuilt.push_str(&out[i..start + param.len()]);
                    i = start + param.len();
                }
            } else {
                rebuilt.push_str(&out[i..]);
                break;
            }
        }
        out = rebuilt;
    }
    out
}

#[cfg(test)]
mod event_tests;
#[cfg(test)]
mod tests;
