use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tungstenite::Message;
use tungstenite::handshake::server::{ErrorResponse, Request, Response};

use super::secrets::{DirSecretStore, SecretStore, SecretString, set_test_secret_store};
use super::{CloudEndpoints, CloudProvider, CloudTranscriber, redact_secrets, require_api_key};
use crate::app_settings::AppSettings;
use crate::transcription::engine::{Source, TranscriptionEngine};
use crate::transcription::models::{TranscriptionModelId, TranscriptionSelection};

#[derive(Default)]
struct MemorySecretStore {
    keys: Mutex<HashMap<CloudProvider, SecretString>>,
}

impl MemorySecretStore {
    fn with_key(provider: CloudProvider, value: &str) -> Arc<Self> {
        let store = Arc::new(Self::default());
        store
            .keys
            .lock()
            .unwrap()
            .insert(provider, SecretString::new(value));
        store
    }
}

impl SecretStore for MemorySecretStore {
    fn get(&self, provider: CloudProvider) -> Result<Option<SecretString>, String> {
        Ok(self.keys.lock().unwrap().get(&provider).cloned())
    }

    fn set(&self, provider: CloudProvider, secret: &SecretString) -> Result<(), String> {
        self.keys.lock().unwrap().insert(provider, secret.clone());
        Ok(())
    }

    fn delete(&self, provider: CloudProvider) -> Result<(), String> {
        self.keys.lock().unwrap().remove(&provider);
        Ok(())
    }
}

struct ScopedTestStore;

impl ScopedTestStore {
    fn install(store: Arc<dyn SecretStore>) -> Self {
        set_test_secret_store(Some(store));
        Self
    }
}

impl Drop for ScopedTestStore {
    fn drop(&mut self) {
        set_test_secret_store(None);
    }
}

fn read_http_request(
    stream: &mut std::net::TcpStream,
) -> (String, String, HashMap<String, String>, Vec<u8>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    reader.read_line(&mut request_line).unwrap();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();

    let mut headers = HashMap::new();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_owned();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).unwrap();
    }
    (method, path, headers, body)
}

fn write_http_response(stream: &mut std::net::TcpStream, status: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).unwrap();
    stream.flush().unwrap();
}

#[test]
#[allow(clippy::result_large_err)] // tungstenite's handshake callback type
fn assemblyai_ws_streams_raw_pcm_and_handles_events() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fake_key = "aai_test_fake_secret_value_123";

    let captured_uri = Arc::new(Mutex::new(String::new()));
    let captured_auth = Arc::new(Mutex::new(String::new()));
    let binary_frame_sizes = Arc::new(Mutex::new(Vec::<usize>::new()));
    let saw_terminate = Arc::new(AtomicBool::new(false));

    let uri_slot = Arc::clone(&captured_uri);
    let auth_slot = Arc::clone(&captured_auth);
    let sizes_slot = Arc::clone(&binary_frame_sizes);
    let term_slot = Arc::clone(&saw_terminate);

    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let _ = stream.set_nodelay(true);
        let mut ws = tungstenite::accept_hdr(
            stream,
            |req: &Request, response: Response| -> Result<Response, ErrorResponse> {
                *uri_slot.lock().unwrap() = req.uri().to_string();
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                *auth_slot.lock().unwrap() = auth;
                Ok(response)
            },
        )
        .unwrap();

        ws.send(Message::Text(r#"{"type":"Begin","id":"sess-1"}"#.into()))
            .unwrap();

        let mut binary_seen = 0usize;
        while let Ok(msg) = ws.read() {
            match msg {
                Message::Binary(bytes) => {
                    // Verify raw PCM binary frames (never JSON or base64 text!).
                    sizes_slot.lock().unwrap().push(bytes.len());
                    binary_seen += 1;
                    if binary_seen == 1 {
                        ws.send(Message::Text(r#"{"type":"SpeechStarted"}"#.into()))
                            .unwrap();
                        ws.send(Message::Text(
                            r#"{"type":"Turn","transcript":"hello wor","end_of_turn":false}"#
                                .into(),
                        ))
                        .unwrap();
                    } else if binary_seen == 2 {
                        ws.send(Message::Text(
                            r#"{"type":"Turn","transcript":"Hello world.","end_of_turn":true}"#
                                .into(),
                        ))
                        .unwrap();
                    }
                }
                Message::Text(text) => {
                    let parsed: serde_json::Value = serde_json::from_str(text.as_str()).unwrap();
                    if parsed.get("type").and_then(|v| v.as_str()) == Some("Terminate") {
                        term_slot.store(true, Ordering::SeqCst);
                        ws.send(Message::Text(
                            r#"{"type":"Termination","audio_duration_seconds":0.2}"#.into(),
                        ))
                        .unwrap();
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });

    let _guard = ScopedTestStore::install(MemorySecretStore::with_key(
        CloudProvider::AssemblyAi,
        fake_key,
    ));
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::AssemblyAiStreaming,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        assemblyai_ws: format!("ws://{addr}/v3/ws"),
        ..Default::default()
    };
    let transcriber = CloudTranscriber::load_with_endpoints(&selection, endpoints).unwrap();
    let mut stream = transcriber.begin_stream().unwrap();

    // Feed 100 ms (1600 samples = 3200 bytes PCM s16le).
    stream.feed(&vec![0.1_f32; 1600]).unwrap();
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while stream.partial().tentative != "hello wor" && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(10));
        stream.feed(&[]).unwrap();
    }
    assert_eq!(stream.partial().tentative, "hello wor");

    stream.feed(&vec![0.2_f32; 1600]).unwrap();
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while stream.partial().stable != "Hello world." && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(10));
        stream.feed(&[]).unwrap();
    }

    let partial = stream.partial();
    assert_eq!(
        partial.stable,
        "Hello world.",
        "partial={partial:?}, sizes={:?}",
        binary_frame_sizes.lock().unwrap()
    );
    assert_eq!(partial.tentative, "");

    let final_text = stream.finalize().unwrap();
    assert_eq!(final_text, "Hello world.");
    server.join().unwrap();

    // Verify exact v3 URL query params & raw Authorization header (NO Bearer prefix!).
    let uri = captured_uri.lock().unwrap().clone();
    assert!(
        uri.contains("speech_model=assemblyai-stt-3-7-realtime"),
        "uri={uri}"
    );
    assert!(uri.contains("sample_rate=16000"), "uri={uri}");
    assert!(uri.contains("encoding=pcm_s16le"), "uri={uri}");
    assert_eq!(*captured_auth.lock().unwrap(), fake_key);
    assert!(saw_terminate.load(Ordering::SeqCst));
    let sizes = binary_frame_sizes.lock().unwrap().clone();
    assert_eq!(sizes, vec![3200, 3200]);
}

#[test]
#[allow(clippy::result_large_err)] // tungstenite's handshake callback type
fn xai_grok_ws_waits_for_transcript_created_before_sending_audio() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fake_key = "xai_test_fake_secret_value_456";

    let captured_uri = Arc::new(Mutex::new(String::new()));
    let captured_auth = Arc::new(Mutex::new(String::new()));
    let audio_before_created = Arc::new(AtomicBool::new(false));
    let saw_audio_done = Arc::new(AtomicBool::new(false));
    let binary_bytes_received = Arc::new(AtomicUsize::new(0));

    let uri_slot = Arc::clone(&captured_uri);
    let auth_slot = Arc::clone(&captured_auth);
    let early_audio_slot = Arc::clone(&audio_before_created);
    let done_slot = Arc::clone(&saw_audio_done);
    let bytes_slot = Arc::clone(&binary_bytes_received);

    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let _ = stream.set_nodelay(true);
        let mut ws = tungstenite::accept_hdr(
            stream,
            |req: &Request, response: Response| -> Result<Response, ErrorResponse> {
                *uri_slot.lock().unwrap() = req.uri().to_string();
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                *auth_slot.lock().unwrap() = auth;
                Ok(response)
            },
        )
        .unwrap();

        // Hold back `transcript.created` briefly and verify the client sends NO audio yet.
        ws.get_mut()
            .set_read_timeout(Some(Duration::from_millis(60)))
            .unwrap();
        if let Ok(Message::Binary(_)) = ws.read() {
            early_audio_slot.store(true, Ordering::SeqCst);
        }
        ws.get_mut().set_read_timeout(None).unwrap();

        ws.send(Message::Text(r#"{"type":"transcript.created"}"#.into()))
            .unwrap();

        let mut chunks = 0usize;
        while let Ok(msg) = ws.read() {
            match msg {
                Message::Binary(bytes) => {
                    bytes_slot.fetch_add(bytes.len(), Ordering::SeqCst);
                    chunks += 1;
                    if chunks == 1 {
                        ws.send(Message::Text(
                            r#"{"type":"transcript.partial","text":"testing grok","is_final":false,"speech_final":false}"#
                                .into(),
                        ))
                        .unwrap();
                    } else if chunks == 2 {
                        ws.send(Message::Text(
                            r#"{"type":"transcript.partial","text":"Testing Grok STT.","is_final":true,"speech_final":true}"#
                                .into(),
                        ))
                        .unwrap();
                    }
                }
                Message::Text(text) => {
                    let parsed: serde_json::Value = serde_json::from_str(text.as_str()).unwrap();
                    if parsed.get("type").and_then(|v| v.as_str()) == Some("audio.done") {
                        done_slot.store(true, Ordering::SeqCst);
                        ws.send(Message::Text(
                            r#"{"type":"transcript.done","text":"Testing Grok STT."}"#.into(),
                        ))
                        .unwrap();
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });

    let _guard = ScopedTestStore::install(MemorySecretStore::with_key(
        CloudProvider::XaiGrok,
        fake_key,
    ));
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::XaiGrokStt,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        xai_ws: format!("ws://{addr}/v1/stt"),
        ..Default::default()
    };
    let transcriber = CloudTranscriber::load_with_endpoints(&selection, endpoints).unwrap();
    let mut stream = transcriber.begin_stream().unwrap();

    stream.feed(&vec![0.15_f32; 1600]).unwrap();
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while stream.partial().tentative != "testing grok" && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(10));
        stream.feed(&[]).unwrap();
    }
    assert_eq!(stream.partial().tentative, "testing grok");

    stream.feed(&vec![0.25_f32; 1600]).unwrap();
    let final_text = stream.finalize().unwrap();
    assert_eq!(final_text, "Testing Grok STT.");
    server.join().unwrap();

    assert!(
        !audio_before_created.load(Ordering::SeqCst),
        "client sent audio before transcript.created"
    );
    assert!(saw_audio_done.load(Ordering::SeqCst));
    assert_eq!(binary_bytes_received.load(Ordering::SeqCst), 6400);

    let uri = captured_uri.lock().unwrap().clone();
    assert!(uri.contains("model=grok-voice-transcribe-2.0"), "uri={uri}");
    assert!(uri.contains("encoding=pcm"), "uri={uri}");
    assert!(uri.contains("sample_rate=16000"), "uri={uri}");
    assert!(uri.contains("interim_results=true"), "uri={uri}");
    assert_eq!(*captured_auth.lock().unwrap(), format!("Bearer {fake_key}"));
}

#[test]
fn assemblyai_rest_batch_fallback_uploads_and_polls() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fake_key = "aai_batch_fake_key_789";

    let server = thread::spawn(move || {
        // 1. POST /v2/upload
        let (mut s1, _) = listener.accept().unwrap();
        let (method, path, headers, body) = read_http_request(&mut s1);
        assert_eq!(method, "POST");
        assert_eq!(path, "/v2/upload");
        assert_eq!(
            headers.get("authorization").map(String::as_str),
            Some(fake_key)
        );
        assert!(body.starts_with(b"RIFF"), "expected WAV upload");
        write_http_response(
            &mut s1,
            "200 OK",
            r#"{"upload_url":"https://cdn.example/audio.wav"}"#,
        );

        // 2. POST /v2/transcript
        let (mut s2, _) = listener.accept().unwrap();
        let (method, path, headers, body) = read_http_request(&mut s2);
        assert_eq!(method, "POST");
        assert_eq!(path, "/v2/transcript");
        assert_eq!(
            headers.get("authorization").map(String::as_str),
            Some(fake_key)
        );
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["audio_url"], "https://cdn.example/audio.wav");
        assert_eq!(json["speech_models"][0], "assemblyai-stt-3-7");
        assert_eq!(json["language_code"], "en");
        write_http_response(&mut s2, "200 OK", r#"{"id":"tr-42","status":"queued"}"#);

        // 3. GET /v2/transcript/tr-42 -> completed
        let (mut s3, _) = listener.accept().unwrap();
        let (method, path, headers, _) = read_http_request(&mut s3);
        assert_eq!(method, "GET");
        assert_eq!(path, "/v2/transcript/tr-42");
        assert_eq!(
            headers.get("authorization").map(String::as_str),
            Some(fake_key)
        );
        write_http_response(
            &mut s3,
            "200 OK",
            r#"{"id":"tr-42","status":"completed","text":"Batch fallback succeeded."}"#,
        );
    });

    let _guard = ScopedTestStore::install(MemorySecretStore::with_key(
        CloudProvider::AssemblyAi,
        fake_key,
    ));
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::AssemblyAiStreaming,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        assemblyai_rest: format!("http://{addr}/v2"),
        ..Default::default()
    };
    let mut transcriber = CloudTranscriber::load_with_endpoints(&selection, endpoints).unwrap();
    let text = transcriber.transcribe(&vec![0.05_f32; 1600]).unwrap();
    assert_eq!(text, "Batch fallback succeeded.");
    server.join().unwrap();
}

#[test]
fn xai_grok_rest_batch_fallback_posts_multipart() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fake_key = "xai_batch_fake_key_999";

    let server = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let (method, path, headers, body) = read_http_request(&mut s);
        assert_eq!(method, "POST");
        assert_eq!(path, "/v1/stt");
        assert_eq!(
            headers.get("authorization").map(String::as_str),
            Some(format!("Bearer {fake_key}").as_str())
        );
        let ct = headers.get("content-type").cloned().unwrap_or_default();
        assert!(ct.starts_with("multipart/form-data; boundary="), "ct={ct}");
        let body_lossy = String::from_utf8_lossy(&body);
        assert!(body_lossy.contains("grok-voice-transcribe-2.0"));
        assert!(body_lossy.contains("filename=\"audio.wav\""));
        assert!(body.windows(4).any(|w| w == b"RIFF"));
        write_http_response(&mut s, "200 OK", r#"{"text":"Grok batch transcript."}"#);
    });

    let _guard = ScopedTestStore::install(MemorySecretStore::with_key(
        CloudProvider::XaiGrok,
        fake_key,
    ));
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::XaiGrokStt,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        xai_rest: format!("http://{addr}/v1/stt"),
        ..Default::default()
    };
    let mut transcriber = CloudTranscriber::load_with_endpoints(&selection, endpoints).unwrap();
    let text = transcriber.transcribe(&vec![0.05_f32; 1600]).unwrap();
    assert_eq!(text, "Grok batch transcript.");
    server.join().unwrap();
}

#[test]
fn missing_api_key_fails_cleanly_without_opening_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();

    let _guard = ScopedTestStore::install(Arc::new(MemorySecretStore::default()));

    for (provider, model) in [
        (
            CloudProvider::AssemblyAi,
            TranscriptionModelId::AssemblyAiStreaming,
        ),
        (CloudProvider::XaiGrok, TranscriptionModelId::XaiGrokStt),
    ] {
        let err = require_api_key(provider).unwrap_err();
        assert!(
            err.contains(provider.display_name()) && err.contains("API key"),
            "unexpected error: {err}"
        );
        let selection = TranscriptionSelection {
            model,
            language: "en".into(),
        };
        let endpoints = CloudEndpoints {
            assemblyai_ws: format!("ws://{addr}/v3/ws"),
            xai_ws: format!("ws://{addr}/v1/stt"),
            ..Default::default()
        };
        let load_err = CloudTranscriber::load_with_endpoints(&selection, endpoints)
            .err()
            .expect("loading cloud model without API key must fail");
        assert!(load_err.to_string().contains("API key"));
    }

    // Confirm zero TCP connections were attempted against the mock listener.
    assert!(
        listener.accept().is_err(),
        "must not attempt a network connection when API key is missing"
    );
}

#[test]
fn secret_store_permissions_and_settings_json_never_contain_raw_keys() {
    let dir = std::env::temp_dir().join(format!(
        "hex-cloud-secret-test-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let store = DirSecretStore::new(dir.clone());
    let fake_aai = "aai_super_secret_do_not_serialize";
    let fake_xai = "xai_super_secret_do_not_serialize";

    store
        .set(CloudProvider::AssemblyAi, &SecretString::new(fake_aai))
        .unwrap();
    store
        .set(CloudProvider::XaiGrok, &SecretString::new(fake_xai))
        .unwrap();

    assert_eq!(
        store
            .get(CloudProvider::AssemblyAi)
            .unwrap()
            .unwrap()
            .expose(),
        fake_aai
    );
    assert_eq!(
        store.get(CloudProvider::XaiGrok).unwrap().unwrap().expose(),
        fake_xai
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for provider in CloudProvider::ALL {
            let mode = std::fs::metadata(store.path_for(provider))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "secret file must be owner-only 0600");
        }
    }

    // AppSettings JSON must only ever store booleans, NEVER raw keys.
    let mut settings = AppSettings::default();
    settings.cloud_stt.assemblyai_has_key = true;
    settings.cloud_stt.xai_grok_has_key = true;
    let json = serde_json::to_string(&settings).unwrap();
    assert!(!json.contains(fake_aai));
    assert!(!json.contains(fake_xai));
    assert!(json.contains("assemblyai_has_key"));
    assert!(json.contains("xai_grok_has_key"));

    store.delete(CloudProvider::AssemblyAi).unwrap();
    assert!(!store.has_key(CloudProvider::AssemblyAi));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn secrets_and_auth_headers_are_redacted_everywhere() {
    let key = "sk_fake_never_log_me_98765";
    let secret = SecretString::new(key);
    assert_eq!(format!("{secret}"), "[REDACTED]");
    assert_eq!(format!("{secret:?}"), "[REDACTED]");

    let raw = format!(
        "request failed: Authorization: Bearer {key}\r\nurl=wss://api.example/v1/stt?token={key}&api_key={key}&encoding=pcm raw={key}"
    );
    let redacted = redact_secrets(&raw, &[key]);
    assert!(!redacted.contains(key), "leaked secret: {redacted}");
    assert!(redacted.contains("Authorization: [REDACTED]"));
    assert!(redacted.contains("token=[REDACTED]"));
    assert!(redacted.contains("api_key=[REDACTED]"));
    assert!(redacted.contains("encoding=pcm"));
}

#[test]
fn server_error_event_redacts_secret_in_returned_error() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fake_key = "aai_leak_check_secret_000";

    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut ws = tungstenite::accept(stream).unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"type":"Error","error":"rejected Authorization: {fake_key} token={fake_key}"}}"#
            )
            .into(),
        ))
        .unwrap();
    });

    let _guard = ScopedTestStore::install(MemorySecretStore::with_key(
        CloudProvider::AssemblyAi,
        fake_key,
    ));
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::AssemblyAiStreaming,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        assemblyai_ws: format!("ws://{addr}/v3/ws"),
        ..Default::default()
    };
    let transcriber = CloudTranscriber::load_with_endpoints(&selection, endpoints).unwrap();
    let err = transcriber.begin_stream().err().expect("expected error");
    server.join().unwrap();

    assert!(!err.contains(fake_key), "error leaked API key: {err}");
    assert!(
        err.contains("[REDACTED]"),
        "expected redaction marker: {err}"
    );
}

#[test]
fn transcription_engine_streams_grok_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let fake_key = "xai_engine_e2e_fake_key";

    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut ws = tungstenite::accept(stream).unwrap();
        ws.send(Message::Text(r#"{"type":"transcript.created"}"#.into()))
            .unwrap();
        while let Ok(msg) = ws.read() {
            match msg {
                Message::Binary(_) => {
                    ws.send(Message::Text(
                        r#"{"type":"transcript.partial","text":"engine live","is_final":false}"#
                            .into(),
                    ))
                    .unwrap();
                }
                Message::Text(t) if t.as_str().contains("audio.done") => {
                    ws.send(Message::Text(
                        r#"{"type":"transcript.done","text":"Engine live stream works."}"#.into(),
                    ))
                    .unwrap();
                    break;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });

    let store = MemorySecretStore::with_key(CloudProvider::XaiGrok, fake_key);
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::XaiGrokStt,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        xai_ws: format!("ws://{addr}/v1/stt"),
        ..Default::default()
    };
    assert_live_transcription(selection, endpoints, store);
    server.join().unwrap();
}

#[test]
fn transcription_engine_streams_assemblyai_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut ws = tungstenite::accept(stream).unwrap();
        ws.send(Message::Text(r#"{"type":"Begin","id":"test"}"#.into()))
            .unwrap();
        while let Ok(msg) = ws.read() {
            match msg {
                Message::Binary(_) => {
                    ws.send(Message::Text(r#"{"type":"Turn","transcript":"engine live","turn_order":0,"end_of_turn":false}"#.into())).unwrap();
                }
                Message::Text(t) if t.as_str().contains("Terminate") => {
                    for event in [
                        r#"{"type":"Turn","transcript":"engine live stream works","turn_order":0,"end_of_turn":true}"#,
                        r#"{"type":"Turn","transcript":"Engine live stream works.","turn_order":0,"end_of_turn":true,"turn_is_formatted":true}"#,
                        r#"{"type":"Termination","audio_duration_seconds":0.1}"#,
                    ] {
                        ws.send(Message::Text(event.into())).unwrap();
                    }
                    break;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });
    let store = MemorySecretStore::with_key(CloudProvider::AssemblyAi, "assembly_engine_fake");
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::AssemblyAiStreaming,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        assemblyai_ws: format!("ws://{addr}/v3/ws"),
        ..Default::default()
    };
    assert_live_transcription(selection, endpoints, store);
    server.join().unwrap();
}

fn assert_live_transcription(
    selection: TranscriptionSelection,
    endpoints: CloudEndpoints,
    store: Arc<MemorySecretStore>,
) {
    let cloud = CloudTranscriber::load_for_test(&selection, endpoints, store).unwrap();
    #[cfg(target_os = "macos")]
    let local = crate::transcription::WarmTranscriber::serving(
        crate::transcription::Transcriber::Cloud(cloud),
    );
    #[cfg(not(target_os = "macos"))]
    let local = crate::transcription::local_transcriber::LocalTranscriber::from_cloud(cloud);
    let engine = TranscriptionEngine::start(local).unwrap().with_live_text();

    assert!(engine.streams());
    assert_eq!(engine.held_selection().as_ref(), Some(&selection));
    assert!(engine.begin_pause_chunks().is_none());
    let mut live = engine.begin().expect("cloud engine must open live stream");
    live.feed(&vec![0.1_f32; 1600]);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_partial = false;
    while Instant::now() < deadline {
        if let Some(p) = live.take_partial()
            && p.tentative == "engine live"
        {
            saw_partial = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(saw_partial, "expected live partial from cloud engine");

    let pending = engine
        .finish_with(
            Some(live),
            vec![0.1_f32; 1600],
            Box::new(|_, _| Err("unexpected second transcription".into())),
        )
        .unwrap();
    let outcome = pending.wait().unwrap();
    assert_eq!(outcome.source, Source::Stream);
    assert_eq!(outcome.model, Some(selection.model));
    assert_eq!(outcome.text, "Engine live stream works.");
}

#[cfg(target_os = "macos")]
#[test]
fn send_phrase_stops_assemblyai_with_the_live_text_lab_off() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut ws = tungstenite::accept(stream).unwrap();
        ws.send(Message::Text(r#"{"type":"Begin","id":"test"}"#.into()))
            .unwrap();
        while let Ok(msg) = ws.read() {
            match msg {
                Message::Binary(_) => {
                    ws.send(Message::Text(r#"{"type":"Turn","transcript":"Plan a trip. Send the prompt.","turn_order":0,"end_of_turn":true}"#.into())).unwrap();
                }
                Message::Text(t) if t.as_str().contains("Terminate") => {
                    for event in [
                        r#"{"type":"Turn","transcript":"Plan a trip. Send the prompt.","turn_order":0,"end_of_turn":true,"turn_is_formatted":true}"#,
                        r#"{"type":"Termination","audio_duration_seconds":0.1}"#,
                    ] {
                        ws.send(Message::Text(event.into())).unwrap();
                    }
                    break;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });
    let store = MemorySecretStore::with_key(CloudProvider::AssemblyAi, "assembly_engine_fake");
    let selection = TranscriptionSelection {
        model: TranscriptionModelId::AssemblyAiStreaming,
        language: "en".into(),
    };
    let endpoints = CloudEndpoints {
        assemblyai_ws: format!("ws://{addr}/v3/ws"),
        ..Default::default()
    };
    let labs = crate::app_settings::LabsSettings {
        send_phrase: true,
        ..Default::default()
    };
    crate::labs::apply(&labs);
    assert!(!crate::labs::live_text());
    let cloud = CloudTranscriber::load_for_test(&selection, endpoints, store).unwrap();
    let local = crate::transcription::WarmTranscriber::serving(
        crate::transcription::Transcriber::Cloud(cloud),
    );
    let engine = TranscriptionEngine::start(local).unwrap();
    let mut live = engine.begin().unwrap();
    let mut detector = crate::dictation::stop_phrase::Detector::new();
    live.feed(&vec![0.1_f32; 1600]);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(p) = live.take_partial()
            && detector.observe_send(&p.stable, &p.tentative, &crate::labs::send_phrase_text())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the command should finish the live stream"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let pending = engine
        .finish_with(
            Some(live),
            vec![0.1_f32; 1600],
            Box::new(|_, _| Err("unexpected second transcription".into())),
        )
        .unwrap();
    let mut text = pending.wait().unwrap().text;
    let mut gate = crate::dictation::yolo_mode::SendGate::open_at(Instant::now());
    gate.strip_send_phrase(&mut text, &labs.send_phrase_text);
    assert!(gate.spoken());
    assert_eq!(text, "Plan a trip.");
    server.join().unwrap();
    crate::labs::apply(&Default::default());
}

#[test]
fn websocket_connect_gives_up_on_a_server_that_never_answers() {
    // A captive portal or stalled proxy: TCP connects, the upgrade never
    // answers. The connect runs on the engine thread, so it must end.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let holder = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        thread::sleep(Duration::from_millis(1500));
        drop(socket);
    });
    let started = Instant::now();
    let result = super::ws::TungsteniteTransport::connect_within(
        &format!("ws://{addr}/v1/stt"),
        &[("Authorization", "Bearer sk-stalled-secret")],
        vec!["sk-stalled-secret".into()],
        Duration::from_millis(300),
    );
    let error = result.err().expect("a silent server fails the connect");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "connect took {:?}",
        started.elapsed()
    );
    assert!(error.contains("timed out"), "{error}");
    assert!(!error.contains("sk-stalled-secret"), "{error}");
    holder.join().unwrap();
}

#[test]
fn websocket_close_frame_reason_reaches_the_stream_error() {
    use super::ws::{CloudWsTransport, WsIncoming};
    use tungstenite::protocol::CloseFrame;
    use tungstenite::protocol::frame::coding::CloseCode;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut ws = tungstenite::accept(socket).unwrap();
        ws.close(Some(CloseFrame {
            code: CloseCode::from(3005),
            reason: "Session expired: key sk-close-secret".into(),
        }))
        .unwrap();
        // Let the close handshake finish.
        let _ = ws.read();
    });
    let mut transport = super::ws::TungsteniteTransport::connect_within(
        &format!("ws://{addr}/v3/ws"),
        &[],
        vec!["sk-close-secret".into()],
        Duration::from_secs(2),
    )
    .unwrap();
    let message = transport.recv_timeout(Duration::from_secs(2)).unwrap();
    let Some(WsIncoming::Closed(Some(detail))) = message else {
        panic!("expected an abnormal close, got {message:?}");
    };
    assert!(detail.contains("3005"), "{detail}");
    assert!(detail.contains("Session expired"), "{detail}");
    assert!(!detail.contains("sk-close-secret"), "{detail}");
    drop(transport);
    server.join().unwrap();
}

#[test]
fn websocket_normal_close_carries_no_error() {
    use super::ws::{CloudWsTransport, WsIncoming};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut ws = tungstenite::accept(socket).unwrap();
        ws.close(None).unwrap();
        let _ = ws.read();
    });
    let mut transport = super::ws::TungsteniteTransport::connect_within(
        &format!("ws://{addr}/v3/ws"),
        &[],
        Vec::new(),
        Duration::from_secs(2),
    )
    .unwrap();
    let message = transport.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(message, Some(WsIncoming::Closed(None)));
    drop(transport);
    server.join().unwrap();
}
