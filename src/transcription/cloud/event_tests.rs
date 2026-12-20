//! Event-merging tests for both streaming providers, driven by a scripted
//! transport replaying event shapes from the providers' documented message
//! sequences (extra fields such as `words`, `start`, `duration`, `utterance`
//! included, as the servers send them).
//!
//! Each test names the live failure it guards: text pasted twice, text
//! dropped, or a truncated stream reported as a success (which skips the
//! whole-clip batch fallback).

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::assemblyai::AssemblyAiStream;
use super::ws::{CloudWsTransport, WsIncoming};
use super::xai::XaiGrokStream;

/// Replays `before` as the stream runs; `after_end` arrives only once the
/// client sent its end message (`audio.done` / `Terminate`), as a real
/// server's final events do.
struct Scripted {
    before: VecDeque<WsIncoming>,
    after_end: VecDeque<WsIncoming>,
    sent_text: Arc<Mutex<Vec<String>>>,
}

impl CloudWsTransport for Scripted {
    fn send_binary(&mut self, _data: Vec<u8>) -> Result<(), String> {
        Ok(())
    }
    fn send_text(&mut self, text: String) -> Result<(), String> {
        if text.contains("audio.done") || text.contains("Terminate") {
            self.before.append(&mut self.after_end);
        }
        self.sent_text.lock().unwrap().push(text);
        Ok(())
    }
    fn try_recv(&mut self) -> Result<Option<WsIncoming>, String> {
        Ok(self.before.pop_front())
    }
    fn recv_timeout(&mut self, _timeout: Duration) -> Result<Option<WsIncoming>, String> {
        Ok(self.before.pop_front())
    }
    fn close(&mut self) {}
}

fn text(json: &str) -> WsIncoming {
    WsIncoming::Text(json.to_owned())
}

fn closed(detail: Option<&str>) -> WsIncoming {
    WsIncoming::Closed(detail.map(str::to_owned))
}

fn scripted(before: Vec<WsIncoming>, after_end: Vec<WsIncoming>) -> Box<Scripted> {
    Box::new(Scripted {
        before: before.into(),
        after_end: after_end.into(),
        sent_text: Arc::default(),
    })
}

// ---------------------------------------------------------------- xAI Grok

const CREATED: &str = r#"{"type":"transcript.created","id":"sess_01"}"#;

fn xai_partial(text_: &str, is_final: bool, speech_final: bool, start: f64) -> WsIncoming {
    text(&format!(
        r#"{{"type":"transcript.partial","text":{},"words":[],"is_final":{is_final},"speech_final":{speech_final},"start":{start},"duration":2.9}}"#,
        serde_json::to_string(text_).unwrap()
    ))
}

fn xai_done(text_: &str) -> WsIncoming {
    text(&format!(
        r#"{{"type":"transcript.done","text":{},"duration":9.4}}"#,
        serde_json::to_string(text_).unwrap()
    ))
}

/// Runs a whole xAI session: `during` while dictating, `after_end` once
/// `audio.done` went out.
fn xai_session(
    during: Vec<WsIncoming>,
    after_end: Vec<WsIncoming>,
) -> (XaiGrokStream, Result<String, String>) {
    let mut before = vec![text(CREATED)];
    before.extend(during);
    let mut stream =
        XaiGrokStream::from_transport(scripted(before, after_end), "xai-secret".into())
            .expect("transcript.created arrives");
    // A pause in speech: the engine polls with an empty feed.
    let fed = stream.feed(&[]);
    let result = fed.and_then(|()| stream.finalize());
    (stream, result)
}

#[test]
fn xai_chunk_final_restated_by_speech_final_pastes_once() {
    let (_, result) = xai_session(
        vec![
            xai_partial("What the", false, false, 0.0),
            xai_partial("What the fuck?", true, false, 0.0),
            xai_partial("What the fuck?", true, true, 0.0),
        ],
        vec![xai_done("What the fuck?")],
    );
    assert_eq!(result.unwrap(), "What the fuck?");
}

#[test]
fn xai_segment_chunk_finals_are_replaced_by_the_stitched_utterance() {
    let (_, result) = xai_session(
        vec![
            xai_partial(
                "Go on like smarty, RBX's YouTube channel.",
                true,
                false,
                0.0,
            ),
            xai_partial("Find like some videos.", true, false, 3.0),
            xai_partial(
                "Go on like smarty, RBX's YouTube channel. Find like some videos. So like, try your best.",
                true,
                true,
                0.0,
            ),
        ],
        vec![text(r#"{"type":"transcript.done","duration":9.4}"#)],
    );
    assert_eq!(
        result.unwrap(),
        "Go on like smarty, RBX's YouTube channel. Find like some videos. So like, try your best."
    );
}

#[test]
fn xai_cumulative_chunk_finals_without_speech_final_do_not_repeat() {
    // Chunk finals that each restate the utterance so far, and the session
    // ends (done carries no text) before any speech_final.
    let (stream, result) = xai_session(
        vec![
            xai_partial("Okay, let's test this.", true, false, 0.0),
            xai_partial(
                "Okay, let's test this. This is beautiful.",
                true,
                false,
                0.0,
            ),
        ],
        vec![text(r#"{"type":"transcript.done","duration":5.0}"#)],
    );
    assert_eq!(
        stream.partial().stable,
        "Okay, let's test this. This is beautiful."
    );
    assert_eq!(result.unwrap(), "Okay, let's test this. This is beautiful.");
}

#[test]
fn xai_repeated_chunk_final_is_kept_once() {
    let (_, result) = xai_session(
        vec![
            xai_partial("Hello there.", true, false, 0.0),
            xai_partial("Hello there.", true, false, 0.0),
        ],
        vec![text(r#"{"type":"transcript.done","duration":2.0}"#)],
    );
    assert_eq!(result.unwrap(), "Hello there.");
}

#[test]
fn xai_segment_chunk_finals_alone_are_joined() {
    let (_, result) = xai_session(
        vec![
            xai_partial("Hello", true, false, 0.0),
            xai_partial("world", true, false, 3.0),
        ],
        vec![text(r#"{"type":"transcript.done","duration":5.5}"#)],
    );
    assert_eq!(result.unwrap(), "Hello world");
}

#[test]
fn xai_successive_utterances_are_kept_once_each() {
    let (stream, result) = xai_session(
        vec![
            xai_partial("Okay, let's test this.", true, false, 0.0),
            xai_partial("Okay, let's test this.", true, true, 0.0),
            xai_partial("This is", false, false, 3.1),
            xai_partial("This is beautiful.", true, false, 3.1),
            xai_partial("This is beautiful.", true, true, 3.1),
        ],
        vec![text(r#"{"type":"transcript.done","duration":9.4}"#)],
    );
    assert_eq!(
        stream.partial().stable,
        "Okay, let's test this. This is beautiful."
    );
    assert_eq!(result.unwrap(), "Okay, let's test this. This is beautiful.");
}

#[test]
fn xai_formatted_done_transcript_wins() {
    let (_, result) = xai_session(
        vec![xai_partial("one hundred dollars", true, true, 0.0)],
        vec![xai_done("$100.")],
    );
    // Formatting changes the words; the done text covers the session.
    assert_eq!(result.unwrap(), "$100.");
}

#[test]
fn xai_formatted_done_across_utterances_wins() {
    let (_, result) = xai_session(
        vec![
            xai_partial("the total is one hundred dollars", true, true, 0.0),
            xai_partial("due on march third", true, true, 3.0),
        ],
        vec![xai_done("The total is $100. Due on March 3rd.")],
    );
    assert_eq!(result.unwrap(), "The total is $100. Due on March 3rd.");
}

#[test]
fn xai_done_superset_wins_over_streamed_text() {
    let (_, result) = xai_session(
        vec![xai_partial("Hello", true, false, 0.0)],
        vec![xai_done("Hello world.")],
    );
    assert_eq!(result.unwrap(), "Hello world.");
}

#[test]
fn xai_close_before_audio_done_fails_with_the_close_reason() {
    let mut stream = XaiGrokStream::from_transport(
        scripted(
            vec![
                text(CREATED),
                xai_partial("We were saying", true, false, 0.0),
                closed(Some(
                    "the server closed the stream (code 1008: session expired)",
                )),
            ],
            vec![],
        ),
        "xai-secret".into(),
    )
    .unwrap();
    let fed = stream.feed(&[]);
    let error = fed.expect_err("an unasked-for close fails the stream");
    assert!(error.contains("session expired"), "{error}");
    let finalized = stream.finalize();
    assert!(finalized.is_err(), "{finalized:?}");
}

#[test]
fn xai_quiet_close_before_audio_done_still_fails() {
    let mut stream = XaiGrokStream::from_transport(
        scripted(
            vec![
                text(CREATED),
                xai_partial("We were saying", true, false, 0.0),
                closed(None),
            ],
            vec![],
        ),
        "xai-secret".into(),
    )
    .unwrap();
    assert!(stream.feed(&[]).is_err());
    assert!(stream.finalize().is_err());
}

#[test]
fn xai_missing_done_with_an_open_utterance_fails() {
    // audio.done went out, but the socket closed (or the wait timed out)
    // before transcript.done flushed the open utterance.
    let (_, result) = xai_session(
        vec![
            xai_partial("Please send the report to", true, false, 0.0),
            xai_partial("Please send the report to Dana", false, false, 0.0),
        ],
        vec![],
    );
    let error = result.expect_err("an open utterance without done is incomplete");
    assert!(error.contains("did not confirm"), "{error}");
}

#[test]
fn xai_missing_done_fails_even_when_every_utterance_closed() {
    // Speech right before the release may not have produced any event yet;
    // only transcript.done says the server processed all of it.
    let (_, result) = xai_session(
        vec![xai_partial("All finished here.", true, true, 0.0)],
        vec![closed(None)],
    );
    let error = result.expect_err("no transcript.done, no success");
    assert!(error.contains("did not confirm"), "{error}");
}

#[test]
fn xai_a_phrase_repeated_later_is_kept_twice() {
    let (_, result) = xai_session(
        vec![
            xai_partial("No.", true, false, 0.0),
            xai_partial("No.", true, false, 2.0),
        ],
        vec![text(r#"{"type":"transcript.done","duration":3.0}"#)],
    );
    assert_eq!(result.unwrap(), "No. No.");
}

#[test]
fn xai_a_restated_chunk_at_the_same_start_replaces_it() {
    let (_, result) = xai_session(
        vec![
            xai_partial("Send it to Dana", true, false, 0.0),
            xai_partial("Send it to Dana.", true, false, 0.0),
        ],
        vec![text(r#"{"type":"transcript.done","duration":3.0}"#)],
    );
    assert_eq!(result.unwrap(), "Send it to Dana.");
}

#[test]
fn xai_formatted_speech_final_replaces_its_chunks() {
    let mut stream = XaiGrokStream::from_transport(
        scripted(
            vec![
                text(CREATED),
                xai_partial("the total is one hundred dollars", true, false, 0.0),
                xai_partial("The total is $100.", true, true, 0.0),
            ],
            vec![xai_done("The total is $100.")],
        ),
        "xai-secret".into(),
    )
    .unwrap();
    stream.feed(&[]).unwrap();
    assert_eq!(stream.partial().stable, "The total is $100.");
    assert_eq!(stream.finalize().unwrap(), "The total is $100.");
}

#[test]
fn xai_interim_text_is_tentative_and_chunk_finals_are_stable() {
    let mut stream = XaiGrokStream::from_transport(
        scripted(
            vec![
                text(CREATED),
                xai_partial("Locked words.", true, false, 0.0),
                xai_partial("and these may", false, false, 3.0),
            ],
            vec![],
        ),
        "xai-secret".into(),
    )
    .unwrap();
    stream.feed(&[]).unwrap();
    let partial = stream.partial();
    assert_eq!(partial.stable, "Locked words.");
    assert_eq!(partial.tentative, "and these may");
}

#[test]
fn xai_error_before_created_fails_the_connect() {
    let result = XaiGrokStream::from_transport(
        scripted(
            vec![text(
                r#"{"type":"error","message":"invalid api key xai-secret"}"#,
            )],
            vec![],
        ),
        "xai-secret".into(),
    );
    let error = result.err().expect("an error event fails the connect");
    assert!(error.contains("invalid api key"), "{error}");
    assert!(!error.contains("xai-secret"), "{error}");
}

// ---------------------------------------------------------------- AssemblyAI

const BEGIN: &str =
    r#"{"type":"Begin","id":"de5d9927-73a6-4be8-b52d-b4c07be37e6b","expires_at":1759796682}"#;

fn turn(order: u64, transcript: &str, end_of_turn: bool, formatted: bool) -> WsIncoming {
    text(&format!(
        r#"{{"type":"Turn","turn_order":{order},"turn_is_formatted":{formatted},"end_of_turn":{end_of_turn},"transcript":{},"end_of_turn_confidence":0.5,"words":[],"utterance":""}}"#,
        serde_json::to_string(transcript).unwrap()
    ))
}

const TERMINATION: &str =
    r#"{"type":"Termination","audio_duration_seconds":4.2,"session_duration_seconds":5.0}"#;

fn assemblyai_session(
    during: Vec<WsIncoming>,
    after_end: Vec<WsIncoming>,
) -> (AssemblyAiStream, Result<String, String>) {
    let mut before = vec![text(BEGIN)];
    before.extend(during);
    let mut stream =
        AssemblyAiStream::from_transport(scripted(before, after_end), "aai-secret".into())
            .expect("Begin arrives");
    let fed = stream.feed(&[]);
    let result = fed.and_then(|()| stream.finalize());
    (stream, result)
}

#[test]
fn assemblyai_raw_then_formatted_end_of_turn_pastes_once() {
    let (stream, result) = assemblyai_session(
        vec![
            turn(0, "my name is", false, false),
            turn(0, "my name is sonny", true, false),
            turn(0, "My name is Sonny.", true, true),
        ],
        vec![text(TERMINATION)],
    );
    assert_eq!(stream.partial().stable, "My name is Sonny.");
    assert_eq!(result.unwrap(), "My name is Sonny.");
}

#[test]
fn assemblyai_raw_end_of_turn_after_the_formatted_one_is_ignored() {
    let (_, result) = assemblyai_session(
        vec![
            turn(0, "My name is Sonny.", true, true),
            turn(0, "my name is sonny", true, false),
        ],
        vec![text(TERMINATION)],
    );
    assert_eq!(result.unwrap(), "My name is Sonny.");
}

#[test]
fn assemblyai_turns_are_kept_in_order_once_each() {
    let (_, result) = assemblyai_session(
        vec![
            turn(0, "First point.", true, true),
            turn(1, "second", false, false),
            turn(1, "Second point.", true, true),
            // The formatted restatement of turn 0 can trail a newer turn.
            turn(0, "First point.", true, true),
        ],
        vec![turn(2, "And the last one.", true, true), text(TERMINATION)],
    );
    assert_eq!(
        result.unwrap(),
        "First point. Second point. And the last one."
    );
}

#[test]
fn assemblyai_late_partial_of_an_ended_turn_is_stale() {
    let (stream, result) = assemblyai_session(
        vec![
            turn(0, "Done talking.", true, true),
            turn(0, "done talk", false, false),
        ],
        vec![text(TERMINATION)],
    );
    assert_eq!(stream.partial().tentative, "");
    assert_eq!(result.unwrap(), "Done talking.");
}

#[test]
fn assemblyai_turns_without_order_drop_exact_restatements() {
    let (_, result) = assemblyai_session(
        vec![
            text(r#"{"type":"Turn","transcript":"hello world","end_of_turn":true}"#),
            text(r#"{"type":"Turn","transcript":"Hello, world.","end_of_turn":true}"#),
        ],
        vec![text(TERMINATION)],
    );
    assert_eq!(result.unwrap(), "Hello, world.");
}

#[test]
fn assemblyai_close_mid_dictation_fails_with_its_code() {
    let mut stream = AssemblyAiStream::from_transport(
        scripted(
            vec![
                text(BEGIN),
                turn(0, "We were in the middle of", false, false),
                closed(Some(
                    "the server closed the stream (code 3005: Session expired)",
                )),
            ],
            vec![],
        ),
        "aai-secret".into(),
    )
    .unwrap();
    let error = stream.feed(&[]).expect_err("an unasked-for close fails");
    assert!(error.contains("3005"), "{error}");
    assert!(stream.finalize().is_err());
}

#[test]
fn assemblyai_quiet_close_mid_dictation_fails() {
    let mut stream = AssemblyAiStream::from_transport(
        scripted(
            vec![text(BEGIN), turn(0, "Half a", false, false), closed(None)],
            vec![],
        ),
        "aai-secret".into(),
    )
    .unwrap();
    assert!(stream.feed(&[]).is_err());
    assert!(stream.finalize().is_err());
}

#[test]
fn assemblyai_missing_termination_with_an_open_turn_fails() {
    let (_, result) = assemblyai_session(
        vec![
            turn(0, "Closed turn.", true, true),
            turn(1, "and an open one", false, false),
        ],
        vec![],
    );
    let error = result.expect_err("the open turn may be incomplete");
    assert!(error.contains("did not confirm"), "{error}");
}

#[test]
fn assemblyai_missing_termination_fails_even_when_every_turn_ended() {
    // Speech right before the release may not have produced any turn yet;
    // only Termination says the server processed all of it.
    let (_, result) =
        assemblyai_session(vec![turn(0, "All said.", true, true)], vec![closed(None)]);
    let error = result.expect_err("no Termination, no success");
    assert!(error.contains("did not confirm"), "{error}");
}

#[test]
fn assemblyai_error_event_as_first_message_fails_the_connect() {
    let result = AssemblyAiStream::from_transport(
        scripted(
            vec![text(
                r#"{"type":"Error","error":"Invalid API key aai-secret"}"#,
            )],
            vec![],
        ),
        "aai-secret".into(),
    );
    let error = result.err().expect("an error event fails the connect");
    assert!(error.contains("Invalid API key"), "{error}");
    assert!(!error.contains("aai-secret"), "{error}");
}

#[test]
fn assemblyai_sends_terminate_exactly_once() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let transport = Box::new(Scripted {
        before: vec![text(BEGIN), turn(0, "Hi.", true, true)].into(),
        after_end: vec![text(TERMINATION)].into(),
        sent_text: Arc::clone(&sent),
    });
    let mut stream = AssemblyAiStream::from_transport(transport, "aai-secret".into()).unwrap();
    stream.feed(&[]).unwrap();
    assert_eq!(stream.finalize().unwrap(), "Hi.");
    drop(stream);
    let terminates = sent
        .lock()
        .unwrap()
        .iter()
        .filter(|text| text.contains("Terminate"))
        .count();
    assert_eq!(terminates, 1);
}

#[test]
fn batch_requests_get_more_time_for_longer_clips() {
    let base = Duration::from_secs(30);
    assert_eq!(
        super::batch_timeout(base, 16_000 * 5),
        Duration::from_secs(35)
    );
    // A ten-minute meeting: 19 MB of WAV, ten more minutes.
    assert_eq!(
        super::batch_timeout(base, 16_000 * 600),
        Duration::from_secs(630)
    );
}

/// Connected, then the network died: every write fails (as a write timeout
/// does) and is counted.
struct DeadAfterConnect {
    first: VecDeque<WsIncoming>,
    writes: Arc<Mutex<usize>>,
    closes: Arc<Mutex<usize>>,
}

impl CloudWsTransport for DeadAfterConnect {
    fn send_binary(&mut self, _data: Vec<u8>) -> Result<(), String> {
        *self.writes.lock().unwrap() += 1;
        Err("WebSocket send failed: Resource temporarily unavailable".into())
    }
    fn send_text(&mut self, _text: String) -> Result<(), String> {
        *self.writes.lock().unwrap() += 1;
        Err("WebSocket send failed: Resource temporarily unavailable".into())
    }
    fn try_recv(&mut self) -> Result<Option<WsIncoming>, String> {
        Ok(None)
    }
    fn recv_timeout(&mut self, _timeout: Duration) -> Result<Option<WsIncoming>, String> {
        Ok(self.first.pop_front())
    }
    fn close(&mut self) {
        *self.closes.lock().unwrap() += 1;
    }
}

fn dead_after_connect(
    first: &str,
) -> (Box<DeadAfterConnect>, Arc<Mutex<usize>>, Arc<Mutex<usize>>) {
    let writes = Arc::new(Mutex::new(0));
    let closes = Arc::new(Mutex::new(0));
    (
        Box::new(DeadAfterConnect {
            first: vec![text(first)].into(),
            writes: Arc::clone(&writes),
            closes: Arc::clone(&closes),
        }),
        writes,
        closes,
    )
}

#[test]
fn a_dead_socket_gets_no_goodbye_writes() {
    // Each write on a dead network blocks for the write timeout, on the
    // engine thread, ahead of the batch fallback.
    let (transport, writes, closes) = dead_after_connect(BEGIN);
    let mut stream = AssemblyAiStream::from_transport(transport, "aai-secret".into()).unwrap();
    assert!(stream.feed(&[0.1; 1600]).is_err());
    assert!(stream.finalize().is_err());
    drop(stream);
    assert_eq!(*writes.lock().unwrap(), 1, "only the write that failed");
    assert_eq!(*closes.lock().unwrap(), 0);

    let (transport, writes, closes) = dead_after_connect(CREATED);
    let mut stream = XaiGrokStream::from_transport(transport, "xai-secret".into()).unwrap();
    assert!(stream.feed(&[0.1; 1600]).is_err());
    assert!(stream.finalize().is_err());
    drop(stream);
    assert_eq!(*writes.lock().unwrap(), 1, "only the write that failed");
    assert_eq!(*closes.lock().unwrap(), 0);
}
