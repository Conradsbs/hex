//! Finishing a shortcut capture by voice or at the hands-free time limit.
//! Generation checks in the audio owner discard late requests. Only a
//! spoken Send command can finish a held press, and the final transcript
//! decides whether the output worker should press Return.

use color_eyre::Result;

use super::capture_actions::finish_hotkey_dictation;
use super::{ContextWatch, DictationSink, Hotkeys};
use crate::desktop::events::EventLog;
use crate::dictation::POST_RELEASE_TAIL;
use crate::dictation::audio::{DictationAudio, FinishTail};
use crate::parakeet::DictationWorker;

pub(super) enum Reason {
    Stop(String),
    Send,
    Limit,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn finish(
    reason: Reason,
    hotkeys: &mut Hotkeys,
    input: &DictationAudio,
    worker: &DictationWorker,
    context: &mut ContextWatch,
    events: &mut EventLog,
    indicator: DictationSink<'_>,
    pressed_cold: bool,
) -> Result<()> {
    if !input.is_recording() {
        return Ok(());
    }
    let finished = match reason {
        Reason::Send if worker.started_by_shortcut() => hotkeys.finish_spoken_send(),
        Reason::Send => None,
        _ => hotkeys.finish_hands_free(),
    };
    let Some((shortcut, action)) = finished else {
        return Ok(());
    };
    input.end_speech();
    let (raw, print) = hotkeys.resolve_action(shortcut, action);
    let phrase = match reason {
        Reason::Stop(phrase) => Some(phrase),
        Reason::Send => None,
        Reason::Limit => {
            tracing::info!("reached the 30-minute dictation cap");
            None
        }
    };
    let context = context.finish(events)?;
    finish_hotkey_dictation(
        input.captured_through(),
        input,
        worker,
        &context,
        &input.device_name(),
        events,
        indicator,
        pressed_cold,
        print,
        raw,
        phrase,
        FinishTail::After(POST_RELEASE_TAIL),
    )
    .map(drop)
}
