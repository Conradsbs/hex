//! Stop phrase and Send phrase share a field layout and keep separate
//! drafts and validation rules.

use rune::{El, col, row, text};
use rune_kit::TextInput;

use super::super::Ui;
use super::super::controls::{DESCRIPTION, Paint};
use crate::desktop::i18n::tr;

/// How wide the phrase field is inside its card.
const PHRASE_WIDTH: f32 = 150.0;

pub(super) fn body(ui: &Ui, p: Paint) -> El {
    phrase_field(ui, p, false)
}

pub(super) fn send_body(ui: &Ui, p: Paint) -> El {
    phrase_field(ui, p, true)
}

fn phrase_field(ui: &Ui, p: Paint, send: bool) -> El {
    use crate::dictation::stop_phrase::{DEFAULT_PHRASE, DEFAULT_SEND_PHRASE, send_phrase_problem};
    let (draft, placeholder, problem) = if send {
        let field = &ui.lab_store.send_phrase;
        (
            field,
            DEFAULT_SEND_PHRASE,
            send_phrase_problem(field.text.trim()),
        )
    } else {
        let field = &ui.lab_store.stop_phrase;
        let problem = crate::dictation::voice_prompt::phrase_problem(field.text.trim());
        (field, DEFAULT_PHRASE, problem.map(|p| p.message()))
    };
    let field = TextInput::new(draft)
        .placeholder(placeholder)
        .width(Some(PHRASE_WIDTH))
        .invalid(problem.is_some())
        .on_edit(move |ui: &mut Ui| {
            if send {
                &mut ui.lab_store.send_phrase
            } else {
                &mut ui.lab_store.stop_phrase
            }
        })
        .build(p.k)
        .key(if send {
            "send-phrase-text"
        } else {
            "stop-phrase-text"
        });
    let mut body = col()
        .key(if send { "send-phrase" } else { "stop-phrase" })
        .gap(4.0)
        .child(
            row()
                .key(if send {
                    "send-phrase-text-row"
                } else {
                    "stop-phrase-text-row"
                })
                .gap(8.0)
                .center_y()
                .child(
                    text(tr("Phrase"))
                        .key("label")
                        .font(DESCRIPTION)
                        .color(p.muted()),
                )
                .child(field),
        );
    if let Some(problem) = problem {
        body = body.child(
            text(tr(problem))
                .key(if send {
                    "send-phrase-text-error"
                } else {
                    "stop-phrase-text-error"
                })
                .font(DESCRIPTION)
                .color(p.danger())
                .wrap(),
        );
    }
    body
}
