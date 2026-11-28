//! Password-style API key controls for cloud transcription providers
//! (AssemblyAI Streaming v3 and xAI Grok STT).
//!
//! Raw keys are written only to the OS secret store (macOS Keychain / 0600
//! secret file) and cleared from the UI buffer immediately on save;
//! `settings.json` only stores non-secret `has_key` booleans.

use rune::{TextEdit, row};
use rune_kit::TextInput;

use super::super::controls::{ButtonKind, CardRow, Paint, button, icon_described_row};
use super::super::icons::GLOBE;
use super::super::{Request, Ui};
use crate::desktop::i18n::tr;
use crate::transcription::cloud::{self, CloudProvider};

const KEY_INPUT_WIDTH: f32 = 180.0;

#[derive(Default)]
pub(in crate::rune_ui) struct CloudKeyEditor {
    assemblyai: TextEdit,
    xai_grok: TextEdit,
    /// Feedback for the last Save / Clear action (never contains the key).
    status: Option<(CloudProvider, String, bool)>,
}

impl CloudKeyEditor {
    fn field(&self, provider: CloudProvider) -> &TextEdit {
        match provider {
            CloudProvider::AssemblyAi => &self.assemblyai,
            CloudProvider::XaiGrok => &self.xai_grok,
        }
    }

    fn field_mut(&mut self, provider: CloudProvider) -> &mut TextEdit {
        match provider {
            CloudProvider::AssemblyAi => &mut self.assemblyai,
            CloudProvider::XaiGrok => &mut self.xai_grok,
        }
    }
}

/// Re-reads both providers' key presence from the store, as the window
/// opens: a key may have changed outside Hex.
pub(in crate::rune_ui) fn refresh_cloud_key_flags(settings: &mut crate::app_settings::AppSettings) {
    settings.cloud_stt.assemblyai_has_key =
        cloud::refresh_api_key_presence(CloudProvider::AssemblyAi);
    settings.cloud_stt.xai_grok_has_key = cloud::refresh_api_key_presence(CloudProvider::XaiGrok);
}

pub(super) fn has_key(ui: &Ui, provider: CloudProvider) -> bool {
    // A live window asks the (cached) store, so a key added or removed
    // outside Hex shows here too; macOS keeps the window state while hidden.
    if ui.live() {
        return cloud::has_api_key(provider);
    }
    match provider {
        CloudProvider::AssemblyAi => ui.settings.cloud_stt.assemblyai_has_key,
        CloudProvider::XaiGrok => ui.settings.cloud_stt.xai_grok_has_key,
    }
}

fn set_has_key(ui: &mut Ui, provider: CloudProvider, present: bool) {
    ui.update(|settings| match provider {
        CloudProvider::AssemblyAi => settings.cloud_stt.assemblyai_has_key = present,
        CloudProvider::XaiGrok => settings.cloud_stt.xai_grok_has_key = present,
    });
}

fn title(provider: CloudProvider) -> &'static str {
    match provider {
        CloudProvider::AssemblyAi => tr("AssemblyAI API key"),
        CloudProvider::XaiGrok => tr("xAI Grok API key"),
    }
}

fn row_key(prefix: &str, provider: CloudProvider) -> &'static str {
    match (prefix, provider) {
        ("inline", CloudProvider::AssemblyAi) => "cloud-api-key-inline-assemblyai",
        ("inline", CloudProvider::XaiGrok) => "cloud-api-key-inline-xai-grok",
        (_, CloudProvider::AssemblyAi) => "cloud-api-key-assemblyai",
        (_, CloudProvider::XaiGrok) => "cloud-api-key-xai-grok",
    }
}

/// Both cloud providers' API key rows, shown under General › Advanced › Dictation.
pub(super) fn rows(ui: &Ui, p: Paint) -> Vec<CardRow> {
    vec![
        provider_row(ui, p, CloudProvider::AssemblyAi, "adv"),
        provider_row(ui, p, CloudProvider::XaiGrok, "adv"),
    ]
}

/// The selected cloud provider's API key row, shown inline under Speech model
/// when a cloud provider is active.
pub(super) fn inline_row(ui: &Ui, p: Paint, provider: CloudProvider) -> CardRow {
    provider_row(ui, p, provider, "inline")
}

fn provider_row(ui: &Ui, p: Paint, provider: CloudProvider, prefix: &str) -> CardRow {
    let present = has_key(ui, provider);
    let key = row_key(prefix, provider);
    let mac = ui.platform.caps.os == super::super::platform::Os::Macos;

    let description = match &ui.cloud_keys.status {
        Some((p_status, msg, is_err)) if *p_status == provider => {
            Some((msg.clone(), if *is_err { p.danger() } else { p.muted() }))
        }
        _ if present => Some((
            if mac {
                tr("API key saved in macOS Keychain").to_string()
            } else {
                tr("API key saved in owner-only secret storage").to_string()
            },
            p.muted(),
        )),
        _ => Some((
            if mac {
                tr("Stored in macOS Keychain, never in settings.json").to_string()
            } else {
                tr("Stored in an owner-only file, never in settings.json").to_string()
            },
            p.muted(),
        )),
    };

    let placeholder = if present {
        tr("Replace saved key…")
    } else {
        tr("Paste API key…")
    };
    let field = TextInput::new(ui.cloud_keys.field(provider))
        .secure()
        .placeholder(placeholder)
        .width(Some(KEY_INPUT_WIDTH))
        .on_edit(move |ui: &mut Ui| ui.cloud_keys.field_mut(provider))
        .build(p.k)
        .key(format!("{key}-input"));

    let mut controls = row()
        .key(format!("{key}-controls"))
        .gap(8.0)
        .center_y()
        .child(field)
        .child(button(
            p,
            &format!("{key}-save"),
            tr("Save"),
            ButtonKind::Secondary,
            move |ui: &mut Ui, _| save_key(ui, provider),
        ));
    if present {
        controls = controls.child(button(
            p,
            &format!("{key}-clear"),
            tr("Clear"),
            ButtonKind::Secondary,
            move |ui: &mut Ui, _| clear_key(ui, provider),
        ));
    }

    icon_described_row(p, key, &GLOBE, title(provider), description, controls).into()
}

fn save_key(ui: &mut Ui, provider: CloudProvider) {
    let raw = ui.cloud_keys.field(provider).text.trim().to_string();
    if raw.is_empty() {
        ui.cloud_keys.status = Some((provider, tr("Enter an API key first").to_string(), true));
        return;
    }
    if ui.live()
        && let Err(error) = cloud::set_api_key(provider, &raw)
    {
        let safe = cloud::redact_secrets(&format!("{error:#}"), &[raw.as_str()]);
        ui.cloud_keys.status = Some((provider, safe, true));
        return;
    }
    // Clear the in-memory edit buffer immediately so the raw key doesn't linger.
    *ui.cloud_keys.field_mut(provider) = TextEdit::default();
    set_has_key(ui, provider, true);
    let saved_msg = if ui.platform.caps.os == super::super::platform::Os::Macos {
        tr("Saved in macOS Keychain")
    } else {
        tr("Saved securely")
    };
    ui.cloud_keys.status = Some((provider, saved_msg.to_string(), false));

    // If this provider's model is currently selected, ask the service to load it now.
    let active = crate::transcription::models::definition(ui.settings.transcription.model);
    if active.runtime.cloud_provider() == Some(provider) {
        let selection = ui.settings.transcription.clone();
        ui.send(Request::ChooseModel {
            model: selection.model,
            language: selection.language,
        });
    }
}

fn clear_key(ui: &mut Ui, provider: CloudProvider) {
    if ui.live()
        && let Err(error) = cloud::delete_api_key(provider)
    {
        let safe = cloud::redact_secrets(&format!("{error:#}"), &[]);
        ui.cloud_keys.status = Some((provider, safe, true));
        return;
    }
    *ui.cloud_keys.field_mut(provider) = TextEdit::default();
    set_has_key(ui, provider, false);
    ui.cloud_keys.status = Some((provider, tr("API key cleared").to_string(), false));
}
