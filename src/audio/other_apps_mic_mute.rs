//! Mutes other applications' microphones while Hex is dictating on macOS,
//! keeping Hex's own capture running on the real hardware input device.
//!
//! Calls already using Hex Microphone keep the same device throughout. A
//! single speech gate silences the virtual stream. For physical inputs a
//! dedicated worker reconciles the latest request with CoreAudio, outside
//! the media, Bluetooth, and transcription queues. A persisted token covers
//! a failed or interrupted restore. A hog write toggles ownership, so we
//! only release hardware we still own.

#[cfg(any(target_os = "macos", test))]
mod speech;
#[cfg(target_os = "macos")]
pub(crate) use speech::{SpeechWindow, private_recording_active};

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, OnceLock, RwLock};

use serde::{Deserialize, Serialize};

use crate::audio::hex_microphone::{HEX_MICROPHONE_UID, is_hex_virtual_device_name};

const RESTORE_TOKEN_FILENAME: &str = "mic-mute-restore.json";

/// The UID of the real hardware input device Hex most recently opened for
/// dictation capture (never Hex Microphone).
static ACTIVE_CAPTURE_UID: OnceLock<RwLock<Option<String>>> = OnceLock::new();

/// Records the UID of the real hardware input device Hex is capturing from.
/// Virtual Hex Microphone UIDs are ignored so Hex never treats its own virtual
/// device as the hardware capture input.
pub(crate) fn set_active_capture_device_uid(uid: Option<&str>, name: &str) {
    let valid = uid
        .map(str::trim)
        .filter(|u| !u.is_empty() && *u != HEX_MICROPHONE_UID && !is_hex_virtual_device_name(name))
        .map(str::to_owned);
    let lock = ACTIVE_CAPTURE_UID.get_or_init(|| RwLock::new(None));
    *lock.write().unwrap_or_else(|e| e.into_inner()) = valid;
}

#[cfg(any(target_os = "macos", test))]
pub(crate) fn active_capture_device_uid() -> Option<String> {
    ACTIVE_CAPTURE_UID
        .get_or_init(|| RwLock::new(None))
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// Platform HAL seam for muting other apps' microphones, mockable in Linux
/// unit tests without touching real CoreAudio hardware.
pub(crate) trait MicMuteHal: Send + 'static {
    /// Hex's own process ID, used for hog mode ownership and self-exclusion.
    fn current_pid(&self) -> i32;

    /// UID of the real hardware input device Hex is capturing from (never Hex
    /// Microphone).
    fn active_hardware_input_uid(&self) -> Option<String>;

    /// Reads `kAudioDevicePropertyHogMode` for `device_uid`.
    /// Returns `Some(-1)` when unhogged, `Some(pid)` when owned by `pid`, or
    /// `None` if the device does not exist or does not support hog mode.
    fn get_hog_mode(&self, device_uid: &str) -> Option<i32>;

    /// Writes `kAudioDevicePropertyHogMode` on `device_uid`.
    fn set_hog_mode(&mut self, device_uid: &str, pid: i32) -> Result<(), String>;

    /// Reads the system default input device UID.
    fn default_input_uid(&self) -> Option<String>;

    /// Sets the system default input device to `device_uid`.
    fn set_default_input_uid(&mut self, device_uid: &str) -> Result<(), String>;

    /// Returns whether `device_uid` is currently present in the audio HAL.
    fn device_exists(&self, device_uid: &str) -> bool;

    fn virtual_in_use(&self) -> bool {
        false
    }

    fn virtual_ready(&self) -> bool {
        self.device_exists(HEX_MICROPHONE_UID)
    }

    /// UIDs of the real input devices present now (never Hex Microphone),
    /// for a stand-in default input when the previous one is gone.
    fn real_input_uids(&self) -> Vec<String> {
        Vec::new()
    }
}

/// Persisted crash-recovery token written before mutating HAL state and
/// removed only after a successful restore.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum RestoreToken {
    HogMode {
        device_uid: String,
        previous_pid: i32,
        owner_pid: i32,
    },
    DefaultInputSwap {
        previous_default_uid: String,
        owner_pid: i32,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum EngagedStrategy {
    HogMode {
        device_uid: String,
        previous_pid: i32,
    },
    DefaultInputSwap {
        previous_default_uid: String,
    },
    None,
}

/// Token paths a guard in this process holds engaged right now. Launch-time
/// recovery leaves those tokens alone: they describe live state, not state a
/// dead process left behind.
static LIVE_TOKENS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Serializes every HAL change this module makes. Hog mode's setter is a
/// toggle, so two restores racing (the guard's drop and the quit hook) could
/// otherwise release and then re-take it.
static HAL_CHANGES: Mutex<()> = Mutex::new(());

/// Token paths whose quit restore ran (under `HAL_CHANGES`): no guard for
/// them engages afterwards. Keyed by path like `LIVE_TOKENS`, so tests stay
/// independent; the app has one path.
static QUIT_TOKENS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

fn quitting(path: Option<&Path>) -> bool {
    path.is_some_and(|path| {
        QUIT_TOKENS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|quit| quit == path)
    })
}

fn hal_changes() -> MutexGuard<'static, ()> {
    HAL_CHANGES.lock().unwrap_or_else(|e| e.into_inner())
}

fn is_live(path: &Path) -> bool {
    LIVE_TOKENS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .any(|live| live == path)
}

fn set_live(path: Option<&Path>, live: bool) {
    let Some(path) = path else {
        return;
    };
    let mut tokens = LIVE_TOKENS.lock().unwrap_or_else(|e| e.into_inner());
    tokens.retain(|held| held != path);
    if live {
        tokens.push(path.to_path_buf());
    }
}

/// RAII guard that mutes other apps' microphones on construction and restores
/// the previous HAL state on `Drop` (including cancel or panic unwind).
pub(crate) struct OtherAppsMicGuard<H: MicMuteHal> {
    hal: H,
    token_path: Option<PathBuf>,
    engaged: EngagedStrategy,
    /// The default-input swap was accepted but never read back: it may still
    /// land after a restore that saw the old default.
    swap_unconfirmed: bool,
}

impl<H: MicMuteHal> OtherAppsMicGuard<H> {
    /// Engages other-apps microphone muting if `enabled` is true.
    /// When `enabled` is false, performs no HAL calls and writes no token.
    #[cfg(test)]
    pub(crate) fn start(hal: H, token_path: Option<PathBuf>, enabled: bool) -> Self {
        Self::start_while(hal, token_path, || enabled)
    }

    fn start_while(mut hal: H, token_path: Option<PathBuf>, wanted: impl Fn() -> bool) -> Self {
        let idle = |hal, token_path| Self {
            hal,
            token_path,
            engaged: EngagedStrategy::None,
            swap_unconfirmed: false,
        };
        if !wanted() {
            return idle(hal, token_path);
        }
        let _changes = hal_changes();
        if quitting(token_path.as_deref()) {
            return idle(hal, token_path);
        }

        if let Some(path) = token_path.as_deref() {
            if is_live(path) {
                // Another guard in this process already mutes; its token
                // describes the state to restore and must not be replaced.
                tracing::debug!("another dictation already mutes other apps' microphones");
                return idle(hal, token_path);
            }
            // A token left by a restore that failed earlier (this run or a
            // previous one): undo that first, or the state it remembers would
            // be overwritten below and lost for good.
            if path.exists() && !restore_from_token_locked(&mut hal, path) {
                tracing::warn!(
                    "an earlier microphone change could not be undone yet; not muting other apps' microphones this time"
                );
                return idle(hal, token_path);
            }
        }

        // Exclusive access can tear down a call client's input stream. A
        // client reading Hex Microphone is already muted at both callbacks.
        if !wanted()
            || hal.virtual_in_use()
            || hal.default_input_uid().as_deref() == Some(HEX_MICROPHONE_UID)
        {
            return idle(hal, token_path);
        }

        let self_pid = hal.current_pid();

        // 1. Primary: hog mode on the real hardware input device.
        if let Some(hardware_uid) = hal
            .active_hardware_input_uid()
            .filter(|uid| uid != HEX_MICROPHONE_UID)
            && let Some(prev_pid) = hal.get_hog_mode(&hardware_uid)
        {
            if prev_pid == self_pid {
                tracing::debug!(
                    device_uid = %hardware_uid,
                    "Hex already holds hog mode on hardware input"
                );
                return idle(hal, token_path);
            }
            if prev_pid == -1 {
                let token = RestoreToken::HogMode {
                    device_uid: hardware_uid.clone(),
                    previous_pid: prev_pid,
                    owner_pid: self_pid,
                };
                // Do not change hardware without a way to retry a failed release.
                if !write_token(token_path.as_deref(), &token) {
                    return idle(hal, token_path);
                }
                if !wanted() {
                    remove_token(token_path.as_deref());
                    return idle(hal, token_path);
                }
                let set = hal.set_hog_mode(&hardware_uid, self_pid);
                // A claim whose owner can't be read back may still have
                // succeeded: stay armed (token and guard) so the release
                // checks again, rather than leaving the device hogged.
                let held = match hal.get_hog_mode(&hardware_uid) {
                    Some(pid) => pid == self_pid,
                    None => hal.device_exists(&hardware_uid),
                };
                match set {
                    _ if held => {
                        tracing::info!(
                            device_uid = %hardware_uid,
                            "claimed hog mode on hardware input to mute other apps while dictating"
                        );
                        set_live(token_path.as_deref(), true);
                        return Self {
                            hal,
                            token_path,
                            engaged: EngagedStrategy::HogMode {
                                device_uid: hardware_uid,
                                previous_pid: prev_pid,
                            },
                            swap_unconfirmed: false,
                        };
                    }
                    Ok(()) => {
                        tracing::warn!(
                            device_uid = %hardware_uid,
                            "hog mode write returned success but device did not report Hex as owner; trying fallback"
                        );
                        remove_token(token_path.as_deref());
                    }
                    Err(error) => {
                        tracing::warn!(
                            device_uid = %hardware_uid,
                            %error,
                            "hog mode unsupported or refused on hardware input; trying fallback"
                        );
                        remove_token(token_path.as_deref());
                    }
                }
            } else {
                tracing::info!(
                    device_uid = %hardware_uid,
                    owner_pid = prev_pid,
                    "another process already holds hog mode on hardware input; trying fallback"
                );
            }
        }

        // 2. Fallback: temporarily switch the system default input to the
        //    silent Hex Microphone virtual device while Hex keeps capturing
        //    from the real hardware device by UID.
        if wanted()
            && hal.virtual_ready()
            && let Some(prev_default) = hal.default_input_uid()
            && prev_default != HEX_MICROPHONE_UID
        {
            let token = RestoreToken::DefaultInputSwap {
                previous_default_uid: prev_default.clone(),
                owner_pid: self_pid,
            };
            // Unlike hog mode, nothing undoes this swap if Hex dies, so it
            // never happens without a token to recover from.
            if !write_token(token_path.as_deref(), &token) {
                tracing::warn!(
                    "no restore token could be written; not switching the system default input"
                );
                return idle(hal, token_path);
            }
            if !wanted() {
                remove_token(token_path.as_deref());
                return idle(hal, token_path);
            }
            let switched = hal.set_default_input_uid(HEX_MICROPHONE_UID);
            match switched {
                // Some drivers report an error despite applying the change.
                Err(error) if hal.default_input_uid().as_deref() == Some(&prev_default) => {
                    remove_token(token_path.as_deref());
                    tracing::warn!(%error, "could not switch default input to Hex Microphone");
                }
                _ => {
                    // Wait (briefly) until the HAL reports the switch, so a
                    // restore never reads the old default while the switch is
                    // still landing and deletes the token too early.
                    let mut confirmed = false;
                    for _ in 0..25 {
                        confirmed = hal.default_input_uid().as_deref() == Some(HEX_MICROPHONE_UID);
                        if confirmed || !wanted() {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    if !confirmed {
                        tracing::warn!(
                            "the system default input did not report Hex Microphone yet"
                        );
                    }
                    tracing::info!(
                        previous_default = %prev_default,
                        "switched system default input to silent Hex Microphone while dictating"
                    );
                    set_live(token_path.as_deref(), true);
                    return Self {
                        hal,
                        token_path,
                        engaged: EngagedStrategy::DefaultInputSwap {
                            previous_default_uid: prev_default,
                        },
                        swap_unconfirmed: !confirmed,
                    };
                }
            }
        }

        idle(hal, token_path)
    }

    #[cfg(test)]
    pub(crate) fn engaged(&self) -> &EngagedStrategy {
        &self.engaged
    }

    /// The process died mid-dictation: nothing restores, and with the
    /// process went its record of live tokens.
    #[cfg(test)]
    pub(crate) fn simulate_crash(self) {
        set_live(self.token_path.as_deref(), false);
        std::mem::forget(self);
    }

    fn restore(&mut self) {
        let engaged = std::mem::replace(&mut self.engaged, EngagedStrategy::None);
        if engaged == EngagedStrategy::None {
            return;
        }
        let _changes = hal_changes();
        let restored = match engaged {
            EngagedStrategy::HogMode {
                device_uid,
                previous_pid,
            } => {
                let owner = self.hal.current_pid();
                release_hog(&mut self.hal, &device_uid, previous_pid, owner)
            }
            EngagedStrategy::DefaultInputSwap {
                previous_default_uid,
            } => {
                let swapped = self.hal.default_input_uid().as_deref() == Some(HEX_MICROPHONE_UID);
                let restored = restore_default_input(&mut self.hal, &previous_default_uid);
                // A swap never seen to land may land after this: keep the
                // token so the next check (dictation, quit, launch) undoes it.
                restored && (swapped || !self.swap_unconfirmed)
            }
            EngagedStrategy::None => true,
        };
        if restored {
            remove_token(self.token_path.as_deref());
        } else {
            tracing::warn!("keeping the mic-mute restore token: the microphone worker will retry");
        }
        set_live(self.token_path.as_deref(), false);
    }
}

impl<H: MicMuteHal> Drop for OtherAppsMicGuard<H> {
    fn drop(&mut self) {
        self.restore();
    }
}

/// Gives up hog mode on `device_uid` if, and only if, this process still
/// holds it. The setter toggles (CoreAudio ignores the written value), so
/// writing while hog mode is already free would take it instead. True once
/// this process no longer holds it.
fn release_hog<H: MicMuteHal>(
    hal: &mut H,
    device_uid: &str,
    previous_pid: i32,
    owner_pid: i32,
) -> bool {
    let self_pid = hal.current_pid();
    match hal.get_hog_mode(device_uid) {
        Some(pid) if pid == self_pid => {
            let released = hal.set_hog_mode(device_uid, previous_pid).and_then(|()| {
                match hal.get_hog_mode(device_uid) {
                    Some(pid) if pid == self_pid => {
                        Err("the device still reports Hex as the hog mode owner".into())
                    }
                    Some(_) => Ok(()),
                    None => Err("the device's hog mode owner could not be read back".into()),
                }
            });
            match released {
                Ok(()) => {
                    tracing::info!(device_uid, "released hog mode on hardware input");
                    true
                }
                Err(error) => {
                    tracing::warn!(device_uid, %error, "could not release hog mode");
                    false
                }
            }
        }
        // The owner can't be read but the device is there: nothing proves
        // this process let go, and writing the toggle blind could take hog
        // mode. Keep the token; a later check reads again. A claim of an
        // earlier process needs no proof: CoreAudio released it when that
        // process exited.
        None if owner_pid == self_pid && hal.device_exists(device_uid) => {
            tracing::warn!(
                device_uid,
                "could not read the hog mode owner to release it"
            );
            false
        }
        // Already free, owned by another process, or the device is gone:
        // there is nothing of Hex's to give back.
        _ => {
            tracing::info!(device_uid, "hog mode was no longer Hex's to release");
            true
        }
    }
}

/// Points the system default input back where it was before the swap. If
/// that device is gone, the real microphone Hex was capturing from takes its
/// place, so the default never stays on the silent Hex Microphone. A default
/// the user moved elsewhere during the dictation is left alone. True once the
/// default input is no longer Hex Microphone because of Hex.
fn restore_default_input<H: MicMuteHal>(hal: &mut H, previous_default_uid: &str) -> bool {
    match hal.default_input_uid() {
        Some(uid) if uid == HEX_MICROPHONE_UID => {}
        Some(_) => {
            tracing::info!("the system default input changed during the dictation; leaving it");
            return true;
        }
        // An unreadable default proves nothing; keep the token and retry.
        None => {
            tracing::warn!("could not read the system default input to restore it");
            return false;
        }
    }
    let error = match hal.set_default_input_uid(previous_default_uid) {
        Ok(()) => {
            tracing::info!(
                device_uid = %previous_default_uid,
                "restored the previous system default input"
            );
            // Acceptance can precede application of a route change.
            return hal
                .default_input_uid()
                .is_some_and(|uid| uid != HEX_MICROPHONE_UID);
        }
        Err(error) if hal.device_exists(previous_default_uid) => {
            tracing::warn!(%error, "will retry restoring the original microphone");
            return false;
        }
        Err(error) => error,
    };
    // The microphone Hex captured from first, then any real input, built-in
    // ones ahead: the default must not stay on the silent Hex Microphone.
    let mut stand_ins: Vec<String> = hal.active_hardware_input_uid().into_iter().collect();
    let mut others = hal.real_input_uids();
    others.sort_by_key(|uid| !uid.to_ascii_lowercase().contains("builtin"));
    stand_ins.extend(others);
    for stand_in in stand_ins {
        if stand_in == HEX_MICROPHONE_UID
            || stand_in == previous_default_uid
            || !hal.device_exists(&stand_in)
        {
            continue;
        }
        if hal.set_default_input_uid(&stand_in).is_ok() {
            tracing::warn!(
                previous = %previous_default_uid,
                %error,
                stand_in = %stand_in,
                "the previous default input could not be restored; using another real microphone"
            );
            return hal
                .default_input_uid()
                .is_some_and(|uid| uid != HEX_MICROPHONE_UID);
        }
    }
    tracing::warn!(
        device_uid = %previous_default_uid,
        %error,
        "could not restore the system default input"
    );
    false
}

/// Restores microphone state a token describes: one left by a Hex process
/// that crashed or was force-killed mid-dictation, or by a restore that
/// failed earlier. Removes the token once restored (or no longer needed); on
/// failure keeps it so a later call retries.
#[cfg(test)]
pub(crate) fn restore_from_token<H: MicMuteHal>(hal: &mut H, token_path: &Path) -> bool {
    let _changes = hal_changes();
    restore_from_token_locked(hal, token_path)
}

fn restore_from_token_locked<H: MicMuteHal>(hal: &mut H, token_path: &Path) -> bool {
    let Some(token) = read_token(token_path) else {
        return true;
    };
    let restored = match token {
        // A dead owner's hog mode is released by CoreAudio when the process
        // exits; only this process's own can (and may) be given back here.
        RestoreToken::HogMode {
            device_uid,
            previous_pid,
            owner_pid,
        } => release_hog(hal, &device_uid, previous_pid, owner_pid),
        RestoreToken::DefaultInputSwap {
            previous_default_uid,
            ..
        } => restore_default_input(hal, &previous_default_uid),
    };
    if restored {
        remove_token(Some(token_path));
    }
    restored
}

/// Launch-time (and listener-start) recovery: restores what a token
/// describes unless a guard in this process holds it engaged right now.
pub(crate) fn recover_stale<H: MicMuteHal>(hal: &mut H, token_path: &Path) -> bool {
    // Liveness is checked under the same lock a guard engages under, so a
    // guard can't become live between the check and the restore.
    let _changes = hal_changes();
    if is_live(token_path) {
        return true;
    }
    restore_from_token_locked(hal, token_path)
}

/// Undoes a default-input swap when an orderly quit begins, whether or not
/// its guard gets to drop, and fences off any new engagement. It runs inside
/// the quit's drain, ahead of the joins that could stall, so the hard `_exit`
/// watchdog stays independent of CoreAudio. Hog mode is left to CoreAudio, which
/// releases it when the process exits. A token it can't act on stays for
/// the next launch.
pub(crate) fn restore_before_exit<H: MicMuteHal>(hal: &mut H, token_path: &Path) {
    let _changes = hal_changes();
    QUIT_TOKENS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(token_path.to_path_buf());
    if let Some(RestoreToken::DefaultInputSwap {
        previous_default_uid,
        ..
    }) = read_token(token_path)
        && restore_default_input(hal, &previous_default_uid)
    {
        remove_token(Some(token_path));
    }
}

fn read_token(token_path: &Path) -> Option<RestoreToken> {
    let bytes = fs::read(token_path).ok()?;
    match serde_json::from_slice(&bytes) {
        Ok(token) => Some(token),
        Err(error) => {
            tracing::warn!(
                %error,
                path = %token_path.display(),
                "ignoring malformed mic-mute restore token"
            );
            remove_token(Some(token_path));
            None
        }
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn default_token_path() -> Option<PathBuf> {
    crate::app_paths::support_dir()
        .ok()
        .map(|dir| dir.join(RESTORE_TOKEN_FILENAME))
}

/// Writes the token atomically; true once it is on disk.
fn write_token(path: Option<&Path>, token: &RestoreToken) -> bool {
    let Some(path) = path else {
        return false;
    };
    if let Some(parent) = path.parent() {
        let _ = crate::app_paths::create_private_dir(parent);
    }
    let Ok(bytes) = serde_json::to_vec(token) else {
        return false;
    };
    let tmp = path.with_extension("json.tmp");
    let result = fs::write(&tmp, &bytes).and_then(|()| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        }
        fs::rename(&tmp, path)
    });
    if let Err(error) = result {
        let _ = fs::remove_file(&tmp);
        tracing::warn!(
            %error,
            path = %path.display(),
            "could not write mic-mute restore token"
        );
        return false;
    }
    true
}

fn remove_token(path: Option<&Path>) {
    let Some(path) = path else {
        return;
    };
    if let Err(error) = fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            %error,
            path = %path.display(),
            "could not remove mic-mute restore token"
        );
    }
}

// ---------------------------------------------------------------------------
// Native macOS CoreAudio HAL implementation

#[cfg(target_os = "macos")]
#[derive(Clone, Copy)]
pub(crate) struct NativeMacMicMuteHal;

/// Recovers state a crashed earlier run left behind. Safe to call at any
/// time: a token a live guard of this process holds is left alone.
#[cfg(target_os = "macos")]
pub(crate) fn restore_on_launch_native() {
    if let Some(path) = default_token_path() {
        let mut hal = NativeMacMicMuteHal;
        let _ = recover_stale(&mut hal, &path);
    }
}

/// Called at the end of the quit's drain (see [`restore_before_exit`]).
#[cfg(target_os = "macos")]
pub(crate) fn restore_before_exit_native() {
    if let Some(path) = default_token_path() {
        let mut hal = NativeMacMicMuteHal;
        restore_before_exit(&mut hal, &path);
    }
}

#[cfg(target_os = "macos")]
mod macos_hal {
    use std::ffi::c_void;
    use std::mem::size_of;
    use std::ptr::{self, NonNull};

    use objc2_core_audio::{
        AudioObjectGetPropertyData, AudioObjectIsPropertySettable, AudioObjectPropertyAddress,
        AudioObjectSetPropertyData, kAudioDevicePropertyDeviceUID, kAudioDevicePropertyHogMode,
        kAudioHardwarePropertyDefaultInputDevice, kAudioHardwarePropertyTranslateUIDToDevice,
        kAudioObjectPropertyElementMain, kAudioObjectPropertyScopeGlobal, kAudioObjectSystemObject,
    };
    use objc2_core_foundation::{CFRetained, CFString};

    use super::{MicMuteHal, NativeMacMicMuteHal, active_capture_device_uid};
    use crate::audio::hex_microphone::{HEX_MICROPHONE_UID, is_hex_virtual_device_name};

    fn translate_uid_to_device(uid: &str) -> Option<u32> {
        let cf_uid = CFString::from_str(uid);
        let raw_cf = CFRetained::as_ptr(&cf_uid).as_ptr().cast::<c_void>();
        let mut address = AudioObjectPropertyAddress {
            mSelector: kAudioHardwarePropertyTranslateUIDToDevice,
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMain,
        };
        let mut device_id: u32 = 0;
        let mut size = size_of::<u32>() as u32;
        // SAFETY: All pointers reference valid initialized stack values.
        let status = unsafe {
            AudioObjectGetPropertyData(
                kAudioObjectSystemObject as u32,
                NonNull::from(&mut address),
                size_of::<*const c_void>() as u32,
                (&raw const raw_cf).cast::<c_void>(),
                NonNull::from(&mut size),
                NonNull::from(&mut device_id).cast::<c_void>(),
            )
        };
        (status == 0 && device_id != 0).then_some(device_id)
    }

    fn device_uid(device_id: u32) -> Option<String> {
        let mut address = AudioObjectPropertyAddress {
            mSelector: kAudioDevicePropertyDeviceUID,
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMain,
        };
        let mut raw: *const CFString = ptr::null();
        let mut size = size_of::<*const CFString>() as u32;
        // SAFETY: CoreAudio writes an owned CFStringRef (`Create` rule) on success.
        let status = unsafe {
            AudioObjectGetPropertyData(
                device_id,
                NonNull::from(&mut address),
                0,
                ptr::null(),
                NonNull::from(&mut size),
                NonNull::from(&mut raw).cast::<c_void>(),
            )
        };
        if status != 0 || raw.is_null() {
            return None;
        }
        // SAFETY: `raw` is a non-null owned CFStringRef returned by CoreAudio.
        let retained = unsafe { CFRetained::from_raw(NonNull::new_unchecked(raw.cast_mut())) };
        Some(retained.to_string())
    }

    fn default_input_device_id() -> Option<u32> {
        let mut address = AudioObjectPropertyAddress {
            mSelector: kAudioHardwarePropertyDefaultInputDevice,
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMain,
        };
        let mut device_id: u32 = 0;
        let mut size = size_of::<u32>() as u32;
        // SAFETY: All pointers reference valid stack values.
        let status = unsafe {
            AudioObjectGetPropertyData(
                kAudioObjectSystemObject as u32,
                NonNull::from(&mut address),
                0,
                ptr::null(),
                NonNull::from(&mut size),
                NonNull::from(&mut device_id).cast::<c_void>(),
            )
        };
        (status == 0 && device_id != 0).then_some(device_id)
    }

    fn hog_mode_address() -> AudioObjectPropertyAddress {
        AudioObjectPropertyAddress {
            mSelector: kAudioDevicePropertyHogMode,
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMain,
        }
    }

    impl MicMuteHal for NativeMacMicMuteHal {
        fn current_pid(&self) -> i32 {
            std::process::id() as i32
        }

        fn active_hardware_input_uid(&self) -> Option<String> {
            active_capture_device_uid().or_else(|| {
                let id = default_input_device_id()?;
                let uid = device_uid(id)?;
                (uid != HEX_MICROPHONE_UID).then_some(uid)
            })
        }

        fn get_hog_mode(&self, device_uid: &str) -> Option<i32> {
            let device_id = translate_uid_to_device(device_uid)?;
            let mut address = hog_mode_address();
            let mut settable: u8 = 0;
            // SAFETY: Valid pointers for AudioObjectIsPropertySettable.
            let settable_status = unsafe {
                AudioObjectIsPropertySettable(
                    device_id,
                    NonNull::from(&mut address),
                    NonNull::from(&mut settable),
                )
            };
            if settable_status != 0 || settable == 0 {
                return None;
            }
            let mut pid: libc::pid_t = -1;
            let mut size = size_of::<libc::pid_t>() as u32;
            // SAFETY: Valid stack pointers for AudioObjectGetPropertyData.
            let status = unsafe {
                AudioObjectGetPropertyData(
                    device_id,
                    NonNull::from(&mut address),
                    0,
                    ptr::null(),
                    NonNull::from(&mut size),
                    NonNull::from(&mut pid).cast::<c_void>(),
                )
            };
            (status == 0 && size as usize == size_of::<libc::pid_t>()).then_some(pid)
        }

        fn set_hog_mode(&mut self, device_uid: &str, pid: i32) -> Result<(), String> {
            let device_id = translate_uid_to_device(device_uid)
                .ok_or_else(|| format!("audio device not found: {device_uid}"))?;
            let mut address = hog_mode_address();
            let mut value: libc::pid_t = pid;
            // SAFETY: Valid stack pointers for AudioObjectSetPropertyData.
            let status = unsafe {
                AudioObjectSetPropertyData(
                    device_id,
                    NonNull::from(&mut address),
                    0,
                    ptr::null(),
                    size_of::<libc::pid_t>() as u32,
                    NonNull::from(&mut value).cast::<c_void>(),
                )
            };
            if status == 0 {
                Ok(())
            } else {
                Err(format!("CoreAudio hog mode OSStatus {status}"))
            }
        }

        fn default_input_uid(&self) -> Option<String> {
            device_uid(default_input_device_id()?)
        }

        fn set_default_input_uid(&mut self, uid: &str) -> Result<(), String> {
            let mut device_id = translate_uid_to_device(uid)
                .ok_or_else(|| format!("audio device not found: {uid}"))?;
            let mut address = AudioObjectPropertyAddress {
                mSelector: kAudioHardwarePropertyDefaultInputDevice,
                mScope: kAudioObjectPropertyScopeGlobal,
                mElement: kAudioObjectPropertyElementMain,
            };
            // SAFETY: Valid stack pointers for AudioObjectSetPropertyData.
            let status = unsafe {
                AudioObjectSetPropertyData(
                    kAudioObjectSystemObject as u32,
                    NonNull::from(&mut address),
                    0,
                    ptr::null(),
                    size_of::<u32>() as u32,
                    NonNull::from(&mut device_id).cast::<c_void>(),
                )
            };
            if status == 0 {
                Ok(())
            } else {
                Err(format!("CoreAudio default input OSStatus {status}"))
            }
        }

        fn device_exists(&self, uid: &str) -> bool {
            translate_uid_to_device(uid).is_some()
        }

        fn virtual_in_use(&self) -> bool {
            crate::audio::hex_microphone::call_reading()
                || crate::audio::hex_microphone::call_using_virtual_mic()
        }

        fn virtual_ready(&self) -> bool {
            crate::audio::hex_microphone::sink_streaming() && self.device_exists(HEX_MICROPHONE_UID)
        }

        fn real_input_uids(&self) -> Vec<String> {
            use cpal::traits::DeviceTrait;
            let host = cpal::default_host();
            let Ok((devices, names)) = crate::audio::open::input_devices_of(&host) else {
                return Vec::new();
            };
            devices
                .iter()
                .zip(names.iter())
                .filter(|(_, name)| !is_hex_virtual_device_name(name))
                .filter_map(|(device, _)| device.id().ok().map(|id| id.id().to_owned()))
                .filter(|uid| uid != HEX_MICROPHONE_UID)
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct MockState {
        self_pid: i32,
        hardware_uid: Option<String>,
        hog_modes: HashMap<String, Option<i32>>,
        default_input: Option<String>,
        devices: Vec<String>,
        virtual_in_use: bool,
        error_after_write: bool,
        fail_hog_set: bool,
        fail_hog_release: bool,
        fail_default_set: bool,
        /// Default-input writes are accepted but land only when the test
        /// calls `land_default_switch`.
        delay_default_set: bool,
        pending_default: Option<String>,
        calls: Vec<String>,
    }

    #[derive(Clone)]
    struct MockHal {
        state: Arc<Mutex<MockState>>,
    }

    impl MockHal {
        fn new(state: MockState) -> (Self, Arc<Mutex<MockState>>) {
            let shared = Arc::new(Mutex::new(state));
            (
                Self {
                    state: shared.clone(),
                },
                shared,
            )
        }
    }

    impl MicMuteHal for MockHal {
        fn current_pid(&self) -> i32 {
            self.state.lock().unwrap().self_pid
        }

        fn active_hardware_input_uid(&self) -> Option<String> {
            self.state.lock().unwrap().hardware_uid.clone()
        }

        fn get_hog_mode(&self, device_uid: &str) -> Option<i32> {
            self.state
                .lock()
                .unwrap()
                .hog_modes
                .get(device_uid)
                .copied()
                .flatten()
        }

        /// CoreAudio's semantics: the written value is ignored. Free hog
        /// mode is taken by the caller, the caller's own is released, and
        /// another process's stays as it is.
        fn set_hog_mode(&mut self, device_uid: &str, pid: i32) -> Result<(), String> {
            let mut st = self.state.lock().unwrap();
            st.calls.push(format!("set_hog:{device_uid}:{pid}"));
            let Some(Some(current)) = st.hog_modes.get(device_uid).copied() else {
                return Err("audio device not found".into());
            };
            let self_pid = st.self_pid;
            let next = if current == -1 {
                if st.fail_hog_set {
                    return Err("hog mode refused".into());
                }
                self_pid
            } else if current == self_pid {
                if st.fail_hog_release {
                    return Err("hog release refused".into());
                }
                -1
            } else {
                current
            };
            st.hog_modes.insert(device_uid.to_owned(), Some(next));
            if st.error_after_write {
                return Err("driver reported an error after toggling".into());
            }
            Ok(())
        }

        fn default_input_uid(&self) -> Option<String> {
            self.state.lock().unwrap().default_input.clone()
        }

        fn set_default_input_uid(&mut self, device_uid: &str) -> Result<(), String> {
            let mut st = self.state.lock().unwrap();
            st.calls.push(format!("set_default:{device_uid}"));
            if st.fail_default_set {
                return Err("default input switch refused".into());
            }
            if !st.devices.iter().any(|device| device == device_uid) {
                return Err(format!("audio device not found: {device_uid}"));
            }
            if st.delay_default_set {
                st.pending_default = Some(device_uid.to_owned());
            } else {
                st.default_input = Some(device_uid.to_owned());
            }
            if st.error_after_write {
                return Err("driver reported an error after switching".into());
            }
            Ok(())
        }

        fn device_exists(&self, device_uid: &str) -> bool {
            self.state
                .lock()
                .unwrap()
                .devices
                .iter()
                .any(|d| d == device_uid)
        }

        fn real_input_uids(&self) -> Vec<String> {
            self.state
                .lock()
                .unwrap()
                .devices
                .iter()
                .filter(|device| *device != HEX_MICROPHONE_UID)
                .cloned()
                .collect()
        }

        fn virtual_in_use(&self) -> bool {
            self.state.lock().unwrap().virtual_in_use
        }
    }

    fn temp_token_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hex-mic-mute-{name}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.join(RESTORE_TOKEN_FILENAME)
    }

    fn wait_for(check: impl Fn() -> bool) {
        let start = std::time::Instant::now();
        while !check() {
            assert!(
                start.elapsed() < std::time::Duration::from_secs(3),
                "microphone did not converge"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    fn call_hardware(hog: bool) -> (MockHal, Arc<Mutex<MockState>>) {
        MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("Mic".into()),
            default_input: Some("Mic".into()),
            hog_modes: HashMap::from([("Mic".into(), hog.then_some(-1))]),
            devices: vec!["Mic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        })
    }

    #[test]
    fn an_active_virtual_call_never_loses_its_device_or_its_physical_source() {
        let path = temp_token_path("virtual_call");
        for default_virtual in [false, true] {
            let (hal, state) = call_hardware(true);
            {
                let mut s = state.lock().unwrap();
                s.virtual_in_use = !default_virtual;
                if default_virtual {
                    s.default_input = Some(HEX_MICROPHONE_UID.into());
                }
            }
            for _ in 0..100 {
                let guard = OtherAppsMicGuard::start(hal.clone(), Some(path.clone()), true);
                assert_eq!(guard.engaged(), &EngagedStrategy::None);
            }
            assert!(state.lock().unwrap().calls.is_empty());
            assert!(!path.exists());
        }
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_driver_error_after_engagement_still_restores_the_original_microphone() {
        for hog in [true, false] {
            let path = temp_token_path("post-write-error");
            let (hal, state) = call_hardware(hog);
            state.lock().unwrap().error_after_write = true;
            let guard = OtherAppsMicGuard::start(hal.clone(), Some(path.clone()), true);
            assert!(path.exists());
            assert_ne!(guard.engaged(), &EngagedStrategy::None);
            state.lock().unwrap().error_after_write = false;
            drop(guard);
            assert!(!path.exists());
            assert_eq!(hal.default_input_uid().as_deref(), Some("Mic"));
            if hog {
                assert_eq!(hal.get_hog_mode("Mic"), Some(-1));
            }
            let _ = fs::remove_dir_all(path.parent().unwrap());
        }
    }

    #[test]
    fn physical_release_retries_while_idle_without_a_restart_or_second_press() {
        for hog in [true, false] {
            let path = temp_token_path(if hog { "hog-retry" } else { "swap-retry" });
            let (hal, state) = call_hardware(hog);
            let (window, worker) = speech::with_worker(hal.clone(), path.clone());
            window.arm();
            window.intentional();
            wait_for(|| {
                if hog {
                    hal.get_hog_mode("Mic") == Some(4242)
                } else {
                    hal.default_input_uid().as_deref() == Some(HEX_MICROPHONE_UID)
                }
            });
            {
                let mut s = state.lock().unwrap();
                s.fail_hog_release = true;
                s.fail_default_set = true;
            }
            window.end();
            assert!(!window.active());
            wait_for(|| state.lock().unwrap().calls.len() >= 4);
            assert!(path.exists(), "must not forget an unconfirmed release");
            {
                let mut s = state.lock().unwrap();
                s.fail_hog_release = false;
                s.fail_default_set = false;
            }
            wait_for(|| !path.exists());
            assert_eq!(hal.default_input_uid().as_deref(), Some("Mic"));
            if hog {
                assert_eq!(hal.get_hog_mode("Mic"), Some(-1));
            }
            drop(window);
            worker.join().unwrap();
            let _ = fs::remove_dir_all(path.parent().unwrap());
        }
    }

    #[test]
    fn a_slow_driver_does_not_queue_late_mutes_after_a_burst() {
        let path = temp_token_path("burst");
        let (hal, state) = call_hardware(true);
        let (window, worker) = speech::with_worker(hal.clone(), path.clone());
        window.arm();
        window.intentional();
        wait_for(|| hal.get_hog_mode("Mic") == Some(4242));
        // Block the driver while holding the microphone, including the
        // read needed to release exclusive mode. Key-up must not block.
        let blocked = state.lock().unwrap();
        window.end();
        for _ in 0..10_000 {
            window.arm();
            window.intentional();
            assert!(window.active());
            window.end();
            assert!(!window.active());
        }
        drop(blocked);
        wait_for(|| !path.exists());
        drop(window);
        worker.join().unwrap();
        let s = state.lock().unwrap();
        assert_eq!(s.calls, ["set_hog:Mic:4242", "set_hog:Mic:-1"]);
        assert_eq!(s.hog_modes["Mic"], Some(-1));
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_late_default_swap_recovers_automatically_after_key_up() {
        let path = temp_token_path("async-swap");
        let (hal, state) = call_hardware(false);
        state.lock().unwrap().delay_default_set = true;
        let (window, worker) = speech::with_worker(hal.clone(), path.clone());
        window.arm();
        window.intentional();
        wait_for(|| state.lock().unwrap().pending_default.is_some());
        window.end();
        assert!(!window.active());
        std::thread::sleep(std::time::Duration::from_millis(65));
        {
            let mut s = state.lock().unwrap();
            s.default_input = s.pending_default.take();
            s.delay_default_set = false;
        }
        wait_for(|| hal.default_input_uid().as_deref() == Some("Mic") && !path.exists());
        drop(window);
        worker.join().unwrap();
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn accepted_but_unapplied_default_restore_is_not_success() {
        let path = temp_token_path("restore-readback");
        let (hal, state) = call_hardware(false);
        let (window, worker) = speech::with_worker(hal.clone(), path.clone());
        window.arm();
        window.intentional();
        wait_for(|| hal.default_input_uid().as_deref() == Some(HEX_MICROPHONE_UID));
        state.lock().unwrap().delay_default_set = true;
        window.end();
        wait_for(|| state.lock().unwrap().calls.len() >= 3);
        assert!(path.exists());
        state.lock().unwrap().delay_default_set = false;
        wait_for(|| !path.exists());
        assert_eq!(hal.default_input_uid().as_deref(), Some("Mic"));
        drop(window);
        worker.join().unwrap();
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn setting_default_is_on() {
        let settings = crate::app_settings::AppSettings::default();
        assert!(
            settings.mute_other_apps_mic_while_dictating,
            "mute_other_apps_mic_while_dictating must default to true"
        );
    }

    #[test]
    fn setting_off_engages_nothing_and_writes_no_token() {
        let token_path = temp_token_path("off");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("BuiltInMicrophoneDevice".into()),
            hog_modes: HashMap::from([("BuiltInMicrophoneDevice".into(), Some(-1))]),
            default_input: Some("BuiltInMicrophoneDevice".into()),
            devices: vec!["BuiltInMicrophoneDevice".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });

        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), false);
        assert_eq!(guard.engaged(), &EngagedStrategy::None);
        assert!(state.lock().unwrap().calls.is_empty());
        assert!(!token_path.exists());
        drop(guard);
        assert!(state.lock().unwrap().calls.is_empty());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn hog_mode_engages_on_hardware_mic_and_drop_restores_previous_state() {
        let token_path = temp_token_path("hog-drop");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("USB-Mic-UID".into()),
            hog_modes: HashMap::from([("USB-Mic-UID".into(), Some(-1))]),
            default_input: Some("USB-Mic-UID".into()),
            devices: vec!["USB-Mic-UID".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });

        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert_eq!(
            guard.engaged(),
            &EngagedStrategy::HogMode {
                device_uid: "USB-Mic-UID".into(),
                previous_pid: -1,
            }
        );
        assert_eq!(
            state.lock().unwrap().hog_modes.get("USB-Mic-UID"),
            Some(&Some(4242))
        );
        assert!(
            token_path.exists(),
            "restore token must exist while engaged"
        );

        // Drop simulates end of dictation or cancellation.
        drop(guard);
        assert_eq!(
            state.lock().unwrap().hog_modes.get("USB-Mic-UID"),
            Some(&Some(-1)),
            "hog mode must be restored to -1 on drop"
        );
        assert!(
            !token_path.exists(),
            "restore token must be removed after successful restore"
        );
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn fallback_swaps_default_input_to_silent_hex_mic_when_hog_mode_unsupported() {
        let token_path = temp_token_path("fallback");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("Virtual-Friendly-Mic".into()),
            hog_modes: HashMap::from([("Virtual-Friendly-Mic".into(), None)]),
            default_input: Some("Virtual-Friendly-Mic".into()),
            devices: vec!["Virtual-Friendly-Mic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });

        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert_eq!(
            guard.engaged(),
            &EngagedStrategy::DefaultInputSwap {
                previous_default_uid: "Virtual-Friendly-Mic".into(),
            }
        );
        {
            let st = state.lock().unwrap();
            assert_eq!(st.default_input.as_deref(), Some(HEX_MICROPHONE_UID));
        }
        assert!(token_path.exists());

        drop(guard);
        {
            let st = state.lock().unwrap();
            assert_eq!(st.default_input.as_deref(), Some("Virtual-Friendly-Mic"));
        }
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn crash_recovery_restores_from_token_on_next_launch() {
        let token_path = temp_token_path("crash-hog");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 9001,
            hardware_uid: Some("BuiltInMic".into()),
            hog_modes: HashMap::from([("BuiltInMic".into(), Some(-1))]),
            default_input: Some("BuiltInMic".into()),
            devices: vec!["BuiltInMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });

        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert!(token_path.exists());
        // Simulate process crash (SIGKILL) — Drop never runs!
        guard.simulate_crash();
        assert_eq!(
            state.lock().unwrap().hog_modes.get("BuiltInMic"),
            Some(&Some(9001))
        );
        // CoreAudio releases a dead process's hog mode.
        state
            .lock()
            .unwrap()
            .hog_modes
            .insert("BuiltInMic".into(), Some(-1));

        // Next launch: a new PID clears the token without touching hog mode
        // (writing it now would take hog mode for the new process).
        state.lock().unwrap().self_pid = 9002;
        state.lock().unwrap().calls.clear();
        let mut launch_hal = MockHal {
            state: state.clone(),
        };
        assert!(recover_stale(&mut launch_hal, &token_path));
        assert_eq!(
            state.lock().unwrap().hog_modes.get("BuiltInMic"),
            Some(&Some(-1))
        );
        assert!(state.lock().unwrap().calls.is_empty());
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn crash_recovery_restores_default_input_swap_and_retries_if_restore_fails() {
        let token_path = temp_token_path("crash-fallback");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 5555,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });

        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some(HEX_MICROPHONE_UID)
        );
        // Simulate crash mid-dictation.
        guard.simulate_crash();

        // First relaunch: HAL fails to restore — token must be kept for retry!
        state.lock().unwrap().fail_default_set = true;
        let mut launch_hal = MockHal {
            state: state.clone(),
        };
        assert!(!restore_from_token(&mut launch_hal, &token_path));
        assert!(
            token_path.exists(),
            "token must remain on disk when restore fails"
        );

        // Second relaunch: HAL succeeds — default input restored and token cleared.
        state.lock().unwrap().fail_default_set = false;
        assert!(restore_from_token(&mut launch_hal, &token_path));
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("RealMic")
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn hex_microphone_uid_is_never_recorded_as_hardware_capture_device() {
        set_active_capture_device_uid(Some("RealHardwareMic"), "MacBook Pro Microphone");
        assert_eq!(
            active_capture_device_uid().as_deref(),
            Some("RealHardwareMic")
        );
        set_active_capture_device_uid(Some(HEX_MICROPHONE_UID), "Hex Microphone");
        assert_eq!(active_capture_device_uid(), None);
    }

    #[test]
    fn hog_release_does_not_retake_hog_mode_that_was_already_released() {
        // The device dropped Hex's hog mode mid-dictation (reconfigured,
        // coreaudiod restarted). Writing the toggle at the end would take it
        // again and keep every other app off the microphone.
        let token_path = temp_token_path("hog-lost");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("USB-Mic-UID".into()),
            hog_modes: HashMap::from([("USB-Mic-UID".into(), Some(-1))]),
            default_input: Some("USB-Mic-UID".into()),
            devices: vec!["USB-Mic-UID".into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert!(matches!(guard.engaged(), EngagedStrategy::HogMode { .. }));
        state
            .lock()
            .unwrap()
            .hog_modes
            .insert("USB-Mic-UID".into(), Some(-1));

        drop(guard);
        assert_eq!(
            state.lock().unwrap().hog_modes.get("USB-Mic-UID"),
            Some(&Some(-1)),
            "hog mode must stay free"
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn hog_owned_by_another_process_at_the_end_is_left_alone() {
        let token_path = temp_token_path("hog-other");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("USB-Mic-UID".into()),
            hog_modes: HashMap::from([("USB-Mic-UID".into(), Some(-1))]),
            devices: vec!["USB-Mic-UID".into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        state
            .lock()
            .unwrap()
            .hog_modes
            .insert("USB-Mic-UID".into(), Some(777));
        state.lock().unwrap().calls.clear();
        drop(guard);
        assert!(state.lock().unwrap().calls.is_empty());
        assert_eq!(
            state.lock().unwrap().hog_modes.get("USB-Mic-UID"),
            Some(&Some(777))
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn failed_restore_is_retried_before_the_next_dictation_and_never_overwritten() {
        // Dictation 1 falls back to the swap (another app holds hog mode) and
        // its restore fails. Dictation 2 could take hog mode: before, it
        // overwrote the token, so the original default input was lost and
        // stayed on the silent Hex Microphone for good.
        let token_path = temp_token_path("retry");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::from([("RealMic".into(), Some(777))]),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let first = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        assert!(matches!(
            first.engaged(),
            EngagedStrategy::DefaultInputSwap { .. }
        ));
        state.lock().unwrap().fail_default_set = true;
        drop(first);
        assert!(token_path.exists(), "a failed restore keeps its token");
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some(HEX_MICROPHONE_UID)
        );

        // The other app let go of hog mode, and restores work again.
        {
            let mut st = state.lock().unwrap();
            st.fail_default_set = false;
            st.hog_modes.insert("RealMic".into(), Some(-1));
        }
        let second = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("RealMic"),
            "the earlier swap is undone before engaging again"
        );
        assert!(matches!(second.engaged(), EngagedStrategy::HogMode { .. }));
        drop(second);
        let st = state.lock().unwrap();
        assert_eq!(st.default_input.as_deref(), Some("RealMic"));
        assert_eq!(st.hog_modes.get("RealMic"), Some(&Some(-1)));
        drop(st);
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn a_still_failing_restore_blocks_new_engagement_and_keeps_its_token() {
        let token_path = temp_token_path("still-failing");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::from([("RealMic".into(), Some(777))]),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let first = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        state.lock().unwrap().fail_default_set = true;
        drop(first);
        let before = fs::read(&token_path).unwrap();

        state
            .lock()
            .unwrap()
            .hog_modes
            .insert("RealMic".into(), Some(-1));
        let second = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert_eq!(second.engaged(), &EngagedStrategy::None);
        assert_eq!(fs::read(&token_path).unwrap(), before, "token unchanged");
        assert_eq!(
            state.lock().unwrap().hog_modes.get("RealMic"),
            Some(&Some(-1))
        );
        drop(second);
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn restore_uses_the_capture_microphone_when_the_previous_default_is_gone() {
        let token_path = temp_token_path("gone");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("BuiltInMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("AirPods".into()),
            devices: vec![
                "BuiltInMic".into(),
                "AirPods".into(),
                HEX_MICROPHONE_UID.into(),
            ],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert!(matches!(
            guard.engaged(),
            EngagedStrategy::DefaultInputSwap { .. }
        ));
        // The AirPods disconnect mid-dictation.
        state.lock().unwrap().devices.retain(|d| d != "AirPods");
        drop(guard);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("BuiltInMic")
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn a_default_input_the_user_changed_during_the_dictation_is_kept() {
        let token_path = temp_token_path("user-changed");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec![
                "RealMic".into(),
                "StudioMic".into(),
                HEX_MICROPHONE_UID.into(),
            ],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        state.lock().unwrap().default_input = Some("StudioMic".into());
        drop(guard);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("StudioMic")
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn launch_recovery_leaves_a_live_guards_token_alone() {
        // The listener restarts (and runs launch recovery) while a dictation
        // still mutes: recovery must not undo the live mute.
        let token_path = temp_token_path("live");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        let mut relaunch = hal;
        assert!(recover_stale(&mut relaunch, &token_path));
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some(HEX_MICROPHONE_UID),
            "still muted"
        );
        assert!(token_path.exists());
        drop(guard);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("RealMic")
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn quitting_undoes_a_swap_whose_guard_never_dropped() {
        let token_path = temp_token_path("exit");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        let mut exiting = hal;
        restore_before_exit(&mut exiting, &token_path);
        let st = state.lock().unwrap();
        assert_eq!(st.default_input.as_deref(), Some("RealMic"));
        drop(st);
        assert!(!token_path.exists());
        // `_exit` follows; the guard never drops.
        guard.simulate_crash();
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn quitting_never_toggles_hog_mode() {
        let token_path = temp_token_path("exit-hog");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::from([("RealMic".into(), Some(-1))]),
            devices: vec!["RealMic".into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        state.lock().unwrap().calls.clear();
        let mut exiting = hal;
        restore_before_exit(&mut exiting, &token_path);
        assert!(state.lock().unwrap().calls.is_empty());
        drop(guard);
        assert_eq!(
            state.lock().unwrap().hog_modes.get("RealMic"),
            Some(&Some(-1))
        );
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn the_swap_needs_a_restore_token() {
        // Nothing undoes a swap if Hex dies without a token, so no token, no
        // swap.
        let dir = temp_token_path("no-token").parent().unwrap().to_path_buf();
        let blocker = dir.join("not-a-dir");
        fs::write(&blocker, b"file").unwrap();
        let token_path = blocker.join(RESTORE_TOKEN_FILENAME);
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path), true);
        assert_eq!(guard.engaged(), &EngagedStrategy::None);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("RealMic")
        );
        drop(guard);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn an_unreadable_default_input_keeps_the_token() {
        let token_path = temp_token_path("unreadable");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert!(matches!(
            guard.engaged(),
            EngagedStrategy::DefaultInputSwap { .. }
        ));
        // CoreAudio can't answer for a moment: that is not proof the user
        // moved the default elsewhere.
        state.lock().unwrap().default_input = None;
        drop(guard);
        assert!(token_path.exists(), "the only recovery record survives");
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn no_guard_engages_once_quitting_restored() {
        // A dictation that starts while Hex quits must not swap the default
        // input after the quit already restored it.
        let token_path = temp_token_path("quit-fence");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            ..Default::default()
        });
        let mut quitting_hal = hal.clone();
        restore_before_exit(&mut quitting_hal, &token_path);
        let late = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        assert_eq!(late.engaged(), &EngagedStrategy::None);
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("RealMic")
        );
        drop(late);
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn an_unreadable_hog_owner_keeps_cleanup_armed() {
        // The claim succeeded but the owner can't be read back, and then
        // can't be read at the release either: the token stays so a later
        // check (next dictation, launch) can give hog mode back.
        let token_path = temp_token_path("hog-unreadable");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("USB-Mic-UID".into()),
            hog_modes: HashMap::from([("USB-Mic-UID".into(), Some(-1))]),
            devices: vec!["USB-Mic-UID".into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        assert!(matches!(guard.engaged(), EngagedStrategy::HogMode { .. }));
        // Reads start failing (the mock reports no owner) while Hex holds it.
        let held = state
            .lock()
            .unwrap()
            .hog_modes
            .insert("USB-Mic-UID".into(), None);
        assert_eq!(held, Some(Some(4242)));
        drop(guard);
        assert!(token_path.exists(), "an unproven release keeps its token");

        // Reads work again: the next check releases Hex's hog mode.
        state
            .lock()
            .unwrap()
            .hog_modes
            .insert("USB-Mic-UID".into(), Some(4242));
        let mut later = hal;
        assert!(recover_stale(&mut later, &token_path));
        assert_eq!(
            state.lock().unwrap().hog_modes.get("USB-Mic-UID"),
            Some(&Some(-1))
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn a_hog_token_for_an_unplugged_device_is_cleared() {
        let token_path = temp_token_path("hog-unplugged");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("USB-Mic-UID".into()),
            hog_modes: HashMap::from([("USB-Mic-UID".into(), Some(-1))]),
            devices: vec!["USB-Mic-UID".into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal, Some(token_path.clone()), true);
        {
            let mut st = state.lock().unwrap();
            st.devices.clear();
            st.hog_modes.remove("USB-Mic-UID");
        }
        drop(guard);
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn a_crash_recovery_with_the_old_default_gone_picks_another_real_input() {
        // The USB mic was both the default and the capture device and got
        // unplugged; at the next launch nothing is being captured yet.
        let token_path = temp_token_path("stand-in");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("USB-Mic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("USB-Mic".into()),
            devices: vec![
                "USB-Mic".into(),
                "BuiltInMicrophoneDevice".into(),
                HEX_MICROPHONE_UID.into(),
            ],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        guard.simulate_crash();
        {
            let mut st = state.lock().unwrap();
            st.devices.retain(|d| d != "USB-Mic");
            st.hardware_uid = None;
            st.self_pid = 5151;
        }
        let mut launch = hal;
        assert!(recover_stale(&mut launch, &token_path));
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("BuiltInMicrophoneDevice")
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn an_earlier_processes_hog_token_never_blocks_muting() {
        // The previous Hex died holding hog mode; CoreAudio freed it, but the
        // device now answers no owner at all. That token must not keep every
        // later dictation from muting.
        let token_path = temp_token_path("dead-owner");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 9001,
            hardware_uid: Some("USB-Mic-UID".into()),
            hog_modes: HashMap::from([("USB-Mic-UID".into(), Some(-1))]),
            devices: vec!["USB-Mic-UID".into()],
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        guard.simulate_crash();
        {
            let mut st = state.lock().unwrap();
            st.self_pid = 9002;
            st.hog_modes.insert("USB-Mic-UID".into(), None);
        }
        let mut launch = hal;
        assert!(recover_stale(&mut launch, &token_path));
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }

    #[test]
    fn a_swap_that_lands_after_the_restore_is_still_undone() {
        let token_path = temp_token_path("late-swap");
        let (hal, state) = MockHal::new(MockState {
            self_pid: 4242,
            hardware_uid: Some("RealMic".into()),
            hog_modes: HashMap::new(),
            default_input: Some("RealMic".into()),
            devices: vec!["RealMic".into(), HEX_MICROPHONE_UID.into()],
            delay_default_set: true,
            ..Default::default()
        });
        let guard = OtherAppsMicGuard::start(hal.clone(), Some(token_path.clone()), true);
        assert!(matches!(
            guard.engaged(),
            EngagedStrategy::DefaultInputSwap { .. }
        ));
        // A short dictation ends before the switch lands.
        drop(guard);
        assert!(token_path.exists(), "an unconfirmed swap keeps its token");
        {
            let mut st = state.lock().unwrap();
            st.delay_default_set = false;
            st.default_input = st.pending_default.take();
        }
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some(HEX_MICROPHONE_UID)
        );
        // The next check (dictation, quit, launch) undoes the late switch.
        let mut later = hal;
        assert!(recover_stale(&mut later, &token_path));
        assert_eq!(
            state.lock().unwrap().default_input.as_deref(),
            Some("RealMic")
        );
        assert!(!token_path.exists());
        let _ = fs::remove_dir_all(token_path.parent().unwrap());
    }
}
