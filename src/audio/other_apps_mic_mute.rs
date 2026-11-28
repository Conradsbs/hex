//! Mutes other applications' microphones while Hex is dictating on macOS,
//! keeping Hex's own capture running on the real hardware input device.
//!
//! Strategy:
//! 1. Primary: claim CoreAudio hog mode (`kAudioDevicePropertyHogMode`) on the
//!    real hardware input device Hex is capturing from, setting the hog PID to
//!    Hex's own PID so other processes lose exclusive access while Hex keeps
//!    capturing. Restore to the previous hog PID (`-1`) on drop/cancel.
//! 2. Fallback (if the device does not support hog mode or hog acquisition
//!    fails): switch the system default input device to the silent virtual
//!    device (`anomaly.hex.microphone`, silenced during this window) while Hex
//!    keeps capturing from the real hardware device by UID. Restore the
//!    previous default input on drop/cancel.
//!
//! Crash/cancel safety:
//! Before mutating CoreAudio state, a small restore token is written under
//! Application Support (`mic-mute-restore.json`). Normal teardown removes the
//! token only after the HAL restore succeeds; if a previous run died
//! mid-dictation, launch-time recovery reads the token and restores the
//! previous state.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, RwLock};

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

    /// Silences or un-silences Hex Microphone's audio sink output during the
    /// fallback default-input swap window.
    fn set_virtual_mic_silence(&mut self, _silent: bool) {}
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

/// RAII guard that mutes other apps' microphones on construction and restores
/// the previous HAL state on `Drop` (including cancel or panic unwind).
pub(crate) struct OtherAppsMicGuard<H: MicMuteHal> {
    hal: H,
    token_path: Option<PathBuf>,
    engaged: EngagedStrategy,
}

impl<H: MicMuteHal> OtherAppsMicGuard<H> {
    /// Engages other-apps microphone muting if `enabled` is true.
    /// When `enabled` is false, performs no HAL calls and writes no token.
    pub(crate) fn start(mut hal: H, token_path: Option<PathBuf>, enabled: bool) -> Self {
        if !enabled {
            return Self {
                hal,
                token_path,
                engaged: EngagedStrategy::None,
            };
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
                return Self {
                    hal,
                    token_path,
                    engaged: EngagedStrategy::None,
                };
            }
            if prev_pid == -1 {
                let token = RestoreToken::HogMode {
                    device_uid: hardware_uid.clone(),
                    previous_pid: prev_pid,
                    owner_pid: self_pid,
                };
                write_token(token_path.as_deref(), &token);
                match hal.set_hog_mode(&hardware_uid, self_pid) {
                    Ok(()) if hal.get_hog_mode(&hardware_uid) == Some(self_pid) => {
                        tracing::info!(
                            device_uid = %hardware_uid,
                            "claimed hog mode on hardware input to mute other apps while dictating"
                        );
                        return Self {
                            hal,
                            token_path,
                            engaged: EngagedStrategy::HogMode {
                                device_uid: hardware_uid,
                                previous_pid: prev_pid,
                            },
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
        if hal.device_exists(HEX_MICROPHONE_UID)
            && let Some(prev_default) = hal.default_input_uid()
            && prev_default != HEX_MICROPHONE_UID
        {
            let token = RestoreToken::DefaultInputSwap {
                previous_default_uid: prev_default.clone(),
                owner_pid: self_pid,
            };
            write_token(token_path.as_deref(), &token);
            hal.set_virtual_mic_silence(true);
            match hal.set_default_input_uid(HEX_MICROPHONE_UID) {
                Ok(()) => {
                    tracing::info!(
                        previous_default = %prev_default,
                        "switched system default input to silent Hex Microphone while dictating"
                    );
                    return Self {
                        hal,
                        token_path,
                        engaged: EngagedStrategy::DefaultInputSwap {
                            previous_default_uid: prev_default,
                        },
                    };
                }
                Err(error) => {
                    hal.set_virtual_mic_silence(false);
                    remove_token(token_path.as_deref());
                    tracing::warn!(
                        %error,
                        "could not switch system default input to Hex Microphone while dictating"
                    );
                }
            }
        }

        Self {
            hal,
            token_path,
            engaged: EngagedStrategy::None,
        }
    }

    #[cfg(test)]
    pub(crate) fn engaged(&self) -> &EngagedStrategy {
        &self.engaged
    }

    fn restore(&mut self) {
        let engaged = std::mem::replace(&mut self.engaged, EngagedStrategy::None);
        match engaged {
            EngagedStrategy::HogMode {
                device_uid,
                previous_pid,
            } => match self.hal.set_hog_mode(&device_uid, previous_pid) {
                Ok(()) => {
                    tracing::info!(
                        device_uid = %device_uid,
                        previous_pid,
                        "released hog mode on hardware input after dictating"
                    );
                    remove_token(self.token_path.as_deref());
                }
                Err(error) => {
                    tracing::warn!(
                        device_uid = %device_uid,
                        %error,
                        "could not release hog mode after dictating; keeping restore token for next launch"
                    );
                }
            },
            EngagedStrategy::DefaultInputSwap {
                previous_default_uid,
            } => {
                self.hal.set_virtual_mic_silence(false);
                match self.hal.set_default_input_uid(&previous_default_uid) {
                    Ok(()) => {
                        tracing::info!(
                            device_uid = %previous_default_uid,
                            "restored previous system default input after dictating"
                        );
                        remove_token(self.token_path.as_deref());
                    }
                    Err(error) => {
                        tracing::warn!(
                            device_uid = %previous_default_uid,
                            %error,
                            "could not restore system default input after dictating; keeping restore token for next launch"
                        );
                    }
                }
            }
            EngagedStrategy::None => {}
        }
    }
}

impl<H: MicMuteHal> Drop for OtherAppsMicGuard<H> {
    fn drop(&mut self) {
        self.restore();
    }
}

/// Restores microphone state left behind by a previous Hex run that crashed or
/// was force-killed mid-dictation. Removes the token only if restoration
/// succeeds (or is no longer needed); on failure, logs a warning and keeps the
/// token so the next launch retries.
pub(crate) fn restore_from_token<H: MicMuteHal>(hal: &mut H, token_path: &Path) -> bool {
    let Ok(bytes) = fs::read(token_path) else {
        return true;
    };
    let token: RestoreToken = match serde_json::from_slice(&bytes) {
        Ok(token) => token,
        Err(error) => {
            tracing::warn!(
                %error,
                path = %token_path.display(),
                "ignoring malformed mic-mute restore token"
            );
            remove_token(Some(token_path));
            return true;
        }
    };
    let restored = match token {
        RestoreToken::HogMode {
            device_uid,
            previous_pid,
            owner_pid,
        } => {
            let current = hal.get_hog_mode(&device_uid);
            let self_pid = hal.current_pid();
            match current {
                Some(pid) if pid == owner_pid || pid == self_pid => {
                    match hal.set_hog_mode(&device_uid, previous_pid) {
                        Ok(()) => {
                            tracing::info!(
                                device_uid = %device_uid,
                                "recovered stale hog mode left by previous Hex session"
                            );
                            true
                        }
                        Err(error) => {
                            tracing::warn!(
                                device_uid = %device_uid,
                                %error,
                                "could not recover stale hog mode; will retry on next launch"
                            );
                            false
                        }
                    }
                }
                // Already released by CoreAudio on process exit, device
                // unplugged, or owned by an unrelated process.
                _ => true,
            }
        }
        RestoreToken::DefaultInputSwap {
            previous_default_uid,
            ..
        } => {
            hal.set_virtual_mic_silence(false);
            if hal.default_input_uid().as_deref() == Some(HEX_MICROPHONE_UID) {
                match hal.set_default_input_uid(&previous_default_uid) {
                    Ok(()) => {
                        tracing::info!(
                            device_uid = %previous_default_uid,
                            "recovered system default input left on Hex Microphone by previous session"
                        );
                        true
                    }
                    Err(error) => {
                        tracing::warn!(
                            device_uid = %previous_default_uid,
                            %error,
                            "could not recover system default input; will retry on next launch"
                        );
                        false
                    }
                }
            } else {
                true
            }
        }
    };
    if restored {
        remove_token(Some(token_path));
    }
    restored
}

#[cfg(target_os = "macos")]
pub(crate) fn default_token_path() -> Option<PathBuf> {
    crate::app_paths::support_dir()
        .ok()
        .map(|dir| dir.join(RESTORE_TOKEN_FILENAME))
}

fn write_token(path: Option<&Path>, token: &RestoreToken) {
    let Some(path) = path else {
        return;
    };
    if let Some(parent) = path.parent() {
        let _ = crate::app_paths::create_private_dir(parent);
    }
    let Ok(bytes) = serde_json::to_vec(token) else {
        return;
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
    }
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
pub(crate) struct NativeMacMicMuteHal;

#[cfg(target_os = "macos")]
pub(crate) type NativeGuard = OtherAppsMicGuard<NativeMacMicMuteHal>;

#[cfg(target_os = "macos")]
pub(crate) fn start_native(enabled: bool) -> NativeGuard {
    OtherAppsMicGuard::start(NativeMacMicMuteHal, default_token_path(), enabled)
}

#[cfg(target_os = "macos")]
pub(crate) fn restore_on_launch_native() {
    if let Some(path) = default_token_path() {
        let mut hal = NativeMacMicMuteHal;
        let _ = restore_from_token(&mut hal, &path);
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
    use crate::audio::hex_microphone::HEX_MICROPHONE_UID;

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

        fn set_virtual_mic_silence(&mut self, silent: bool) {
            crate::audio::hex_microphone::set_silenced_for_mic_mute(silent);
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
        virtual_mic_silenced: bool,
        fail_hog_set: bool,
        fail_hog_release: bool,
        fail_default_set: bool,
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

        fn set_hog_mode(&mut self, device_uid: &str, pid: i32) -> Result<(), String> {
            let mut st = self.state.lock().unwrap();
            st.calls.push(format!("set_hog:{device_uid}:{pid}"));
            if pid != -1 && st.fail_hog_set {
                return Err("hog mode refused".into());
            }
            if pid == -1 && st.fail_hog_release {
                return Err("hog release refused".into());
            }
            st.hog_modes.insert(device_uid.to_owned(), Some(pid));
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
            st.default_input = Some(device_uid.to_owned());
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

        fn set_virtual_mic_silence(&mut self, silent: bool) {
            let mut st = self.state.lock().unwrap();
            st.virtual_mic_silenced = silent;
            st.calls.push(format!("silence:{silent}"));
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
            assert!(st.virtual_mic_silenced);
        }
        assert!(token_path.exists());

        drop(guard);
        {
            let st = state.lock().unwrap();
            assert_eq!(st.default_input.as_deref(), Some("Virtual-Friendly-Mic"));
            assert!(!st.virtual_mic_silenced);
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
        std::mem::forget(guard);
        assert_eq!(
            state.lock().unwrap().hog_modes.get("BuiltInMic"),
            Some(&Some(9001))
        );

        // Next launch: new PID restores from token.
        state.lock().unwrap().self_pid = 9002;
        let mut launch_hal = MockHal {
            state: state.clone(),
        };
        assert!(restore_from_token(&mut launch_hal, &token_path));
        assert_eq!(
            state.lock().unwrap().hog_modes.get("BuiltInMic"),
            Some(&Some(-1))
        );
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
        std::mem::forget(guard);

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
}
