//! Secure storage for cloud transcription provider API keys.
//!
//! - macOS: Keychain via `security-framework` generic passwords (never in
//!   `settings.json`).
//! - Linux and Windows: private 0600 key files under Hex's support directory
//!   (`<support_dir>/secrets/<provider>.key`), never in `settings.json`.
//!
//! All production callers go through [`SecretStore`] so tests can inject an
//! in-memory mock without touching the OS keychain or filesystem.

use std::fmt;
#[cfg(test)]
use std::fs;
#[cfg(test)]
use std::path::PathBuf;

use super::CloudProvider;

/// A secret API key whose `Debug` and `Display` implementations always redact
/// its contents so it can never accidentally leak into logs or error reports.
#[derive(Clone, Eq, PartialEq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Mockable secret storage seam for cloud STT API keys.
pub trait SecretStore: Send + Sync {
    fn get(&self, provider: CloudProvider) -> Result<Option<SecretString>, String>;
    fn set(&self, provider: CloudProvider, secret: &SecretString) -> Result<(), String>;
    fn delete(&self, provider: CloudProvider) -> Result<(), String>;

    fn has_key(&self, provider: CloudProvider) -> bool {
        self.get(provider)
            .ok()
            .flatten()
            .is_some_and(|secret| !secret.is_empty())
    }
}

/// The platform-native secret store: macOS Keychain, or 0600 files under the
/// Hex support directory on Linux and Windows.
#[derive(Clone, Copy, Debug, Default)]
pub struct OsSecretStore;

#[cfg(target_os = "macos")]
mod platform {
    use security_framework::passwords::{
        delete_generic_password, get_generic_password, set_generic_password,
    };

    use super::{CloudProvider, SecretString};

    fn service_name() -> &'static str {
        if crate::app_paths::is_macos_test_build() {
            "anomaly.hex.cloud-stt-test"
        } else {
            "anomaly.hex.cloud-stt"
        }
    }

    pub(super) fn get(provider: CloudProvider) -> Result<Option<SecretString>, String> {
        const ERR_SEC_ITEM_NOT_FOUND: i32 = -25300;
        match get_generic_password(service_name(), provider.keychain_account()) {
            Ok(bytes) => {
                let text = String::from_utf8(bytes)
                    .map_err(|_| "Keychain entry contains invalid UTF-8".to_string())?;
                let trimmed = text.trim().to_owned();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(SecretString::new(trimmed)))
                }
            }
            Err(error) if error.code() == ERR_SEC_ITEM_NOT_FOUND => Ok(None),
            Err(error) => Err(format!(
                "could not read {} API key from Keychain (code {})",
                provider.display_name(),
                error.code()
            )),
        }
    }

    pub(super) fn set(provider: CloudProvider, secret: &SecretString) -> Result<(), String> {
        let trimmed = secret.expose().trim();
        if trimmed.is_empty() {
            return delete(provider);
        }
        set_generic_password(
            service_name(),
            provider.keychain_account(),
            trimmed.as_bytes(),
        )
        .map_err(|error| {
            format!(
                "could not save {} API key to Keychain (code {})",
                provider.display_name(),
                error.code()
            )
        })
    }

    pub(super) fn delete(provider: CloudProvider) -> Result<(), String> {
        const ERR_SEC_ITEM_NOT_FOUND: i32 = -25300;
        match delete_generic_password(service_name(), provider.keychain_account()) {
            Ok(()) => Ok(()),
            Err(error) if error.code() == ERR_SEC_ITEM_NOT_FOUND => Ok(()),
            Err(error) => Err(format!(
                "could not delete {} API key from Keychain (code {})",
                provider.display_name(),
                error.code()
            )),
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use std::fs;
    use std::io::Write;
    use std::path::PathBuf;

    use super::{CloudProvider, SecretString};

    fn key_path(provider: CloudProvider) -> Result<PathBuf, String> {
        let dir = crate::app_paths::support_dir()
            .map_err(|error| format!("support directory unavailable: {error}"))?
            .join("secrets");
        Ok(dir.join(format!("{}.key", provider.keychain_account())))
    }

    pub(super) fn get(provider: CloudProvider) -> Result<Option<SecretString>, String> {
        let path = key_path(provider)?;
        match fs::read_to_string(&path) {
            Ok(text) => {
                let trimmed = text.trim().to_owned();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(SecretString::new(trimmed)))
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!(
                "could not read {} API key file: {error}",
                provider.display_name()
            )),
        }
    }

    pub(super) fn set(provider: CloudProvider, secret: &SecretString) -> Result<(), String> {
        let trimmed = secret.expose().trim();
        if trimmed.is_empty() {
            return delete(provider);
        }
        let path = key_path(provider)?;
        if let Some(dir) = path.parent() {
            crate::app_paths::create_private_dir(dir)
                .map_err(|error| format!("could not create private secrets folder: {error}"))?;
        }
        let tmp = path.with_extension("key.tmp");
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options
            .open(&tmp)
            .map_err(|error| format!("could not write secret file: {error}"))?;
        file.write_all(trimmed.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(|error| format!("could not flush secret file: {error}"))?;
        drop(file);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        }
        fs::rename(&tmp, &path).map_err(|error| {
            let _ = fs::remove_file(&tmp);
            format!("could not install secret file: {error}")
        })
    }

    pub(super) fn delete(provider: CloudProvider) -> Result<(), String> {
        let path = key_path(provider)?;
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!(
                "could not delete {} API key file: {error}",
                provider.display_name()
            )),
        }
    }
}

impl SecretStore for OsSecretStore {
    fn get(&self, provider: CloudProvider) -> Result<Option<SecretString>, String> {
        platform::get(provider)
    }

    fn set(&self, provider: CloudProvider, secret: &SecretString) -> Result<(), String> {
        platform::set(provider, secret)
    }

    fn delete(&self, provider: CloudProvider) -> Result<(), String> {
        platform::delete(provider)
    }
}

/// File-backed 0600 secret store rooted at a custom directory, used directly in
/// tests to verify file permissions without touching user config.
#[cfg(test)]
pub struct DirSecretStore {
    root: PathBuf,
}

#[cfg(test)]
impl DirSecretStore {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn path_for(&self, provider: CloudProvider) -> PathBuf {
        self.root
            .join(format!("{}.key", provider.keychain_account()))
    }
}

#[cfg(test)]
impl SecretStore for DirSecretStore {
    fn get(&self, provider: CloudProvider) -> Result<Option<SecretString>, String> {
        let path = self.path_for(provider);
        match fs::read_to_string(&path) {
            Ok(text) => {
                let trimmed = text.trim().to_owned();
                Ok((!trimmed.is_empty()).then(|| SecretString::new(trimmed)))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    fn set(&self, provider: CloudProvider, secret: &SecretString) -> Result<(), String> {
        if secret.is_empty() {
            return self.delete(provider);
        }
        crate::app_paths::create_private_dir(&self.root).map_err(|e| e.to_string())?;
        let path = self.path_for(provider);
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&path).map_err(|e| e.to_string())?;
        std::io::Write::write_all(&mut file, secret.expose().trim().as_bytes())
            .map_err(|e| e.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }

    fn delete(&self, provider: CloudProvider) -> Result<(), String> {
        let path = self.path_for(provider);
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

#[cfg(test)]
thread_local! {
    static TEST_STORE: std::cell::RefCell<Option<std::sync::Arc<dyn SecretStore>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub fn set_test_secret_store(store: Option<std::sync::Arc<dyn SecretStore>>) {
    TEST_STORE.with(|cell| *cell.borrow_mut() = store);
}

pub fn get_api_key(provider: CloudProvider) -> Result<Option<SecretString>, String> {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.get(provider);
    }
    OsSecretStore.get(provider)
}

pub fn set_api_key(provider: CloudProvider, key: &str) -> Result<(), String> {
    let secret = SecretString::new(key.trim());
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return if secret.is_empty() {
            store.delete(provider)
        } else {
            store.set(provider, &secret)
        };
    }
    if secret.is_empty() {
        OsSecretStore.delete(provider)
    } else {
        OsSecretStore.set(provider, &secret)
    }
}

pub fn delete_api_key(provider: CloudProvider) -> Result<(), String> {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.delete(provider);
    }
    OsSecretStore.delete(provider)
}

pub fn has_api_key(provider: CloudProvider) -> bool {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.has_key(provider);
    }
    OsSecretStore.has_key(provider)
}
