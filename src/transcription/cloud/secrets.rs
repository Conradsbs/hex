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
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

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

    #[cfg(test)]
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

    /// Whether the key is stored, from the item's attributes alone. Reading
    /// attributes never decrypts the password, so it never raises the
    /// Keychain access prompt the password read can (after the app's
    /// signature changes); views that only ask whether a key exists use it.
    pub(super) fn present(provider: CloudProvider) -> Result<bool, String> {
        use security_framework::item::{ItemClass, ItemSearchOptions, Limit};
        const ERR_SEC_ITEM_NOT_FOUND: i32 = -25300;
        let mut search = ItemSearchOptions::new();
        search
            .class(ItemClass::generic_password())
            .service(service_name())
            .account(provider.keychain_account())
            .load_attributes(true)
            .skip_authenticated_items(true)
            .limit(Limit::Max(1));
        match search.search() {
            Ok(found) => Ok(!found.is_empty()),
            Err(error) if error.code() == ERR_SEC_ITEM_NOT_FOUND => Ok(false),
            Err(error) => Err(format!(
                "could not look up the {} API key in Keychain (code {})",
                provider.display_name(),
                error.code()
            )),
        }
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

    pub(super) fn present(provider: CloudProvider) -> Result<bool, String> {
        get(provider).map(|secret| secret.is_some())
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

/// Whether each provider's key is stored, as last read or written by this
/// process. The model picker and History ask on every frame, and each
/// Keychain read costs a system call (and can raise an access prompt after
/// the app's signature changes), so presence is read once and then kept in
/// step by Hex's own saves and deletes. Reading the key itself (each
/// dictation) still goes to the store and refreshes this.
struct PresenceCache {
    slots: [AtomicU8; 2],
    /// When each slot was last read from the store, as milliseconds since
    /// `epoch`; a slot older than `PRESENCE_TTL` is read again, so a key
    /// changed outside Hex (Keychain Access, another Hex) shows up within it.
    read_at: [AtomicU64; 2],
    epoch: std::sync::OnceLock<std::time::Instant>,
    /// Bumped by every save or delete. A read that started before a write
    /// finished must not publish what it saw over the write's result.
    writes: AtomicU64,
    publish: Mutex<()>,
}

/// How long a presence answer stands before the store is asked again.
const PRESENCE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

const UNKNOWN: u8 = 0;
const ABSENT: u8 = 1;
const PRESENT: u8 = 2;

impl PresenceCache {
    const fn new() -> Self {
        Self {
            slots: [AtomicU8::new(UNKNOWN), AtomicU8::new(UNKNOWN)],
            read_at: [AtomicU64::new(0), AtomicU64::new(0)],
            epoch: std::sync::OnceLock::new(),
            writes: AtomicU64::new(0),
            publish: Mutex::new(()),
        }
    }

    fn index(provider: CloudProvider) -> usize {
        match provider {
            CloudProvider::AssemblyAi => 0,
            CloudProvider::XaiGrok => 1,
        }
    }

    fn slot(&self, provider: CloudProvider) -> &AtomicU8 {
        &self.slots[Self::index(provider)]
    }

    fn now_ms(&self) -> u64 {
        self.epoch
            .get_or_init(std::time::Instant::now)
            .elapsed()
            .as_millis() as u64
    }

    fn fresh_at(&self, provider: CloudProvider, now_ms: u64) -> bool {
        let read_at = self.read_at[Self::index(provider)].load(Ordering::Acquire);
        now_ms.saturating_sub(read_at) < PRESENCE_TTL.as_millis() as u64
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ()> {
        self.publish.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The write count a read should be stamped with before it starts.
    fn generation(&self) -> u64 {
        self.writes.load(Ordering::Acquire)
    }

    fn remember(&self, provider: CloudProvider, present: bool) {
        self.read_at[Self::index(provider)].store(self.now_ms(), Ordering::Release);
        self.slot(provider)
            .store(if present { PRESENT } else { ABSENT }, Ordering::Release);
    }

    /// Publishes what a read stamped `generation` saw, unless a write
    /// finished since it started.
    fn publish_read(&self, provider: CloudProvider, generation: u64, present: bool) {
        let _publish = self.lock();
        if self.generation() == generation {
            self.remember(provider, present);
        }
    }

    /// Presence from the cache, reading the store only the first time. A
    /// read error is not remembered, so the next call asks again.
    fn present(
        &self,
        provider: CloudProvider,
        read: impl FnOnce() -> Result<bool, String>,
    ) -> bool {
        self.present_at(provider, self.now_ms(), read)
    }

    fn present_at(
        &self,
        provider: CloudProvider,
        now_ms: u64,
        read: impl FnOnce() -> Result<bool, String>,
    ) -> bool {
        match self.slot(provider).load(Ordering::Acquire) {
            PRESENT if self.fresh_at(provider, now_ms) => true,
            ABSENT if self.fresh_at(provider, now_ms) => false,
            _ => {
                let generation = self.generation();
                match read() {
                    Ok(present) => {
                        self.publish_read(provider, generation, present);
                        present
                    }
                    // A failed read (a denied Keychain prompt, a locked
                    // keychain) counts as absent until the answer expires, so
                    // views asking every frame don't ask the user every frame.
                    Err(_) => {
                        self.publish_read(provider, generation, false);
                        false
                    }
                }
            }
        }
    }

    fn observe(
        &self,
        provider: CloudProvider,
        generation: u64,
        read: &Result<Option<SecretString>, String>,
    ) {
        if let Ok(secret) = read {
            let present = secret.as_ref().is_some_and(|secret| !secret.is_empty());
            self.publish_read(provider, generation, present);
        }
    }

    fn forget(&self, provider: CloudProvider) {
        self.slot(provider).store(UNKNOWN, Ordering::Release);
    }

    fn after_write(&self, provider: CloudProvider, present: bool, result: &Result<(), String>) {
        let _publish = self.lock();
        self.writes.fetch_add(1, Ordering::AcqRel);
        match result {
            Ok(()) => self.remember(provider, present),
            // The store may or may not have changed; ask it next time.
            Err(_) => self.slot(provider).store(UNKNOWN, Ordering::Release),
        }
    }
}

static PRESENCE: PresenceCache = PresenceCache::new();

pub fn get_api_key(provider: CloudProvider) -> Result<Option<SecretString>, String> {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.get(provider);
    }
    let generation = PRESENCE.generation();
    let read = OsSecretStore.get(provider);
    PRESENCE.observe(provider, generation, &read);
    read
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
    let present = !secret.is_empty();
    let result = if present {
        OsSecretStore.set(provider, &secret)
    } else {
        OsSecretStore.delete(provider)
    };
    PRESENCE.after_write(provider, present, &result);
    result
}

pub fn delete_api_key(provider: CloudProvider) -> Result<(), String> {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.delete(provider);
    }
    let result = OsSecretStore.delete(provider);
    PRESENCE.after_write(provider, false, &result);
    result
}

/// Asks the store again, for when a key may have changed outside this
/// process (Keychain Access, another Hex): Settings calls it as it opens.
pub fn refresh_api_key_presence(provider: CloudProvider) -> bool {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.has_key(provider);
    }
    PRESENCE.forget(provider);
    PRESENCE.present(provider, || platform::present(provider))
}

pub fn has_api_key(provider: CloudProvider) -> bool {
    #[cfg(test)]
    if let Some(store) = TEST_STORE.with(|cell| cell.borrow().clone()) {
        return store.has_key(provider);
    }
    PRESENCE.present(provider, || platform::present(provider))
}

#[cfg(test)]
mod presence_tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn presence_reads_the_store_once_then_follows_hex_own_writes() {
        let cache = PresenceCache::new();
        let reads = Cell::new(0);
        let read = || {
            reads.set(reads.get() + 1);
            Ok(true)
        };
        assert!(cache.present(CloudProvider::XaiGrok, read));
        assert!(cache.present(CloudProvider::XaiGrok, || unreachable!("cached")));
        assert_eq!(reads.get(), 1);

        cache.after_write(CloudProvider::XaiGrok, false, &Ok(()));
        assert!(!cache.present(CloudProvider::XaiGrok, || unreachable!("cached")));
        // The other provider is separate.
        assert!(!cache.present(CloudProvider::AssemblyAi, || Ok(false)));
    }

    #[test]
    fn a_failed_read_backs_off_and_a_failed_write_is_asked_again() {
        let key = || Ok(true);
        let cache = PresenceCache::new();
        assert!(!cache.present(CloudProvider::AssemblyAi, || Err("denied".into())));
        // A denied Keychain prompt is not asked again on the next frame.
        assert!(!cache.present(CloudProvider::AssemblyAi, || unreachable!("backing off")));
        cache.forget(CloudProvider::AssemblyAi);
        assert!(cache.present(CloudProvider::AssemblyAi, key));
        // A failed write may or may not have changed the store: ask it.
        cache.after_write(CloudProvider::AssemblyAi, false, &Err("denied".into()));
        assert!(cache.present(CloudProvider::AssemblyAi, key));
    }

    #[test]
    fn reading_the_key_refreshes_presence() {
        let cache = PresenceCache::new();
        cache.remember(CloudProvider::XaiGrok, true);
        // Removed outside Hex; the next dictation's read notices.
        cache.observe(CloudProvider::XaiGrok, cache.generation(), &Ok(None));
        assert!(!cache.present(CloudProvider::XaiGrok, || unreachable!("cached")));
    }

    #[test]
    fn presence_is_read_again_once_it_is_old() {
        let cache = PresenceCache::new();
        cache.remember(CloudProvider::XaiGrok, true);
        let read_at =
            cache.read_at[PresenceCache::index(CloudProvider::XaiGrok)].load(Ordering::Acquire);
        assert!(
            cache.present_at(CloudProvider::XaiGrok, read_at + 1_000, || {
                unreachable!("fresh")
            })
        );
        // Past the TTL (the key was deleted in Keychain Access meanwhile).
        let later = read_at + PRESENCE_TTL.as_millis() as u64 + 1;
        assert!(!cache.present_at(CloudProvider::XaiGrok, later, || Ok(false)));
    }

    #[test]
    fn a_read_that_started_before_a_save_cannot_undo_it() {
        let cache = PresenceCache::new();
        // The engine starts reading: no key yet.
        let generation = cache.generation();
        let stale = Ok(None);
        // Settings saves a key meanwhile.
        cache.after_write(CloudProvider::AssemblyAi, true, &Ok(()));
        // The engine's read finishes late.
        cache.observe(CloudProvider::AssemblyAi, generation, &stale);
        assert!(cache.present(CloudProvider::AssemblyAi, || unreachable!("cached")));
    }
}
