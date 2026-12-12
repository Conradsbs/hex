//! A release must silence no more frames, even if the worker is in a slow
//! CoreAudio call or is still catching up with a burst of shortcuts.
use super::{MicMuteHal, OtherAppsMicGuard, recover_stale};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

static SERVICE: OnceLock<Service> = OnceLock::new();

pub(crate) fn private_recording_active() -> bool {
    SERVICE.get().is_some_and(Service::active)
}

/// The callback reads only the count. One queued wake is enough, however
/// often the count changes while a driver call is in progress.
#[derive(Clone)]
struct Service {
    requests: Arc<AtomicUsize>,
    wake: SyncSender<()>,
}

impl Service {
    fn channel() -> (Self, Receiver<()>) {
        let (wake, rx) = mpsc::sync_channel(1);
        (
            Self {
                requests: Arc::default(),
                wake,
            },
            rx,
        )
    }

    fn active(&self) -> bool {
        self.requests.load(Ordering::Acquire) != 0
    }

    #[cfg(all(target_os = "macos", not(test)))]
    fn native() -> Self {
        let (service, rx) = Self::channel();
        let requests = service.requests.clone();
        let spawn = std::thread::Builder::new()
            .name("hex-call-microphone".into())
            .spawn(move || {
                if let Some(path) = super::default_token_path() {
                    run(super::NativeMacMicMuteHal, path, requests, rx);
                }
            });
        if let Err(error) = spawn {
            tracing::error!(%error, "could not start microphone privacy worker");
        }
        service
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Closed,
    Armed,
    Muted,
}

/// One per capture owner. Only a fresh start can arm it. In particular,
/// draining audio or a late Bluetooth open after key-up cannot re-mute it.
pub(crate) struct SpeechWindow {
    service: Service,
    phase: Mutex<Phase>,
}

impl SpeechWindow {
    pub(crate) fn new() -> Self {
        #[cfg(not(test))]
        let service = SERVICE.get_or_init(Service::native).clone();
        #[cfg(test)]
        let service = Service::channel().0;
        Self::with_service(service)
    }

    #[cfg(test)]
    pub(crate) fn for_virtual_callback_test() -> Self {
        Self::with_service(SERVICE.get_or_init(|| Service::channel().0).clone())
    }

    fn with_service(service: Service) -> Self {
        Self {
            service,
            phase: Mutex::new(Phase::Closed),
        }
    }

    pub(crate) fn arm(&self) {
        self.transition(Phase::Armed);
    }

    pub(crate) fn intentional(&self) {
        self.transition(Phase::Muted);
    }

    pub(crate) fn end(&self) {
        self.transition(Phase::Closed);
    }

    fn transition(&self, next: Phase) {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        if *phase == next || (next == Phase::Muted && *phase != Phase::Armed) {
            return;
        }
        let previous = std::mem::replace(&mut *phase, next);
        let edge = if next == Phase::Muted {
            self.service.requests.fetch_add(1, Ordering::AcqRel) == 0
        } else {
            previous == Phase::Muted && self.service.requests.fetch_sub(1, Ordering::AcqRel) == 1
        };
        if edge {
            let _ = self.service.wake.try_send(());
        }
    }

    #[cfg(test)]
    pub(crate) fn active(&self) -> bool {
        self.service.active()
    }
}

impl Drop for SpeechWindow {
    fn drop(&mut self) {
        self.end();
    }
}

/// One process-wide owner for the physical route. Read the current request
/// again before each write. Never replay a queue of old Start/Stop pairs.
/// Retry a failed release even if no other dictation ever starts.
fn run<H: MicMuteHal + Clone>(
    mut hal: H,
    path: PathBuf,
    requests: Arc<AtomicUsize>,
    rx: Receiver<()>,
) {
    let wanted = || requests.load(Ordering::Acquire) != 0;
    let mut held: Option<OtherAppsMicGuard<H>> = None;
    let mut retry = Duration::from_millis(10);
    let mut watch_late_swap = None;
    loop {
        if !wanted()
            && let Some(guard) = held.take()
        {
            if guard.swap_unconfirmed {
                watch_late_swap = Some(Instant::now() + Duration::from_secs(2));
            }
            drop(guard);
            retry = Duration::from_millis(10);
            // Give an accepted release time to propagate before we read
            // ownership again. A repeated hog write toggles the lock.
            if path.exists() {
                std::thread::sleep(retry);
            }
        }

        // If a switch was accepted but never observed, the old default
        // alone isn't proof of restoration. Keep watching for its arrival.
        let waiting = watch_late_swap.is_some_and(|until| {
            path.exists()
                && Instant::now() < until
                && hal.default_input_uid().as_deref() != Some(super::HEX_MICROPHONE_UID)
        });
        if !waiting {
            watch_late_swap = None;
        }
        let pending =
            held.is_none() && (waiting || (path.exists() && !recover_stale(&mut hal, &path)));
        if !pending && held.is_none() && wanted() {
            let cancelled = std::cell::Cell::new(false);
            let guard = OtherAppsMicGuard::start_while(hal.clone(), Some(path.clone()), || {
                if !wanted() {
                    cancelled.set(true);
                }
                !cancelled.get()
            });
            if cancelled.get() && guard.engaged == super::EngagedStrategy::None {
                continue;
            }
            held = Some(guard);
            if !wanted() {
                continue;
            }
        }
        if pending {
            let wait = if waiting {
                Duration::from_millis(20)
            } else {
                retry
            };
            retry = (retry * 2).min(Duration::from_secs(1));
            if matches!(rx.recv_timeout(wait), Err(RecvTimeoutError::Disconnected)) {
                break;
            }
        } else {
            retry = Duration::from_millis(10);
            if rx.recv().is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
pub(super) fn with_worker<H: MicMuteHal + Clone>(
    hal: H,
    path: PathBuf,
) -> (SpeechWindow, std::thread::JoinHandle<()>) {
    let (service, rx) = Service::channel();
    let requests = service.requests.clone();
    let worker = std::thread::spawn(move || run(hal, path, requests, rx));
    (SpeechWindow::with_service(service), worker)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_private_dictations_release_only_their_own_request() {
        let (service, rx) = Service::channel();
        let a = SpeechWindow::with_service(service.clone());
        let b = SpeechWindow::with_service(service.clone());
        a.arm();
        assert!(!service.active());
        a.intentional();
        a.intentional();
        b.arm();
        b.intentional();
        assert_eq!(service.requests.load(Ordering::Acquire), 2);
        a.end();
        a.end();
        a.intentional();
        assert_eq!(service.requests.load(Ordering::Acquire), 1);
        drop(b);
        assert!(!service.active());
        assert_eq!(rx.try_iter().count(), 1);
    }

    #[test]
    fn fifty_thousand_rapid_releases_never_remute_or_queue_old_edges() {
        let (service, rx) = Service::channel();
        let gate = SpeechWindow::with_service(service);
        for i in 0..50_000 {
            gate.arm();
            assert!(!gate.active());
            if i % 3 != 0 {
                gate.intentional();
                assert!(gate.active());
            }
            gate.end();
            // The input finished opening while the release tail drains.
            gate.intentional();
            assert!(!gate.active());
        }
        assert_eq!(rx.try_iter().count(), 1);
    }
}
