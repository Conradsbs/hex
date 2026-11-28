# Hex fork reliability pass (t3/hex-improve-reliability)

- Base: `3ad9d84d` (`fix: stop xAI Grok STT from pasting every dictation twice`),
  the tip of `origin/feat/mute-others-and-cloud-stt` after `git fetch` on
  2026-11-28 (origin reachable; local branch was identical).
- Scope: the fork's own Rust code (cloud STT: AssemblyAI + xAI Grok, the
  WebSocket transport, Keychain/secret storage, hog-mode "mute other apps'
  mic", their settings) plus what it touches in the engine.
- Machine: Beelink (Linux). macOS-only code (CoreAudio HAL, Keychain) can only
  be reviewed and tested through its mockable seams here: anything marked
  **unproven on device** needs a real Mac.
- No other thread was editing this branch or these files (`git worktree list`:
  only the main checkout at the same commit).

## Audit

Severity: H = data loss / stuck app / system state left broken, M = wrong
behaviour or poor error surfacing, L = papercut / note.

### Cloud STT

- **H1** `cloud/ws.rs:57` `tungstenite::connect` has no connect, TLS, or
  upgrade timeout, and the socket never gets a write timeout
  (`ws.rs:140-152`). The connect runs on the transcription engine thread, so a
  captive portal, a black-holed route or a stalled TLS handshake blocks every
  later dictation indefinitely; `PendingTranscript::wait` never sees `Started`,
  so its job deadline never arms. A stalled network mid-dictation can block
  `send` the same way.
- **H2** `assemblyai.rs:178`, `xai.rs:427`: a socket the server closes in the
  middle of a dictation (session expiry, auth failure, network reset) is
  treated as a clean end. `finalize` then returns whatever was heard so far as
  a successful transcript, so the batch fallback never runs and the end of the
  dictation is silently dropped. The same happens when the provider never
  confirms the end (`Termination` / `transcript.done`) within the finalize
  timeout while words are still unfinalized.
- **H3** `assemblyai.rs:189-203`: every `end_of_turn` Turn is appended. The
  v3 protocol can send an unformatted and then a formatted `end_of_turn` for the
  same `turn_order` ("A turn is complete on the message where both
  `end_of_turn` and `turn_is_formatted` are true"), which pastes that turn
  twice.
- **H4** `xai.rs:450-466`, `xai.rs:406`: chunk finals are appended blindly. The
  fork's own fixture shows cumulative chunk finals (each restating the
  utterance so far); without a later `speech_final` (finalize timeout, socket
  drop) the dictation pastes duplicated text. `transcript.done` text replaces
  everything heard even when it is shorter than what was committed, which drops
  earlier utterances if the server's done event only restates the tail.
- **M1** `ws.rs:122`: close frames lose their code and reason, so an auth or
  quota close surfaces as "stream already terminated".
- **M2** `models.rs:506` → `secrets.rs:337`: `is_installed` reads the Keychain
  for cloud models, and the picker (`rune_ui/picker.rs:118`) and History's
  Transcribe again list (`rune_ui/history.rs:545`) call it while building
  views: one Keychain read per cloud model per frame.
- **M3** `assemblyai.rs:263,30`: the batch fallback uploads with a fixed 30 s
  global timeout and polls for at most 60 s, regardless of clip length, so a
  long clip (meeting import, a long dictation's fallback) times out on a normal
  connection.
- **L1** `app_settings.rs` `cloud_stt.*_has_key` mirrors Keychain state into
  `settings.json`; it can drift if a key is removed outside Hex. Only the window
  reads it and it is refreshed on open, so left as is.
- **L2** The WebSocket path ignores the system HTTP proxy that `crate::net`
  honours for REST. Not changed (needs a CONNECT tunnel); noted.
- **L3** With a cloud model selected, meeting chunks and `/transcribe` clips
  also go to the provider over REST, and each runs on the engine thread for the
  network round-trip. By design of the fork; noted.

### Mute other apps' microphones (macOS)

- **H5** `other_apps_mic_mute.rs:255`: CoreAudio's `kAudioDevicePropertyHogMode`
  setter is a toggle ("the value passed in is ignored … if the current process
  owns exclusive access, it is released … if no process has exclusive access,
  this process gains ownership"). `restore()` toggles unconditionally, so if
  hog mode was already released (device reconfigured, coreaudiod restart) the
  "restore" *acquires* it and leaves every other app without a microphone until
  Hex quits.
- **H6** `other_apps_mic_mute.rs:270-290` + `write_token` at `:141/:203`: when a
  runtime restore fails (e.g. the previous default input was unplugged), the
  system default input stays on the silent Hex Microphone until the next launch,
  and the next dictation overwrites the restore token, so the original default
  device is lost for good.
- **H7** `desktop/process_exit.rs:151`: quitting ends with `_exit` after a 5 s
  deadline; if the environment thread hasn't dropped its guard by then, the
  default-input swap is never undone and stays on the silent Hex Microphone
  after Hex quits (until Hex is launched again).
- **H8** `recording_environment.rs:159`: launch recovery runs at every listener
  start and treats this process's own live token as stale, so a listener
  restart during a dictation un-mutes mid-dictation and races the live guard.
- **L4** Mute other apps' mic defaults ON, against the repo's "new features land
  in Labs, off by default" rule. Left as the fork's deliberate choice; noted.
- **L5** Fallback swap + Hex capturing "System default": the default-input
  listener sees Hex Microphone during the swap and may briefly re-resolve to
  the built-in stand-in after the capture. Unproven on device; noted only.

## Changes

| Commit | Fixes |
|---|---|
| cloud STT: bound the connect, surface close reasons, never paste twice or truncated | H1, H2, H3, H4, M1 |
| style: cargo fmt | the fork's files weren't formatted (`scripts/check` stops at fmt) |
| mic mute: never re-take hog mode, never lose a restore token, undo the swap on quit | H5, H6, H7, H8 |
| cloud keys: read key presence from the Keychain once, not on every frame | M2 |
| cloud batch: scale request and poll deadlines with the clip's length | M3 |
| clippy: fix the warnings that failed the -D warnings gate | pre-existing clippy failures in the fork + one from M2 |
| cloud STT: a failed socket gets no goodbye writes | found during the pass: after a write timeout, the drop still wrote `Terminate`/`audio.done` + a close frame on the dead socket (~10 s more on the engine thread before the batch fallback) |
| i18n: translate the fork's cloud STT and mic-mute strings | pre-existing: `every_translated_string_has_every_language` failed on the base |
| review fixes (pass 1) | see Review below |
| review pass 2 | see Review below |
| review pass 3 | see Review below |
| review pass 4 | see Review below |
| review pass 5 | see Review below |
| review pass 6 | see Review below |

### Review

Pass 1 (gpt-6.2-sol, high, read-only) found 9 issues; 8 fixed in
`review fixes: …`:

1. Accepted: success now needs `Termination` / `transcript.done`.
2. Accepted: a non-empty `transcript.done` wins (my tail-only guard was
   speculative and contradicted the docs).
3. Accepted: quit restore moved into the drain, off the `_exit` watchdog.
4. Accepted: `speech_final` replaces its chunks; chunk merging uses `start`.
5. Accepted: liveness checked under the HAL lock.
6. Accepted: unreadable default input keeps the token.
7. Rejected: finalize can overshoot its deadline by a trickling read. Each
   read is bounded (200 ms), each write (5 s), and the engine's job deadline
   backs it; an absolute socket deadline needs a cancellable socket wrapper.
8. Accepted: clone failure fails the connect; connect helpers capped at 3.
9. Accepted: reads stamped with a write generation.

Pass 2 found 6: accepted 1 (quit restore before the joins + fence), 3 (hog
cleanup stays armed when the owner can't be read), 4 (tungstenite traces the
API key: filtered out of `process.log`), 5 (test-only fn would be dead code on
macOS), 6 (Settings re-reads key presence on open). Rejected 2 again (same as
pass-1 #7, reason above).

Pass 3 found 5, all accepted: a hard (RUST_LOG-proof) cap on tungstenite
records in `process.log`; stand-in default input from any real input when
both the previous default and the capture mic are gone; an earlier process's
hog token never blocks muting; key presence expires after 30 s (instead of a
window-shown hook); quit restore after the staged update swap.

Pass 4 found 4: accepted 1 (macOS dead code in the fork's cloud
transcriber), 3 (key rows read live presence), 4 (test-only connect cap);
accepted 2 in part (denied reads back off for the TTL; kept on the calling
thread, since an allowed read takes milliseconds at most every 30 s).

Pass 5 found 2, both accepted: confirm the default-input swap landed before
counting it engaged; key presence by attribute-only Keychain lookup (never
prompts). Also fixed `src/rune_ui.rs` crossing the 1,500-line cap.

Pass 6 found 2, both accepted: ureq/ureq_proto wire traces (REST
`Authorization`) capped in `process.log`; an unconfirmed swap keeps its token.

Pass 7 found 1, rejected: a default-input write CoreAudio accepted but
applies more than 250 ms later *and* during quit could still land after the
quit's check. No evidence CoreAudio applies that write late (the poll is a
hedge), and keeping the token until a swap is observed would block muting
for good if it never lands. Review loop ended here.

### Proof

- New event-merging tests (`src/transcription/cloud/event_tests.rs`) replay
  the providers' documented message shapes (xAI: chunk final / utterance final
  / `transcript.done`; AssemblyAI v3: `Begin`, `Turn` with `turn_order` and
  `turn_is_formatted`, `Termination`) through a scripted transport.
- Run against the untouched base (`3ad9d84d`, in a throwaway worktree, with
  only the test helper adapted to the old `WsIncoming::Closed` unit variant):
  **15 of the new tests fail** (all the duplicate-text, dropped-text,
  truncated-success and stalled-connect cases) and all pass on this branch.
- Mic mute: the mock HAL now models CoreAudio's documented toggle semantics
  and missing devices; 10 new tests cover H5-H8. The 7 that only use the old
  API were run against the base the same way: **all 7 fail there** (one by
  panicking inside the guard's drop) and pass here. The other 3 test new
  entry points (`recover_stale`, `restore_before_exit`, crash simulation).

## Summary

What changed (all on `t3/hex-improve-reliability`, base `3ad9d84d`):

- **Cloud dictation can't hang Hex any more**: the WebSocket connect is
  bounded (6 s), writes time out (5 s), a dead socket gets no goodbye writes,
  and at most 3 connect helpers can be stuck in a stalled resolver.
- **No duplicated or silently truncated transcripts**: AssemblyAI turns are
  keyed by `turn_order`; xAI chunk finals merge by `start`, `speech_final`
  and a non-empty `transcript.done` win as documented; a stream only
  succeeds after the provider confirms the end (`Termination` /
  `transcript.done`), otherwise the whole clip goes to the batch endpoint.
  Close codes and reasons reach the error.
- **Mute other apps' mic always gives the mic back**: hog mode is only
  toggled when Hex verifiably holds it; restore tokens are never overwritten
  or dropped on unreadable state; the default input falls back to a real mic
  when the old one is gone; quit restores before any join and fences new
  swaps; launch recovery leaves live guards alone.
- **Secrets**: Keychain presence is cached (30 s), read attribute-only (no
  access prompts), refreshed on Settings open, and failed reads back off;
  `process.log` hard-caps tungstenite and ureq below INFO, so `RUST_LOG=trace`
  can't log API keys, audio, or transcripts.
- **Repo gates**: cargo fmt, clippy `-D warnings` (Linux), code-shape (the
  fork had pushed `src/rune_ui.rs` over its cap), and i18n (the fork's strings
  had no translations) all pass now. Batch deadlines scale with clip length.

Tests run (Linux, `nice -n 19`, 2 jobs):

- `cargo clippy --locked --bin hex --all-targets -- -D warnings`: clean.
- `python3 scripts/code-shape.py --check`: pass.
- Full `cargo test --locked --bin hex`: 3468 passed, 1 failed, 22 ignored.
  The one failure is `rune_ui::meeting_capsules::…early_stay_wake…`, which
  fails the same way on the untouched base (checked in a throwaway worktree);
  this branch doesn't touch it.
- 15 new cloud tests and 7 new mic-mute tests were shown failing on the base.

Not run / unproven on device:

- Nothing ran on a Mac (no VM, per the session rules). macOS-only code was
  reviewed, not compiled (no Apple SDK here): the CoreAudio HAL calls, the
  attribute-only Keychain lookup (security-framework 3.7 `ItemSearchOptions`),
  the cpal input listing for the stand-in default, and the quit hook in
  `macos_rune.rs`.
- The real AssemblyAI and xAI servers were never called; event shapes come
  from their published docs.
- `rune_ui::meeting_capsules::…early_stay_wake…` fails on this Linux box on
  the base and on this branch alike (upstream test, untouched here).
- `scripts/check` wasn't run as-is (needs cargo-nextest and the
  `onnx-benchmark` feature); its fmt, code-shape and clippy stages were run by
  hand.

What Conrad should check on his Mac:

1. Dictate with AssemblyAI and with xAI Grok: text appears once, nothing is
   cut off at the end; pull Wi-Fi mid-dictation: Hex doesn't hang and either
   falls back or shows an error.
2. With "Mute microphone in other apps" on: during a dictation Zoom/Discord
   hear nothing; afterwards they hear you again. Quit Hex mid-dictation, and
   unplug a USB mic mid-dictation: other apps still get a working mic.
3. Settings › General: save, clear, and re-open the API key rows; no
   Keychain prompt loops after installing a newly signed build.
4. Build on macOS: `cargo clippy --bin hex --all-targets -- -D warnings`
   (the macOS-only code above was never compiled).
