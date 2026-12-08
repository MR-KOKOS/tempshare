# TempShare implementation plan

Updated 6 November 2026 during implementation. Current scope: **Windows and Linux only**, using the **B2 Native API directly**. The user's standalone-app request supersedes the earlier rclone integration and macOS release proposal.

## Current implementation

- One Rust crate with a CPU 2D software renderer (`winit` + `softbuffer` + `fontdue`, single embedded `Hack-Regular.ttf`), one window and one serial synchronous worker (`ureq` + `rustls`, no `tokio` or OpenGL). No subprocess transfer tool, webview, interpreter, GPU driver, or background service.
- Direct HTTPS with embedded rustls TLS. B2 authorization, private-bucket verification, upload URL acquisition, streaming uploads, version reconciliation, download authorization and exact-version deletion.
- Uploads are single-part and capped at 100 MiB. Each gets `tempshare/<random-id>/<original-name>`. B2 verifies SHA-1, and the app records the returned immutable file ID before signing.
- Compact widget-sized window (Catppuccin palette, square edges, monospace CLI style): drop-to-upload with automatic clipboard copy, one-click copy/renew/retry per file, two-click inline delete, always-on-top toggle, automatic reconnect with a saved key, minute/hour/day link-length steppers (5–55 min, 1–23 h, 1–7 d), per-file batch handling, bounded batches, progress and local history.
- Versioned atomic JSON journal with a single-instance lock. Intent is durable before remote changes. Interrupted completion is reconciled by exact destination, checksum, size and version identity; ambiguity blocks overwrites and deletion.
- Application keys and signed links use OS credential storage, with visibly session-only links when unavailable. Current and pending signing generations allow recovery across secret/journal commits. Copy does not silently renew authorization.
- File selection and network work run off the UI thread. Progress is presented at most four times per second. No continuous animation or idle network work. OS desktop graphics/dialog/keyring services remain standard platform dependencies.

## Modules

| File | Responsibility |
|---|---|
| `src/main.rs` | Native window startup and isolated smoke mode |
| `src/ui.rs` | File selection, connection setup, status, actions, confirmations, safe closing and `winit`/`softbuffer` loop |
| `src/render.rs` | CPU 2D software canvas, HiDPI scaling and `fontdue` glyph cache |
| `src/model.rs` | File limits, source fingerprints, durable upload identity and state |
| `src/b2.rs` | B2 protocol, bounded responses, streamed request bodies, URL restrictions and version checks |
| `src/worker.rs` | Serial workflow, intent commits, cancellation and restart recovery |
| `src/history.rs` | Atomic journal transactions, bounds, schema checks and instance lock |
| `src/secrets.rs` | OS credential access and link timing validity |

## Implementation stages

1. **Standalone feasibility and backend contracts — implemented.** Native B2 eliminates rclone's path/version targeting limitations. Contract fixtures verify upload length/checksum, encoded names, scoped signing and immutable-ID deletion. The live provider remains an integration validation gate.
2. **Desktop vertical slice — implemented.** Windows/Linux release builds, real window startup, select/drop, connect, upload, create/copy link, and session-only fallback. Native OS dependencies are used without separate application runtimes.
3. **Recovery and complete workflow — implemented with targeted tests.** Atomic history, isolated destinations, checksum reconciliation, new signing generations, explicit renewal, cancellation, queue state and deletion refusal on conflicts. Independent review findings were fixed directly.
4. **Development validation — completed; release gates remain.** Native Windows (Hyper-V `agent-vm`) and Linux startup, dependency inspection, and resource measurements are recorded in `docs/VALIDATION.md`. Both platforms meet the idle memory (<80 MiB), idle CPU (<1%), and warm startup (<1 s) targets. CI is configured for both platforms. Live B2 exercises, interactive drag-and-drop/dialog/clipboard/HiDPI checks, and real 100 MiB upload resource measurements remain required before claiming production readiness.

## Resource targets

These remain targets until measured on named reference hardware: idle total memory at most 80 MiB, upload peak at most 192 MiB, idle CPU below 1% of one logical core, and warm usable window within one second. Binaries are size-optimized; graphics-driver/GPU memory must be reported separately from process counters. Results and limitations belong in `docs/VALIDATION.md`.

## Validation and boundaries

Use `cargo fmt --check`, strict Clippy, unit/local HTTP contract tests, release builds, and isolated native window smoke tests. No production credentials are read from rclone or repository files, no unrelated cloud objects are inspected, and no real cloud mutations occurred during implementation validation. Live tests should use disposable app-owned fixtures with a restricted application key.

Keep existing stored files after link expiry. Do not change bucket lifecycle rules. Exact-version deletion must refuse conflicting versions and send the recorded file ID; it must never purge a path or bucket. Credential removal errors and uncertain persistence must be reported accurately.

Defer multipart/resume, automatic retention cleanup, scheduling, tray/startup operation, remote bucket browsing, parallel transfers, mobile and hosted gateways. Revisit scope only when measured behavior or user requirements justify it.

## Earlier brainstorming context

The following record documents the earlier three-round discussion. Its rclone recommendations are historical; the standalone implementation above is the current decision.

## Brainstorming record

Three rounds use Sol 6.1 at medium (product), high (architecture), and extra high (risk), with the lead synthesizing the findings between rounds. The latest explicit request for extra-high brainstorming overrides the earlier general high-effort cap for these tasks.

- Round 1 explored alternatives: Rust core plus rclone; egui primary candidate, Tauri alternative; one window and an explicit upload action.
- Round 2 challenged the proposal: cross-platform validation is required, resource targets include child processes, and signing/retry/deletion must preserve truthful state. The lead chose protected URL persistence over automatic token regeneration on Copy.
- Round 3 froze the product and implementation order: prove the backend first, gate the UI, deliver one durable vertical slice, complete the small workflow, and validate native packages. It added signing-generation recovery, expiry-clock checks, and exact-version deletion as explicit acceptance cases. The lead rejected premature direct-B2 integration and a separate history archive format.

Completion means the implementation plan is saved with explicit choices, staged validation, and remaining feasibility gates. It does not mean resource targets or backend behavior have already passed testing.

## Brainstorming sessions

Each round received the previous round's findings plus the lead's decisions. All nine tasks completed.

- Round 1, product (medium): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A62caa907-a8ee-4031-84e0-db1bd3cfdffb>

- Round 1, architecture (high): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A934ce4ee-ec51-4012-a3e4-8ace60f3148f>

- Round 1, risk (extra high): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A79753f3a-db6c-4f8a-b892-5aa6c9438c24>

- Round 2, product (medium): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A08a73757-f7da-4b0c-8901-84be013cb313>

- Round 2, architecture (high): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A89f86fe7-374d-409b-830b-eaf7d5cc57b2>

- Round 2, risk (extra high): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A26d0f5c6-3bf9-42ab-9901-568a971a22af>

- Round 3, product (medium): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3Aaf170378-b807-48e0-83cd-cabde1277755>

- Round 3, architecture (high): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3A9a68fbb0-3f9c-468f-8438-3f67d3db212b>

- Round 3, risk (extra high): <t3-thread://v2/857a921c-3bcf-454e-8a3e-f0eefe4cbc43/thread:delegated-task:command%3Amcp%3A53c02a0b-5b2d-45b2-8eb1-24435d95f0ee%3Adelegate-task%3Ae9160132-9d93-41d9-9f09-2e4158418b90>
