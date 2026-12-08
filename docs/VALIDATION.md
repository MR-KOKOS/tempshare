# Validation record

Date: 8 December 2026. CPU 2D and synchronous HTTP build for Windows and Linux x86-64.

## Completed checks

- Formatting and strict Clippy for Linux and Windows GNU.
- 89 unit and local HTTP contract tests. A replacement picker can dispatch while a canceled metadata check is still blocked. Long footer details scroll to the final failure at minimum window size. Signed download paths match the authorized B2 object name. A new link for an existing file uses the corrected path, and recovery of legacy links preserves their bearer token and expiry. Stop during file checks prevents dispatch and leaves the app ready for a new drop. Held-file review covers distinct Unicode path labels, mouse and keyboard scrolling, layout reuse and relayout on resize. The recovery tests cover reassignment while checks are pending, preserving another bucket's paths, and allowing later intentional drops. An invalid canonical path is reported per file, and the next file in the batch can upload and sign. Other fixtures cover clipboard, queue, cancellation, journal, version deletion and credential recovery.
- Optimized Linux and Windows GNU release builds with no GPU driver or separately shipped application runtime. Linux loads its desktop libraries at runtime. Windows imports built-in system DLLs.
- Linux Xvfb and Wayland fallback startup and timed shutdown. Native Windows 11 startup, window capture, and timed shutdown used the cross-built executable on the host. A window handle measures when the window appears.
- Check logs with commands, executable hashes, runtime imports and an X11 minimize/restore fixture are kept with the local review notes, not in this repository.

## Resource spot-checks

Memory and CPU were sampled on Linux under Xvfb and on a Windows host, with an empty temporary journal and no uploads, plus once in a Hyper-V guest. The raw logs are kept locally.

## Remaining release gates

- Live B2 authorization, upload, link expiry/isolation, interrupted completion and exact-version deletion with a disposable fixture and restricted application key. No credentials were extracted from rclone, no production bucket contents were read, and no live cloud mutation tests have been performed.
- Verify credential-manager persistence and locked/unavailable-store behavior on actual configured Windows/Linux desktops.
- Manual interactive keyboard, file-dialog, drag-and-drop (including X11/XWayland vs. native Wayland sessions), clipboard, hover/tooltip, and HiDPI checks on both platforms. Screen-reader accessibility (AccessKit) is not built into the custom CPU 2D renderer.
- Populated-history performance and peak memory/CPU during an actual 100 MiB upload.
- Remote CI execution and native installer/signing work for distribution. Current artifacts are unsigned portable development executables.
