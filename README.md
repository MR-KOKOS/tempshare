<img src="assets/icon.svg" width="64" height="64" alt="">

# TempShare

> [!WARNING]
> **Experimental.** I built this for myself and it hasn't been tested against a live B2 bucket end to end yet. Expect rough edges, don't point it at a bucket you care about, and don't rely on it for anything important.

I kept needing to send someone a file "for a day or so" without putting it on Google Drive forever or fighting with a messenger's size limit. I already had a private Backblaze B2 bucket, so TempShare is the small window I wanted on top of it: drop a file in, get a link that expires, paste it to a friend.

<p>
  <img src="docs/screenshots/main.png" width="260" alt="Main window with recent uploads and link expiry options">
  <img src="docs/screenshots/uploading.png" width="260" alt="Light theme while files are uploading">
  <img src="docs/screenshots/settings.png" width="260" alt="Connection settings">
</p>

## What it does

- Drop files on the window (or click to browse). They upload to your bucket and the link lands on your clipboard.
- Pick how long links last: 5 minutes up to 7 days, which is B2's limit.
- Click a file in the list to copy its link again, or renew it if it expired.
- Trash icon deletes the file from the bucket. Links expiring doesn't delete anything on its own.

The bucket stays private. Links are signed B2 download URLs, so anyone who has one can download the file until it expires.

It's a single Rust binary for Windows and Linux. No Electron, no rclone, no GPU needed. The UI is drawn on the CPU and it talks to the B2 API directly. Keys are kept in Windows Credential Manager or the Linux Secret Service.

## Getting started

You need a private B2 bucket and an application key limited to it, with `listBuckets`, `listFiles`, `writeFiles`, `shareFiles` and `deleteFiles`.

```sh
cargo run --release
```

The settings screen opens the first time. Enter the bucket name, key ID and key, then hit `connect`. Files are capped at 100 MiB each.

There are no signed releases. CI builds unsigned binaries for Windows and Linux on every push, under the Actions tab.

More detail on how retries, deletion and offline queueing work is in [docs/USAGE.md](docs/USAGE.md).

## Status

What's been checked and what hasn't is in [docs/VALIDATION.md](docs/VALIDATION.md). The short version: unit tests and local HTTP fixtures pass, the window starts on Windows and Linux, but real uploads to B2 and keychain behavior on real desktops haven't been verified. Screen readers aren't supported.

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo run --release -- --smoke-test   # opens the window for 2s, no network
```

Tests don't need B2 credentials.

## License

MIT. The bundled Hack font has its own license, see [assets/Hack-LICENSE.txt](assets/Hack-LICENSE.txt).
