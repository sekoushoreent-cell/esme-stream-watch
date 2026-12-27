# ESME Stream Watch

Autonomous livestream playout, provider monitoring and broadcast recovery, extracted from the operational system exhibited by ESME Systems. This is an independent source distribution, not access to a running production system.

## Scope

- Python horizontal and vertical controllers: discover user-provided videos, normalize to MPEG-TS, shuffle continuously, serve local HLS and publish to explicitly enabled RTMP/RTMPS destinations using FFmpeg.
- Node.js read-only Stream Watch: distinguish local playout, provider lifecycle, ingestion and stream health. Unknown or incomplete observations stay unknown.
- Adaptive recovery: durable replacement intent, reconciliation, duplicate prevention, bounded backoff, explicit stop/maintenance, verified replacement before exposing a new viewing target.
- One recovery feed per daemon; simultaneous observation of up to two feeds. The source system has qualified autonomous production recovery only on the horizontal feed. The vertical controller does not provide publisher output-progress telemetry, so do not enable production recovery for it without additional qualification.

## Quick start (macOS)

Prerequisites: Python 3.9+, Node.js 22+, FFmpeg/ffprobe with VideoToolbox and libx264, a Mac user session for launchd and Keychain. No Node/Python packages are required. This version targets macOS; other platforms are not qualified.

    python3 deployment/setup.py --templates
    npm test

Setup writes private templates inside the ignored .local directory; it never starts jobs. Add your own legally usable video clips to .local/horizontal/incoming and .local/vertical/incoming. In separate terminals:

    python3 streaming/horizontal/autopilot.py
    python3 streaming/vertical/autopilot.py
    curl http://127.0.0.1:18877/status
    curl http://127.0.0.1:18878/status

The controllers bind only to loopback. HLS is at /live.m3u8 when media has been normalized and the playlist is ready. Targets are disabled initially. Press Ctrl-C to stop. The runtime folders, logs, source clips and credentials must not be published.

## Your own broadcasts and OAuth

1. Establish your own YouTube live-streaming access, Google OAuth client and refresh authorization for the channel. Obtain a reusable ingest stream ID, ingest address and key for each orientation. Create/select and start the initial broadcast yourself (seed broadcast). This package automates replacement of a confirmed terminated broadcast; it does not create the initial account, stream or seed from scratch.
2. In Keychain Access add the stream key as a generic password for your current Mac user with service io.esme.streamwatch.horizontal.key or io.esme.streamwatch.vertical.key. Set the destination base_url in the corresponding .local targets.json to your provider's ingest URL without the stream key, and explicitly set enabled to true when ready to send real output. Select only your own destinations. FFmpeg passes the output URL to a child process; it may be visible to privileged/local process inspection even though logs are redacted. Use an isolated trusted machine.
3. Edit .local/recovery/config.json using your channel ID and actual stream identifiers; remove the vertical watchFeeds entry if you only have one feed. Keep feeds at exactly one item, matching a watchFeeds item. Set seedBroadcast to the exact independent broadcast ID for recovery. The template intentionally has placeholder identifiers and will fail closed until edited.
4. Enter your own OAuth client ID, client secret and refresh token in .local/recovery/credentials.json using a private local editor. File permissions must be 0600; credentials are not committed. The provider adapter verifies the returned channel. Observation supports read-only YouTube authorization; recovery requires YouTube write-capable authorization.
5. Start observation with mode OBSERVE and desired STOPPED or LIVE. OBSERVE never issues provider writes; STOPPED suppresses recovery but does not stop physical publishers. Run:

    node watch/collect.mjs
    node recovery/daemon.mjs
    node recovery/recoveryctl.mjs status

The collector writes stream-watch.json under .local/recovery. A fresh daemon projection can be used to avoid duplicate provider polling. When the daemon is unavailable, independent collection is read-only. API costs are locally estimated and not guaranteed to match actual provider quota accounting.

### Explicit recovery activation

First validate on your own independent unlisted test resources: set mode TEST, visibility unlisted, production false, seedBroadcast and desired LIVE. Stop the daemon before changing mode, feed identity or version; preserve and review state.json before creating a separately configured state root. Do not delete an unresolved deployment operation. For production, the existing recovery policy requires mode PRODUCTION, visibility public, productionApproved true, a user-owned thumbnail, title and description and a validated seed. Explicitly enable only after observation and test qualification. This repository has not been tested against your provider account.

To suppress recovery, run node recovery/recoveryctl.mjs MAINTENANCE or STOPPED; stop publishers separately. Never switch configuration in the middle of an unresolved write without reviewing persistent operation state.

## Launchd deployment (optional)

Setup generates plists in .local/launchd. Review each file. Running bootstrap manually starts the associated job; do not use alongside a manually started instance. Example, from repository root:

    launchctl bootstrap "gui/$(id -u)" "$PWD/.local/launchd/io.esme.streamwatch.horizontal.plist"
    launchctl bootout "gui/$(id -u)/io.esme.streamwatch.horizontal"

The labels are io.esme.streamwatch.horizontal, .vertical, .watch and .recovery. Recovery is opt-in and requires reviewed configuration. For unattended restart at login, install only reviewed templates in your own LaunchAgents directory and load them once. To uninstall, enter maintenance, unload the jobs, remove only those templates and preserve private state for review. No installation scripts modify other jobs.

## Architecture and validation

See docs/architecture.md. Run npm test for the isolated unit tests. Run python3 tests/playout-smoke.py for the local FFmpeg/HLS test (generated silent test pattern, temporary directories, no network publication). Provider write paths are tested against fakes, not a live account.

## License

MIT — see [LICENSE](LICENSE). This license applies to this standalone repository, not the private Voycerizer system, ESME branding, typefaces or media. No production credentials or private infrastructure are included.

See the [Voycerizer operational exhibition](https://voycerizer.esme.systems/) for the live, read-only portfolio demonstration.
