# Architecture and boundaries

User media -> normalized HLS segments -> shuffled local playout -> FFmpeg publisher -> provider ingest.
The monitor combines local controller status/HLS with authoritative provider stream and broadcast observations. A live broadcast and a healthy ingest are distinct states.

Recovery uses the same observations, a durable state and a per-instance lock. It confirms termination before replacement, persists intent before the create call, reconciles ambiguous creation using a unique marker, verifies stream binding and ingestion, transitions the replacement and verifies live state before updating the viewing target. Local repairs are limited to the dedicated Stream Watch launchd labels. Failed API reads cannot establish termination.

The original streaming engines and recovered core algorithms were copied from current local source, not an old Git revision. Production-specific media export discovery was removed; stream identity, paths, runtime state, credentials and monitoring feed selection are configured independently. The source system's private data, launch agents, prior backups, production fault scripts, account IDs, logs, receipts, artwork and media are not distributed. The private portfolio exporter remains outside this package.

Components: streaming/horizontal and streaming/vertical (Python standard library, FFmpeg); watch/projection and collect (read-only); providers/youtube (OAuth and provider API); recovery/core, engine, adaptive and daemon (persistence and recovery); deployment/setup.py (private configuration and launchd templates).
