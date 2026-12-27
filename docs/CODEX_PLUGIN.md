# CoSyncX lab for Codex

Candidate 1.0.0-beta.4 for isolated evaluation. Use a disposable workspace and initialized test profiles. The package does not configure Syncthing or install itself. Build from the repository root using a new destination.

~~~powershell
python tools/build_codex_plugin.py dist/cosyncx-lab-1.0.0-beta.4
python tools/audit_lab.py --integration
python -B tools/audit_scenarios.py
python -B tools/audit_scenarios.py --hub
~~~

The marketplace contains `.agents/plugins/marketplace.json` and `plugins/cosyncx`. Test with a Python interpreter on PATH as `python` on Windows and `python3` on POSIX. The hook commands use the standard library. See [Codex hooks](https://developers.openai.com/codex/hooks/) for the host interface. Treat the configured executable, plugin code, local profiles, both clients and shared content as trusted. Keep the plugin data directory private and outside both shares. Do not mix publishers.

## Explicit lab configuration

With no `PLUGIN_DATA/config.json` the plugin skips transfer. The following example uses placeholder paths and peer ID. The Codex host provides PLUGIN_DATA and PLUGIN_ROOT. Use absolute paths to real directories without links. The profile, plugin data, exchange and project must be disjoint. The plugin data and exchange need hard link support on the same volume.

~~~json
{
  "mode": "handoff",
  "transfer": "both",
  "missing_history": "defer",
  "profile": "D:/Lab/profile",
  "exchange": "D:/Lab/exchange",
  "folder": "chat",
  "workspace_folder": "workspace",
  "local_root": "D:/Lab/projects",
  "remote_roots": ["/home/demo/projects", "/Users/demo/projects"],
  "peer": "REPLACE_WITH_SYNCTHING_HUB_DEVICE_ID",
  "url": "http://127.0.0.1:18384",
  "syncthing_config": "D:/Lab/transport/config.xml",
  "codex": "D:/Lab/bin/codex.exe"
}
~~~

- Use the existing encrypted hub topology on each test client. Share only `exchange/sessions` for chats and optionally `local_root` under a different folder ID. The hub uses receiveencrypted. Set the same folder password on authorized clients for that folder. Configure exactly one other device per share. The plugin verifies local share identity, path, peer and encryption setting. A client cannot independently attest to the remote disk.
- Use `transfer` values `both`, `send` or `receive`. The plugin direction controls local profile operations. Use sendreceive transport for publication. Receive mode also accepts receiveonly shares. Existing Syncthing settings stay unchanged. Always specify `mode` as shown. Legacy send mode lacks the full handoff protocol.
- Use an initialized profile with a compatible state_5.sqlite, threads and thread_spawn_edges. Metadata files in cosyncx-meta bind the title or parent edge to the SHA-256 digest of the rollout. A missing pair stays pending. Local indexes are rebuilt via Codex. Profile databases, keys and backups stay local. Current rollout content may itself contain sensitive text. Backups and both endpoint shares are plaintext.
- Review `stignore.fragment` before using it as part of the project share's .stignore on each client. Generate a preview in the lab with `python -c "import sys; sys.path.insert(0,'src'); from pathlib import Path; import cosync_workspace as w; w.inspect(Path('D:/Lab/projects'),Path('D:/Lab/data'))"` using an existing data folder. Rules include .git and local runtimes. Project-owned .cargo is retained. The suggested rules exclude .env variants, credentials.toml and common key files. Review the local sensitive_candidates list and any intentional exceptions before enabling a share. Do this before sharing. Only Syncthing applies exclusions. No automatic dependency installs or changes to project files.

## Processing

SessionStart returns a short OS and status hint immediately from local data. A second asynchronous action, UserPromptSubmit and Stop trigger reconciliation. Stop prioritizes its own transcript. Up to 128 queued publications are attempted per invocation. Interrupted markers survive a restart. The background worker retries transient failures after 0.3, 0.9 and 2 seconds. SessionStart adds up to three more waits of 3, 4 and 5 seconds. The publication lock is released between attempts. The local context expires after 30 seconds.

When the chat transport is still unavailable, one background hook per plugin data directory can wait for Syncthing. It checks the local API at most 13 times with pauses of up to four seconds, stopping the poll loop about 65 seconds after hook startup at the latest. An in-flight API call and the final reconciliation can take additional time. No chat inventory is rebuilt during these pauses. Once ready, the hook rechecks the configuration and processes the current queue. A configuration change stops the old retry. Conflicting histories with equal counts wait for resolution. The hook does not change Syncthing's reconnect interval. It exits after the retry window. A longer outage or a later arrival needs a new hook event. No permanent watcher runs.

Chat restore waits for an idle, connected, error-free folder with a stable hub and local sequence. A per-thread writer lock defers busy chats. The receiver records a backup and journal, applies supported paths, checks the Codex index and publishes `restore-status.json`. A confirmed event can accompany PENDING while unrelated work waits. COMPLETE describes local processing. It cannot guarantee that every other client has received the change.

Visible user and assistant messages decide divergent histories. A differing tie waits for an unambiguous change. There is no automatic merging. Equivalent paths and a strict continuation of a child stream may resolve without a tie. Only active histories are published. Archiving locally does not recall previously distributed files. Linear pages of a main thread can be flattened in a temporary directory. Branches, missing parents, unsupported formats and conflicting metadata may require review.

An optional existing Cursor extension reads the absolute `nexusSync.restoreStatusFile` pointing to the plugin's restore-status.json. Its `nexusSync.autoReloadAfterRestore` setting defaults to false. With it enabled, a verified import can trigger `workbench.action.reloadWindow` once per event. No GUI is required for the lab audit.

## Recovery and troubleshooting

Keep the Syncthing configuration XML outside profile, data, exchange and project. A configuration path inside one of these locations stops the plugin. Syncthing operates independently and must already have the correct exclusions on each device. The plugin cannot recall files already sent.

Each publication has a private .publish journal until scan succeeds. It records the previous and proposed digests, relative path and metadata. Do not delete the journal or the last backup while a transfer is pending. The next hook retries interrupted pairs before considering a newer local history. Scans are grouped by folder and URL length. A per-chat failure is recorded in issues.json. Correct invalid source headers on the originating device. Derived .sent and verified.json caches can be rebuilt. A verified .previous backup can recover after a rotation interruption. Corrupt generations require review.

The missing_history policy defaults to defer. If a previously published file disappears but its sidecar remains, MISSING_HISTORY means the local history has diverged from that sidecar or there is insufficient evidence to repair it. Use restore_local only after confirming the disappearance was unintended. It permits republication of a changed local history when the last sent digest matches the remaining sidecar. A matching unchanged local copy can repair the exact bytes when queued. No repair is attempted against a different existing history without normal conflict checks.

SCANNED means a local send pass completed. It gives no delivery guarantee. The optional Cursor status reader in this release supports the SCANNED state and a separate project pending flag. Project reports check manifest changes and runtime presence on PATH in all three modes. They do not execute runtimes or install dependencies. Keep secrets in trusted, access-controlled storage. Staged messages, titles, journals and backup files may contain sensitive content.

## Offline diagnostics

Run from the unpacked marketplace root with a private test data directory. Replace the sample path. The init command creates a new receive configuration and refuses to overwrite an existing one. Fill in the paths and the hub device ID before validation. Keep the Codex executable and Syncthing XML outside the profile, both shares and plugin data.

~~~powershell
python -B plugins/cosyncx/cosync_cli.py init --data D:/Lab/data
python -B plugins/cosyncx/cosync_cli.py doctor --data D:/Lab/data
python -B plugins/cosyncx/cosync_cli.py restore-copy --data D:/Lab/data --output D:/Lab/recovery
~~~

Doctor reports local configuration error codes, queue depth, status and aggregate issue counts. Exit 2 indicates a configuration or input error. A clean local check cannot certify the transport, remote storage or editor. Inspect the local issues.json for IDs only on a trusted endpoint. A differing tie stays queued for manual review. A missing parent, pair or history requires checking the source and waiting for the next transfer. Retry a busy chat on the next event. Cursor shows the first issue category in the status bar and the category counts in the tooltip. Only an indexed change event may request a window reload.

Restore-copy verifies the latest backup manifest and database integrity, then exports the selected files into a new directory outside the active roots. Its parent must exist. It requires a valid configuration. The result is a subset of a profile and may contain private history. Keep that directory private. No history is applied to a running client by this command.

For timing runs from the source archive, build the marketplace first, then run `python -B tools/bench_release.py dist/cosyncx-lab-1.0.0-beta.4 --repeat 3`. To compare two releases add the previous unpacked marketplace before the current one. Results include all samples in JSON.

## Portable beta candidate

Use Python 3.11 or later. For a test installation, copy the release archive and the installer from the source bundle into your private lab and verify the checksum against a trusted copy. In the example below replace the digest and destination first.

~~~powershell
python -B tools/install_lab.py dist/cosyncx-lab-1.0.0-beta.4.zip --destination D:/Lab/new-test --sha256 EXPECTED_DIGEST
~~~

The installer creates a new marketplace directory inside the destination. It leaves the host, Syncthing and existing profiles unchanged. Use the root of that marketplace for the CLI examples. The optional Cursor extension source is under cursor-extension in the source archive. Its plugin status view uses nexusSync.restoreStatusFile pointing to the private restore-status.json and nexusSync.autoReloadAfterRestore (off by default). File counts are from the Syncthing chat share. The queue count covers local chat markers and may include a blocked publication. A workspace remembers 128 recent reload IDs. The older snapshot UI retains its existing labels.

Project diagnostics list missing runtimes discovered via PATH and absent node_modules and .dart_tool directories and missing local .venv or venv markers (pyvenv.cfg). Ignored environment directories are checked again on the next hook with a ready project share, even when Syncthing has no new revision. Projects with externally managed environments may still show a missing local environment. Treat the results as hints. Remote project layouts must be mapped in remote_roots. The plugin cannot infer arbitrary roots, dependency versions or every SDK. Apply exclusions independently on each endpoint. Keep secret credentials out of both shares.

### Waiting for a complete message

If a paginated transfer contains both legacy user events and completed user items, the receiver compares their text and repetition counts. An unmatched user event leaves that thread and its children pending before import. Other ready threads can proceed. Check that the sender finished writing and that the corrected history and its matching metadata arrived. The next hook retries. Event-only histories remain supported. Unsupported mixed histories can require manual inspection. Existing recovery journals from earlier failed imports are preserved and may require separate recovery.

On Windows, child repair also accepts an absolute Unix path left by another device when the local rollout is missing. The repair checks the restored file and workspace by filesystem identity so Windows extended path prefixes do not cause repeated retries.
