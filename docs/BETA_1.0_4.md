# CoSyncX 1.0.0-beta.4

This prerelease is for isolated evaluation. Use synthetic data with a disposable Codex profile. Keep the current chat, real workspace and production Syncthing outside the lab.

## Choose a download

- The Windows, Linux and macOS ZIPs include a native console app with the managed Syncthing engine, licenses and a separate Codex marketplace directory. Choose the CPU architecture in the filename. The executables are unsigned. On macOS and Linux, preserve executable permissions or run `chmod +x ./cosyncx` after extraction.
- Already running Syncthing? The smaller `cosyncx-lab-1.0.0-beta.4.zip` contains just the marketplace for all three systems. Extract it into an empty private folder, preserving the hidden .agents directory. Alternatively use `tools/install_lab.py` from the source ZIP with the SHA-256 of this smaller archive.
- The optional Cursor status extension is distributed separately. It reads a local restore status file. Automatic reload requires explicit configuration and a confirmed indexed import.

## First run

1. Check the ZIP against SHA256SUMS.txt. Extract outside every shared directory. From the extracted platform folder run `./cosyncx plugin --help` or `.\cosyncx.exe plugin --help` in PowerShell.
2. Run `./cosyncx plugin init --data /absolute/private/plugin-data` with your own new directory. The default is receive. Fill in config.json for the disposable profile. Use `plugin doctor --data` with the same absolute directory to check it. This CLI does not register a plugin, start synchronization or modify a running service.
3. See `marketplace/plugins/cosyncx/README.md` for the configuration schema and local marketplace setup. Register the marketplace in an isolated Codex environment. Use the private plugin data directory supplied by that environment. Hooks require Python 3.11+ on PATH, Codex CLI and a configured Syncthing transport. A compiled companion alone does not run the hooks.
4. Each client pairs only with the designated encrypted Syncthing hub. Use the same folder password on trusted clients. Keep the password off the storage hub. A local scan does not confirm delivery. Start with one test history and check the title, messages, mapped working directory and child link after import.

## What changed

The reconnect waiter polls the connection while offline and fully checks the share again on reconnect. An isolated Windows test with a simulated offline peer measured 37 local API requests versus 85 previously. The observed memory peak stayed near 41 MiB. The result is a single comparison. It does not measure real network speed.

## Remaining acceptance

- Test on a separately authorized Mac and an independent Linux client with temporary profiles. Repeat the Windows, macOS and Linux handoff through one encrypted VPS, including changes while peers are offline.
- Confirm the Cursor UI, preservation of a busy chat and a single reload after successful indexing in an authorized test window.
- Verify direct WAN behavior separately. Previous Beta.3 testing used a Windows client and a Linux client on the same host as a separate encrypted hub, with SSH tunnels. The third client in that rehearsal was a second Windows profile.
- Hosted builds and automated checks do not replace these device tests. No production rollout is part of this release.

The source archive includes the lab reports and test scripts. Earlier VPS scripts pin older package hashes and are historical reproductions. They do not certify Beta.4.
