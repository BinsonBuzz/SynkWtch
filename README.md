# SynkWtch

Syncs watch history and paused playback progress between Silo servers.

## Features
- **Real-time scrobble and watch push:** Mirrors watched toggles, unwatched toggles, and paused playback timestamps across peers.
- **Scheduled and manual history pull:** Imports remote watch history and resume positions on schedule or on demand.
- **Hub-and-Spoke or direct peer setups:** Sync two servers directly or relay across multiple Silo instances from a central hub.
- **Per-profile mapping:** Maps individual user profiles by name or UUID across servers.

## Installation
1. Download from the [Releases](https://github.com/BinsonBuzz/SynkWtch/releases) page.
2. In Silo, open **Settings -> Plugins -> Install from a file** and upload the `.zip` archive.

## Setup
1. Open **Settings -> Watch Providers -> SynkWtch**.
2. Enter the target **Silo Server URL** (for example `http://192.168.1.1:8090`).
3. Enter an **API key** from that user account with `catalog:read`, `libraries:read`, `watch:read`, and `watch:write` scopes.
4. Enter the **Target Profile** name (or leave **Target Profile** blank on first Connect to list available profiles).
5. Click Sync now to import existing watch history

**Note:** where it says "enter SynkWtch API" enter the Silo API key - the "SynkWtch API" text is hard-coded and can't be changed.

## Building from Source
This plugin compiles against the Silo Plugin SDK (`github.com/Silo-Server/silo-plugin-sdk`) mounted at `/sdk` (Go 1.26+):

```bash
docker run --rm -v "$PWD":/src -v /path/to/silo-plugin-sdk:/sdk -w /src golang:alpine sh -c '
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o plugin ./cmd/silo-watchprovider-hubspoke
'
```
Package `plugin` and `cmd/silo-watchprovider-hubspoke/manifest.json` into a `.zip` archive after updating the `checksum` field in `manifest.json` to match `sha256sum plugin`.
