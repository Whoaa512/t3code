---
name: build-desktop
description: Build and install the T3 Code Electron desktop app from source. Use when building distributables (DMG, AppImage, NSIS) or running desktop dev mode.
---

# Build Desktop App

## Dev mode

```bash
bun install
bun dev:desktop   # Electron app with hot reload
```

## Build distributable

```bash
bun install
bun build
bun dist:desktop:dmg:arm64       # macOS DMG (Apple Silicon)
bun dist:desktop:dmg:x64         # macOS DMG (Intel)
bun dist:desktop:dmg             # macOS DMG (universal)
bun dist:desktop:linux            # Linux AppImage
bun dist:desktop:win              # Windows NSIS installer
```

Signed macOS build (requires Xcode identity):

```bash
bun run dist:desktop:dmg:arm64 -- --signed
```

Unsigned builds require **System Settings → Privacy & Security → Open Anyway** on first launch.

Artifacts land in `release/`.
