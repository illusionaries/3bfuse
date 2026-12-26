# 3bfuse

Mount Peking University Blackboard (`course.pku.edu.cn`) as a clean, read-only **FUSE** filesystem on macOS (macFUSE 5.5.0+ FSKit) and Linux (`fuse3`).

## Features

- **Organized directory tree**:
  - `Current/` symlink to the latest semester + `Terms/<YYYY-YYYY-N>/<Course>/` (+ `Uncategorized/` if needed)
  - `Contents/` mirroring Blackboard folders & items with order prefixes (`01-`, `02-`) and **no flattening** (item titles are always preserved as subdirectories)
  - `Assignments/` curated per-assignment folders (`INFO.md`, `Attachments/`, `Submissions/`), linked from `Contents/` via relative symlinks
  - `Recordings/` (课堂实录) with local HLS playlists for published lecture replays and on-demand segment caching
  - `Announcements/` dated Markdown files (`YYYY-MM-DD_<Title>.md`)
  - `Grades.md` Markdown gradebook summary
- **Pure Rust & Cross-Platform (macOS + Linux)**:
  - Uses pure-Rust `fuser 0.23` (`AsyncFilesystem`): native **FSKit** (`MFMount.framework`) on macOS (macFUSE 5.5.0+), and `/dev/fuse` + `fusermount3` on Linux — no C shim or `libfuse` headers required
  - Strictly read-only (`noappledouble`, `noapplexattr` on macOS) with instant filtering of `.DS_Store`, `._*`, and Spotlight probes
  - Batched lazy `HEAD` requests cached in SQLite so Finder and Quick Look see accurate file sizes before opening
  - Single-flight download-on-open into a bounded LRU disk cache (default 2 GiB)
  - Tiered metadata TTL (15 min for current term, 24h for past terms) + manual `3bfuse refresh [path]`
- **Full i18n (`en` / `zh`)**:
  - Auto-detects system locale, overridable via `--lang en|zh` or `config.toml`
  - Optional `--ascii-paths` to localize CLI/Markdown while keeping mounted folder & file names in English
- **Standalone authentication**:
  - Direct PKU IAAA RSA login with OS keyring storage (macOS Keychain / Linux secret service), `0600` persisted session cookies, OTP/CAPTCHA support, and rate-limit-aware single-flight re-authentication

## Requirements

- **macOS**: [macFUSE](https://macfuse.github.io/) **5.5.0+** with the **macFUSE** File System Extension enabled in **System Settings → General → Login Items & Extensions → File System Extensions**
- **Linux**: `fuse3` (`fusermount3`) and OpenSSL / CA certificates
- Rust toolchain (Edition 2024)

## Build

```bash
cargo build --release
```

## Usage

```bash
# Sign in (stores password in macOS Keychain + session cookies in cache)
3bfuse login

# Mount in foreground (default: ~/Blackboard)
3bfuse mount

# Mount in background with Chinese UI/paths (or English paths with --ascii-paths)
3bfuse --lang zh mount --daemon ~/Blackboard
3bfuse --lang zh --ascii-paths mount --daemon ~/Blackboard

# Check mount & cache status
3bfuse status

# Refresh metadata (whole mount or specific relative path)
3bfuse refresh
3bfuse refresh "Current/操作系统"

# Unmount
3bfuse unmount

# Manage local cache & config
3bfuse cache show
3bfuse cache clear
3bfuse config show
3bfuse config set-lang zh

# Optional: inspect any virtual path directly without mounting
3bfuse inspect /
3bfuse --lang zh inspect /学期

# Optional: auto-mount at login via macOS LaunchAgent
3bfuse agent install
3bfuse agent status
3bfuse agent uninstall
```
## License

MIT
