# 🦀 rusTok

A fast, self-hosted, local-first TikTok-style short-video web app written in **Rust** (`axum` + `tokio` + `rusqlite`) with a vanilla HTML/CSS/JS frontend.

Drop `.mp4`, `.webm`, `.mov`, or `.m4v` files into local folders and **rusTok** turns each folder into a creator channel with an infinite no-repeat shuffle feed, Explore grid, Following view, SQLite-backed user accounts, an encrypted Rust Studio admin workspace, Discord inline video embeds, and a global bandwidth limiter.

---

## ✨ Features

- **Folder-as-Creator Architecture:** Point `folders.json` at one or more local directories—each folder (or subfolder) becomes an `@creator` channel automatically.
- **Infinite No-Repeat Shuffle Feed:** Fisher-Yates shuffle bag prevents back-to-back repeats while looping endlessly, with configurable slide preloading (`buffer_ahead`) and scroll cooldown (`scroll_delay_ms`).
- **Mobile & Desktop Responsive UI:** Full-bleed vertical viewport on mobile with floating action rail, swipe navigation, and a collapsible desktop sidebar (`<<` toggle).
- **Explore, Following & Profile Views:** Browse generated thumbnails in a TikTok-style Explore masonry grid, filter followed channels in Following, and view liked/uploaded videos in Profile.
- **SQLite Persistence & Multi-User Accounts:** Uses an embedded SQLite database (`rustok.db`, WAL mode) for user accounts (`Create Account` / `Log in`), likes, follows, comments, and video metadata.
- **Encrypted Rust Studio (`More (...) → Upload / Rust Studio`):**
  - Protected by Argon2id password hashing + session tokens (and Web Crypto client hashing over HTTPS or `localhost`).
  - Upload new videos directly into configured folders, rescan libraries, manage folder paths, adjust streaming/feed settings, and rotate the admin password in the browser.
- **Bandwidth-Friendly Streaming:**
  - Global token-bucket rate limiter (`max_mbps` in `folders.json`, default `10` Mbps).
  - Capped `2 MB` HTTP `Range` chunks so large files seek and start smoothly without saturating connections.
  - Optional automatic `720p` H.264/AAC low-bandwidth proxy generation (`proxy_above_mb`) with an **SD / HD** toggle pill in the player.
- **Discord Video Embeds & Reverse-Proxy Ready:** Sharing a `?v=` link injects Open Graph and Twitter Player meta tags (`og:video`, `og:image`) and respects `X-Forwarded-Proto` / `X-Forwarded-Host` behind Nginx Proxy Manager, Caddy, or Cloudflare Tunnel.
- **Keyboard, Mouse & Touch Controls:** Click/tap or press `Space` to pause/play, double-click/double-tap to like, swipe vertically on touchscreens, or use `Up`/`Down` arrows and `J`/`K` to navigate.

---

## 📦 Prerequisites

- **Rust toolchain** (1.75+ recommended): [rustup.rs](https://rustup.rs/)
- **`ffmpeg`** *(optional, recommended)*: Used for generating Explore thumbnails and optional low-bandwidth `720p` proxies.
  - **Windows:** `winget install Gyan.FFmpeg`
  - **Ubuntu / Debian:** `sudo apt install ffmpeg`
  - **macOS:** `brew install ffmpeg`

---

## 🚀 Quick Start

1. **Clone the repository:**
   ```bash
   git clone [https://github.com/](https://github.com/)<your-username>/rusTok.git
   cd rusTok
