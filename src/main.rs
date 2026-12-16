use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Nonce,
};
use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Multipart, Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    path::{Component, Path as StdPath, PathBuf},
    pin::Pin,
    process::Command,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    task::{Context, Poll},
    time::{Duration, Instant, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncSeekExt, AsyncWriteExt, ReadBuf},
    sync::Mutex,
    time::Sleep,
};
use tokio_util::io::ReaderStream;
use tower_http::services::ServeDir;

// ---------- Config & Data Models ----------

#[derive(Serialize, Deserialize, Clone)]
struct FolderConfig {
    folders: Vec<String>,
    #[serde(default = "default_max_mbps")]
    max_mbps: u64,
    #[serde(default = "default_proxy_above_mb")]
    proxy_above_mb: u64,
    #[serde(default = "default_buffer_ahead")]
    buffer_ahead: usize,
    #[serde(default = "default_scroll_delay_ms")]
    scroll_delay_ms: u64,
    #[serde(default)]
    admin_password_hash: String,
    #[serde(default, skip_serializing)]
    admin_password: Option<String>,
}

fn default_max_mbps() -> u64 {
    10
}
fn default_proxy_above_mb() -> u64 {
    25
}
fn default_buffer_ahead() -> usize {
    1
}
fn default_scroll_delay_ms() -> u64 {
    250
}

// Legacy JSON structs for automatic one-time migration to SQLite
#[derive(Deserialize, Default)]
struct LegacyComment {
    video: String,
    author: String,
    text: String,
    likes: u64,
    created: String,
}

#[derive(Deserialize, Default)]
struct LegacyGlobalStore {
    #[serde(default)]
    views: HashMap<String, u64>,
    #[serde(default)]
    comments: Vec<LegacyComment>,
}

#[derive(Deserialize, Default)]
struct LegacyUserStore {
    #[serde(default)]
    likes: HashMap<String, bool>,
    #[serde(default)]
    follows: HashMap<String, bool>,
    #[serde(default)]
    liked_comments: HashSet<u64>,
}

#[derive(Serialize)]
struct ClientComment {
    id: i64,
    video: String,
    author: String,
    text: String,
    likes: u64,
    liked_by_me: bool,
    created: String,
}

#[derive(Serialize, Clone)]
struct CreatorInfo {
    handle: String,
    folder_name: String,
    video_count: usize,
    total_views: u64,
}

#[derive(Serialize)]
struct ClientState {
    user: String,
    authenticated: bool,
    views: HashMap<String, u64>,
    likes: HashMap<String, bool>,
    follows: HashMap<String, bool>,
    comments: Vec<ClientComment>,
    creators: Vec<CreatorInfo>,
    buffer_ahead: usize,
    scroll_delay_ms: u64,
}

#[derive(Serialize, Clone)]
struct VideoMeta {
    id: String,
    url: String,
    hd_url: Option<String>,
    has_proxy: bool,
    thumb_url: String,
    name: String,
    creator: String,
    folder: String,
}

#[derive(Clone)]
struct ResolvedVideo {
    meta: VideoMeta,
    original_path: PathBuf,
    proxy_path: Option<PathBuf>,
}

struct AdminSession {
    key: [u8; 32],
    expires_at: Instant,
}

struct AppState {
    db: std::sync::Mutex<Connection>,
    exe_dir: PathBuf,
    thumbs_dir: PathBuf,
    cache_dir: PathBuf,
    web_dir: PathBuf,
    config: RwLock<FolderConfig>,
    videos: RwLock<HashMap<String, ResolvedVideo>>,
    video_list: RwLock<Vec<VideoMeta>>,
    creators: RwLock<Vec<CreatorInfo>>,
    session_views: Mutex<HashSet<String>>,
    admin_sessions: Mutex<HashMap<String, AdminSession>>,
    admin_failures: Mutex<(u32, Option<Instant>)>,
    limiter: Arc<BandwidthLimiter>,
    has_ffmpeg: bool,
}

// ---------- Global Bandwidth Limiter ----------

struct BandwidthLimiter {
    bytes_per_sec: AtomicU64,
    start: Instant,
    next_slot_ms: AtomicU64,
}

impl BandwidthLimiter {
    fn new(max_mbps: u64) -> Self {
        Self {
            bytes_per_sec: AtomicU64::new(max_mbps.saturating_mul(125_000)),
            start: Instant::now(),
            next_slot_ms: AtomicU64::new(0),
        }
    }

    fn set_mbps(&self, max_mbps: u64) {
        self.bytes_per_sec
            .store(max_mbps.saturating_mul(125_000), Ordering::Relaxed);
    }

    fn reserve_delay(&self, bytes: usize) -> Option<Duration> {
        let bps = self.bytes_per_sec.load(Ordering::Relaxed);
        if bps == 0 || bytes == 0 {
            return None;
        }
        let now_ms = self.start.elapsed().as_millis() as u64;
        let cost_ms = (bytes as u64).saturating_mul(1000) / bps;
        if cost_ms == 0 {
            return None;
        }

        let mut prev = self.next_slot_ms.load(Ordering::Relaxed);
        loop {
            let base = prev.max(now_ms);
            let next = base + cost_ms;
            match self.next_slot_ms.compare_exchange_weak(
                prev,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    let wait = base.saturating_sub(now_ms);
                    if wait >= 5 {
                        return Some(Duration::from_millis(wait));
                    } else {
                        return None;
                    }
                }
                Err(actual) => prev = actual,
            }
        }
    }
}

struct ThrottledReader<R> {
    inner: R,
    limiter: Arc<BandwidthLimiter>,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl<R: AsyncRead + Unpin> AsyncRead for ThrottledReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Some(sleep) = self.sleep.as_mut() {
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.sleep = None;
        }

        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let read_bytes = buf.filled().len() - before;
                if let Some(delay) = self.limiter.reserve_delay(read_bytes) {
                    let mut timer = Box::pin(tokio::time::sleep(delay));
                    if timer.as_mut().poll(cx).is_pending() {
                        self.sleep = Some(timer);
                    }
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

// ---------- SQLite Initialization & Legacy Migration ----------

fn init_sqlite(exe_dir: &StdPath) -> Connection {
    let db_path = exe_dir.join("rustok.db");
    let conn = Connection::open(&db_path).expect("failed to open rustok.db");
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        CREATE TABLE IF NOT EXISTS users (
            username TEXT PRIMARY KEY,
            password_hash TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            username TEXT NOT NULL,
            expires_at INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS video_views (
            video_id TEXT PRIMARY KEY,
            views INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS user_likes (
            username TEXT NOT NULL,
            video_id TEXT NOT NULL,
            liked INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY (username, video_id)
        );
        CREATE TABLE IF NOT EXISTS user_follows (
            username TEXT NOT NULL,
            creator TEXT NOT NULL,
            followed INTEGER NOT NULL DEFAULT 1,
            PRIMARY KEY (username, creator)
        );
        CREATE TABLE IF NOT EXISTS comments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            video_id TEXT NOT NULL,
            author TEXT NOT NULL,
            text TEXT NOT NULL,
            likes INTEGER NOT NULL DEFAULT 0,
            created TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS comment_likes (
            username TEXT NOT NULL,
            comment_id INTEGER NOT NULL,
            PRIMARY KEY (username, comment_id)
        );
        ",
    )
    .expect("failed to initialize sqlite schema");

    // One-time migration from legacy data.json and users/*.json if DB is empty
    let view_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM video_views", [], |r| r.get(0))
        .unwrap_or(0);
    let comment_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM comments", [], |r| r.get(0))
        .unwrap_or(0);

    if view_count == 0 && comment_count == 0 {
        let legacy_data = exe_dir.join("data.json");
        if let Ok(raw) = std::fs::read_to_string(&legacy_data) {
            if let Ok(g) = serde_json::from_str::<LegacyGlobalStore>(&raw) {
                for (vid, cnt) in g.views {
                    let _ = conn.execute(
                        "INSERT OR IGNORE INTO video_views (video_id, views) VALUES (?1, ?2)",
                        params![vid, cnt as i64],
                    );
                }
                for c in g.comments {
                    let _ = conn.execute(
                        "INSERT INTO comments (video_id, author, text, likes, created) VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![c.video, c.author, c.text, c.likes as i64, c.created],
                    );
                }
                println!("   [db] migrated legacy data.json into rustok.db");
            }
        }

        let users_dir = exe_dir.join("users");
        if let Ok(entries) = std::fs::read_dir(&users_dir) {
            for e in entries.flatten() {
                let path = e.path();
                if path.extension().and_then(|s| s.to_str()) == Some("json") {
                    let uname = path
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .map(sanitize_slug)
                        .unwrap_or_else(|| "guest".to_string());
                    if let Ok(raw) = std::fs::read_to_string(&path) {
                        if let Ok(u) = serde_json::from_str::<LegacyUserStore>(&raw) {
                            for (vid, liked) in u.likes {
                                if liked {
                                    let _ = conn.execute(
                                        "INSERT OR IGNORE INTO user_likes (username, video_id, liked) VALUES (?1, ?2, 1)",
                                        params![uname, vid],
                                    );
                                }
                            }
                            for (creator, followed) in u.follows {
                                let _ = conn.execute(
                                    "INSERT OR IGNORE INTO user_follows (username, creator, followed) VALUES (?1, ?2, ?3)",
                                    params![uname, creator, if followed { 1 } else { 0 }],
                                );
                            }
                            for cid in u.liked_comments {
                                let _ = conn.execute(
                                    "INSERT OR IGNORE INTO comment_likes (username, comment_id) VALUES (?1, ?2)",
                                    params![uname, cid as i64],
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    conn
}

// ---------- Security & Crypto Helpers ----------

fn hash_password(plain: &str) -> Result<String, String> {
    let salt = SaltString::generate(&mut rand::thread_rng());
    Argon2::default()
        .hash_password(plain.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| e.to_string())
}

fn verify_password(plain: &str, phc_hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(phc_hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(plain.as_bytes(), &parsed)
        .is_ok()
}

fn random_token_b64(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    rand::thread_rng().fill_bytes(&mut buf);
    B64.encode(buf)
        .replace('+', "-")
        .replace('/', "_")
        .trim_end_matches('=')
        .to_string()
}

fn decrypt_admin_payload(key: &[u8; 32], iv_b64: &str, ct_b64: &str) -> Result<Vec<u8>, StatusCode> {
    let iv_bytes = B64.decode(iv_b64).map_err(|_| StatusCode::BAD_REQUEST)?;
    if iv_bytes.len() != 12 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let ct_bytes = B64.decode(ct_b64).map_err(|_| StatusCode::BAD_REQUEST)?;
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    cipher
        .decrypt(Nonce::from_slice(&iv_bytes), ct_bytes.as_ref())
        .map_err(|_| StatusCode::FORBIDDEN)
}

fn encrypt_admin_payload(key: &[u8; 32], plaintext: &[u8]) -> Result<(String, String), StatusCode> {
    let mut iv = [0u8; 12];
    rand::thread_rng().fill_bytes(&mut iv);
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let ct = cipher
        .encrypt(Nonce::from_slice(&iv), plaintext)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((B64.encode(iv), B64.encode(ct)))
}

fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let trimmed = part.trim();
        if let Some(val) = trimmed.strip_prefix(&format!("{name}=")) {
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

fn resolve_session_user(st: &AppState, headers: &HeaderMap) -> (String, bool) {
    if let Some(token) = extract_cookie(headers, "rustok_session") {
        let now = now_secs() as i64;
        let conn = st.db.lock().unwrap();
        if let Ok(Some(username)) = conn
            .query_row(
                "SELECT username FROM sessions WHERE token = ?1 AND expires_at > ?2",
                params![token, now],
                |r| r.get::<_, String>(0),
            )
            .optional()
        {
            return (username, true);
        }
    }
    ("guest".to_string(), false)
}

// ---------- General Helpers ----------

fn sanitize_slug(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .trim_start_matches('@')
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .take(32)
        .collect();
    if cleaned.is_empty() {
        "rusktok".to_string()
    } else {
        cleaned
    }
}

fn sanitize_filename(raw: &str) -> String {
    let clean: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .take(120)
        .collect();
    if clean.is_empty() || clean.starts_with('.') {
        format!("upload_{}.mp4", now_secs())
    } else {
        clean
    }
}

fn encode_uri_path(rel: &str) -> String {
    rel.split('/')
        .map(|seg| {
            let mut out = String::with_capacity(seg.len());
            for b in seg.bytes() {
                match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                        out.push(b as char);
                    }
                    _ => out.push_str(&format!("%{:02X}", b)),
                }
            }
            out
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn mime_for(path: &StdPath) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_lowercase()
        .as_str()
    {
        "mp4" | "m4v" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        _ => "application/octet-stream",
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn fnv1a_hash(s: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in s.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

fn check_ffmpeg() -> bool {
    let available = Command::new("ffmpeg")
        .arg("-version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);

    if !available {
        eprintln!("⚠️  WARNING: 'ffmpeg' was not found on your system PATH!");
        eprintln!("   rusTok will still stream videos, but thumbnails and low-bandwidth proxies are disabled.");
    }
    available
}

fn generate_thumbnail_sync(video_path: &StdPath, thumb_path: &StdPath) {
    if thumb_path.exists() {
        return;
    }
    let _ = Command::new("ffmpeg")
        .args([
            "-y",
            "-loglevel",
            "error",
            "-ss",
            "00:00:01",
            "-i",
            &video_path.to_string_lossy(),
            "-frames:v",
            "1",
            "-vf",
            "scale=360:-2",
            "-q:v",
            "6",
            &thumb_path.to_string_lossy(),
        ])
        .status();
}

fn cached_proxy_path(
    video_path: &StdPath,
    cache_dir: &StdPath,
    id: &str,
    threshold_bytes: u64,
) -> Option<PathBuf> {
    if threshold_bytes == 0 {
        return None;
    }
    let meta = std::fs::metadata(video_path).ok()?;
    if meta.len() <= threshold_bytes {
        return None;
    }
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let cache_key = fnv1a_hash(&format!("{id}:{}:{mtime}", meta.len()));
    Some(cache_dir.join(format!("{cache_key}.mp4")))
}

fn build_low_bw_proxy_sync(video_path: &StdPath, proxy_path: &StdPath, id: &str) -> bool {
    if proxy_path.exists() {
        return true;
    }
    let len_mb = std::fs::metadata(video_path)
        .map(|m| m.len() as f64 / (1024.0 * 1024.0))
        .unwrap_or(0.0);
    println!(
        "   [bg] transcoding 720p web proxy for {} ({:.1} MB)...",
        video_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(id),
        len_mb
    );

    let tmp_path = proxy_path.with_extension("tmp.mp4");
    let ok = Command::new("ffmpeg")
        .args([
            "-y",
            "-loglevel",
            "error",
            "-i",
            &video_path.to_string_lossy(),
            "-vf",
            "scale='min(720,iw)':-2",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-preset",
            "veryfast",
            "-crf",
            "27",
            "-maxrate",
            "1200k",
            "-bufsize",
            "2400k",
            "-c:a",
            "aac",
            "-b:a",
            "96k",
            "-movflags",
            "+faststart",
            &tmp_path.to_string_lossy(),
        ])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);

    if ok && std::fs::rename(&tmp_path, proxy_path).is_ok() {
        true
    } else {
        let _ = std::fs::remove_file(&tmp_path);
        false
    }
}

fn save_folder_config(exe_dir: &StdPath, cfg: &FolderConfig) {
    let config_path = exe_dir.join("folders.json");
    if let Ok(json) = serde_json::to_string_pretty(cfg) {
        let _ = std::fs::write(&config_path, json);
    }
}

fn load_or_create_folder_config(exe_dir: &StdPath) -> FolderConfig {
    let config_path = exe_dir.join("folders.json");
    if let Ok(raw) = std::fs::read_to_string(&config_path) {
        if let Ok(mut cfg) = serde_json::from_str::<FolderConfig>(&raw) {
            if cfg.folders.is_empty() {
                cfg.folders = vec!["videos".to_string()];
            }
            // If user seeded a plaintext "admin_password" in folders.json, convert it to Argon2id immediately
            if let Some(plain) = cfg.admin_password.take() {
                if !plain.trim().is_empty() {
                    if let Ok(h) = hash_password(plain.trim()) {
                        cfg.admin_password_hash = h;
                        save_folder_config(exe_dir, &cfg);
                        println!("   [auth] hashed admin_password in folders.json with Argon2id");
                    }
                }
            }
            return cfg;
        }
    }

    let default_videos = exe_dir.join("videos");
    let _ = std::fs::create_dir_all(&default_videos);

    let cfg = FolderConfig {
        folders: vec!["videos".to_string()],
        max_mbps: default_max_mbps(),
        proxy_above_mb: default_proxy_above_mb(),
        buffer_ahead: default_buffer_ahead(),
        scroll_delay_ms: default_scroll_delay_ms(),
        admin_password_hash: String::new(),
        admin_password: None,
    };
    save_folder_config(exe_dir, &cfg);
    cfg
}

struct MediaJob {
    id: String,
    video_path: PathBuf,
    thumb_path: PathBuf,
    target_proxy_path: Option<PathBuf>,
}

fn scan_configured_folders(
    exe_dir: &StdPath,
    thumbs_dir: &StdPath,
    cache_dir: &StdPath,
    cfg: &FolderConfig,
) -> (
    HashMap<String, ResolvedVideo>,
    Vec<VideoMeta>,
    Vec<String>,
    Vec<MediaJob>,
) {
    let _ = std::fs::create_dir_all(thumbs_dir);
    let _ = std::fs::create_dir_all(cache_dir);
    let threshold_bytes = cfg.proxy_above_mb.saturating_mul(1024 * 1024);

    let mut map = HashMap::new();
    let mut list = Vec::new();
    let mut configured_folders = Vec::new();
    let mut used_slugs = HashMap::<String, usize>::new();
    let mut jobs = Vec::new();

    for raw_folder in &cfg.folders {
        let p = PathBuf::from(raw_folder);
        let root = if p.is_absolute() { p } else { exe_dir.join(p) };
        let _ = std::fs::create_dir_all(&root);

        let base_name = root
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("videos");
        let base_slug = sanitize_slug(base_name);
        let count = used_slugs.entry(base_slug.clone()).or_insert(0);
        *count += 1;
        let folder_slug = if *count > 1 {
            format!("{}_{}", base_slug, count)
        } else {
            base_slug
        };

        configured_folders.push(folder_slug.clone());

        let mut stack = vec![root.clone()];
        while let Some(dir) = stack.pop() {
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for e in entries.flatten() {
                    let vp = e.path();
                    if vp.is_dir() {
                        stack.push(vp);
                    } else {
                        let ext = vp
                            .extension()
                            .and_then(|e| e.to_str())
                            .unwrap_or("")
                            .to_lowercase();
                        if ["mp4", "webm", "mov", "m4v"].contains(&ext.as_str()) {
                            let rel = vp
                                .strip_prefix(&root)
                                .unwrap_or(&vp)
                                .to_string_lossy()
                                .replace('\\', "/");

                            let parts: Vec<&str> = rel.split('/').collect();
                            let effective_folder = if parts.len() > 1 {
                                sanitize_slug(parts[0])
                            } else {
                                folder_slug.clone()
                            };
                            let creator = format!("@{effective_folder}");

                            let id = format!("{}/{}", folder_slug, rel);
                            let encoded_id = encode_uri_path(&id);

                            let thumb_file = format!("{}.jpg", fnv1a_hash(&id));
                            let thumb_path = thumbs_dir.join(&thumb_file);

                            let candidate_proxy =
                                cached_proxy_path(&vp, cache_dir, &id, threshold_bytes);
                            let proxy_ready = candidate_proxy
                                .as_ref()
                                .filter(|p| p.exists())
                                .cloned();
                            let has_proxy = proxy_ready.is_some();

                            let need_thumb = !thumb_path.exists();
                            let need_proxy = candidate_proxy.is_some() && !has_proxy;
                            if need_thumb || need_proxy {
                                jobs.push(MediaJob {
                                    id: id.clone(),
                                    video_path: vp.clone(),
                                    thumb_path,
                                    target_proxy_path: if need_proxy {
                                        candidate_proxy
                                    } else {
                                        None
                                    },
                                });
                            }

                            let meta = VideoMeta {
                                id: id.clone(),
                                url: format!("/video/{encoded_id}"),
                                hd_url: if has_proxy {
                                    Some(format!("/video-hd/{encoded_id}"))
                                } else {
                                    None
                                },
                                has_proxy,
                                thumb_url: format!("/thumbs/{thumb_file}"),
                                name: parts.last().copied().unwrap_or(rel.as_str()).to_string(),
                                creator,
                                folder: effective_folder,
                            };

                            map.insert(
                                id,
                                ResolvedVideo {
                                    meta: meta.clone(),
                                    original_path: vp,
                                    proxy_path: proxy_ready,
                                },
                            );
                            list.push(meta);
                        }
                    }
                }
            }
        }
    }

    list.sort_by(|a, b| a.id.cmp(&b.id));
    (map, list, configured_folders, jobs)
}

fn spawn_bg_media_jobs(st: Arc<AppState>, bg_jobs: Vec<MediaJob>) {
    if !st.has_ffmpeg || bg_jobs.is_empty() {
        return;
    }
    println!("   [bg] queued {} thumbnail/proxy job(s)...", bg_jobs.len());
    tokio::task::spawn_blocking(move || {
        for job in bg_jobs {
            generate_thumbnail_sync(&job.video_path, &job.thumb_path);
            if let Some(proxy_target) = job.target_proxy_path {
                if build_low_bw_proxy_sync(&job.video_path, &proxy_target, &job.id) {
                    let encoded_id = encode_uri_path(&job.id);
                    if let Ok(mut map) = st.videos.write() {
                        if let Some(entry) = map.get_mut(&job.id) {
                            entry.proxy_path = Some(proxy_target);
                            entry.meta.has_proxy = true;
                            entry.meta.hd_url = Some(format!("/video-hd/{encoded_id}"));
                        }
                    }
                    if let Ok(mut list) = st.video_list.write() {
                        if let Some(item) = list.iter_mut().find(|v| v.id == job.id) {
                            item.has_proxy = true;
                            item.hd_url = Some(format!("/video-hd/{encoded_id}"));
                        }
                    }
                }
            }
        }
        println!("   [bg] all thumbnails and proxies finished.");
    });
}

fn reload_library(st: &Arc<AppState>) -> usize {
    let cfg = st.config.read().unwrap().clone();
    st.limiter.set_mbps(cfg.max_mbps);

    let (videos_map, video_list, configured_folders, bg_jobs) =
        scan_configured_folders(&st.exe_dir, &st.thumbs_dir, &st.cache_dir, &cfg);

    let mut creator_handles: Vec<String> = configured_folders
        .into_iter()
        .map(|f| format!("@{f}"))
        .collect();
    for v in &video_list {
        if !creator_handles.contains(&v.creator) {
            creator_handles.push(v.creator.clone());
        }
    }

    let creators: Vec<CreatorInfo> = creator_handles
        .into_iter()
        .map(|handle| {
            let folder_name = handle.trim_start_matches('@').to_string();
            let video_count = video_list.iter().filter(|v| v.creator == handle).count();
            CreatorInfo {
                handle,
                folder_name,
                video_count,
                total_views: 0,
            }
        })
        .collect();

    let count = video_list.len();
    *st.videos.write().unwrap() = videos_map;
    *st.video_list.write().unwrap() = video_list;
    *st.creators.write().unwrap() = creators;

    spawn_bg_media_jobs(Arc::clone(st), bg_jobs);
    count
}

fn is_safe_rel_path(id: &str) -> bool {
    let rel = StdPath::new(id);
    rel.components().all(|c| matches!(c, Component::Normal(_)))
}

// ---------- Page & Public API Handlers ----------

#[derive(Deserialize)]
struct IndexQuery {
    v: Option<String>,
}

async fn serve_index(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<IndexQuery>,
) -> Response {
    let index_path = st.web_dir.join("index.html");
    let Ok(mut html) = tokio::fs::read_to_string(&index_path).await else {
        return (StatusCode::NOT_FOUND, "web/index.html not found").into_response();
    };

    if let Some(vid_id) = q.v {
        let maybe_meta = st
            .videos
            .read()
            .unwrap()
            .get(&vid_id)
            .map(|r| r.meta.clone());
        if let Some(meta) = maybe_meta {
            let proto = headers
                .get("x-forwarded-proto")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.split(',').next().unwrap_or("http").trim())
                .unwrap_or("http");
            let host = headers
                .get("x-forwarded-host")
                .or_else(|| headers.get(header::HOST))
                .and_then(|h| h.to_str().ok())
                .unwrap_or("127.0.0.1:7878");
            let origin = format!("{proto}://{host}");

            let title = html_escape(&meta.name);
            let creator = html_escape(&meta.creator);
            let page_url = format!("{origin}/?v={}", encode_uri_path(&meta.id));
            let video_url = format!("{origin}{}", meta.url);
            let thumb_url = format!("{origin}{}", meta.thumb_url);

            let og_tags = format!(
                r#"
    <meta property="og:site_name" content="rusTok 🦀">
    <meta property="og:type" content="video.other">
    <meta property="og:title" content="{creator} — {title}">
    <meta property="og:description" content="Watch on rusTok">
    <meta property="og:url" content="{page_url}">
    <meta property="og:image" content="{thumb_url}">
    <meta property="og:video" content="{video_url}">
    <meta property="og:video:secure_url" content="{video_url}">
    <meta property="og:video:type" content="video/mp4">
    <meta property="og:video:width" content="720">
    <meta property="og:video:height" content="1280">
    <meta name="twitter:card" content="player">
    <meta name="twitter:player" content="{video_url}">
"#
            );
            html = html.replace("</head>", &format!("{og_tags}</head>"));
        }
    }

    Html(html).into_response()
}

async fn api_videos(State(st): State<Arc<AppState>>) -> Json<Vec<VideoMeta>> {
    Json(st.video_list.read().unwrap().clone())
}

async fn api_state(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Json<ClientState> {
    let (user, authenticated) = resolve_session_user(&st, &headers);
    let creators_snapshot = st.creators.read().unwrap().clone();
    let vlist = st.video_list.read().unwrap().clone();
    let cfg = st.config.read().unwrap().clone();

    let (views, likes, mut follows, comments) = {
        let conn = st.db.lock().unwrap();

        for cr in &creators_snapshot {
            let _ = conn.execute(
                "INSERT OR IGNORE INTO user_follows (username, creator, followed) VALUES (?1, ?2, 1)",
                params![user, cr.handle],
            );
        }

        let mut views_map = HashMap::new();
        if let Ok(mut stmt) = conn.prepare("SELECT video_id, views FROM video_views") {
            if let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))) {
                for row in rows.flatten() {
                    views_map.insert(row.0, row.1.max(0) as u64);
                }
            }
        }

        let mut likes_map = HashMap::new();
        if let Ok(mut stmt) =
            conn.prepare("SELECT video_id, liked FROM user_likes WHERE username = ?1")
        {
            if let Ok(rows) = stmt.query_map(params![user], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
            }) {
                for row in rows.flatten() {
                    if row.1 {
                        likes_map.insert(row.0, true);
                    }
                }
            }
        }

        let mut follows_map = HashMap::new();
        if let Ok(mut stmt) =
            conn.prepare("SELECT creator, followed FROM user_follows WHERE username = ?1")
        {
            if let Ok(rows) = stmt.query_map(params![user], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
            }) {
                for row in rows.flatten() {
                    follows_map.insert(row.0, row.1);
                }
            }
        }

        let mut liked_cids = HashSet::new();
        if let Ok(mut stmt) =
            conn.prepare("SELECT comment_id FROM comment_likes WHERE username = ?1")
        {
            if let Ok(rows) = stmt.query_map(params![user], |r| r.get::<_, i64>(0)) {
                for cid in rows.flatten() {
                    liked_cids.insert(cid);
                }
            }
        }

        let mut comments_vec = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT id, video_id, author, text, likes, created FROM comments ORDER BY id ASC",
        ) {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, String>(5)?,
                ))
            }) {
                for (id, video, author, text, likes, created) in rows.flatten() {
                    comments_vec.push(ClientComment {
                        id,
                        video,
                        author,
                        text,
                        likes: likes.max(0) as u64,
                        liked_by_me: liked_cids.contains(&id),
                        created,
                    });
                }
            }
        }

        (views_map, likes_map, follows_map, comments_vec)
    };

    let mut creators = creators_snapshot;
    for cr in &mut creators {
        follows.entry(cr.handle.clone()).or_insert(true);
        cr.total_views = vlist
            .iter()
            .filter(|v| v.creator == cr.handle)
            .map(|v| *views.get(&v.id).unwrap_or(&0))
            .sum();
    }

    Json(ClientState {
        user,
        authenticated,
        views,
        likes,
        follows,
        comments,
        creators,
        buffer_ahead: cfg.buffer_ahead,
        scroll_delay_ms: cfg.scroll_delay_ms,
    })
}

// ---------- User Account Auth (Register / Login / Logout) ----------

#[derive(Deserialize)]
struct AuthBody {
    username: String,
    password: String,
}

#[derive(Serialize)]
struct AuthResponse {
    ok: bool,
    message: String,
    username: Option<String>,
}

fn build_session_cookie_response(token: &str, max_age_secs: i64, body: AuthResponse) -> Response {
    let cookie = format!(
        "rustok_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={max_age_secs}"
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::SET_COOKIE, cookie)
        .body(Body::from(serde_json::to_string(&body).unwrap()))
        .unwrap()
}

async fn api_register(State(st): State<Arc<AppState>>, Json(b): Json<AuthBody>) -> Response {
    let uname = sanitize_slug(&b.username);
    if uname == "guest" || uname.len() < 2 {
        return (
            StatusCode::BAD_REQUEST,
            Json(AuthResponse {
                ok: false,
                message: "Choose a username between 2 and 32 characters (not 'guest').".into(),
                username: None,
            }),
        )
            .into_response();
    }
    if b.password.len() < 4 {
        return (
            StatusCode::BAD_REQUEST,
            Json(AuthResponse {
                ok: false,
                message: "Password must be at least 4 characters.".into(),
                username: None,
            }),
        )
            .into_response();
    }

    let Ok(pw_hash) = hash_password(&b.password) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };

    let token = random_token_b64(32);
    let now = now_secs() as i64;
    let expires = now + 60 * 60 * 24 * 30;

    {
        let conn = st.db.lock().unwrap();
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM users WHERE username = ?1)",
                params![uname],
                |r| r.get(0),
            )
            .unwrap_or(false);
        if exists {
            return (
                StatusCode::CONFLICT,
                Json(AuthResponse {
                    ok: false,
                    message: format!("@{uname} is already taken."),
                    username: None,
                }),
            )
                .into_response();
        }
        let _ = conn.execute(
            "INSERT INTO users (username, password_hash, created_at) VALUES (?1, ?2, ?3)",
            params![uname, pw_hash, now],
        );
        let _ = conn.execute(
            "INSERT INTO sessions (token, username, expires_at) VALUES (?1, ?2, ?3)",
            params![token, uname, expires],
        );
    }

    build_session_cookie_response(
        &token,
        60 * 60 * 24 * 30,
        AuthResponse {
            ok: true,
            message: format!("Account @{uname} created!"),
            username: Some(uname),
        },
    )
}

async fn api_login(State(st): State<Arc<AppState>>, Json(b): Json<AuthBody>) -> Response {
    let uname = sanitize_slug(&b.username);
    let stored_hash: Option<String> = {
        let conn = st.db.lock().unwrap();
        conn.query_row(
            "SELECT password_hash FROM users WHERE username = ?1",
            params![uname],
            |r| r.get(0),
        )
        .optional()
        .unwrap_or(None)
    };

    let Some(hash) = stored_hash else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(AuthResponse {
                ok: false,
                message: "Invalid username or password.".into(),
                username: None,
            }),
        )
            .into_response();
    };

    if !verify_password(&b.password, &hash) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(AuthResponse {
                ok: false,
                message: "Invalid username or password.".into(),
                username: None,
            }),
        )
            .into_response();
    }

    let token = random_token_b64(32);
    let expires = (now_secs() as i64) + 60 * 60 * 24 * 30;
    {
        let conn = st.db.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO sessions (token, username, expires_at) VALUES (?1, ?2, ?3)",
            params![token, uname, expires],
        );
    }

    build_session_cookie_response(
        &token,
        60 * 60 * 24 * 30,
        AuthResponse {
            ok: true,
            message: format!("Signed in as @{uname}"),
            username: Some(uname),
        },
    )
}

async fn api_logout(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(token) = extract_cookie(&headers, "rustok_session") {
        let conn = st.db.lock().unwrap();
        let _ = conn.execute("DELETE FROM sessions WHERE token = ?1", params![token]);
    }
    build_session_cookie_response(
        "",
        0,
        AuthResponse {
            ok: true,
            message: "Signed out (using @guest)".into(),
            username: None,
        },
    )
}

// ---------- Likes, Views, Follows & Comments ----------

#[derive(Deserialize)]
struct LikeBody {
    id: String,
    liked: bool,
}

async fn api_like(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(b): Json<LikeBody>,
) -> impl IntoResponse {
    let (user, _) = resolve_session_user(&st, &headers);
    let conn = st.db.lock().unwrap();
    if b.liked {
        let _ = conn.execute(
            "INSERT OR REPLACE INTO user_likes (username, video_id, liked) VALUES (?1, ?2, 1)",
            params![user, b.id],
        );
    } else {
        let _ = conn.execute(
            "DELETE FROM user_likes WHERE username = ?1 AND video_id = ?2",
            params![user, b.id],
        );
    }
    StatusCode::OK
}

#[derive(Deserialize)]
struct ViewBody {
    id: String,
}

async fn api_view(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(b): Json<ViewBody>,
) -> impl IntoResponse {
    let (user, _) = resolve_session_user(&st, &headers);
    let key = format!("{user}:{}", b.id);
    if st.session_views.lock().await.insert(key) {
        let conn = st.db.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO video_views (video_id, views) VALUES (?1, 1)
             ON CONFLICT(video_id) DO UPDATE SET views = views + 1",
            params![b.id],
        );
    }
    StatusCode::OK
}

#[derive(Deserialize)]
struct FollowBody {
    creator: String,
    followed: bool,
}

async fn api_follow(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(b): Json<FollowBody>,
) -> impl IntoResponse {
    let (user, _) = resolve_session_user(&st, &headers);
    let conn = st.db.lock().unwrap();
    let _ = conn.execute(
        "INSERT OR REPLACE INTO user_follows (username, creator, followed) VALUES (?1, ?2, ?3)",
        params![user, b.creator, if b.followed { 1 } else { 0 }],
    );
    StatusCode::OK
}

#[derive(Deserialize)]
struct CommentBody {
    video: String,
    text: String,
}

async fn api_add_comment(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(b): Json<CommentBody>,
) -> impl IntoResponse {
    if b.text.trim().is_empty() {
        return StatusCode::BAD_REQUEST;
    }
    let (user, _) = resolve_session_user(&st, &headers);
    let conn = st.db.lock().unwrap();
    let _ = conn.execute(
        "INSERT INTO comments (video_id, author, text, likes, created) VALUES (?1, ?2, ?3, 0, ?4)",
        params![
            b.video,
            format!("@{user}"),
            b.text.trim(),
            now_secs().to_string()
        ],
    );
    StatusCode::OK
}

#[derive(Deserialize)]
struct CommentLikeBody {
    id: i64,
    liked: bool,
}

async fn api_comment_like(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(b): Json<CommentLikeBody>,
) -> impl IntoResponse {
    let (user, _) = resolve_session_user(&st, &headers);
    let conn = st.db.lock().unwrap();
    if b.liked {
        let changed = conn
            .execute(
                "INSERT OR IGNORE INTO comment_likes (username, comment_id) VALUES (?1, ?2)",
                params![user, b.id],
            )
            .unwrap_or(0);
        if changed > 0 {
            let _ = conn.execute(
                "UPDATE comments SET likes = likes + 1 WHERE id = ?1",
                params![b.id],
            );
        }
    } else {
        let changed = conn
            .execute(
                "DELETE FROM comment_likes WHERE username = ?1 AND comment_id = ?2",
                params![user, b.id],
            )
            .unwrap_or(0);
        if changed > 0 {
            let _ = conn.execute(
                "UPDATE comments SET likes = MAX(0, likes - 1) WHERE id = ?1",
                params![b.id],
            );
        }
    }
    StatusCode::OK
}

async fn api_delete_comment(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    let (user, _) = resolve_session_user(&st, &headers);
    let author_tag = format!("@{user}");
    let conn = st.db.lock().unwrap();
    let _ = conn.execute(
        "DELETE FROM comments WHERE id = ?1 AND author = ?2",
        params![id, author_tag],
    );
    StatusCode::OK
}

// ---------- Rust Studio (Encrypted Admin Portal API) ----------

#[derive(Serialize)]
struct StudioStatusResponse {
    has_password: bool,
}

async fn api_studio_status(State(st): State<Arc<AppState>>) -> Json<StudioStatusResponse> {
    let has_password = !st.config.read().unwrap().admin_password_hash.is_empty();
    Json(StudioStatusResponse { has_password })
}

#[derive(Deserialize)]
struct StudioUnlockBody {
    password: String,
    #[serde(default)]
    setup: bool,
}

#[derive(Serialize)]
struct StudioUnlockResponse {
    ok: bool,
    message: String,
    session_token: Option<String>,
    aes_key_b64: Option<String>,
}

async fn api_studio_unlock(
    State(st): State<Arc<AppState>>,
    Json(b): Json<StudioUnlockBody>,
) -> Response {
    // Rate-limit failed admin attempts (15s cooldown after 5 failures)
    {
        let mut guard = st.admin_failures.lock().await;
        if let Some(until) = guard.1 {
            if Instant::now() < until {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(StudioUnlockResponse {
                        ok: false,
                        message: "Too many attempts. Wait 15 seconds.".into(),
                        session_token: None,
                        aes_key_b64: None,
                    }),
                )
                    .into_response();
            } else {
                *guard = (0, None);
            }
        }
    }

    let current_hash = st.config.read().unwrap().admin_password_hash.clone();
    if current_hash.is_empty() {
        if !b.setup || b.password.trim().len() < 4 {
            return (
                StatusCode::BAD_REQUEST,
                Json(StudioUnlockResponse {
                    ok: false,
                    message: "Set an admin password (min 4 characters) to initialize Rust Studio."
                        .into(),
                    session_token: None,
                    aes_key_b64: None,
                }),
            )
                .into_response();
        }
        let Ok(new_hash) = hash_password(b.password.trim()) else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        {
            let mut cfg = st.config.write().unwrap();
            cfg.admin_password_hash = new_hash;
            save_folder_config(&st.exe_dir, &cfg);
        }
    } else if !verify_password(b.password.trim(), &current_hash) {
        let mut guard = st.admin_failures.lock().await;
        guard.0 += 1;
        if guard.0 >= 5 {
            guard.1 = Some(Instant::now() + Duration::from_secs(15));
        }
        return (
            StatusCode::UNAUTHORIZED,
            Json(StudioUnlockResponse {
                ok: false,
                message: "Incorrect Rust Studio password.".into(),
                session_token: None,
                aes_key_b64: None,
            }),
        )
            .into_response();
    }

    *st.admin_failures.lock().await = (0, None);

    let session_token = random_token_b64(32);
    let mut aes_key = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut aes_key);
    let aes_key_b64 = B64.encode(aes_key);

    st.admin_sessions.lock().await.insert(
        session_token.clone(),
        AdminSession {
            key: aes_key,
            expires_at: Instant::now() + Duration::from_secs(3600),
        },
    );

    Json(StudioUnlockResponse {
        ok: true,
        message: "Rust Studio unlocked".into(),
        session_token: Some(session_token),
        aes_key_b64: Some(aes_key_b64),
    })
    .into_response()
}

async fn validate_admin_key(st: &AppState, headers: &HeaderMap) -> Result<[u8; 32], StatusCode> {
    let token = headers
        .get("x-studio-token")
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let mut sessions = st.admin_sessions.lock().await;
    let Some(sess) = sessions.get(token) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if Instant::now() > sess.expires_at {
        sessions.remove(token);
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(sess.key)
}

#[derive(Deserialize, Serialize)]
struct EncryptedEnvelope {
    iv: String,
    ct: String,
}

#[derive(Serialize, Deserialize)]
struct StudioConfigView {
    folders: Vec<String>,
    max_mbps: u64,
    proxy_above_mb: u64,
    buffer_ahead: usize,
    scroll_delay_ms: u64,
    video_count: usize,
}

async fn api_studio_get_config(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<EncryptedEnvelope>, StatusCode> {
    let key = validate_admin_key(&st, &headers).await?;
    let cfg = st.config.read().unwrap().clone();
    let vcount = st.video_list.read().unwrap().len();
    let view = StudioConfigView {
        folders: cfg.folders,
        max_mbps: cfg.max_mbps,
        proxy_above_mb: cfg.proxy_above_mb,
        buffer_ahead: cfg.buffer_ahead,
        scroll_delay_ms: cfg.scroll_delay_ms,
        video_count: vcount,
    };
    let plain = serde_json::to_vec(&view).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let (iv, ct) = encrypt_admin_payload(&key, &plain)?;
    Ok(Json(EncryptedEnvelope { iv, ct }))
}

#[derive(Deserialize)]
struct StudioSaveConfigPayload {
    folders: Vec<String>,
    max_mbps: u64,
    proxy_above_mb: u64,
    buffer_ahead: usize,
    scroll_delay_ms: u64,
    #[serde(default)]
    new_password: Option<String>,
}

async fn api_studio_save_config(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(env): Json<EncryptedEnvelope>,
) -> Result<Json<EncryptedEnvelope>, StatusCode> {
    let key = validate_admin_key(&st, &headers).await?;
    let plain = decrypt_admin_payload(&key, &env.iv, &env.ct)?;
    let payload: StudioSaveConfigPayload =
        serde_json::from_slice(&plain).map_err(|_| StatusCode::BAD_REQUEST)?;

    let cleaned_folders: Vec<String> = payload
        .folders
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if cleaned_folders.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    {
        let mut cfg = st.config.write().unwrap();
        cfg.folders = cleaned_folders;
        cfg.max_mbps = payload.max_mbps;
        cfg.proxy_above_mb = payload.proxy_above_mb;
        cfg.buffer_ahead = payload.buffer_ahead;
        cfg.scroll_delay_ms = payload.scroll_delay_ms;
        if let Some(npw) = payload.new_password {
            if npw.trim().len() >= 4 {
                if let Ok(h) = hash_password(npw.trim()) {
                    cfg.admin_password_hash = h;
                }
            }
        }
        save_folder_config(&st.exe_dir, &cfg);
    }

    let count = reload_library(&st);
    let resp_json = serde_json::to_vec(&serde_json::json!({
        "ok": true,
        "video_count": count
    }))
    .unwrap();
    let (iv, ct) = encrypt_admin_payload(&key, &resp_json)?;
    Ok(Json(EncryptedEnvelope { iv, ct }))
}

async fn api_studio_rescan(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(env): Json<EncryptedEnvelope>,
) -> Result<Json<EncryptedEnvelope>, StatusCode> {
    let key = validate_admin_key(&st, &headers).await?;
    let _ = decrypt_admin_payload(&key, &env.iv, &env.ct)?;
    let count = reload_library(&st);
    let resp_json = serde_json::to_vec(&serde_json::json!({
        "ok": true,
        "video_count": count
    }))
    .unwrap();
    let (iv, ct) = encrypt_admin_payload(&key, &resp_json)?;
    Ok(Json(EncryptedEnvelope { iv, ct }))
}

async fn api_studio_upload(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Result<Json<EncryptedEnvelope>, StatusCode> {
    let key = validate_admin_key(&st, &headers).await?;

    let mut folder_idx: Option<usize> = None;
    let mut subfolder = String::new();
    let mut uploaded_files: Vec<(String, Vec<u8>)> = Vec::new();

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        if name == "meta_iv" || name == "meta_ct" {
            // Handled after reading fields
        }
        if name == "folder_index" {
            if let Ok(txt) = field.text().await {
                folder_idx = txt.trim().parse::<usize>().ok();
            }
        } else if name == "subfolder" {
            if let Ok(txt) = field.text().await {
                let cleaned = sanitize_slug(&txt);
                if !txt.trim().is_empty() {
                    subfolder = cleaned;
                }
            }
        } else if name == "file" {
            let fname = field
                .file_name()
                .map(sanitize_filename)
                .unwrap_or_else(|| format!("upload_{}.mp4", now_secs()));
            let ext = StdPath::new(&fname)
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or("")
                .to_lowercase();
            if !["mp4", "webm", "mov", "m4v"].contains(&ext.as_str()) {
                return Err(StatusCode::BAD_REQUEST);
            }
            let bytes = field.bytes().await.map_err(|_| StatusCode::BAD_REQUEST)?;
            if !bytes.is_empty() {
                uploaded_files.push((fname, bytes.to_vec()));
            }
        }
    }

    let idx = folder_idx.ok_or(StatusCode::BAD_REQUEST)?;
    if uploaded_files.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    let target_root = {
        let cfg = st.config.read().unwrap();
        let raw = cfg.folders.get(idx).ok_or(StatusCode::BAD_REQUEST)?;
        let p = PathBuf::from(raw);
        if p.is_absolute() {
            p
        } else {
            st.exe_dir.join(p)
        }
    };

    let dest_dir = if subfolder.is_empty() {
        target_root
    } else {
        target_root.join(&subfolder)
    };
    tokio::fs::create_dir_all(&dest_dir)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut saved_names = Vec::new();
    for (fname, data) in uploaded_files {
        let mut dest_path = dest_dir.join(&fname);
        if dest_path.exists() {
            let stem = StdPath::new(&fname)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("video");
            let ext = StdPath::new(&fname)
                .extension()
                .and_then(|s| e_to_str(s))
                .unwrap_or("mp4");
            dest_path = dest_dir.join(format!("{stem}_{}.{ext}", now_secs()));
        }
        let mut f = tokio::fs::File::create(&dest_path)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        f.write_all(&data)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        saved_names.push(
            dest_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or(&fname)
                .to_string(),
        );
    }

    let count = reload_library(&st);
    let resp_json = serde_json::to_vec(&serde_json::json!({
        "ok": true,
        "saved": saved_names,
        "video_count": count
    }))
    .unwrap();
    let (iv, ct) = encrypt_admin_payload(&key, &resp_json)?;
    Ok(Json(EncryptedEnvelope { iv, ct }))
}

fn e_to_str(s: &std::ffi::OsStr) -> Option<&str> {
    s.to_str()
}

// ---------- Media Streaming & Thumbnails ----------

async fn serve_thumb(State(st): State<Arc<AppState>>, Path(file): Path<String>) -> Response {
    if !is_safe_rel_path(&file) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = st.thumbs_dir.join(&file);
    match tokio::fs::File::open(&path).await {
        Ok(f) => {
            let stream = ReaderStream::new(f);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "image/jpeg")
                .header(header::CACHE_CONTROL, "public, max-age=86400")
                .body(Body::from_stream(stream))
                .unwrap()
        }
        Err(_) => {
            let fallback_svg = r##"<svg xmlns="http://www.w3.org/2000/svg" width="360" height="640" viewBox="0 0 360 640">
  <rect width="360" height="640" fill="#181818"/>
  <text x="50%" y="48%" fill="#fe2c55" font-family="sans-serif" font-size="22" font-weight="bold" text-anchor="middle">rusTok</text>
  <text x="50%" y="53%" fill="#777" font-family="sans-serif" font-size="13" text-anchor="middle">Loading Preview...</text>
</svg>"##;
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "image/svg+xml")
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::from(fallback_svg))
                .unwrap()
        }
    }
}

async fn stream_video_inner(
    st: Arc<AppState>,
    headers: HeaderMap,
    id: String,
    force_hd: bool,
) -> Response {
    if !is_safe_rel_path(&id) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let target_path = {
        let map = st.videos.read().unwrap();
        let Some(resolved) = map.get(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if !force_hd {
            resolved
                .proxy_path
                .clone()
                .unwrap_or_else(|| resolved.original_path.clone())
        } else {
            resolved.original_path.clone()
        }
    };

    let Ok(meta) = tokio::fs::metadata(&target_path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let len = meta.len();
    if len == 0 {
        return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
    }
    let ctype = mime_for(&target_path);

    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes=").map(|s| s.to_string()));

    let (start, end, status) = match range {
        Some(r) => {
            let mut it = r.split('-');
            let a: u64 = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let b: u64 = it
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(len - 1)
                .min(len - 1);
            if a > b {
                return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
            }
            (a, b, StatusCode::PARTIAL_CONTENT)
        }
        None => (0, len - 1, StatusCode::OK),
    };

    let mut file = match tokio::fs::File::open(&target_path).await {
        Ok(f) => f,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    if start > 0 && file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }

    let send_len = end - start + 1;
    let limited_reader = tokio::io::AsyncReadExt::take(file, send_len);
    let throttled = ThrottledReader {
        inner: limited_reader,
        limiter: Arc::clone(&st.limiter),
        sleep: None,
    };
    let stream = ReaderStream::with_capacity(throttled, 64 * 1024);

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, ctype)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, send_len.to_string())
        .header(header::CACHE_CONTROL, "private, max-age=3600");

    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{len}"));
    }
    builder.body(Body::from_stream(stream)).unwrap()
}

async fn stream_video(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    stream_video_inner(st, headers, id, false).await
}

async fn stream_video_hd(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    stream_video_inner(st, headers, id, true).await
}

fn open_browser_cross_platform(url: &str) {
    let u = url.to_string();
    std::thread::spawn(move || {
        #[cfg(target_os = "windows")]
        {
            let _ = Command::new("cmd").args(["/C", "start", "", &u]).spawn();
        }
        #[cfg(target_os = "linux")]
        {
            let _ = Command::new("xdg-open").arg(&u).spawn();
        }
        #[cfg(target_os = "macos")]
        {
            let _ = Command::new("open").arg(&u).spawn();
        }
    });
}

// ---------- Main ----------

#[tokio::main]
async fn main() {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."));

    let web_dir = exe_dir.join("web");
    let thumbs_dir = exe_dir.join("thumbs");
    let cache_dir = exe_dir.join("cache");

    println!("🦀 rusTok server starting...");
    let has_ffmpeg = check_ffmpeg();
    let db_conn = init_sqlite(&exe_dir);
    let folder_cfg = load_or_create_folder_config(&exe_dir);

    let (videos_map, video_list, configured_folders, bg_jobs) =
        scan_configured_folders(&exe_dir, &thumbs_dir, &cache_dir, &folder_cfg);

    let mut creator_handles: Vec<String> = configured_folders
        .into_iter()
        .map(|f| format!("@{f}"))
        .collect();
    for v in &video_list {
        if !creator_handles.contains(&v.creator) {
            creator_handles.push(v.creator.clone());
        }
    }

    let creators: Vec<CreatorInfo> = creator_handles
        .into_iter()
        .map(|handle| {
            let folder_name = handle.trim_start_matches('@').to_string();
            let video_count = video_list.iter().filter(|v| v.creator == handle).count();
            CreatorInfo {
                handle,
                folder_name,
                video_count,
                total_views: 0,
            }
        })
        .collect();

    println!("   database       : {}", exe_dir.join("rustok.db").display());
    println!("   web folder     : {}", web_dir.display());
    println!("   config file    : {}", exe_dir.join("folders.json").display());
    println!("   folders loaded : {}", creators.len());
    println!("   videos indexed : {}", video_list.len());
    println!("   buffer ahead   : {} video(s)", folder_cfg.buffer_ahead);
    println!("   scroll delay   : {} ms", folder_cfg.scroll_delay_ms);
    println!(
        "   bandwidth cap  : {} Mbps ({:.2} MB/s)",
        folder_cfg.max_mbps,
        (folder_cfg.max_mbps as f64) / 8.0
    );

    let limiter = Arc::new(BandwidthLimiter::new(folder_cfg.max_mbps));
    let state = Arc::new(AppState {
        db: std::sync::Mutex::new(db_conn),
        exe_dir,
        thumbs_dir,
        cache_dir,
        web_dir: web_dir.clone(),
        config: RwLock::new(folder_cfg),
        videos: RwLock::new(videos_map),
        video_list: RwLock::new(video_list),
        creators: RwLock::new(creators),
        session_views: Mutex::new(HashSet::new()),
        admin_sessions: Mutex::new(HashMap::new()),
        admin_failures: Mutex::new((0, None)),
        limiter,
        has_ffmpeg,
    });

    spawn_bg_media_jobs(Arc::clone(&state), bg_jobs);

    let upload_routes = Router::new()
        .route("/api/studio/upload", post(api_studio_upload))
        .layer(DefaultBodyLimit::max(250 * 1024 * 1024));

    let app = Router::new()
        .route("/", get(serve_index))
        .route("/index.html", get(serve_index))
        .route("/api/videos", get(api_videos))
        .route("/api/state", get(api_state))
        .route("/api/register", post(api_register))
        .route("/api/login", post(api_login))
        .route("/api/logout", post(api_logout))
        .route("/api/like", post(api_like))
        .route("/api/view", post(api_view))
        .route("/api/follow", post(api_follow))
        .route("/api/comments", post(api_add_comment))
        .route("/api/comment-like", post(api_comment_like))
        .route("/api/comments/{id}", delete(api_delete_comment))
        .route("/api/studio/status", get(api_studio_status))
        .route("/api/studio/unlock", post(api_studio_unlock))
        .route("/api/studio/config", get(api_studio_get_config))
        .route("/api/studio/config", post(api_studio_save_config))
        .route("/api/studio/rescan", post(api_studio_rescan))
        .merge(upload_routes)
        .route("/thumbs/{file}", get(serve_thumb))
        .route("/video/{*id}", get(stream_video))
        .route("/video-hd/{*id}", get(stream_video_hd))
        .fallback_service(ServeDir::new(&web_dir))
        .with_state(state);

    let bind_addr = "0.0.0.0:7878";
    let local_url = "http://127.0.0.1:7878";
    println!("   listening on   : http://{bind_addr} (local: {local_url})");

    open_browser_cross_platform(local_url);

    let listener = tokio::net::TcpListener::bind(bind_addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}