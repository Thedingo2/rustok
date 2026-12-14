use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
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
    io::{AsyncRead, AsyncSeekExt, ReadBuf},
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
}

fn default_max_mbps() -> u64 {
    10 // 10 Mbps (~1.25 MB/s) global bandwidth cap; set to 0 for unlimited
}

fn default_proxy_above_mb() -> u64 {
    25 // Auto-generate a lightweight 720p web proxy in background for videos larger than 25 MB
}

fn default_buffer_ahead() -> usize {
    1 // Number of upcoming videos to buffer after the active video reaches canplay
}

fn default_scroll_delay_ms() -> u64 {
    250 // Wait 250ms after scrolling stops before starting video streams
}

#[derive(Serialize, Deserialize, Clone)]
struct Comment {
    id: u64,
    video: String,
    author: String,
    text: String,
    likes: u64,
    created: String,
}

#[derive(Serialize, Deserialize, Clone, Default)]
struct GlobalStore {
    views: HashMap<String, u64>,
    comments: Vec<Comment>,
    next_comment_id: u64,
}

#[derive(Serialize, Deserialize, Clone, Default)]
struct UserStore {
    likes: HashMap<String, bool>,
    follows: HashMap<String, bool>,
    liked_comments: HashSet<u64>,
}

#[derive(Serialize)]
struct ClientComment {
    id: u64,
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

struct AppState {
    global: Mutex<GlobalStore>,
    data_path: PathBuf,
    users_dir: PathBuf,
    thumbs_dir: PathBuf,
    web_dir: PathBuf,
    videos: RwLock<HashMap<String, ResolvedVideo>>,
    video_list: RwLock<Vec<VideoMeta>>,
    creators: Vec<CreatorInfo>,
    session_views: Mutex<HashSet<String>>,
    limiter: Arc<BandwidthLimiter>,
    buffer_ahead: usize,
    scroll_delay_ms: u64,
}

// ---------- Global Bandwidth Limiter ----------

struct BandwidthLimiter {
    bytes_per_sec: u64,
    start: Instant,
    next_slot_ms: AtomicU64,
}

impl BandwidthLimiter {
    fn new(max_mbps: u64) -> Self {
        let bytes_per_sec = max_mbps.saturating_mul(125_000);
        Self {
            bytes_per_sec,
            start: Instant::now(),
            next_slot_ms: AtomicU64::new(0),
        }
    }

    fn reserve_delay(&self, bytes: usize) -> Option<Duration> {
        if self.bytes_per_sec == 0 || bytes == 0 {
            return None;
        }
        let now_ms = self.start.elapsed().as_millis() as u64;
        let cost_ms = (bytes as u64).saturating_mul(1000) / self.bytes_per_sec;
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

// ---------- Helpers ----------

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

fn user_from_headers(headers: &HeaderMap) -> String {
    headers
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .map(sanitize_slug)
        .unwrap_or_else(|| "guest".to_string())
}

fn load_user_store(users_dir: &StdPath, user: &str) -> UserStore {
    let path = users_dir.join(format!("{user}.json"));
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

async fn save_user_store(users_dir: &StdPath, user: &str, ustore: &UserStore) {
    let _ = tokio::fs::create_dir_all(users_dir).await;
    let path = users_dir.join(format!("{user}.json"));
    if let Ok(json) = serde_json::to_vec_pretty(ustore) {
        let _ = tokio::fs::write(path, json).await;
    }
}

async fn save_global(state: &Arc<AppState>) {
    let g = state.global.lock().await;
    if let Ok(json) = serde_json::to_vec_pretty(&*g) {
        let _ = tokio::fs::write(&state.data_path, json).await;
    }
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

fn load_or_create_folder_config(exe_dir: &StdPath) -> FolderConfig {
    let config_path = exe_dir.join("folders.json");
    if let Ok(raw) = std::fs::read_to_string(&config_path) {
        if let Ok(cfg) = serde_json::from_str::<FolderConfig>(&raw) {
            if !cfg.folders.is_empty() {
                return cfg;
            }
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
    };
    if let Ok(json) = serde_json::to_string_pretty(&cfg) {
        let _ = std::fs::write(&config_path, json);
    }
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

fn is_safe_rel_path(id: &str) -> bool {
    let rel = StdPath::new(id);
    rel.components().all(|c| matches!(c, Component::Normal(_)))
}

// ---------- API & Page Handlers ----------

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
    let user = user_from_headers(&headers);
    let mut ustore = load_user_store(&st.users_dir, &user);

    for c in &st.creators {
        ustore.follows.entry(c.handle.clone()).or_insert(true);
    }
    save_user_store(&st.users_dir, &user, &ustore).await;

    let g = st.global.lock().await;
    let comments = g
        .comments
        .iter()
        .map(|c| ClientComment {
            id: c.id,
            video: c.video.clone(),
            author: c.author.clone(),
            text: c.text.clone(),
            likes: c.likes,
            liked_by_me: ustore.liked_comments.contains(&c.id),
            created: c.created.clone(),
        })
        .collect();

    let vlist = st.video_list.read().unwrap().clone();
    let mut creators = st.creators.clone();
    for cr in &mut creators {
        cr.total_views = vlist
            .iter()
            .filter(|v| v.creator == cr.handle)
            .map(|v| *g.views.get(&v.id).unwrap_or(&0))
            .sum();
    }

    Json(ClientState {
        user,
        views: g.views.clone(),
        likes: ustore.likes,
        follows: ustore.follows,
        comments,
        creators,
        buffer_ahead: st.buffer_ahead,
        scroll_delay_ms: st.scroll_delay_ms,
    })
}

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
    let user = user_from_headers(&headers);
    let mut ustore = load_user_store(&st.users_dir, &user);
    ustore.likes.insert(b.id, b.liked);
    save_user_store(&st.users_dir, &user, &ustore).await;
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
    let user = user_from_headers(&headers);
    let key = format!("{user}:{}", b.id);
    let fresh = st.session_views.lock().await.insert(key);
    if fresh {
        let mut g = st.global.lock().await;
        *g.views.entry(b.id).or_insert(0) += 1;
        drop(g);
        save_global(&st).await;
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
    let user = user_from_headers(&headers);
    let mut ustore = load_user_store(&st.users_dir, &user);
    ustore.follows.insert(b.creator, b.followed);
    save_user_store(&st.users_dir, &user, &ustore).await;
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
    let user = user_from_headers(&headers);
    let mut g = st.global.lock().await;
    let id = g.next_comment_id;
    g.next_comment_id += 1;
    g.comments.push(Comment {
        id,
        video: b.video,
        author: format!("@{user}"),
        text: b.text.trim().to_string(),
        likes: 0,
        created: now_secs().to_string(),
    });
    drop(g);
    save_global(&st).await;
    StatusCode::OK
}

#[derive(Deserialize)]
struct CommentLikeBody {
    id: u64,
    liked: bool,
}

async fn api_comment_like(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(b): Json<CommentLikeBody>,
) -> impl IntoResponse {
    let user = user_from_headers(&headers);
    let mut ustore = load_user_store(&st.users_dir, &user);
    let mut g = st.global.lock().await;

    if let Some(c) = g.comments.iter_mut().find(|c| c.id == b.id) {
        if b.liked && ustore.liked_comments.insert(b.id) {
            c.likes += 1;
        } else if !b.liked && ustore.liked_comments.remove(&b.id) {
            c.likes = c.likes.saturating_sub(1);
        }
    }
    drop(g);
    save_global(&st).await;
    save_user_store(&st.users_dir, &user, &ustore).await;
    StatusCode::OK
}

async fn api_delete_comment(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<u64>,
) -> impl IntoResponse {
    let user = user_from_headers(&headers);
    let author_tag = format!("@{user}");
    let mut g = st.global.lock().await;
    g.comments.retain(|c| !(c.id == id && c.author == author_tag));
    drop(g);
    save_global(&st).await;
    StatusCode::OK
}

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
        // No Range header -> send complete file (200 OK) so Save/Download never truncates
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

    let data_path = exe_dir.join("data.json");
    let users_dir = exe_dir.join("users");
    let web_dir = exe_dir.join("web");
    let thumbs_dir = exe_dir.join("thumbs");
    let cache_dir = exe_dir.join("cache");
    let _ = std::fs::create_dir_all(&users_dir);

    let global: GlobalStore = std::fs::read_to_string(&data_path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default();

    let folder_cfg = load_or_create_folder_config(&exe_dir);
    println!("🦀 rusTok server starting...");
    let has_ffmpeg = check_ffmpeg();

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
            let total_views = video_list
                .iter()
                .filter(|v| v.creator == handle)
                .map(|v| *global.views.get(&v.id).unwrap_or(&0))
                .sum();
            CreatorInfo {
                handle,
                folder_name,
                video_count,
                total_views,
            }
        })
        .collect();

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

    let state = Arc::new(AppState {
        global: Mutex::new(global),
        data_path,
        users_dir,
        thumbs_dir,
        web_dir: web_dir.clone(),
        videos: RwLock::new(videos_map),
        video_list: RwLock::new(video_list),
        creators,
        session_views: Mutex::new(HashSet::new()),
        limiter: Arc::new(BandwidthLimiter::new(folder_cfg.max_mbps)),
        buffer_ahead: folder_cfg.buffer_ahead,
        scroll_delay_ms: folder_cfg.scroll_delay_ms,
    });

    save_global(&state).await;

    if has_ffmpeg && !bg_jobs.is_empty() {
        let bg_state = Arc::clone(&state);
        println!("   [bg] queued {} thumbnail/proxy job(s)...", bg_jobs.len());
        tokio::task::spawn_blocking(move || {
            for job in bg_jobs {
                generate_thumbnail_sync(&job.video_path, &job.thumb_path);
                if let Some(proxy_target) = job.target_proxy_path {
                    if build_low_bw_proxy_sync(&job.video_path, &proxy_target, &job.id) {
                        let encoded_id = encode_uri_path(&job.id);
                        if let Ok(mut map) = bg_state.videos.write() {
                            if let Some(entry) = map.get_mut(&job.id) {
                                entry.proxy_path = Some(proxy_target);
                                entry.meta.has_proxy = true;
                                entry.meta.hd_url = Some(format!("/video-hd/{encoded_id}"));
                            }
                        }
                        if let Ok(mut list) = bg_state.video_list.write() {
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

    let app = Router::new()
        .route("/", get(serve_index))
        .route("/index.html", get(serve_index))
        .route("/api/videos", get(api_videos))
        .route("/api/state", get(api_state))
        .route("/api/like", post(api_like))
        .route("/api/view", post(api_view))
        .route("/api/follow", post(api_follow))
        .route("/api/comments", post(api_add_comment))
        .route("/api/comment-like", post(api_comment_like))
        .route("/api/comments/{id}", delete(api_delete_comment))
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
