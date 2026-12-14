const $ = (id) => document.getElementById(id);
const feed = $("feed");

let state = null;           // {user, views, likes, follows, comments, creators, buffer_ahead, scroll_delay_ms}
let allVideos = [];         // Raw list from /api/videos
let activePool = [];        // Filtered list currently feeding the infinite loop
let shuffleBag = [];        // No-repeat shuffle queue
let renderedCards = [];     // Video objects currently rendered in #feed
let currentIndex = 0;
let muted = true;
let currentPanelVideo = null;
let currentUser = localStorage.getItem("rusktok_user") || "";
let activeView = "foryou";
let activeFeedFilter = null; // null | { type: "creator", value: "@meme" } | { type: "following" }
let exploreCategory = "All";

// ---------- Streaming Queue, Dwell Timer, Stall Watchdog & Abort-on-Skip ----------
const MAX_RETRIES = 2;
const STALL_TIMEOUT_MS = 8500;
const completedCards = new Set(); // card indices whose video reached canplaythrough/ended
let settleTimer = null;
let queueGeneration = 0;

const getBufferAhead = () =>
  typeof state?.buffer_ahead === "number" ? Math.max(0, state.buffer_ahead) : 1;
const getScrollDelayMs = () =>
  typeof state?.scroll_delay_ms === "number" ? Math.max(0, state.scroll_delay_ms) : 250;

const icon = (id) => `<svg class="ic"><use href="icons.svg#${id}"/></svg>`;

const encodeVideoPath = (prefix, id) =>
  prefix + id.split("/").map(encodeURIComponent).join("/");

const safeVideoUrl = (id, retry = 0) => {
  const base = encodeVideoPath("/video/", id);
  return retry > 0 ? `${base}?r=${retry}` : base;
};
const safeHdVideoUrl = (id, retry = 0) => {
  const base = encodeVideoPath("/video-hd/", id);
  return retry > 0 ? `${base}?r=${retry}` : base;
};

function cardTargetUrl(card, v, retry = 0) {
  return card?.dataset.hd === "1" ? safeHdVideoUrl(v.id, retry) : safeVideoUrl(v.id, retry);
}

function setBufferingUI(card, isBuffering) {
  const shell = card?.querySelector(".player-shell");
  if (!shell) return;
  shell.classList.toggle("is-buffering", isBuffering);
}

function setErrorUI(card, hasError, msg = "Video failed to load") {
  const shell = card?.querySelector(".player-shell");
  if (!shell) return;
  shell.classList.toggle("has-error", hasError);
  const label = shell.querySelector(".error-text");
  if (label) label.textContent = msg;
}

function clearStallTimer(vid) {
  if (vid._stallTimer) {
    clearTimeout(vid._stallTimer);
    vid._stallTimer = null;
  }
}

function armStallWatchdog(card, vid, v, isActive) {
  clearStallTimer(vid);
  vid._stallTimer = setTimeout(() => {
    vid._stallTimer = null;
    if (!vid.src || card.dataset.loaded === "1") return;
    const retries = Number(card.dataset.retries || "0");
    if (retries < MAX_RETRIES) {
      const nextRetry = retries + 1;
      card.dataset.retries = String(nextRetry);
      setBufferingUI(card, true);
      setErrorUI(card, false);
      vid.src = cardTargetUrl(card, v, nextRetry);
      vid.load();
      if (isActive && !card.querySelector(".player-shell")?.classList.contains("user-paused")) {
        vid.play().catch(() => {});
      }
      armStallWatchdog(card, vid, v, isActive);
    } else {
      abortCardStream(card);
      setBufferingUI(card, false);
      setErrorUI(card, true, "Stream timed out");
    }
  }, STALL_TIMEOUT_MS);
}

function abortCardStream(card) {
  const vid = card?.querySelector("video");
  if (!vid) return;
  clearStallTimer(vid);
  vid.pause();
  // Only drop unfinished streams; keep already-buffered videos intact so scrolling back up is instant
  if (card.dataset.loaded !== "1" && vid.getAttribute("src")) {
    vid.removeAttribute("src");
    vid.load();
    card.dataset.attached = "0";
  }
  setBufferingUI(card, false);
}

function attachAndStreamCard(card, v, idx, isActive) {
  const vid = card.querySelector("video");
  const shell = card.querySelector(".player-shell");
  if (!vid) return;

  setErrorUI(card, false);
  const desiredPreload = isActive ? "auto" : "metadata";
  if (vid.preload !== desiredPreload) {
    vid.preload = desiredPreload;
  }

  if (card.dataset.attached !== "1" || !vid.getAttribute("src")) {
    const retries = Number(card.dataset.retries || "0");
    card.dataset.attached = "1";
    card.dataset.loaded = "0";
    if (isActive) setBufferingUI(card, true);
    vid.src = cardTargetUrl(card, v, retries);
    armStallWatchdog(card, vid, v, isActive);
  } else if (isActive && vid.readyState < 3) {
    setBufferingUI(card, true);
    armStallWatchdog(card, vid, v, true);
  }

  if (isActive && activeView === "foryou" && !shell?.classList.contains("user-paused")) {
    vid.play().catch(() => {});
  }
}

function waitForCardReady(card, gen) {
  return new Promise((resolve) => {
    const vid = card?.querySelector("video");
    if (!vid || card.dataset.loaded === "1" || vid.readyState >= 3) {
      resolve(true);
      return;
    }
    let done = false;
    const finish = (ok) => {
      if (done) return;
      done = true;
      vid.removeEventListener("canplay", onReady);
      vid.removeEventListener("loadeddata", onReady);
      vid.removeEventListener("error", onErr);
      clearInterval(pollGen);
      resolve(ok);
    };
    const onReady = () => finish(true);
    const onErr = () => finish(false);
    const pollGen = setInterval(() => {
      if (gen !== queueGeneration || activeView !== "foryou") {
        finish(false);
      }
    }, 100);

    vid.addEventListener("canplay", onReady, { once: true });
    vid.addEventListener("loadeddata", onReady, { once: true });
    vid.addEventListener("error", onErr, { once: true });
  });
}

async function runPriorityQueue(targetIdx, gen) {
  if (gen !== queueGeneration || activeView !== "foryou") return;
  const ahead = getBufferAhead();

  // 1. Cancel any unfinished downloads outside [targetIdx .. targetIdx + ahead]
  feed.querySelectorAll(".video-card").forEach((otherCard) => {
    const otherIdx = Number(otherCard.dataset.index);
    if (otherIdx !== targetIdx) {
      otherCard.querySelector("video")?.pause();
    }
    if (otherIdx < targetIdx || otherIdx > targetIdx + ahead) {
      abortCardStream(otherCard);
    }
  });

  // 2. Start the active video FIRST and wait until it is playable before buffering ahead
  const activeCard = feed.children[targetIdx];
  const activeVid = renderedCards[targetIdx];
  if (!activeCard || !activeVid) return;

  attachAndStreamCard(activeCard, activeVid, targetIdx, true);
  const activeOk = await waitForCardReady(activeCard, gen);
  if (!activeOk || gen !== queueGeneration || activeView !== "foryou") return;

  // 3. Buffer the next `buffer_ahead` videos sequentially
  for (let offset = 1; offset <= ahead; offset++) {
    if (gen !== queueGeneration || activeView !== "foryou") return;
    const nextIdx = targetIdx + offset;
    const nextCard = feed.children[nextIdx];
    const nextVid = renderedCards[nextIdx];
    if (!nextCard || !nextVid) break;

    attachAndStreamCard(nextCard, nextVid, nextIdx, false);
    await waitForCardReady(nextCard, gen);
  }
}

function schedulePriorityLoad(targetIdx) {
  queueGeneration++;
  const gen = queueGeneration;
  clearTimeout(settleTimer);

  const ahead = getBufferAhead();
  // Immediately pause other cards and abort unfinished downloads outside the new window
  feed.querySelectorAll(".video-card").forEach((otherCard) => {
    const otherIdx = Number(otherCard.dataset.index);
    if (otherIdx !== targetIdx) {
      otherCard.querySelector("video")?.pause();
    }
    if (otherIdx < targetIdx || otherIdx > targetIdx + ahead) {
      abortCardStream(otherCard);
    }
  });

  // If the target card was already buffered earlier (e.g., scrolling back up), resume immediately
  const activeCard = feed.children[targetIdx];
  const activeVid = renderedCards[targetIdx];
  if (activeCard && activeVid && activeCard.dataset.loaded === "1") {
    attachAndStreamCard(activeCard, activeVid, targetIdx, true);
    settleTimer = setTimeout(() => runPriorityQueue(targetIdx, gen), getScrollDelayMs());
    return;
  }

  // Otherwise wait for hyper-scroll dwell delay so rapid scrolling only shows thumbnails
  settleTimer = setTimeout(() => {
    runPriorityQueue(targetIdx, gen);
  }, getScrollDelayMs());
}

const fmt = (n) => {
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(1).replace(".0", "") + "M";
  if (n >= 1_000) return (n / 1_000).toFixed(1).replace(".0", "") + "K";
  return String(n);
};

const fmtTime = (sec) => {
  if (!isFinite(sec) || sec < 0) return "00:00";
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  return `${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
};

const timeAgo = (secs) => {
  const d = Date.now() / 1000 - Number(secs);
  if (d < 60) return "just now";
  if (d < 3600) return Math.floor(d / 60) + "m ago";
  if (d < 86400) return Math.floor(d / 3600) + "h ago";
  return Math.floor(d / 86400) + "d ago";
};

const apiFetch = (url, opts = {}) => {
  opts.headers = {
    ...(opts.headers || {}),
    "X-User": currentUser || "guest",
  };
  return fetch(url, opts);
};

const post = async (url, body) => {
  await apiFetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
};

function toast(msg) {
  const t = $("toast");
  t.textContent = msg;
  t.hidden = false;
  clearTimeout(t._h);
  t._h = setTimeout(() => (t.hidden = true), 1800);
}

// ---------- Navigation & Views ----------
function switchView(viewName) {
  activeView = viewName;
  document.querySelectorAll(".nav-item[data-nav]").forEach((el) => {
    el.classList.toggle("active", el.dataset.nav === viewName);
  });

  $("viewForyou").hidden = viewName !== "foryou";
  $("viewExplore").hidden = viewName !== "explore";
  $("viewFollowing").hidden = viewName !== "following";

  if (viewName !== "foryou") {
    queueGeneration++;
    clearTimeout(settleTimer);
    feed.querySelectorAll(".video-card").forEach((c) => abortCardStream(c));
  } else {
    schedulePriorityLoad(currentIndex);
  }

  if (viewName === "explore") renderExplore();
  if (viewName === "following") renderFollowing();
}

document.querySelectorAll(".nav-item[data-nav]").forEach((el) => {
  el.addEventListener("click", () => switchView(el.dataset.nav));
});

// ---------- Username Login ----------
function updateLoginUI() {
  const btn = $("loginBtn");
  const label = $("loginLabel");
  if (!btn || !label) return;
  if (currentUser) {
    label.textContent = `@${currentUser}`;
    btn.classList.add("logged-in");
  } else {
    label.textContent = "Log in";
    btn.classList.remove("logged-in");
  }
}

$("loginBtn")?.addEventListener("click", () => {
  $("usernameInput").value = currentUser;
  $("loginModal").hidden = false;
  $("usernameInput").focus();
});

$("closeLogin")?.addEventListener("click", () => ($("loginModal").hidden = true));
$("loginModal")?.addEventListener("click", (e) => {
  if (e.target.id === "loginModal") $("loginModal").hidden = true;
});

async function applyUsername() {
  const clean = $("usernameInput")
    .value.trim()
    .replace(/^@+/, "")
    .replace(/[^a-zA-Z0-9_-]/g, "")
    .toLowerCase();

  currentUser = clean;
  if (clean) {
    localStorage.setItem("rusktok_user", clean);
    toast(`Signed in as @${clean}`);
  } else {
    localStorage.removeItem("rusktok_user");
    toast("Signed out (using @guest)");
  }

  updateLoginUI();
  $("loginModal").hidden = true;
  await load();
  if (!$("commentsPanel").hidden && currentPanelVideo) {
    renderComments();
  }
}

$("saveUsernameBtn")?.addEventListener("click", applyUsername);
$("usernameInput")?.addEventListener("keydown", (e) => {
  if (e.key === "Enter") applyUsername();
});

// ---------- Company -> rusTok Info Modal ----------
$("openInfoBtn")?.addEventListener("click", () => ($("infoModal").hidden = false));
$("closeInfo")?.addEventListener("click", () => ($("infoModal").hidden = true));
$("infoModal")?.addEventListener("click", (e) => {
  if (e.target.id === "infoModal") $("infoModal").hidden = true;
});

// ---------- No-Repeat Infinite Shuffle Queue ----------
function fisherYates(arr) {
  const copy = [...arr];
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

function nextShuffledVideo() {
  if (activePool.length === 0) return null;
  if (shuffleBag.length === 0) {
    shuffleBag = fisherYates(activePool);
    const lastRendered = renderedCards[renderedCards.length - 1];
    if (
      lastRendered &&
      shuffleBag.length > 1 &&
      shuffleBag[shuffleBag.length - 1].id === lastRendered.id
    ) {
      const swapIdx = Math.floor(Math.random() * (shuffleBag.length - 1));
      const lastIdx = shuffleBag.length - 1;
      [shuffleBag[lastIdx], shuffleBag[swapIdx]] = [shuffleBag[swapIdx], shuffleBag[lastIdx]];
    }
  }
  return shuffleBag.pop();
}

function resetFeedStream(startWithVideo = null) {
  queueGeneration++;
  clearTimeout(settleTimer);
  feed.querySelectorAll(".video-card").forEach((c) => abortCardStream(c));

  feed.innerHTML = "";
  renderedCards = [];
  shuffleBag = [];
  completedCards.clear();
  currentIndex = 0;

  if (activeFeedFilter?.type === "creator") {
    activePool = allVideos.filter((v) => v.creator === activeFeedFilter.value);
    $("feedFilterBanner").hidden = false;
    $("feedFilterLabel").textContent = `Creator: ${activeFeedFilter.value}`;
  } else if (activeFeedFilter?.type === "following") {
    activePool = allVideos.filter((v) => !!state.follows[v.creator]);
    $("feedFilterBanner").hidden = false;
    $("feedFilterLabel").textContent = "Following Feed";
  } else {
    activePool = [...allVideos];
    $("feedFilterBanner").hidden = true;
  }

  $("emptyMsg").hidden = activePool.length > 0;
  if (activePool.length === 0) return;

  if (startWithVideo) {
    shuffleBag = fisherYates(activePool.filter((v) => v.id !== startWithVideo.id));
    appendCardToFeed(startWithVideo);
  }

  appendBatch(4);
  feed.scrollTo({ top: 0 });
  observeVideos();
  schedulePriorityLoad(0);
}

function appendBatch(count = 3) {
  if (activePool.length === 0) return;
  for (let i = 0; i < count; i++) {
    const v = nextShuffledVideo();
    if (v) appendCardToFeed(v);
  }
  observeVideos();
}

function appendCardToFeed(v) {
  const idx = renderedCards.length;
  renderedCards.push(v);
  const card = buildCard(v, idx);
  feed.appendChild(card);
}

$("clearFeedFilter")?.addEventListener("click", () => {
  activeFeedFilter = null;
  resetFeedStream();
});

// ---------- Load data ----------
async function load() {
  [allVideos, state] = await Promise.all([
    apiFetch("/api/videos").then((r) => r.json()),
    apiFetch("/api/state").then((r) => r.json()),
  ]);

  const params = new URLSearchParams(window.location.search);
  const sharedId = params.get("v");
  const startVid = sharedId ? allVideos.find((v) => v.id === sharedId) : null;

  resetFeedStream(startVid);
  if (activeView === "explore") renderExplore();
  if (activeView === "following") renderFollowing();
}

// ---------- Feed Card ----------
function buildCard(v, i) {
  const card = document.createElement("div");
  card.className = "video-card";
  card.dataset.index = i;
  card.dataset.vid = v.id;
  card.dataset.hd = "0";
  card.dataset.attached = "0";
  card.dataset.loaded = "0";
  card.dataset.retries = "0";

  const liked = !!state.likes[v.id];
  const following = !!state.follows[v.creator];
  const initial = v.folder.slice(0, 2).toUpperCase();

  card.innerHTML = `
    <div class="player-shell">
      <video poster="${v.thumb_url}" preload="none" loop playsinline ${muted ? "muted" : ""}></video>

      <div class="buffer-overlay" aria-label="Buffering video">
        <div class="buffer-spinner"></div>
      </div>

      <div class="error-overlay">
        <span class="error-text">Video failed to load</span>
        <button type="button" class="retry-btn">Retry</button>
      </div>

      <div class="pause-overlay">
        <div class="pause-circle">
          <svg viewBox="0 0 24 24"><polygon points="6 4 20 12 6 20 6 4"></polygon></svg>
        </div>
      </div>

      <div class="view-badge">${icon("i-eye")} <span class="vc">${fmt(state.views[v.id] || 0)}</span> views</div>

      <div class="top-right-controls">
        ${v.has_proxy ? `<button class="quality-pill" title="Toggle 720p Low-Bandwidth Proxy vs Original HD">SD</button>` : ""}
        <button class="mute-pill" title="Mute / Unmute">${icon(muted ? "i-muted" : "i-unmuted")}</button>
      </div>

      <div class="player-bottom">
        <div class="creator-row">
          <div class="creator-avatar-sm">${initial}</div>
          <span class="creator" title="Filter by ${v.creator}">${v.creator}</span>
          <button class="follow-btn ${following ? "followed" : ""}">
            ${following ? "Following" : "Follow"}
          </button>
        </div>
        <div class="caption">${v.name.replace(/\.[^.]+$/, "").replace(/[_-]+/g, " ")}</div>
        <div class="scrubber-row">
          <span class="time-label">00:00 / 00:00</span>
          <input type="range" class="scrubber" min="0" max="100" value="0" step="0.1">
        </div>
      </div>
    </div>

    <div class="rail">
      <div class="rail-btn like-btn ${liked ? "liked" : ""}">
        <div class="icon">${icon("i-heart")}</div>
        <div class="count lc">${fmt(likeCount(v.id))}</div>
      </div>
      <div class="rail-btn comment-btn">
        <div class="icon">${icon("i-comment")}</div>
        <div class="count">${fmt(commentCount(v.id))}</div>
      </div>
      <div class="rail-btn save-btn" title="Download full video">
        <div class="icon">${icon("i-save")}</div>
        <div class="count">Save</div>
      </div>
      <div class="rail-btn share-btn" title="Copy Discord embed link">
        <div class="icon">${icon("i-share")}</div>
        <div class="count">Share</div>
      </div>
    </div>
  `;

  const shell = card.querySelector(".player-shell");
  const vid = card.querySelector("video");
  const scrubber = card.querySelector(".scrubber");
  const timeLabel = card.querySelector(".time-label");

  // Single-click video to pause/play (delayed 220ms so dblclick to like doesn't pause)
  let clickTimer = null;
  vid.addEventListener("click", () => {
    if (clickTimer) {
      clearTimeout(clickTimer);
      clickTimer = null;
      return;
    }
    clickTimer = setTimeout(() => {
      clickTimer = null;
      if (vid.paused) {
        shell.classList.remove("user-paused", "is-paused");
        if (card.dataset.attached !== "1" || !vid.getAttribute("src")) {
          schedulePriorityLoad(i);
        } else {
          vid.play().catch(() => {});
        }
      } else {
        shell.classList.add("user-paused", "is-paused");
        vid.pause();
      }
    }, 220);
  });

  // Buffering wheel & stall recovery lifecycle
  vid.addEventListener("loadstart", () => {
    if (i === currentIndex) setBufferingUI(card, true);
  });

  vid.addEventListener("waiting", () => {
    if (i === currentIndex && !vid.paused) {
      setBufferingUI(card, true);
      armStallWatchdog(card, vid, v, true);
    }
  });

  vid.addEventListener("stalled", () => {
    if (i === currentIndex && card.dataset.loaded !== "1") {
      setBufferingUI(card, true);
      armStallWatchdog(card, vid, v, true);
    }
  });

  vid.addEventListener("canplay", () => {
    clearStallTimer(vid);
    card.dataset.loaded = "1";
    completedCards.add(i);
    setBufferingUI(card, false);
    setErrorUI(card, false);
  });

  vid.addEventListener("playing", () => {
    clearStallTimer(vid);
    card.dataset.loaded = "1";
    shell.classList.remove("is-paused");
    setBufferingUI(card, false);
    setErrorUI(card, false);
  });

  vid.addEventListener("pause", () => {
    shell.classList.add("is-paused");
    setBufferingUI(card, false);
  });

  vid.addEventListener("error", () => {
    clearStallTimer(vid);
    if (!vid.getAttribute("src")) return; // Ignore intentional abort-on-skip clears
    const retries = Number(card.dataset.retries || "0");
    if (retries < MAX_RETRIES) {
      const nextRetry = retries + 1;
      card.dataset.retries = String(nextRetry);
      setBufferingUI(card, true);
      setTimeout(() => {
        if (card.dataset.attached === "1") {
          vid.src = cardTargetUrl(card, v, nextRetry);
          vid.load();
          if (i === currentIndex && !shell.classList.contains("user-paused")) {
            vid.play().catch(() => {});
          }
        }
      }, 600);
    } else {
      card.dataset.loaded = "0";
      setBufferingUI(card, false);
      setErrorUI(card, true, "Playback error");
    }
  });

  // Manual Retry button when a video hits max retries
  card.querySelector(".retry-btn")?.addEventListener("click", (e) => {
    e.stopPropagation();
    card.dataset.retries = "0";
    card.dataset.attached = "0";
    card.dataset.loaded = "0";
    setErrorUI(card, false);
    schedulePriorityLoad(i);
  });

  // Double-click to like
  vid.addEventListener("dblclick", (e) => {
    if (clickTimer) {
      clearTimeout(clickTimer);
      clickTimer = null;
    }
    if (!card.querySelector(".like-btn").classList.contains("liked")) {
      card.querySelector(".like-btn").click();
    } else {
      spawnHeart(shell, e.clientX, e.clientY);
    }
  });

  // Scrubber & time updates
  vid.addEventListener("loadedmetadata", () => {
    timeLabel.textContent = `00:00 / ${fmtTime(vid.duration)}`;
  });

  vid.addEventListener("timeupdate", () => {
    if (vid.duration && !scrubber._dragging) {
      scrubber.value = (vid.currentTime / vid.duration) * 100;
      timeLabel.textContent = `${fmtTime(vid.currentTime)} / ${fmtTime(vid.duration)}`;
    }
    if (!vid._counted && vid.currentTime >= 1) {
      vid._counted = true;
      post("/api/view", { id: v.id });
      state.views[v.id] = (state.views[v.id] || 0) + 1;
      card.querySelector(".vc").textContent = fmt(state.views[v.id]);
    }
  });

  scrubber.addEventListener("pointerdown", () => (scrubber._dragging = true));
  scrubber.addEventListener("pointerup", () => (scrubber._dragging = false));
  scrubber.addEventListener("input", () => {
    if (vid.duration) {
      vid.currentTime = (Number(scrubber.value) / 100) * vid.duration;
      timeLabel.textContent = `${fmtTime(vid.currentTime)} / ${fmtTime(vid.duration)}`;
    }
  });

  // Optional SD (720p proxy) <-> HD (original file) toggle when proxy exists
  const qualityBtn = card.querySelector(".quality-pill");
  if (qualityBtn) {
    qualityBtn.addEventListener("click", (e) => {
      e.stopPropagation();
      const isHd = card.dataset.hd !== "1";
      card.dataset.hd = isHd ? "1" : "0";
      card.dataset.attached = "0";
      card.dataset.loaded = "0";
      card.dataset.retries = "0";

      const t = vid.currentTime || 0;
      const wasPlaying = !vid.paused;
      qualityBtn.textContent = isHd ? "HD" : "SD";
      qualityBtn.classList.toggle("hd-active", isHd);

      setBufferingUI(card, true);
      vid.src = cardTargetUrl(card, v, 0);
      card.dataset.attached = "1";
      vid.addEventListener(
        "loadedmetadata",
        () => {
          if (t > 0 && isFinite(vid.duration)) vid.currentTime = Math.min(t, vid.duration);
        },
        { once: true }
      );
      if (wasPlaying) vid.play().catch(() => {});
      toast(isHd ? "Switched to Original HD" : "Switched to 720p Low-Bandwidth Proxy");
    });
  }

  // Click creator handle to filter feed
  card.querySelector(".creator").addEventListener("click", () => {
    activeFeedFilter = { type: "creator", value: v.creator };
    resetFeedStream();
  });

  // Like
  card.querySelector(".like-btn").addEventListener("click", (e) => {
    const btn = card.querySelector(".like-btn");
    const nowLiked = !btn.classList.contains("liked");
    btn.classList.toggle("liked", nowLiked);
    state.likes[v.id] = nowLiked;
    card.querySelector(".lc").textContent = fmt(likeCount(v.id));
    spawnHeart(shell, e.clientX, e.clientY);
    post("/api/like", { id: v.id, liked: nowLiked });
  });

  // Comments
  card.querySelector(".comment-btn").addEventListener("click", () => openComments(v));

  // Save -> Direct Full Download (no Range header -> 200 OK full file)
  card.querySelector(".save-btn").addEventListener("click", () => {
    const a = document.createElement("a");
    a.href = v.has_proxy ? safeHdVideoUrl(v.id) : safeVideoUrl(v.id);
    a.download = v.name;
    document.body.appendChild(a);
    a.click();
    a.remove();
    toast(`Downloading ${v.name}`);
  });

  // Share -> Discord-compatible embed link
  card.querySelector(".share-btn").addEventListener("click", async () => {
    const shareUrl = `${window.location.origin}/?v=${encodeURIComponent(v.id)}`;
    try {
      await navigator.clipboard.writeText(shareUrl);
      toast("Copied Discord video link! 🦀");
    } catch {
      window.prompt("Copy link to share on Discord:", shareUrl);
    }
  });

  // Follow
  card.querySelector(".follow-btn").addEventListener("click", (e) => {
    const btn = e.currentTarget;
    const nowFollowing = !btn.classList.contains("followed");
    state.follows[v.creator] = nowFollowing;
    feed.querySelectorAll(".video-card").forEach((c) => {
      const vidObj = renderedCards[Number(c.dataset.index)];
      if (vidObj && vidObj.creator === v.creator) {
        const fb = c.querySelector(".follow-btn");
        fb.classList.toggle("followed", nowFollowing);
        fb.textContent = nowFollowing ? "Following" : "Follow";
      }
    });
    post("/api/follow", { creator: v.creator, followed: nowFollowing });
  });

  // Mute toggle
  card.querySelector(".mute-pill").addEventListener("click", (e) => {
    e.stopPropagation();
    muted = !muted;
    feed.querySelectorAll(".mute-pill").forEach((pill) => {
      pill.innerHTML = icon(muted ? "i-muted" : "i-unmuted");
    });
    feed.querySelectorAll("video").forEach((el) => (el.muted = muted));
  });

  return card;
}

const likeCount = (id) => (state.likes[id] ? 1 : 0);
const commentCount = (id) => state.comments.filter((c) => c.video === id).length;

function spawnHeart(container, x, y) {
  for (let i = 0; i < 3; i++) {
    const h = document.createElement("div");
    h.className = "floating-heart";
    h.textContent = "❤️";
    h.style.left = x - container.getBoundingClientRect().left + "px";
    h.style.top = y - container.getBoundingClientRect().top + "px";
    h.style.setProperty("--dx", Math.random() * 80 - 40 + "px");
    container.appendChild(h);
    setTimeout(() => h.remove(), 1000);
  }
}

// ---------- Playback & Infinite Scroll Observer ----------
let observer;
function observeVideos() {
  observer?.disconnect();
  observer = new IntersectionObserver(
    (entries) => {
      entries.forEach((en) => {
        const card = en.target;
        const vid = card.querySelector("video");

        if (en.isIntersecting && en.intersectionRatio > 0.6) {
          currentIndex = Number(card.dataset.index);
          schedulePriorityLoad(currentIndex);

          if (currentIndex >= renderedCards.length - 2) {
            appendBatch(3);
          }
        } else {
          vid.pause();
          setBufferingUI(card, false);
        }
      });
    },
    { threshold: [0, 0.6, 1] }
  );
  feed.querySelectorAll(".video-card").forEach((c) => observer.observe(c));
}

// Floating Up / Down arrow buttons & keyboard shortcuts
$("prevVideoBtn")?.addEventListener("click", () => scrollToVideo(currentIndex - 1));
$("nextVideoBtn")?.addEventListener("click", () => scrollToVideo(currentIndex + 1));

window.addEventListener("keydown", (e) => {
  if (e.target.tagName === "INPUT" || activeView !== "foryou") return;
  if (e.key === "ArrowDown" || e.key === "j") scrollToVideo(currentIndex + 1);
  if (e.key === "ArrowUp" || e.key === "k") scrollToVideo(currentIndex - 1);
  if (e.key === " ") {
    e.preventDefault();
    feed.children[currentIndex]?.querySelector("video")?.click();
  }
});

function scrollToVideo(i) {
  if (i >= renderedCards.length - 1) appendBatch(3);
  i = Math.max(0, Math.min(renderedCards.length - 1, i));
  feed.children[i]?.scrollIntoView({ behavior: "smooth" });
}

// ---------- Explore View ----------
function renderExplore() {
  const catsEl = $("exploreCats");
  const heroEl = $("exploreHero");
  const gridEl = $("exploreGrid");
  if (!catsEl || !heroEl || !gridEl) return;

  const folders = Array.from(new Set(allVideos.map((v) => v.folder)));
  const categories = ["All", ...folders];
  if (!categories.includes(exploreCategory)) exploreCategory = "All";

  catsEl.innerHTML = "";
  categories.forEach((cat) => {
    const btn = document.createElement("button");
    btn.className = `cat-pill ${exploreCategory === cat ? "active" : ""}`;
    btn.textContent = cat === "All" ? "All" : `@${cat}`;
    btn.addEventListener("click", () => {
      exploreCategory = cat;
      renderExplore();
    });
    catsEl.appendChild(btn);
  });

  const filtered =
    exploreCategory === "All"
      ? allVideos
      : allVideos.filter((v) => v.folder === exploreCategory);

  heroEl.innerHTML = "";
  gridEl.innerHTML = "";

  if (filtered.length === 0) {
    heroEl.style.display = "none";
    gridEl.innerHTML = `<p style="color:#888">No videos in this category.</p>`;
    return;
  }

  const heroItems = filtered.slice(0, 5);
  const gridItems = filtered.slice(5);

  heroEl.style.display = heroItems.length >= 3 ? "grid" : "none";
  const mainGridSource = heroItems.length >= 3 ? gridItems : filtered;

  if (heroItems.length >= 3) {
    heroItems.forEach((v) => heroEl.appendChild(buildExploreCard(v, true)));
  }
  mainGridSource.forEach((v) => gridEl.appendChild(buildExploreCard(v, false)));
}

function buildExploreCard(v, isHero) {
  const card = document.createElement("div");
  card.className = "ex-card";
  const initial = v.folder.slice(0, 1).toUpperCase();
  const views = fmt(state.views[v.id] || 0);

  card.innerHTML = `
    <div class="ex-thumb-box">
      <img src="${v.thumb_url}" alt="${v.name}" loading="lazy">
      <div class="ex-likes">${icon("i-heart")} <span>${views}</span></div>
    </div>
    ${
      isHero
        ? ""
        : `<div class="ex-author">
             <span class="ex-avatar">${initial}</span>
             <span>${v.creator}</span>
           </div>`
    }
  `;

  card.addEventListener("click", () => {
    activeFeedFilter =
      exploreCategory === "All" ? null : { type: "creator", value: `@${exploreCategory}` };
    switchView("foryou");
    resetFeedStream(v);
  });

  return card;
}

// ---------- Following View ----------
function renderFollowing() {
  const grid = $("followingGrid");
  if (!grid || !state?.creators) return;
  grid.innerHTML = "";

  state.creators.forEach((cr) => {
    const isFollowed = !!state.follows[cr.handle];
    const card = document.createElement("div");
    card.className = "creator-card";
    card.innerHTML = `
      <div class="creator-card-top">
        <div class="creator-big-avatar">${cr.folder_name.slice(0, 2).toUpperCase()}</div>
        <div>
          <div class="creator-card-name">${cr.handle}</div>
          <div class="creator-card-stats">${cr.video_count} videos · ${fmt(cr.total_views)} views</div>
        </div>
      </div>
      <div class="creator-card-actions">
        <button class="follow-btn ${isFollowed ? "followed" : ""}">${isFollowed ? "Following" : "Follow"}</button>
        <button class="btn-watch">Watch</button>
      </div>
    `;

    card.querySelector(".follow-btn").addEventListener("click", (e) => {
      const btn = e.currentTarget;
      const next = !btn.classList.contains("followed");
      state.follows[cr.handle] = next;
      btn.classList.toggle("followed", next);
      btn.textContent = next ? "Following" : "Follow";
      post("/api/follow", { creator: cr.handle, followed: next });
    });

    card.querySelector(".btn-watch").addEventListener("click", () => {
      activeFeedFilter = { type: "creator", value: cr.handle };
      switchView("foryou");
      resetFeedStream();
    });

    grid.appendChild(card);
  });
}

$("watchFollowedBtn")?.addEventListener("click", () => {
  activeFeedFilter = { type: "following" };
  switchView("foryou");
  resetFeedStream();
});

// ---------- Comments ----------
async function openComments(v) {
  currentPanelVideo = v;
  $("commentsPanel").hidden = false;
  renderComments();
  $("commentText").focus();
}
$("closeComments").addEventListener("click", () => ($("commentsPanel").hidden = true));

function renderComments() {
  if (!currentPanelVideo) return;
  const activeTag = `@${currentUser || "guest"}`;
  const list = state.comments.filter((c) => c.video === currentPanelVideo.id);
  $("commentsCount").textContent = `${list.length} comments`;
  const el = $("commentsList");
  el.innerHTML = "";
  list.forEach((c) => {
    const isMine = c.author === activeTag;
    const row = document.createElement("div");
    row.className = "comment";
    row.innerHTML = `
      <div class="avatar">${icon(isMine ? "i-crab" : "i-user")}</div>
      <div class="body">
        <div class="who">${c.author}</div>
        <div class="txt"></div>
        <div class="sub">
          <span>${timeAgo(c.created)}</span>
          <span class="clike ${c.liked_by_me ? "liked" : ""}">${icon("i-heart")} ${c.likes}</span>
          ${isMine ? `<span class="del">Delete</span>` : ""}
        </div>
      </div>`;
    row.querySelector(".txt").textContent = c.text;
    row.querySelector(".clike").addEventListener("click", async () => {
      await post("/api/comment-like", { id: c.id, liked: !c.liked_by_me });
      c.liked_by_me = !c.liked_by_me;
      c.likes += c.liked_by_me ? 1 : -1;
      renderComments();
      refreshCardCounts();
    });
    row.querySelector(".del")?.addEventListener("click", async () => {
      await apiFetch(`/api/comments/${c.id}`, { method: "DELETE" });
      state.comments = state.comments.filter((x) => x.id !== c.id);
      renderComments();
      refreshCardCounts();
    });
    el.appendChild(row);
  });
}

async function submitComment() {
  const text = $("commentText").value.trim();
  if (!text || !currentPanelVideo) return;
  await post("/api/comments", { video: currentPanelVideo.id, text });
  $("commentText").value = "";
  state = await apiFetch("/api/state").then((r) => r.json());
  renderComments();
  refreshCardCounts();
}
$("postComment").addEventListener("click", submitComment);
$("commentText").addEventListener("keydown", (e) => e.key === "Enter" && submitComment());

function refreshCardCounts() {
  feed.querySelectorAll(".video-card").forEach((card) => {
    const v = renderedCards[Number(card.dataset.index)];
    if (!v) return;
    card.querySelectorAll(".rail-btn .count")[1].textContent = fmt(commentCount(v.id));
  });
}

// sidebar dummy items
document.querySelectorAll(".dummy").forEach((n) =>
  n.addEventListener("click", () => toast("Coming soon 🦀"))
);

updateLoginUI();
load();
