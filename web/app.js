const $ = (id) => document.getElementById(id);
const feed = $("feed");

let state = null;           // {user, authenticated, views, likes, follows, comments, creators, buffer_ahead, scroll_delay_ms}
let allVideos = [];         // Raw list from /api/videos
let activePool = [];        // Filtered list currently feeding the infinite loop
let shuffleBag = [];        // No-repeat shuffle queue
let renderedCards = [];     // Video objects currently rendered in #feed
let currentIndex = 0;
let muted = true;
let currentPanelVideo = null;
let activeView = "foryou";
let activeFeedFilter = null; // null | { type: "creator", value: "@meme" } | { type: "following" } | { type: "likes" } | { type: "search", value: "..." }
let exploreCategory = "All";
let searchQuery = "";
let authMode = "login";      // "login" | "register"

// Rust Studio Encrypted Session State
let studioToken = sessionStorage.getItem("rustok_studio_token") || "";
let studioAesKey = null;     // CryptoKey (AES-GCM 256)

// ---------- Streaming Queue, Dwell Timer, Stall Watchdog & Abort-on-Skip ----------
const MAX_RETRIES = 2;
const STALL_TIMEOUT_MS = 8500;
const completedCards = new Set();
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

  feed.querySelectorAll(".video-card").forEach((otherCard) => {
    const otherIdx = Number(otherCard.dataset.index);
    if (otherIdx !== targetIdx) {
      otherCard.querySelector("video")?.pause();
    }
    if (otherIdx < targetIdx || otherIdx > targetIdx + ahead) {
      abortCardStream(otherCard);
    }
  });

  const activeCard = feed.children[targetIdx];
  const activeVid = renderedCards[targetIdx];
  if (!activeCard || !activeVid) return;

  attachAndStreamCard(activeCard, activeVid, targetIdx, true);
  const activeOk = await waitForCardReady(activeCard, gen);
  if (!activeOk || gen !== queueGeneration || activeView !== "foryou") return;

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
  feed.querySelectorAll(".video-card").forEach((otherCard) => {
    const otherIdx = Number(otherCard.dataset.index);
    if (otherIdx !== targetIdx) {
      otherCard.querySelector("video")?.pause();
    }
    if (otherIdx < targetIdx || otherIdx > targetIdx + ahead) {
      abortCardStream(otherCard);
    }
  });

  const activeCard = feed.children[targetIdx];
  const activeVid = renderedCards[targetIdx];
  if (activeCard && activeVid && activeCard.dataset.loaded === "1") {
    attachAndStreamCard(activeCard, activeVid, targetIdx, true);
    settleTimer = setTimeout(() => runPriorityQueue(targetIdx, gen), getScrollDelayMs());
    return;
  }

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

const post = async (url, body) => {
  await fetch(url, {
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
  t._h = setTimeout(() => (t.hidden = true), 2000);
}

// ---------- Collapsible Sidebar & More (...) Menu ----------
const layoutEl = $("appLayout");
if (localStorage.getItem("rustok_sidebar_collapsed") === "1") {
  layoutEl?.classList.add("sidebar-collapsed");
}

$("collapseSidebarBtn")?.addEventListener("click", () => {
  const collapsed = layoutEl.classList.toggle("sidebar-collapsed");
  localStorage.setItem("rustok_sidebar_collapsed", collapsed ? "1" : "0");
});

$("searchIconBtn")?.addEventListener("click", () => {
  if (layoutEl.classList.contains("sidebar-collapsed")) {
    layoutEl.classList.remove("sidebar-collapsed");
    localStorage.setItem("rustok_sidebar_collapsed", "0");
  }
  $("sidebarSearchInput")?.focus();
});

$("moreMenuBtn")?.addEventListener("click", (e) => {
  e.stopPropagation();
  $("morePopover").hidden = !$("morePopover").hidden;
});

document.addEventListener("click", (e) => {
  const pop = $("morePopover");
  if (pop && !pop.hidden && !e.target.closest(".more-wrap")) {
    pop.hidden = true;
  }
});

$("openStudioFromMore")?.addEventListener("click", () => {
  $("morePopover").hidden = true;
  openRustStudio();
});

$("openInfoFromMore")?.addEventListener("click", () => {
  $("morePopover").hidden = true;
  $("infoModal").hidden = false;
});

$("mobileMoreBtn")?.addEventListener("click", () => openRustStudio());

// ---------- Search (Desktop Pill & Mobile Search Overlay) ----------
function applySearchFilter(raw) {
  searchQuery = raw.trim().toLowerCase();
  $("searchClearBtn").hidden = !searchQuery;
  if ($("sidebarSearchInput").value !== raw) $("sidebarSearchInput").value = raw;
  if ($("mobileSearchInput").value !== raw) $("mobileSearchInput").value = raw;

  if (searchQuery) {
    activeFeedFilter = { type: "search", value: searchQuery };
    switchView("foryou");
    resetFeedStream();
  } else if (activeFeedFilter?.type === "search") {
    activeFeedFilter = null;
    resetFeedStream();
  }
}

$("sidebarSearchInput")?.addEventListener("input", (e) => applySearchFilter(e.target.value));
$("searchClearBtn")?.addEventListener("click", () => applySearchFilter(""));

$("mobileSearchBtn")?.addEventListener("click", () => {
  $("mobileSearchBar").hidden = false;
  $("mobileSearchInput").focus();
});
$("closeMobileSearch")?.addEventListener("click", () => {
  $("mobileSearchBar").hidden = true;
});
$("mobileSearchInput")?.addEventListener("input", (e) => applySearchFilter(e.target.value));

// ---------- Navigation & Views (5 Primary Tabs) ----------
function switchView(viewName) {
  activeView = viewName;
  document.querySelectorAll("[data-nav]").forEach((el) => {
    el.classList.toggle("active", el.dataset.nav === viewName);
  });

  $("viewForyou").hidden = viewName !== "foryou";
  $("viewLikes").hidden = viewName !== "likes";
  $("viewExplore").hidden = viewName !== "explore";
  $("viewFollowing").hidden = viewName !== "following";
  $("viewProfile").hidden = viewName !== "profile";

  if (viewName !== "foryou") {
    queueGeneration++;
    clearTimeout(settleTimer);
    feed.querySelectorAll(".video-card").forEach((c) => abortCardStream(c));
  } else {
    schedulePriorityLoad(currentIndex);
  }

  if (viewName === "likes") renderLikes();
  if (viewName === "explore") renderExplore();
  if (viewName === "following") renderFollowing();
  if (viewName === "profile") renderProfile();
}

document.querySelectorAll("[data-nav]").forEach((el) => {
  el.addEventListener("click", () => switchView(el.dataset.nav));
});

$("logoHome")?.addEventListener("click", () => {
  activeFeedFilter = null;
  switchView("foryou");
  resetFeedStream();
});

// Mobile Top Tabs: Following | For You
$("mobileTabFollowing")?.addEventListener("click", () => {
  $("mobileTabFollowing").classList.add("active");
  $("mobileTabForyou").classList.remove("active");
  activeFeedFilter = { type: "following" };
  switchView("foryou");
  resetFeedStream();
});

$("mobileTabForyou")?.addEventListener("click", () => {
  $("mobileTabForyou").classList.add("active");
  $("mobileTabFollowing").classList.remove("active");
  activeFeedFilter = null;
  switchView("foryou");
  resetFeedStream();
});

// ---------- User Account Auth (Login / Register / Logout) ----------
function updateLoginUI() {
  const btn = $("loginBtn");
  const label = $("loginLabel");
  const user = state?.user || "guest";
  const authed = !!state?.authenticated;

  if (btn && label) {
    if (authed) {
      label.textContent = `@${user}`;
      btn.classList.add("logged-in");
    } else {
      label.textContent = "Log in";
      btn.classList.remove("logged-in");
    }
  }
}

function setAuthMode(mode) {
  authMode = mode;
  $("tabLoginMode").classList.toggle("active", mode === "login");
  $("tabRegisterMode").classList.toggle("active", mode === "register");
  $("submitAuthBtn").textContent = mode === "login" ? "Log in" : "Create Account";
  $("authHint").textContent =
    mode === "login"
      ? "Sign in with your username and password to load your likes, follows, and comments."
      : "Create a rusTok account with a username and password (min 4 characters).";
  $("authError").hidden = true;
}

function openAuthModal(defaultMode = "login") {
  setAuthMode(defaultMode);
  $("usernameInput").value = state?.authenticated ? state.user : "";
  $("passwordInput").value = "";
  $("logoutModalBtn").hidden = !state?.authenticated;
  $("loginModal").hidden = false;
  $("usernameInput").focus();
}

$("loginBtn")?.addEventListener("click", () => openAuthModal("login"));
$("profileAuthBtn")?.addEventListener("click", () => openAuthModal("login"));
$("closeLogin")?.addEventListener("click", () => ($("loginModal").hidden = true));
$("loginModal")?.addEventListener("click", (e) => {
  if (e.target.id === "loginModal") $("loginModal").hidden = true;
});

$("tabLoginMode")?.addEventListener("click", () => setAuthMode("login"));
$("tabRegisterMode")?.addEventListener("click", () => setAuthMode("register"));

async function submitAuth() {
  const username = $("usernameInput").value.trim();
  const password = $("passwordInput").value;
  const errEl = $("authError");
  errEl.hidden = true;

  if (!username || !password) {
    errEl.textContent = "Enter both a username and password.";
    errEl.hidden = false;
    return;
  }

  const endpoint = authMode === "register" ? "/api/register" : "/api/login";
  const resp = await fetch(endpoint, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ username, password }),
  });
  const data = await resp.json().catch(() => ({ ok: false, message: "Request failed" }));

  if (!resp.ok || !data.ok) {
    errEl.textContent = data.message || "Authentication failed.";
    errEl.hidden = false;
    return;
  }

  $("loginModal").hidden = true;
  toast(data.message);
  await load();
  if (!$("commentsPanel").hidden && currentPanelVideo) renderComments();
}

async function logoutUser() {
  await fetch("/api/logout", { method: "POST" });
  $("loginModal").hidden = true;
  toast("Signed out (using @guest)");
  await load();
  if (!$("commentsPanel").hidden && currentPanelVideo) renderComments();
}

$("submitAuthBtn")?.addEventListener("click", submitAuth);
$("logoutModalBtn")?.addEventListener("click", logoutUser);
$("profileLogoutBtn")?.addEventListener("click", logoutUser);
$("passwordInput")?.addEventListener("keydown", (e) => {
  if (e.key === "Enter") submitAuth();
});

// ---------- Rust Studio (Encrypted Admin Portal) ----------
const b64ToBytes = (b64) => Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
const bytesToB64 = (bytes) => {
  let bin = "";
  bytes.forEach((b) => (bin += String.fromCharCode(b)));
  return btoa(bin);
};

async function importStudioKey(keyB64) {
  const raw = b64ToBytes(keyB64);
  return crypto.subtle.importKey("raw", raw, { name: "AES-GCM" }, false, ["encrypt", "decrypt"]);
}

async function studioEncrypt(obj) {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const encoded = new TextEncoder().encode(JSON.stringify(obj));
  const cipherBuf = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, studioAesKey, encoded);
  return {
    iv: bytesToB64(iv),
    ct: bytesToB64(new Uint8Array(cipherBuf)),
  };
}

async function studioDecrypt(env) {
  const iv = b64ToBytes(env.iv);
  const ct = b64ToBytes(env.ct);
  const plainBuf = await crypto.subtle.decrypt({ name: "AES-GCM", iv }, studioAesKey, ct);
  return JSON.parse(new TextDecoder().decode(plainBuf));
}

async function openRustStudio() {
  $("studioModal").hidden = false;
  $("studioError").hidden = true;

  const savedKeyB64 = sessionStorage.getItem("rustok_studio_key");
  if (studioToken && savedKeyB64 && window.crypto?.subtle) {
    try {
      studioAesKey = await importStudioKey(savedKeyB64);
      const ok = await loadStudioWorkspace();
      if (ok) return;
    } catch {
      // Fall through to password lock screen
    }
  }

  $("studioWorkspace").hidden = true;
  $("studioLockView").hidden = false;
  const st = await fetch("/api/studio/status").then((r) => r.json()).catch(() => ({ has_password: true }));
  if (!st.has_password) {
    $("studioLockHint").textContent =
      "No admin password set yet. Enter a new password (min 4 chars) to initialize Rust Studio.";
    $("unlockStudioBtn").textContent = "Create Password & Unlock";
    $("studioModal").dataset.setup = "1";
  } else {
    $("studioLockHint").textContent =
      "Enter your Rust Studio admin password to manage folders, upload videos, and refresh the library.";
    $("unlockStudioBtn").textContent = "Unlock Rust Studio";
    $("studioModal").dataset.setup = "0";
  }
  $("studioPasswordInput").value = "";
  $("studioPasswordInput").focus();
}

async function unlockStudio() {
  const pw = $("studioPasswordInput").value;
  const setup = $("studioModal").dataset.setup === "1";
  const errEl = $("studioError");
  errEl.hidden = true;

  if (!window.crypto?.subtle) {
    errEl.textContent = "Web Crypto API requires HTTPS or localhost.";
    errEl.hidden = false;
    return;
  }

  const resp = await fetch("/api/studio/unlock", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ password: pw, setup }),
  });
  const data = await resp.json().catch(() => ({ ok: false, message: "Unlock failed" }));

  if (!resp.ok || !data.ok) {
    errEl.textContent = data.message || "Incorrect password.";
    errEl.hidden = false;
    return;
  }

  studioToken = data.session_token;
  sessionStorage.setItem("rustok_studio_token", studioToken);
  sessionStorage.setItem("rustok_studio_key", data.aes_key_b64);
  studioAesKey = await importStudioKey(data.aes_key_b64);

  await loadStudioWorkspace();
}

async function loadStudioWorkspace() {
  const resp = await fetch("/api/studio/config", {
    headers: { "X-Studio-Token": studioToken },
  });
  if (!resp.ok) return false;

  const env = await resp.json();
  const cfg = await studioDecrypt(env);

  $("studioLockView").hidden = true;
  $("studioWorkspace").hidden = false;
  $("studioStatsLine").textContent = `${cfg.video_count} videos indexed across ${cfg.folders.length} path(s)`;
  $("studioFoldersText").value = cfg.folders.join("\n");
  $("studioMaxMbps").value = cfg.max_mbps;
  $("studioProxyMb").value = cfg.proxy_above_mb;
  $("studioBufferAhead").value = cfg.buffer_ahead;
  $("studioScrollDelay").value = cfg.scroll_delay_ms;
  $("studioNewPassword").value = "";

  const sel = $("studioUploadFolder");
  sel.innerHTML = "";
  cfg.folders.forEach((f, idx) => {
    const opt = document.createElement("option");
    opt.value = String(idx);
    opt.textContent = f;
    sel.appendChild(opt);
  });

  return true;
}

$("unlockStudioBtn")?.addEventListener("click", unlockStudio);
$("studioPasswordInput")?.addEventListener("keydown", (e) => {
  if (e.key === "Enter") unlockStudio();
});
$("closeStudio")?.addEventListener("click", () => ($("studioModal").hidden = true));
$("studioModal")?.addEventListener("click", (e) => {
  if (e.target.id === "studioModal") $("studioModal").hidden = true;
});
$("profileStudioBtn")?.addEventListener("click", openRustStudio);

$("studioRescanBtn")?.addEventListener("click", async () => {
  if (!studioAesKey) return;
  const env = await studioEncrypt({ action: "rescan" });
  const resp = await fetch("/api/studio/rescan", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Studio-Token": studioToken,
    },
    body: JSON.stringify(env),
  });
  if (!resp.ok) {
    toast("Session expired — please unlock again");
    openRustStudio();
    return;
  }
  const out = await studioDecrypt(await resp.json());
  $("studioStatsLine").textContent = `${out.video_count} videos indexed`;
  toast(`Refreshed! ${out.video_count} videos indexed`);
  await load();
});

$("studioSaveConfigBtn")?.addEventListener("click", async () => {
  if (!studioAesKey) return;
  const folders = $("studioFoldersText")
    .value.split("\n")
    .map((s) => s.trim())
    .filter(Boolean);
  if (folders.length === 0) {
    toast("At least one folder path is required");
    return;
  }

  const payload = {
    folders,
    max_mbps: Number($("studioMaxMbps").value || 0),
    proxy_above_mb: Number($("studioProxyMb").value || 25),
    buffer_ahead: Number($("studioBufferAhead").value || 1),
    scroll_delay_ms: Number($("studioScrollDelay").value || 250),
    new_password: $("studioNewPassword").value.trim() || null,
  };

  const env = await studioEncrypt(payload);
  const resp = await fetch("/api/studio/config", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Studio-Token": studioToken,
    },
    body: JSON.stringify(env),
  });
  if (!resp.ok) {
    toast("Failed to save folders.json");
    return;
  }
  const out = await studioDecrypt(await resp.json());
  toast(`Saved folders.json (${out.video_count} videos indexed)`);
  await loadStudioWorkspace();
  await load();
});

$("studioUploadBtn")?.addEventListener("click", async () => {
  const input = $("studioFileInput");
  const statusEl = $("studioUploadStatus");
  if (!input.files || input.files.length === 0) {
    toast("Select at least one video file first");
    return;
  }

  const fd = new FormData();
  fd.append("folder_index", $("studioUploadFolder").value || "0");
  fd.append("subfolder", $("studioUploadSubfolder").value.trim());
  for (const file of input.files) {
    fd.append("file", file, file.name);
  }

  statusEl.textContent = `Uploading ${input.files.length} file(s)...`;
  const resp = await fetch("/api/studio/upload", {
    method: "POST",
    headers: { "X-Studio-Token": studioToken },
    body: fd,
  });

  if (!resp.ok) {
    statusEl.textContent = "Upload failed (check file type or re-unlock Studio).";
    return;
  }

  const out = await studioDecrypt(await resp.json());
  input.value = "";
  statusEl.textContent = `Uploaded ${out.saved.length} video(s). Library now has ${out.video_count} videos.`;
  toast(`Uploaded ${out.saved.length} video(s)! 🦀`);
  await load();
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
  } else if (activeFeedFilter?.type === "likes") {
    activePool = allVideos.filter((v) => !!state.likes[v.id]);
    $("feedFilterBanner").hidden = false;
    $("feedFilterLabel").textContent = "Liked Videos";
  } else if (activeFeedFilter?.type === "search") {
    const q = activeFeedFilter.value;
    activePool = allVideos.filter(
      (v) => v.name.toLowerCase().includes(q) || v.creator.toLowerCase().includes(q)
    );
    $("feedFilterBanner").hidden = false;
    $("feedFilterLabel").textContent = `Search: "${q}" (${activePool.length})`;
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
  searchQuery = "";
  if ($("sidebarSearchInput")) $("sidebarSearchInput").value = "";
  if ($("mobileSearchInput")) $("mobileSearchInput").value = "";
  $("searchClearBtn").hidden = true;
  $("mobileTabForyou")?.classList.add("active");
  $("mobileTabFollowing")?.classList.remove("active");
  resetFeedStream();
});

// ---------- Load Data ----------
async function load() {
  [allVideos, state] = await Promise.all([
    fetch("/api/videos").then((r) => r.json()),
    fetch("/api/state").then((r) => r.json()),
  ]);

  updateLoginUI();

  const params = new URLSearchParams(window.location.search);
  const sharedId = params.get("v");
  const startVid = sharedId ? allVideos.find((v) => v.id === sharedId) : null;

  resetFeedStream(startVid);
  if (activeView === "likes") renderLikes();
  if (activeView === "explore") renderExplore();
  if (activeView === "following") renderFollowing();
  if (activeView === "profile") renderProfile();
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
      <div class="rail-btn save-btn" title="Save video (uses cached stream when ready)">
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
    if (!vid.getAttribute("src")) return;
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

  // SD (720p proxy) <-> HD (original file) toggle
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

  // Cache-First Save Button: reuses the exact loaded stream URL in browser cache first
  card.querySelector(".save-btn").addEventListener("click", () => {
    const activeStreamUrl = vid.currentSrc || vid.getAttribute("src") || safeVideoUrl(v.id);
    const cleanUrl = activeStreamUrl.split("?")[0];
    const a = document.createElement("a");
    a.href = cleanUrl;
    a.download = v.name;
    document.body.appendChild(a);
    a.click();
    a.remove();
    toast(
      vid.readyState >= 3
        ? `Saving cached ${v.name}`
        : `Downloading ${v.name}`
    );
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

$("prevVideoBtn")?.addEventListener("click", () => scrollToVideo(currentIndex - 1));
$("nextVideoBtn")?.addEventListener("click", () => scrollToVideo(currentIndex + 1));

window.addEventListener("keydown", (e) => {
  if (["INPUT", "TEXTAREA", "SELECT"].includes(e.target.tagName) || activeView !== "foryou") return;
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

// ---------- Likes View (Replaces Shop) ----------
function renderLikes() {
  const grid = $("likesGrid");
  if (!grid || !state) return;
  const likedVideos = allVideos.filter((v) => !!state.likes[v.id]);
  $("likesSubtitle").textContent = `${likedVideos.length} liked video(s) for @${state.user}`;
  grid.innerHTML = "";

  if (likedVideos.length === 0) {
    grid.innerHTML = `<p style="color:#888">No liked videos yet. Double-tap or hit the heart icon on any video!</p>`;
    return;
  }

  likedVideos.forEach((v) => {
    const card = buildExploreCard(v, false, { type: "likes" });
    grid.appendChild(card);
  });
}

$("watchLikedBtn")?.addEventListener("click", () => {
  activeFeedFilter = { type: "likes" };
  switchView("foryou");
  resetFeedStream();
});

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

  const filterObj =
    exploreCategory === "All" ? null : { type: "creator", value: `@${exploreCategory}` };

  if (heroItems.length >= 3) {
    heroItems.forEach((v) => heroEl.appendChild(buildExploreCard(v, true, filterObj)));
  }
  mainGridSource.forEach((v) => gridEl.appendChild(buildExploreCard(v, false, filterObj)));
}

function buildExploreCard(v, isHero, filterOverride = null) {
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
    activeFeedFilter = filterOverride;
    switchView("foryou");
    resetFeedStream(v);
  });

  return card;
}

// ---------- Following View ----------
function renderFollowing(targetGrid = $("followingGrid")) {
  if (!targetGrid || !state?.creators) return;
  targetGrid.innerHTML = "";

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

    targetGrid.appendChild(card);
  });
}

$("watchFollowedBtn")?.addEventListener("click", () => {
  activeFeedFilter = { type: "following" };
  switchView("foryou");
  resetFeedStream();
});

// ---------- Profile View ----------
function renderProfile() {
  if (!state) return;
  const uname = state.user || "guest";
  const authed = !!state.authenticated;

  $("profileAvatarLg").textContent = uname.slice(0, 2).toUpperCase();
  $("profileHandle").textContent = `@${uname}`;
  const badge = $("profileAuthBadge");
  badge.textContent = authed ? "Signed In" : "Guest Session";
  badge.classList.toggle("authed", authed);

  $("profileAuthBtn").textContent = authed ? "Switch Account" : "Log in / Create Account";
  $("profileLogoutBtn").hidden = !authed;

  const followingCount = Object.values(state.follows).filter(Boolean).length;
  const likedVideos = allVideos.filter((v) => !!state.likes[v.id]);
  const myCommentsCount = state.comments.filter((c) => c.author === `@${uname}`).length;

  $("statFollowing").textContent = fmt(followingCount);
  $("statLikes").textContent = fmt(likedVideos.length);
  $("statComments").textContent = fmt(myCommentsCount);

  const likedGrid = $("profileLikedGrid");
  likedGrid.innerHTML = "";
  if (likedVideos.length === 0) {
    likedGrid.innerHTML = `<p style="color:#888">No liked videos yet.</p>`;
  } else {
    likedVideos.forEach((v) => likedGrid.appendChild(buildExploreCard(v, false, { type: "likes" })));
  }

  renderFollowing($("profileFollowingGrid"));
}

document.querySelectorAll("[data-ptab]").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("[data-ptab]").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    const isLiked = btn.dataset.ptab === "liked";
    $("profileLikedGrid").hidden = !isLiked;
    $("profileFollowingGrid").hidden = isLiked;
  });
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
  const activeTag = `@${state?.user || "guest"}`;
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
      await fetch(`/api/comments/${c.id}`, { method: "DELETE" });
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
  state = await fetch("/api/state").then((r) => r.json());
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

document.querySelectorAll(".dummy").forEach((n) =>
  n.addEventListener("click", () => toast("Coming soon 🦀"))
);

load();