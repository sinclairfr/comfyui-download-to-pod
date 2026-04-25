/**
 * ComfyUI Download to Pod - Vast.ai Edition
 * Front-end panel for managing model downloads directly on a Vast.ai container.
 */

import { app } from "../../scripts/app.js";
import { api } from "../../scripts/api.js";

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

const downloads = new Map(); // id -> info
let panelVisible = false;
let debugMode = false;
let hfToken = "";
let panel = null;
let downloadListEl = null;
let statusBarEl = null;

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

function log(...args) {
  if (debugMode) console.log("[VastAI Downloader]", ...args);
}

function formatBytes(bytes) {
  if (!bytes) return "0 B";
  const units = ["B", "KB", "MB", "GB"];
  let i = 0;
  let v = bytes;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(1)} ${units[i]}`;
}

function formatSpeed(mbps) {
  if (mbps >= 1000) return `${(mbps / 1000).toFixed(1)} GB/s`;
  return `${mbps.toFixed(1)} MB/s`;
}

// ---------------------------------------------------------------------------
// API helpers
// ---------------------------------------------------------------------------

async function apiPost(endpoint, body) {
  const resp = await fetch(`/vastai_download/${endpoint}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  return resp.json();
}

async function apiGet(endpoint) {
  const resp = await fetch(`/vastai_download/${endpoint}`);
  return resp.json();
}

async function fetchDirectories() {
  try {
    return await apiGet("directories");
  } catch {
    return {};
  }
}

// ---------------------------------------------------------------------------
// Download queue management
// ---------------------------------------------------------------------------

async function startDownload({ url, save_path, filename, token, hash }) {
  const payload = { url, save_path, filename };
  if (token || hfToken) payload.token = token || hfToken;
  if (hash) payload.hash = hash;

  log("Starting download:", filename);
  const result = await apiPost("start", payload);

  if (result.error) {
    console.error("[VastAI Downloader] Start error:", result.error);
    return null;
  }

  downloads.set(result.id, {
    id: result.id,
    filename,
    save_path,
    url,
    status: "queued",
    progress: 0,
    speed_mbps: 0,
    bytes_downloaded: 0,
    total_size: 0,
  });

  renderDownloadList();
  return result.id;
}

async function pauseDownload(id) {
  await apiPost("pause", { id });
  if (downloads.has(id)) downloads.get(id).status = "paused";
  renderDownloadList();
}

async function resumeDownload(id) {
  await apiPost("resume", { id });
  if (downloads.has(id)) downloads.get(id).status = "downloading";
  renderDownloadList();
}

async function cancelDownload(id) {
  await apiPost("cancel", { id });
  if (downloads.has(id)) downloads.get(id).status = "cancelled";
  renderDownloadList();
}

async function clearCompleted() {
  for (const [id, info] of downloads) {
    if (["completed", "cancelled", "error"].includes(info.status)) {
      downloads.delete(id);
    }
  }
  renderDownloadList();
}

// ---------------------------------------------------------------------------
// WebSocket event listeners
// ---------------------------------------------------------------------------

api.addEventListener("vastai_download_progress", (event) => {
  const d = event.detail;
  if (downloads.has(d.id)) {
    const info = downloads.get(d.id);
    info.status = d.status || "downloading";
    if (d.progress != null) info.progress = d.progress;
    if (d.speed_mbps != null) info.speed_mbps = d.speed_mbps;
    if (d.bytes_downloaded != null) info.bytes_downloaded = d.bytes_downloaded;
    if (d.total_size != null) info.total_size = d.total_size;
    renderDownloadList();
  }
});

api.addEventListener("vastai_download_complete", (event) => {
  const { id, filename } = event.detail;
  if (downloads.has(id)) {
    const info = downloads.get(id);
    info.status = "completed";
    info.progress = 100;
  }
  renderDownloadList();
  updateStatusBar();
  log("Completed:", filename);
});

api.addEventListener("vastai_download_error", (event) => {
  const { id, error } = event.detail;
  if (downloads.has(id)) {
    const info = downloads.get(id);
    info.status = "error";
    info.error = error;
  }
  renderDownloadList();
  log("Error:", id, error);
});

// ---------------------------------------------------------------------------
// UI - Panel construction
// ---------------------------------------------------------------------------

function createPanel() {
  panel = document.createElement("div");
  panel.id = "vastai-downloader-panel";
  Object.assign(panel.style, {
    position: "fixed",
    top: "48px",
    right: "16px",
    width: "520px",
    maxHeight: "80vh",
    background: "#1a1a2e",
    border: "1px solid #4a4a6a",
    borderRadius: "8px",
    boxShadow: "0 8px 32px rgba(0,0,0,0.6)",
    display: "none",
    flexDirection: "column",
    zIndex: "9999",
    fontFamily: "monospace",
    fontSize: "13px",
    color: "#e0e0e0",
    overflow: "hidden",
  });

  // Header
  const header = document.createElement("div");
  Object.assign(header.style, {
    padding: "12px 16px",
    background: "#0f0f23",
    borderBottom: "1px solid #4a4a6a",
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    cursor: "move",
  });
  header.innerHTML = `
    <span style="font-weight:bold;color:#7c8cf8;">⬇ Download to Pod <span style="font-size:10px;color:#888;">(Vast.ai)</span></span>
    <div style="display:flex;gap:8px;align-items:center;">
      <button id="vastai-clear-btn" title="Clear completed" style="background:#2a2a4a;border:1px solid #5a5a8a;color:#aaa;padding:2px 8px;border-radius:4px;cursor:pointer;font-size:11px;">Clear</button>
      <button id="vastai-close-btn" style="background:none;border:none;color:#888;font-size:16px;cursor:pointer;line-height:1;">&times;</button>
    </div>
  `;
  panel.appendChild(header);

  // Make draggable
  _makeDraggable(panel, header);

  // Token / manual download section
  const inputSection = document.createElement("div");
  Object.assign(inputSection.style, {
    padding: "12px 16px",
    borderBottom: "1px solid #2a2a4a",
    display: "flex",
    flexDirection: "column",
    gap: "8px",
  });
  inputSection.innerHTML = `
    <div style="display:flex;gap:8px;">
      <input id="vastai-hf-token" type="password" placeholder="HuggingFace token (optional)"
        style="flex:1;background:#0f0f23;border:1px solid #4a4a6a;color:#ddd;padding:4px 8px;border-radius:4px;font-family:monospace;font-size:12px;" />
      <button id="vastai-token-validate-btn"
        style="background:#2a2a4a;border:1px solid #5a5a8a;color:#aaa;padding:4px 10px;border-radius:4px;cursor:pointer;font-size:12px;">Validate</button>
    </div>
    <div style="display:flex;gap:6px;align-items:stretch;">
      <input id="vastai-url-input" type="text" placeholder="URL to download"
        style="flex:1;background:#0f0f23;border:1px solid #4a4a6a;color:#ddd;padding:4px 8px;border-radius:4px;font-family:monospace;font-size:12px;" />
    </div>
    <div style="display:flex;gap:6px;">
      <select id="vastai-dir-select"
        style="background:#0f0f23;border:1px solid #4a4a6a;color:#ddd;padding:4px 8px;border-radius:4px;font-family:monospace;font-size:12px;flex:1;">
        <option value="">-- Select folder --</option>
      </select>
      <input id="vastai-filename-input" type="text" placeholder="filename.safetensors"
        style="flex:1;background:#0f0f23;border:1px solid #4a4a6a;color:#ddd;padding:4px 8px;border-radius:4px;font-family:monospace;font-size:12px;" />
      <button id="vastai-download-btn"
        style="background:#3a3aaa;border:1px solid #5a5ada;color:#fff;padding:4px 14px;border-radius:4px;cursor:pointer;font-size:12px;white-space:nowrap;">Download</button>
    </div>
  `;
  panel.appendChild(inputSection);

  // Download list
  downloadListEl = document.createElement("div");
  Object.assign(downloadListEl.style, {
    flex: "1",
    overflowY: "auto",
    padding: "8px",
    minHeight: "80px",
  });
  downloadListEl.innerHTML = `<div style="color:#555;text-align:center;padding:20px;">No downloads yet</div>`;
  panel.appendChild(downloadListEl);

  // Status bar
  statusBarEl = document.createElement("div");
  Object.assign(statusBarEl.style, {
    padding: "6px 16px",
    background: "#0f0f23",
    borderTop: "1px solid #2a2a4a",
    fontSize: "11px",
    color: "#666",
  });
  statusBarEl.textContent = "Ready";
  panel.appendChild(statusBarEl);

  document.body.appendChild(panel);

  // Wire up events
  header.querySelector("#vastai-close-btn").addEventListener("click", togglePanel);
  header.querySelector("#vastai-clear-btn").addEventListener("click", clearCompleted);

  const tokenInput = panel.querySelector("#vastai-hf-token");
  tokenInput.value = hfToken;
  tokenInput.addEventListener("input", () => { hfToken = tokenInput.value.trim(); });

  panel.querySelector("#vastai-token-validate-btn").addEventListener("click", async () => {
    const token = tokenInput.value.trim();
    if (!token) return;
    const result = await apiPost("validate_hf_token", { token });
    if (result.valid) {
      hfToken = token;
      showToast("HF token valid", "success");
    } else {
      showToast(`Token invalid (HTTP ${result.status})`, "error");
    }
  });

  panel.querySelector("#vastai-download-btn").addEventListener("click", async () => {
    const url = panel.querySelector("#vastai-url-input").value.trim();
    const save_path = panel.querySelector("#vastai-dir-select").value;
    const filename = panel.querySelector("#vastai-filename-input").value.trim();
    if (!url || !save_path || !filename) {
      showToast("URL, folder, and filename are required", "error");
      return;
    }
    await startDownload({ url, save_path, filename });
    panel.querySelector("#vastai-url-input").value = "";
    panel.querySelector("#vastai-filename-input").value = "";
  });

  // Populate directory dropdown
  fetchDirectories().then((dirs) => {
    const select = panel.querySelector("#vastai-dir-select");
    for (const name of Object.keys(dirs).sort()) {
      const opt = document.createElement("option");
      opt.value = name;
      opt.textContent = name;
      select.appendChild(opt);
    }
  });

  // Keyboard shortcut: Escape to close
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && panelVisible) togglePanel();
  });
}

// ---------------------------------------------------------------------------
// Render download list
// ---------------------------------------------------------------------------

const STATUS_COLORS = {
  queued: "#888",
  downloading: "#7c8cf8",
  paused: "#f0b429",
  completed: "#38c96a",
  error: "#f24e4e",
  cancelled: "#888",
};

function renderDownloadList() {
  if (!downloadListEl) return;
  if (downloads.size === 0) {
    downloadListEl.innerHTML = `<div style="color:#555;text-align:center;padding:20px;">No downloads</div>`;
    updateStatusBar();
    return;
  }

  downloadListEl.innerHTML = "";
  const entries = [...downloads.values()].slice(-60); // max 60 rows

  for (const info of entries.reverse()) {
    const row = document.createElement("div");
    Object.assign(row.style, {
      display: "grid",
      gridTemplateColumns: "1fr auto",
      gap: "4px",
      padding: "6px 8px",
      marginBottom: "4px",
      background: "#141428",
      borderRadius: "4px",
      border: `1px solid ${STATUS_COLORS[info.status] || "#333"}33`,
    });

    const left = document.createElement("div");
    left.style.overflow = "hidden";

    const nameLine = document.createElement("div");
    Object.assign(nameLine.style, {
      display: "flex",
      alignItems: "center",
      gap: "6px",
      overflow: "hidden",
    });

    const statusDot = document.createElement("span");
    statusDot.style.cssText = `
      width:8px;height:8px;border-radius:50%;
      background:${STATUS_COLORS[info.status] || "#888"};
      flex-shrink:0;display:inline-block;
    `;
    const nameSpan = document.createElement("span");
    nameSpan.title = info.filename;
    nameSpan.style.cssText = "overflow:hidden;text-overflow:ellipsis;white-space:nowrap;";
    nameSpan.textContent = info.filename;
    nameLine.append(statusDot, nameSpan);
    left.appendChild(nameLine);

    if (info.status === "downloading" || info.status === "paused") {
      const progressWrap = document.createElement("div");
      progressWrap.style.cssText = "margin-top:4px;background:#0a0a1a;border-radius:2px;height:4px;";
      const bar = document.createElement("div");
      bar.style.cssText = `height:100%;border-radius:2px;background:#7c8cf8;width:${info.progress || 0}%;transition:width 0.2s;`;
      progressWrap.appendChild(bar);
      left.appendChild(progressWrap);

      const statsLine = document.createElement("div");
      statsLine.style.cssText = "font-size:11px;color:#666;margin-top:2px;";
      const dl = formatBytes(info.bytes_downloaded);
      const total = info.total_size ? formatBytes(info.total_size) : "?";
      const speed = info.speed_mbps ? formatSpeed(info.speed_mbps) : "";
      statsLine.textContent = `${dl} / ${total}${speed ? "  " + speed : ""}  ${info.progress.toFixed(1)}%`;
      left.appendChild(statsLine);
    }

    if (info.status === "error" && info.error) {
      const errLine = document.createElement("div");
      errLine.style.cssText = "font-size:11px;color:#f24e4e;margin-top:2px;";
      errLine.title = info.error;
      errLine.textContent = info.error.slice(0, 80);
      left.appendChild(errLine);
    }

    row.appendChild(left);

    // Action buttons
    const btns = document.createElement("div");
    btns.style.cssText = "display:flex;gap:4px;align-items:flex-start;flex-shrink:0;";

    if (info.status === "downloading") {
      btns.appendChild(_makeBtn("⏸", "#f0b429", () => pauseDownload(info.id)));
      btns.appendChild(_makeBtn("✕", "#888", () => cancelDownload(info.id)));
    } else if (info.status === "paused") {
      btns.appendChild(_makeBtn("▶", "#38c96a", () => resumeDownload(info.id)));
      btns.appendChild(_makeBtn("✕", "#888", () => cancelDownload(info.id)));
    } else if (info.status === "queued") {
      btns.appendChild(_makeBtn("✕", "#888", () => cancelDownload(info.id)));
    }

    row.appendChild(btns);
    downloadListEl.appendChild(row);
  }

  updateStatusBar();
}

function _makeBtn(label, color, onClick) {
  const btn = document.createElement("button");
  btn.textContent = label;
  btn.style.cssText = `background:none;border:1px solid ${color}55;color:${color};padding:2px 6px;border-radius:3px;cursor:pointer;font-size:11px;`;
  btn.addEventListener("click", onClick);
  return btn;
}

function updateStatusBar() {
  if (!statusBarEl) return;
  const total = downloads.size;
  const active = [...downloads.values()].filter(
    (d) => d.status === "downloading" || d.status === "queued" || d.status === "paused"
  ).length;
  const done = [...downloads.values()].filter((d) => d.status === "completed").length;
  const errors = [...downloads.values()].filter((d) => d.status === "error").length;

  let parts = [];
  if (active) parts.push(`${active} active`);
  if (done) parts.push(`${done} completed`);
  if (errors) parts.push(`${errors} failed`);
  statusBarEl.textContent = parts.length ? parts.join(" · ") : total ? `${total} total` : "Ready";
}

// ---------------------------------------------------------------------------
// Panel visibility
// ---------------------------------------------------------------------------

function togglePanel() {
  panelVisible = !panelVisible;
  if (panel) panel.style.display = panelVisible ? "flex" : "none";
  if (panelVisible) {
    renderDownloadList();
    syncActiveDownloads();
  }
}

async function syncActiveDownloads() {
  try {
    const statuses = await apiGet("status");
    for (const d of statuses) {
      const existing = downloads.get(d.id);
      if (existing) {
        Object.assign(existing, d);
      }
    }
    renderDownloadList();
  } catch {
    // Server not yet available
  }
}

// ---------------------------------------------------------------------------
// Toolbar button
// ---------------------------------------------------------------------------

function addToolbarButton() {
  const btn = document.createElement("button");
  btn.id = "vastai-downloader-btn";
  btn.title = "Download to Pod (Vast.ai)";
  Object.assign(btn.style, {
    background: "none",
    border: "1px solid #4a4a6a",
    color: "#e0e0e0",
    padding: "4px 10px",
    borderRadius: "4px",
    cursor: "pointer",
    fontSize: "13px",
    margin: "0 4px",
  });
  btn.textContent = "⬇ Pod";
  btn.addEventListener("click", togglePanel);

  // Try to find ComfyUI's top toolbar
  const toolbar =
    document.querySelector(".comfy-menu") ||
    document.querySelector("#queue-button")?.parentElement ||
    document.querySelector("#comfy-settings-button")?.parentElement;

  if (toolbar) {
    toolbar.appendChild(btn);
  } else {
    // Fallback: floating button
    Object.assign(btn.style, {
      position: "fixed",
      top: "8px",
      right: "16px",
      zIndex: "9998",
    });
    document.body.appendChild(btn);
  }
}

// ---------------------------------------------------------------------------
// Toast notifications
// ---------------------------------------------------------------------------

function showToast(message, type = "info") {
  const toast = document.createElement("div");
  const bg = type === "error" ? "#5a1a1a" : type === "success" ? "#1a3a2a" : "#1a1a3a";
  const border = type === "error" ? "#f24e4e" : type === "success" ? "#38c96a" : "#7c8cf8";
  Object.assign(toast.style, {
    position: "fixed",
    bottom: "24px",
    right: "24px",
    background: bg,
    border: `1px solid ${border}`,
    color: "#e0e0e0",
    padding: "8px 16px",
    borderRadius: "6px",
    zIndex: "10000",
    fontSize: "13px",
    fontFamily: "monospace",
    boxShadow: "0 4px 16px rgba(0,0,0,0.5)",
    transition: "opacity 0.3s",
  });
  toast.textContent = message;
  document.body.appendChild(toast);
  setTimeout(() => {
    toast.style.opacity = "0";
    setTimeout(() => toast.remove(), 300);
  }, 3000);
}

// ---------------------------------------------------------------------------
// Drag support
// ---------------------------------------------------------------------------

function _makeDraggable(el, handle) {
  let startX = 0, startY = 0, origLeft = 0, origTop = 0;

  handle.addEventListener("mousedown", (e) => {
    if (e.target.tagName === "BUTTON") return;
    startX = e.clientX;
    startY = e.clientY;
    const rect = el.getBoundingClientRect();
    origLeft = rect.left;
    origTop = rect.top;

    function onMove(e) {
      el.style.left = `${origLeft + e.clientX - startX}px`;
      el.style.top = `${origTop + e.clientY - startY}px`;
      el.style.right = "auto";
    }
    function onUp() {
      document.removeEventListener("mousemove", onMove);
      document.removeEventListener("mouseup", onUp);
    }
    document.addEventListener("mousemove", onMove);
    document.addEventListener("mouseup", onUp);
  });
}

// ---------------------------------------------------------------------------
// ComfyUI extension registration
// ---------------------------------------------------------------------------

app.registerExtension({
  name: "VastAI.DownloadToPod",

  async setup() {
    createPanel();
    addToolbarButton();
    // Restore any in-progress downloads from server
    await syncActiveDownloads();
  },

  // Intercept missing-model errors to offer batch download
  async loadedGraphNode(node) {},

  // Context menu integration for nodes that have model URLs in their widgets
  getCustomWidgets() {
    return {};
  },
});
