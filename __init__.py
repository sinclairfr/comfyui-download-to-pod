"""
ComfyUI Download to Pod - Vast.ai Edition
Download models directly into your Vast.ai container without local transfers.
"""

import asyncio
import aiohttp
import os
import json
import hashlib
import time
import re
import tempfile
import shutil
import logging
from pathlib import Path
from typing import Optional
from aiohttp import web

import folder_paths
import server

logger = logging.getLogger("comfyui_download_to_pod")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

CHUNK_SIZE = 32 * 1024 * 1024   # 32 MB per chunk
NUM_CONNECTIONS = 8              # Parallel connections per download
CHUNK_MAX_RETRIES = 4
SOCK_READ_TIMEOUT = 120          # seconds
WS_KEEPALIVE_INTERVAL = 45      # seconds
PROGRESS_THROTTLE = 0.1         # seconds between progress WS events
SETTINGS_FILE = Path(__file__).parent / "settings.json"

# Vast.ai containers typically use /workspace as persistent storage root.
# Detect it; fall back to ComfyUI's own base path.
_workspace = Path(os.environ.get("VAST_WORKSPACE", "/workspace"))
VASTAI_WORKSPACE = _workspace if _workspace.exists() else Path(
    folder_paths.base_path
)

# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------

active_downloads: dict[str, dict] = {}   # id -> download info
download_control: dict[str, dict] = {}   # id -> {pause, cancel}
download_queue: asyncio.Queue = asyncio.Queue()
_queue_processor_task: Optional[asyncio.Task] = None

_settings: dict = {
    "keepalive_enabled": True,
    "cgroup_patch_enabled": True,
}
_keepalive_task: Optional[asyncio.Task] = None

# ---------------------------------------------------------------------------
# Settings persistence
# ---------------------------------------------------------------------------

def _load_settings() -> None:
    if SETTINGS_FILE.exists():
        try:
            with open(SETTINGS_FILE) as f:
                _settings.update(json.load(f))
        except Exception:
            pass


def _save_settings() -> None:
    try:
        tmp = SETTINGS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_settings, f, indent=2)
        os.replace(tmp, SETTINGS_FILE)
    except Exception as e:
        logger.warning("Failed to save settings: %s", e)


# ---------------------------------------------------------------------------
# cgroup RAM patch (Vast.ai containers, like RunPod, use cgroup limits)
# ---------------------------------------------------------------------------

def _apply_cgroup_ram_patch() -> None:
    """
    Override psutil.virtual_memory() so ComfyUI respects the container's
    cgroup memory limit instead of reporting the host's total RAM.
    """
    try:
        import psutil
        import comfy.model_management as mm

        def _cgroup_virtual_memory():
            limit = _read_cgroup_memory_limit()
            if limit is None:
                return psutil.virtual_memory()
            used = _read_cgroup_memory_usage() or 0
            available = max(0, limit - used)
            svmem = psutil.virtual_memory()
            # Return a namedtuple-like object with patched total/available
            return svmem._replace(total=limit, available=available)

        mm.psutil = type(
            "PatchedPsutil",
            (),
            {
                "virtual_memory": staticmethod(_cgroup_virtual_memory),
                **{
                    k: getattr(psutil, k)
                    for k in dir(psutil)
                    if not k.startswith("_") and k != "virtual_memory"
                },
            },
        )()
        logger.info("cgroup RAM patch applied")
    except Exception as e:
        logger.warning("cgroup RAM patch failed: %s", e)


def _read_cgroup_memory_limit() -> Optional[int]:
    # cgroup v2
    v2 = Path("/sys/fs/cgroup/memory.max")
    if v2.exists():
        try:
            val = v2.read_text().strip()
            if val != "max":
                return int(val)
        except Exception:
            pass
    # cgroup v1
    v1 = Path("/sys/fs/cgroup/memory/memory.limit_in_bytes")
    if v1.exists():
        try:
            val = int(v1.read_text().strip())
            # A very large value means "no limit"
            if val < (1 << 62):
                return val
        except Exception:
            pass
    return None


def _read_cgroup_memory_usage() -> Optional[int]:
    v2 = Path("/sys/fs/cgroup/memory.current")
    if v2.exists():
        try:
            return int(v2.read_text().strip())
        except Exception:
            pass
    v1 = Path("/sys/fs/cgroup/memory/memory.usage_in_bytes")
    if v1.exists():
        try:
            return int(v1.read_text().strip())
        except Exception:
            pass
    return None


# ---------------------------------------------------------------------------
# WebSocket keepalive (prevents proxy idle-timeout during long downloads)
# ---------------------------------------------------------------------------

async def _ws_keepalive_loop() -> None:
    while True:
        await asyncio.sleep(WS_KEEPALIVE_INTERVAL)
        if not _settings.get("keepalive_enabled"):
            continue
        try:
            srv = server.PromptServer.instance
            sockets = list(getattr(srv, "sockets", {}).values())
            for ws in sockets:
                try:
                    await ws.ping()
                except Exception:
                    pass
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Path helpers
# ---------------------------------------------------------------------------

_ALLOWED_DIRECTORIES = set(folder_paths.folder_names_and_paths.keys())


def _resolve_model_path(directory: str, filename: str) -> Path:
    """
    Return the absolute destination path for a model file.
    Raises ValueError on path traversal attempts.
    """
    if directory not in _ALLOWED_DIRECTORIES:
        raise ValueError(f"Unknown directory type: {directory!r}")

    paths = folder_paths.get_folder_paths(directory)
    if not paths:
        raise ValueError(f"No paths configured for directory: {directory!r}")

    base = Path(paths[0]).resolve()
    dest = (base / filename).resolve()

    if not str(dest).startswith(str(base)):
        raise ValueError("Path traversal detected")

    return dest


def _sanitize_filename(filename: str) -> str:
    if not filename:
        raise ValueError("Empty filename")
    if any(c in filename for c in ("/", "\\", "\0")):
        raise ValueError("Invalid characters in filename")
    if ".." in filename or filename.startswith("."):
        raise ValueError("Traversal pattern in filename")
    # Keep only safe characters
    safe = re.sub(r"[^\w.\-]", "_", filename)
    if not safe:
        raise ValueError("Filename reduces to empty after sanitization")
    return safe


# ---------------------------------------------------------------------------
# Download engine
# ---------------------------------------------------------------------------

async def _broadcast_ws(event: str, data: dict) -> None:
    try:
        srv = server.PromptServer.instance
        await srv.send_json(event, data)
    except Exception:
        pass


async def _download_chunk(
    session: aiohttp.ClientSession,
    url: str,
    dest: Path,
    start: int,
    end: int,
    chunk_index: int,
    headers: dict,
    control: dict,
) -> bytes:
    for attempt in range(CHUNK_MAX_RETRIES):
        if control.get("cancel"):
            raise asyncio.CancelledError()
        while control.get("pause"):
            await asyncio.sleep(0.5)
            if control.get("cancel"):
                raise asyncio.CancelledError()
        try:
            range_header = {"Range": f"bytes={start}-{end}", **headers}
            timeout = aiohttp.ClientTimeout(sock_read=SOCK_READ_TIMEOUT)
            async with session.get(url, headers=range_header, timeout=timeout) as resp:
                resp.raise_for_status()
                data = await resp.read()
                if len(data) != (end - start + 1):
                    raise ValueError(
                        f"Chunk {chunk_index}: expected {end-start+1} bytes, got {len(data)}"
                    )
                return data
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if attempt == CHUNK_MAX_RETRIES - 1:
                raise
            await asyncio.sleep(2 ** attempt)
    raise RuntimeError("Unreachable")  # pragma: no cover


async def _download_parallel(
    session: aiohttp.ClientSession,
    url: str,
    dest: Path,
    total_size: int,
    headers: dict,
    download_id: str,
) -> None:
    control = download_control[download_id]
    chunk_ranges = []
    pos = 0
    while pos < total_size:
        end = min(pos + CHUNK_SIZE - 1, total_size - 1)
        chunk_ranges.append((pos, end))
        pos = end + 1

    semaphore = asyncio.Semaphore(NUM_CONNECTIONS)
    results: dict[int, bytes] = {}
    bytes_downloaded = 0
    last_progress_time = 0.0
    start_time = time.monotonic()

    async def fetch_chunk(idx: int, start: int, end: int) -> None:
        nonlocal bytes_downloaded, last_progress_time
        async with semaphore:
            data = await _download_chunk(
                session, url, dest, start, end, idx, headers, control
            )
            results[idx] = data
            bytes_downloaded += len(data)
            now = time.monotonic()
            if now - last_progress_time >= PROGRESS_THROTTLE:
                last_progress_time = now
                elapsed = max(now - start_time, 0.001)
                speed_mbps = (bytes_downloaded / elapsed) / (1024 * 1024)
                progress = bytes_downloaded / total_size * 100
                active_downloads[download_id].update(
                    {
                        "progress": round(progress, 1),
                        "bytes_downloaded": bytes_downloaded,
                        "speed_mbps": round(speed_mbps, 2),
                    }
                )
                await _broadcast_ws(
                    "vastai_download_progress",
                    {
                        "id": download_id,
                        "progress": active_downloads[download_id]["progress"],
                        "speed_mbps": active_downloads[download_id]["speed_mbps"],
                        "bytes_downloaded": bytes_downloaded,
                        "total_size": total_size,
                    },
                )

    tasks = [
        asyncio.create_task(fetch_chunk(i, s, e))
        for i, (s, e) in enumerate(chunk_ranges)
    ]
    await asyncio.gather(*tasks)

    # Write assembled file
    tmp = dest.with_suffix(dest.suffix + ".part")
    with open(tmp, "wb") as f:
        for i in range(len(chunk_ranges)):
            f.write(results[i])
    os.replace(tmp, dest)


async def _download_single(
    session: aiohttp.ClientSession,
    url: str,
    dest: Path,
    total_size: int,
    headers: dict,
    download_id: str,
) -> None:
    control = download_control[download_id]
    tmp = dest.with_suffix(dest.suffix + ".part")
    bytes_downloaded = 0
    start_time = time.monotonic()
    last_progress_time = 0.0

    timeout = aiohttp.ClientTimeout(sock_read=SOCK_READ_TIMEOUT)
    async with session.get(url, headers=headers, timeout=timeout) as resp:
        resp.raise_for_status()
        with open(tmp, "wb") as f:
            async for chunk in resp.content.iter_chunked(1024 * 1024):
                if control.get("cancel"):
                    raise asyncio.CancelledError()
                while control.get("pause"):
                    await asyncio.sleep(0.5)
                    if control.get("cancel"):
                        raise asyncio.CancelledError()
                f.write(chunk)
                bytes_downloaded += len(chunk)
                now = time.monotonic()
                if now - last_progress_time >= PROGRESS_THROTTLE:
                    last_progress_time = now
                    elapsed = max(now - start_time, 0.001)
                    speed_mbps = (bytes_downloaded / elapsed) / (1024 * 1024)
                    progress = (
                        bytes_downloaded / total_size * 100 if total_size else 0
                    )
                    active_downloads[download_id].update(
                        {
                            "progress": round(progress, 1),
                            "bytes_downloaded": bytes_downloaded,
                            "speed_mbps": round(speed_mbps, 2),
                        }
                    )
                    await _broadcast_ws(
                        "vastai_download_progress",
                        {
                            "id": download_id,
                            "progress": active_downloads[download_id]["progress"],
                            "speed_mbps": active_downloads[download_id]["speed_mbps"],
                            "bytes_downloaded": bytes_downloaded,
                            "total_size": total_size,
                        },
                    )
    os.replace(tmp, dest)


def _sha256_of_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(8 * 1024 * 1024)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


async def download_file(
    url: str,
    directory: str,
    filename: str,
    token: Optional[str],
    expected_hash: Optional[str],
    download_id: str,
) -> None:
    dest = _resolve_model_path(directory, filename)
    dest.parent.mkdir(parents=True, exist_ok=True)

    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    # Also check environment
    hf_token = token or os.environ.get("HF_TOKEN")
    if hf_token:
        headers["Authorization"] = f"Bearer {hf_token}"

    connector = aiohttp.TCPConnector(limit=NUM_CONNECTIONS + 2)
    async with aiohttp.ClientSession(connector=connector) as session:
        # HEAD request to determine size and range support
        total_size = 0
        supports_range = False
        try:
            async with session.head(
                url, headers=headers, allow_redirects=True, timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                if resp.status in (401, 403, 451):
                    raise PermissionError(
                        f"Access denied (HTTP {resp.status}). "
                        "For gated HuggingFace models, accept the license and provide your HF token."
                    )
                total_size = int(resp.headers.get("Content-Length", 0))
                supports_range = (
                    resp.headers.get("Accept-Ranges", "").lower() == "bytes"
                    and total_size > 0
                )
        except PermissionError:
            raise
        except Exception:
            pass

        active_downloads[download_id]["total_size"] = total_size

        if supports_range and total_size > CHUNK_SIZE:
            await _download_parallel(
                session, url, dest, total_size, headers, download_id
            )
        else:
            await _download_single(
                session, url, dest, total_size, headers, download_id
            )

    # Verify integrity
    actual_size = dest.stat().st_size
    if total_size and actual_size != total_size:
        dest.unlink(missing_ok=True)
        raise ValueError(
            f"Size mismatch: expected {total_size}, got {actual_size}"
        )

    if expected_hash:
        actual_hash = _sha256_of_file(dest)
        if actual_hash.lower() != expected_hash.lower():
            dest.unlink(missing_ok=True)
            raise ValueError(
                f"Hash mismatch: expected {expected_hash}, got {actual_hash}"
            )


# ---------------------------------------------------------------------------
# Queue processor
# ---------------------------------------------------------------------------

async def _process_queue() -> None:
    while True:
        item = await download_queue.get()
        download_id = item["id"]

        if download_id not in active_downloads:
            download_queue.task_done()
            continue

        info = active_downloads[download_id]
        if info["status"] == "cancelled":
            download_queue.task_done()
            continue

        info["status"] = "downloading"
        await _broadcast_ws("vastai_download_progress", {"id": download_id, "status": "downloading"})

        try:
            await download_file(
                url=item["url"],
                directory=item["directory"],
                filename=item["filename"],
                token=item.get("token"),
                expected_hash=item.get("hash"),
                download_id=download_id,
            )
            info["status"] = "completed"
            info["progress"] = 100
            await _broadcast_ws(
                "vastai_download_complete",
                {"id": download_id, "filename": item["filename"]},
            )
            logger.info("Download complete: %s", item["filename"])
        except asyncio.CancelledError:
            info["status"] = "cancelled"
            _cleanup_part_file(item["directory"], item["filename"])
            await _broadcast_ws("vastai_download_error", {"id": download_id, "error": "Cancelled"})
        except Exception as e:
            info["status"] = "error"
            info["error"] = str(e)
            _cleanup_part_file(item["directory"], item["filename"])
            await _broadcast_ws(
                "vastai_download_error", {"id": download_id, "error": str(e)}
            )
            logger.error("Download failed (%s): %s", item["filename"], e)

        download_queue.task_done()


def _cleanup_part_file(directory: str, filename: str) -> None:
    try:
        dest = _resolve_model_path(directory, filename)
        part = dest.with_suffix(dest.suffix + ".part")
        if part.exists():
            part.unlink()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# API route handlers
# ---------------------------------------------------------------------------

async def _handle_start(request: web.Request) -> web.Response:
    try:
        body = await request.json()
        url: str = body.get("url", "").strip()
        directory: str = body.get("save_path", "").strip()
        raw_filename: str = body.get("filename", "").strip()
        token: Optional[str] = body.get("token") or None
        expected_hash: Optional[str] = body.get("hash") or None

        if not url or not directory or not raw_filename:
            return web.json_response({"error": "url, save_path, and filename are required"}, status=400)

        filename = _sanitize_filename(raw_filename)
        download_id = f"{directory}/{filename}"

        if download_id in active_downloads:
            status = active_downloads[download_id]["status"]
            if status in ("queued", "downloading", "paused"):
                return web.json_response({"error": "Already downloading", "id": download_id}, status=409)

        active_downloads[download_id] = {
            "id": download_id,
            "url": url,
            "directory": directory,
            "filename": filename,
            "status": "queued",
            "progress": 0,
            "bytes_downloaded": 0,
            "total_size": 0,
            "speed_mbps": 0,
            "error": None,
        }
        download_control[download_id] = {"pause": False, "cancel": False}

        await download_queue.put(
            {
                "id": download_id,
                "url": url,
                "directory": directory,
                "filename": filename,
                "token": token,
                "hash": expected_hash,
            }
        )
        return web.json_response({"id": download_id, "status": "queued"})

    except ValueError as e:
        return web.json_response({"error": str(e)}, status=400)
    except Exception as e:
        logger.exception("Error starting download")
        return web.json_response({"error": str(e)}, status=500)


async def _handle_status_all(request: web.Request) -> web.Response:
    return web.json_response(list(active_downloads.values()))


async def _handle_status_one(request: web.Request) -> web.Response:
    download_id = request.match_info.get("id", "")
    if download_id not in active_downloads:
        return web.json_response({"error": "Not found"}, status=404)
    return web.json_response(active_downloads[download_id])


async def _handle_pause(request: web.Request) -> web.Response:
    body = await request.json()
    download_id = body.get("id", "")
    if download_id not in download_control:
        return web.json_response({"error": "Not found"}, status=404)
    download_control[download_id]["pause"] = True
    active_downloads[download_id]["status"] = "paused"
    return web.json_response({"id": download_id, "status": "paused"})


async def _handle_resume(request: web.Request) -> web.Response:
    body = await request.json()
    download_id = body.get("id", "")
    if download_id not in download_control:
        return web.json_response({"error": "Not found"}, status=404)
    download_control[download_id]["pause"] = False
    active_downloads[download_id]["status"] = "downloading"
    return web.json_response({"id": download_id, "status": "downloading"})


async def _handle_cancel(request: web.Request) -> web.Response:
    body = await request.json()
    download_id = body.get("id", "")
    if download_id not in download_control:
        return web.json_response({"error": "Not found"}, status=404)
    download_control[download_id]["cancel"] = True
    download_control[download_id]["pause"] = False
    active_downloads[download_id]["status"] = "cancelled"
    return web.json_response({"id": download_id, "status": "cancelled"})


async def _handle_check_missing(request: web.Request) -> web.Response:
    """
    Check which models in a list are missing from disk.
    Body: {"models": [{"filename": "...", "save_path": "..."}]}
    """
    try:
        body = await request.json()
        models = body.get("models", [])
        if len(models) > 512:
            return web.json_response({"error": "Too many models (max 512)"}, status=400)

        missing = []
        for m in models:
            filename = m.get("filename", "")
            directory = m.get("save_path", "")
            if not filename or not directory:
                continue
            try:
                path = _resolve_model_path(directory, _sanitize_filename(filename))
                if not path.exists():
                    missing.append(m)
            except Exception:
                missing.append(m)

        return web.json_response({"missing": missing})
    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)


async def _handle_verify_integrity(request: web.Request) -> web.Response:
    try:
        body = await request.json()
        filename = _sanitize_filename(body.get("filename", ""))
        directory = body.get("save_path", "")
        expected_hash = body.get("hash", "")

        path = _resolve_model_path(directory, filename)
        if not path.exists():
            return web.json_response({"error": "File not found"}, status=404)

        actual = await asyncio.to_thread(_sha256_of_file, path)
        match = actual.lower() == expected_hash.lower() if expected_hash else None
        return web.json_response({"filename": filename, "hash": actual, "match": match})
    except ValueError as e:
        return web.json_response({"error": str(e)}, status=400)
    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)


async def _handle_validate_hf_token(request: web.Request) -> web.Response:
    try:
        body = await request.json()
        token = body.get("token", "").strip()
        test_url = body.get("url", "https://huggingface.co/api/whoami-v2")

        headers = {"Authorization": f"Bearer {token}"}
        async with aiohttp.ClientSession() as session:
            async with session.get(
                test_url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                valid = resp.status == 200
                return web.json_response({"valid": valid, "status": resp.status})
    except Exception as e:
        return web.json_response({"error": str(e)}, status=500)


async def _handle_keepalive(request: web.Request) -> web.Response:
    body = await request.json()
    enabled = bool(body.get("enabled", True))
    _settings["keepalive_enabled"] = enabled
    _save_settings()
    return web.json_response({"keepalive_enabled": enabled})


async def _handle_cgroup_patch(request: web.Request) -> web.Response:
    body = await request.json()
    enabled = bool(body.get("enabled", True))
    _settings["cgroup_patch_enabled"] = enabled
    _save_settings()
    if enabled:
        _apply_cgroup_ram_patch()
    return web.json_response({"cgroup_patch_enabled": enabled})


async def _handle_get_directories(request: web.Request) -> web.Response:
    dirs = {
        name: folder_paths.get_folder_paths(name)
        for name in folder_paths.folder_names_and_paths
    }
    return web.json_response(dirs)


# ---------------------------------------------------------------------------
# Extension registration
# ---------------------------------------------------------------------------

def _register_routes() -> None:
    app = server.PromptServer.instance.app
    routes = [
        ("POST", "/vastai_download/start", _handle_start),
        ("GET", "/vastai_download/status", _handle_status_all),
        ("GET", "/vastai_download/status/{id:.+}", _handle_status_one),
        ("POST", "/vastai_download/pause", _handle_pause),
        ("POST", "/vastai_download/resume", _handle_resume),
        ("POST", "/vastai_download/cancel", _handle_cancel),
        ("POST", "/vastai_download/check_missing", _handle_check_missing),
        ("POST", "/vastai_download/verify_integrity", _handle_verify_integrity),
        ("POST", "/vastai_download/validate_hf_token", _handle_validate_hf_token),
        ("POST", "/vastai_download/keepalive", _handle_keepalive),
        ("POST", "/vastai_download/cgroup_patch", _handle_cgroup_patch),
        ("GET", "/vastai_download/directories", _handle_get_directories),
    ]
    for method, path, handler in routes:
        app.router.add_route(method, path, handler)


async def _startup(app) -> None:
    global _queue_processor_task, _keepalive_task
    _queue_processor_task = asyncio.create_task(_process_queue())
    _keepalive_task = asyncio.create_task(_ws_keepalive_loop())
    logger.info("ComfyUI Download to Pod (Vast.ai) started")


_load_settings()

if not os.environ.get("RPD_DISABLE_CGROUP_RAM_PATCH"):
    if _settings.get("cgroup_patch_enabled", True):
        _apply_cgroup_ram_patch()

try:
    _register_routes()
    server.PromptServer.instance.app.on_startup.append(_startup)
except Exception as e:
    logger.error("Failed to register routes: %s", e)

WEB_DIRECTORY = "web"
NODE_CLASS_MAPPINGS = {}
NODE_DISPLAY_NAME_MAPPINGS = {}

__all__ = ["NODE_CLASS_MAPPINGS", "NODE_DISPLAY_NAME_MAPPINGS", "WEB_DIRECTORY"]
