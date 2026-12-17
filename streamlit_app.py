"""
YouTube Downloader - single-file Streamlit app (for VS Code / running locally).

Setup (once, in VS Code terminal):
    pip install streamlit yt-dlp
    # FFmpeg: for 1080p/4K (video+audio merge). Install ffmpeg and add it to PATH, or drop ffmpeg.exe into the same folder.
    # Without FFmpeg you can still download 720p or lower (single file, with sound) and audio-only.

Run:
    streamlit run streamlit_app.py

What it does:
  - paste a YouTube link -> Get video
  - choose quality (up to 4K with FFmpeg) or audio-only M4A
  - IDM-style downloader: splits each stream into segments and downloads them in parallel connections
  - Cancel / Resume (continues from where it stopped), live speed + ETA
"""
from __future__ import annotations

import http.client
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
import uuid
from collections import deque
from pathlib import Path

import streamlit as st
from streamlit import config as st_config

# ----------------------------------------------------------------------------
# Page config must be first Streamlit call
# ----------------------------------------------------------------------------
st.set_page_config(
    page_title="YouTube Downloader - Streamlit",
    page_icon="⬇️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Auto-refresh: Streamlit Cloud-friendly "fast rerun" fragment (works even without manually clicking anything)
try:
    st_config.set_option("server.enableXsrfProtection", True)
except Exception:
    pass

# ----------------------------------------------------------------------------
# Constants / helpers
# ----------------------------------------------------------------------------
CHUNK = 256 * 1024
FLUSH_EVERY = 8 * CHUNK
SOCK_TIMEOUT = 40
MAX_RETRIES = 12
CONNECTIONS = 16
SEGMENT_SIZE = 2 * 1024 * 1024
MAX_SEGMENTS = 600

BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "identity",
}

# Paths ----------------------------------------------------------------------
try:
    APP_DIR = Path(__file__).resolve().parent
except NameError:
    APP_DIR = Path.cwd()

# In VS Code this is the .streamlit folder next to the script; on Streamlit Cloud it is /tmp
DATA_DIR = APP_DIR / ".ytdl-data" if not APP_DIR.as_posix().startswith("/mount") else Path(tempfile.gettempdir()) / "ytdl-data"
try:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_DIR / "tmp").mkdir(exist_ok=True)
    (DATA_DIR / "cache").mkdir(exist_ok=True)
    TMP_DIR = DATA_DIR / "tmp"
    CACHE_DIR = DATA_DIR / "cache"
except Exception:
    TMP_DIR = Path(tempfile.gettempdir()) / "ytdl-tmp"
    CACHE_DIR = Path(tempfile.gettempdir()) / "ytdl-cache"
    TMP_DIR.mkdir(exist_ok=True)
    CACHE_DIR.mkdir(exist_ok=True)

DEFAULT_DOWNLOAD_DIR = os.environ.get("YTDL_DOWNLOAD_DIR") or str(Path.home() / "Downloads" / "YTDL Downloads")

# Windows-safe binary open flags (avoids CRLF translation on Python 3.12 Windows)
O_RDWR_B = getattr(os, "O_BINARY", 0) | os.O_RDWR
O_CREAT_B = getattr(os, "O_BINARY", 0) | os.O_CREAT
O_WRONLY_B = getattr(os, "O_BINARY", 0) | os.O_WRONLY
O_TRUNC_B = getattr(os, "O_BINARY", 0) | os.O_TRUNC


def _now() -> float:
    return time.time()


def human_size(n) -> str:
    try:
        n = float(n or 0)
    except Exception:
        return "0 B"
    if n < 1024:
        return f"{int(n)} B"
    for unit in ("KB", "MB", "GB", "TB"):
        n /= 1024.0
        if n < 1024 or unit == "TB":
            return f"{n:.2f} {unit}" if n >= 10 else f"{n:.2f} {unit}"
    return f"{n:.2f} TB"


def human_speed(n) -> str:
    try:
        n = float(n or 0)
    except Exception:
        return "0 B/s"
    if n < 1024:
        return f"{int(n)} B/s"
    for unit in ("KB/s", "MB/s", "GB/s"):
        n /= 1024.0
        if n < 1024 or unit == "GB/s":
            return f"{n:.2f} {unit}" if n >= 10 else f"{n:.2f} {unit}"
    return f"{n:.2f} GB/s"


def sanitize_filename(name: str) -> str:
    name = re.sub(r"[\x00-\x1f]+", "", str(name or "video"))
    name = re.sub(r'[<>:"/\\|?*]+', "", name)
    name = re.sub(r"\s+", " ", name).strip(" .")
    if not name:
        name = "video"
    return name[:160]


def find_binary(*names: str) -> str | None:
    # 1) YTDL_FFMPEG env var
    env = os.environ.get("YTDL_FFMPEG")
    if env and os.path.isfile(env):
        return env
    # 2) bundled folders next to this script
    for sub in ("bin", "ffmpeg", "ffmpeg/bin"):
        for nm in names:
            p = APP_DIR / sub / (nm + (".exe" if os.name == "nt" else ""))
            if p.is_file():
                return str(p)
    # 3) PATH
    for nm in names:
        p = shutil.which(nm)
        if p:
            return p
    return None


def ffmpeg_path() -> str | None:
    return find_binary("ffmpeg")


def ffprobe_path() -> str | None:
    return find_binary("ffprobe")


def _human_duration(sec) -> str:
    try:
        sec = int(sec or 0)
    except Exception:
        return ""
    if sec <= 0:
        return ""
    if sec >= 3600:
        return time.strftime("%H:%M:%S", time.gmtime(sec))
    return time.strftime("%M:%S", time.gmtime(sec))


# ----------------------------------------------------------------------------
# HTTP range download engine
# ----------------------------------------------------------------------------
def _make_conn(url: str, headers: dict | None = None):
    u = urllib.parse.urlsplit(url)
    if u.scheme == "https":
        conn = http.client.HTTPSConnection(u.hostname, u.port or 443, timeout=SOCK_TIMEOUT, context=__import__("ssl").create_default_context())
    else:
        conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=SOCK_TIMEOUT)
    path = u.path or "/"
    if u.query:
        path += "?" + u.query
    return conn, path


def _open_range(url: str, start: int, end: int, headers: dict | None = None, max_redirects: int = 5):
    u = url
    for _ in range(max_redirects):
        conn, path = _make_conn(u, headers)
        h = dict(BROWSER_HEADERS)
        if headers:
            h.update(headers)
        h["Range"] = f"bytes={start}-{end}"
        h["Connection"] = "close"
        conn.request("GET", path, headers=h)
        resp = conn.getresponse()
        if resp.status in (301, 302, 303, 307, 308):
            loc = resp.getheader("Location") or resp.getheader("location")
            try:
                resp.read1(1024)
            except Exception:
                pass
            conn.close()
            if not loc:
                raise IOError(f"HTTP {resp.status} redirect without Location")
            u = urllib.parse.urljoin(u, loc)
            continue
        if resp.status not in (200, 206):
            conn.close()
            raise IOError(f"HTTP {resp.status} {resp.reason}")
        return conn, resp, u
    raise IOError("Too many redirects")


def _parse_content_range(value: str | None):
    m = re.match(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", value or "")
    if not m:
        return None, None, None
    a, b, total = m.group(1), m.group(2), m.group(3)
    return int(a), int(b), (int(total) if total != "*" else None)


def probe_size(url: str, headers: dict | None = None) -> int:
    """Total size in bytes via a 0-0 range request (HEAD often 403 on YouTube CDN)."""
    conn, resp, _ = _open_range(url, 0, 0, headers)
    try:
        cr = resp.getheader("Content-Range")
        _, _, total = _parse_content_range(cr)
        if total:
            return int(total)
        cl = resp.getheader("Content-Length")
        if cl and cl.isdigit():
            return int(cl)
        raise IOError("Could not determine file size")
    finally:
        try:
            resp.read1(1024)
        except Exception:
            pass
        conn.close()


class Segment:
    __slots__ = ("start", "end", "done", "busy", "indeterminate")

    def __init__(self, start: int, end: int):
        self.start = start
        self.end = end
        self.done = False
        self.busy = False
        self.indeterminate = False

    @property
    def length(self) -> int:
        return self.end - self.start + 1

    def to_dict(self):
        return {"start": self.start, "end": self.end, "done": self.done}

    @classmethod
    def from_dict(cls, d):
        s = cls(int(d["start"]), int(d["end"]))
        s.done = bool(d.get("done", False))
        return s


class FilePart:
    def __init__(self, url: str, path: Path, size: int, headers: dict | None = None, segments: list | None = None, completed: bool = False):
        self.url = url
        self.path = Path(path)
        self.size = int(size or 0)
        self.headers = dict(headers or {})
        self.segments: list[Segment] = segments or []
        self.completed = completed
        self.error: str | None = None

    @property
    def part_path(self) -> Path:
        return Path(str(self.path) + ".ytdlpart")

    def done_bytes(self) -> int:
        return sum(s.length for s in self.segments if s.done)

    def reset_segments(self, conns: int, seg_size: int = SEGMENT_SIZE):
        if self.size <= 2 * 1024 * 1024:
            self.segments = [Segment(0, self.size - 1)] if self.size > 0 else []
            return
        n = max(conns * 4, self.size // max(seg_size, 256 * 1024))
        n = max(4, min(MAX_SEGMENTS, int(n)))
        self.segments = []
        base = self.size // n
        rem = self.size % n
        off = 0
        for i in range(n):
            ln = base + (1 if i < rem else 0)
            self.segments.append(Segment(off, off + ln - 1))
            off += ln

    def to_dict(self):
        return {
            "url": self.url, "path": str(self.path), "size": self.size, "headers": self.headers,
            "completed": self.completed, "segments": [s.to_dict() for s in self.segments],
        }

    @classmethod
    def from_dict(cls, d):
        segs = [Segment.from_dict(x) for x in d.get("segments", [])]
        return cls(d["url"], Path(d["path"]), int(d.get("size") or 0), d.get("headers"), segs, bool(d.get("completed")))


class SegmentedDownload:
    """Multi-connection, work-stealing segmented downloader (IDM-style)."""

    def __init__(self, parts: list[FilePart], connections: int = CONNECTIONS, seg_size: int = SEGMENT_SIZE, progress=None):
        self.parts = parts
        self.connections = max(1, int(connections))
        self.seg_size = seg_size
        self._progress = progress
        self._lock = threading.Lock()
        self._cancel = threading.Event()
        self._pause = threading.Event()
        self._error: str | None = None
        self._bytes_total = 0
        self._bytes_done = 0
        self._last_flush = 0.0
        self._active_workers = 0
        self._last_tick = _now()

    # public control
    def cancel(self):
        self._cancel.set()

    def pause(self):
        self._pause.set()

    # setup
    def _prepare(self):
        self._bytes_total = sum(p.size for p in self.parts)
        self._bytes_done = 0
        for part in self.parts:
            if not part.segments:
                part.reset_segments(self.connections, self.seg_size)
            # make sure part file exists with the right size (preallocate, keeps resume data)
            pp = part.part_path
            if not pp.exists():
                fd = os.open(pp, O_RDWR_B | O_CREAT_B, 0o666)
                try:
                    if part.size > 0:
                        os.ftruncate(fd, part.size)
                finally:
                    os.close(fd)
            else:
                try:
                    if os.path.getsize(pp) < part.size:
                        fd = os.open(pp, O_RDWR_B)
                        try:
                            os.ftruncate(fd, part.size)
                        finally:
                            os.close(fd)
                except OSError:
                    pass
            part.error = None
            self._bytes_done += part.done_bytes()

    # worker pool
    def run(self) -> bool:
        self._prepare()
        pending = [p for p in self.parts if not p.completed]
        if not pending:
            return True
        workers = []
        for i in range(min(self.connections, max(1, sum(1 for p in self.parts for s in p.segments if not s.done)))):
            t = threading.Thread(target=self._worker, args=(i,), daemon=True)
            t.start()
            workers.append(t)
        for t in workers:
            t.join()
        if self._error:
            return False
        # verify + finalise each part
        for part in self.parts:
            if part.completed:
                continue
            if not part.segments or not all(s.done for s in part.segments):
                if not self._error:
                    self._error = f"Incomplete download: {part.done_bytes()} of {part.size}"
                return False
            pp = part.part_path
            try:
                actual = os.path.getsize(pp)
            except OSError as e:
                self._error = f"Missing part file: {e}"
                return False
            if actual != part.size:
                self._error = f"Size mismatch for {pp.name}: {actual} != {part.size}"
                return False
            try:
                if part.path.exists():
                    part.path.unlink()
                os.replace(pp, part.path)
            except OSError as e:
                self._error = f"Could not finalize part: {e}"
                return False
            part.completed = True
        return True

    def _worker(self, wid: int):
        while not self._cancel.is_set() and not self._pause.is_set() and not self._error:
            job = self._next_segment()
            if job is None:
                return
            part, seg = job
            try:
                self._download_segment(part, seg)
            except Exception as e:  # noqa: BLE001
                with self._lock:
                    seg.busy = False
                    if not self._error:
                        self._error = str(e)
            self._call_progress(force=True)

    def _next_segment(self):
        with self._lock:
            # prefer the part with fewest remaining bytes
            best = None
            for part in self.parts:
                if part.completed or part.error:
                    continue
                for seg in part.segments:
                    if not seg.done and not seg.busy:
                        best = (part, seg)
                        break
                if best:
                    break
            if best:
                best[1].busy = True
            return best

    def _download_segment(self, part: FilePart, seg: Segment):
        attempt = 0
        while attempt < MAX_RETRIES:
            if self._cancel.is_set() or self._pause.is_set() or self._error:
                with self._lock:
                    seg.busy = False
                return
            try:
                conn, resp, _ = _open_range(part.url, seg.start, seg.end, part.headers)
                try:
                    self._stream(conn, resp, part, seg)
                finally:
                    try:
                        conn.close()
                    except Exception:
                        pass
                with self._lock:
                    seg.done = True
                    seg.busy = False
                return
            except Exception as e:  # noqa: BLE001
                attempt += 1
                if attempt >= MAX_RETRIES:
                    with self._lock:
                        seg.busy = False
                        if not self._error:
                            self._error = f"Segment {seg.start}-{seg.end} failed: {e}"
                    return
                time.sleep(min(8.0, 0.5 * (2 ** (attempt - 1))))

    def _stream(self, conn, resp, part: FilePart, seg: Segment):
        # open the part file in binary append-less random mode
        fd = os.open(part.part_path, O_RDWR_B)
        try:
            os.lseek(fd, seg.start, os.SEEK_SET)
            remaining = seg.length
            got = 0
            pending = bytearray()
            while remaining > 0:
                if self._cancel.is_set() or self._pause.is_set() or self._error:
                    raise IOError("cancelled")
                data = resp.read1(min(CHUNK, remaining))
                if not data:
                    break
                data = data[:remaining]
                pending += data
                remaining -= len(data)
                got += len(data)
                if len(pending) >= FLUSH_EVERY or remaining == 0:
                    os.lseek(fd, seg.start + (seg.length - remaining) - len(pending), os.SEEK_SET)
                    view = memoryview(pending)
                    written = 0
                    while written < len(view):
                        written += os.write(fd, view[written:])
                    pending.clear()
                    self._add_bytes(len(view) if written == len(view) else written)
            if pending:
                os.lseek(fd, seg.start + (seg.length - remaining) - len(pending), os.SEEK_SET)
                view = memoryview(pending)
                written = 0
                while written < len(view):
                    written += os.write(fd, view[written:])
                pending.clear()
                self._add_bytes(written)
            if remaining > 0:
                raise IOError(f"Short read: {remaining} bytes left")
        finally:
            os.close(fd)

    def _add_bytes(self, n: int):
        with self._lock:
            self._bytes_done += n
        self._call_progress()

    def _call_progress(self, force: bool = False):
        now = _now()
        if not force and (now - self._last_flush) < 0.2:
            return
        self._last_flush = now
        if self._progress:
            try:
                self._progress(self._bytes_done, self._bytes_total, self._error)
            except Exception:
                pass

    @property
    def error(self):
        return self._error


# ----------------------------------------------------------------------------
# yt-dlp integration
# ----------------------------------------------------------------------------
def _ensure_yt_dlp():
    try:
        import yt_dlp  # noqa: F401
        return yt_dlp
    except Exception as e:  # noqa: BLE001
        raise RuntimeError("yt-dlp is not installed. Run: pip install -U yt-dlp  (" + str(e) + ")")


def normalize_url(url: str) -> str | None:
    url = (url or "").strip()
    if not url:
        return None
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", url):
        return f"https://www.youtube.com/watch?v={url}"
    if not re.match(r"^https?://", url):
        url = "https://" + url
    u = urllib.parse.urlsplit(url)
    host = (u.hostname or "").lower()
    if host.endswith("youtu.be"):
        vid = u.path.strip("/").split("/")[0]
        if re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
            return f"https://www.youtube.com/watch?v={vid}"
    if "youtube.com" in host or "youtube-nocookie.com" in host:
        if u.path.startswith(("/shorts/", "/embed/", "/live/")):
            vid = u.path.split("/")[2]
            if re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
                return f"https://www.youtube.com/watch?v={vid}"
        q = urllib.parse.parse_qs(u.query)
        vid = (q.get("v") or [""])[0]
        if re.fullmatch(r"[A-Za-z0-9_-]{11}", vid):
            return f"https://www.youtube.com/watch?v={vid}"
    return None


def video_id_from_url(url: str) -> str | None:
    norm = normalize_url(url)
    if not norm:
        return None
    return urllib.parse.parse_qs(urllib.parse.urlsplit(norm).query).get("v", [None])[0]


_INFO_CACHE: dict[str, dict] = {}


def _pick_audio(fmts: list) -> dict | None:
    cands = [f for f in fmts if f.get("acodec") not in (None, "none") and f.get("vcodec") in (None, "none") and (f.get("ext") == "m4a" or f.get("acodec", "").startswith("mp4"))]
    if not cands:
        cands = [f for f in fmts if f.get("acodec") not in (None, "none") and f.get("vcodec") in (None, "none")]
    cands = [f for f in cands if "drc" not in str(f.get("format_note", "")).lower()]
    if not cands:
        return None
    cands.sort(key=lambda f: (f.get("abr") or f.get("tbr") or 0, f.get("filesize") or 0), reverse=True)
    return cands[0]


def _pick_video_for_height(fmts: list, height: int, prefer_vp9: bool = False) -> dict | None:
    cands = [f for f in fmts if f.get("vcodec") not in (None, "none") and f.get("acodec") in (None, "none") and int(f.get("height") or 0) == int(height)]
    if not cands:
        return None
    if not prefer_vp9:
        cands.sort(key=lambda f: (0 if str(f.get("vcodec", "")).startswith("avc") else 1, 0 if f.get("ext") == "mp4" else 1, f.get("filesize") or f.get("filesize_approx") or 0), reverse=True)
    else:
        cands.sort(key=lambda f: (0 if str(f.get("vcodec", "")).startswith("vp9") else 1, 0 if f.get("ext") == "webm" else 1, f.get("filesize") or f.get("filesize_approx") or 0), reverse=True)
    return cands[0]


def _pick_progressive_for_height(fmts: list, height: int) -> dict | None:
    cands = [f for f in fmts if f.get("acodec") not in (None, "none") and f.get("vcodec") not in (None, "none") and int(f.get("height") or 0) <= int(height) and f.get("url", "").startswith("http")]
    if not cands:
        return None
    cands.sort(key=lambda f: (int(f.get("height") or 0), 0 if f.get("ext") == "mp4" else 1), reverse=True)
    return cands[0]


def _extract_raw(url: str) -> dict:
    yt_dlp = _ensure_yt_dlp()
    last = None
    for client in (["default"], ["web_embedded"], ["android_vr"], ["tv_simply"]):
        opts = {
            "quiet": True, "no_warnings": True, "skip_download": True,
            "noplaylist": True, "nocheckcertificate": True, "socket_timeout": 30,
            "extractor_args": {"youtube": {"player_client": client}},
            "js_runtimes": {"node": {}},
            "remote_components": ["ejs:github"],
        }
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(url, download=False)
            if info and info.get("formats"):
                return info
        except Exception as e:  # noqa: BLE001
            last = e
            continue
    raise RuntimeError(f"Could not extract video info: {str(last)[:300]}")


def resolve_info(url: str, force: bool = False) -> dict:
    norm = normalize_url(url)
    if not norm:
        raise ValueError("Not a valid YouTube link")
    vid = video_id_from_url(norm) or norm
    cached = _INFO_CACHE.get(vid)
    if cached and not force and time.time() - cached.get("ts", 0) < 15 * 60:
        return cached
    raw = _extract_raw(norm)
    fmts = raw.get("formats") or []
    prog: dict[int, dict] = {}
    heights: set[int] = set()
    sizes: dict[str, int] = {}
    for f in fmts:
        vc = f.get("vcodec")
        ac = f.get("acodec")
        h = int(f.get("height") or 0)
        if vc not in (None, "none") and ac in (None, "none") and h > 0 and f.get("url"):
            heights.add(h)
        if vc not in (None, "none") and ac not in (None, "none") and h > 0 and f.get("url"):
            if f.get("ext") == "mp4" or h not in prog:
                prog[h] = f
    for h in list(heights):
        p = prog.get(h)
        if p:
            sizes[str(h)] = int(p.get("filesize") or p.get("filesize_approx") or 0)
    audio = []
    a = _pick_audio(fmts)
    if a:
        audio.append({"abr": a.get("abr") or a.get("tbr") or 128, "filesize": a.get("filesize") or a.get("filesize_approx") or 0, "ext": a.get("ext")})
    info = {
        "id": raw.get("id") or vid,
        "title": raw.get("title") or vid,
        "uploader": raw.get("uploader") or raw.get("channel") or "",
        "duration": raw.get("duration") or 0,
        "view_count": raw.get("view_count") or 0,
        "thumbnail": raw.get("thumbnail") or "",
        "heights": sorted(heights, reverse=True),
        "sizes": sizes,
        "progressive": sorted(prog.keys(), reverse=True),
        "audio": audio,
        "ts": time.time(),
        "url": norm,
        "webpage_url": norm,
    }
    _INFO_CACHE[vid] = info
    # cache to disk (best effort)
    try:
        import json
        (CACHE_DIR / f"{vid}.json").write_text(json.dumps(info), encoding="utf-8")
    except Exception:
        pass
    return info


def build_plan(url: str, height: int | None, audio_only: bool = False, prefer_vp9: bool = False) -> dict:
    norm = normalize_url(url) or url
    raw = _extract_raw(norm)
    fmts = raw.get("formats") or []
    if audio_only:
        a = _pick_audio(fmts)
        if not a:
            raise RuntimeError("No audio-only stream found")
        return {"kind": "audio", "audio": a, "info": raw}
    vid_height = int(height or 0)
    ff = ffmpeg_path()
    if ff and vid_height:
        v = _pick_video_for_height(fmts, vid_height, prefer_vp9)
        a = _pick_audio(fmts)
        if v and a:
            return {"kind": "merge", "video": v, "audio": a, "info": raw}
    p = _pick_progressive_for_height(fmts, vid_height or 720)
    if p:
        return {"kind": "progressive", "video": p, "audio": None, "info": raw}
    # fallback: merge even without ffmpeg -> error handled later
    v = _pick_video_for_height(fmts, vid_height, prefer_vp9)
    a = _pick_audio(fmts)
    if v and a:
        return {"kind": "merge", "video": v, "audio": a, "info": raw}
    raise RuntimeError("No downloadable stream found for that quality")


# ----------------------------------------------------------------------------
# Job manager (runs inside this Streamlit process)
# ----------------------------------------------------------------------------
ACTIVE = ("queued", "extracting", "downloading", "merging")
SETTINGS_FILE = DATA_DIR / "settings.json"
JOBS_FILE = DATA_DIR / "jobs.json"


def _load_settings() -> dict:
    import json
    defaults = {
        "download_dir": DEFAULT_DOWNLOAD_DIR,
        "connections": CONNECTIONS,
        "segment_size_mb": 2,
        "prefer_vp9": False,
    }
    try:
        if SETTINGS_FILE.exists():
            defaults.update(json.loads(SETTINGS_FILE.read_text(encoding="utf-8")))
    except Exception:
        pass
    return defaults


def _save_settings(s: dict):
    import json
    try:
        SETTINGS_FILE.write_text(json.dumps(s, indent=1), encoding="utf-8")
    except Exception:
        pass


class Job:
    def __init__(self, url: str, height=None, kind="video", audio_abr=None, title=None, thumbnail=None, video_id=None, duration=0):
        self.id = uuid.uuid4().hex[:10]
        self.url = normalize_url(url) or url
        self.video_id = video_id
        self.title = title or (video_id or "Video")
        self.thumbnail = thumbnail or ""
        self.duration = duration or 0
        self.height = height
        self.kind = kind  # video | audio
        self.audio_abr = audio_abr
        self.status = "queued"
        self.error = None
        self.filename = None
        self.filepath = None
        self.size = 0
        self.done = 0
        self.progress = 0.0
        self.speed = 0.0
        self.eta = None
        self.segments_total = 0
        self.segments_done = 0
        self.connections = 0
        self.phase = "Queued"
        self.created = _now()
        self.started = None
        self.finished = None
        self.label = ("Audio " + str(audio_abr) + "kbps") if kind == "audio" else (f"{height}p" if height else "Best")
        self.parts: list[dict] = []  # serialized FilePart dicts (for resume)
        self._dl: SegmentedDownload | None = None
        self._file_parts: list[FilePart] = []
        self._samples = deque()
        self._cancel_evt = threading.Event()
        self._lock = threading.Lock()

    # runtime refresh
    def _refresh(self):
        dl = self._dl
        if not dl:
            return
        now = _now()
        done = dl._bytes_done
        total = max(dl._bytes_total, 1)
        with self._lock:
            self.done = min(done, total)
            self.size = total
            self.progress = max(0.0, min(1.0, self.done / total))
            self._samples.append((now, self.done))
            while self._samples and now - self._samples[0][0] > 3.0:
                self._samples.popleft()
            if len(self._samples) >= 2:
                dt = self._samples[-1][0] - self._samples[0][0]
                db = self._samples[-1][1] - self._samples[0][1]
                self.speed = (db / dt) if dt > 0 else 0.0
            else:
                self.speed = 0.0
            if self.speed > 1:
                self.eta = int((total - self.done) / self.speed)
            else:
                self.eta = None
            self.segments_done = sum(1 for p in dl.parts for s in p.segments if s.done)
            self.segments_total = sum(len(p.segments) for p in dl.parts)
            if dl.parts:
                self.parts = [p.to_dict() for p in dl.parts]

    def cancel(self):
        self._cancel_evt.set()
        if self._dl:
            self._dl.cancel()

    def to_public(self) -> dict:
        self._refresh()
        return {
            "id": self.id, "url": self.url, "video_id": self.video_id, "title": self.title, "thumbnail": self.thumbnail,
            "duration": self.duration, "height": self.height, "kind": self.kind, "audio_abr": self.audio_abr,
            "status": self.status, "error": self.error, "filename": self.filename, "filepath": self.filepath,
            "size": self.size, "done": self.done, "progress": round(self.progress, 4), "speed": round(self.speed, 1),
            "eta": self.eta, "segments_total": self.segments_total, "segments_done": self.segments_done,
            "connections": self.connections, "phase": self.phase, "created": self.created, "started": self.started,
            "finished": self.finished, "label": self.label,
        }

    def to_state(self) -> dict:
        d = self.to_public()
        d["parts"] = self.parts
        return d

    @classmethod
    def from_state(cls, d: dict) -> "Job":
        j = cls(d.get("url", ""), height=d.get("height"), kind=d.get("kind", "video"), audio_abr=d.get("audio_abr"),
                title=d.get("title"), thumbnail=d.get("thumbnail"), video_id=d.get("video_id"), duration=d.get("duration", 0))
        j.id = d.get("id", j.id)
        for k in ("status", "error", "filename", "filepath", "size", "done", "progress", "phase", "created", "label", "parts"):
            if k in d:
                setattr(j, k, d[k])
        if j.status in ACTIVE:
            j.status = "cancelled"
            j.error = j.error or "Interrupted (session restarted) - press Resume"
        return j


class Manager:
    def __init__(self):
        self._jobs: dict[str, Job] = {}
        self._threads: dict[str, threading.Thread] = {}
        self._lock = threading.RLock()
        self._load()

    def _load(self):
        import json
        try:
            if JOBS_FILE.exists():
                data = json.loads(JOBS_FILE.read_text(encoding="utf-8"))
                for d in data.get("jobs", []):
                    j = Job.from_state(d)
                    self._jobs[j.id] = j
        except Exception:
            pass

    def save(self):
        import json
        try:
            with self._lock:
                data = {"jobs": [j.to_state() for j in self._jobs.values()]}
            tmp = JOBS_FILE.with_suffix(".tmp")
            tmp.write_text(json.dumps(data), encoding="utf-8")
            os.replace(tmp, JOBS_FILE)
        except Exception:
            pass

    def list_jobs(self) -> list[dict]:
        with self._lock:
            jobs = list(self._jobs.values())
        jobs.sort(key=lambda j: j.created, reverse=True)
        return [j.to_public() for j in jobs]

    def get(self, job_id: str) -> dict | None:
        with self._lock:
            j = self._jobs.get(job_id)
        return j.to_public() if j else None

    def submit(self, url: str, height=None, kind="video", audio_abr=None, title=None, thumbnail=None, video_id=None, duration=0) -> dict:
        job = Job(url, height=height, kind=kind, audio_abr=audio_abr, title=title, thumbnail=thumbnail, video_id=video_id, duration=duration)
        with self._lock:
            self._jobs[job.id] = job
            self.save()
        self._start(job)
        return job.to_public()

    def _start(self, job: Job):
        t = threading.Thread(target=self._run, args=(job.id,), daemon=True)
        with self._lock:
            self._threads[job.id] = t
        t.start()

    def _parts_from_plan(self, job: Job, plan: dict) -> list[FilePart]:
        import hashlib
        parts: list[FilePart] = []
        settings = _load_settings()
        conns = int(settings.get("connections", CONNECTIONS))
        # Use yt-dlp's own http_headers (incl. cookies/user-agent) so YouTube treats
        # our range requests as part of the same extraction session.
        base_headers = {"Referer": "https://www.youtube.com/"}
        items = []
        if plan["kind"] in ("merge", "progressive"):
            items.append((plan["video"], ".mp4" if plan["video"].get("ext") != "webm" else ".webm"))
        if plan["kind"] in ("merge", "audio"):
            a = plan.get("audio")
            if a:
                items.append((a, ".m4a" if a.get("ext") == "m4a" else "." + str(a.get("ext") or "m4a")))
        for fmt, ext in items:
            url = fmt.get("url")
            if not url:
                continue
            headers = dict(base_headers)
            if fmt.get("http_headers"):
                headers.update(fmt["http_headers"])
            key = hashlib.sha1((url.split("&")[0] + job.id).encode()).hexdigest()[:10]
            # stable key: use job id + format id so resume finds same temp file
            key = hashlib.sha1(f"{job.id}:{fmt.get('format_id')}".encode()).hexdigest()[:10]
            path = TMP_DIR / (key + ext)
            size = int(fmt.get("filesize") or fmt.get("filesize_approx") or 0)
            if size <= 0:
                try:
                    size = probe_size(url, headers)
                except Exception as e:  # noqa: BLE001
                    raise RuntimeError(f"Could not get stream size: {e}")
            parts.append(FilePart(url, path, size, headers))
        return parts

    def _run(self, job_id: str, resume: bool = False):
        settings = _load_settings()
        out_dir = Path(settings.get("download_dir") or DEFAULT_DOWNLOAD_DIR)
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            out_dir = Path(DEFAULT_DOWNLOAD_DIR)
            out_dir.mkdir(parents=True, exist_ok=True)
        with self._lock:
            job = self._jobs.get(job_id)
        if not job:
            return
        try:
            job.started = _now()
            job.error = None
            job.filepath = None
            job.status = "extracting"
            job.phase = "Fetching formats"
            self.save()

            info = None
            try:
                info = resolve_info(job.url, force=True)
            except Exception:
                pass
            plan = build_plan(job.url, job.height, job.kind == "audio", bool(settings.get("prefer_vp9")))
            if info:
                job.title = job.title if job.title and job.title != "Video" else info.get("title", job.title)
                job.thumbnail = job.thumbnail or info.get("thumbnail", "")
                job.duration = job.duration or info.get("duration", 0)

            can_resume = bool(resume and job.parts and any(p.get("segments") for p in job.parts))
            if can_resume:
                parts = [FilePart.from_dict(p) for p in job.parts]
                # url/exists check happens during download attempt
            else:
                parts = self._parts_from_plan(job, plan)

            job.parts = [p.to_dict() for p in parts]
            job._file_parts = parts
            job.connections = int(settings.get("connections", CONNECTIONS))
            job.status = "downloading"
            job.phase = "Downloading"
            job._samples.clear()
            job._cancel_evt.clear()
            self.save()

            dl = SegmentedDownload(parts, connections=int(settings.get("connections", CONNECTIONS)), seg_size=int(settings.get("segment_size_mb", 2)) * 1024 * 1024)
            job._dl = dl
            ok = dl.run()
            job._refresh()
            if job._cancel_evt.is_set() or (dl.error and "cancelled" in str(dl.error).lower()):
                job.status = "cancelled"
                job.phase = "Cancelled - press Resume to continue"
                job.speed = 0.0
                job.error = None
                self.save()
                return
            if not ok:
                # Cloud / some networks block our parallel Range requests (403).
                # Fallback to yt-dlp's native downloader which handles cookies,
                # player JS and anti-bot better. Slower but more reliable.
                job.phase = "Fallback to yt-dlp downloader"
                self.save()
                self._ytdlp_download_parts(job, parts)
                # after fallback, verify sizes
                for p in parts:
                    if not p.path.exists() or os.path.getsize(p.path) < 1024:
                        raise RuntimeError(f"yt-dlp fallback failed for {p.path.name}")
                    p.completed = True
            job._refresh()
            if job._cancel_evt.is_set() or (dl.error and "cancelled" in str(dl.error).lower()):
                job.status = "cancelled"
                job.phase = "Cancelled - press Resume to continue"
                job.speed = 0.0
                job.error = None
                self.save()
                return

            job.size = sum(p.size for p in parts)
            job.done = job.size
            job.progress = 1.0

            # finalise
            job.status = "merging"
            job.phase = "Merging audio + video"
            self.save()
            out = self._finalise(job, parts, plan, out_dir, settings)
            job.filename = out.name
            job.filepath = str(out)
            job.size = out.stat().st_size
            job.done = job.size
            job.status = "done"
            job.phase = "Completed"
            job.speed = 0.0
            job.eta = 0
            job.finished = _now()
            job._dl = None
            job.parts = []
            # cleanup temp
            for p in parts:
                for f in (p.path, p.part_path):
                    try:
                        if f.exists():
                            f.unlink()
                    except OSError:
                        pass
            self.save()
        except Exception as e:  # noqa: BLE001
            with self._lock:
                job = self._jobs.get(job_id)
                if job:
                    job.status = "error"
                    job.error = str(e)[:400]
                    job.phase = "Failed"
                    job.speed = 0.0
                    job._dl = None
            self.save()

    def _ytdlp_download_parts(self, job: Job, parts: list[FilePart]):
        """Fallback downloader using yt-dlp's own networking (better against YouTube blocks)."""
        import yt_dlp

        def _progress_hook(d):
            if d.get("status") == "downloading":
                try:
                    downloaded = d.get("downloaded_bytes") or 0
                    total = d.get("total_bytes") or d.get("total_bytes_estimate") or 1
                    job.done = min(downloaded, total)
                    job.size = total
                    job.progress = min(1.0, max(0.0, downloaded / total))
                    speed = d.get("speed") or 0
                    job.speed = speed if speed else 0.0
                    eta = d.get("eta")
                    job.eta = int(eta) if eta else None
                    job.phase = f"yt-dlp fallback · {human_size(downloaded)} / {human_size(total)}"
                    self.save()
                except Exception:
                    pass

        for part in parts:
            if part.completed and part.path.exists() and os.path.getsize(part.path) == part.size:
                continue
            outtmpl = str(part.path) + ".ytdlfallback"
            ydl_opts = {
                "outtmpl": outtmpl,
                "quiet": True,
                "no_warnings": True,
                "noplaylist": True,
                "nocheckcertificate": True,
                "socket_timeout": 60,
                "progress_hooks": [_progress_hook],
                "retries": 10,
                "fragment_retries": 10,
                "continuedl": True,
                "noprogress": True,
            }
            # If we know the format id and the video id, prefer that; otherwise pass the direct url.
            url_to_dl = part.url
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    ydl.download([url_to_dl])
            except Exception as e:  # noqa: BLE001
                # Try one more time without continue
                ydl_opts["continuedl"] = False
                try:
                    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                        ydl.download([url_to_dl])
                except Exception:
                    raise RuntimeError(f"yt-dlp fallback failed: {e}")
            fallback = Path(outtmpl)
            if fallback.exists():
                if part.path.exists():
                    part.path.unlink()
                os.replace(fallback, part.path)
            if part.part_path.exists():
                try:
                    part.part_path.unlink()
                except OSError:
                    pass
            try:
                part.size = os.path.getsize(part.path)
            except OSError:
                pass


        if not p.exists():
            return p
        for i in range(1, 200):
            q = out_dir / f"{base} ({i}).{ext}"
            if not q.exists():
                return q
        return out_dir / f"{base} ({uuid.uuid4().hex[:4]}).{ext}"

    def _finalise(self, job: Job, parts: list[FilePart], plan: dict, out_dir: Path, settings: dict) -> Path:
        base = sanitize_filename(job.title or job.video_id or "video")
        # determine destination name and move parts into a fresh temp folder for merge
        if plan["kind"] == "audio":
            apath = parts[-1].path
            ext = apath.suffix.lstrip(".") or "m4a"
            dst = self._unique_path(out_dir, base, ext)
            return self._move_into_place(apath, dst)
        if plan["kind"] == "progressive" or len(parts) == 1:
            vpath = parts[0].path
            ext = "mp4" if (vpath.suffix == ".mp4" or str(plan.get("video", {}).get("ext", "")) == "mp4") else vpath.suffix.lstrip(".") or "mp4"
            dst = self._unique_path(out_dir, base, ext)
            return self._move_into_place(vpath, dst)

        vpath, apath = parts[0].path, parts[1].path
        ff = ffmpeg_path() if settings.get("use_ffmpeg", True) is not False else None
        if not ff:
            raise RuntimeError("FFmpeg is required to merge video + audio for this quality. Install ffmpeg (or put ffmpeg.exe next to this file) and try again - or pick 720p / lower without FFmpeg.")
        vcodec = str(plan.get("video", {}).get("vcodec") or "")
        ext = "mp4" if (vpath.suffix == ".mp4" or plan.get("video", {}).get("ext") == "mp4") else "mkv"
        dst = self._unique_path(out_dir, base, ext)

        merged_dir = TMP_DIR / f"merged-{job.id}"
        try:
            merged_dir.mkdir(parents=True, exist_ok=True)
        except OSError:
            merged_dir = Path(tempfile.mkdtemp(prefix="ytdl-merge-"))
        tmp_out = merged_dir / f"merged.{'mp4' if ext == 'mp4' else 'mkv'}"
        cmd = [ff, "-y", "-nostdin", "-hide_banner", "-loglevel", "error", "-i", str(vpath), "-i", str(apath), "-map", "0:v:0", "-map", "1:a:0", "-c", "copy"]
        if ext == "mp4":
            if vcodec.startswith("avc"):
                cmd += ["-movflags", "+faststart", "-tag:v", "avc1"]
            else:
                cmd += ["-movflags", "+faststart"]
        cmd += [str(tmp_out)]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
        if proc.returncode == 0 and tmp_out.is_file() and tmp_out.stat().st_size > 0:
            result = self._move_into_place(tmp_out, dst)
            try:
                shutil.rmtree(merged_dir, ignore_errors=True)
            except Exception:
                pass
            return result
        err1 = (proc.stderr or "").strip()[:300]
        # mkv fallback
        tmp_out2 = merged_dir / "merged.mkv"
        cmd2 = [ff, "-y", "-nostdin", "-hide_banner", "-loglevel", "error", "-i", str(vpath), "-i", str(apath), "-map", "0:v:0", "-map", "1:a:0", "-c", "copy", str(tmp_out2)]
        proc2 = subprocess.run(cmd2, capture_output=True, text=True, timeout=1800)
        if proc2.returncode == 0 and tmp_out2.is_file() and tmp_out2.stat().st_size > 0:
            dst2 = self._unique_path(out_dir, base, "mkv")
            result = self._move_into_place(tmp_out2, dst2)
            try:
                shutil.rmtree(merged_dir, ignore_errors=True)
            except Exception:
                pass
            return result
        raise RuntimeError(f"ffmpeg merge failed (exit {proc.returncode}): {err1 or (proc2.stderr or '')[:300]}")

    def _move_into_place(self, src: Path, dst: Path) -> Path:
        try:
            dst.parent.mkdir(parents=True, exist_ok=True)
        except OSError:
            pass
        try:
            os.replace(src, dst)
            return dst
        except OSError:
            shutil.move(str(src), str(dst))
            return dst

    def cancel(self, job_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
        if job:
            job.cancel()

    def resume(self, job_id: str):
        with self._lock:
            job = self._jobs.get(job_id)
        if not job:
            return
        if job.status in ACTIVE:
            return
        if job._file_parts and not job.parts:
            job.parts = [p.to_dict() for p in job._file_parts]
        job.status = "queued"
        job.error = None
        job.phase = "Queued (resume)"
        self._start_resume(job)

    def _start_resume(self, job: Job):
        t = threading.Thread(target=self._run, kwargs={"job_id": job.id, "resume": True}, daemon=True)
        with self._lock:
            self._threads[job.id] = t
        t.start()

    def remove(self, job_id: str):
        with self._lock:
            job = self._jobs.pop(job_id, None)
        if job and job.status in ACTIVE:
            job.cancel()
        self.save()

    def clear_finished(self):
        with self._lock:
            for k in [k for k, j in self._jobs.items() if j.status not in ACTIVE]:
                self._jobs.pop(k, None)
        self.save()


@st.cache_resource
def get_manager() -> Manager:
    return Manager()


# ----------------------------------------------------------------------------
# UI helpers
# ----------------------------------------------------------------------------
def _esc(s) -> str:
    return str(s if s is not None else "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


def _fmt_eta(s) -> str:
    try:
        s = int(s)
    except Exception:
        return ""
    if s < 60:
        return f"{s}s left"
    m, r = divmod(s, 60)
    if m < 60:
        return f"{m}m {r}s left"
    return f"{m // 60}h {m % 60}m left"


def _job_is_active(j: dict) -> bool:
    return j.get("status") in ACTIVE


CSS = """
<style>
  :root { --red: #e62117; --ink: #0f0f0f; --muted: #606060; --bg: #f6f7f9; }
  .stApp { background: var(--bg); }
  .block-container { padding-top: 1.1rem; padding-bottom: 2rem; max-width: 1180px; }
  header[data-testid="stHeader"] { background: transparent; }
  .hero { display:flex; align-items:center; gap:14px; padding: 14px 18px; background:#fff; border-radius:16px; box-shadow:0 1px 2px rgba(0,0,0,.05); margin-bottom:14px; }
  .hero .brand { width:42px; height:42px; border-radius:12px; background:var(--red); color:#fff; display:flex; align-items:center; justify-content:center; font-size:22px; }
  .hero .name { font-size:20px; font-weight:800; color:var(--ink); line-height:1.15; }
  .hero .tag { color:var(--muted); font-size:13px; }
  .hero .status { margin-left:auto; display:flex; gap:8px; align-items:center; flex-wrap:wrap; justify-content:flex-end; }
  .chip { display:inline-flex; align-items:center; gap:6px; padding:4px 10px; border-radius:999px; background:#f1f2f4; color:#3a3a3a; font-size:12px; font-weight:600; white-space:nowrap; }
  .chip.ok { background:#e7f5ec; color:#1a7f37; }
  .chip.off { background:#fdeceb; color:#c81b12; }
  .chip .dot { width:7px; height:7px; border-radius:50%; background:currentColor; }
  .card { background:#fff; border-radius:16px; padding:16px 18px; box-shadow:0 1px 2px rgba(0,0,0,.05); margin-bottom:14px; }
  .vid { display:flex; gap:14px; align-items:flex-start; }
  .vid img { width:176px; height:99px; border-radius:10px; object-fit:cover; background:#000; flex:0 0 auto; }
  .vid .t { font-size:16px; font-weight:700; color:var(--ink); line-height:1.3; }
  .vid .m { color:var(--muted); font-size:13px; margin-top:4px; }
  .job { display:flex; gap:12px; background:#fff; border-radius:14px; padding:12px; margin-bottom:10px; box-shadow:0 1px 2px rgba(0,0,0,.05); align-items:flex-start; }
  .job img { width:118px; height:66px; border-radius:9px; object-fit:cover; background:#000; flex:0 0 auto; }
  .job .imgph { width:118px; height:66px; border-radius:9px; background:#eceff3; flex:0 0 auto; }
  .job .body { flex:1; min-width:0; }
  .job .title { font-weight:700; font-size:14px; color:var(--ink); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
  .job .sub { color:var(--muted); font-size:12px; margin-top:2px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
  .job .err { color:#c81b12; font-size:12px; margin-top:4px; word-break:break-word; }
  .pill { display:inline-block; padding:1px 8px; border-radius:999px; background:#f1f2f4; color:#444; font-size:11px; font-weight:700; }
  .pill.done { background:#e7f5ec; color:#1a7f37; } .pill.error { background:#fdeceb; color:#c81b12; }
  .pill.downloading, .pill.merging, .pill.extracting, .pill.queued { background:#fff1f0; color:#c81b12; }
  .hint { color:var(--muted); font-size:12.5px; }
  .k { font-size:15px; font-weight:700; }
  .small { font-size:11.5px; color:var(--muted); }
  div.stButton > button { border-radius:10px; font-weight:600; }
  div[data-testid="stForm"] { border:0; padding:0; }
</style>
"""


def _hero():
    ff = ffmpeg_path()
    st.markdown(
        f"""
<div class="hero">
  <div class="brand">⬇</div>
  <div>
    <div class="name">YouTube Downloader</div>
    <div class="tag">IDM-style multi-connection engine · pick a resolution, download starts instantly</div>
  </div>
  <div class="status">
    <span class="chip ok"><span class="dot"></span>Engine ready</span>
    <span class="chip {'ok' if ff else 'off'}"><span class="dot"></span>{'FFmpeg ready · up to 4K' if ff else 'FFmpeg missing · 720p max'}</span>
  </div>
</div>
""",
        unsafe_allow_html=True,
    )


def _init_state():
    ss = st.session_state
    ss.setdefault("url", "")
    ss.setdefault("info", None)
    ss.setdefault("info_err", None)
    ss.setdefault("last_submit", 0.0)


def _lookup(url: str):
    ss = st.session_state
    norm = normalize_url(url)
    if not norm:
        ss.info_err = "Please paste a valid YouTube link (or an 11-character video id)."
        ss.info = None
        return
    with st.spinner("Fetching video info…"):
        try:
            info = resolve_info(norm)
        except Exception as e:  # noqa: BLE001
            ss.info_err = str(e)[:400]
            ss.info = None
            return
    ss.info = info
    ss.info_err = None
    # NOTE: we must NOT assign ss.url = norm here, because the text_input widget
    # with key="url" already exists; assigning to it raises
    # StreamlitWidgetAlreadyInstantiatedError. The canonical url is kept in ss.info.
    # (ss.url = norm)


def _video_card(info: dict):
    dur = _human_duration(info.get("duration"))
    views = info.get("view_count") or 0
    v = f" · {views:,} views" if views else ""
    up = f"{info.get('uploader')} · " if info.get("uploader") else ""
    th = info.get("thumbnail") or ""
    img = f'<img src="{_esc(th)}" referrerpolicy="no-referrer" onerror="this.style.display=\'none\'">' if th else ""
    st.markdown(
        f"""
<div class="card">
  <div class="vid">
    {img}
    <div>
      <div class="t">{_esc(info.get('title') or 'Untitled')}</div>
      <div class="m">{_esc(up)}{dur}{v}</div>
      <div class="m">Video id: <code>{_esc(info.get('id') or '')}</code> · {len(info.get('heights') or [])} video qualities</div>
    </div>
  </div>
</div>
""",
        unsafe_allow_html=True,
    )


def _start_download(kind: str, height=None, audio_abr=None):
    ss = st.session_state
    now = time.time()
    if now - ss.last_submit < 0.8:
        return
    ss.last_submit = now
    info = ss.info or {}
    url = info.get("webpage_url") or ss.url
    if not url:
        ss.info_err = "Paste a YouTube link first."
        return
    get_manager().submit(url=url, height=int(height) if (kind == "video" and height) else None, kind=kind,
                         audio_abr=float(audio_abr) if (kind == "audio" and audio_abr) else None,
                         title=info.get("title"), video_id=info.get("id"), thumbnail=info.get("thumbnail"), duration=info.get("duration") or 0)
    st.toast("Download started · " + ("audio" if kind == "audio" else f"{height}p"))


def _render_jobs(jobs: list[dict]):
    if not jobs:
        st.markdown('<div class="hint">No downloads yet — paste a YouTube link above and pick a resolution.</div>', unsafe_allow_html=True)
        return
    for j in jobs:
        active = _job_is_active(j)
        pct = int(round((j.get("progress") or 0) * 100))
        th = j.get("thumbnail") or ""
        img = f'<img src="{_esc(th)}" referrerpolicy="no-referrer" onerror="this.style.display=\'none\'">' if th else '<div class="imgph"></div>'
        if j["status"] == "downloading":
            sub = f"{human_size(j['done'])} / {human_size(j['size'])} · {human_speed(j['speed'])}{' · ' + _fmt_eta(j.get('eta')) if j.get('eta') else ''} · {j.get('connections', 0)} conns · {j.get('segments_done', 0)}/{j.get('segments_total', 0)} parts"
        elif j["status"] == "done":
            sub = f"{human_size(j['size'])} · {_esc(j.get('filename') or '')}"
        elif j["status"] == "merging":
            sub = j.get("phase") or "Merging…"
        else:
            sub = human_size(j.get("size") or 0) + (f" · {j.get('phase')}" if j.get("phase") else "")
        err = f'<div class="err">{_esc(j["error"])}</div>' if j.get("status") == "error" and j.get("error") else ""
        cols = st.columns([9.2, 1.5, 1.2, 1.1], vertical_alignment="center", gap="small")
        with cols[0]:
            st.markdown(
                f'<div class="job" style="margin-bottom:0">' + img + f"""
                <div class="body">
                  <div class="title">{_esc(j.get('title') or j.get('video_id') or 'Video')}</div>
                  <div class="sub"><span class="pill {j['status']}">{_esc(j.get('label') or '')} · {j['status'].capitalize()}</span> {sub}</div>
                  {err}
                </div></div>""",
                unsafe_allow_html=True,
            )
            bar = 1.0 if j["status"] == "done" else min(1.0, max(0.0, float(j.get("progress") or 0)))
            st.progress(bar, text=f"{int(bar * 100)}%")
        with cols[1]:
            if j["status"] == "done" and j.get("filepath") and os.path.isfile(j["filepath"]):
                with open(j["filepath"], "rb") as fh:
                    data = fh.read()
                st.download_button("Save file", data, file_name=j.get("filename") or "video.mp4", mime="application/octet-stream", key=f"dl_{j['id']}", use_container_width=True)
        with cols[2]:
            if active:
                if st.button("Cancel", key=f"c_{j['id']}", use_container_width=True):
                    get_manager().cancel(j["id"])
                    st.rerun()
            elif j["status"] in ("cancelled", "error"):
                if st.button("Resume", key=f"r_{j['id']}", use_container_width=True):
                    get_manager().resume(j["id"])
                    st.rerun()
        with cols[3]:
            if not active and st.button("Remove", key=f"x_{j['id']}", use_container_width=True):
                get_manager().remove(j["id"])
                st.rerun()


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    _init_state()
    ss = st.session_state
    st.markdown(CSS, unsafe_allow_html=True)
    _hero()

    # URL form
    with st.form("url_form", clear_on_submit=False, border=False):
        c1, c2 = st.columns([6.4, 1.2], vertical_alignment="bottom")
        with c1:
            url = st.text_input("YouTube link", key="url", label_visibility="collapsed", placeholder="Paste a YouTube link…  https://www.youtube.com/watch?v=…")
        with c2:
            go = st.form_submit_button("Get video", use_container_width=True, type="primary")
    if go and url and url.strip():
        _lookup(url)
    if ss.info_err:
        st.error(ss.info_err, icon="⚠️")

    info = ss.info
    if info:
        _video_card(info)
        heights = sorted(info.get("heights") or [], reverse=True)
        sizes = info.get("sizes") or {}
        QUALITY = {2160: "4K", 1440: "2K", 1080: "Full HD", 720: "HD", 480: "SD", 360: "SD"}
        labels = []
        for h in heights:
            q = QUALITY.get(int(h), "")
            sz = sizes.get(str(h)) or 0
            labels.append(f"{h}p" + (f" · {q}" if q else "") + (f" · {human_size(sz)}" if sz else ""))
        audio = info.get("audio") or []
        if not heights:
            st.warning("No downloadable video streams were found for this video.")
        else:
            ff = ffmpeg_path()
            default_idx = 0
            if not ff:
                for i, h in enumerate(heights):
                    if h <= 720:
                        default_idx = i
                        break
            cc = st.columns([3.2, 1.6, 1.3], vertical_alignment="bottom")
            with cc[0]:
                pick = st.selectbox("Quality", range(len(heights)), index=default_idx, format_func=lambda i: labels[i], key="pick")
            with cc[1]:
                a_labels = ["Audio only (M4A)"] + [f"Audio · {int(a['abr'])}kbps" for a in audio[:3]]
                a_pick = st.selectbox("Audio", range(len(a_labels)), format_func=lambda i: a_labels[i], key="apick")
            with cc[2]:
                if st.button("Download  ⬇", use_container_width=True, type="primary", key="go_dl"):
                    if a_pick and a_pick > 0:
                        _start_download("audio", audio_abr=audio[a_pick - 1]["abr"])
                    else:
                        _start_download("video", height=heights[pick])
                    st.rerun()
            st.markdown(
                '<div class="hint" style="margin-top:8px">Merging video + audio needs FFmpeg. '
                + ('FFmpeg is ready — up to 4K.' if ff else 'FFmpeg was not found, so pick 720p or lower (single file with sound) or install ffmpeg for 1080p/4K.')
                + "</div>", unsafe_allow_html=True)

    # Sidebar settings
    with st.sidebar:
        st.markdown("### Settings")
        s = _load_settings()
        ddir = st.text_input("Download folder", value=s.get("download_dir") or DEFAULT_DOWNLOAD_DIR)
        conns = st.slider("Parallel connections", 1, 32, int(s.get("connections", CONNECTIONS)))
        seg = st.slider("Segment size (MB)", 1, 8, int(s.get("segment_size_mb", 2)))
        vp9 = st.checkbox("Prefer VP9/WebM", value=bool(s.get("prefer_vp9", False)))
        if st.button("Save settings"):
            s.update({"download_dir": ddir, "connections": conns, "segment_size_mb": seg, "prefer_vp9": vp9})
            _save_settings(s)
            st.toast("Settings saved")
        ff = ffmpeg_path()
        st.caption("FFmpeg: " + (ff if ff else "not found (720p max)"))

    # Jobs
    jobs = get_manager().list_jobs()
    any_active = any(_job_is_active(j) for j in jobs)
    hdr = st.columns([6, 1.3, 1.1], vertical_alignment="center")
    with hdr[0]:
        st.markdown('<div class="k">Downloads</div>', unsafe_allow_html=True)
    with hdr[1]:
        if jobs and st.button("Open folder", use_container_width=True, key="open_dir"):
            try:
                os.startfile(_load_settings().get("download_dir") or DEFAULT_DOWNLOAD_DIR)  # type: ignore[attr-defined]
            except Exception:
                st.toast("Folder: " + (_load_settings().get("download_dir") or DEFAULT_DOWNLOAD_DIR))
    with hdr[2]:
        if any(not _job_is_active(j) for j in jobs) and st.button("Clear done", use_container_width=True, key="clear_done"):
            get_manager().clear_finished()
            st.rerun()
    _render_jobs(jobs)

    if any_active:
        time.sleep(0.5)
        st.rerun()

    st.markdown('<div class="small" style="margin-top:18px;text-align:center">Single-file Streamlit app · multi-connection downloader</div>', unsafe_allow_html=True)


if __name__ == "__main__":
    main()
