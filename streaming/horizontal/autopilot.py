#!/usr/bin/env python3
"""ESME Stream Watch: headless live HLS playout, shuffle bag, and RTMPS publishers.
Standard library controller; FFmpeg and ffprobe do the media work.
No external destination is enabled without explicit targets.json configuration.
"""
import collections
import hashlib
import http.server
import json
import math
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from urllib.parse import unquote, urlsplit

ROOT = Path(os.environ.get("STREAMWATCH_PLAYOUT_ROOT", str(Path(__file__).resolve().parents[2] / ".local" / "horizontal"))).expanduser().resolve()
INBOX = Path(os.environ.get("STREAMWATCH_MEDIA_DIR", str(ROOT / "incoming"))).expanduser()
CACHE = ROOT / "cache"
LOGS = ROOT / "logs"
TARGETS = ROOT / "targets.json"
PORT = int(os.environ.get("STREAMWATCH_PORT", "18877"))
EXTS = {".mp4", ".mov", ".mkv", ".m4v", ".webm"}
SEG_SEC = 2
WINDOW = 15
PREFILL = 8
MEDIA_STABLE_SEC = 4
DISK_FLOOR = 3 * (1024 ** 3)
FFMPEG = os.environ.get("STREAMWATCH_FFMPEG") or shutil.which("ffmpeg") or "ffmpeg"
FFPROBE = os.environ.get("STREAMWATCH_FFPROBE") or shutil.which("ffprobe") or "ffprobe"
STOP = threading.Event()
LOCK = threading.RLock()


def log(message):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), message, flush=True)


def digest(path):
    st = path.stat()
    raw = (str(path.resolve()) + ":" + str(st.st_size) + ":" +
           str(st.st_mtime_ns)).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:20]


def probe(path):
    result = subprocess.run(
        [FFPROBE, "-v", "error", "-show_entries",
         "format=duration:stream=codec_type", "-of", "json", str(path)],
        capture_output=True, text=True, timeout=30, check=True)
    metadata = json.loads(result.stdout)
    if not any(s.get("codec_type") == "video" for s in metadata.get("streams", [])):
        raise RuntimeError("No video stream")
    return any(s.get("codec_type") == "audio" for s in metadata.get("streams", []))


def parse_hls_playlist(path):
    result = []
    duration = None
    for line in path.read_text().splitlines():
        if line.startswith("#EXTINF:"):
            duration = float(line.split(":", 1)[1].split(",", 1)[0])
        elif line and not line.startswith("#"):
            if duration is None or not re.fullmatch(r"[A-Za-z0-9_.-]+[.]ts", line):
                raise ValueError("Unrecognized HLS segment entry")
            result.append((line, duration))
            duration = None
    if not result:
        raise RuntimeError("No segments generated")
    return result


def normalize(path, ident):
    """Create compatible independent MPEG-TS segments once, never per playback."""
    output = CACHE / ident
    manifest = output / "index.m3u8"
    if manifest.exists():
        return parse_hls_playlist(manifest)
    if shutil.disk_usage(ROOT).free < DISK_FLOOR:
        raise RuntimeError("Less than 3 GiB free: refusing to create media cache")
    has_audio = probe(path)
    tmp = CACHE / (ident + ".building")
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True)
    # No source media is modified. Audio-less video gets a silent stereo track.
    args = [FFMPEG, "-hide_banner", "-nostdin", "-y", "-loglevel", "error",
            "-i", str(path)]
    if not has_audio:
        args += ["-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo"]
    args += ["-map", "0:v:0", "-map", "0:a:0" if has_audio else "1:a:0",
             "-vf", "fps=30,scale=1280:720:force_original_aspect_ratio=decrease,"
                    "pad=1280:720:(ow-iw)/2:(oh-ih)/2,format=yuv420p",
             "-c:v", os.environ.get("STREAMWATCH_ENCODER", "h264_videotoolbox"), "-b:v", "1800k",
             "-maxrate", "2400k", "-bufsize", "4800k", "-g", "60",
             "-bf", "0", "-force_key_frames", "expr:gte(t,n_forced*2)",
             "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
             "-af", "aresample=async=1:first_pts=0",
             "-shortest", "-hls_time", str(SEG_SEC),
             "-hls_list_size", "0", "-hls_playlist_type", "vod",
             "-hls_flags", "independent_segments",
             "-hls_segment_filename", str(tmp / "%05d.ts"),
             "-f", "hls", str(tmp / "index.m3u8")]
    try:
        subprocess.run(args, check=True, timeout=1800, capture_output=True)
        segments = parse_hls_playlist(tmp / "index.m3u8")
        tmp.replace(output)
        return segments
    except subprocess.CalledProcessError as ex:
        raise RuntimeError((ex.stderr or b"").decode(errors="replace")[-450:])
    finally:
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)


class ShuffleBag:
    def __init__(self):
        self.bag = []
        self.seen = set()
        self.known = set()
        self.last = None

    def next(self, eligible):
        eligible = list(eligible)
        if not eligible:
            self.bag.clear()
            self.seen.clear()
            self.known.clear()
            return None
        allowed = set(eligible)
        new_items = allowed - self.known
        self.known = allowed
        self.bag = [x for x in self.bag if x in allowed]
        self.seen.intersection_update(allowed)
        for item in new_items:
            if item not in self.seen and item not in self.bag:
                # Introduce new clips into the remaining round at random positions.
                self.bag.insert(random.randrange(len(self.bag) + 1), item)
        if not self.bag:
            # A new cycle begins only after the last cycle has been exhausted.
            self.seen.clear()
            self.bag = eligible[:]
            random.shuffle(self.bag)
        if len(eligible) > 1 and self.bag[-1] == self.last:
            for i, item in enumerate(self.bag):
                if item != self.last:
                    self.bag[i], self.bag[-1] = self.bag[-1], self.bag[i]
                    break
        chosen = self.bag.pop()
        self.seen.add(chosen)
        self.last = chosen
        return chosen


class Engine:
    def __init__(self):
        self.clips = {}
        self.bad = {}
        self.bag = ShuffleBag()
        self.current = None
        self.index = 0
        self.sequence = 0
        self.evicted_discontinuities = 0
        self.window = collections.deque()
        self.next_release = None
        self.publishers = {}
        self.publisher_progress = {}
        self.retry_after = {}
        self.failures = {}
        self.last_played = None
        self.last_scan = None

    def discover(self):
        INBOX.mkdir(parents=True, exist_ok=True)
        current = {}
        for path in sorted(INBOX.iterdir()):
            if not path.is_file() or path.suffix.lower() not in EXTS:
                continue
            try:
                st = path.stat()
                if st.st_size < 100 or time.time() - st.st_mtime < MEDIA_STABLE_SEC:
                    continue
                ident = digest(path)
                current[ident] = path
            except OSError:
                continue
        with LOCK:
            active = set(self.clips)
        for ident, path in current.items():
            if ident in active or ident in self.bad:
                continue
            try:
                segments = normalize(path, ident)
                with LOCK:
                    self.clips[ident] = {
                        "name": path.name, "path": str(path), "segments": segments
                    }
                log("Ready: %s (%d segments)" % (path.name, len(segments)))
            except Exception as ex:
                self.bad[ident] = str(ex)
                log("Skipping %s: %s" % (path.name, ex))
        with LOCK:
            for ident in list(self.clips):
                if ident not in current:
                    del self.clips[ident]
            self.last_scan = time.time()

    def append_segment(self):
        if self.current not in self.clips or self.index >= len(
                self.clips.get(self.current, {}).get("segments", [])):
            chosen = self.bag.next(self.clips.keys())
            if not chosen:
                return None
            self.current = chosen
            self.index = 0
            self.last_played = self.clips[chosen]["name"]
            log("Playing: %s" % self.last_played)
        filename, duration = self.clips[self.current]["segments"][self.index]
        discontinuity = self.index == 0 and self.sequence != 0
        item = {"seq": self.sequence, "clip": self.current, "file": filename,
                "duration": duration, "discontinuity": discontinuity}
        self.window.append(item)
        self.sequence += 1
        self.index += 1
        while len(self.window) > WINDOW:
            old = self.window.popleft()
            if old["discontinuity"]:
                self.evicted_discontinuities += 1
        return duration

    def tick(self):
        with LOCK:
            if not self.clips:
                self.window.clear()
                self.current = None
                self.next_release = None
                return
            now = time.monotonic()
            if not self.window:
                last_duration = 2.0
                for _ in range(PREFILL):
                    last_duration = self.append_segment() or 2.0
                self.next_release = now + last_duration
            elif self.next_release is not None and now >= self.next_release:
                duration = self.append_segment()
                if duration:
                    self.next_release = max(self.next_release + duration,
                                            now + 0.2)
                    if now - self.next_release > 5:
                        self.next_release = now + duration

    def manifest(self):
        with LOCK:
            if not self.window:
                return None
            target_duration = max(2, math.ceil(max(x["duration"] for x in self.window)))
            lines = ["#EXTM3U", "#EXT-X-VERSION:3",
                     "#EXT-X-TARGETDURATION:%d" % target_duration,
                     "#EXT-X-MEDIA-SEQUENCE:%d" % self.window[0]["seq"],
                     "#EXT-X-DISCONTINUITY-SEQUENCE:%d" % self.evicted_discontinuities,
                     "#EXT-X-INDEPENDENT-SEGMENTS"]
            for x in self.window:
                if x["discontinuity"]:
                    lines.append("#EXT-X-DISCONTINUITY")
                lines.append("#EXTINF:%.6f," % x["duration"])
                lines.append("/media/%s/%s" % (x["clip"], x["file"]))
            return "\n".join(lines) + "\n"

    def read_publisher_progress(self, name, proc):
        values = {}
        try:
            for raw in iter(proc.stdout.readline, b""):
                key, sep, value = raw.decode("ascii", errors="ignore").strip().partition("=")
                if key in ("frame", "out_time_us", "total_size"):
                    try: values[key] = int(value)
                    except ValueError: pass
                elif key == "progress":
                    if self.publishers.get(name) is proc:
                        self.publisher_progress[name] = dict(values, sample_monotonic=time.monotonic())
                    values = {}
        except (OSError, ValueError):
            pass

    def publisher_progress_snapshot(self):
        result = {}
        for name, proc in list(self.publishers.items()):
            v = self.publisher_progress.get(name)
            if v and proc.poll() is None:
                result[name] = {k: v[k] for k in ("frame", "out_time_us", "total_size") if k in v}
                result[name]["age_seconds"] = max(0, time.monotonic() - v["sample_monotonic"])
        return result

    def status(self):
        with LOCK:
            return {"running": True, "media_folder": str(INBOX),
                    "prepared_clips": len(self.clips),
                    "clips": [v["name"] for v in self.clips.values()],
                    "current_clip": self.last_played if self.window else None,
                    "segments_served": self.sequence,
                    "hls_ready": bool(self.window),
                    "last_scan": self.last_scan,
                    "skipped_files": self.bad,
                    "publishers": {key: ("running" if p.poll() is None else "stopped")
                                   for key, p in self.publishers.items()},
                    "publisher_progress": self.publisher_progress_snapshot()}

    def targets_tick(self):
        # Only explicitly enabled destinations can publish; targets.json defaults to [].
        try:
            data = json.loads(TARGETS.read_text())
            targets = [t for t in data.get("targets", []) if t.get("enabled") is True]
        except (FileNotFoundError, ValueError):
            targets = []
        desired = {t["name"]: t for t in targets if
                   isinstance(t.get("name"), str) and
                   isinstance(t.get("base_url"), str) and
                   isinstance(t.get("keychain_service"), str) and
                   t["keychain_service"].startswith("io.esme.streamwatch.") and
                   urlsplit(t["base_url"]).scheme in ("rtmp", "rtmps") and
                   bool(urlsplit(t["base_url"]).hostname)}
        with LOCK:
            prepared = bool(self.window)
        for name, proc in list(self.publishers.items()):
            if name not in desired:
                proc.terminate()
                self.publishers.pop(name, None)
            elif proc.poll() is not None:
                # Classify FFmpeg's error without ever logging output URLs or stream keys.
                err = (proc.stderr.read(65536) if proc.stderr else b'').decode(errors="replace").lower()
                signatures = (
                    ("Connection refused", "connection refused"),
                    ("TLS error", "tls"),
                    ("TLS push failed", "push function"),
                    ("TLS pull failed", "pull function"),
                    ("TLS handshake rejected", "handshake"),
                    ("Certificate validation issue", "certificate"),
                    ("Remote TLS alert", "alert"),
                    ("Connection terminated", "terminated"),
                    ("Server-side I/O failure", "input/output error"),
                    ("RTMP handshake issue", "rtmp handshake"),
                    ("RTMP server rejected connection", "failed to connect"),
                    ("Output header error", "could not write header"),
                    ("Stream unavailable", "stream is not available"),

                    ("Authentication error", "authentication"),
                    ("HTTP 403", "403"),
                    ("HTTP 404", "404"),
                    ("Broken pipe", "broken pipe"),
                    ("Input/output error", "input/output error"),
                    ("Invalid argument", "invalid argument"),
                    ("Error opening output", "error opening output"),
                    ("Connection reset", "connection reset"),
                    ("Failed to update header", "failed to update header"),
                    ("Protocol error", "protocol error"),
                    ("Failed to resolve", "failed to resolve"),
                    ("Cannot open connection", "cannot open connection"),
                    ("Could not write header", "could not write header"),
                )
                reasons = [label for label, needle in signatures if needle in err]
                # Print only sanitized error lines; this never prints a raw ingest URL or key.
                safe_lines = []
                for line in err.splitlines():
                    if "error" not in line and "failed" not in line and "tls" not in line:
                        continue
                    import re as _re
                    line = _re.sub(r"[a-z][a-z0-9+.-]*://[^\s]+", "[REDACTED_URL]", line, flags=_re.I)
                    line = _re.sub(r"[a-z0-9_-]{14,}", "[REDACTED_TOKEN]", line, flags=_re.I)
                    line = _re.sub(r"\b[0-9a-f]{12,}\b", "[REDACTED_TOKEN]", line, flags=_re.I)
                    safe_lines.append(line[:210])
                log("Publisher sanitized errors: %s" % (" | ".join(safe_lines[:5]) or "none"))
                log("Destination %s exited (%s); diagnostic categories: %s; scheduling retry" %
                    (name, proc.returncode, ", ".join(reasons) or "unclassified"))
                self.publishers.pop(name, None)
                self.failures[name] = min(8, self.failures.get(name, 0) + 1)
                self.retry_after[name] = time.monotonic() + min(
                    300, 5 * (2 ** self.failures[name]))
        if not prepared:
            return
        for name, t in desired.items():
            if name in self.publishers or time.monotonic() < self.retry_after.get(name, 0):
                continue
            try:
                # The stream key never lives in config or application logs.
                key = subprocess.check_output(
                    ["security", "find-generic-password", "-a", os.environ["USER"],
                     "-s", t["keychain_service"], "-w"], stderr=subprocess.DEVNULL,
                    timeout=6).decode().strip()
                if not key:
                    raise RuntimeError("empty Keychain item")
                url = t["base_url"].rstrip("/") + "/" + key
                args = [FFMPEG, "-hide_banner", "-nostdin", "-loglevel", "error",
                        "-stats_period", "2", "-progress", "pipe:1",
                        "-re", "-live_start_index", "-3",
                        "-i", "http://127.0.0.1:%d/live.m3u8" % PORT,
                        "-map", "0:v:0", "-map", "0:a:0",
                        "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
                        "-pix_fmt", "yuv420p", "-r", "30",
                        "-b:v", "4000k", "-minrate", "4000k", "-maxrate", "4000k", "-bufsize", "8000k",
                        "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
                        "-x264-params", "nal-hrd=cbr:force-cfr=1",
                        "-c:a", "aac", "-b:a", "128k",
                        "-af", "aresample=async=1:first_pts=0",
                        "-flvflags", "no_duration_filesize",
                        "-f", "flv", url]
                log("Starting publisher: %s" % name)
                # No output URL (including its stream key) is written to logs.
                self.publishers[name] = subprocess.Popen(
                    args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, start_new_session=True)
                self.publisher_progress.pop(name, None)
                threading.Thread(target=self.read_publisher_progress, args=(name, self.publishers[name]), daemon=True).start()
            except Exception as ex:
                log("Publisher %s unavailable: %s" % (name, type(ex).__name__))
                self.retry_after[name] = time.monotonic() + 60


ENGINE = Engine()


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        path = unquote(urlsplit(self.path).path)
        if path == "/status":
            data = json.dumps(ENGINE.status(), indent=2).encode()
            return self.send_data(200, "application/json", data)
        if path == "/live.m3u8":
            data = ENGINE.manifest()
            if data is None:
                return self.send_data(503, "text/plain", b"Waiting for media\n")
            return self.send_data(200, "application/vnd.apple.mpegurl",
                                  data.encode(), no_cache=True)
        m = re.fullmatch(r"/media/([a-f0-9]{20})/([A-Za-z0-9_.-]+[.]ts)", path)
        if m:
            candidate = (CACHE / m.group(1) / m.group(2))
            if candidate.is_file():
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "video/mp2t")
                    self.send_header("Content-Length", str(candidate.stat().st_size))
                    self.end_headers()
                    with candidate.open("rb") as fp:
                        shutil.copyfileobj(fp, self.wfile)
                    return
                except (BrokenPipeError, ConnectionResetError):
                    return
        self.send_data(404, "text/plain", b"Not found\n")

    def send_data(self, status, content_type, data, no_cache=False):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        if no_cache:
            self.send_header("Cache-Control", "no-store, max-age=0")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        # Avoid flooding logs: FFmpeg may request a manifest every few seconds.
        pass


def graceful(*_):
    STOP.set()


def scan_loop():
    # Encoding new files is asynchronous: it cannot stall active playout.
    while not STOP.is_set():
        try:
            ENGINE.discover()
        except Exception as ex:
            log("Media scan failed: %s" % ex)
        STOP.wait(6)


def loop():
    next_targets = 0
    while not STOP.is_set():
        now = time.monotonic()
        ENGINE.tick()
        if now >= next_targets:
            ENGINE.targets_tick()
            next_targets = now + 5
        STOP.wait(0.25)


def main():
    if not 1024 <= PORT <= 65535 or PORT in (8877, 8878):
        raise RuntimeError("Choose an independent non-production port")
    for path in (INBOX, CACHE, LOGS):
        path.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, graceful)
    signal.signal(signal.SIGINT, graceful)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    server.timeout = 1
    worker = threading.Thread(target=loop, name="scheduler", daemon=True)
    scanner = threading.Thread(target=scan_loop, name="ingest", daemon=True)
    worker.start()
    scanner.start()
    log("ESME Stream Watch listening on http://127.0.0.1:%d" % PORT)
    try:
        while not STOP.is_set():
            server.handle_request()
    finally:
        STOP.set()
        worker.join(timeout=4)
        scanner.join(timeout=4)
        for p in list(ENGINE.publishers.values()):
            p.terminate()
        server.server_close()
        log("ESME Stream Watch stopped")


if __name__ == "__main__":
    main()
