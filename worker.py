"""Universal LAN Render Worker server.

Runs on a faster machine in the local network (Windows/Linux/macOS).
Zero third-party dependencies for core FFmpeg offloading (Python 3.9+ stdlib only).

Features:
- UDP broadcast auto-discovery responder (no manual IP typing needed)
- Content-addressed SHA-256 input asset cache with automatic LRU eviction
- Parallel FFmpeg pipeline execution with optional GPU encoder acceleration
- Optional isolated Python render-script execution (e.g. NumPy/Pillow generators)
- Token-authenticated HTTP API with strict path-traversal & command validation
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import importlib.util
import json
import os
import pathlib
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    from common import (
        DEFAULT_CACHE_GB,
        DEFAULT_DISCOVERY_PORT,
        DEFAULT_HTTP_PORT,
        DISCOVER_MAGIC,
        PROTOCOL_VERSION,
        WORKER_MAGIC,
        is_safe_filename,
        is_valid_sha256,
        load_config,
    )
else:
    from .common import (
        DEFAULT_CACHE_GB,
        DEFAULT_DISCOVERY_PORT,
        DEFAULT_HTTP_PORT,
        DISCOVER_MAGIC,
        PROTOCOL_VERSION,
        WORKER_MAGIC,
        is_safe_filename,
        is_valid_sha256,
        load_config,
    )

CHUNK_SIZE = 1024 * 1024  # 1 MiB


def detect_ffmpeg_info() -> tuple[bool, str, list[str]]:
    """Return (available, version_line, working_hw_h264_encoders)."""
    try:
        out = subprocess.check_output(
            ["ffmpeg", "-version"],
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
        )
        ver = out.splitlines()[0].strip() if out else "ffmpeg"
    except Exception:
        return False, "", []

    try:
        enc_out = subprocess.check_output(
            ["ffmpeg", "-hide_banner", "-encoders"],
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
        )
    except Exception:
        return True, ver, []

    candidates = ["h264_nvenc", "h264_amf", "h264_qsv", "h264_videotoolbox"]
    working: list[str] = []
    for enc in candidates:
        if enc not in enc_out:
            continue
        # Verify the hardware encoder actually initializes on this machine
        try:
            res = subprocess.run(
                [
                    "ffmpeg", "-hide_banner", "-v", "error",
                    "-f", "lavfi", "-i", "color=c=black:s=256x256:d=0.1",
                    "-frames:v", "1", "-pix_fmt", "yuv420p",
                    "-c:v", enc, "-f", "null", "-",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=8,
            )
            if res.returncode == 0:
                working.append(enc)
        except Exception:
            pass
    return True, ver, working


def detect_python_modules() -> list[str]:
    mods = []
    for name in ("numpy", "PIL", "cv2", "scipy"):
        if importlib.util.find_spec(name) is not None:
            mods.append(name)
    return mods


def translate_hw_encoder(args: list[str], hw_enc: str) -> list[str]:
    """Replace libx264 flags in an FFmpeg arg list with a working GPU encoder."""
    if "libx264" not in args:
        return args

    out: list[str] = []
    crf_val = 18
    skip_next = False
    for i, tok in enumerate(args):
        if skip_next:
            skip_next = False
            continue
        if tok == "-c:v" and i + 1 < len(args) and args[i + 1] == "libx264":
            skip_next = True
            continue
        if tok in ("-crf", "-preset", "-profile:v", "-level") and i + 1 < len(args):
            if tok == "-crf":
                try:
                    crf_val = int(float(args[i + 1]))
                except ValueError:
                    pass
            skip_next = True
            continue
        out.append(tok)

    # Insert GPU encoder right before the output path (last element)
    if hw_enc == "h264_nvenc":
        enc_flags = ["-c:v", "h264_nvenc", "-preset", "p5", "-rc", "vbr", "-cq", str(crf_val), "-b:v", "0"]
    elif hw_enc == "h264_amf":
        qp = max(14, min(28, crf_val))
        enc_flags = ["-c:v", "h264_amf", "-rc", "cqp", "-qp_i", str(qp), "-qp_p", str(qp), "-quality", "quality"]
    elif hw_enc == "h264_qsv":
        enc_flags = ["-c:v", "h264_qsv", "-global_quality", str(crf_val)]
    else:
        enc_flags = ["-c:v", hw_enc]

    if out:
        return out[:-1] + enc_flags + [out[-1]]
    return enc_flags


class BlobStore:
    """Thread-safe content-addressed file store with LRU eviction."""

    def __init__(self, root: pathlib.Path, max_bytes: int):
        self.root = root
        self.blobs_dir = root / "blobs"
        self.tmp_dir = root / "tmp"
        self.jobs_dir = root / "jobs"
        self.max_bytes = max(256 * 1024 * 1024, max_bytes)
        self._lock = threading.Lock()
        for d in (self.blobs_dir, self.tmp_dir, self.jobs_dir):
            d.mkdir(parents=True, exist_ok=True)
        # Clean leftover temp/job dirs from previous crashes
        for d in (self.tmp_dir, self.jobs_dir):
            for item in d.iterdir():
                try:
                    if item.is_dir():
                        shutil.rmtree(item, ignore_errors=True)
                    else:
                        item.unlink(missing_ok=True)
                except OSError:
                    pass

    def path_for(self, sha256: str) -> pathlib.Path:
        return self.blobs_dir / sha256

    def has(self, sha256: str) -> int | None:
        if not is_valid_sha256(sha256):
            return None
        p = self.path_for(sha256)
        if not p.exists():
            return None
        try:
            os.utime(p, None)
            return p.stat().st_size
        except OSError:
            return None

    def put_stream(self, sha256: str, rfile, length: int) -> tuple[bool, str]:
        if not is_valid_sha256(sha256):
            return False, "invalid sha256"
        if length < 0:
            return False, "negative content-length"
        if length > self.max_bytes:
            return False, f"blob too large ({length} > cache limit {self.max_bytes})"

        tmp_file = self.tmp_dir / f"upload_{sha256}_{uuid.uuid4().hex[:8]}"
        h = hashlib.sha256()
        remaining = length
        try:
            with tmp_file.open("wb") as f:
                while remaining > 0:
                    chunk = rfile.read(min(CHUNK_SIZE, remaining))
                    if not chunk:
                        break
                    f.write(chunk)
                    h.update(chunk)
                    remaining -= len(chunk)
            if remaining != 0:
                tmp_file.unlink(missing_ok=True)
                return False, "truncated upload"
            digest = h.hexdigest()
            if digest != sha256:
                tmp_file.unlink(missing_ok=True)
                return False, f"sha256 mismatch: expected {sha256}, got {digest}"
            dst = self.path_for(sha256)
            with self._lock:
                os.replace(tmp_file, dst)
                self._evict_if_needed_locked(keep=sha256)
            return True, "ok"
        except Exception as exc:
            tmp_file.unlink(missing_ok=True)
            return False, str(exc)

    def _evict_if_needed_locked(self, keep: str = "") -> None:
        entries = []
        total = 0
        for p in self.blobs_dir.iterdir():
            if not p.is_file():
                continue
            try:
                st = p.stat()
                total += st.st_size
                entries.append((st.st_mtime, st.st_size, p))
            except OSError:
                pass
        if total <= self.max_bytes:
            return
        entries.sort(key=lambda x: x[0])  # oldest first
        for _, size, p in entries:
            if total <= int(self.max_bytes * 0.85):
                break
            if p.name == keep:
                continue
            try:
                p.unlink(missing_ok=True)
                total -= size
            except OSError:
                pass

    def stats(self) -> dict[str, Any]:
        count = 0
        total = 0
        for p in self.blobs_dir.iterdir():
            if p.is_file():
                try:
                    total += p.stat().st_size
                    count += 1
                except OSError:
                    pass
        return {"blobs": count, "bytes": total, "limit_bytes": self.max_bytes}

    def link_into(self, sha256: str, dest: pathlib.Path) -> None:
        src = self.path_for(sha256)
        if not src.exists():
            raise FileNotFoundError(f"Missing blob {sha256}")
        os.utime(src, None)
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(src, dest)
        except OSError:
            shutil.copy2(src, dest)


class WorkerState:
    def __init__(
        self,
        *,
        name: str,
        http_port: int,
        discovery_port: int,
        token: str,
        max_jobs: int,
        cache_dir: pathlib.Path,
        cache_gb: float,
        allow_python: bool,
    ):
        self.worker_id = uuid.uuid4().hex[:12]
        self.name = name
        self.http_port = http_port
        self.discovery_port = discovery_port
        self.token = token
        self.cpus = os.cpu_count() or 2
        self.max_jobs = max_jobs if max_jobs > 0 else max(1, min(4, self.cpus // 2))
        self.allow_python = allow_python
        self.store = BlobStore(cache_dir, int(cache_gb * 1024 * 1024 * 1024))
        self.ffmpeg_ok, self.ffmpeg_version, self.hw_encoders = detect_ffmpeg_info()
        self.python_modules = detect_python_modules()
        self.sem = threading.Semaphore(self.max_jobs)
        self._active_lock = threading.Lock()
        self.active_jobs = 0
        self.completed_jobs = 0
        self.started_at = time.time()

    def check_token(self, provided: str) -> bool:
        if not self.token:
            return True
        return hmac.compare_digest(provided.encode("utf-8"), self.token.encode("utf-8"))

    def health_payload(self) -> dict[str, Any]:
        with self._active_lock:
            active = self.active_jobs
            completed = self.completed_jobs
        return {
            "magic": WORKER_MAGIC,
            "v": PROTOCOL_VERSION,
            "worker_id": self.worker_id,
            "name": self.name,
            "os": f"{platform.system()} {platform.release()}",
            "port": self.http_port,
            "cpus": self.cpus,
            "max_jobs": self.max_jobs,
            "active_jobs": active,
            "completed_jobs": completed,
            "ffmpeg": self.ffmpeg_ok,
            "ffmpeg_version": self.ffmpeg_version,
            "hw_encoders": self.hw_encoders,
            "allow_python": self.allow_python,
            "python_modules": self.python_modules,
            "auth_required": bool(self.token),
            "cache": self.store.stats(),
            "uptime_s": round(time.time() - self.started_at, 1),
        }

    def discovery_payload(self) -> dict[str, Any]:
        with self._active_lock:
            active = self.active_jobs
        return {
            "magic": WORKER_MAGIC,
            "v": PROTOCOL_VERSION,
            "worker_id": self.worker_id,
            "name": self.name,
            "port": self.http_port,
            "cpus": self.cpus,
            "max_jobs": self.max_jobs,
            "active_jobs": active,
            "ffmpeg": self.ffmpeg_ok,
            "hw_encoders": self.hw_encoders,
            "allow_python": self.allow_python,
            "python_modules": self.python_modules,
            "auth_required": bool(self.token),
        }


def resolve_token(
    tok: str,
    *,
    input_map: dict[str, pathlib.Path],
    tmp_dir: pathlib.Path,
    concat_dir: pathlib.Path,
    out_path: pathlib.Path,
    workdir: pathlib.Path,
) -> str:
    """Safely substitute placeholders inside an argument string."""
    if not isinstance(tok, str):
        raise ValueError("All args must be strings")

    if tok == "{out}":
        return str(out_path)
    if tok == "{workdir}":
        return str(workdir)

    if tok.startswith("{in:") and tok.endswith("}"):
        key = tok[4:-1]
        if key not in input_map:
            raise ValueError(f"Unknown input key: {key}")
        return str(input_map[key])

    if tok.startswith("{tmp:") and tok.endswith("}"):
        name = tok[5:-1]
        if not is_safe_filename(name):
            raise ValueError(f"Unsafe tmp filename: {name}")
        return str(tmp_dir / name)

    if tok.startswith("{concat:") and tok.endswith("}"):
        name = tok[8:-1]
        if not is_safe_filename(name):
            raise ValueError(f"Unsafe concat filename: {name}")
        return str(concat_dir / name)

    return tok


def make_handler(state: WorkerState):
    class RenderRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args) -> None:
            # Keep logs concise and informative
            pass

        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

        def _send_error_json(self, code: int, message: str) -> None:
            self._send_json(code, {"error": message})

        def _require_auth(self) -> bool:
            token = self.headers.get("X-Render-Token", "")
            if not state.check_token(token):
                self._send_error_json(HTTPStatus.UNAUTHORIZED, "Invalid or missing X-Render-Token")
                return False
            return True

        def _read_json_body(self, max_bytes: int = 2 * 1024 * 1024) -> dict[str, Any] | None:
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid Content-Length")
                return None
            if length <= 0 or length > max_bytes:
                self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid JSON payload size")
                return None
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
                if not isinstance(data, dict):
                    raise ValueError("JSON root must be an object")
                return data
            except Exception as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, f"Invalid JSON: {exc}")
                return None

        def _stream_file_response(self, path: pathlib.Path, elapsed_s: float) -> None:
            size = path.stat().st_size
            # Compute SHA-256 of output so client can verify transfer integrity
            h = hashlib.sha256()
            with path.open("rb") as f:
                while True:
                    chunk = f.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    h.update(chunk)
            digest = h.hexdigest()

            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.send_header("X-Render-Seconds", f"{elapsed_s:.3f}")
            self.send_header("X-Output-SHA256", digest)
            self.send_header("Connection", "close")
            self.end_headers()
            with path.open("rb") as f:
                while True:
                    chunk = f.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    self.wfile.write(chunk)

        def do_GET(self) -> None:
            if self.path == "/health":
                if not self._require_auth():
                    return
                self._send_json(HTTPStatus.OK, state.health_payload())
                return
            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def do_HEAD(self) -> None:
            if not self._require_auth():
                return
            if self.path.startswith("/blob/"):
                sha = self.path[len("/blob/"):].strip()
                size = state.store.has(sha)
                if size is not None:
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Length", str(size))
                    self.send_header("Connection", "close")
                    self.end_headers()
                else:
                    self.send_response(HTTPStatus.NOT_FOUND)
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                return
            self.send_response(HTTPStatus.NOT_FOUND)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()

        def do_PUT(self) -> None:
            if not self._require_auth():
                return
            if self.path.startswith("/blob/"):
                sha = self.path[len("/blob/"):].strip()
                try:
                    length = int(self.headers.get("Content-Length", "-1"))
                except ValueError:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, "Invalid Content-Length")
                    return
                ok, msg = state.store.put_stream(sha, self.rfile, length)
                if ok:
                    print(
                        f"[CACHE] Stored blob {sha[:12]} ({length / (1024 * 1024):.2f} MB) "
                        f"from {self.client_address[0]}",
                        flush=True,
                    )
                    self._send_json(HTTPStatus.OK, {"status": "stored", "sha256": sha, "bytes": length})
                else:
                    self._send_error_json(HTTPStatus.BAD_REQUEST, msg)
                return
            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def do_POST(self) -> None:
            if not self._require_auth():
                return
            if self.path == "/job/ffmpeg":
                self._handle_ffmpeg_job()
                return
            if self.path == "/job/python":
                self._handle_python_job()
                return
            self._send_error_json(HTTPStatus.NOT_FOUND, "Not found")

        def _handle_ffmpeg_job(self) -> None:
            if not state.ffmpeg_ok:
                self._send_error_json(HTTPStatus.SERVICE_UNAVAILABLE, "ffmpeg is not installed on worker")
                return
            spec = self._read_json_body()
            if spec is None:
                return

            job_id = str(spec.get("job_id") or uuid.uuid4().hex[:8])
            output_name = str(spec.get("output_name") or "output.mp4")
            if not is_safe_filename(output_name):
                self._send_error_json(HTTPStatus.BAD_REQUEST, f"Unsafe output_name: {output_name}")
                return

            steps = spec.get("steps")
            if not isinstance(steps, list) or not steps:
                self._send_error_json(HTTPStatus.BAD_REQUEST, "steps must be a non-empty list")
                return

            inputs_spec = spec.get("inputs") or {}
            concat_spec = spec.get("concat_files") or {}
            use_hw = spec.get("use_hw_encoder", False)
            hw_enc = ""
            if use_hw and state.hw_encoders:
                hw_enc = use_hw if isinstance(use_hw, str) and use_hw in state.hw_encoders else state.hw_encoders[0]

            job_dir = pathlib.Path(tempfile.mkdtemp(prefix="job_", dir=state.store.jobs_dir))
            tmp_dir = job_dir / "tmp"
            concat_dir = job_dir / "concat"
            tmp_dir.mkdir(exist_ok=True)
            concat_dir.mkdir(exist_ok=True)
            out_path = job_dir / output_name

            try:
                # Link cached input blobs with their original extensions
                input_map: dict[str, pathlib.Path] = {}
                for key, info in inputs_spec.items():
                    if not is_safe_filename(key):
                        raise ValueError(f"Unsafe input key: {key}")
                    sha = info["sha256"] if isinstance(info, dict) else str(info)
                    ext = info.get("ext", "") if isinstance(info, dict) else ""
                    if ext and not is_safe_filename("f" + ext):
                        raise ValueError(f"Unsafe extension: {ext}")
                    dst = job_dir / "inputs" / f"{key}{ext}"
                    state.store.link_into(sha, dst)
                    input_map[key] = dst

                # Pre-create any concat list files referencing {in:...} or {tmp:...}
                for cname, items in concat_spec.items():
                    if not is_safe_filename(cname):
                        raise ValueError(f"Unsafe concat name: {cname}")
                    lines = []
                    for item in items:
                        if isinstance(item, dict):
                            p = resolve_token(
                                item["file"],
                                input_map=input_map,
                                tmp_dir=tmp_dir,
                                concat_dir=concat_dir,
                                out_path=out_path,
                                workdir=job_dir,
                            )
                            escaped = pathlib.Path(p).as_posix().replace("'", "'\\''")
                            lines.append(f"file '{escaped}'")
                            if "duration" in item:
                                lines.append(f"duration {float(item['duration']):.6f}")
                        else:
                            p = resolve_token(
                                str(item),
                                input_map=input_map,
                                tmp_dir=tmp_dir,
                                concat_dir=concat_dir,
                                out_path=out_path,
                                workdir=job_dir,
                            )
                            escaped = pathlib.Path(p).as_posix().replace("'", "'\\''")
                            lines.append(f"file '{escaped}'")
                    (concat_dir / cname).write_text("\n".join(lines), encoding="utf-8")

                # Validate & resolve all FFmpeg steps before acquiring a worker slot
                resolved_steps: list[list[str]] = []
                per_job_threads = max(2, state.cpus // max(1, state.max_jobs))
                for step in steps:
                    if not isinstance(step, list) or not step:
                        raise ValueError("Each step must be a non-empty list of args")
                    args = [
                        resolve_token(
                            tok,
                            input_map=input_map,
                            tmp_dir=tmp_dir,
                            concat_dir=concat_dir,
                            out_path=out_path,
                            workdir=job_dir,
                        )
                        for tok in step
                    ]
                    if hw_enc:
                        args = translate_hw_encoder(args, hw_enc)
                    cmd = ["ffmpeg", "-y", "-hide_banner", "-v", "error"]
                    if "-threads" not in args and state.max_jobs > 1:
                        cmd.extend(["-threads", str(per_job_threads)])
                    cmd.extend(args)
                    resolved_steps.append(cmd)

                # Execute under concurrency semaphore
                with state.sem:
                    with state._active_lock:
                        state.active_jobs += 1
                    t0 = time.monotonic()
                    print(
                        f"[JOB START] {job_id} ({len(resolved_steps)} step(s)"
                        f"{', GPU=' + hw_enc if hw_enc else ''}) from {self.client_address[0]}",
                        flush=True,
                    )
                    try:
                        for idx, cmd in enumerate(resolved_steps):
                            proc = subprocess.run(
                                cmd,
                                cwd=str(job_dir),
                                capture_output=True,
                                text=True,
                                check=False,
                            )
                            if proc.returncode != 0:
                                err = (proc.stderr or proc.stdout or "").strip()[-1500:]
                                raise RuntimeError(f"FFmpeg step {idx} failed (code {proc.returncode}): {err}")
                        if not out_path.exists():
                            raise RuntimeError(f"FFmpeg finished without creating {output_name}")
                        elapsed = time.monotonic() - t0
                        with state._active_lock:
                            state.completed_jobs += 1
                        print(
                            f"[JOB DONE]  {job_id} in {elapsed:.2f}s "
                            f"({out_path.stat().st_size / (1024 * 1024):.2f} MB)",
                            flush=True,
                        )
                    finally:
                        with state._active_lock:
                            state.active_jobs -= 1

                self._stream_file_response(out_path, elapsed)
            except FileNotFoundError as exc:
                self._send_error_json(HTTPStatus.PRECONDITION_REQUIRED, str(exc))
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            except Exception as exc:
                print(f"[JOB FAIL]  {job_id}: {exc}", flush=True)
                self._send_error_json(HTTPStatus.INTERNAL_SERVER_ERROR, str(exc))
            finally:
                shutil.rmtree(job_dir, ignore_errors=True)

        def _handle_python_job(self) -> None:
            if not state.allow_python:
                self._send_error_json(HTTPStatus.FORBIDDEN, "Python jobs are disabled on this worker")
                return
            spec = self._read_json_body()
            if spec is None:
                return

            job_id = str(spec.get("job_id") or uuid.uuid4().hex[:8])
            output_name = str(spec.get("output_name") or "output.mp4")
            if not is_safe_filename(output_name):
                self._send_error_json(HTTPStatus.BAD_REQUEST, f"Unsafe output_name: {output_name}")
                return

            script_spec = spec.get("script")
            if not isinstance(script_spec, dict) or "sha256" not in script_spec:
                self._send_error_json(HTTPStatus.BAD_REQUEST, "Missing script spec")
                return
            script_name = str(script_spec.get("name") or "task.py")
            if not is_safe_filename(script_name):
                self._send_error_json(HTTPStatus.BAD_REQUEST, f"Unsafe script name: {script_name}")
                return

            raw_args = spec.get("args") or []
            if not isinstance(raw_args, list):
                self._send_error_json(HTTPStatus.BAD_REQUEST, "args must be a list")
                return

            inputs_spec = spec.get("inputs") or {}
            job_dir = pathlib.Path(tempfile.mkdtemp(prefix="pyjob_", dir=state.store.jobs_dir))
            tmp_dir = job_dir / "tmp"
            concat_dir = job_dir / "concat"
            tmp_dir.mkdir(exist_ok=True)
            concat_dir.mkdir(exist_ok=True)
            out_path = job_dir / output_name

            try:
                script_path = job_dir / script_name
                state.store.link_into(str(script_spec["sha256"]), script_path)

                input_map: dict[str, pathlib.Path] = {}
                for key, info in inputs_spec.items():
                    if not is_safe_filename(key):
                        raise ValueError(f"Unsafe input key: {key}")
                    sha = info["sha256"] if isinstance(info, dict) else str(info)
                    name = info.get("name", key) if isinstance(info, dict) else key
                    if not is_safe_filename(name):
                        raise ValueError(f"Unsafe input name: {name}")
                    dst = job_dir / "inputs" / name
                    state.store.link_into(sha, dst)
                    input_map[key] = dst

                args = [
                    resolve_token(
                        tok,
                        input_map=input_map,
                        tmp_dir=tmp_dir,
                        concat_dir=concat_dir,
                        out_path=out_path,
                        workdir=job_dir,
                    )
                    for tok in raw_args
                ]

                env = os.environ.copy()
                env["PYTHONUTF8"] = "1"
                env["PYTHONIOENCODING"] = "utf-8"

                with state.sem:
                    with state._active_lock:
                        state.active_jobs += 1
                    t0 = time.monotonic()
                    print(f"[PY START]  {job_id} ({script_name}) from {self.client_address[0]}", flush=True)
                    try:
                        proc = subprocess.run(
                            [sys.executable, str(script_path), *args],
                            cwd=str(job_dir),
                            env=env,
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        if proc.returncode != 0:
                            err = (proc.stderr or proc.stdout or "").strip()[-1500:]
                            raise RuntimeError(f"Python task failed (code {proc.returncode}): {err}")
                        if not out_path.exists():
                            raise RuntimeError(f"Python task finished without creating {output_name}")
                        elapsed = time.monotonic() - t0
                        with state._active_lock:
                            state.completed_jobs += 1
                        print(
                            f"[PY DONE]   {job_id} in {elapsed:.2f}s "
                            f"({out_path.stat().st_size / (1024 * 1024):.2f} MB)",
                            flush=True,
                        )
                    finally:
                        with state._active_lock:
                            state.active_jobs -= 1

                self._stream_file_response(out_path, elapsed)
            except FileNotFoundError as exc:
                self._send_error_json(HTTPStatus.PRECONDITION_REQUIRED, str(exc))
            except ValueError as exc:
                self._send_error_json(HTTPStatus.BAD_REQUEST, str(exc))
            except Exception as exc:
                print(f"[PY FAIL]   {job_id}: {exc}", flush=True)
                self._send_error_json(HTTPStatus.INTERNAL_SERVER_ERROR, str(exc))
            finally:
                shutil.rmtree(job_dir, ignore_errors=True)

    return RenderRequestHandler


def run_udp_responder(state: WorkerState, stop_event: threading.Event) -> None:
    """Listen for UDP LAN discovery packets and reply with worker metadata."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("", state.discovery_port))
    except OSError as exc:
        print(f"[WARN] Could not bind UDP discovery port {state.discovery_port}: {exc}", flush=True)
        return
    sock.settimeout(1.0)
    while not stop_event.is_set():
        try:
            data, addr = sock.recvfrom(4096)
        except socket.timeout:
            continue
        except OSError:
            continue
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            continue
        if isinstance(msg, dict) and msg.get("magic") == DISCOVER_MAGIC:
            reply = json.dumps(state.discovery_payload()).encode("utf-8")
            try:
                sock.sendto(reply, addr)
            except OSError:
                pass
    sock.close()


def get_local_ips() -> list[str]:
    ips: list[str] = []
    try:
        # Primary outbound LAN IP
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            if ip and not ip.startswith("127."):
                ips.append(ip)
        finally:
            s.close()
    except OSError:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127.") and ip not in ips:
                ips.append(ip)
    except OSError:
        pass
    return ips


def main() -> None:
    cfg = load_config()
    parser = argparse.ArgumentParser(description="Universal LAN Render Worker")
    parser.add_argument("--name", default=socket.gethostname(), help="Friendly worker name")
    parser.add_argument("--host", default="0.0.0.0", help="HTTP bind address (default 0.0.0.0)")
    parser.add_argument("--port", type=int, default=int(cfg["http_port"]), help=f"HTTP port (default {DEFAULT_HTTP_PORT})")
    parser.add_argument("--discovery-port", type=int, default=int(cfg["discovery_port"]), help=f"UDP discovery port (default {DEFAULT_DISCOVERY_PORT})")
    parser.add_argument("--token", default=str(cfg["token"]), help="Shared LAN authentication token")
    parser.add_argument("--max-jobs", type=int, default=int(cfg["max_jobs"]), help="Max concurrent jobs (0=auto)")
    parser.add_argument("--cache-dir", default=str(pathlib.Path.home() / ".lan_render_cache"), help="Cache & temp directory")
    parser.add_argument("--cache-gb", type=float, default=float(cfg["cache_gb"]), help=f"Max cache size in GB (default {DEFAULT_CACHE_GB})")
    parser.add_argument("--no-python", action="store_true", help="Disable /job/python endpoint (FFmpeg jobs only)")
    parser.add_argument("--check-only", action="store_true", help="Verify environment & GPU encoders and exit without starting server")
    parser.add_argument("--skip-firewall", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()

    allow_python = bool(cfg.get("allow_python", True)) and (not args.no_python)

    print("[CHECK] Probing FFmpeg and hardware GPU encoders...", flush=True)
    state = WorkerState(
        name=args.name,
        http_port=args.port,
        discovery_port=args.discovery_port,
        token=args.token,
        max_jobs=args.max_jobs,
        cache_dir=pathlib.Path(args.cache_dir),
        cache_gb=args.cache_gb,
        allow_python=allow_python,
    )

    ips = get_local_ips()
    gpu_status = ", ".join(state.hw_encoders) if state.hw_encoders else "none (CPU libx264)"
    print("=" * 68, flush=True)
    print(f"  LAN Render Worker '{state.name}'", flush=True)
    print("=" * 68, flush=True)
    print(f"  LAN IP(s)      : {', '.join(ips) if ips else 'localhost only'}", flush=True)
    print(f"  HTTP API       : http://{args.host}:{state.http_port}", flush=True)
    print(f"  UDP Discovery  : port {state.discovery_port}", flush=True)
    print(f"  CPU / Max Jobs : {state.cpus} threads / {state.max_jobs} parallel jobs", flush=True)
    print(f"  FFmpeg         : {state.ffmpeg_version if state.ffmpeg_ok else 'NOT FOUND!'}", flush=True)
    print(f"  GPU Encoders   : {gpu_status}", flush=True)
    print(f"  Python Jobs    : {'enabled' if state.allow_python else 'disabled'} (modules: {', '.join(state.python_modules) or 'stdlib'})", flush=True)
    print(f"  Auth Token     : {'configured' if state.token else 'DISABLED (open LAN!)'}", flush=True)
    print(f"  Cache Dir      : {state.store.root} (limit {args.cache_gb:.1f} GB)", flush=True)
    print("=" * 68, flush=True)

    if not state.ffmpeg_ok:
        print("  [ERROR] FFmpeg is missing! Install FFmpeg and restart.", flush=True)
        sys.exit(1)

    if args.check_only:
        print("  [OK] Self-check passed! Ready to run.", flush=True)
        sys.exit(0)

    stop_event = threading.Event()
    udp_thread = threading.Thread(target=run_udp_responder, args=(state, stop_event), daemon=True)
    udp_thread.start()

    server = ThreadingHTTPServer((args.host, args.port), make_handler(state))
    server.daemon_threads = True

    print("  >>> ВСЕ ОК - СЕРВЕР ЗАПУЩЕН И ЖДЕТ ЗАДАЧУ! (Press Ctrl+C to stop) <<<", flush=True)
    print("=" * 68, flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[SHUTDOWN] Stopping LAN Render Worker...", flush=True)
    finally:
        stop_event.set()
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
