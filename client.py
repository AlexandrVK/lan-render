"""Universal LAN Render Client & Multi-Worker Pool.

Zero third-party dependencies (Python 3.9+ stdlib only).

Features:
- Automatic LAN worker discovery via UDP broadcast across all active IPv4 adapters
- Manual worker override via --worker host:port or LAN_RENDER_WORKERS env var
- Thread-safe SHA-256 blob deduplication (each input clip is uploaded once per worker)
- Parallel job dispatching across one or multiple workers with automatic local fallback
"""
from __future__ import annotations

import argparse
import dataclasses
import hashlib
import http.client
import json
import os
import pathlib
import socket
import threading
import time
import uuid
from typing import Any, Callable

import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    from common import (
        DEFAULT_DISCOVERY_PORT,
        DEFAULT_HTTP_PORT,
        DISCOVER_MAGIC,
        PROTOCOL_VERSION,
        WORKER_MAGIC,
        load_config,
        sha256_file,
    )
else:
    from .common import (
        DEFAULT_DISCOVERY_PORT,
        DEFAULT_HTTP_PORT,
        DISCOVER_MAGIC,
        PROTOCOL_VERSION,
        WORKER_MAGIC,
        load_config,
        sha256_file,
    )

CHUNK_SIZE = 1024 * 1024  # 1 MiB


@dataclasses.dataclass
class WorkerInfo:
    host: str
    port: int
    name: str
    cpus: int = 2
    max_jobs: int = 1
    active_jobs: int = 0
    ffmpeg: bool = True
    hw_encoders: list[str] = dataclasses.field(default_factory=list)
    allow_python: bool = False
    python_modules: list[str] = dataclasses.field(default_factory=list)
    auth_required: bool = True
    rtt_ms: float = 0.0

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def score(self) -> float:
        return self.cpus * max(1, self.max_jobs)


def _get_local_ipv4_addresses() -> list[str]:
    ips: list[str] = []
    try:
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


def _subnet_broadcast(ip: str) -> str | None:
    parts = ip.split(".")
    if len(parts) == 4:
        return f"{parts[0]}.{parts[1]}.{parts[2]}.255"
    return None


def _ip_priority(ip: str) -> int:
    """Lower is better: prefer real LAN IPv4 over APIPA (169.254.x.x) and loopback."""
    if ip.startswith("127."):
        return 3
    if ip.startswith("169.254."):
        return 2
    return 1


def discover_workers(
    timeout: float = 1.2,
    discovery_port: int | None = None,
    include_localhost: bool = False,
) -> list[WorkerInfo]:
    """Broadcast a UDP discovery probe on all local IPv4 adapters and collect worker replies."""
    cfg = load_config()
    dport = discovery_port if discovery_port is not None else int(cfg["discovery_port"])
    probe = json.dumps({"magic": DISCOVER_MAGIC, "v": PROTOCOL_VERSION}).encode("utf-8")

    local_ips = _get_local_ipv4_addresses()
    bind_ips: list[str] = [""] + local_ips
    if include_localhost:
        bind_ips.append("127.0.0.1")

    found: dict[str, WorkerInfo] = {}
    lock = threading.Lock()

    def _probe_from(bind_ip: str) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((bind_ip, 0))
            sock.settimeout(0.25)

            targets = ["255.255.255.255"]
            if bind_ip and not bind_ip.startswith("127."):
                bcast = _subnet_broadcast(bind_ip)
                if bcast:
                    targets.append(bcast)
            if include_localhost and bind_ip in ("", "127.0.0.1"):
                targets.append("127.0.0.1")

            t0 = time.monotonic()
            for target in targets:
                try:
                    sock.sendto(probe, (target, dport))
                except OSError:
                    pass

            deadline = t0 + timeout
            retried = False
            while time.monotonic() < deadline:
                if not retried and (time.monotonic() - t0) >= 0.35:
                    with lock:
                        has_any = bool(found)
                    if not has_any:
                        for target in targets:
                            try:
                                sock.sendto(probe, (target, dport))
                            except OSError:
                                pass
                    retried = True
                try:
                    data, addr = sock.recvfrom(4096)
                except socket.timeout:
                    continue
                except OSError:
                    break
                try:
                    msg = json.loads(data.decode("utf-8"))
                except Exception:
                    continue
                if not isinstance(msg, dict) or msg.get("magic") != WORKER_MAGIC:
                    continue
                host = addr[0]
                port = int(msg.get("port", DEFAULT_HTTP_PORT))
                dedup_key = str(msg.get("worker_id") or f"{host}:{port}")
                rtt = (time.monotonic() - t0) * 1000.0
                info = WorkerInfo(
                    host=host,
                    port=port,
                    name=str(msg.get("name", host)),
                    cpus=int(msg.get("cpus", 2)),
                    max_jobs=int(msg.get("max_jobs", 1)),
                    active_jobs=int(msg.get("active_jobs", 0)),
                    ffmpeg=bool(msg.get("ffmpeg", True)),
                    hw_encoders=list(msg.get("hw_encoders", [])),
                    allow_python=bool(msg.get("allow_python", False)),
                    python_modules=list(msg.get("python_modules", [])),
                    auth_required=bool(msg.get("auth_required", True)),
                    rtt_ms=round(rtt, 1),
                )
                with lock:
                    prev = found.get(dedup_key)
                    if prev is None or _ip_priority(info.host) < _ip_priority(prev.host):
                        found[dedup_key] = info
        except OSError:
            pass
        finally:
            sock.close()

    threads = [threading.Thread(target=_probe_from, args=(ip,), daemon=True) for ip in bind_ips]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=timeout + 0.5)

    workers = list(found.values())
    workers.sort(key=lambda w: (-w.score, w.rtt_ms))
    return workers


class RenderClient:
    """HTTP client talking to a single LAN Render Worker."""

    def __init__(self, host: str, port: int = DEFAULT_HTTP_PORT, token: str | None = None, timeout: float = 1800.0):
        cfg = load_config()
        self.host = host
        self.port = port
        self.token = cfg["token"] if token is None else token
        self.timeout = timeout
        self._hash_cache: dict[tuple[str, int, int], str] = {}
        self._uploaded: set[str] = set()
        self._blob_locks: dict[str, threading.Lock] = {}
        self._meta_lock = threading.Lock()
        self.info: WorkerInfo | None = None

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        h = {"Connection": "close"}
        if self.token:
            h["X-Render-Token"] = self.token
        if extra:
            h.update(extra)
        return h

    def health(self, timeout: float = 5.0) -> WorkerInfo:
        t0 = time.monotonic()
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            conn.request("GET", "/health", headers=self._headers())
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status != 200:
                raise RuntimeError(f"Worker {self.host}:{self.port} health failed ({resp.status}): {raw.decode('utf-8', 'replace')}")
            msg = json.loads(raw.decode("utf-8"))
            rtt = (time.monotonic() - t0) * 1000.0
            self.info = WorkerInfo(
                host=self.host,
                port=self.port,
                name=str(msg.get("name", self.host)),
                cpus=int(msg.get("cpus", 2)),
                max_jobs=int(msg.get("max_jobs", 1)),
                active_jobs=int(msg.get("active_jobs", 0)),
                ffmpeg=bool(msg.get("ffmpeg", True)),
                hw_encoders=list(msg.get("hw_encoders", [])),
                allow_python=bool(msg.get("allow_python", False)),
                python_modules=list(msg.get("python_modules", [])),
                auth_required=bool(msg.get("auth_required", True)),
                rtt_ms=round(rtt, 1),
            )
            return self.info
        finally:
            conn.close()

    def _file_sha256(self, path: pathlib.Path) -> str:
        st = path.stat()
        key = (str(path.resolve()), st.st_mtime_ns, st.st_size)
        with self._meta_lock:
            cached = self._hash_cache.get(key)
        if cached:
            return cached
        digest = sha256_file(path)
        with self._meta_lock:
            self._hash_cache[key] = digest
        return digest

    def ensure_blob(self, path: pathlib.Path) -> str:
        """Ensure a local file exists in the worker's SHA-256 cache; upload only if missing."""
        sha = self._file_sha256(path)
        with self._meta_lock:
            if sha in self._uploaded:
                return sha
            lock = self._blob_locks.setdefault(sha, threading.Lock())

        with lock:
            if sha in self._uploaded:
                return sha

            # Step 1: HEAD check
            conn = http.client.HTTPConnection(self.host, self.port, timeout=30.0)
            try:
                conn.request("HEAD", f"/blob/{sha}", headers=self._headers())
                resp = conn.getresponse()
                resp.read()
                if resp.status == 200:
                    with self._meta_lock:
                        self._uploaded.add(sha)
                    return sha
                if resp.status == 401:
                    raise PermissionError("Worker rejected X-Render-Token (check lan_render/config.json)")
            finally:
                conn.close()

            # Step 2: Stream PUT upload
            size = path.stat().st_size
            conn = http.client.HTTPConnection(self.host, self.port, timeout=max(120.0, size / (256 * 1024)))
            try:
                conn.putrequest("PUT", f"/blob/{sha}")
                for k, v in self._headers({"Content-Length": str(size), "Content-Type": "application/octet-stream"}).items():
                    conn.putheader(k, v)
                conn.endheaders()
                with path.open("rb") as f:
                    while True:
                        chunk = f.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        conn.send(chunk)
                resp = conn.getresponse()
                body = resp.read()
                if resp.status != 200:
                    raise RuntimeError(f"Blob upload failed ({resp.status}): {body.decode('utf-8', 'replace')}")
            finally:
                conn.close()

            with self._meta_lock:
                self._uploaded.add(sha)
            return sha

    def _post_job(self, endpoint: str, payload: dict[str, Any], out_path: pathlib.Path) -> float:
        raw_body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        tmp_out = out_path.with_name(f".{out_path.name}.{uuid.uuid4().hex[:8]}.part")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            conn.request(
                "POST",
                endpoint,
                body=raw_body,
                headers=self._headers({
                    "Content-Type": "application/json; charset=utf-8",
                    "Content-Length": str(len(raw_body)),
                }),
            )
            resp = conn.getresponse()
            if resp.status != 200:
                err_body = resp.read().decode("utf-8", "replace")
                raise RuntimeError(f"Remote job failed ({resp.status}) on {self.host}:{self.port}: {err_body}")

            expected_sha = resp.getheader("X-Output-SHA256", "")
            render_sec = float(resp.getheader("X-Render-Seconds", "0") or "0")

            h = hashlib.sha256()
            with tmp_out.open("wb") as f:
                while True:
                    chunk = resp.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    f.write(chunk)
                    h.update(chunk)

            if expected_sha and h.hexdigest() != expected_sha:
                raise RuntimeError(f"Output SHA-256 mismatch from {self.host}:{self.port}")
            os.replace(tmp_out, out_path)
            return render_sec
        except Exception:
            tmp_out.unlink(missing_ok=True)
            raise
        finally:
            conn.close()

    def run_ffmpeg_job(
        self,
        *,
        job_id: str,
        inputs: dict[str, pathlib.Path],
        steps: list[list[str]],
        out_path: pathlib.Path,
        concat_files: dict[str, list[Any]] | None = None,
        use_hw_encoder: bool | str = False,
    ) -> float:
        """Upload needed input assets (deduplicated) and execute an FFmpeg pipeline on the worker."""
        input_specs = {}
        for key, path in inputs.items():
            sha = self.ensure_blob(path)
            input_specs[key] = {"sha256": sha, "ext": path.suffix}

        payload: dict[str, Any] = {
            "job_id": job_id,
            "inputs": input_specs,
            "steps": steps,
            "output_name": out_path.name,
            "use_hw_encoder": use_hw_encoder,
        }
        if concat_files:
            payload["concat_files"] = concat_files

        return self._post_job("/job/ffmpeg", payload, out_path)

    def run_python_job(
        self,
        *,
        job_id: str,
        script_path: pathlib.Path,
        args: list[str],
        out_path: pathlib.Path,
        inputs: dict[str, pathlib.Path] | None = None,
    ) -> float:
        """Upload a Python script + inputs and execute it in an isolated temp dir on the worker."""
        script_sha = self.ensure_blob(script_path)
        input_specs = {}
        for key, path in (inputs or {}).items():
            sha = self.ensure_blob(path)
            input_specs[key] = {"sha256": sha, "name": path.name}

        payload = {
            "job_id": job_id,
            "script": {"sha256": script_sha, "name": script_path.name},
            "inputs": input_specs,
            "args": args,
            "output_name": out_path.name,
        }
        return self._post_job("/job/python", payload, out_path)


def default_local_slots() -> int:
    """Recommended number of local parallel worker slots (leaves headroom for coordination/UI)."""
    return max(1, min(2, (os.cpu_count() or 2) // 2))


class RenderPool:
    """Manages one or more LAN Render Workers and schedules parallel jobs across them."""

    def __init__(self, clients: list[RenderClient]):
        if not clients:
            raise ValueError("RenderPool requires at least one RenderClient")
        self.clients = clients
        self._rr_lock = threading.Lock()
        self._rr_idx = 0
        self._slots = sum(max(1, c.info.max_jobs if c.info else 1) for c in clients)

    @property
    def max_concurrency(self) -> int:
        return max(1, self._slots)

    def summary(self, *, local_slots: int = 0) -> str:
        parts = []
        for c in self.clients:
            if c.info:
                hw = f", GPU={c.info.hw_encoders[0]}" if c.info.hw_encoders else ""
                parts.append(f"{c.info.name} ({c.host}:{c.port}, {c.info.cpus}T/{c.info.max_jobs}J{hw})")
            else:
                parts.append(f"{c.host}:{c.port}")
        if local_slots > 0:
            parts.append(f"LOCAL ({os.cpu_count() or 2}T/{local_slots}J)")
        return "; ".join(parts)

    def pick_client(self, *, require_python_modules: list[str] | None = None) -> RenderClient | None:
        eligible = []
        for c in self.clients:
            if require_python_modules is not None:
                if not c.info or not c.info.allow_python:
                    continue
                if any(m not in c.info.python_modules for m in require_python_modules):
                    continue
            eligible.append(c)
        if not eligible:
            return None
        with self._rr_lock:
            c = eligible[self._rr_idx % len(eligible)]
            self._rr_idx += 1
            return c

    def map_jobs(
        self,
        items: list[Any],
        fn: Callable[[RenderClient, Any], Any],
        *,
        max_workers: int | None = None,
        fallback_fn: Callable[[Any, Exception], Any] | None = None,
        local_fn: Callable[[Any], Any] | None = None,
        local_slots: int = 0,
        weight_fn: Callable[[Any], float] | None = None,
        eta_tail_guard: bool = True,
        clients: list[RenderClient] | None = None,
    ) -> list[Any]:
        """Distribute jobs dynamically across LAN workers and (optionally) local CPU slots.

        Features:
        - Dynamic work-stealing: faster servers automatically pull proportionally more jobs.
        - LPT ordering: when weight_fn is provided, heaviest jobs start first so tails align.
        - ETA-aware tail guard: tracks measured throughput (weight/sec) per node and prevents
          a slower node from grabbing the final job(s) when a faster node will finish them sooner.
        - Automatic failover: failed jobs on one LAN worker re-queue to other workers, then fallback_fn.
        """
        if not items:
            return []

        active_clients = list(clients) if clients is not None else list(self.clients)
        use_local = local_fn is not None and local_slots > 0
        if not active_clients and not use_local:
            raise ValueError("map_jobs requires at least one remote client or local_fn with local_slots > 0")

        results: list[Any] = [None] * len(items)
        errors: list[BaseException] = []
        cond = threading.Condition()

        # Entry: (orig_idx, item, weight, tried_node_keys)
        pending: list[tuple[int, Any, float, set[str]]] = []
        for idx, item in enumerate(items):
            w = float(weight_fn(item)) if weight_fn is not None else 1.0
            pending.append((idx, item, max(0.01, w), set()))
        if weight_fn is not None:
            pending.sort(key=lambda t: -t[2])

        remaining = len(items)
        remote_keys = {f"r:{id(c)}" for c in active_clients}

        # Build slot list: (node_key, RenderClient | None)
        slots: list[tuple[str, RenderClient | None]] = []
        node_caps: dict[str, int] = {}
        for c in active_clients:
            nk = f"r:{id(c)}"
            cap = max(1, c.info.max_jobs if c.info else 1)
            node_caps[nk] = cap
            slots.extend([(nk, c)] * cap)
        if use_local:
            nk_loc = "local"
            node_caps[nk_loc] = local_slots
            slots.extend([(nk_loc, None)] * local_slots)
        if max_workers and max_workers > 0:
            slots = slots[:max_workers]

        # Per-node speed tracking: weight completed & wall seconds spent
        node_weight: dict[str, float] = {}
        node_secs: dict[str, float] = {}
        active_ends: dict[str, list[float]] = {}
        dead_nodes: set[str] = set()

        def _rate(nk: str) -> float | None:
            secs = node_secs.get(nk, 0.0)
            if secs <= 0.0:
                return None
            return node_weight.get(nk, 0.0) / secs

        def _should_yield_tail(my_nk: str, task_w: float, tried: set[str]) -> bool:
            if not eta_tail_guard or len(pending) > sum(node_caps.values()):
                return False
            my_r = _rate(my_nk)
            if my_r is None or my_r <= 0.0:
                return False
            my_est = task_w / my_r
            now = time.monotonic()
            for other_nk, cap in node_caps.items():
                if other_nk == my_nk or other_nk in dead_nodes or other_nk in tried:
                    continue
                other_r = _rate(other_nk)
                if other_r is None or other_r <= my_r * 1.15:
                    continue
                ends = active_ends.get(other_nk, [])
                if len(ends) < cap:
                    soonest_wait = 0.0
                else:
                    soonest_wait = min((max(0.0, et - now) for et in ends), default=0.0)
                if soonest_wait + (task_w / other_r) < my_est * 0.92:
                    return True
            return False

        def _slot_loop(node_key: str, client: RenderClient | None) -> None:
            nonlocal remaining
            while True:
                task = None
                est_end = 0.0
                with cond:
                    while True:
                        if remaining <= 0 or errors:
                            return
                        if not pending:
                            cond.wait(timeout=0.1)
                            continue
                        pick_i = None
                        for i, (_, _, _, tried) in enumerate(pending):
                            if node_key not in tried:
                                pick_i = i
                                break
                        if pick_i is None:
                            cond.wait(timeout=0.1)
                            continue
                        if _should_yield_tail(node_key, pending[pick_i][2], pending[pick_i][3]):
                            cond.wait(timeout=0.15)
                            continue
                        task = pending.pop(pick_i)
                        my_r = _rate(node_key)
                        est_dur = (task[2] / my_r) if (my_r and my_r > 0) else 5.0
                        est_end = time.monotonic() + est_dur
                        active_ends.setdefault(node_key, []).append(est_end)
                        break

                idx, item, w, tried = task
                t0 = time.monotonic()
                try:
                    if client is not None:
                        res = fn(client, item)
                    else:
                        assert local_fn is not None
                        res = local_fn(item)
                    dt = max(0.05, time.monotonic() - t0)
                    with cond:
                        results[idx] = res
                        remaining -= 1
                        node_weight[node_key] = node_weight.get(node_key, 0.0) + w
                        node_secs[node_key] = node_secs.get(node_key, 0.0) + dt
                        ends = active_ends.get(node_key)
                        if ends and est_end in ends:
                            ends.remove(est_end)
                        cond.notify_all()
                except Exception as exc:
                    with cond:
                        ends = active_ends.get(node_key)
                        if ends and est_end in ends:
                            ends.remove(est_end)
                    tried.add(node_key)
                    if client is not None:
                        # Try another remote worker (or local slot if enabled)
                        avail_targets = set(remote_keys) | ({"local"} if use_local else set())
                        if tried < avail_targets:
                            print(
                                f"[LAN] Re-queueing job #{idx} after error on "
                                f"{client.host}:{client.port}: {exc}",
                                flush=True,
                            )
                            with cond:
                                pending.append((idx, item, w, tried))
                                cond.notify_all()
                            continue
                        if fallback_fn is not None:
                            try:
                                res = fallback_fn(item, exc)
                                with cond:
                                    results[idx] = res
                                    remaining -= 1
                                    cond.notify_all()
                                continue
                            except Exception as fb_exc:
                                with cond:
                                    errors.append(fb_exc)
                                    remaining = 0
                                    cond.notify_all()
                                return
                    else:
                        # Local worker failed; if a remote worker hasn't tried it yet, hand it off
                        if tried < remote_keys:
                            print(f"[LOCAL] Re-queueing job #{idx} to LAN after local error: {exc}", flush=True)
                            with cond:
                                dead_nodes.add(node_key)
                                pending.append((idx, item, w, tried))
                                cond.notify_all()
                            return
                    with cond:
                        errors.append(exc)
                        remaining = 0
                        cond.notify_all()
                    return

        threads = [threading.Thread(target=_slot_loop, args=s, daemon=True) for s in slots]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        if errors:
            raise errors[0]
        return results


def parse_worker_spec(spec: str) -> tuple[str, int]:
    spec = spec.strip()
    if ":" in spec:
        host, port_s = spec.rsplit(":", 1)
        return host.strip(), int(port_s)
    return spec, DEFAULT_HTTP_PORT


def get_pool_or_none(
    *,
    mode: str = "auto",
    worker_specs: list[str] | None = None,
    token: str | None = None,
    discovery_timeout: float = 1.2,
    include_localhost: bool = False,
) -> RenderPool | None:
    """Resolve a RenderPool based on mode ('auto'|'remote'|'local') and explicit/env/discovered workers."""
    if mode == "local":
        return None

    cfg = load_config()
    effective_token = cfg["token"] if token is None else token

    specs = list(worker_specs or [])
    env_workers = os.environ.get("LAN_RENDER_WORKERS") or os.environ.get("LAN_RENDER_WORKER") or ""
    if not specs and env_workers.strip():
        specs = [s.strip() for s in env_workers.split(",") if s.strip()]

    clients: list[RenderClient] = []
    if specs:
        for sp in specs:
            host, port = parse_worker_spec(sp)
            c = RenderClient(host, port, token=effective_token)
            try:
                c.health(timeout=4.0)
                clients.append(c)
            except Exception as exc:
                print(f"[LAN] Worker {host}:{port} unavailable: {exc}", flush=True)
    else:
        discovered = discover_workers(
            timeout=discovery_timeout,
            discovery_port=int(cfg["discovery_port"]),
            include_localhost=include_localhost,
        )
        for w in discovered:
            c = RenderClient(w.host, w.port, token=effective_token)
            try:
                c.health(timeout=4.0)
                clients.append(c)
            except Exception as exc:
                print(f"[LAN] Found {w.name} ({w.host}:{w.port}) but auth/health failed: {exc}", flush=True)

    if clients:
        return RenderPool(clients)

    if mode == "remote":
        raise RuntimeError(
            "No LAN Render Worker found! Make sure start_worker.bat is running on the second PC "
            "and Windows Firewall allows UDP 45871 / TCP 45872 (or pass --worker IP:45872)."
        )
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="LAN Render Worker discovery & diagnostic CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_disc = sub.add_parser("discover", help="Discover render workers on the local network")
    p_disc.add_argument("--timeout", type=float, default=1.5)
    p_disc.add_argument("--localhost", action="store_true", help="Also probe 127.0.0.1")
    p_disc.add_argument("--token", default=None, help="Verify auth token via /health")

    p_ping = sub.add_parser("ping", help="Check a specific worker host:port")
    p_ping.add_argument("worker", help="host:port (e.g. 192.168.1.50:45872)")
    p_ping.add_argument("--token", default=None)

    args = parser.parse_args()
    if args.cmd == "discover":
        workers = discover_workers(timeout=args.timeout, include_localhost=args.localhost)
        if not workers:
            print("No LAN render workers found.")
            return
        print(f"Found {len(workers)} worker(s):")
        for w in workers:
            hw = ", ".join(w.hw_encoders) if w.hw_encoders else "CPU only"
            mods = ", ".join(w.python_modules) if w.python_modules else "stdlib"
            print(
                f"  - {w.name} @ {w.host}:{w.port} | {w.cpus}T / {w.max_jobs} parallel jobs | "
                f"GPU: {hw} | Python: {'on' if w.allow_python else 'off'} ({mods}) | {w.rtt_ms:.1f} ms"
            )
            c = RenderClient(w.host, w.port, token=args.token)
            try:
                c.health(timeout=3.0)
                print("    Auth & /health: OK")
            except Exception as exc:
                print(f"    Auth & /health: FAILED ({exc})")
    elif args.cmd == "ping":
        host, port = parse_worker_spec(args.worker)
        c = RenderClient(host, port, token=args.token)
        info = c.health(timeout=4.0)
        print(json.dumps(dataclasses.asdict(info), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
