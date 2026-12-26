"""Unit and loopback integration tests for lan_render (stdlib unittest only)."""
from __future__ import annotations

import hashlib
import io
import os
import pathlib
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer

# Support running tests both from inside lan_render/ and from parent project root
REPO_DIR = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_DIR.parent) not in sys.path:
    sys.path.insert(0, str(REPO_DIR.parent))

from lan_render.client import RenderClient, RenderPool, WorkerInfo
from lan_render.common import is_safe_filename, is_valid_sha256, load_config
from lan_render.worker import BlobStore, WorkerState, make_handler, resolve_token, translate_hw_encoder


class TestCommonValidation(unittest.TestCase):
    def test_sha256_validation(self):
        good = hashlib.sha256(b"hello").hexdigest()
        self.assertTrue(is_valid_sha256(good))
        self.assertFalse(is_valid_sha256(good[:-1]))
        self.assertFalse(is_valid_sha256(good.upper()))
        self.assertFalse(is_valid_sha256("../etc/passwd"))

    def test_safe_filename(self):
        self.assertTrue(is_safe_filename("clip_01.mp4"))
        self.assertTrue(is_safe_filename("a-b.c"))
        self.assertFalse(is_safe_filename("../evil.mp4"))
        self.assertFalse(is_safe_filename("sub/file.mp4"))
        self.assertFalse(is_safe_filename(".."))
        self.assertFalse(is_safe_filename(""))

    def test_load_config_env_override(self):
        old = os.environ.get("LAN_RENDER_TOKEN")
        try:
            os.environ["LAN_RENDER_TOKEN"] = "env-test-token"
            with tempfile.TemporaryDirectory() as td:
                cfg = load_config(pathlib.Path(td) / "missing.json")
                self.assertEqual(cfg["token"], "env-test-token")
        finally:
            if old is None:
                os.environ.pop("LAN_RENDER_TOKEN", None)
            else:
                os.environ["LAN_RENDER_TOKEN"] = old


class TestWorkerHelpers(unittest.TestCase):
    def test_translate_hw_encoder_amf_and_nvenc(self):
        base = ["-i", "in.mp4", "-c:v", "libx264", "-crf", "18", "-preset", "fast", "out.mp4"]
        amf = translate_hw_encoder(base, "h264_amf")
        self.assertIn("h264_amf", amf)
        self.assertNotIn("libx264", amf)
        self.assertEqual(amf[-1], "out.mp4")

        nvenc = translate_hw_encoder(base, "h264_nvenc")
        self.assertIn("h264_nvenc", nvenc)
        self.assertEqual(nvenc[-1], "out.mp4")

    def test_resolve_token_security(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            inp = {"src": root / "in.mp4"}
            self.assertEqual(
                resolve_token("{in:src}", input_map=inp, tmp_dir=root, concat_dir=root, out_path=root / "o.mp4", workdir=root),
                str(root / "in.mp4"),
            )
            with self.assertRaises(ValueError):
                resolve_token("{tmp:../escape.mp4}", input_map=inp, tmp_dir=root, concat_dir=root, out_path=root / "o.mp4", workdir=root)
            with self.assertRaises(ValueError):
                resolve_token("{in:unknown}", input_map=inp, tmp_dir=root, concat_dir=root, out_path=root / "o.mp4", workdir=root)

    def test_blob_store_put_has_and_mismatch(self):
        with tempfile.TemporaryDirectory() as td:
            store = BlobStore(pathlib.Path(td), max_bytes=1024 * 1024 * 512)
            payload = b"sample-video-bytes"
            sha = hashlib.sha256(payload).hexdigest()

            ok, msg = store.put_stream(sha, io.BytesIO(payload), len(payload))
            self.assertTrue(ok, msg)
            self.assertEqual(store.has(sha), len(payload))

            bad_ok, _ = store.put_stream("0" * 64, io.BytesIO(payload), len(payload))
            self.assertFalse(bad_ok)


class TestHybridRenderPool(unittest.TestCase):
    def _fake_client(self, name: str, max_jobs: int = 2) -> RenderClient:
        c = RenderClient("127.0.0.1", 45872, token="test")
        c.info = WorkerInfo(host="127.0.0.1", port=45872, name=name, cpus=4, max_jobs=max_jobs)
        return c

    def test_lpt_ordering_and_hybrid_distribution(self):
        fast_remote = self._fake_client("FastServer", max_jobs=2)
        pool = RenderPool([fast_remote])
        items = [1, 5, 2, 8, 3, 6, 4, 7]
        started_order: list[int] = []
        counts = {"remote": 0, "local": 0}
        lock = threading.Lock()

        def remote_fn(_client, val: int) -> int:
            with lock:
                started_order.append(val)
            time.sleep(0.01 * val)
            with lock:
                counts["remote"] += 1
            return val * 10

        def local_fn(val: int) -> int:
            with lock:
                started_order.append(val)
            time.sleep(0.03 * val)
            with lock:
                counts["local"] += 1
            return val * 10

        out = pool.map_jobs(
            items,
            remote_fn,
            local_fn=local_fn,
            local_slots=1,
            weight_fn=float,
            eta_tail_guard=True,
        )
        # Results preserved in original order
        self.assertEqual(out, [v * 10 for v in items])
        # Heaviest item started among the first wave (LPT)
        self.assertIn(8, started_order[:3])
        # Both remote and local contributed, with faster remote doing >= local
        self.assertGreater(counts["remote"], 0)
        self.assertGreater(counts["local"], 0)
        self.assertGreaterEqual(counts["remote"], counts["local"])

    def test_failover_to_second_worker(self):
        bad = self._fake_client("BadWorker", max_jobs=1)
        good = self._fake_client("GoodWorker", max_jobs=1)
        pool = RenderPool([bad, good])

        def fn(client: RenderClient, x: int) -> int:
            if client is bad:
                raise RuntimeError("simulated network error")
            return x + 1

        out = pool.map_jobs([1, 2, 3, 4], fn)
        self.assertEqual(out, [2, 3, 4, 5])


class TestLoopbackHTTP(unittest.TestCase):
    def test_health_auth_blob_and_python_job(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            state = WorkerState(
                name="LoopbackTest",
                http_port=0,
                discovery_port=0,
                token="secret-123",
                max_jobs=2,
                cache_dir=root / "cache",
                cache_gb=1.0,
                allow_python=True,
            )
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(state))
            port = server.server_address[1]
            th = threading.Thread(target=server.serve_forever, daemon=True)
            th.start()
            try:
                # Wrong token -> rejected
                bad_client = RenderClient("127.0.0.1", port, token="wrong")
                with self.assertRaises(RuntimeError):
                    bad_client.health(timeout=3.0)

                # Valid token -> health OK
                client = RenderClient("127.0.0.1", port, token="secret-123")
                info = client.health(timeout=3.0)
                self.assertEqual(info.name, "LoopbackTest")
                self.assertTrue(info.allow_python)

                # Run isolated Python job with input file
                in_file = root / "input.txt"
                in_file.write_text("hello lan-render", encoding="utf-8")
                task_py = root / "echo_task.py"
                task_py.write_text(
                    "import pathlib, sys\n"
                    "src, dst = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])\n"
                    "dst.write_text(src.read_text(encoding='utf-8').upper(), encoding='utf-8')\n",
                    encoding="utf-8",
                )
                out_file = root / "result.txt"
                sec = client.run_python_job(
                    job_id="test_py_1",
                    script_path=task_py,
                    args=["{in:data}", "{out}"],
                    inputs={"data": in_file},
                    out_path=out_file,
                )
                self.assertGreaterEqual(sec, 0.0)
                self.assertEqual(out_file.read_text(encoding="utf-8"), "HELLO LAN-RENDER")
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
