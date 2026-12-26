"""Example: split a Python frame-rendering task into parallel chunks across LAN + local CPU."""
from __future__ import annotations

import argparse
import pathlib
import subprocess
import sys

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT.parent))


def render_slice(out_mp4: pathlib.Path, total_frames: int, frame_start: int, frame_end: int) -> None:
    """Worker entrypoint: render a slice of frames [frame_start, frame_end) to MP4."""
    import numpy as np

    w, h, fps = 1280, 720, 24
    out_mp4.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        "ffmpeg", "-y", "-v", "error",
        "-f", "rawvideo", "-vcodec", "rawvideo",
        "-s", f"{w}x{h}", "-pix_fmt", "rgb24", "-r", str(fps), "-i", "-",
        "-c:v", "libx264", "-profile:v", "high", "-level", "4.1",
        "-crf", "18", "-preset", "fast", "-pix_fmt", "yuv420p",
        "-video_track_timescale", "24000",
        str(out_mp4),
    ]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE)
    assert proc.stdin is not None
    xs = np.linspace(0.0, 1.0, w, dtype=np.float32)[None, :]
    ys = np.linspace(0.0, 1.0, h, dtype=np.float32)[:, None]

    for fi in range(frame_start, frame_end):
        t = fi / max(1, total_frames - 1)
        r = (255.0 * (0.5 + 0.5 * np.sin(6.28 * (xs + t)))).astype(np.uint8)
        g = (255.0 * (0.5 + 0.5 * np.cos(6.28 * (ys - t)))).astype(np.uint8)
        b = np.full((h, w), int(255 * t), dtype=np.uint8)
        frame = np.stack([np.broadcast_to(r, (h, w)), np.broadcast_to(g, (h, w)), b], axis=-1)
        proc.stdin.write(frame.tobytes())

    proc.stdin.close()
    if proc.wait() != 0:
        raise RuntimeError("FFmpeg encode failed")


def main() -> None:
    parser = argparse.ArgumentParser(description="Chunked hybrid Python render example")
    parser.add_argument("--out", type=pathlib.Path, default=pathlib.Path("gradient_demo.mp4"))
    parser.add_argument("--frames", type=int, default=240)
    parser.add_argument("--mode", choices=["auto", "remote", "local"], default="auto")
    # Internal flags invoked on LAN workers / local subprocesses
    parser.add_argument("--worker-slice", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--start", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--end", type=int, default=240, help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.worker_slice:
        render_slice(args.out, args.frames, args.start, args.end)
        return

    from lan_render import default_local_slots, get_pool_or_none

    pool = get_pool_or_none(mode=args.mode)
    py_clients = [
        c for c in (pool.clients if pool else [])
        if c.info and c.info.allow_python and "numpy" in c.info.python_modules
    ]
    local_slots = 0 if args.mode == "remote" else default_local_slots()
    remote_slots = sum(max(1, c.info.max_jobs if c.info else 1) for c in py_clients)
    total_slots = max(1, remote_slots + local_slots)
    n_chunks = max(total_slots * 3, 6)

    this_script = pathlib.Path(__file__).resolve()
    tmp_dir = args.out.parent / ".chunks_tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    chunks = [
        (i, (args.frames * i) // n_chunks, (args.frames * (i + 1)) // n_chunks, tmp_dir / f"c{i:02d}.mp4")
        for i in range(n_chunks)
    ]

    def _local(item):
        _, fs, fe, cpath = item
        subprocess.run(
            [sys.executable, str(this_script), "--worker-slice",
             "--frames", str(args.frames), "--start", str(fs), "--end", str(fe), "--out", str(cpath)],
            check=True,
        )

    def _remote(client, item):
        idx, fs, fe, cpath = item
        client.run_python_job(
            job_id=f"demo_c{idx:02d}",
            script_path=this_script,
            args=["--worker-slice", "--frames", str(args.frames), "--start", str(fs), "--end", str(fe), "--out", "{out}"],
            out_path=cpath,
        )

    try:
        if pool and py_clients:
            print(f"Pool: {pool.summary(local_slots=local_slots)} ({n_chunks} chunks)")
            pool.map_jobs(
                chunks,
                _remote,
                clients=py_clients,
                local_fn=_local if local_slots > 0 else None,
                local_slots=local_slots,
                fallback_fn=(lambda it, _e: _local(it)) if args.mode == "auto" else None,
                weight_fn=lambda it: float(it[2] - it[1]),
                eta_tail_guard=True,
            )
        else:
            for ch in chunks:
                _local(ch)

        lst = tmp_dir / "concat.txt"
        lst.write_text("\n".join(f"file '{c[3].as_posix()}'" for c in chunks), encoding="utf-8")
        subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-f", "concat", "-safe", "0", "-i", str(lst), "-c", "copy", str(args.out)],
            check=True,
        )
        print(f"Ready: {args.out}")
    finally:
        for _, _, _, cpath in chunks:
            cpath.unlink(missing_ok=True)
        (tmp_dir / "concat.txt").unlink(missing_ok=True)
        try:
            tmp_dir.rmdir()
        except OSError:
            pass


if __name__ == "__main__":
    main()
