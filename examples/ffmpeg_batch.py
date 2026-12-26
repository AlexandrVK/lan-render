"""Example: hybrid LAN + local parallel FFmpeg transcoding with RenderPool."""
from __future__ import annotations

import argparse
import os
import pathlib
import subprocess
import sys

# Allow running directly from examples/ without installing the package
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT.parent))

from lan_render import RenderClient, default_local_slots, get_pool_or_none


def build_job(src: pathlib.Path, out_dir: pathlib.Path) -> dict:
    out_path = out_dir / f"{src.stem}_1080p.mp4"
    return {
        "job_id": src.stem,
        "weight": max(1.0, src.stat().st_size / (1024 * 1024)),
        "inputs": {"src": src},
        "steps": [[
            "-i", "{in:src}",
            "-vf", "scale=1920:1080:force_original_aspect_ratio=decrease,pad=1920:1080:(ow-iw)/2:(oh-ih)/2",
            "-c:v", "libx264", "-crf", "18", "-preset", "fast", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "192k",
            "{out}",
        ]],
        "out_path": out_path,
    }


def run_local(job: dict, local_slots: int) -> None:
    out_path: pathlib.Path = job["out_path"]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    threads = max(2, (os.cpu_count() or 2) // max(1, local_slots))
    for step in job["steps"]:
        args = [
            str(job["inputs"][tok[4:-1]]) if tok.startswith("{in:") else (str(out_path) if tok == "{out}" else tok)
            for tok in step
        ]
        subprocess.run(["ffmpeg", "-y", "-v", "error", "-threads", str(threads), *args], check=True)
    print(f"[DONE] {job['job_id']} [LOCAL]")


def main() -> None:
    parser = argparse.ArgumentParser(description="Batch transcode videos across LAN + local CPU")
    parser.add_argument("input_dir", type=pathlib.Path, help="Folder with .mp4 files")
    parser.add_argument("output_dir", type=pathlib.Path, help="Destination folder")
    parser.add_argument("--mode", choices=["auto", "remote", "local"], default="auto")
    parser.add_argument("--hw-encoder", action="store_true")
    args = parser.parse_args()

    sources = sorted(args.input_dir.glob("*.mp4"))
    if not sources:
        print("No .mp4 files found.")
        return

    jobs = [build_job(src, args.output_dir) for src in sources]
    pool = get_pool_or_none(mode=args.mode)
    local_slots = 0 if (args.mode == "remote" or args.hw_encoder) else default_local_slots()

    if pool:
        print(f"Pool: {pool.summary(local_slots=local_slots)}")

        def _remote(client: RenderClient, job: dict) -> None:
            sec = client.run_ffmpeg_job(
                job_id=job["job_id"],
                inputs=job["inputs"],
                steps=job["steps"],
                out_path=job["out_path"],
                use_hw_encoder=args.hw_encoder,
            )
            name = client.info.name if client.info else client.host
            print(f"[DONE] {job['job_id']} [LAN:{name} {sec:.1f}s]")

        pool.map_jobs(
            jobs,
            _remote,
            local_fn=(lambda j: run_local(j, local_slots)) if local_slots > 0 else None,
            local_slots=local_slots,
            fallback_fn=(lambda j, _exc: run_local(j, 1)) if args.mode == "auto" else None,
            weight_fn=lambda j: j["weight"],
            eta_tail_guard=True,
        )
    else:
        for job in jobs:
            run_local(job, 1)


if __name__ == "__main__":
    main()
