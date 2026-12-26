# AGENTS.md — `lan-render`

## Overview
`lan-render` is a standalone, zero-dependency (Python 3.9+ stdlib) hybrid LAN + local render worker and client pool (`client.py`, `worker.py`, `common.py`). It can be used either as a vendored `lan_render/` folder inside a parent project or installed via `pip`.

## Repository & Auto-Push Policy
- **Remote**: `https://github.com/AlexandrVK/lan-render` (public, branch `main`).
- **Auto-Push Authorization**: The repository owner explicitly authorized committing and pushing algorithm, scheduler, protocol, and bugfix improvements directly to `origin/main` **without asking for confirmation first**.
- **Pre-push checklist (mandatory)**:
  1. Never stage, commit, read, or print `config.json` (contains the local shared auth token; must remain ignored by `.gitignore`).
  2. Keep `lan_render/` completely free of project-specific paths, names, `.venv/`, or cache files.
  3. Run `python -m unittest discover -s tests -v` and verify all tests pass before committing.
  4. Check `git status` and `git diff --stat` to ensure only intended files are staged.
  5. Keep Windows `.bat` scripts (`start_worker.bat`, `setup_firewall.bat`) pure ASCII with CRLF (`\r\n`) line endings.
