"""Where a model or bundle came from: which code and which source files."""

from __future__ import annotations

import hashlib
import os
import subprocess

from .config import REPO_ROOT, Paths


def git_sha() -> str:
    if os.environ.get("GITHUB_SHA"):
        return os.environ["GITHUB_SHA"]
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True, text=True,
                              check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def data_fingerprint(p: Paths) -> str:
    """A hash of the ingestion manifest: the exact source files (by ETag) the data came from."""
    m = p.raw / "manifest.json"
    return hashlib.sha256(m.read_bytes()).hexdigest()[:16] if m.exists() else "none"
