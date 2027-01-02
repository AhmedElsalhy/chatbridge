"""Local-disk media store with age-based cleanup (run periodically by
the Celery Beat task)."""
from __future__ import annotations

import re
import time
import uuid
from pathlib import Path


class LocalMediaStore:
    """Implements the core MediaStore protocol."""

    def __init__(self, root: str | Path) -> None:
        """Create the media root directory if needed."""
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def save(self, filename: str, data: bytes) -> str:
        """Store media bytes under a unique safe filename; return its path."""
        safe = re.sub(r"[^A-Za-z0-9._-]", "_", Path(filename).name) or "file"
        path = self._root / f"{uuid.uuid4().hex}_{safe}"
        path.write_bytes(data)
        return str(path)

    def delete_older_than(self, days: int) -> int:
        """Delete media older than `days`, incoming and outgoing."""
        cutoff = time.time() - days * 86400
        removed = 0
        for path in self._root.rglob("*"):
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink()
                removed += 1
        return removed
