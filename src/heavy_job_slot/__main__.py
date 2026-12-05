"""Allow running as ``python -m heavy_job_slot``."""

from __future__ import annotations

from heavy_job_slot.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
