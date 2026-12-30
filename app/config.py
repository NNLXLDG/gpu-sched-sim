from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.getenv("GPU_SCHEDULER_DATA_DIR", str(BASE_DIR / "data")))
DB_PATH = Path(os.getenv("GPU_SCHEDULER_DB", str(DATA_DIR / "scheduler.db")))

HEARTBEAT_TIMEOUT_SECONDS = float(os.getenv("HEARTBEAT_TIMEOUT_SECONDS", "30"))
HEARTBEAT_CHECK_INTERVAL_SECONDS = float(os.getenv("HEARTBEAT_CHECK_INTERVAL_SECONDS", "5"))
DEFAULT_NODE_COUNT = int(os.getenv("DEFAULT_NODE_COUNT", "3"))
DEFAULT_GPUS_PER_NODE = int(os.getenv("DEFAULT_GPUS_PER_NODE", "4"))
