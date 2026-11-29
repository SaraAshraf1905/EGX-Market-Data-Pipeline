"""Make the project modules importable in tests (no install needed)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for sub in ("src/transformation", "kafka-live-ingestion/src"):
    sys.path.insert(0, str(ROOT / sub))
