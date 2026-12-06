import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

CONFIG = Path(__file__).resolve().parents[3] / "config/multiframe_model_v3.json"
HORIZONS = (60, 240, 1440)
SYMBOLS = ("BTC", "ETH", "SOL")


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write(path, value):
    def encode(item):
        if isinstance(item, datetime):
            return item.isoformat()
        if isinstance(item, np.generic):
            return item.item()
        raise TypeError(type(item))
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, default=encode, allow_nan=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def sha(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def minute(t):
    return int(t.timestamp() // 60)


def utc(t):
    return datetime.fromtimestamp(int(t) * 60, UTC)

