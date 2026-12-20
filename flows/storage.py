"""Persistência diária compartilhada e verificável para auditoria."""
from __future__ import annotations

import hashlib
import json
import os
import uuid
from pathlib import Path
from typing import Any


DATA_ROOT = Path(os.getenv("CALANGO_DATA_DIR", "/data"))


def daily_directory(reference_date: str) -> Path:
    return DATA_ROOT / reference_date


def write_json(path: Path, payload: dict[str, Any]) -> str:
    """Grava JSON de forma atômica e cria um sidecar SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, indent=2
    ).encode("utf-8")
    digest = hashlib.sha256(content).hexdigest()
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    temporary.write_bytes(content)
    temporary.replace(path)

    checksum = path.with_name(f"{path.name}.sha256")
    checksum_tmp = checksum.with_name(f".{checksum.name}.{uuid.uuid4().hex}.tmp")
    checksum_tmp.write_text(f"{digest}  {path.name}\n", encoding="utf-8")
    checksum_tmp.replace(checksum)
    return digest


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def verify_digest(path: Path, expected: str) -> bool:
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    return actual == expected
