"""Raw API responses on disk: stored once, never changed, each with a sidecar that proves it."""

import gzip
import hashlib
import json
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class RawEntry:
    dataset: str
    request_key: str
    path: Path
    meta: dict[str, Any]

    def body(self) -> bytes:
        """The response as received. Raises if the file no longer matches its hash."""
        content = gzip.decompress(self.path.read_bytes())
        if hashlib.sha256(content).hexdigest() != self.meta["sha256"]:
            raise ValueError(f"raw file does not match its sidecar hash: {self.path}")
        return content

    def records(self) -> list[Any]:
        return records_of(json.loads(self.body()))


def records_of(parsed: Any) -> list[Any]:
    """Stream endpoints return an array; the others wrap it in {"metadata": ..., "data": [...]}."""
    records = parsed.get("data") if isinstance(parsed, dict) else parsed
    if not isinstance(records, list):
        raise ValueError("response holds no list of records")
    return records


class RawStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def entries(self, dataset: str) -> Iterator[RawEntry]:
        """All complete entries, in path order. A body without a sidecar is an aborted write."""
        for sidecar in sorted((self.root / dataset).glob("*/*.meta.json")):
            meta = json.loads(sidecar.read_text("utf-8"))
            body = sidecar.with_name(sidecar.name.replace(".meta.json", ".json.gz"))
            yield RawEntry(dataset, meta["request_key"], body, meta)

    def newest(self, dataset: str, request_key: str) -> RawEntry | None:
        folder = self.root / dataset / request_key
        sidecars = sorted(folder.glob("*.meta.json"))
        if not sidecars:
            return None
        meta = json.loads(sidecars[-1].read_text("utf-8"))
        body = sidecars[-1].with_name(sidecars[-1].name.replace(".meta.json", ".json.gz"))
        return RawEntry(dataset, request_key, body, meta)

    def put(
        self,
        dataset: str,
        request_key: str,
        url: str,
        params: dict[str, Any],
        body: bytes,
        fetched_at: datetime,
    ) -> RawEntry:
        record_count = len(records_of(json.loads(body)))
        folder = self.root / dataset / request_key
        folder.mkdir(parents=True, exist_ok=True)
        stem = fetched_at.strftime("%Y%m%dT%H%M%S%fZ")
        path = folder / f"{stem}.json.gz"
        meta = {
            "dataset": dataset,
            "request_key": request_key,
            "url": url,
            "params": params,
            "fetched_at": fetched_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "sha256": hashlib.sha256(body).hexdigest(),
            "bytes": len(body),
            "record_count": record_count,
        }
        # The sidecar is written last: an entry exists only when both files are complete.
        _write_atomically(path, gzip.compress(body, mtime=0))
        _write_atomically(folder / f"{stem}.meta.json", json.dumps(meta, indent=1).encode())
        return RawEntry(dataset, request_key, path, meta)


def _write_atomically(path: Path, content: bytes) -> None:
    temporary = path.with_name(path.name + ".part")
    temporary.write_bytes(content)
    os.replace(temporary, path)
