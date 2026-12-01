"""Observability: a single append-only log of structured records."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Iterator, List, Optional


@dataclass
class Record:
    seq: int
    fields: Dict[str, Any]

    @property
    def kind(self) -> str:
        return self.fields["kind"]

    @property
    def t(self) -> float:
        return self.fields["t"]

    def __getattr__(self, name: str) -> Any:
        try:
            return self.__dict__["fields"][name]
        except KeyError as exc:  # pragma: no cover - defensive
            raise AttributeError(name) from exc

    def to_dict(self) -> dict:
        return {"seq": self.seq, **self.fields}

    def __str__(self) -> str:
        ignored = {"seq", "kind", "t"}
        extras = " ".join(
            f"{k}={v}" for k, v in self.fields.items() if k not in ignored
        )
        return f"{self.seq:04d} t={self.t:<10.2f} {self.__dict__['fields']['kind']} {extras}"


class Recorder:
    """Collects everything the cluster reports, in event order."""

    def __init__(self) -> None:
        self.records: List[Record] = []
        self._seq = 0

    def add(self, **fields: Any) -> Record:
        self._seq += 1
        rec = Record(self._seq, fields)
        self.records.append(rec)
        return rec

    # ---- queries ----------------------------------------------------------
    def filter(
        self, kind: Optional[str] = None, **attrs: Any
    ) -> List[Record]:
        out = []
        for rec in self.records:
            if kind is not None and rec.kind != kind:
                continue
            if any(rec.fields.get(k) != v for k, v in attrs.items()):
                continue
            out.append(rec)
        return out

    def find(self, kind: str, **attrs: Any) -> Optional[Record]:
        for rec in self.records:
            if rec.kind == kind and all(rec.fields.get(k) == v for k, v in attrs.items()):
                return rec
        return None

    def kinds(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for rec in self.records:
            counts[rec.kind] = counts.get(rec.kind, 0) + 1
        return counts

    def stream_log(self, stream_id: str) -> List[Record]:
        return [r for r in self.records if r.fields.get("stream_id") == stream_id]

    # ---- export ------------------------------------------------------------
    def to_json_lines(self) -> str:
        return "\n".join(
            json.dumps(rec.to_dict(), sort_keys=True, separators=(",", ":"))
            for rec in self.records
        )

    def __iter__(self) -> Iterator[Record]:
        return iter(self.records)

    def __len__(self) -> int:
        return len(self.records)

    def __getitem__(self, index: int) -> Record:
        return self.records[index]
