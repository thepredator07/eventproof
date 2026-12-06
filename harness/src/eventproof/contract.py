"""Event contract shared by the manifest, the workload producer and the oracle."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from enum import StrEnum


class Expected(StrEnum):
    APPLIED = "APPLIED"
    QUARANTINED = "QUARANTINED"  # poison: must end in the DLQ with its identity preserved


@dataclass(frozen=True)
class ManifestEvent:
    run_id: str
    event_id: str
    account_id: str
    seq: int
    type: str  # DEPOSIT | WITHDRAW
    amount_cents: int
    expected: Expected
    scheduled_at_ms: int
    poison: bool = False

    @property
    def signed_amount(self) -> int:
        return self.amount_cents if self.type == "DEPOSIT" else -self.amount_cents

    def body(self) -> bytes:
        """Canonical Kafka value. Poison events are a truncated write: valid prefix, cut mid-object."""
        fields = {
            "run_id": self.run_id,
            "event_id": self.event_id,
            "account_id": self.account_id,
            "seq": self.seq,
            "type": self.type,
            "amount_cents": self.amount_cents,
        }
        full = json.dumps(fields, separators=(",", ":"), sort_keys=True).encode()
        if self.poison:
            return full[: len(full) * 3 // 5]
        return full

    def payload_hash(self) -> str:
        return hashlib.sha256(self.body()).hexdigest()

    def headers(self) -> list[tuple[str, bytes]]:
        return [
            ("run_id", self.run_id.encode()),
            ("event_id", self.event_id.encode()),
            ("payload_hash", self.payload_hash().encode()),
        ]

    def to_json(self) -> str:
        d = asdict(self)
        d["expected"] = self.expected.value
        return json.dumps(d, separators=(",", ":"))

    @staticmethod
    def from_json(line: str) -> ManifestEvent:
        d = json.loads(line)
        d["expected"] = Expected(d["expected"])
        return ManifestEvent(**d)
