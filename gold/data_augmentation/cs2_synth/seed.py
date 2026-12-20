from __future__ import annotations

from dataclasses import dataclass
import hashlib
import random


@dataclass(frozen=True)
class SeedManager:
    """Derive deterministic RNG streams from one run seed."""

    seed: int

    def derive_seed(self, namespace: str) -> int:
        if not namespace:
            raise ValueError("namespace must be non-empty.")
        payload = f"{self.seed}:{namespace}".encode("utf-8")
        digest = hashlib.sha256(payload).digest()
        return int.from_bytes(digest[:8], "big", signed=False)

    def rng(self, namespace: str) -> random.Random:
        return random.Random(self.derive_seed(namespace))
