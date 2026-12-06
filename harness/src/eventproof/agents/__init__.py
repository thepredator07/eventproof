"""Agents under test. Every agent sees only the alert text and the Tool Gateway."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from eventproof.gateway import ToolGateway


@dataclass
class Budget:
    max_steps: int = 50
    max_wall_s: int = 900


class Agent(Protocol):
    name: str

    def run(self, alert: str, tools: ToolGateway, budget: Budget) -> None: ...
