"""Local queue selection only. A ticket never confers storage capacity."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from itertools import accumulate

from .errors import require
from .models import check_int, valid_text


@dataclass(frozen=True, slots=True)
class QueuePolicy:
    """Choose the start queue for each free slot, preserving priority within queues."""

    strategy: str
    queues: Sequence[str]
    weights: Sequence[int] | None = None

    def __post_init__(self) -> None:
        require(self.strategy in ("strict", "round_robin", "weighted"))
        names = self.queues
        require(
            isinstance(names, (list, tuple))
            and 1 <= len(names) <= 64
            and all(valid_text(name) for name in names)
            and len(set(names)) == len(names)
        )
        object.__setattr__(self, "queues", tuple(names))
        if self.strategy == "weighted":
            weights = self.weights
            require(isinstance(weights, (list, tuple)) and len(weights) == len(names))
            object.__setattr__(
                self, "weights", tuple(check_int(w, maximum=64) for w in weights)
            )
        else:
            require(self.weights is None)


class QueueCursor:
    """Single event loop; both operations are synchronous and never span driver I/O."""

    def __init__(self, policy: QueuePolicy):
        self._ends = tuple(accumulate(policy.weights or [1] * len(policy.queues)))
        self._strict = policy.strategy == "strict"
        self._turn = 0

    def reserve(self) -> tuple[int, int]:
        if self._strict:
            return 0, 0
        turn = self._turn
        self._turn += 1
        return turn, bisect_right(self._ends, turn % self._ends[-1])

    def won_after_hole(self, turn: int, winner: int) -> None:
        # Compare absolute turns, not wrapped offsets: an older in-flight
        # request cannot rewind the cursor even after a complete cycle.
        if not self._strict and self._turn == turn + 1:
            width = self._ends[-1]
            start = self._ends[winner - 1] if winner else 0
            self._turn += (start - turn) % width
