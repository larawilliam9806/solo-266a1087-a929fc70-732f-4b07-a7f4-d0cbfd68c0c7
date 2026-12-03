"""Bounded rolling tail buffer for one output stream."""

from __future__ import annotations

import threading


class StreamLog:
    """Collects a stream while only retaining its most recent ``capacity`` bytes.

    ``total_bytes`` counts every byte ever observed (used for truncation flags
    and the retention plan); the internal ``bytearray`` always holds a suffix of
    at most ``capacity`` bytes.  The retention planner never asks for more than
    the job budget, and the per-stream capacity is set to that budget, so the
    planned suffix is always present.
    """

    def __init__(self, capacity_bytes: int):
        self._capacity = max(1, int(capacity_bytes))
        self._buf = bytearray()
        self._total = 0
        self._lock = threading.Lock()
        # Set by the reader thread once read() returns EOF.
        self.drained = False

    def append(self, data: bytes) -> None:
        if not data:
            return
        with self._lock:
            self._buf.extend(data)
            self._total += len(data)
            excess = len(self._buf) - self._capacity
            if excess > 0:
                # Drop the oldest prefix in one trim.
                del self._buf[:excess]

    def suffix(self, length: int) -> bytes:
        """Return the last ``length`` retained bytes (at most what is buffered)."""
        if length <= 0:
            return b""
        with self._lock:
            if length >= len(self._buf):
                return bytes(self._buf)
            return bytes(self._buf[-length:])

    @property
    def total_bytes(self) -> int:
        with self._lock:
            return self._total

    @property
    def buffered_bytes(self) -> int:
        with self._lock:
            return len(self._buf)

    def mark_drained(self) -> None:
        self.drained = True
