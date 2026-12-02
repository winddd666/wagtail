"""Fixed-capacity byte ring buffer with monotonic offset cursor."""
from __future__ import annotations

import threading


class RingBuffer:
    """Thread-safe bounded byte buffer tracking monotonic total bytes written."""

    def __init__(self, capacity: int = 256 * 1024):
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("capacity must be a positive integer")
        self.capacity = capacity
        self._lock = threading.Lock()
        self._buf = bytearray()
        self.total_written = 0

    @property
    def base_offset(self) -> int:
        with self._lock:
            return max(0, self.total_written - len(self._buf))

    def append(self, data: bytes) -> int:
        if not data:
            with self._lock:
                return self.total_written
        with self._lock:
            self.total_written += len(data)
            if len(data) >= self.capacity:
                self._buf = bytearray(data[-self.capacity :])
            else:
                self._buf.extend(data)
                overflow = len(self._buf) - self.capacity
                if overflow > 0:
                    del self._buf[:overflow]
            return self.total_written

    def read_from(self, offset: int = 0, max_bytes: int = 16384) -> dict:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        req_offset = max(0, int(offset))
        with self._lock:
            total = self.total_written
            base = max(0, total - len(self._buf))
            if req_offset < base:
                dropped = base - req_offset
                effective_start = base
            else:
                dropped = 0
                effective_start = min(req_offset, total)
            rel_start = effective_start - base
            slice_bytes = bytes(self._buf[rel_start : rel_start + max_bytes])
        text = slice_bytes.decode("utf-8", errors="replace")
        return {
            "chunk": text,
            "offset": effective_start,
            "next_offset": effective_start + len(slice_bytes),
            "dropped_bytes": dropped,
            "total_bytes": total,
        }
