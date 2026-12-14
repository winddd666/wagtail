"""Offline regression tests for byte-cursor pagination of job log text."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from wagtail.ring_buffer import RingBuffer
from wagtail.worker.runtime import PythonWorker


class RingLogUtf8Tests(unittest.TestCase):
    def test_valid_page_boundaries_keep_cjk_and_emoji(self):
        text = "A中😀文B"
        encoded = text.encode()
        ring = RingBuffer()
        ring.append(encoded)
        offset, seen, offsets = 0, [], []
        while offset < len(encoded):
            result = ring.read_from(offset, max_bytes=5)
            seen.append(result["chunk"])
            next_offset = result["next_offset"]
            self.assertGreater(next_offset, offset)
            self.assertLessEqual(next_offset - offset, 5)
            offsets.append(next_offset)
            offset = next_offset
        self.assertEqual("".join(seen), text)
        self.assertEqual(offsets, [4, 8, 12])

    def test_complete_malformed_tail_and_tiny_budget_advance(self):
        ring = RingBuffer()
        ring.append(b"\xff" + "中".encode() + b"\xf0\x9f")
        malformed = ring.read_from(0, 2)
        self.assertEqual((malformed["chunk"], malformed["next_offset"]), ("\ufffd", 1))
        tiny = ring.read_from(1, 1)
        self.assertEqual((tiny["chunk"], tiny["next_offset"]), ("\ufffd", 2))
        final = ring.read_from(4, 4)
        self.assertEqual((final["chunk"], final["next_offset"]), ("\ufffd", 6))

    def test_overwrite_keeps_offsets_and_only_replaces_lost_prefix(self):
        ring = RingBuffer(capacity=9)
        ring.append("中文😀Z".encode())
        first = ring.read_from(0, 5)
        self.assertEqual((first["offset"], first["dropped_bytes"]), (2, 2))
        self.assertEqual((first["chunk"], first["next_offset"]), ("\ufffd文", 6))
        second = ring.read_from(first["next_offset"], 5)
        self.assertEqual((second["chunk"], second["next_offset"]), ("😀Z", 11))

    def test_live_worker_defers_partial_codepoint_from_separate_file_reads(self):
        class Worker(PythonWorker):
            def __init__(self, path):
                import threading
                self._job_lock = threading.Lock()
                self._file_pos = {}
                self._rings = {}
                self.ring_bytes = 1024
                self.jobs = Mock()
                self.jobs.records = {"job": {"_path": path, "status": "running"}}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "job.log"
            encoded = "中".encode()
            path.write_bytes(b"A" + encoded[:2])
            worker = Worker(path)
            def read(offset):
                ok, value, error = worker.execute_task({
                    "type": "job_logs", "params": {"job_id": "job", "offset": offset},
                })
                self.assertTrue(ok, error)
                return value
            first = read(0)
            self.assertEqual((first["chunk"], first["next_offset"], first["total_bytes"]),
                             ("A", 1, 3))
            self.assertEqual((read(1)["chunk"], read(1)["next_offset"]), ("", 1))
            with path.open("ab") as stream:
                stream.write(encoded[2:] + b"\xf0\x9f")
            next_page = read(1)
            self.assertEqual((next_page["chunk"], next_page["next_offset"]), ("中", 4))
            worker.jobs.records["job"]["status"] = "failed"
            final = read(4)
            self.assertEqual((final["chunk"], final["next_offset"], final["status"]),
                             ("\ufffd", 6, "failed"))
