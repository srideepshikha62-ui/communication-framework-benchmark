import os
import unittest

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.shared_memory import SharedMemoryAdapter


class SharedMemoryAdapterTests(unittest.TestCase):
    def test_lifecycle_pid_and_resource_cleanup(self) -> None:
        adapter = SharedMemoryAdapter(max_message_size=1024)
        adapter.start()
        worker = adapter._process
        region = adapter._shared_memory
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        self.assertIsNotNone(region)
        name = region.name
        self.assertTrue(os.path.exists(f"/dev/shm/{name}"))
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)
        self.assertFalse(os.path.exists(f"/dev/shm/{name}"))

    def test_small_and_sequential_messages(self) -> None:
        adapter = SharedMemoryAdapter(max_message_size=1024)
        adapter.start()
        try:
            for message in (b"first", b"second", b"third"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_large_message(self) -> None:
        adapter = SharedMemoryAdapter(max_message_size=65_536)
        adapter.start()
        try:
            message = b"x" * 65_536
            adapter.send(message)
            self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_rejects_oversized_message(self) -> None:
        adapter = SharedMemoryAdapter(max_message_size=32)
        adapter.start()
        try:
            with self.assertRaises(ValueError):
                adapter.send(b"x" * 33)
        finally:
            adapter.close()

    def test_rejects_invalid_maximum(self) -> None:
        with self.assertRaises(ValueError):
            SharedMemoryAdapter(max_message_size=0)

    def test_integrates_with_benchmark_runner(self) -> None:
        config = BenchmarkConfig(
            message_size=64, messages=4, warmup_messages=1, trials=2
        )
        results = BenchmarkRunner(lambda: SharedMemoryAdapter(64), config).run()
        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(result.latencies_ns) == 4 for result in results))
        self.assertTrue(
            all(result.messages_per_second > 0 for result in results)
        )


if __name__ == "__main__":
    unittest.main()