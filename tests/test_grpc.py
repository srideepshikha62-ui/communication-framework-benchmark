import os
import unittest

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.grpc import GRPCAdapter


class GRPCAdapterTests(unittest.TestCase):
    def test_lifecycle_pid_readiness_and_shutdown(self) -> None:
        adapter = GRPCAdapter()
        adapter.start()
        worker = adapter._process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        self.assertGreater(adapter.port, 0)
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)

    def test_small_and_sequential_messages(self) -> None:
        adapter = GRPCAdapter()
        adapter.start()
        try:
            for message in (b"first", b"second", b"third"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_large_message(self) -> None:
        adapter = GRPCAdapter()
        adapter.start()
        try:
            message = b"x" * 65_536
            adapter.send(message)
            self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_repeated_trials_and_runner_integration(self) -> None:
        config = BenchmarkConfig(
            message_size=64, messages=4, warmup_messages=1, trials=2
        )
        results = BenchmarkRunner(GRPCAdapter, config).run()
        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(result.latencies_ns) == 4 for result in results))
        self.assertTrue(all(result.messages_per_second > 0 for result in results))

    def test_invalid_port(self) -> None:
        with self.assertRaises(ValueError):
            GRPCAdapter(port=65_536)


if __name__ == "__main__":
    unittest.main()