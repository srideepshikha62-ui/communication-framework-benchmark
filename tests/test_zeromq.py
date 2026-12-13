import os
import unittest

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.zeromq import ZeroMQAdapter


class ZeroMQAdapterTests(unittest.TestCase):
    def test_lifecycle_pid_and_clean_shutdown(self) -> None:
        adapter = ZeroMQAdapter()
        adapter.start()
        worker = adapter._process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)

    def test_small_and_sequential_messages(self) -> None:
        adapter = ZeroMQAdapter()
        adapter.start()
        try:
            for message in (b"first", b"second", b"third"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_large_message(self) -> None:
        adapter = ZeroMQAdapter()
        adapter.start()
        try:
            message = b"x" * 65_536
            adapter.send(message)
            self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_integrates_with_benchmark_runner_and_repeated_trials(self) -> None:
        config = BenchmarkConfig(
            message_size=64, messages=4, warmup_messages=1, trials=2
        )
        results = BenchmarkRunner(ZeroMQAdapter, config).run()
        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(result.latencies_ns) == 4 for result in results))
        self.assertTrue(all(result.messages_per_second > 0 for result in results))


if __name__ == "__main__":
    unittest.main()