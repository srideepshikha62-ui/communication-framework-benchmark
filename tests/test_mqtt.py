import os
import unittest
import warnings

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.mqtt import MQTTAdapter


class MQTTAdapterTests(unittest.TestCase):
    def test_start_has_no_fork_after_thread_warning(self) -> None:
        with warnings.catch_warnings(record=True) as captured:
            warnings.simplefilter("always")
            adapter = MQTTAdapter()
            adapter.start()
            adapter.close()
        warning_text = " ".join(str(item.message) for item in captured)
        self.assertNotIn("fork() may lead to deadlocks", warning_text)

    def test_lifecycle_pid_and_graceful_shutdown(self) -> None:
        adapter = MQTTAdapter()
        adapter.start()
        worker = adapter._process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)

    def test_small_and_sequential_messages(self) -> None:
        adapter = MQTTAdapter()
        adapter.start()
        try:
            for message in (b"first", b"second", b"third"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_large_message(self) -> None:
        adapter = MQTTAdapter()
        adapter.start()
        try:
            message = b"x" * 65_536
            adapter.send(message)
            self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_unique_topics_and_repeated_trials(self) -> None:
        first = MQTTAdapter()
        second = MQTTAdapter()
        self.assertNotEqual(first.request_topic, second.request_topic)
        self.assertNotEqual(first.response_topic, second.response_topic)
        first.close()
        second.close()

        config = BenchmarkConfig(
            message_size=64, messages=4, warmup_messages=1, trials=2
        )
        results = BenchmarkRunner(MQTTAdapter, config).run()
        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(result.latencies_ns) == 4 for result in results))
        self.assertTrue(all(result.messages_per_second > 0 for result in results))


if __name__ == "__main__":
    unittest.main()