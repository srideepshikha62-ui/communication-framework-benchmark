import os
import multiprocessing
import unittest
from unittest.mock import patch

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.nats import NATSAdapter, _worker_entry


async def _raise_worker_failure(*args) -> None:
    raise RuntimeError("intentional worker failure")


class NATSAdapterTests(unittest.TestCase):
    def test_unexpected_worker_failure_has_nonzero_exit_code(self) -> None:
        context = multiprocessing.get_context("fork")
        parent_ready = context.Event()
        child_subscribed = context.Event()
        with patch("protocols.nats._serve_nats", new=_raise_worker_failure):
            worker = context.Process(
                target=_worker_entry,
                args=(
                    "nats://invalid",
                    "request",
                    "response",
                    "ready",
                    "stop",
                    "stop-ack",
                    parent_ready,
                    child_subscribed,
                ),
            )
            worker.start()
            worker.join(timeout=2)
        self.assertFalse(worker.is_alive())
        self.assertNotEqual(worker.exitcode, 0)

    def test_lifecycle_pid_and_graceful_shutdown(self) -> None:
        adapter = NATSAdapter()
        adapter.start()
        worker = adapter._process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)

    def test_small_and_sequential_messages(self) -> None:
        adapter = NATSAdapter()
        adapter.start()
        try:
            for message in (b"first", b"second", b"third"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_large_message(self) -> None:
        adapter = NATSAdapter()
        adapter.start()
        try:
            message = b"x" * 65_536
            adapter.send(message)
            self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_unique_subjects_and_repeated_trials(self) -> None:
        first = NATSAdapter()
        second = NATSAdapter()
        self.assertNotEqual(first.request_subject, second.request_subject)
        self.assertNotEqual(first.response_subject, second.response_subject)
        first.close()
        second.close()

        config = BenchmarkConfig(
            message_size=64, messages=4, warmup_messages=1, trials=2
        )
        results = BenchmarkRunner(NATSAdapter, config).run()
        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(result.latencies_ns) == 4 for result in results))
        self.assertTrue(all(result.messages_per_second > 0 for result in results))


if __name__ == "__main__":
    unittest.main()