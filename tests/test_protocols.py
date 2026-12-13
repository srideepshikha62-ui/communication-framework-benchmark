import os
import unittest

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.tcp import TCPAdapter
from protocols.udp import UDPAdapter


class ProtocolAdapterTests(unittest.TestCase):
    def test_tcp_lifecycle_and_small_round_trip(self) -> None:
        adapter = TCPAdapter()
        adapter.start()
        worker = adapter._server_process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        self.assertGreater(adapter.port, 0)
        adapter.send(b"hello TCP")
        self.assertEqual(adapter.receive(), b"hello TCP")
        adapter.close()
        self.assertFalse(worker.is_alive())
        with self.assertRaises(RuntimeError):
            adapter.send(b"closed")

    def test_tcp_framing_large_and_sequential_messages(self) -> None:
        adapter = TCPAdapter()
        adapter.start()
        messages = [b"first", b"x" * 100_000, b"last"]
        try:
            for message in messages:
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_udp_lifecycle_and_small_round_trip(self) -> None:
        adapter = UDPAdapter()
        adapter.start()
        worker = adapter._server_process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        self.assertGreater(adapter.port, 0)
        adapter.send(b"hello UDP")
        self.assertEqual(adapter.receive(), b"hello UDP")
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(worker.exitcode, 0)
        with self.assertRaises(RuntimeError):
            adapter.send(b"closed")

    def test_udp_large_and_sequential_datagrams(self) -> None:
        adapter = UDPAdapter()
        adapter.start()
        messages = [b"first", b"y" * 60_000, b"last"]
        try:
            for message in messages:
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_udp_rejects_oversized_message(self) -> None:
        adapter = UDPAdapter()
        adapter.start()
        try:
            with self.assertRaises(ValueError):
                adapter.send(b"z" * (UDPAdapter.MAX_MESSAGE_SIZE + 1))
        finally:
            adapter.close()

    def test_adapters_integrate_with_benchmark_runner(self) -> None:
        config = BenchmarkConfig(
            message_size=32, messages=4, warmup_messages=1, trials=1
        )
        for adapter_factory in (TCPAdapter, UDPAdapter):
            results = BenchmarkRunner(adapter_factory, config).run()
            self.assertEqual(len(results), 1)
            self.assertEqual(len(results[0].latencies_ns), 4)
            self.assertGreater(results[0].messages_per_second, 0)


if __name__ == "__main__":
    unittest.main()