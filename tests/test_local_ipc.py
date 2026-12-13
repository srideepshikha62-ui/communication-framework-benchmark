import os
import tempfile
import unittest

from benchmark.runner import BenchmarkConfig, BenchmarkRunner
from protocols.pipe import PipeAdapter
from protocols.unix_socket import UnixDomainSocketAdapter


class LocalIPCTests(unittest.TestCase):
    def test_unix_socket_lifecycle_round_trip_and_cleanup(self) -> None:
        adapter = UnixDomainSocketAdapter()
        adapter.start()
        worker = adapter._server_process
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        socket_path = adapter.socket_path
        self.assertIsNotNone(socket_path)
        self.assertTrue(os.path.exists(socket_path))
        adapter.send(b"hello")
        self.assertEqual(adapter.receive(), b"hello")
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertFalse(os.path.exists(socket_path))
        with self.assertRaises(RuntimeError):
            adapter.receive()

    def test_unix_socket_sequential_and_large_messages(self) -> None:
        adapter = UnixDomainSocketAdapter()
        adapter.start()
        try:
            for message in (b"first", b"x" * 65_536, b"last"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_unix_socket_custom_path_is_cleaned(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            socket_path = os.path.join(directory, "benchmark.sock")
            adapter = UnixDomainSocketAdapter(socket_path=socket_path)
            adapter.start()
            self.assertTrue(os.path.exists(socket_path))
            adapter.close()
            self.assertFalse(os.path.exists(socket_path))

    def test_pipe_lifecycle_round_trip_and_cleanup(self) -> None:
        adapter = PipeAdapter()
        adapter.start()
        worker = adapter._worker
        self.assertIsNotNone(worker)
        self.assertNotEqual(worker.pid, os.getpid())
        self.assertTrue(worker.is_alive())
        adapter.send(b"hello")
        self.assertEqual(adapter.receive(), b"hello")
        adapter.close()
        self.assertFalse(worker.is_alive())
        self.assertFalse(adapter._started)
        with self.assertRaises(RuntimeError):
            adapter.send(b"closed")

    def test_pipe_sequential_and_large_messages(self) -> None:
        adapter = PipeAdapter()
        adapter.start()
        try:
            for message in (b"first", b"y" * 65_536, b"last"):
                adapter.send(message)
                self.assertEqual(adapter.receive(), message)
        finally:
            adapter.close()

    def test_pipe_rejects_oversized_message(self) -> None:
        adapter = PipeAdapter()
        adapter.start()
        try:
            with self.assertRaises(ValueError):
                adapter.send(b"z" * (PipeAdapter.MAX_MESSAGE_SIZE + 1))
        finally:
            adapter.close()

    def test_local_adapters_integrate_with_benchmark_runner(self) -> None:
        config = BenchmarkConfig(
            message_size=64, messages=4, warmup_messages=1, trials=2
        )
        for adapter_factory in (UnixDomainSocketAdapter, PipeAdapter):
            results = BenchmarkRunner(adapter_factory, config).run()
            self.assertEqual(len(results), 2)
            self.assertTrue(all(len(result.latencies_ns) == 4 for result in results))
            self.assertTrue(
                all(result.messages_per_second > 0 for result in results)
            )


if __name__ == "__main__":
    unittest.main()