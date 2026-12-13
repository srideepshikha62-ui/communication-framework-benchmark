import csv
import tempfile
import unittest
from pathlib import Path

from benchmark.adapter import CommunicationAdapter
from benchmark.mock import MockAdapter
from benchmark.runner import (
    DEFAULT_MESSAGE_SIZES,
    BenchmarkConfig,
    BenchmarkRunner,
    calculate_metrics,
    p99_latency,
    run_message_size_matrix,
    write_csv,
    write_raw_latency_csv,
)


class BenchmarkCoreTests(unittest.TestCase):
    def test_adapter_interface_and_mock_round_trip(self) -> None:
        self.assertTrue(issubclass(MockAdapter, CommunicationAdapter))
        adapter = MockAdapter()
        adapter.start()
        adapter.send(b"hello")
        self.assertEqual(adapter.receive(), b"hello")
        adapter.close()


    def test_latency_and_throughput_calculation(self) -> None:
        metrics = calculate_metrics([10, 20, 30], message_size=4, total_duration_ns=100)
        self.assertEqual(metrics["average_latency_ns"], 20)
        self.assertAlmostEqual(metrics["messages_per_second"], 30_000_000)
        self.assertAlmostEqual(metrics["bytes_per_second"], 120_000_000)
        self.assertEqual(metrics["total_duration_ns"], 100)


    def test_p99_calculation(self) -> None:
        self.assertEqual(p99_latency(list(range(1, 101))), 99)


    def test_runner_excludes_warmup_from_results(self) -> None:
        results = BenchmarkRunner(
            MockAdapter,
            BenchmarkConfig(message_size=8, messages=3, warmup_messages=2, trials=2),
            framework="mock",
        ).run()
        self.assertEqual(len(results), 2)
        self.assertTrue(all(len(result.latencies_ns) == 3 for result in results))
        self.assertTrue(all(result.framework == "mock" for result in results))
        self.assertTrue(all(result.scenario == "1p1c_request_response" for result in results))
        self.assertTrue(all(result.parent_cpu_time_ns is not None for result in results))
        self.assertTrue(all(result.parent_memory_rss_bytes is not None for result in results))


    def test_csv_output(self) -> None:
        result = BenchmarkRunner(
            MockAdapter, BenchmarkConfig(message_size=4, messages=2, trials=1), framework="mock"
        ).run()[0]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "nested" / "results.csv"
            write_csv([result], output)
            with output.open(newline="", encoding="utf-8") as csv_file:
                rows = list(csv.DictReader(csv_file))
        self.assertEqual(rows[0]["trial"], "1")
        self.assertEqual(rows[0]["message_size"], "4")
        self.assertEqual(rows[0]["messages"], "2")
        self.assertEqual(rows[0]["framework"], "mock")
        self.assertEqual(rows[0]["scenario"], "1p1c_request_response")
        self.assertGreater(float(rows[0]["messages_per_second"]), 0)

    def test_raw_latency_csv(self) -> None:
        result = BenchmarkRunner(
            MockAdapter, BenchmarkConfig(message_size=4, messages=2), framework="mock"
        ).run()[0]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "latencies.csv"
            write_raw_latency_csv([result], output)
            with output.open(newline="", encoding="utf-8") as csv_file:
                rows = list(csv.DictReader(csv_file))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["sample_index"], "1")
        self.assertEqual(rows[0]["framework"], "mock")

    def test_fresh_adapter_per_trial(self) -> None:
        instances = []

        def factory():
            adapter = MockAdapter()
            instances.append(adapter)
            return adapter

        BenchmarkRunner(
            factory, BenchmarkConfig(message_size=4, messages=1, trials=3)
        ).run()
        self.assertEqual(len(instances), 3)
        self.assertEqual(len({id(adapter) for adapter in instances}), 3)
        self.assertTrue(all(not adapter.started for adapter in instances))

    def test_message_size_matrix(self) -> None:
        results = run_message_size_matrix(
            MockAdapter,
            BenchmarkConfig(messages=1, warmup_messages=0, trials=1),
            framework="mock",
            message_sizes=(64, 256),
        )
        self.assertEqual([result.message_size for result in results], [64, 256])
        self.assertEqual(DEFAULT_MESSAGE_SIZES[0], 64)


if __name__ == "__main__":
    unittest.main()