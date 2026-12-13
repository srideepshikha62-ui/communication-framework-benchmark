import os
import time
import unittest

from benchmark.broadcast import BroadcastRunner
from protocols.broadcast_mqtt import MQTTBroadcastAdapter
from protocols.broadcast_nats import NATSBroadcastAdapter
from protocols.broadcast_rabbitmq import RabbitMQBroadcastAdapter
from protocols.broadcast_zeromq import ZeroMQBroadcastAdapter


class BroadcastScenarioTests(unittest.TestCase):
    def test_nats_consumers_survive_previous_lifetime_deadline_and_shutdown_cleanly(self) -> None:
        adapter = NATSBroadcastAdapter()
        adapter.start(4)
        consumers = tuple(adapter._processes)
        deadline = time.monotonic() + 10.5
        try:
            for _ in range(20):
                adapter.send(b"n" * 61_440)
                self.assertEqual(adapter.receive(), (0, 1, 2, 3))
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            self.assertTrue(all(process.is_alive() for process in consumers))
            adapter.send(b"after-former-timeout".ljust(61_440, b"!"))
            self.assertEqual(adapter.receive(), (0, 1, 2, 3))
        finally:
            adapter.close()
        self.assertTrue(all(not process.is_alive() for process in consumers))
        self.assertTrue(all(process.exitcode == 0 for process in consumers))

    def test_mqtt_consumers_survive_previous_lifetime_deadline_and_shutdown_cleanly(self) -> None:
        adapter = MQTTBroadcastAdapter()
        adapter.start(2)
        consumers = tuple(adapter._processes)
        deadline = time.monotonic() + 10.5
        try:
            for _ in range(20):
                adapter.send(b"m" * 1024)
                self.assertEqual(adapter.receive(), (0, 1))
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            self.assertTrue(all(process.is_alive() for process in consumers))
            adapter.send(b"after-former-timeout".ljust(1024, b"!"))
            self.assertEqual(adapter.receive(), (0, 1))
        finally:
            adapter.close()
        self.assertTrue(all(not process.is_alive() for process in consumers))
        self.assertTrue(all(process.exitcode == 0 for process in consumers))

    def test_all_consumers_receive_each_payload_and_workers_exit(self) -> None:
        factories = (
            MQTTBroadcastAdapter,
            NATSBroadcastAdapter,
            RabbitMQBroadcastAdapter,
            ZeroMQBroadcastAdapter,
        )
        payloads = (b"a" * 1024, b"b" * 61_440)
        for factory in factories:
            for consumer_count in (2, 4):
                adapter = factory()
                adapter.start(consumer_count)
                processes = tuple(adapter._processes)
                self.assertEqual(len(processes), consumer_count)
                self.assertTrue(all(proc.pid != os.getpid() for proc in processes))
                self.assertTrue(all(proc.is_alive() for proc in processes))
                try:
                    for payload in payloads:
                        for _ in range(3):
                            adapter.send(payload)
                            deliveries = adapter.receive()
                            self.assertEqual(deliveries, tuple(range(consumer_count)))
                            self.assertEqual(len(set(deliveries)), consumer_count)
                finally:
                    adapter.close()
                self.assertTrue(all(not proc.is_alive() for proc in processes))
                self.assertTrue(all(proc.exitcode == 0 for proc in processes))

    def test_broadcast_runner_counts_successful_and_missing_deliveries(self) -> None:
        for factory in (
            MQTTBroadcastAdapter,
            NATSBroadcastAdapter,
            RabbitMQBroadcastAdapter,
            ZeroMQBroadcastAdapter,
        ):
            for consumer_count in (2, 4):
                result = BroadcastRunner(
                    factory,
                    framework=factory.__name__.removesuffix("BroadcastAdapter").lower(),
                    message_size=1024,
                    messages=5,
                    warmup_messages=2,
                    trials=1,
                    consumers=consumer_count,
                ).run()[0]
                self.assertEqual(result.total_successful_deliveries, 5 * consumer_count)
                self.assertEqual(result.total_missing_deliveries, 0)
                self.assertEqual(len(result.latencies_ns), 5)
                self.assertEqual(result.per_message_deliveries, (consumer_count,) * 5)
                self.assertIsNotNone(result.parent_memory_rss_bytes)
                self.assertIsNotNone(result.consumers_memory_rss_bytes)

    def test_broadcast_rejects_unsupported_consumer_count(self) -> None:
        with self.assertRaises(ValueError):
            BroadcastRunner(
                MQTTBroadcastAdapter,
                framework="mqtt",
                message_size=1024,
                messages=1,
                warmup_messages=0,
                trials=1,
                consumers=3,
            )


if __name__ == "__main__":
    unittest.main()
