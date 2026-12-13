"""Additive 1P-to-N broadcast benchmark scenario."""

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import math
import platform
import socket
import time
from pathlib import Path
from typing import Callable, Sequence

import psutil


BROADCAST_SCENARIO = "1pN_broadcast"
BROADCAST_CONSUMER_COUNTS = (2, 4)
BROADCAST_MESSAGE_SIZES = (1024, 61440)


class BroadcastAdapter:
    """Fan-out transport contract, separate from point-to-point adapters."""

    def start(self, consumer_count: int) -> None:
        raise NotImplementedError

    def send(self, message: bytes) -> None:
        raise NotImplementedError

    def receive(self) -> tuple[int, ...]:
        """Return consumer IDs acknowledging the next sent sequence."""
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    @property
    def consumer_pids(self) -> tuple[int, ...]:
        return ()


@dataclass(frozen=True)
class BroadcastResult:
    framework: str
    scenario: str
    consumers: int
    trial: int
    message_size: int
    messages: int
    warmup_messages: int
    total_successful_deliveries: int
    total_missing_deliveries: int
    latencies_ns: tuple[int, ...]
    per_message_deliveries: tuple[int, ...]
    average_latency_ns: float
    p99_latency_ns: int
    messages_per_second: float
    deliveries_per_second: float
    bytes_per_second: float
    total_duration_ns: int
    parent_cpu_time_ns: int | None
    consumers_cpu_time_ns: int | None
    parent_memory_rss_bytes: int | None
    consumers_memory_rss_bytes: int | None
    timestamp_utc: str
    hostname: str
    python_version: str
    platform: str
    cpu_info: str



def _snapshot(pid: int) -> tuple[int, int] | None:
    try:
        proc = psutil.Process(pid)
        cpu = proc.cpu_times()
        return int((cpu.user + cpu.system) * 1_000_000_000), proc.memory_info().rss
    except (psutil.Error, OSError):
        return None


def _cpu_delta(before: tuple[int, int] | None, after: tuple[int, int] | None) -> int | None:
    if before is None or after is None:
        return None
    return max(0, after[0] - before[0])


def _sum_optional(values: Sequence[int | None]) -> int | None:
    if not values or any(value is None for value in values):
        return None
    return sum(values)


class BroadcastRunner:
    """Run sequential one-producer fan-out trials with per-message ACKs."""

    def __init__(
        self,
        adapter_factory: Callable[[], BroadcastAdapter],
        framework: str,
        message_size: int,
        messages: int,
        warmup_messages: int,
        trials: int,
        consumers: int,
        scenario: str = BROADCAST_SCENARIO,
        clock_ns: Callable[[], int] = time.perf_counter_ns,
        delivery_timeout: float = 5.0,
    ) -> None:
        if message_size < 0 or messages <= 0 or warmup_messages < 0 or trials <= 0:
            raise ValueError("invalid benchmark configuration")
        if consumers not in BROADCAST_CONSUMER_COUNTS:
            raise ValueError(f"consumers must be one of {BROADCAST_CONSUMER_COUNTS}")
        self.adapter_factory = adapter_factory
        self.framework = framework
        self.message_size = message_size
        self.messages = messages
        self.warmup_messages = warmup_messages
        self.trials = trials
        self.consumers = consumers
        self.scenario = scenario
        self.clock_ns = clock_ns
        self.delivery_timeout = delivery_timeout

    def run(self) -> list[BroadcastResult]:
        payload = bytes(self.message_size)
        results = []
        expected_consumers = set(range(self.consumers))
        for trial in range(1, self.trials + 1):
            adapter = self.adapter_factory()
            adapter.start(self.consumers)
            consumer_pids = adapter.consumer_pids
            parent_pid = psutil.Process().pid
            parent_before = _snapshot(parent_pid)
            consumers_before = [_snapshot(pid) for pid in consumer_pids]
            latencies: list[int] = []
            per_message_deliveries: list[int] = []
            successful = 0
            missing = 0
            try:
                for _ in range(self.warmup_messages):
                    adapter.send(payload)
                    delivered = adapter.receive()
                    self._validate_delivery_ids(delivered, expected_consumers)

                start_ns = self.clock_ns()
                for _ in range(self.messages):
                    message_start = self.clock_ns()
                    adapter.send(payload)
                    delivered = adapter.receive()
                    latencies.append(self.clock_ns() - message_start)
                    self._validate_delivery_ids(delivered, expected_consumers)
                    successful += len(delivered)
                    missing += self.consumers - len(delivered)
                    per_message_deliveries.append(len(delivered))
                duration_ns = self.clock_ns() - start_ns
                parent_after = _snapshot(parent_pid)
                consumers_after = [_snapshot(pid) for pid in consumer_pids]
            finally:
                adapter.close()

            ordered = sorted(latencies)
            p99 = ordered[max(1, math.ceil(len(ordered) * 0.99)) - 1]
            rate = len(latencies) * 1_000_000_000 / duration_ns
            delivery_rate = successful * 1_000_000_000 / duration_ns
            results.append(
                BroadcastResult(
                    framework=self.framework,
                    scenario=self.scenario,
                    consumers=self.consumers,
                    trial=trial,
                    message_size=self.message_size,
                    messages=self.messages,
                    warmup_messages=self.warmup_messages,
                    total_successful_deliveries=successful,
                    total_missing_deliveries=missing,
                    latencies_ns=tuple(latencies),
                    per_message_deliveries=tuple(per_message_deliveries),
                    average_latency_ns=sum(latencies) / len(latencies),
                    p99_latency_ns=p99,
                    messages_per_second=rate,
                    deliveries_per_second=delivery_rate,
                    bytes_per_second=delivery_rate * self.message_size,
                    total_duration_ns=duration_ns,
                    parent_cpu_time_ns=_cpu_delta(parent_before, parent_after),
                    consumers_cpu_time_ns=_sum_optional(
                        [_cpu_delta(before, after) for before, after in zip(consumers_before, consumers_after)]
                    ),
                    parent_memory_rss_bytes=parent_after[1] if parent_after else None,
                    consumers_memory_rss_bytes=_sum_optional(
                        [after[1] if after else None for after in consumers_after]
                    ),
                    timestamp_utc=datetime.now(timezone.utc).isoformat(),
                    hostname=socket.gethostname(),
                    python_version=platform.python_version(),
                    platform=platform.platform(),
                    cpu_info=platform.processor() or platform.machine(),
                )
            )
        return results

    @staticmethod
    def _validate_delivery_ids(delivered: tuple[int, ...], expected: set[int]) -> None:
        if len(delivered) != len(set(delivered)):
            raise RuntimeError("duplicate consumer delivery acknowledgement")
        unexpected = set(delivered) - expected
        if unexpected:
            raise RuntimeError(f"unexpected consumer IDs: {sorted(unexpected)}")


BROADCAST_SUMMARY_FIELDS = (
    "framework", "scenario", "consumers", "trial", "message_size", "messages",
    "warmup_messages", "total_successful_deliveries", "total_missing_deliveries",
    "average_latency_ns", "p99_latency_ns", "messages_per_second",
    "deliveries_per_second", "bytes_per_second", "total_duration_ns",
    "parent_cpu_time_ns", "consumers_cpu_time_ns", "parent_memory_rss_bytes",
    "consumers_memory_rss_bytes", "timestamp_utc", "hostname", "python_version",
    "platform", "cpu_info",
)
BROADCAST_RAW_FIELDS = (
    "framework", "scenario", "consumers", "message_size", "trial", "sample_index",
    "latency_ns", "successful_deliveries",
)


def write_broadcast_csv(results: Sequence[BroadcastResult], path: str | Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=BROADCAST_SUMMARY_FIELDS)
        writer.writeheader()
        for result in results:
            writer.writerow({field: getattr(result, field) for field in BROADCAST_SUMMARY_FIELDS})


def write_broadcast_raw_csv(results: Sequence[BroadcastResult], path: str | Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=BROADCAST_RAW_FIELDS)
        writer.writeheader()
        for result in results:
            for index, (latency, delivered) in enumerate(
                zip(result.latencies_ns, result.per_message_deliveries), start=1
            ):
                writer.writerow({
                    "framework": result.framework,
                    "scenario": result.scenario,
                    "consumers": result.consumers,
                    "message_size": result.message_size,
                    "trial": result.trial,
                    "sample_index": index,
                    "latency_ns": latency,
                    "successful_deliveries": delivered,
                })
