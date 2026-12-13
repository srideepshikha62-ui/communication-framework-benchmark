"""Benchmark execution, metadata, resource measurement, and CSV reporting."""

import csv
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import math
import platform
import socket
import time
from pathlib import Path
from typing import Callable, Sequence

import psutil

from .adapter import CommunicationAdapter


DEFAULT_SCENARIO = "1p1c_request_response"
DEFAULT_MESSAGE_SIZES = (64, 256, 1024, 4096, 16384, 65536)
BENCHMARK_VERSION = "phase1"


@dataclass(frozen=True)
class BenchmarkConfig:
    message_size: int = 1024
    messages: int = 1000
    warmup_messages: int = 100
    trials: int = 1

    def __post_init__(self) -> None:
        if self.message_size < 0:
            raise ValueError("message_size must be non-negative")
        if self.messages <= 0:
            raise ValueError("messages must be greater than zero")
        if self.warmup_messages < 0:
            raise ValueError("warmup_messages must be non-negative")
        if self.trials <= 0:
            raise ValueError("trials must be greater than zero")


@dataclass(frozen=True)
class ResourceSnapshot:
    cpu_time_ns: int | None
    memory_rss_bytes: int | None


@dataclass(frozen=True)
class BenchmarkResult:
    framework: str
    scenario: str
    timestamp_utc: str
    hostname: str
    python_version: str
    platform: str
    cpu_info: str
    benchmark_version: str
    trial: int
    message_size: int
    messages: int
    warmup_messages: int
    latencies_ns: tuple[int, ...]
    average_latency_ns: float
    p99_latency_ns: int
    messages_per_second: float
    bytes_per_second: float
    total_duration_ns: int
    parent_cpu_time_ns: int | None
    worker_cpu_time_ns: int | None
    parent_memory_rss_bytes: int | None
    worker_memory_rss_bytes: int | None
    broker_pid: int | None
    broker_cpu_time_ns: int | None
    broker_memory_rss_bytes: int | None

    @property
    def average_latency_seconds(self) -> float:
        return self.average_latency_ns / 1_000_000_000

    @property
    def p99_latency_seconds(self) -> float:
        return self.p99_latency_ns / 1_000_000_000

    @property
    def total_duration_seconds(self) -> float:
        return self.total_duration_ns / 1_000_000_000


def p99_latency(latencies_ns: Sequence[int]) -> int:
    """Return the nearest-rank P99 latency in nanoseconds."""
    if not latencies_ns:
        raise ValueError("at least one latency is required")
    ordered = sorted(latencies_ns)
    rank = max(1, math.ceil(len(ordered) * 0.99))
    return ordered[rank - 1]


def calculate_metrics(
    latencies_ns: Sequence[int], message_size: int, total_duration_ns: int
) -> dict[str, float | int]:
    """Calculate metrics for complete send-to-receive exchanges."""
    if not latencies_ns:
        raise ValueError("at least one latency is required")
    if total_duration_ns <= 0:
        raise ValueError("total_duration_ns must be greater than zero")
    message_count = len(latencies_ns)
    messages_per_second = message_count * 1_000_000_000 / total_duration_ns
    return {
        "average_latency_ns": sum(latencies_ns) / message_count,
        "p99_latency_ns": p99_latency(latencies_ns),
        "messages_per_second": messages_per_second,
        "bytes_per_second": messages_per_second * message_size,
        "total_duration_ns": total_duration_ns,
    }


def _snapshot(pid: int | None) -> ResourceSnapshot:
    if pid is None:
        return ResourceSnapshot(None, None)
    try:
        process = psutil.Process(pid)
        cpu_times = process.cpu_times()
        cpu_time_ns = int((cpu_times.user + cpu_times.system) * 1_000_000_000)
        return ResourceSnapshot(cpu_time_ns, process.memory_info().rss)
    except (psutil.Error, OSError):
        return ResourceSnapshot(None, None)


def _resource_delta(before: ResourceSnapshot, after: ResourceSnapshot) -> int | None:
    if before.cpu_time_ns is None or after.cpu_time_ns is None:
        return None
    return max(0, after.cpu_time_ns - before.cpu_time_ns)


def _metadata() -> dict[str, str]:
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "hostname": socket.gethostname(),
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "cpu_info": platform.processor() or platform.machine(),
        "benchmark_version": BENCHMARK_VERSION,
    }


AdapterFactory = Callable[[], CommunicationAdapter]


class BenchmarkRunner:
    """Run isolated trials using a fresh adapter from the supplied factory."""

    def __init__(
        self,
        adapter_factory: AdapterFactory,
        config: BenchmarkConfig,
        framework: str = "unknown",
        scenario: str = DEFAULT_SCENARIO,
        clock_ns: Callable[[], int] = time.perf_counter_ns,
        broker_pid: int | None = None,
    ) -> None:
        self.adapter_factory = adapter_factory
        self.config = config
        self.framework = framework
        self.scenario = scenario
        self.clock_ns = clock_ns
        self.broker_pid = broker_pid

    def run(self) -> list[BenchmarkResult]:
        message = bytes(self.config.message_size)
        results: list[BenchmarkResult] = []
        for trial in range(1, self.config.trials + 1):
            adapter = self.adapter_factory()
            adapter.start()
            worker_pid = getattr(adapter, "worker_pid", None)
            parent_pid = psutil.Process().pid
            parent_before = _snapshot(parent_pid)
            worker_before = _snapshot(worker_pid)
            broker_before = _snapshot(self.broker_pid)
            try:
                for _ in range(self.config.warmup_messages):
                    adapter.send(message)
                    adapter.receive()

                latencies_ns: list[int] = []
                start_ns = self.clock_ns()
                for _ in range(self.config.messages):
                    message_start_ns = self.clock_ns()
                    adapter.send(message)
                    adapter.receive()
                    latencies_ns.append(self.clock_ns() - message_start_ns)
                total_duration_ns = self.clock_ns() - start_ns
                parent_after = _snapshot(parent_pid)
                worker_after = _snapshot(worker_pid)
                broker_after = _snapshot(self.broker_pid)
            finally:
                adapter.close()

            metrics = calculate_metrics(
                latencies_ns, self.config.message_size, total_duration_ns
            )
            results.append(
                BenchmarkResult(
                    framework=self.framework,
                    scenario=self.scenario,
                    **_metadata(),
                    trial=trial,
                    message_size=self.config.message_size,
                    messages=self.config.messages,
                    warmup_messages=self.config.warmup_messages,
                    latencies_ns=tuple(latencies_ns),
                    parent_cpu_time_ns=_resource_delta(parent_before, parent_after),
                    worker_cpu_time_ns=_resource_delta(worker_before, worker_after),
                    parent_memory_rss_bytes=parent_after.memory_rss_bytes,
                    worker_memory_rss_bytes=worker_after.memory_rss_bytes,
                    broker_pid=self.broker_pid,
                    broker_cpu_time_ns=_resource_delta(broker_before, broker_after),
                    broker_memory_rss_bytes=broker_after.memory_rss_bytes,
                    **metrics,
                )
            )
        return results


def run_message_size_matrix(
    adapter_factory: AdapterFactory,
    config: BenchmarkConfig,
    framework: str = "unknown",
    scenario: str = DEFAULT_SCENARIO,
    message_sizes: Sequence[int] = DEFAULT_MESSAGE_SIZES,
) -> list[BenchmarkResult]:
    """Run the same trial configuration independently for each message size."""
    results: list[BenchmarkResult] = []
    for message_size in message_sizes:
        results.extend(
            BenchmarkRunner(
                adapter_factory,
                replace(config, message_size=message_size),
                framework=framework,
                scenario=scenario,
            ).run()
        )
    return results


CSV_FIELDS = (
    "framework", "scenario", "timestamp_utc", "hostname", "python_version",
    "platform", "cpu_info", "benchmark_version", "trial", "message_size",
    "messages", "warmup_messages", "average_latency_ns", "p99_latency_ns",
    "messages_per_second", "bytes_per_second", "total_duration_ns",
    "parent_cpu_time_ns", "worker_cpu_time_ns", "parent_memory_rss_bytes",
    "worker_memory_rss_bytes", "broker_pid", "broker_cpu_time_ns",
    "broker_memory_rss_bytes",
)
RAW_LATENCY_FIELDS = (
    "framework", "scenario", "message_size", "trial", "sample_index", "latency_ns"
)


def write_csv(results: Sequence[BenchmarkResult], path: str | Path) -> None:
    """Write one summary row per trial."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for result in results:
            writer.writerow({field: getattr(result, field) for field in CSV_FIELDS})


def write_raw_latency_csv(results: Sequence[BenchmarkResult], path: str | Path) -> None:
    """Write one row per measured message latency sample."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=RAW_LATENCY_FIELDS)
        writer.writeheader()
        for result in results:
            for sample_index, latency_ns in enumerate(result.latencies_ns, start=1):
                writer.writerow({
                    "framework": result.framework,
                    "scenario": result.scenario,
                    "message_size": result.message_size,
                    "trial": result.trial,
                    "sample_index": sample_index,
                    "latency_ns": latency_ns,
                })
