"""Reusable benchmark core for communication adapters."""

from .adapter import CommunicationAdapter
from .mock import MockAdapter
from .runner import BenchmarkConfig, BenchmarkResult, BenchmarkRunner

__all__ = [
    "BenchmarkConfig",
    "BenchmarkResult",
    "BenchmarkRunner",
    "CommunicationAdapter",
    "MockAdapter",
]