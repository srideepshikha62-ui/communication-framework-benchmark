"""POSIX shared-memory request/response adapter."""

import multiprocessing
from multiprocessing import shared_memory
import struct

from benchmark.adapter import CommunicationAdapter


class SharedMemoryAdapter(CommunicationAdapter):
    """Exchange framed messages through a POSIX shared-memory region.

    The region contains an 8-byte control header followed by a fixed-size
    payload area. Semaphores block the parent and child between requests and
    responses, so the data path itself remains shared memory without polling.
    """

    HEADER_FORMAT = "!II"
    HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
    STATE_EMPTY = 0
    STATE_REQUEST = 1
    STATE_RESPONSE = 2
    STATE_STOP = 3
    DEFAULT_MAX_MESSAGE_SIZE = 1024 * 1024

    def __init__(self, max_message_size: int = DEFAULT_MAX_MESSAGE_SIZE) -> None:
        if max_message_size <= 0:
            raise ValueError("max_message_size must be greater than zero")
        self.max_message_size = max_message_size
        self._shared_memory: shared_memory.SharedMemory | None = None
        self._request_ready: multiprocessing.synchronize.Semaphore | None = None
        self._response_ready: multiprocessing.synchronize.Semaphore | None = None
        self._process: multiprocessing.Process | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")

        context = multiprocessing.get_context("fork")
        region = shared_memory.SharedMemory(
            create=True, size=self.HEADER_SIZE + self.max_message_size
        )
        request_ready = context.Semaphore(0)
        response_ready = context.Semaphore(0)
        self._shared_memory = region
        self._request_ready = request_ready
        self._response_ready = response_ready
        self._write_header(self.STATE_EMPTY, 0)

        process = context.Process(
            target=_shared_memory_worker,
            args=(
                region.name,
                region.size,
                self.max_message_size,
                request_ready,
                response_ready,
            ),
            name="shared-memory-worker",
        )
        try:
            process.start()
        except BaseException:
            region.close()
            region.unlink()
            self._shared_memory = None
            self._request_ready = None
            self._response_ready = None
            raise
        self._process = process
        self._started = True

    def send(self, message: bytes) -> None:
        self._require_started()
        if len(message) > self.max_message_size:
            raise ValueError(
                f"message exceeds the {self.max_message_size}-byte shared-memory limit"
            )
        self._shared_memory.buf[self.HEADER_SIZE : self.HEADER_SIZE + len(message)] = message
        self._write_header(self.STATE_REQUEST, len(message))
        self._request_ready.release()

    def receive(self) -> bytes:
        self._require_started()
        self._response_ready.acquire()
        state, message_size = self._read_header()
        if state != self.STATE_RESPONSE:
            raise RuntimeError("shared-memory worker returned an invalid response")
        if message_size > self.max_message_size:
            raise RuntimeError("shared-memory response exceeds configured limit")
        message = bytes(
            self._shared_memory.buf[
                self.HEADER_SIZE : self.HEADER_SIZE + message_size
            ]
        )
        self._write_header(self.STATE_EMPTY, 0)
        return message

    def close(self) -> None:
        process = self._process
        if process is not None and process.is_alive() and self._started:
            self._write_header(self.STATE_STOP, 0)
            self._request_ready.release()
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)

        self._process = None
        self._started = False
        region = self._shared_memory
        self._shared_memory = None
        self._request_ready = None
        self._response_ready = None
        if region is not None:
            region.close()
            try:
                region.unlink()
            except FileNotFoundError:
                pass

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    def _read_header(self) -> tuple[int, int]:
        return struct.unpack(
            self.HEADER_FORMAT, self._shared_memory.buf[: self.HEADER_SIZE]
        )

    def _write_header(self, state: int, message_size: int) -> None:
        self._shared_memory.buf[: self.HEADER_SIZE] = struct.pack(
            self.HEADER_FORMAT, state, message_size
        )

    def _require_started(self) -> None:
        if (
            not self._started
            or self._shared_memory is None
            or self._request_ready is None
            or self._response_ready is None
        ):
            raise RuntimeError("adapter is not started")


def _shared_memory_worker(
    name: str,
    region_size: int,
    max_message_size: int,
    request_ready: multiprocessing.synchronize.Semaphore,
    response_ready: multiprocessing.synchronize.Semaphore,
) -> None:
    region = shared_memory.SharedMemory(name=name, size=region_size)
    try:
        while request_ready.acquire():
            state, message_size = struct.unpack(
                SharedMemoryAdapter.HEADER_FORMAT,
                region.buf[: SharedMemoryAdapter.HEADER_SIZE],
            )
            if state == SharedMemoryAdapter.STATE_STOP:
                return
            if state != SharedMemoryAdapter.STATE_REQUEST:
                raise RuntimeError("shared-memory worker received an invalid request")
            if message_size > max_message_size:
                raise RuntimeError("shared-memory request exceeds configured limit")
            payload_start = SharedMemoryAdapter.HEADER_SIZE
            payload_end = payload_start + message_size
            region.buf[payload_start:payload_end] = region.buf[payload_start:payload_end]
            region.buf[: SharedMemoryAdapter.HEADER_SIZE] = struct.pack(
                SharedMemoryAdapter.HEADER_FORMAT,
                SharedMemoryAdapter.STATE_RESPONSE,
                message_size,
            )
            response_ready.release()
    finally:
        region.close()