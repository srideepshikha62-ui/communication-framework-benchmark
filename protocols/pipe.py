"""Local bidirectional OS-pipe request/response adapter."""

import os
import struct
import multiprocessing

from benchmark.adapter import CommunicationAdapter


def _serve_pipe(request_read: int, request_write: int, response_read: int, response_write: int) -> None:
    PipeAdapter._close_descriptor(request_write)
    PipeAdapter._close_descriptor(response_read)
    try:
        while True:
            header = PipeAdapter._read_exact(request_read, PipeAdapter.HEADER_SIZE)
            (message_size,) = struct.unpack("!I", header)
            message = PipeAdapter._read_exact(request_read, message_size)
            PipeAdapter._write_all(response_write, header + message)
    except (EOFError, OSError):
        return
    finally:
        PipeAdapter._close_descriptor(request_read)
        PipeAdapter._close_descriptor(response_write)


class PipeAdapter(CommunicationAdapter):
    """Echo messages through two blocking anonymous OS pipes.

    Messages are capped at 16 MiB to avoid unbounded memory use. This is a
    practical adapter limit, not an OS pipe buffer limit; the worker drains
    the pipe while the sender writes, so messages around 64 KiB are supported.
    """

    HEADER_SIZE = 4
    MAX_MESSAGE_SIZE = 16 * 1024 * 1024

    def __init__(self) -> None:
        self._request_read: int | None = None
        self._request_write: int | None = None
        self._response_read: int | None = None
        self._response_write: int | None = None
        self._worker: multiprocessing.Process | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        request_read, request_write = os.pipe()
        response_read, response_write = os.pipe()
        self._request_read = request_read
        self._request_write = request_write
        self._response_read = response_read
        self._response_write = response_write
        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=_serve_pipe,
            args=(request_read, request_write, response_read, response_write),
            name="pipe-echo-worker",
        )
        process.start()
        self._worker = process
        self._close_descriptor(self._request_read)
        self._request_read = None
        self._close_descriptor(self._response_write)
        self._response_write = None
        self._started = True

    def send(self, message: bytes) -> None:
        self._require_started()
        if len(message) > self.MAX_MESSAGE_SIZE:
            raise ValueError("message is too large for pipe framing")
        self._write_all(
            self._request_write, struct.pack("!I", len(message)) + message
        )

    def receive(self) -> bytes:
        self._require_started()
        header = self._read_exact(self._response_read, self.HEADER_SIZE)
        (message_size,) = struct.unpack("!I", header)
        return self._read_exact(self._response_read, message_size)

    def close(self) -> None:
        for name in ("_request_write", "_response_read"):
            descriptor = getattr(self, name)
            setattr(self, name, None)
            self._close_descriptor(descriptor)

        worker = self._worker
        self._worker = None
        if worker is not None:
            worker.join(timeout=1)
            if worker.is_alive():
                worker.terminate()
                worker.join(timeout=1)

        self._started = False

    @property
    def worker_pid(self) -> int | None:
        return self._worker.pid if self._worker is not None else None

    @staticmethod
    def _read_exact(descriptor: int | None, size: int) -> bytes:
        if descriptor is None:
            raise RuntimeError("adapter is not started")
        chunks = bytearray()
        while len(chunks) < size:
            chunk = os.read(descriptor, size - len(chunks))
            if not chunk:
                raise EOFError("pipe closed before complete message")
            chunks.extend(chunk)
        return bytes(chunks)

    @staticmethod
    def _write_all(descriptor: int | None, data: bytes) -> None:
        if descriptor is None:
            raise RuntimeError("adapter is not started")
        offset = 0
        while offset < len(data):
            offset += os.write(descriptor, data[offset:])

    @staticmethod
    def _close_descriptor(descriptor: int | None) -> None:
        if descriptor is not None:
            try:
                os.close(descriptor)
            except OSError:
                pass

    def _require_started(self) -> None:
        if not self._started:
            raise RuntimeError("adapter is not started")