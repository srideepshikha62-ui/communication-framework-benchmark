"""Local process-backed ZeroMQ request/response adapter."""

import multiprocessing
import socket

import zmq

from benchmark.adapter import CommunicationAdapter


_DATA = b"D"
_STOP = b"S"
_STOP_ACK = b"A"
_IO_TIMEOUT_MS = 2_000


def _serve_zeromq(endpoint: str) -> None:
    context = zmq.Context()
    server = context.socket(zmq.REP)
    server.setsockopt(zmq.LINGER, 0)
    try:
        server.bind(endpoint)
        while True:
            request = server.recv()
            if request == _STOP:
                server.send(_STOP_ACK)
                return
            if not request.startswith(_DATA):
                raise RuntimeError("invalid ZeroMQ request frame")
            server.send(request[1:])
    finally:
        server.close(linger=0)
        context.term()


class ZeroMQAdapter(CommunicationAdapter):
    """Echo messages through a child-process ZeroMQ REP worker."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        if port < 0 or port > 65_535:
            raise ValueError("port must be between 0 and 65535")
        self.host = host
        self.port = port
        self._endpoint: str | None = None
        self._context: zmq.Context | None = None
        self._client: zmq.Socket | None = None
        self._process: multiprocessing.Process | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        if self.port == 0:
            self.port = self._find_free_port()
        endpoint = f"tcp://{self.host}:{self.port}"
        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=_serve_zeromq, args=(endpoint,), name="zeromq-echo-server"
        )
        try:
            process.start()
            client_context = zmq.Context()
            client = client_context.socket(zmq.REQ)
            client.setsockopt(zmq.LINGER, 0)
            client.setsockopt(zmq.SNDTIMEO, _IO_TIMEOUT_MS)
            client.setsockopt(zmq.RCVTIMEO, _IO_TIMEOUT_MS)
            client.connect(endpoint)
        except BaseException:
            if process.is_alive():
                process.terminate()
            process.join(timeout=1)
            raise
        self._endpoint = endpoint
        self._context = client_context
        self._client = client
        self._process = process
        self._started = True

    def send(self, message: bytes) -> None:
        self._require_started()
        try:
            self._client.send(_DATA + message)
        except zmq.Again as error:
            raise TimeoutError("ZeroMQ send timed out") from error

    def receive(self) -> bytes:
        self._require_started()
        try:
            response = self._client.recv()
        except zmq.Again as error:
            raise TimeoutError("ZeroMQ receive timed out") from error
        if response == _STOP_ACK:
            raise RuntimeError("ZeroMQ worker stopped unexpectedly")
        return response

    def close(self) -> None:
        process = self._process
        client = self._client
        if process is not None and process.is_alive() and self._started:
            try:
                client.send(_STOP)
                if client.recv() != _STOP_ACK:
                    raise RuntimeError("invalid ZeroMQ shutdown response")
            except (OSError, zmq.ZMQError):
                pass
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)

        self._process = None
        self._started = False
        self._client = None
        if client is not None:
            client.close(linger=0)
        context = self._context
        self._context = None
        if context is not None:
            context.term()
        self._endpoint = None

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    @staticmethod
    def _find_free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            return probe.getsockname()[1]

    def _require_started(self) -> None:
        if not self._started or self._client is None:
            raise RuntimeError("adapter is not started")