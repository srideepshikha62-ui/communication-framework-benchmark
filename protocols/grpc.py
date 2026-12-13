"""Local process-backed gRPC unary request/response adapter."""

from concurrent import futures
import multiprocessing
import threading

import grpc

from benchmark.adapter import CommunicationAdapter
from . import echo_pb2, echo_pb2_grpc


_RPC_TIMEOUT_SECONDS = 5.0
_SHUTDOWN_TIMEOUT_SECONDS = 1.0


class _EchoServicer(echo_pb2_grpc.CommunicationServiceServicer):
    def Echo(self, request, context):
        return echo_pb2.EchoResponse(payload=request.payload)


def _serve_grpc(
    host: str,
    requested_port: int,
    bound_port: multiprocessing.synchronize.Synchronized,
    ready: multiprocessing.synchronize.Event,
    shutdown: multiprocessing.synchronize.Event,
) -> None:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    echo_pb2_grpc.add_CommunicationServiceServicer_to_server(_EchoServicer(), server)
    port = server.add_insecure_port(f"{host}:{requested_port}")
    if port == 0:
        raise RuntimeError("gRPC server failed to bind its endpoint")
    bound_port.value = port
    server.start()
    ready.set()
    try:
        shutdown.wait()
    finally:
        server.stop(_SHUTDOWN_TIMEOUT_SECONDS).wait()


class GRPCAdapter(CommunicationAdapter):
    """Echo messages through a child-process gRPC server."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        if port < 0 or port > 65_535:
            raise ValueError("port must be between 0 and 65535")
        self.host = host
        self.port = port
        self._process: multiprocessing.Process | None = None
        self._ready: multiprocessing.Event | None = None
        self._shutdown: multiprocessing.Event | None = None
        self._bound_port: multiprocessing.sharedctypes.Synchronized | None = None
        self._channel: grpc.Channel | None = None
        self._stub: echo_pb2_grpc.CommunicationServiceStub | None = None
        self._pending_response: bytes | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        context = multiprocessing.get_context("fork")
        ready = context.Event()
        shutdown = context.Event()
        bound_port = context.Value("i", 0)
        process = context.Process(
            target=_serve_grpc,
            args=(self.host, self.port, bound_port, ready, shutdown),
            name="grpc-echo-server",
        )
        process.start()
        self._process = process
        self._ready = ready
        self._shutdown = shutdown
        self._bound_port = bound_port
        try:
            if not ready.wait(_RPC_TIMEOUT_SECONDS):
                raise TimeoutError("gRPC server readiness timed out")
            if not process.is_alive():
                raise RuntimeError("gRPC server exited during startup")
            self.port = bound_port.value
            channel = grpc.insecure_channel(f"{self.host}:{self.port}")
            grpc.channel_ready_future(channel).result(timeout=_RPC_TIMEOUT_SECONDS)
            self._channel = channel
            self._stub = echo_pb2_grpc.CommunicationServiceStub(channel)
            self._started = True
        except BaseException:
            self.close()
            raise

    def send(self, message: bytes) -> None:
        self._require_started()
        try:
            response = self._stub.Echo(
                echo_pb2.EchoRequest(payload=message), timeout=_RPC_TIMEOUT_SECONDS
            )
        except grpc.RpcError as error:
            raise RuntimeError(f"gRPC Echo failed: {error.code().name}") from error
        self._pending_response = bytes(response.payload)

    def receive(self) -> bytes:
        self._require_started()
        if self._pending_response is None:
            raise RuntimeError("send() must be called before receive()")
        response = self._pending_response
        self._pending_response = None
        return response

    def close(self) -> None:
        process = self._process
        if process is not None and process.is_alive() and self._shutdown is not None:
            self._shutdown.set()
            process.join(timeout=_SHUTDOWN_TIMEOUT_SECONDS)
            if process.is_alive():
                process.terminate()
                process.join(timeout=_SHUTDOWN_TIMEOUT_SECONDS)
        if self._channel is not None:
            self._channel.close()
        self._process = None
        self._ready = None
        self._shutdown = None
        self._bound_port = None
        self._channel = None
        self._stub = None
        self._pending_response = None
        self._started = False

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    def _require_started(self) -> None:
        if not self._started or self._stub is None:
            raise RuntimeError("adapter is not started")