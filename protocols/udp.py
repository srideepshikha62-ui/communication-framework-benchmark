"""Local UDP request/response adapter."""

import socket
import multiprocessing

from benchmark.adapter import CommunicationAdapter


_STOP_MESSAGE = b"__communication_benchmark_udp_stop__"


def _serve_udp(server_fd: int) -> None:
    server = socket.socket(fileno=server_fd)
    try:
        while True:
            message, address = server.recvfrom(UDPAdapter.MAX_MESSAGE_SIZE)
            if message == _STOP_MESSAGE:
                return
            server.sendto(message, address)
    except OSError:
        return
    finally:
        server.close()


class UDPAdapter(CommunicationAdapter):
    """Echo messages as complete localhost UDP datagrams.

    The maximum supported message is 65,507 bytes, the largest IPv4 UDP
    payload. Messages larger than that are rejected rather than fragmented.
    """

    MAX_MESSAGE_SIZE = 65_507

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self.host = host
        self.port = port
        self._server: socket.socket | None = None
        self._client: socket.socket | None = None
        self._server_process: multiprocessing.Process | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        self._server = server
        self.port = server.getsockname()[1]

        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=_serve_udp, args=(server.fileno(),), name="udp-echo-server"
        )
        process.start()
        self._server_process = process
        server.close()
        self._server = None

        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            client.connect((self.host, self.port))
        except BaseException:
            client.close()
            self.close()
            raise
        self._client = client
        self._started = True

    def send(self, message: bytes) -> None:
        self._require_started()
        if len(message) > self.MAX_MESSAGE_SIZE:
            raise ValueError(
                f"UDP message exceeds the {self.MAX_MESSAGE_SIZE}-byte payload limit"
            )
        self._client.send(message)

    def receive(self) -> bytes:
        self._require_started()
        message = self._client.recv(self.MAX_MESSAGE_SIZE)
        if len(message) == self.MAX_MESSAGE_SIZE:
            return message
        return message

    def close(self) -> None:
        client = self._client
        process = self._server_process
        if process is not None:
            if client is not None:
                try:
                    client.send(_STOP_MESSAGE)
                except OSError:
                    pass
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)
        self._client = None
        if client is not None:
            client.close()
        self._server_process = None
        self._started = False

    @property
    def worker_pid(self) -> int | None:
        return self._server_process.pid if self._server_process is not None else None

    def _require_started(self) -> None:
        if not self._started or self._client is None:
            raise RuntimeError("adapter is not started")