"""Local TCP request/response adapter with length-prefixed framing."""

import socket
import struct
import multiprocessing

from benchmark.adapter import CommunicationAdapter


def _serve_tcp(listener_fd: int) -> None:
    listener = socket.socket(fileno=listener_fd)
    try:
        connection, _ = listener.accept()
        with connection:
            while True:
                header = _recv_exact(connection, 4)
                (message_size,) = struct.unpack("!I", header)
                message = _recv_exact(connection, message_size)
                connection.sendall(header + message)
    except (OSError, EOFError):
        return
    finally:
        listener.close()


def _recv_exact(connection: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        chunk = connection.recv(size - len(chunks))
        if not chunk:
            raise EOFError("TCP connection closed before complete message")
        chunks.extend(chunk)
    return bytes(chunks)


class TCPAdapter(CommunicationAdapter):
    """Echo messages through a localhost TCP server."""

    HEADER_SIZE = 4
    MAX_MESSAGE_SIZE = 2**32 - 1

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self.host = host
        self.port = port
        self._listener: socket.socket | None = None
        self._client: socket.socket | None = None
        self._server_process: multiprocessing.Process | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, self.port))
        listener.listen(1)
        self._listener = listener
        self.port = listener.getsockname()[1]
        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=_serve_tcp, args=(listener.fileno(),), name="tcp-echo-server"
        )
        process.start()
        self._server_process = process
        listener.close()
        self._listener = None

        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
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
            raise ValueError("message is too large for TCP framing")
        self._client.sendall(struct.pack("!I", len(message)) + message)

    def receive(self) -> bytes:
        self._require_started()
        header = self._recv_exact(self._client, self.HEADER_SIZE)
        (message_size,) = struct.unpack("!I", header)
        return self._recv_exact(self._client, message_size)

    def close(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            client.close()

        listener = self._listener
        self._listener = None
        if listener is not None:
            listener.close()

        process = self._server_process
        self._server_process = None
        if process is not None:
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)
        self._started = False

    @property
    def worker_pid(self) -> int | None:
        return self._server_process.pid if self._server_process is not None else None

    @staticmethod
    def _recv_exact(connection: socket.socket | None, size: int) -> bytes:
        if connection is None:
            raise RuntimeError("adapter is not started")
        return _recv_exact(connection, size)

    def _require_started(self) -> None:
        if not self._started or self._client is None:
            raise RuntimeError("adapter is not started")