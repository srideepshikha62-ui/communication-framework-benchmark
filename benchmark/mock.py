"""In-memory adapter used to exercise the benchmark without a framework."""

from collections import deque

from .adapter import CommunicationAdapter


class MockAdapter(CommunicationAdapter):
    """Echo messages through an in-memory queue."""

    def __init__(self) -> None:
        self._messages: deque[bytes] = deque()
        self.started = False
        self.sent_messages = 0

    def start(self) -> None:
        self._messages.clear()
        self.started = True
        self.sent_messages = 0

    def send(self, message: bytes) -> None:
        if not self.started:
            raise RuntimeError("adapter is not started")
        self._messages.append(message)
        self.sent_messages += 1

    def receive(self) -> bytes:
        if not self.started:
            raise RuntimeError("adapter is not started")
        return self._messages.popleft()

    def close(self) -> None:
        self._messages.clear()
        self.started = False