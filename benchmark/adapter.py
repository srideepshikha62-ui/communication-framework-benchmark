"""Common interface implemented by communication transports."""

from abc import ABC, abstractmethod


class CommunicationAdapter(ABC):
    """Synchronous lifecycle and message operations for a benchmark transport."""

    @abstractmethod
    def start(self) -> None:
        """Start the transport and make it ready for messages."""

    @abstractmethod
    def send(self, message: bytes) -> None:
        """Send one message."""

    @abstractmethod
    def receive(self) -> bytes:
        """Receive one message."""

    @abstractmethod
    def close(self) -> None:
        """Release transport resources."""