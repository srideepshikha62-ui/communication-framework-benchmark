"""Local process-backed NATS request/response adapter."""

import asyncio
import multiprocessing
import threading
import uuid

import nats

from benchmark.adapter import CommunicationAdapter


_TIMEOUT_SECONDS = 5.0
_READY = b"ready"
_STOP = b"stop"
_STOP_ACK = b"stop-ack"


async def _connect(url: str) -> nats.NATSClient:
    return await nats.connect(url, connect_timeout=_TIMEOUT_SECONDS, reconnect_time_wait=1)


async def _serve_nats(
    url: str,
    request_subject: str,
    response_subject: str,
    ready_subject: str,
    stop_subject: str,
    stop_ack_subject: str,
    parent_ready: multiprocessing.synchronize.Event,
    child_subscribed: multiprocessing.synchronize.Event,
) -> None:
    client = await _connect(url)
    stop_event = asyncio.Event()

    async def on_request(message) -> None:
        await client.publish(response_subject, message.data)

    async def on_stop(message) -> None:
        await client.publish(stop_ack_subject, _STOP_ACK)
        await client.flush()
        stop_event.set()

    await client.subscribe(request_subject, cb=on_request)
    await client.subscribe(stop_subject, cb=on_stop)
    await client.flush()
    child_subscribed.set()
    while not parent_ready.is_set():
        await asyncio.sleep(0.01)
    await client.publish(ready_subject, _READY)
    await client.flush()
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=_TIMEOUT_SECONDS * 2)
    finally:
        await client.drain()


def _worker_entry(
    url: str,
    request_subject: str,
    response_subject: str,
    ready_subject: str,
    stop_subject: str,
    stop_ack_subject: str,
    parent_ready: multiprocessing.synchronize.Event,
    child_subscribed: multiprocessing.synchronize.Event,
) -> None:
    asyncio.run(
        _serve_nats(
            url,
            request_subject,
            response_subject,
            ready_subject,
            stop_subject,
            stop_ack_subject,
            parent_ready,
            child_subscribed,
        )
    )


class NATSAdapter(CommunicationAdapter):
    """Echo messages through a local NATS server and a child worker process."""

    def __init__(self, url: str = "nats://127.0.0.1:4222") -> None:
        self.url = url
        namespace = f"communication-benchmark.{uuid.uuid4().hex}"
        self.request_subject = f"{namespace}.request"
        self.response_subject = f"{namespace}.response"
        self.ready_subject = f"{namespace}.ready"
        self.stop_subject = f"{namespace}.stop"
        self.stop_ack_subject = f"{namespace}.stop_ack"
        self._process: multiprocessing.Process | None = None
        self._parent_ready: multiprocessing.synchronize.Event | None = None
        self._child_subscribed: multiprocessing.synchronize.Event | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._client: nats.NATSClient | None = None
        self._response_queue: asyncio.Queue[bytes] | None = None
        self._ready_event: asyncio.Event | None = None
        self._stop_ack_event: asyncio.Event | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        context = multiprocessing.get_context("fork")
        parent_ready = context.Event()
        child_subscribed = context.Event()
        process = context.Process(
            target=_worker_entry,
            args=(
                self.url,
                self.request_subject,
                self.response_subject,
                self.ready_subject,
                self.stop_subject,
                self.stop_ack_subject,
                parent_ready,
                child_subscribed,
            ),
            name="nats-echo-worker",
        )
        process.start()
        self._process = process
        self._parent_ready = parent_ready
        self._child_subscribed = child_subscribed
        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(
            target=self._loop.run_forever, name="nats-parent-loop", daemon=True
        )
        self._loop_thread.start()
        try:
            self._run_coroutine(self._parent_setup(), _TIMEOUT_SECONDS)
            if not child_subscribed.wait(_TIMEOUT_SECONDS):
                raise TimeoutError("NATS worker subscription timed out")
            parent_ready.set()
            self._run_coroutine(self._wait_ready(), _TIMEOUT_SECONDS)
            self._started = True
        except BaseException:
            self.close()
            raise

    async def _parent_setup(self) -> None:
        self._client = await _connect(self.url)
        self._response_queue = asyncio.Queue()
        self._ready_event = asyncio.Event()
        self._stop_ack_event = asyncio.Event()

        async def on_response(message) -> None:
            await self._response_queue.put(bytes(message.data))

        async def on_ready(message) -> None:
            if message.data == _READY:
                self._ready_event.set()

        async def on_stop_ack(message) -> None:
            if message.data == _STOP_ACK:
                self._stop_ack_event.set()

        await self._client.subscribe(self.response_subject, cb=on_response)
        await self._client.subscribe(self.ready_subject, cb=on_ready)
        await self._client.subscribe(self.stop_ack_subject, cb=on_stop_ack)
        await self._client.flush()

    async def _wait_ready(self) -> None:
        await asyncio.wait_for(self._ready_event.wait(), timeout=_TIMEOUT_SECONDS)

    def send(self, message: bytes) -> None:
        self._require_started()
        self._run_coroutine(self._publish_request(message), _TIMEOUT_SECONDS)

    async def _publish_request(self, message: bytes) -> None:
        await self._client.publish(self.request_subject, message)
        await self._client.flush()

    def receive(self) -> bytes:
        self._require_started()
        return self._run_coroutine(self._receive_response(), _TIMEOUT_SECONDS)

    async def _receive_response(self) -> bytes:
        return await asyncio.wait_for(self._response_queue.get(), timeout=_TIMEOUT_SECONDS)

    def close(self) -> None:
        process = self._process
        if process is not None and process.is_alive():
            try:
                self._run_coroutine(self._publish_stop(), _TIMEOUT_SECONDS)
                self._run_coroutine(self._stop_ack_event.wait(), _TIMEOUT_SECONDS)
            except (TimeoutError, RuntimeError):
                pass
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)

        if self._client is not None and self._loop is not None:
            try:
                self._run_coroutine(self._client.drain(), _TIMEOUT_SECONDS)
            except (TimeoutError, RuntimeError):
                pass
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._loop_thread is not None:
            self._loop_thread.join(timeout=1)
        self._process = None
        self._parent_ready = None
        self._child_subscribed = None
        self._client = None
        self._loop = None
        self._loop_thread = None
        self._response_queue = None
        self._ready_event = None
        self._stop_ack_event = None
        self._started = False

    async def _publish_stop(self) -> None:
        await self._client.publish(self.stop_subject, _STOP)
        await self._client.flush()

    def _run_coroutine(self, coroutine, timeout: float):
        if self._loop is None:
            raise RuntimeError("NATS event loop is not running")
        future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        try:
            return future.result(timeout=timeout)
        except TimeoutError:
            future.cancel()
            raise

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    def _require_started(self) -> None:
        if not self._started or self._client is None:
            raise RuntimeError("adapter is not started")