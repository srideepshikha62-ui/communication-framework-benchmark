"""NATS subject fan-out adapter for the additive 1P-to-N scenario."""

import asyncio
import multiprocessing
import queue
import struct
import threading
import time
import uuid

import nats

from benchmark.broadcast import BroadcastAdapter


TIMEOUT = 5.0
DATA = b"D"
STOP = b"S"
ACK = b"A"
READY = b"R"
STOP_ACK = b"X"


async def _nats_consumer(url, request_subject, stop_subject, ack_subject, consumer_id, release, subscribed):
    client = await nats.connect(url, connect_timeout=TIMEOUT, reconnect_time_wait=1)
    stopped = asyncio.Event()

    async def on_request(message):
        if message.data[:1] != DATA or len(message.data) < 9:
            return
        await client.publish(ack_subject, ACK + message.data[1:9] + struct.pack("!H", consumer_id))

    async def on_stop(message):
        await client.publish(ack_subject, STOP_ACK + struct.pack("!H", consumer_id))
        await client.flush()
        stopped.set()

    await client.subscribe(request_subject, cb=on_request)
    await client.subscribe(stop_subject, cb=on_stop)
    await client.flush()
    subscribed.set()
    try:
        if not await asyncio.to_thread(release.wait, TIMEOUT):
            raise TimeoutError("NATS fan-out parent startup timed out")
        await client.publish(ack_subject, READY + struct.pack("!H", consumer_id))
        await client.flush()
        await stopped.wait()
    finally:
        await client.drain()


def _nats_worker(*args):
    asyncio.run(_nats_consumer(*args))


class NATSBroadcastAdapter(BroadcastAdapter):
    def __init__(self, url="nats://127.0.0.1:4222", timeout=TIMEOUT):
        self.url = url
        self.timeout = timeout
        root = f"communication-benchmark.{uuid.uuid4().hex}"
        self.request_subject = root + ".request"
        self.ack_subject = root + ".ack"
        self.stop_subject = root + ".stop"
        self._subscribed = []
        self._release = None
        self._loop = None
        self._thread = None
        self._client = None
        self._events = None
        self._sequence = 0

    @property
    def consumer_pids(self):
        return tuple(proc.pid for proc in self._processes if proc.pid is not None)

    def start(self, consumer_count):
        context = multiprocessing.get_context("fork")
        self._release = context.Event()
        self._processes = []
        self._subscribed = []
        for consumer_id in range(consumer_count):
            subscribed = context.Event()
            process = context.Process(
                target=_nats_worker,
                args=(self.url, self.request_subject, self.stop_subject,
                      self.ack_subject, consumer_id, self._release, subscribed),
                name=f"nats-broadcast-consumer-{consumer_id}",
            )
            process.start()
            self._processes.append(process)
            self._subscribed.append(subscribed)

        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="nats-broadcast-parent", daemon=True)
        self._thread.start()
        try:
            self._run(self._connect_parent(), self.timeout)
            if not all(event.wait(self.timeout) for event in self._subscribed):
                raise TimeoutError("NATS consumers did not subscribe")
            self._release.set()
            self._collect_control(READY, consumer_count)
        except BaseException:
            self.close()
            raise

    async def _connect_parent(self):
        self._events = asyncio.Queue()
        self._client = await nats.connect(self.url, connect_timeout=self.timeout, reconnect_time_wait=1)

        async def on_ack(message):
            self._events.put_nowait(bytes(message.data))

        await self._client.subscribe(self.ack_subject, cb=on_ack)
        await self._client.flush()

    def send(self, message):
        self._sequence += 1
        self._run(self._publish(DATA + struct.pack("!Q", self._sequence) + message), self.timeout)

    async def _publish(self, data):
        await self._client.publish(self.request_subject, data)
        await self._client.flush()

    async def _publish_stop(self):
        await self._client.publish(self.stop_subject, STOP)
        await self._client.flush()

    def receive(self):
        return self._collect_data_acknowledgements(self._sequence, len(self._processes))

    def _collect_data_acknowledgements(self, sequence, expected_count):
        received = set()
        deadline = time.monotonic() + self.timeout
        while len(received) < expected_count and time.monotonic() < deadline:
            frame = self._run(self._get_event(deadline), max(0.01, deadline - time.monotonic() + 0.1))
            if frame is None:
                break
            if frame[:1] != ACK or len(frame) != 11:
                continue
            frame_sequence, consumer_id = struct.unpack("!QH", frame[1:])
            if frame_sequence != sequence:
                continue
            if consumer_id in received:
                raise RuntimeError(f"duplicate NATS delivery acknowledgement from consumer {consumer_id}")
            received.add(consumer_id)
        return tuple(sorted(received))

    async def _get_event(self, deadline):
        remaining = max(0.001, deadline - time.monotonic())
        try:
            return await asyncio.wait_for(self._events.get(), remaining)
        except asyncio.TimeoutError:
            return None

    def _collect_control(self, marker, expected_count):
        received = set()
        deadline = time.monotonic() + self.timeout
        while len(received) < expected_count and time.monotonic() < deadline:
            frame = self._run(self._get_event(deadline), max(0.01, deadline - time.monotonic() + 0.1))
            if frame is None:
                break
            if frame[:1] == marker and len(frame) == 3:
                (consumer_id,) = struct.unpack("!H", frame[1:])
                received.add(consumer_id)
        if len(received) != expected_count:
            raise TimeoutError(f"received {len(received)}/{expected_count} NATS control acknowledgements")

    def close(self):
        if self._client is not None and self._processes:
            try:
                self._run(self._publish_stop(), self.timeout)
                self._collect_control(STOP_ACK, len(self._processes))
            except (TimeoutError, RuntimeError):
                pass
        for process in self._processes:
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)
        if self._client is not None:
            try:
                self._run(self._client.drain(), self.timeout)
            except (TimeoutError, RuntimeError):
                pass
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=1)
        self._client = None
        self._events = None
        self._subscribed = []
        self._release = None
        self._loop = None
        self._thread = None

    def _run(self, coroutine, timeout):
        future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        try:
            return future.result(timeout)
        except TimeoutError:
            future.cancel()
            raise
