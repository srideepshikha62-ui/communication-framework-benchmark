"""ZeroMQ PUB/SUB fan-out adapter for the additive 1P-to-N scenario."""

import multiprocessing
import struct
import time
import zmq

from benchmark.broadcast import BroadcastAdapter


TIMEOUT_MS = 5000
DATA = b"D"
STOP = b"S"
ACK = b"A"
READY = b"R"
STOP_ACK = b"X"


def _consumer(endpoint_pub, endpoint_ack, endpoints_ready, consumer_id):
    endpoints_ready.wait()
    pub_endpoint = bytes(endpoint_pub[:]).split(b"\0", 1)[0].decode()
    ack_endpoint = bytes(endpoint_ack[:]).split(b"\0", 1)[0].decode()
    context = zmq.Context()
    subscriber = context.socket(zmq.SUB)
    acknowledger = context.socket(zmq.PUSH)
    subscriber.setsockopt(zmq.LINGER, 0)
    acknowledger.setsockopt(zmq.LINGER, 0)
    subscriber.setsockopt(zmq.SUBSCRIBE, b"")
    subscriber.connect(pub_endpoint)
    acknowledger.connect(ack_endpoint)
    acknowledger.send(READY + struct.pack("!H", consumer_id))
    try:
        while True:
            frame = subscriber.recv()
            if frame[:1] == STOP:
                acknowledger.send(STOP_ACK + struct.pack("!H", consumer_id))
                return
            if frame[:1] != DATA or len(frame) < 9:
                continue
            acknowledger.send(ACK + frame[1:9] + struct.pack("!H", consumer_id))
    finally:
        subscriber.close(linger=0)
        acknowledger.close(linger=0)
        context.term()


class ZeroMQBroadcastAdapter(BroadcastAdapter):
    def __init__(self, host="127.0.0.1", timeout_ms=TIMEOUT_MS):
        self.host = host
        self.timeout_ms = timeout_ms
        self._processes = []
        self._context = None
        self._publisher = None
        self._acknowledger = None
        self._sequence = 0

    @property
    def consumer_pids(self):
        return tuple(proc.pid for proc in self._processes if proc.pid is not None)

    def start(self, consumer_count):
        context = multiprocessing.get_context("fork")
        endpoint_pub = context.Array("c", 256)
        endpoint_ack = context.Array("c", 256)
        endpoints_ready = context.Event()
        self._processes = []
        for consumer_id in range(consumer_count):
            process = context.Process(
                target=_consumer,
                args=(endpoint_pub, endpoint_ack, endpoints_ready, consumer_id),
                name=f"zeromq-fanout-consumer-{consumer_id}",
            )
            process.start()
            self._processes.append(process)

        self._context = zmq.Context()
        self._publisher = self._context.socket(zmq.XPUB)
        self._acknowledger = self._context.socket(zmq.PULL)
        self._publisher.setsockopt(zmq.LINGER, 0)
        self._publisher.setsockopt(zmq.XPUB_VERBOSE, 1)
        self._acknowledger.setsockopt(zmq.LINGER, 0)
        pub_port = self._publisher.bind_to_random_port(f"tcp://{self.host}")
        ack_port = self._acknowledger.bind_to_random_port(f"tcp://{self.host}")
        endpoint_pub.value = f"tcp://{self.host}:{pub_port}".encode()
        endpoint_ack.value = f"tcp://{self.host}:{ack_port}".encode()
        endpoints_ready.set()
        self._wait_subscriptions(consumer_count)

    def _wait_subscriptions(self, expected):
        poller = zmq.Poller()
        poller.register(self._publisher, zmq.POLLIN)
        poller.register(self._acknowledger, zmq.POLLIN)
        subscribed = set()
        ready = set()
        deadline = time.monotonic() + self.timeout_ms / 1000
        while len(subscribed) < expected or len(ready) < expected:
            remaining = int(max(0, deadline - time.monotonic()) * 1000)
            if remaining <= 0:
                self.close()
                raise TimeoutError("ZeroMQ consumers did not become ready")
            events = dict(poller.poll(remaining))
            if self._publisher in events:
                subscription = self._publisher.recv()
                if subscription[:1] == b"\x01":
                    subscribed.add(len(subscribed))
            if self._acknowledger in events:
                frame = self._acknowledger.recv()
                if frame[:1] == READY and len(frame) == 3:
                    (consumer_id,) = struct.unpack("!H", frame[1:])
                    ready.add(consumer_id)

    def send(self, message):
        self._sequence += 1
        self._publisher.send(DATA + struct.pack("!Q", self._sequence) + message)

    def receive(self):
        received = set()
        deadline = time.monotonic() + self.timeout_ms / 1000
        poller = zmq.Poller()
        poller.register(self._acknowledger, zmq.POLLIN)
        while len(received) < len(self._processes) and time.monotonic() < deadline:
            remaining = int(max(0, deadline - time.monotonic()) * 1000)
            events = dict(poller.poll(remaining))
            if self._acknowledger not in events:
                break
            frame = self._acknowledger.recv()
            if frame[:1] != ACK or len(frame) != 11:
                continue
            sequence, consumer_id = struct.unpack("!QH", frame[1:])
            if sequence != self._sequence:
                continue
            if consumer_id in received:
                raise RuntimeError(f"duplicate ZeroMQ delivery acknowledgement from consumer {consumer_id}")
            received.add(consumer_id)
        return tuple(sorted(received))

    def close(self):
        if self._publisher is not None and self._processes:
            try:
                self._publisher.send(STOP)
                received = set()
                poller = zmq.Poller()
                poller.register(self._acknowledger, zmq.POLLIN)
                deadline = time.monotonic() + 1.0
                while len(received) < len(self._processes) and time.monotonic() < deadline:
                    events = dict(poller.poll(max(1, int((deadline - time.monotonic()) * 1000))))
                    if self._acknowledger not in events:
                        break
                    frame = self._acknowledger.recv()
                    if frame[:1] == STOP_ACK and len(frame) == 3:
                        (consumer_id,) = struct.unpack("!H", frame[1:])
                        received.add(consumer_id)
            except zmq.ZMQError:
                pass
        for process in self._processes:
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)
        for sock in (self._publisher, self._acknowledger):
            if sock is not None:
                sock.close(linger=0)
        if self._context is not None:
            self._context.term()
        self._publisher = None
        self._acknowledger = None
        self._context = None
