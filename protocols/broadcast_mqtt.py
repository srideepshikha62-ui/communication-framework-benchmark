"""MQTT 1P-to-N broadcast adapter for the additive fan-out scenario."""

import multiprocessing
import queue
import struct
import threading
import time
import uuid

import paho.mqtt.client as mqtt

from benchmark.broadcast import BroadcastAdapter


QOS = 0
TIMEOUT = 5.0
DATA = b"D"
STOP = b"S"
ACK = b"A"
READY = b"R"
STOP_ACK = b"X"


def _client(client_id: str) -> mqtt.Client:
    return mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=mqtt.MQTTv5,
    )


def _ok(reason) -> bool:
    return getattr(reason, "value", reason) == 0


def _mqtt_consumer(host, port, request_topic, stop_topic, ack_topic, consumer_id, release, subscribed):
    client = _client(f"fanout-consumer-{uuid.uuid4().hex}")
    connected = threading.Event()
    subscribed_local = threading.Event()
    stopping = threading.Event()
    stop_ack_publish = []

    def on_connect(client, userdata, flags, reason_code, properties):
        if _ok(reason_code):
            connected.set()
            client.subscribe([(request_topic, QOS), (stop_topic, QOS)])

    def on_subscribe(client, userdata, mid, reason_codes, properties):
        if all(_ok(code) for code in reason_codes):
            subscribed_local.set()
            subscribed.set()

    def on_message(client, userdata, message):
        if message.topic == stop_topic:
            info = client.publish(
                ack_topic,
                STOP_ACK + struct.pack("!H", consumer_id),
                qos=QOS,
            )
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"MQTT STOP-ACK publish failed: {info.rc}")
            stop_ack_publish.append(info)
            stopping.set()
            return
        if message.topic == request_topic and message.payload[:1] == DATA:
            if len(message.payload) < 9:
                return
            client.publish(
                ack_topic,
                ACK + message.payload[1:9] + struct.pack("!H", consumer_id),
                qos=QOS,
            )

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    try:
        client.connect(host, port, keepalive=30)
        client.loop_start()
        if not connected.wait(TIMEOUT) or not subscribed_local.wait(TIMEOUT):
            raise TimeoutError("MQTT consumer subscription startup timed out")
        if not release.wait(TIMEOUT):
            raise TimeoutError("MQTT fan-out parent startup timed out")
        client.publish(ack_topic, READY + struct.pack("!H", consumer_id), qos=QOS)
        stopping.wait()
        if not stop_ack_publish:
            raise RuntimeError("MQTT worker stopped without publishing STOP-ACK")
        stop_ack_publish[0].wait_for_publish(timeout=TIMEOUT)
        if not stop_ack_publish[0].is_published():
            raise TimeoutError("MQTT STOP-ACK publish did not complete")
    finally:
        client.disconnect()
        client.loop_stop()


class MQTTBroadcastAdapter(BroadcastAdapter):
    def __init__(self, host="127.0.0.1", port=1883, timeout=TIMEOUT):
        self.host = host
        self.port = port
        self.timeout = timeout
        root = f"communication-benchmark/{uuid.uuid4().hex}"
        self.request_topic = root + "/request"
        self.ack_topic = root + "/ack"
        self.stop_topic = root + "/stop"
        self._processes = []
        self._subscribed = []
        self._release = None
        self._client = None
        self._events = queue.Queue()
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
            ready = context.Event()
            process = context.Process(
                target=_mqtt_consumer,
                args=(self.host, self.port, self.request_topic, self.stop_topic,
                      self.ack_topic, consumer_id, self._release, ready),
                name=f"mqtt-broadcast-consumer-{consumer_id}",
            )
            process.start()
            self._processes.append(process)
            self._subscribed.append(ready)

        client = _client(f"fanout-producer-{uuid.uuid4().hex}")
        connected = threading.Event()
        subscribed = threading.Event()

        def on_connect(client, userdata, flags, reason_code, properties):
            if _ok(reason_code):
                connected.set()
                client.subscribe(self.ack_topic, qos=QOS)

        def on_subscribe(client, userdata, mid, reason_codes, properties):
            if all(_ok(code) for code in reason_codes):
                subscribed.set()

        def on_message(client, userdata, message):
            self._events.put(bytes(message.payload))

        client.on_connect = on_connect
        client.on_subscribe = on_subscribe
        client.on_message = on_message
        self._client = client
        try:
            client.connect(self.host, self.port, keepalive=30)
            client.loop_start()
            if not connected.wait(self.timeout) or not subscribed.wait(self.timeout):
                raise TimeoutError("MQTT producer subscription startup timed out")
            if not all(event.wait(self.timeout) for event in self._subscribed):
                raise TimeoutError("MQTT consumers did not subscribe")
            self._release.set()
            self._collect_control(READY, consumer_count)
        except BaseException:
            self.close()
            raise

    def send(self, message):
        self._sequence += 1
        frame = DATA + struct.pack("!Q", self._sequence) + message
        info = self._client.publish(self.request_topic, frame, qos=QOS)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT fan-out publish failed: {info.rc}")

    def receive(self):
        return self._collect_data_acknowledgements(self._sequence, len(self._processes))

    def _collect_data_acknowledgements(self, sequence, expected_count):
        received = set()
        deadline = time.monotonic() + self.timeout
        while len(received) < expected_count and time.monotonic() < deadline:
            try:
                frame = self._events.get(timeout=max(0.001, deadline - time.monotonic()))
            except queue.Empty:
                break
            if frame[:1] != ACK or len(frame) != 11:
                continue
            frame_sequence, consumer_id = struct.unpack("!QH", frame[1:])
            if frame_sequence != sequence:
                continue
            if consumer_id in received:
                raise RuntimeError(f"duplicate MQTT delivery acknowledgement from consumer {consumer_id}")
            received.add(consumer_id)
        return tuple(sorted(received))

    def _collect_control(self, marker, expected_count):
        received = set()
        deadline = time.monotonic() + self.timeout
        while len(received) < expected_count and time.monotonic() < deadline:
            try:
                frame = self._events.get(timeout=max(0.001, deadline - time.monotonic()))
            except queue.Empty:
                break
            if frame[:1] != marker or len(frame) != 3:
                continue
            (consumer_id,) = struct.unpack("!H", frame[1:])
            received.add(consumer_id)
        if len(received) != expected_count:
            raise TimeoutError(f"received {len(received)}/{expected_count} MQTT control acknowledgements")

    def close(self):
        if self._client is not None and self._processes:
            self._client.publish(self.stop_topic, STOP, qos=QOS)
            try:
                self._collect_control(STOP_ACK, len(self._processes))
            except TimeoutError:
                pass
        for process in self._processes:
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)
        if self._client is not None:
            self._client.loop_stop()
            self._client.disconnect()
        self._client = None
        self._subscribed = []
        self._release = None
