"""Local MQTT request/response adapter."""

import multiprocessing
import threading
import time
import uuid

import paho.mqtt.client as mqtt

from benchmark.adapter import CommunicationAdapter


_QOS = 0
_TIMEOUT_SECONDS = 5.0
_READY = b"ready"
_STOP = b"stop"
_STOP_ACK = b"stop-ack"


def _reason_code_ok(reason_code) -> bool:
    return getattr(reason_code, "value", reason_code) == 0


def _make_client(client_id: str) -> mqtt.Client:
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=mqtt.MQTTv5,
    )
    client.reconnect_delay_set(min_delay=1, max_delay=2)
    return client


def _serve_mqtt(
    host: str,
    port: int,
    request_topic: str,
    response_topic: str,
    ready_topic: str,
    stop_topic: str,
    stop_ack_topic: str,
    parent_ready: multiprocessing.synchronize.Event,
) -> None:
    connected = threading.Event()
    subscribed = threading.Event()
    stopping = threading.Event()
    client = _make_client(f"communication-benchmark-worker-{uuid.uuid4().hex}")

    def on_connect(client, userdata, flags, reason_code, properties) -> None:
        if not _reason_code_ok(reason_code):
            return
        connected.set()
        client.subscribe(
            [(request_topic, _QOS), (stop_topic, _QOS)], qos=_QOS
        )

    def on_subscribe(client, userdata, mid, reason_codes, properties) -> None:
        if all(_reason_code_ok(reason_code) for reason_code in reason_codes):
            subscribed.set()

    def on_message(client, userdata, message) -> None:
        if message.topic == stop_topic:
            client.publish(stop_ack_topic, _STOP_ACK, qos=_QOS)
            stopping.set()
            return
        if message.topic == request_topic:
            client.publish(response_topic, message.payload, qos=_QOS)

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    try:
        client.connect(host, port, keepalive=30)
        client.loop_start()
        if not connected.wait(_TIMEOUT_SECONDS):
            raise TimeoutError("MQTT worker connection timed out")
        if not subscribed.wait(_TIMEOUT_SECONDS):
            raise TimeoutError("MQTT worker subscription timed out")
        if not parent_ready.wait(_TIMEOUT_SECONDS):
            raise TimeoutError("MQTT parent readiness signal timed out")
        client.publish(ready_topic, _READY, qos=_QOS)
        stopping.wait(_TIMEOUT_SECONDS * 2)
    finally:
        client.disconnect()
        client.loop_stop()


class MQTTAdapter(CommunicationAdapter):
    """Echo messages through a local MQTT broker and child process.

    QoS 0 is used for the baseline: it measures best-effort MQTT publish and
    subscription traversal without broker-level delivery acknowledgement.
    """

    def __init__(self, host: str = "127.0.0.1", port: int = 1883) -> None:
        if port < 1 or port > 65_535:
            raise ValueError("port must be between 1 and 65535")
        self.host = host
        self.port = port
        namespace = f"communication-benchmark/{uuid.uuid4().hex}"
        self.request_topic = f"{namespace}/request"
        self.response_topic = f"{namespace}/response"
        self.ready_topic = f"{namespace}/ready"
        self.stop_topic = f"{namespace}/stop"
        self.stop_ack_topic = f"{namespace}/stop-ack"
        self._client: mqtt.Client | None = None
        self._process: multiprocessing.Process | None = None
        self._connected = threading.Event()
        self._subscribed = threading.Event()
        self._ready = threading.Event()
        self._response_ready = threading.Event()
        self._stop_ack = threading.Event()
        self._parent_ready: multiprocessing.synchronize.Event | None = None
        self._response: bytes | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        self._connected.clear()
        self._subscribed.clear()
        self._ready.clear()
        self._response_ready.clear()
        self._stop_ack.clear()
        self._response = None
        context = multiprocessing.get_context("fork")
        parent_ready = context.Event()
        process = context.Process(
            target=_serve_mqtt,
            args=(
                self.host,
                self.port,
                self.request_topic,
                self.response_topic,
                self.ready_topic,
                self.stop_topic,
                self.stop_ack_topic,
                parent_ready,
            ),
            name="mqtt-echo-worker",
        )
        process.start()
        self._process = process
        self._parent_ready = parent_ready
        client = _make_client(f"communication-benchmark-parent-{uuid.uuid4().hex}")

        def on_connect(client, userdata, flags, reason_code, properties) -> None:
            if _reason_code_ok(reason_code):
                self._connected.set()
                client.subscribe(
                    [
                        (self.response_topic, _QOS),
                        (self.ready_topic, _QOS),
                        (self.stop_ack_topic, _QOS),
                    ],
                    qos=_QOS,
                )

        def on_subscribe(client, userdata, mid, reason_codes, properties) -> None:
            if all(_reason_code_ok(reason_code) for reason_code in reason_codes):
                self._subscribed.set()

        def on_message(client, userdata, message) -> None:
            if message.topic == self.ready_topic and message.payload == _READY:
                self._ready.set()
            elif message.topic == self.stop_ack_topic and message.payload == _STOP_ACK:
                self._stop_ack.set()
            elif message.topic == self.response_topic:
                self._response = bytes(message.payload)
                self._response_ready.set()

        client.on_connect = on_connect
        client.on_subscribe = on_subscribe
        client.on_message = on_message
        try:
            client.connect(self.host, self.port, keepalive=30)
            client.loop_start()
            self._client = client
            if not self._connected.wait(_TIMEOUT_SECONDS):
                raise TimeoutError("MQTT parent connection timed out")
            if not self._subscribed.wait(_TIMEOUT_SECONDS):
                raise TimeoutError("MQTT parent subscription timed out")
            parent_ready.set()
            if not self._ready.wait(_TIMEOUT_SECONDS):
                raise TimeoutError("MQTT worker readiness timed out")
            self._started = True
        except BaseException:
            if self._process is not None and self._process.is_alive():
                parent_ready.set()
                self._process.terminate()
                self._process.join(timeout=1)
            client.loop_stop()
            client.disconnect()
            self._client = None
            self._parent_ready = None
            raise

    def send(self, message: bytes) -> None:
        self._require_started()
        self._response_ready.clear()
        result = self._client.publish(self.request_topic, message, qos=_QOS)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed with code {result.rc}")

    def receive(self) -> bytes:
        self._require_started()
        if not self._response_ready.wait(_TIMEOUT_SECONDS):
            raise TimeoutError("timed out waiting for MQTT response")
        response = self._response
        self._response = None
        if response is None:
            raise RuntimeError("MQTT response was empty")
        return response

    def close(self) -> None:
        process = self._process
        client = self._client
        if process is not None and process.is_alive() and self._started:
            result = client.publish(self.stop_topic, _STOP, qos=_QOS)
            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                self._stop_ack.wait(_TIMEOUT_SECONDS)
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)

        self._process = None
        self._parent_ready = None
        self._started = False
        self._client = None
        if client is not None:
            client.loop_stop()
            client.disconnect()

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    def _require_started(self) -> None:
        if not self._started or self._client is None:
            raise RuntimeError("adapter is not started")