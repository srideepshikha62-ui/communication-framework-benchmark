"""RabbitMQ fanout-exchange adapter for the additive 1P-to-N scenario."""

import multiprocessing
import struct
import time
import uuid

import pika

from benchmark.broadcast import BroadcastAdapter


TIMEOUT = 5.0
DATA = b"D"
STOP = b"S"
ACK = b"A"
READY = b"R"
STOP_ACK = b"X"


def _params(host, port, virtual_host):
    return pika.ConnectionParameters(
        host=host, port=port, virtual_host=virtual_host,
        connection_attempts=3, retry_delay=0.2,
        socket_timeout=TIMEOUT, blocked_connection_timeout=TIMEOUT, heartbeat=30,
    )


def _rabbit_consumer(host, port, virtual_host, exchange, reply_queue, consumer_id, ready):
    connection = pika.BlockingConnection(_params(host, port, virtual_host))
    channel = connection.channel()
    channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=False, auto_delete=True)
    queue_name = channel.queue_declare(queue="", exclusive=True, auto_delete=True).method.queue
    channel.queue_bind(queue=queue_name, exchange=exchange)

    def on_message(channel, method, properties, body):
        if body[:1] == STOP:
            channel.basic_publish(
                exchange="", routing_key=reply_queue,
                body=STOP_ACK + struct.pack("!H", consumer_id),
            )
            channel.basic_ack(method.delivery_tag)
            channel.stop_consuming()
            return
        if body[:1] != DATA or len(body) < 9:
            channel.basic_ack(method.delivery_tag)
            return
        channel.basic_publish(
            exchange="", routing_key=reply_queue,
            body=ACK + body[1:9] + struct.pack("!H", consumer_id),
        )
        channel.basic_ack(method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=queue_name, on_message_callback=on_message)
    channel.basic_publish(exchange="", routing_key=reply_queue, body=READY + struct.pack("!H", consumer_id))
    ready.set()
    try:
        channel.start_consuming()
    finally:
        if channel.is_open:
            channel.close()
        if connection.is_open:
            connection.close()


class RabbitMQBroadcastAdapter(BroadcastAdapter):
    def __init__(self, host="127.0.0.1", port=5672, virtual_host="/", timeout=TIMEOUT):
        self.host = host
        self.port = port
        self.virtual_host = virtual_host
        self.timeout = timeout
        namespace = uuid.uuid4().hex
        self.exchange = f"communication-benchmark.fanout.{namespace}"
        self._connection = None
        self._channel = None
        self._reply_queue = None
        self._processes = []
        self._ready_events = []
        self._sequence = 0

    @property
    def consumer_pids(self):
        return tuple(proc.pid for proc in self._processes if proc.pid is not None)

    def start(self, consumer_count):
        self._connection = pika.BlockingConnection(_params(self.host, self.port, self.virtual_host))
        self._channel = self._connection.channel()
        self._channel.exchange_declare(exchange=self.exchange, exchange_type="fanout", durable=False, auto_delete=True)
        self._reply_queue = self._channel.queue_declare(queue="", exclusive=True, auto_delete=True).method.queue
        context = multiprocessing.get_context("fork")
        self._processes = []
        self._ready_events = []
        for consumer_id in range(consumer_count):
            ready = context.Event()
            process = context.Process(
                target=_rabbit_consumer,
                args=(self.host, self.port, self.virtual_host, self.exchange,
                      self._reply_queue, consumer_id, ready),
                name=f"rabbitmq-fanout-consumer-{consumer_id}",
            )
            process.start()
            self._processes.append(process)
            self._ready_events.append(ready)
        self._wait_controls(READY, consumer_count)
        if not all(event.wait(self.timeout) for event in self._ready_events):
            self.close()
            raise TimeoutError("RabbitMQ consumers did not bind fanout queues")

    def send(self, message):
        self._sequence += 1
        self._channel.basic_publish(
            exchange=self.exchange,
            routing_key="",
            body=DATA + struct.pack("!Q", self._sequence) + message,
        )

    def receive(self):
        received = set()
        deadline = time.monotonic() + self.timeout
        while len(received) < len(self._processes) and time.monotonic() < deadline:
            frame = self._get_frame(deadline)
            if frame is None or frame[:1] != ACK or len(frame) != 11:
                continue
            sequence, consumer_id = struct.unpack("!QH", frame[1:])
            if sequence != self._sequence:
                continue
            if consumer_id in received:
                raise RuntimeError(f"duplicate RabbitMQ delivery acknowledgement from consumer {consumer_id}")
            received.add(consumer_id)
        return tuple(sorted(received))

    def _get_frame(self, deadline):
        while time.monotonic() < deadline:
            method, properties, body = self._channel.basic_get(self._reply_queue, auto_ack=True)
            if method is not None:
                return body
            self._connection.process_data_events(time_limit=0.02)
        return None

    def _wait_controls(self, marker, expected_count):
        received = set()
        deadline = time.monotonic() + self.timeout
        while len(received) < expected_count and time.monotonic() < deadline:
            frame = self._get_frame(deadline)
            if frame is not None and frame[:1] == marker and len(frame) == 3:
                (consumer_id,) = struct.unpack("!H", frame[1:])
                received.add(consumer_id)
        if len(received) != expected_count:
            raise TimeoutError(f"received {len(received)}/{expected_count} RabbitMQ control acknowledgements")

    def close(self):
        if self._channel is not None and self._processes:
            try:
                self._channel.basic_publish(exchange=self.exchange, routing_key="", body=STOP)
                self._wait_controls(STOP_ACK, len(self._processes))
            except (TimeoutError, pika.exceptions.AMQPError, OSError):
                pass
        for process in self._processes:
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)
        if self._channel is not None and self._channel.is_open:
            try:
                self._channel.queue_delete(queue=self._reply_queue)
                self._channel.exchange_delete(exchange=self.exchange)
            finally:
                self._channel.close()
        if self._connection is not None and self._connection.is_open:
            self._connection.close()
        self._connection = None
        self._channel = None
        self._ready_events = []
