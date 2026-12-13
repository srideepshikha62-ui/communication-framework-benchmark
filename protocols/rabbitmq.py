"""Local RabbitMQ request/response adapter."""

import multiprocessing
import time
import uuid

import pika

from benchmark.adapter import CommunicationAdapter


_STOP = b"__communication_benchmark_rabbitmq_stop__"
_IO_TIMEOUT_SECONDS = 5.0


def _connection_parameters(host: str, port: int, virtual_host: str) -> pika.ConnectionParameters:
    return pika.ConnectionParameters(
        host=host,
        port=port,
        virtual_host=virtual_host,
        connection_attempts=3,
        retry_delay=0.2,
        socket_timeout=_IO_TIMEOUT_SECONDS,
        blocked_connection_timeout=_IO_TIMEOUT_SECONDS,
        heartbeat=30,
    )


def _serve_rabbitmq(
    host: str,
    port: int,
    virtual_host: str,
    request_queue: str,
    response_queue: str,
) -> None:
    connection = pika.BlockingConnection(_connection_parameters(host, port, virtual_host))
    channel = connection.channel()
    channel.basic_qos(prefetch_count=1)
    channel.queue_declare(queue=request_queue, durable=True, exclusive=False, auto_delete=False)
    channel.queue_declare(queue=response_queue, durable=True, exclusive=False, auto_delete=False)

    def on_request(channel, method, properties, body) -> None:
        if properties.headers and properties.headers.get("x-control") == "stop":
            channel.basic_publish(
                exchange="",
                routing_key=properties.reply_to,
                body=b"",
                properties=pika.BasicProperties(
                    correlation_id=properties.correlation_id,
                    headers={"x-control": "stop-ack"},
                ),
            )
            channel.basic_ack(delivery_tag=method.delivery_tag)
            channel.stop_consuming()
            return

        channel.basic_publish(
            exchange="",
            routing_key=properties.reply_to,
            body=body,
            properties=pika.BasicProperties(correlation_id=properties.correlation_id),
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)

    try:
        channel.basic_consume(queue=request_queue, on_message_callback=on_request)
        channel.start_consuming()
    finally:
        if channel.is_open:
            channel.close()
        if connection.is_open:
            connection.close()


class RabbitMQAdapter(CommunicationAdapter):
    """Echo messages through a RabbitMQ broker and a child consumer process."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5672,
        virtual_host: str = "/",
    ) -> None:
        self.host = host
        self.port = port
        self.virtual_host = virtual_host
        suffix = uuid.uuid4().hex
        self.request_queue = f"communication-benchmark.request.{suffix}"
        self.response_queue = f"communication-benchmark.response.{suffix}"
        self._connection: pika.BlockingConnection | None = None
        self._channel = None
        self._process: multiprocessing.Process | None = None
        self._pending_correlation_id: str | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            raise RuntimeError("adapter is already started")
        connection = pika.BlockingConnection(
            _connection_parameters(self.host, self.port, self.virtual_host)
        )
        channel = connection.channel()
        channel.queue_declare(
            queue=self.request_queue,
            durable=True,
            exclusive=False,
            auto_delete=False,
        )
        channel.queue_declare(
            queue=self.response_queue,
            durable=True,
            exclusive=False,
            auto_delete=False,
        )
        context = multiprocessing.get_context("fork")
        process = context.Process(
            target=_serve_rabbitmq,
            args=(
                self.host,
                self.port,
                self.virtual_host,
                self.request_queue,
                self.response_queue,
            ),
            name="rabbitmq-echo-worker",
        )
        try:
            process.start()
        except BaseException:
            channel.queue_delete(queue=self.request_queue)
            channel.queue_delete(queue=self.response_queue)
            channel.close()
            connection.close()
            raise
        self._connection = connection
        self._channel = channel
        self._process = process
        self._started = True

    def send(self, message: bytes) -> None:
        self._require_started()
        if self._pending_correlation_id is not None:
            raise RuntimeError("receive() must be called before sending another message")
        correlation_id = uuid.uuid4().hex
        try:
            self._channel.basic_publish(
                exchange="",
                routing_key=self.request_queue,
                body=message,
                properties=pika.BasicProperties(
                    correlation_id=correlation_id,
                    reply_to=self.response_queue,
                ),
            )
        except (pika.exceptions.AMQPError, OSError) as error:
            raise RuntimeError("RabbitMQ request publish failed") from error
        self._pending_correlation_id = correlation_id

    def receive(self) -> bytes:
        self._require_started()
        if self._pending_correlation_id is None:
            raise RuntimeError("send() must be called before receive()")
        deadline = time.monotonic() + _IO_TIMEOUT_SECONDS
        try:
            while time.monotonic() < deadline:
                method, properties, body = self._channel.basic_get(
                    queue=self.response_queue, auto_ack=True
                )
                if method is None:
                    self._connection.process_data_events(time_limit=0.05)
                    continue
                if properties.correlation_id != self._pending_correlation_id:
                    raise RuntimeError("RabbitMQ response correlation ID mismatch")
                self._pending_correlation_id = None
                return body
        except (pika.exceptions.AMQPError, OSError) as error:
            raise RuntimeError("RabbitMQ response receive failed") from error
        raise TimeoutError("timed out waiting for RabbitMQ response")

    def close(self) -> None:
        process = self._process
        if process is not None and process.is_alive() and self._started:
            try:
                self._channel.basic_publish(
                    exchange="",
                    routing_key=self.request_queue,
                    body=_STOP,
                    properties=pika.BasicProperties(
                        correlation_id=uuid.uuid4().hex,
                        reply_to=self.response_queue,
                        headers={"x-control": "stop"},
                    ),
                )
            except (pika.exceptions.AMQPError, OSError):
                pass
            process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=1)

        channel = self._channel
        connection = self._connection
        self._channel = None
        self._connection = None
        self._process = None
        self._started = False
        self._pending_correlation_id = None
        if channel is not None and channel.is_open:
            try:
                channel.queue_delete(queue=self.request_queue)
                channel.queue_delete(queue=self.response_queue)
            finally:
                channel.close()
        if connection is not None and connection.is_open:
            connection.close()

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    def _require_started(self) -> None:
        if not self._started or self._channel is None or self._connection is None:
            raise RuntimeError("adapter is not started")