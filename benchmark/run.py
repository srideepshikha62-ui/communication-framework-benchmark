"""Command-line entry point for the mock benchmark."""

import argparse

from .mock import MockAdapter
from .runner import (
    DEFAULT_MESSAGE_SIZES,
    BenchmarkConfig,
    BenchmarkRunner,
    run_message_size_matrix,
    write_csv,
    write_raw_latency_csv,
)
from .broadcast import (
    BROADCAST_MESSAGE_SIZES,
    BROADCAST_SCENARIO,
    BroadcastRunner,
    write_broadcast_csv,
    write_broadcast_raw_csv,
)
from protocols.pipe import PipeAdapter
from protocols.mqtt import MQTTAdapter
from protocols.nats import NATSAdapter
from protocols.grpc import GRPCAdapter
from protocols.rabbitmq import RabbitMQAdapter
from protocols.shared_memory import SharedMemoryAdapter
from protocols.tcp import TCPAdapter
from protocols.udp import UDPAdapter
from protocols.unix_socket import UnixDomainSocketAdapter
from protocols.zeromq import ZeroMQAdapter
from protocols.broadcast_mqtt import MQTTBroadcastAdapter
from protocols.broadcast_nats import NATSBroadcastAdapter
from protocols.broadcast_rabbitmq import RabbitMQBroadcastAdapter
from protocols.broadcast_zeromq import ZeroMQBroadcastAdapter


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the communication benchmark core")
    parser.add_argument(
        "--adapter",
        choices=(
            "mock",
            "tcp",
            "udp",
            "unix_socket",
            "pipe",
            "shared_memory",
            "zeromq",
            "rabbitmq",
            "mqtt",
            "nats",
            "grpc",
        ),
        default="mock",
    )
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--message-size", type=int, default=1024)
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--warmup-messages", type=int, default=100)
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--output", default="results/mock.csv")
    parser.add_argument("--raw-output", default=None)
    parser.add_argument("--message-sizes", default=None)
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument(
        "--scenario",
        choices=("1p1c_request_response", BROADCAST_SCENARIO),
        default="1p1c_request_response",
    )
    parser.add_argument("--consumers", type=int, choices=(2, 4), default=2)
    args = parser.parse_args()

    if args.scenario == BROADCAST_SCENARIO:
        broadcast_types = {
            "rabbitmq": RabbitMQBroadcastAdapter,
            "mqtt": MQTTBroadcastAdapter,
            "nats": NATSBroadcastAdapter,
            "zeromq": ZeroMQBroadcastAdapter,
        }
        adapter_type = broadcast_types.get(args.adapter)
        if adapter_type is None:
            parser.error(
                f"{args.adapter} does not currently support native 1P-to-N broadcast; "
                "available frameworks: rabbitmq, mqtt, nats, zeromq"
            )
        sizes = (
            BROADCAST_MESSAGE_SIZES
            if args.matrix
            else tuple(int(size.strip()) for size in args.message_sizes.split(",") if size.strip())
            if args.message_sizes
            else (args.message_size,)
        )
        invalid = [size for size in sizes if size not in BROADCAST_MESSAGE_SIZES]
        if invalid:
            parser.error(
                f"broadcast sizes must be selected from {BROADCAST_MESSAGE_SIZES}; invalid: {invalid}"
            )
        results = []
        for size in sizes:
            results.extend(BroadcastRunner(
                adapter_type,
                framework=args.adapter,
                message_size=size,
                messages=args.messages,
                warmup_messages=args.warmup_messages,
                trials=args.trials,
                consumers=args.consumers,
                scenario=BROADCAST_SCENARIO,
            ).run())
        write_broadcast_csv(results, args.output)
        raw_output = args.raw_output or str(args.output).replace(".csv", "_latencies.csv")
        write_broadcast_raw_csv(results, raw_output)
        print(f"Wrote {len(results)} broadcast trial(s) to {args.output}")
        return

    config = BenchmarkConfig(
        message_size=args.message_size,
        messages=args.messages,
        warmup_messages=args.warmup_messages,
        trials=args.trials,
    )
    adapter_types = {
        "mock": MockAdapter,
        "tcp": TCPAdapter,
        "udp": UDPAdapter,
        "unix_socket": UnixDomainSocketAdapter,
        "pipe": PipeAdapter,
        "shared_memory": SharedMemoryAdapter,
        "zeromq": ZeroMQAdapter,
        "rabbitmq": RabbitMQAdapter,
        "mqtt": MQTTAdapter,
        "nats": NATSAdapter,
        "grpc": GRPCAdapter,
    }
    adapter_type = adapter_types[args.adapter]
    if args.adapter in ("mock", "pipe", "unix_socket", "shared_memory", "rabbitmq", "mqtt", "nats"):
        adapter_factory = adapter_type
    else:
        adapter_factory = lambda: adapter_type(port=args.port)
    if args.message_sizes is None and not args.matrix:
        results = BenchmarkRunner(
            adapter_factory, config, framework=args.adapter
        ).run()
    else:
        message_sizes = DEFAULT_MESSAGE_SIZES if args.matrix else tuple(
            int(size.strip()) for size in args.message_sizes.split(",") if size.strip()
        )
        results = run_message_size_matrix(
            adapter_factory, config, framework=args.adapter, message_sizes=message_sizes
        )
    write_csv(results, args.output)
    raw_output = args.raw_output
    if raw_output is None:
        raw_output = str(args.output).replace(".csv", "_latencies.csv")
    write_raw_latency_csv(results, raw_output)
    print(f"Wrote {len(results)} trial(s) to {args.output}")


if __name__ == "__main__":
    main()