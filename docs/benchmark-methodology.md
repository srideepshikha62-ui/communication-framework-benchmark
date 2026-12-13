# Benchmark Methodology

## Baseline

Phase 1 measures a local 1P->1C request/response scenario named
`1p1c_request_response`. Each trial creates a fresh adapter and therefore a
fresh worker process and transport state.

The benchmark measures one complete logical `send()` -> `receive()` exchange
per message using `time.perf_counter_ns()`. Startup and adapter initialization
are excluded from per-message latency. Warm-up exchanges run before timing and
are excluded from all measured samples, duration, and throughput.

Average latency is the arithmetic mean of the measured samples. P99 uses the
nearest-rank percentile: the sample at rank `ceil(0.99 * N)` after sorting.
Messages/second is measured message count divided by measured trial duration.
Bytes/second is messages/second multiplied by configured message size.

## Trial isolation

Trials use an adapter factory. A new adapter, worker process, connection, and
framework-specific state are created for every trial. A message-size matrix
runs the same configuration independently for each configured size. Final
experiments should record configuration and environment metadata from the
summary CSV and retain the raw latency CSV.

## Resource measurement

The runner records parent and worker process CPU time deltas and RSS snapshots
using `psutil`, sampled around the warm-up plus measured workload window. The
parent is the benchmark process. The worker is identified from the adapter's
`worker_pid` property. Broker PID/resource fields are unavailable unless an
explicit broker PID is supplied; no unrelated system processes are included.

## Framework notes

- TCP, UDP, Unix Domain Sockets, Pipes, and POSIX Shared Memory use local
  process-to-process request/response paths.
- ZeroMQ uses a local TCP ZeroMQ transport between the parent and child.
- RabbitMQ includes the broker-mediated request and response path.
- MQTT uses broker-mediated publish/subscribe with QoS 0, so it measures
  best-effort delivery without broker-level delivery acknowledgement or durable
  delivery guarantees.
- NATS uses its basic subject publish/subscribe request/response path through
  the local NATS server.
- gRPC uses a unary RPC. Its complete request/response call occurs inside
  `send()`, while `receive()` returns the cached response to preserve the common
  synchronous adapter interface. The runner still measures the complete logical
  exchange, not method-level timing.

These framework-specific semantics must be stated alongside final comparisons;
they are not claims of equivalent delivery guarantees.

## Scope

This phase covers only the 1P->1C finite request/response baseline. Fan-out,
fan-in, concurrent producers/consumers, continuous traffic, burst traffic,
failure/recovery, and long-duration scenarios require separate workload designs
and are not part of this runner yet.

## Additive 1P-to-N Broadcast Scenario

The `1pN_broadcast` scenario is a separate workload path and does not alter the
existing `1p1c_request_response` runner. It currently supports 2 or 4 consumer
processes and 1 KiB or 60 KiB messages for RabbitMQ, MQTT, NATS, and ZeroMQ.

Each logical publication is expected to reach every consumer. Consumers return
sequence-tagged delivery acknowledgements. Per-message latency is measured from
immediately before the producer publishes one logical message until the parent
has received acknowledgements from all consumers, or until the delivery timeout
expires. This is end-to-all-consumer-confirmation latency, not the latency of an
individual delivery. Successful and missing deliveries are counted per trial;
duplicate consumer acknowledgements are treated as an error.

Payload bytes follow each framework's native fan-out path. A small internal
sequence/control envelope is added around the payload for matching delivery
acknowledgements and shutdown; the original payload bytes are otherwise
unchanged. Each consumer is an OS process and is stopped through the transport's
control path, with forced termination reserved for cleanup fallback.

The current TCP, UDP, Unix Domain Socket, Pipe, POSIX Shared Memory, and unary
gRPC adapters remain point-to-point and are not included in this broadcast
scenario. Supporting them requires separate per-consumer addressing and
acknowledgement designs. ZeroMQ broadcast uses PUB/SUB rather than the existing
REQ/REP adapter path.
