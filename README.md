# Communication Framework Benchmark for Real-Time Systems

A comparative study of communication mechanisms used in systems where latency, data transfer, and reliability matter.

This project was developed as part of my internship at **Bhairav Robotics Private Limited**. The work involved implementing and evaluating different communication approaches, ranging from basic operating-system IPC mechanisms to distributed messaging frameworks.

The main objective was to understand how these approaches behave under different conditions and where each one might be suitable in a real-time robotic system.

## What the project covers

The benchmark looks at two broad categories of communication:

- **Inter-process communication (IPC):** Communication between processes running on the same machine.
- **Distributed communication:** Communication between separate applications or services, including broker-based and network-based approaches.

The implementations were developed in Python, with individual adapters and benchmark components used to keep the evaluation reasonably consistent across frameworks.

## Frameworks and protocols

The project covers the following communication mechanisms:

| Category | Mechanisms |
|---|---|
| Network communication | TCP, UDP |
| Operating-system IPC | Unix Domain Sockets, OS Pipes, Shared Memory |
| Messaging libraries | ZeroMQ |
| Message brokers | MQTT, RabbitMQ, NATS |
| RPC | gRPC |

ROS 2 and its underlying DDS communication model were also explored during the internship as part of understanding communication in robotic applications.

## Implementation

Rather than relying only on theoretical comparisons, I worked on Python implementations for the different communication mechanisms.

The project includes:

- Communication adapters for individual protocols.
- Benchmark components for running communication tests.
- Support for different message sizes.
- Result collection and analysis.
- Separate implementations for broadcast communication.
- Validation tests for checking the behaviour of the adapters.

The IPC implementations use operating-system facilities where appropriate, while the distributed implementations use their respective networking, messaging, or broker interfaces.

## Benchmark methodology

The primary benchmark evaluates a **1 Publisher / 1 Consumer (1P–1C) request-response scenario**.

Each trial uses fresh adapter, worker, and transport state to reduce interference from previous runs.

Message sizes covered in the baseline evaluation:

- 64 bytes
- 256 bytes
- 1 KB
- 4 KB
- 16 KB
- 60 KB

The evaluation focuses on:

- **Latency:** Time taken for communication to complete.
- **Throughput:** Amount of data transferred over time.
- **Reliability:** Whether messages are delivered and handled correctly.
- **Resource usage:** Additional system resources consumed by the communication mechanism.

A separate set of experiments also covers broadcast communication and broker resource accounting.

For the detailed test setup, measurement approach, and experimental conditions, refer to [`benchmark-methodology.md`](docs/benchmark-methodology.md).

## Repository structure

```text
communication-framework-benchmark/
│
├── benchmark/                  # Benchmark execution and adapters
│
├── docs/
│   └── benchmark-methodology.md
│
├── protocols/                  # Protocol-specific implementations
│
├── reports/
│   └── final_internship_report/
│       ├── Bhairav_Robotics_Internship_Report.docx
│       ├── README.md
│       ├── figures/
│       └── analysis_figures.py
│
├── results/
│   ├── final_baseline/
│   ├── broker_resource_accounting/
│   ├── validation/
│   └── 1pN_broadcast_final/
│
├── tests/                      # Implementation and validation tests
│
└── .gitignore
```

## Running the project

The benchmark was developed and tested in a Linux environment using Python.

Before running a protocol, make sure its required dependencies and any external services or brokers are available.

The protocol implementations are located in `protocols/`, while the benchmark execution components are in `benchmark/`.

Refer to the methodology document and the individual implementation files for the relevant setup and execution details. Broker-based implementations require their respective broker services to be running.

## Results and report

The repository includes the collected baseline results, validation outputs, and selected broadcast experiments.

The complete internship report contains the implementation details, experimental observations, result analysis, and conclusions.

**[View the internship report](reports/final_internship_report/Bhairav_Robotics_Internship_Report.docx)**

## Tools and technologies

- Python
- Linux / Ubuntu (WSL2)
- TCP/IP and operating-system IPC
- ZeroMQ, MQTT, RabbitMQ, NATS
- gRPC
- Git and GitHub

## Acknowledgement

This project was completed during my internship at **Bhairav Robotics Private Limited**. It gave me practical exposure to different communication models and helped me understand the trade-offs involved in selecting communication mechanisms for real-time and distributed systems.
