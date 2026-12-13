"""Recreate report figures from the three project CSV result datasets."""

import csv
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
FIGURES = Path(__file__).resolve().parent / "figures"
FIGURES.mkdir(parents=True, exist_ok=True)
BASE = ROOT / "results/final_baseline"
BROKER = ROOT / "results/broker_resource_accounting/broker_resource_summary.csv"
BROADCAST = ROOT / "results/1pN_broadcast_final/broadcast_summary.csv"
SIZES = (64, 256, 1024, 4096, 16384, 61440)
FRAMEWORKS = (
    ("shared_memory", "Shared memory"),
    ("unix_socket", "Unix domain socket"),
    ("pipe", "Pipe"),
    ("rabbitmq", "RabbitMQ"),
    ("zeromq", "ZeroMQ"),
    ("nats", "NATS"),
    ("mqtt", "MQTT"),
    ("tcp", "TCP"),
    ("udp", "UDP"),
    ("grpc", "gRPC"),
)
COLORS = plt.get_cmap("tab10").colors
plt.rcParams.update({"font.size": 9, "axes.titlesize": 11, "axes.labelsize": 10, "figure.dpi": 160})


def load_baseline():
    rows = []
    for fw, label in FRAMEWORKS:
        for size in SIZES:
            path = BASE / f"{fw}_{size}_summary.csv"
            with path.open(newline="", encoding="utf-8") as stream:
                trial_rows = list(csv.DictReader(stream))
            with (BASE / f"{fw}_{size}_latencies.csv").open(newline="", encoding="utf-8") as stream:
                raw = list(csv.DictReader(stream))
            if len(trial_rows) != 3 or len(raw) != 3000:
                raise ValueError(f"Unexpected baseline counts in {fw}/{size}")
            for row in trial_rows:
                trial_samples = [int(sample["latency_ns"]) for sample in raw if int(sample["trial"]) == int(row["trial"])]
                if len(trial_samples) != 1000:
                    raise ValueError(f"Unexpected raw count in {fw}/{size}/trial {row['trial']}")
                if abs(statistics.mean(trial_samples) - float(row["average_latency_ns"])) >= 1.01:
                    raise ValueError(f"Raw/summary mean mismatch in {fw}/{size}/trial {row['trial']}")
            rows.append({
                "framework": fw, "label": label, "size": size,
                "average_latency_ns": statistics.mean(float(r["average_latency_ns"]) for r in trial_rows),
                "p99_latency_ns": statistics.mean(int(r["p99_latency_ns"]) for r in trial_rows),
                "messages_per_second": statistics.mean(float(r["messages_per_second"]) for r in trial_rows),
            })
    return rows


def plot_baseline(rows, field, title, ylabel, filename):
    fig, ax = plt.subplots(figsize=(9.0, 5.4), constrained_layout=True)
    for color, (fw, label) in zip(COLORS, FRAMEWORKS):
        subset = [r for r in rows if r["framework"] == fw]
        ax.plot([r["size"] for r in subset], [r[field] for r in subset], marker="o", linewidth=1.7, markersize=4, label=label, color=color)
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.set_xticks(SIZES, ["64 B", "256 B", "1 KiB", "4 KiB", "16 KiB", "60 KiB"])
    ax.set_title(title)
    ax.set_xlabel("Payload size")
    ax.set_ylabel(ylabel)
    ax.grid(True, which="both", alpha=0.25)
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="outside lower center", ncol=5, fontsize=8, frameon=False)
    fig.savefig(FIGURES / filename, dpi=220, bbox_inches="tight")
    plt.close(fig)


def plot_broadcast_latency(rows):
    fig, axes = plt.subplots(1, 2, figsize=(9.2, 4.4), sharey=True, constrained_layout=True)
    frameworks = (("rabbitmq", "RabbitMQ"), ("mqtt", "MQTT"), ("nats", "NATS"), ("zeromq", "ZeroMQ"))
    for ax, size in zip(axes, (1024, 61440)):
        for color, (fw, label) in zip(COLORS, frameworks):
            means = []
            low = []
            high = []
            for n in (2, 4):
                group = [float(r["average_latency_ns"]) / 1e3 for r in rows if r["framework"] == fw and int(r["consumers"]) == n and int(r["message_size"]) == size]
                means.append(statistics.mean(group))
                low.append(statistics.pstdev(group) if len(group) > 1 else 0)
                high.append(statistics.pstdev(group) if len(group) > 1 else 0)
            ax.errorbar((2, 4), means, yerr=np.array([low, high]), marker="o", capsize=3, linewidth=1.6, color=color, label=label)
        ax.set_title("1 KiB payload" if size == 1024 else "60 KiB payload")
        ax.set_xticks((2, 4), ("2 consumers", "4 consumers"))
        ax.set_yscale("log")
        ax.grid(True, which="both", alpha=0.25)
        ax.set_xlabel("Broadcast recipients")
    axes[0].set_ylabel("End-to-all acknowledgement latency (µs, mean ± trial SD)")
    axes[1].legend(frameon=False, fontsize=8)
    fig.suptitle("1P→N broadcast latency: producer waits for every consumer ACK")
    fig.savefig(FIGURES / "fig7_broadcast_latency.png", dpi=220)
    plt.close(fig)


def plot_broadcast_throughput(rows):
    frameworks = (("rabbitmq", "RabbitMQ"), ("mqtt", "MQTT"), ("nats", "NATS"), ("zeromq", "ZeroMQ"))
    fig, axes = plt.subplots(1, 2, figsize=(9.3, 4.6), constrained_layout=True)
    x = np.arange(len(frameworks))
    width = 0.18
    for ax, size in zip(axes, (1024, 61440)):
        for j, n in enumerate((2, 4)):
            logical=[]; deliveries=[]
            for fw, _ in frameworks:
                rs=[r for r in rows if r["framework"]==fw and int(r["consumers"])==n and int(r["message_size"])==size]
                logical.append(statistics.mean(float(r["messages_per_second"]) for r in rs))
                deliveries.append(statistics.mean(float(r["deliveries_per_second"]) for r in rs))
            offset=(j-0.5)*2*width
            ax.bar(x+offset-width/2, logical, width, color=COLORS[2*j], alpha=.85, label=f"Logical publications/s, N={n}")
            ax.bar(x+offset+width/2, deliveries, width, color=COLORS[2*j+1], alpha=.85, label=f"Individual deliveries/s, N={n}")
        ax.set_title("1 KiB payload" if size==1024 else "60 KiB payload")
        ax.set_xticks(x, [label for _,label in frameworks], rotation=20, ha="right")
        ax.set_ylabel("Events per second")
        ax.grid(True, axis="y", alpha=.25)
    handles, labels=axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="outside lower center", ncol=2, frameon=False, fontsize=8)
    fig.suptitle("Broadcast rate: logical publications versus recipient deliveries")
    fig.savefig(FIGURES / "fig8_broadcast_throughput.png", dpi=220, bbox_inches="tight")
    plt.close(fig)


def plot_broker_resources():
    with BROKER.open(newline="", encoding="utf-8") as f:
        rows=list(csv.DictReader(f))
    expected=18
    if len(rows)!=expected:
        raise ValueError(f"Expected {expected} broker resource rows, got {len(rows)}")
    frameworks=(("rabbitmq","RabbitMQ"),("mqtt","Mosquitto / MQTT"),("nats","NATS"))
    fig, axes=plt.subplots(1,2,figsize=(9.1,4.6),constrained_layout=True)
    x=np.arange(len(frameworks)); width=.34
    for j,size in enumerate((1024,61440)):
        cpu=[]; rss=[]
        for fw,_ in frameworks:
            group=[r for r in rows if r["framework"]==fw and int(r["message_size"])==size]
            cpu.append(statistics.median(int(r["broker_cpu_time_ns"]) for r in group)/1e6)
            rss.append(statistics.median(int(r["broker_memory_rss_bytes"]) for r in group)/1048576)
        axes[0].bar(x+(j-.5)*width,cpu,width,label="1 KiB" if size==1024 else "60 KiB",color=COLORS[j])
        axes[1].bar(x+(j-.5)*width,rss,width,label="1 KiB" if size==1024 else "60 KiB",color=COLORS[j])
    for ax in axes:
        ax.set_xticks(x,[label for _,label in frameworks],rotation=15,ha="right")
        ax.grid(True,axis="y",alpha=.25); ax.legend(frameon=False)
    axes[0].set_title("Broker CPU time delta (median of trials)"); axes[0].set_ylabel("CPU time (ms)")
    axes[1].set_title("Broker RSS snapshot (median of trials)"); axes[1].set_ylabel("RSS (MiB)")
    fig.suptitle("Broker resource accounting for the 1P→1C workload")
    fig.savefig(FIGURES/"fig6_broker_resources.png",dpi=220)
    plt.close(fig)


def plot_baseline_resources():
    fig,axes=plt.subplots(1,2,figsize=(9.4,4.6),constrained_layout=True)
    resource_data = {}
    x=np.arange(len(FRAMEWORKS))
    for size,color in ((1024,COLORS[0]),(61440,COLORS[1])):
        fw_names=[]; parent_cpu=[]; worker_cpu=[]; parent_rss=[]; worker_rss=[]
        for fw,label in FRAMEWORKS:
            with (BASE/f'{fw}_{size}_summary.csv').open(newline='') as f: rows=list(csv.DictReader(f))
            fw_names.append(label)
            parent_cpu.append(statistics.median(int(r['parent_cpu_time_ns']) for r in rows)/1e6)
            worker_cpu.append(statistics.median(int(r['worker_cpu_time_ns']) for r in rows)/1e6)
            parent_rss.append(statistics.median(int(r['parent_memory_rss_bytes']) for r in rows)/1048576)
            worker_rss.append(statistics.median(int(r['worker_memory_rss_bytes']) for r in rows)/1048576)
        resource_data[size] = (parent_cpu, worker_cpu)
        axes[1].plot(x,parent_rss,marker='o',color=color,linestyle='--',label=f'Parent RSS, {size} B')
        axes[1].plot(x,worker_rss,marker='s',color=color,label=f'Worker RSS, {size} B')
    w=.18
    cpu_series = (
        (resource_data[1024][0], -1.5, COLORS[0], .55, 'Parent CPU, 1 KiB'),
        (resource_data[1024][1], -.5, COLORS[0], .95, 'Worker CPU, 1 KiB'),
        (resource_data[61440][0], .5, COLORS[1], .55, 'Parent CPU, 60 KiB'),
        (resource_data[61440][1], 1.5, COLORS[1], .95, 'Worker CPU, 60 KiB'),
    )
    for values, offset, color, alpha, label in cpu_series:
        axes[0].bar(x + offset*w, values, w, color=color, alpha=alpha, label=label)
    axes[0].set_title('Process CPU time delta (median)'); axes[0].set_ylabel('CPU time (ms)')
    axes[1].set_title('Process RSS after workload (median)'); axes[1].set_ylabel('RSS (MiB)')
    for ax in axes:
        ax.set_xticks(np.arange(len(FRAMEWORKS)),[label for _,label in FRAMEWORKS],rotation=55,ha='right')
        ax.grid(True,axis='y',alpha=.22); ax.legend(fontsize=7,frameon=False)
    fig.suptitle('Baseline parent and worker process resources at two payload sizes')
    fig.savefig(FIGURES/'fig5_baseline_resources.png',dpi=220)
    plt.close(fig)


def plot_architecture():
    fig, ax = plt.subplots(figsize=(11.2, 7.0))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 10)
    ax.axis("off")

    def box(x, y, w, h, text, fc, fontsize=9):
        ax.add_patch(plt.Rectangle((x, y), w, h, facecolor=fc,
                       edgecolor="#29445f", linewidth=1.2))
        ax.text(x + w/2, y + h/2, text, ha="center", va="center",
            fontsize=fontsize, wrap=True)

    def arrow(x1, y1, x2, y2, color="#365f91", style="-|>"):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle=style, color=color, lw=1.7))

    ax.text(6, 9.55, "Implemented benchmark architecture", ha="center",
        fontsize=15, fontweight="bold")
    ax.text(0.35, 8.75, "Common measurement and trial control", ha="left",
        fontsize=11, fontweight="bold", color="#29445f")
    box(0.5, 7.55, 3.1, 0.85, "Benchmark runner\nconfig · monotonic timer · metrics", "#dce6f1")
    box(4.45, 7.55, 3.0, 0.85, "Fresh adapter instance\nper trial", "#e8eef5")
    box(8.3, 7.55, 3.1, 0.85, "Summary and raw CSV\nlatency · throughput · CPU · RSS", "#e2f0d9")
    arrow(3.6, 7.98, 4.45, 7.98)
    arrow(7.45, 7.98, 8.3, 7.98)

    ax.text(0.35, 6.65, "Baseline — 1 producer/client ↔ 1 consumer/worker", ha="left",
        fontsize=10.5, fontweight="bold", color="#29445f")
    box(0.55, 5.2, 2.5, 0.95, "Parent benchmark\nclient / producer", "#eaf2f8")
    box(4.75, 5.2, 2.5, 0.95, "Communication path\nlocal IPC / network / broker", "#f4f4f4")
    box(8.95, 5.2, 2.5, 0.95, "Child worker\nserver / consumer process", "#eaf2f8")
    arrow(3.05, 5.82, 4.75, 5.82)
    arrow(7.25, 5.45, 8.95, 5.45)
    ax.text(3.9, 6.0, "request", ha="center", fontsize=8, color="#365f91")
    ax.text(8.1, 5.22, "response", ha="center", fontsize=8, color="#365f91")
    ax.text(6, 4.75, "Latency: start of send() through completion of receive()", ha="center", fontsize=8.5)

    ax.text(0.35, 3.95, "Broadcast — 1 producer → N consumers (N = 2 or 4)", ha="left",
        fontsize=10.5, fontweight="bold", color="#8a4b08")
    box(0.55, 2.45, 2.5, 0.95, "Parent producer\none logical publication", "#fff2cc")
    box(4.75, 2.45, 2.5, 0.95, "Native fan-out path\nRabbitMQ · MQTT · NATS\nZeroMQ PUB/SUB", "#fce4d6", fontsize=8.5)
    box(8.95, 2.45, 2.5, 0.95, "Consumer 1 … N\nseparate OS processes\neach acknowledges", "#e2f0d9", fontsize=8.5)
    arrow(3.05, 2.98, 4.75, 2.98, color="#a65e00")
    arrow(7.25, 2.98, 8.95, 2.98, color="#a65e00")
    ax.text(3.9, 3.52, "publish", ha="center", fontsize=8, color="#a65e00")
    ax.text(8.1, 3.52, "fan-out", ha="center", fontsize=8, color="#a65e00")
    arrow(9.05, 2.2, 3.0, 2.2, color="#a64b00")
    ax.text(6, 1.85, "Latency ends after ACKs from all expected consumers", ha="center",
        fontsize=8.5, color="#8a4b08")

    ax.text(6, 0.75,
        "Broker is in the RabbitMQ / MQTT / NATS path; ZeroMQ uses its local PUB/SUB transport.\n"
        "Broker CPU/RSS is recorded only in the separate broker-resource experiment.",
        ha="center", va="center", fontsize=8.5, color="#444444")
    fig.savefig(FIGURES / "fig1_system_architecture.png", dpi=220, bbox_inches="tight")
    plt.close(fig)


def main():
    rows=load_baseline()
    plot_baseline(rows,'average_latency_ns','Baseline average round-trip latency vs payload size','Mean per-trial average latency (ns, log scale)','fig2_baseline_average_latency.png')
    plot_baseline(rows,'p99_latency_ns','Baseline P99 latency vs payload size','Mean of per-trial P99 values (ns, log scale)','fig3_baseline_p99_latency.png')
    plot_baseline(rows,'messages_per_second','Baseline throughput vs payload size','Logical messages per second','fig4_baseline_throughput.png')
    with BROADCAST.open(newline='',encoding='utf-8') as f: broadcast=list(csv.DictReader(f))
    if len(broadcast)!=48: raise ValueError(f'Expected 48 final broadcast trials, got {len(broadcast)}')
    plot_broadcast_latency(broadcast)
    plot_broadcast_throughput(broadcast)
    plot_broker_resources()
    plot_baseline_resources()
    plot_architecture()
    print('generated',len(list(FIGURES.glob('*.png'))),'figures in',FIGURES)


if __name__=='__main__': main()
