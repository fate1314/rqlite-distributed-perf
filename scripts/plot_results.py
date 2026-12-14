import json
import os
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["figure.dpi"] = 180
plt.rcParams["axes.grid"] = True
plt.rcParams["grid.alpha"] = 0.3
plt.rcParams["font.size"] = 10

def load_jsonl(path):
    rows = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            rows[d["label"]] = d
    return rows

base = load_jsonl(os.path.expanduser("~/rqlite-perf-lab/results/baseline.jsonl"))
opt = load_jsonl(os.path.expanduser("~/rqlite-perf-lab/results/optimized_v2.jsonl"))
fig_dir = os.path.expanduser("~/rqlite-perf-lab/figures")

C_BASE = "#3B6EA5"
C_OPT = "#D95F02"
C_BASE2 = "#7FA6CE"
C_OPT2 = "#F4A261"

# --- Figure 1: Write Scaling (Throughput + P99 Latency) ---
concs = [1, 4, 8, 16, 32, 64]
b_ops = [base[f"baseline_write_c{c}"]["ops_per_sec"] for c in concs]
o_ops = [opt[f"opt_write_c{c}"]["ops_per_sec"] for c in concs]
b_p99 = [base[f"baseline_write_c{c}"]["p99_ms"] for c in concs]
o_p99 = [opt[f"opt_write_c{c}"]["p99_ms"] for c in concs]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.4))
x = np.arange(len(concs))
w = 0.36
rects1 = ax1.bar(x - w/2, b_ops, w, label="Baseline (rqlite v8.36.5)", color=C_BASE)
rects2 = ax1.bar(x + w/2, o_ops, w, label="Optimized (Adaptive Group-Commit)", color=C_OPT)
ax1.set_xticks(x)
ax1.set_xticklabels([str(c) for c in concs])
ax1.set_xlabel("Concurrent Clients")
ax1.set_ylabel("Throughput (OPS)")
ax1.set_title("(a) 3-Node Raft Synchronous Write Throughput")
ax1.legend(loc="upper left", fontsize=8.5)
for i in range(len(concs)):
    if o_ops[i] > b_ops[i] * 1.05:
        gain = (o_ops[i] / b_ops[i] - 1) * 100
        ax1.annotate(f"+{gain:.0f}%", xy=(x[i] + w/2, o_ops[i]), xytext=(0, 3),
                     textcoords="offset points", ha="center", va="bottom",
                     fontsize=8, fontweight="bold", color="#A83800")

ax2.plot(concs, b_p99, "o-", color=C_BASE, lw=2.2, ms=6, label="Baseline P99 Latency")
ax2.plot(concs, o_p99, "s-", color=C_OPT, lw=2.2, ms=6, label="Optimized P99 Latency")
ax2.set_xlabel("Concurrent Clients")
ax2.set_ylabel("P99 Latency (ms)")
ax2.set_title("(b) 3-Node Raft Write P99 Tail Latency")
ax2.set_xticks(concs)
ax2.legend(loc="upper left", fontsize=8.5)
for i, c in enumerate(concs):
    if c in (16, 32, 64):
        red = (1 - o_p99[i] / b_p99[i]) * 100
        ax2.annotate(f"-{red:.0f}%", xy=(c, o_p99[i]), xytext=(0, -14),
                     textcoords="offset points", ha="center", fontsize=8,
                     fontweight="bold", color="#A83800")

fig.tight_layout()
fig.savefig(os.path.join(fig_dir, "fig1_write_scaling.png"))
plt.close(fig)

# --- Figure 2: Distributed Read Consistency Levels ---
levels = [
    ("none\n(Leader)", "read_none_leader"),
    ("weak\n(Leader)", "read_weak_leader"),
    ("linearizable\n(Leader)", "read_linearizable_leader"),
    ("strong\n(Leader)", "read_strong_leader"),
    ("none+5s\n(All 3 Nodes)", "read_none_all3"),
]
labels_r = [t[0] for t in levels]
b_r_ops = [base["baseline_" + t[1]]["ops_per_sec"] for t in levels]
o_r_ops = [opt["opt_" + t[1]]["ops_per_sec"] for t in levels]
b_r_p99 = [base["baseline_" + t[1]]["p99_ms"] for t in levels]
o_r_p99 = [opt["opt_" + t[1]]["p99_ms"] for t in levels]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.4))
x = np.arange(len(levels))
ax1.bar(x - w/2, b_r_ops, w, label="Baseline (v8.36.5)", color=C_BASE)
ax1.bar(x + w/2, o_r_ops, w, label="Optimized (ReadIndex Fix + Batching)", color=C_OPT)
ax1.set_xticks(x)
ax1.set_xticklabels(labels_r, fontsize=8.5)
ax1.set_ylabel("Read Throughput (QPS)")
ax1.set_title("(a) Distributed Read Throughput by Consistency Level (c=16)")
ax1.legend(loc="upper right", fontsize=8.5)
ax1.annotate("12.01x\n(940 -> 11,288)", xy=(2 + w/2, o_r_ops[2]), xytext=(2 + 0.15, o_r_ops[2] + 900),
             ha="center", fontsize=8, fontweight="bold", color="#A83800",
             arrowprops=dict(arrowstyle="->", color="#A83800", lw=1.2))

ax2.bar(x - w/2, b_r_p99, w, label="Baseline P99", color=C_BASE)
ax2.bar(x + w/2, o_r_p99, w, label="Optimized P99", color=C_OPT)
ax2.set_xticks(x)
ax2.set_xticklabels(labels_r, fontsize=8.5)
ax2.set_ylabel("P99 Latency (ms)")
ax2.set_title("(b) Distributed Read P99 Latency (c=16)")
ax2.legend(loc="upper left", fontsize=8.5)
ax2.annotate("-90.5%\n(47.6 -> 4.5ms)", xy=(2 + w/2, o_r_p99[2]), xytext=(2 + 0.1, 22),
             ha="center", fontsize=8, fontweight="bold", color="#A83800",
             arrowprops=dict(arrowstyle="->", color="#A83800", lw=1.2))

fig.tight_layout()
fig.savefig(os.path.join(fig_dir, "fig2_read_consistency.png"))
plt.close(fig)

# --- Figure 3: Mixed 80/20 OLTP Workload ---
m_concs = [1, 8, 16, 32, 64]
bm_ops = [base[f"baseline_mixed_c{c}"]["ops_per_sec"] for c in m_concs]
om_ops = [opt[f"opt_mixed_c{c}"]["ops_per_sec"] for c in m_concs]
bm_avg = [base[f"baseline_mixed_c{c}"]["avg_ms"] for c in m_concs]
om_avg = [opt[f"opt_mixed_c{c}"]["avg_ms"] for c in m_concs]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.4))
ax1.plot(m_concs, bm_ops, "o-", color=C_BASE, lw=2.2, ms=6, label="Baseline")
ax1.plot(m_concs, om_ops, "s-", color=C_OPT, lw=2.2, ms=6, label="Optimized")
ax1.set_xlabel("Concurrent Clients")
ax1.set_ylabel("Throughput (OPS)")
ax1.set_title("(a) Mixed 80% Read / 20% Write OLTP Throughput")
ax1.set_xticks(m_concs)
ax1.legend(loc="upper left", fontsize=8.5)
ax1.annotate(f"+{(om_ops[-1]/bm_ops[-1]-1)*100:.1f}%", xy=(64, om_ops[-1]), xytext=(-22, 8),
             textcoords="offset points", fontsize=8.5, fontweight="bold", color="#A83800")

ax2.plot(m_concs, bm_avg, "o-", color=C_BASE, lw=2.2, ms=6, label="Baseline Avg Latency")
ax2.plot(m_concs, om_avg, "s-", color=C_OPT, lw=2.2, ms=6, label="Optimized Avg Latency")
ax2.set_xlabel("Concurrent Clients")
ax2.set_ylabel("Average Latency (ms)")
ax2.set_title("(b) Mixed OLTP Average Latency")
ax2.set_xticks(m_concs)
ax2.legend(loc="upper left", fontsize=8.5)
ax2.annotate(f"-{(1-om_avg[-1]/bm_avg[-1])*100:.1f}%", xy=(64, om_avg[-1]), xytext=(-22, -14),
             textcoords="offset points", fontsize=8.5, fontweight="bold", color="#A83800")

fig.tight_layout()
fig.savefig(os.path.join(fig_dir, "fig3_mixed_oltp.png"))
plt.close(fig)

# --- Figure 4: Dynamic Tracing Verification (eBPF + pprof) ---
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.4))

ebpf_metrics = ["fdatasync Calls\n(x1000, 12s)", "fdatasync Total\nWait (s, 12s)", "fdatasync / 1k\nWrites"]
b_ebpf = [13.261, 28.77, 13261 / (1169.9 * 12 / 1000.0)]
o_ebpf = [4.111, 12.52, 4111 / (1754.8 * 12 / 1000.0)]
x = np.arange(len(ebpf_metrics))
ax1.bar(x - w/2, b_ebpf, w, label="Baseline (write c=32)", color=C_BASE)
ax1.bar(x + w/2, o_ebpf, w, label="Optimized (write c=32)", color=C_OPT)
ax1.set_xticks(x)
ax1.set_xticklabels(ebpf_metrics, fontsize=8.5)
ax1.set_ylabel("Value (lower is better)")
ax1.set_title("(a) eBPF Kernel I/O Tracing (3-Node Cluster, 12s)")
ax1.legend(loc="upper right", fontsize=8.5)
for i in range(len(ebpf_metrics)):
    red = (1 - o_ebpf[i] / b_ebpf[i]) * 100
    ax1.annotate(f"-{red:.1f}%", xy=(x[i] + w/2, o_ebpf[i]), xytext=(0, 3),
                 textcoords="offset points", ha="center", fontsize=8,
                 fontweight="bold", color="#A83800")

pprof_cats = ["Total CPU\nSamples", "Raft\nConsensus", "FSM Apply\n(runFSM)", "SQLite\nExecute", "Syscall6\n(I/O+Net)"]
b_cpu = [7.25, 2.66, 1.73, 1.30, 1.32]
o_cpu = [4.41, 1.22, 0.79, 0.62, 0.75]
x2 = np.arange(len(pprof_cats))
ax2.bar(x2 - w/2, b_cpu, w, label="Baseline (1,170 OPS)", color=C_BASE)
ax2.bar(x2 + w/2, o_cpu, w, label="Optimized (1,755 OPS)", color=C_OPT)
ax2.set_xticks(x2)
ax2.set_xticklabels(pprof_cats, fontsize=8.5)
ax2.set_ylabel("Leader CPU Time in 15s (seconds)")
ax2.set_title("(b) Go pprof Leader CPU Breakdown (write c=32)")
ax2.legend(loc="upper right", fontsize=8.5)
for i in range(len(pprof_cats)):
    red = (1 - o_cpu[i] / b_cpu[i]) * 100
    ax2.annotate(f"-{red:.0f}%", xy=(x2[i] + w/2, o_cpu[i]), xytext=(0, 3),
                 textcoords="offset points", ha="center", fontsize=8,
                 fontweight="bold", color="#A83800")

fig.tight_layout()
fig.savefig(os.path.join(fig_dir, "fig4_ebpf_pprof_comparison.png"))
plt.close(fig)
print("Generated all 4 figures successfully!")
