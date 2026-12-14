# rqlite-distributed-perf

面向分布式数据库 **rqlite (v8.36.5)**（SQLite + Raft 分布式强一致关系型数据库）的**性能瓶颈发现、多维动态追踪与源码级分布式性能优化**实验代码仓库。

> 所有实验均在独立 Linux 远程服务器（Ubuntu 22.04.5 LTS，4 vCPU Intel Xeon Platinum 8255C @ 2.50GHz，3.6 GiB RAM）的 3 节点 rqlite Raft 集群上真实执行并采集数据。

## 核心成果概览

| 负载场景（3 节点 Raft 集群） | 基线 rqlite v8.36.5 | 优化版本（源码级补丁） | 性能提升 / 延迟降幅 |
| :--- | :---: | :---: | :---: |
| 并发同步写 `c=16` | 546.82 OPS / P99 70.36 ms | **859.31 OPS** / P99 **44.56 ms** | **+57.1%** 吞吐 / **-36.7%** P99 |
| 并发同步写 `c=32` | 1,169.90 OPS / P99 71.47 ms | **1,754.80 OPS** / P99 **45.96 ms** | **+50.0%** 吞吐 / **-35.7%** P99 |
| 并发同步写 `c=64` | 2,258.90 OPS / P99 79.12 ms | **3,559.07 OPS** / P99 **46.17 ms** | **+57.6%** 吞吐 / **-41.7%** P99 |
| **线性一致读** (`linearizable`, `c=16`) | 939.92 QPS / P99 47.58 ms | **11,288.33 QPS** / P99 **4.54 ms** | **12.01× (+1,101%)** / **-90.5%** P99 |
| 混合 80/20 OLTP (`c=64`) | 7,566.25 OPS / Avg 8.45 ms | **9,753.42 OPS** / Avg **6.55 ms** | **+28.9%** 吞吐 / **-22.5%** Avg |
| `eBPF` 内核 `fdatasync` 次数 (`c=32`, 12s) | 13,261 次（累计 28.77 s） | **4,111 次**（累计 **12.52 s**） | **-69.0%** 刷盘次数 / **-56.5%** I/O 等待 |
| Leader CPU 采样 (`pprof`, `c=32`, 15s) | 7.25 s (47.85%) | **4.41 s** (29.10%) | **-39.2%** CPU（单次写效率提升 **2.47×**） |

## 仓库目录结构

```text
rqlite-distributed-perf/
├── bench/                              # Go 高并发分布式基准测试与数据生成工具 (rqlite-bench)
│   ├── go.mod
│   └── main.go
├── patch/                              # rqlite v8.36.5 源码级分布式性能优化补丁
│   ├── group_commit.go                 # 自适应同步 Raft Group-Commit + ReadIndex 批处理实现
│   └── rqlite-v8.36.5-distributed-opt.patch
├── scripts/                            # 集群运维与可视化绘图脚本
│   ├── cluster.sh                      # 3 节点 Raft 集群启动/停止/Leader 发现脚本
│   └── plot_results.py                 # 基准数据与动态追踪对比图表生成脚本
├── results/                            # 原始零错误 JSONL 实验记录
│   ├── baseline.jsonl
│   └── optimized_v2.jsonl
├── profiles/                           # 三层动态追踪原始数据（pprof + perf 火焰图 + eBPF）
│   ├── baseline/
│   └── optimized_v2/
└── figures/                            # 论文级对比图表 (PNG)
    ├── fig1_write_scaling.png
    ├── fig2_read_consistency.png
    ├── fig3_mixed_oltp.png
    └── fig4_ebpf_pprof_comparison.png
```

## 两大源码级优化方案

1. **自适应同步 Raft Group-Commit（`SyncGroupCommitter`）**
   - 针对 `eBPF/bpftrace` 暴露的 `fdatasync` 写放大（12s 内 13,261 次）及 `pprof` 暴露的 `runFSM → db.Execute → cgocall` 高频串行开销，在 `store/group_commit.go` 中设计了自适应窗口（低并发 `0.2 ms` / 高并发 `3 ms` 或满 `64` 条立即刷盘）的同步写合并器。
   - 在严格保证 Raft 多数派提交持久性与逐请求错误隔离（失败自动回退单条执行）的前提下，将多个并发写合并为单条 Raft 日志与单次 SQLite 事务。
2. **修复 `strongReadTerm` 缺陷 + 线性一致读 ReadIndex 批处理（`ReadIndexBatcher`）**
   - 定位到 rqlite v8.36.5 `store/store.go` 中将 `af.Index()`（日志索引）误存入 `strongReadTerm`（任期号）的缺陷，导致每次 `linearizable` 读均被降级为写 Raft 日志的 `strong` 读（`num_verify_leader == 0`）。
   - 修复任期记录逻辑，并按 Raft 论文 §6.4 实现双缓冲 `ReadIndexBatcher`，将并发线性一致读的 `VerifyLeader` 多数派心跳合并，吞吐量提升 **12.01×**。

## 复现步骤

```bash
# 1. 拉取 rqlite v8.36.5 并应用优化补丁
git clone --depth 1 --branch v8.36.5 https://github.com/rqlite/rqlite.git
cd rqlite && git apply ../patch/rqlite-v8.36.5-distributed-opt.patch
CGO_ENABLED=1 go build -o ../bin/rqlited-optimized ./cmd/rqlited

# 2. 编译压测工具
cd ../bench && go build -o ../bin/rqlite-bench .

# 3. 启动启用优化的 3 节点 Raft 集群
RQLITED_BIN=./bin/rqlited-optimized \
RQLITE_GROUP_COMMIT=1 \
RQLITE_GROUP_COMMIT_MAX_BATCH=64 \
RQLITE_GROUP_COMMIT_WINDOW_US=3000 \
RQLITE_READINDEX_OPT=1 \
./scripts/cluster.sh start

# 4. 运行压测与绘图
./bin/rqlite-bench -nodes http://127.0.0.1:4001 -workload write -concurrency 32 -duration 10
python3 ./scripts/plot_results.py
```
