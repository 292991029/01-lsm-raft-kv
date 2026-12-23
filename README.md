# 01-lsm-raft-kv

**[打开离线故障重放](./故障重放.html)** · [使用说明](./docs/故障缩减与重放.md) · [可编辑示例](./examples/replica-gap.raft)

本地双击 `故障重放.html`，查看一次 16 步故障如何缩短为 4 步。演示在隔离副本上故意绕过 ReadIndex，读到旧库存 8。切换“ReadIndex 安全对照”可看到主节点返回已确认值 2。此直读操作仅存在于模拟器演示中。

**[随机故障录制与跨进程复验](./docs/随机故障录制与跨进程复验.md)** · [测试进程导出的 22 轮记录](./examples/chaos-125.raft) · [ReadIndex 对照](./examples/chaos-125-control.raft) · [缩减后的 10 轮记录](./examples/chaos-125-reduced.raft)

在项目根目录运行下面的命令。它会重跑 Phase 4 混沌测试，逐行核对仿真记录，再用正常 ReadIndex 检查同一轮读取。样例主动启用了节点 1 直读，正常测试默认关闭。

```powershell
cargo run --locked --release -p lsm-raft-sim --bin raft-replay -- verify examples/chaos-125.raft
```

从零用 **Rust (Edition 2024)** 实现的 **LSM-Tree 存储引擎 + MVCC (SI/SSI) 事务 + Raft 分布式共识 KV**。基于 Sans-I/O 同步状态机构建确定性仿真测试。Phase 4 可以通过种子、节点数和轮数重新生成测试，也能用导出文件重放明确的操作序列并核对实际调度与判定。

- 预研究报告与 ADR：[docs/pre-research.md](./docs/pre-research.md)
- 工程与二进制协议规范：[docs/spec.md](./docs/spec.md)
- 架构权衡与踩坑总结：[docs/design.md](./docs/design.md)
- [修复与建议](./修复与建议.md) 记录快照完整性、事务大小限制、线性一致性校验和旧版本兼容范围。

---

## 1. 系统架构

```mermaid
flowchart TB
    subgraph Drivers["可替换驱动层"]
        Sim["crates/sim: SimCluster (离散事件调度 + SimFs/SimNet 故障注入 + 线性一致性校验)"]
        Real["crates/runtime: RealNodeDriver (StdFs + TCP RPC + Benchmark CLI)"]
    end

    subgraph Core["crates/core (Sans-I/O 确定性核心, #![forbid(unsafe_code)])"]
        KvNode["KvNode (统一状态机 + 持久化客户端幂等键)"]
        Raft["raft: Pre-Vote / CheckQuorum / No-op / Fast Backtrack / ReadIndex / InstallSnapshot"]
        Mvcc["mvcc: WatermarkTracker + SI / SSI 冲突检测"]
        Lsm["storage: SkipList / WAL(CRC32) / SSTable(4KB+Bloom+52B Footer) / LRU Cache / Leveled Compaction"]
    end

    Sim --> KvNode
    Real --> KvNode
    KvNode --> Raft
    KvNode --> Mvcc
    Mvcc --> Lsm
```

---

## 2. 实测性能（Benchmark）

在当前 Windows 开发机、`--release` 模式、真实本地磁盘（`StdFs`，`sync_on_write=false`）、**`1,000,000` 条记录**（Key `16 B`、Value `100 B`、逻辑活跃数据 `116 MB`）下实测输出：

| Workload | Ops | QPS (ops/s) | p50 (µs) | p99 (µs) | 说明 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `seq_write` | 1,000,000 | **248,215** | 2 | 10 | 顺序写入 + 自动 Flush |
| `rand_write` | 1,000,000 | **87,056** | 4 | 27 | 随机打乱覆盖 + Leveled Compaction |
| `point_get_hit` | 100,000 | **89,590** | 9 | 39 | 随机命中点查（含 Block Cache） |
| `point_get_miss` | 100,000 | **1,068,188** | < 1 | < 1 | Bloom Filter（10 bits/key）快速过滤 |
| `range_scan_100` | 10,000 | **19,225** | 43 | 138 | 随机起点 100 键范围扫描 |

- **稳定态空间放大比（SAF）**：`1.06x`（`123.22 MB` / `116.00 MB`，`Levels = [0, 4, 25, 0]`）
- **写放大比（WAF）**：上述历史跑分仅报告估算值 `Est. WAF = 1.53x`；当前 `lsm-raft-runtime bench` 已改为通过 `CountingFs` 统计真实物理写入字节数（`WAF = physical_written / total_logical_written`）
- **Block Cache**：`hits=57,828`、`misses=205,883`、`evictions=201,769`、`entries=4,114`
- **10 万 Key 全删空间回收**：`11,491,610 B → 2,027 B`（**`0.02%`**，L0–L3 全部归零）

> 注：为保持零外部 C++ 编译依赖，当前版本未捆绑 RocksDB / SQLite 对照跑分，以上均为本引擎真实实测数据。

复现命令：

```bash
cargo run --release -p lsm-raft-runtime -- bench --keys 1000000
```

---

## 3. 确定性故障复现 Demo

在 5 节点集群上以固定种子 `982341` 运行 35 轮随机操作，检查四项 Raft 安全不变量和单键三态线性一致性。每个种子实际触发的分区、暂停、宕机、重启和读写以记录为准。

```powershell
cargo run --locked --release -p lsm-raft-sim --bin raft-replay -- capture 982341 5 35 --out target/seed-982341
cargo run --locked --release -p lsm-raft-sim --bin raft-replay -- run target/seed-982341/original.raft
```

每次 `capture` 需使用新目录。运行原有 `dst_500_seeds_raft_cluster_chaos` 测试时，如果仿真返回失败或校验未判定，测试会先导出到 `target/raft-failures/`，再打印 `DST_RECORD` 路径并报告失败。单种子覆盖与重新执行方法见[录制说明](./docs/随机故障录制与跨进程复验.md)。

---

## 4. 目录结构与分阶段验收矩阵

```text
01-lsm-raft-kv/
├── crates/
│   ├── core/      # 纯同步 Sans-I/O 核心（zero unsafe, clippy.toml 确定性禁用规则）
│   ├── sim/       # SimClock / SimFs / SimNet / SimScheduler / Invariants / Linearizer / SimCluster
│   └── runtime/   # StdFs / StdClock / TcpRaftTransport / RealNodeDriver / Benchmark CLI
├── docs/
│   ├── pre-research.md
│   ├── spec.md
│   └── design.md
└── README.md
```

| 阶段 | 核心交付 | 测试套件 | 状态 |
| :--- | :--- | :--- | :---: |
| **Phase 1** | 确定性环境抽象、SkipList、4KB 前缀压缩 SSTable、Bloom Filter、52B Footer、MergeIterator、1M Key 校验 | `crates/sim/tests/phase1_lsm.rs` | 已通过 |
| **Phase 2** | CRC32 WAL、Torn Write 恢复、`MANIFEST`/`CURRENT` 原子提交、LRU Block Cache、可步进 Leveled Compaction、200 轮掉电恢复 DST、100k 全删空间回收 (`0.02%`) | `crates/sim/tests/phase2_recovery_compaction.rs` | 已通过 |
| **Phase 3** | MVCC `WatermarkTracker`、SI / SSI（Write Skew & Raw Range 幻读拦截）、`SimScheduler`、结构化诊断报告、500 轮单机 MVCC 混沌 DST | `crates/sim/tests/phase3_mvcc_dst.rs` | 已通过 |
| **Phase 4** | Raft 共识（Pre-Vote / CheckQuorum / No-op / 快速回退 / ReadIndex / 分块 `InstallSnapshot`）、`KvNode` 持久化幂等、500 轮 3/5 节点混沌 DST、真实 TCP 3 节点集群测试、Benchmark CLI | `crates/sim/tests/phase4_raft_chaos.rs` & `crates/runtime` | 已通过 |

---

## 5. 运行全部测试

```bash
# 常规全量单元 + 集成 + DST 测试（含 200 轮崩溃恢复 + 500 轮 MVCC DST + 500 轮 Raft 混沌 DST + 盲审回归测试）
cargo test --workspace

# 100 万 Key 正确性验收测试
cargo test --release -p lsm-raft-sim --test phase1_lsm test_one_million_keys_correctness -- --ignored --nocapture

# 10 万 Key 删除空间回收验收测试
cargo test --release -p lsm-raft-sim --test phase2_recovery_compaction space_reclamation_100k_keys_delete_and_compact -- --ignored --nocapture
```
