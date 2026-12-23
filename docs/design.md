# 01-lsm-raft-kv 架构权衡与设计总结（Design Decisions）

> 本文档总结本项目在**存储内核、MVCC 事务、Raft 共识与确定性仿真测试（DST）**四个维度上的核心工程权衡、实测表现与踩坑复盘。配套基线规范见 [spec.md](./spec.md) 与 [pre-research.md](./pre-research.md)。

---

## 1. 为什么选择 Sans-I/O 同步核心 + 三 Crate 分层

在实现带确定性仿真的分布式数据库时，最致命的错误是把 `std::fs`、`std::time::Instant`、`std::thread` 或 `tokio` 直接揉进存储引擎和共识状态机。本项目通过 Workspace 三层隔离强制守住确定性边界：

- **`crates/core`**：`#![forbid(unsafe_code)]` + 严格 `clippy.toml` 禁令（禁止 `HashMap` / `HashSet` / `SystemTime` / `Instant` / `std::fs` / `std::thread`），所有外部副作用收敛到 `Clock`、`DeterministicRng`、`FileSystem` 三个 Trait。
- **`crates/sim`**：单线程离散事件驱动器（`(deliver_at_ms, seq)` 全序队列），在同一 OS 线程上精确编排掉电 Torn Write、未 `sync_dir` 回滚、`EIO`、网络丢包/乱序/单向分区、节点宕机重启与进程假死。
- **`crates/runtime`**：薄薄的真实 OS 适配层（`StdFs` + `StdClock` + 长度前缀 `TcpRaftTransport` + Benchmark CLI）。

**收益**：100% 可用 `--seed` 复现任意复合故障；本机 **500 轮** 3/5 节点分布式混沌 DST 仅需 **`3.12s`**（debug 模式）。

---

## 2. 存储引擎关键参数权衡

### 2.1 为什么手写零 `unsafe` 索引式 SkipList？
- 第三方并发跳表（如 `crossbeam-skiplist`）内部使用线程局部随机源决定层高，会直接破坏跨运行确定性。
- Sans-I/O 单写者核心不需要并发写锁。采用 `Vec<Node>` + `u32` 索引的 Arena 跳表（`MAX_HEIGHT = 12`，`p = 0.25`，随机源显式注入 `DeterministicRng`），既保留了手写内核数据结构含金量，又实现了**零 `unsafe`、100% 确定性层高与极佳的缓存局部性**。

### 2.2 为什么 Data Block 选 `4 KiB` + `16-entry` Restart Point 前缀压缩？
- `4 KiB` 对齐主流 SSD / OS 页大小，在点查读放大（一次读 1 块）与索引块内存开销之间达到经典平衡。
- 相邻条目仅对 `user_key` 做公共前缀压缩，不跨入 `ts` / `kind`；每 16 条设置一个完整 `user_key` 的 Restart Point，块内 `seek` 先二分 Restart 数组再最多线性扫 16 条，兼顾高压缩率与低 CPU 开销。
- **硬约束**：Flush 与 Compaction 切分 SSTable 时**只能在 `user_key` 边界切分**，严禁将同一个 `user_key` 的多版本链拆进两份相邻 SSTable，确保 L1+ 同层 `ConcatIterator` 键范围严格不相交。

### 2.3 Bloom Filter 误判率与设计细节
- 配置 **`10 bits/key`、`k = 7`**（仅哈希**去重后的 `user_key`**，绝不包含 `ts` 与 `kind`），采用确定性 Murmur3-32 双哈希（Kirsch-Mitzenmacher 派生）。
- 理论误判率：

$$p \approx \left(1 - e^{-k / (m/n)}\right)^k = \left(1 - e^{-0.7}\right)^7 \approx 0.82\%$$

- **实测效果**：在 `1,000,000` Key 真实磁盘 Benchmark 中，`point_get_miss`（10 万次未命中点查）达到 **`1,068,188 ops/s`（`p50 < 1 µs`, `p99 < 1 µs`）**，比命中读（`89,590 ops/s`）快 **12 倍**。

### 2.4 如何避免写停顿（Write Stall）与保证空间回收？
- `MemTable` 写满后自动冻结进入 `Immutable` 队列；队列满（默认 4）时返回显式 `Err(KvError::WriteStall)` 背压错误，绝不静默丢写或无界增长 OOM。
- `Flush` 与 `Leveled Compaction` 均实现为可按条目预算步进的显式状态机（`plan_*` + `step_*`），允许仿真器在合并中途插入新写入、网络消息与断电故障。
- **10 万 Key 全删空间回收实测**：`11,491,610 B → 2,027 B`（占比 **`0.02%`**，L0–L3 全部归零），远低于 `< 15%` 验收目标。

---

## 3. MVCC 与 Raft 共识的一体化设计

- **为什么用 Raft `log_index` 作为 `commit_ts`？**  
  单 Raft Group 下，把 `TxnCommit` 提议进 Raft 日志，并在每个副本的 `apply(log_index, cmd)` 内**纯确定性地以 `commit_ts = log_index` 执行 SI/SSI 冲突校验**（底层查含 Tombstone 的 Raw `InternalKey`），彻底消除了外部 TSO 时钟服务与 Leader 切换期间的冲突判定分歧。
- **全局确定性 GC 下界（`AdvanceGcFloor`）**：  
  各副本本地活跃读事务的时间戳不同，若直接按本地 `watermark` 提前 GC，会导致同一笔 `TxnCommit` 在副本 A/B 上产生 Commit/Abort 分歧。因此 Raft 模式下实际 GC 水位强制取 `min(local_watermark, replicated_gc_floor)`，并在 `read_ts < gc_floor` 时确定性返回 `AbortReason::StaleReadTimestamp`。
- **持久化幂等表**：  
  客户端 `(client_id, seq_id) -> TxnOutcome` 存储在系统保留键前缀 `\x00__sys_dedup/` 中，与业务写入同帧落盘，天然随 Flush、Compaction 与 `InstallSnapshot` 跨重启和跨副本一致。
- **Snapshots 本地重分配 `sst_id`**：  
  Follower 安装快照时绝不复用 Leader 的 `sst_id`，防止写 `MANIFEST` 前掉电覆写本地活跃 SSTable；同时 `next_sst_id` 在恢复时取 `MANIFEST` 历史中曾出现过的最大 ID + 1。

---

## 4. DST 实际捕获的 4 个经典深坑（工程实证）

在本次从零开发与全自动仿真回归过程中，DST 与压测真刀真枪地抓出了以下关键缺陷：

1. **`HeartbeatReq` 越权推进 `commit_index`（Raft `seed=19` 捕获）**：  
   旧实现中 Follower 收到 `HeartbeatReq` 时直接按 `leader_commit.min(last_index)` 推进了提交索引，导致未覆盖的旧任期 `Noop(index=1, term=1)` 被错误应用，触发 `StateMachineSafety` 报警。**修复**：`commit_index` 严格只允许由通过 `prev_log_index/prev_log_term` 校验的 `AppendEntriesReq` 推进。
2. **Follower 宕机导致 Leader `inflight_snapshot` 永久死锁**：  
   Follower 在接收快照期间宕机丢包，Leader 的 `inflight_snapshot` 集合永久阻塞后续重试。**修复**：在 Leader 的 `CheckQuorum` 周期内清理超时未完成的 `inflight_snapshot`，并将 Follower 接收缓冲改为支持乱序/重复分块的偏移位图 `received`。
3. **`SimFs::sync_data()` 的 `O(N²)` 全量拷贝瓶颈（1M Key 回归捕获）**：  
   每次 `sync_data()` 全量克隆 4 MiB WAL 导致 100 万次写入退化到 `> 120s` 超时。**修复**：改为仅刷盘新增尾部的 `O(delta)` 增量追加，100 万 Key 回归立刻恢复至 **`write=2.83s / verify=490ms`**。
4. **Oracle 对重复写同键事务的记账差异（MVCC `seed=32` / `982341` 捕获）**：  
   `DstFailureReport` 结构化诊断报告立即定位到测试模型回放了原始操作流而非事务最终去重的 `write_set`，修复后 500 轮 `Medium` Profile 混沌单机 DST 在 **`0.62s`** 内全绿。

---

## 5. 局限与未来演进方向（Future Work）

- **RocksDB / SQLite 同机对照**：当前为保持零外部 C++ 编译依赖，CLI 仅输出本引擎实测指标；后续可在独立 feature 下接入 `rocksdb` 与 `rusqlite` 做同机同盘对比。
- **可选块级压缩（LZ4 / Zstd）与 Group Commit**：在 `Footer::version` 预留了演进空间，可在真实盘 `sync_on_write = true` 场景进一步提升吞吐。
- **Multi-Raft 分片与动态成员变更**：当前聚焦单静态 Raft Group（3–5 节点）强一致 MVCC，未来可扩展 Joint Consensus 与跨分片 2PC。
