# 01 - 嵌入式 LSM-Tree 存储引擎 & 分布式 Raft KV（带确定性仿真测试）

> **一句话定位**：从零实现一个具备工业级容错能力的 KV 存储引擎（单机版对标 RocksDB/LevelDB，分布式版对标 etcd/TiKV），核心杀手锏是内置 **Deterministic Simulation Testing（确定性仿真测试）**。

---

## 1. 为什么做这个项目（核心含金量）

几乎所有现代数据库（RocksDB、LevelDB、Cassandra、TiKV、Pebble、SQLite）的核心竞争力都落在两件事上：
1. **如何在磁盘 I/O 瓶颈下兼顾极速写入与毫秒级读取**（存储引擎原理）；
2. **如何在断电、磁盘损坏、网络分区、节点宕机时依然不丢数据且线性一致**（容错与共识）。

把这两者拆成清晰的模块实现出来，再配上可 100% 复现极端故障的**确定性仿真测试**，在后端 / 基础架构 / 数据库内核方向的简历上属于降维打击级别的作品。

---

## 2. 系统架构设计

```mermaid
flowchart TD
    Client["Client / Benchmark / Simulator"] --> API["KV API (Get / Put / Delete / Scan / Txn)"]
    API --> Raft["Phase 4: Raft Consensus Layer (可选分布式扩展)"]
    Raft --> MVCC["MVCC 事务与快照层 (Timestamp / Watermark)"]
    MVCC --> WAL["Write-Ahead Log (顺序追加 + CRC32 校验)"]
    MVCC --> Mem["Active MemTable (SkipList / Crossbeam)"]
    Mem -->|"写满冻结"| Imm["Immutable MemTables"]
    Imm -->|"后台 Flush"| L0["SSTable Level 0 (磁盘有序块 + Bloom Filter)"]
    L0 -->|"Leveled / Tiered Compaction"| Ln["SSTable Level 1..N"]
    L0 --> Cache["LRU Block Cache"]
    Ln --> Cache
```

---

## 3. 核心模块与关键技术细节

### 3.1 存储引擎内核（LSM-Tree）
* **WAL（预写日志）**：每次写入先顺序写入 WAL 文件并附带 CRC32 校验和；进程崩溃重启时重放 WAL 恢复未落盘的 MemTable，自动丢弃尾部写了一半的损坏记录（Torn Write）。
* **MemTable**：内存有序 KV 表（Rust 可用 `crossbeam-skiplist` 或手写无锁跳表；Go 可手写并发 SkipList），支持范围查询（Range Scan）。
* **SSTable（Sorted String Table）**：不可变的磁盘文件结构：
  * `Data Blocks`（如每块 4KB，支持前缀压缩）
  * `Meta / Bloom Filter Block`（快速过滤不存在的 Key，避免无效磁盘读）
  * `Index Block`（二分查找定位 Data Block）
  * `Footer`（固定长度，记录 Index 与 Meta 偏移 + Magic Number）
* **Merge Iterator（多路归并迭代器）**：统一遍历 MemTable + Immutable MemTables + L0~Ln 所有 SSTable，按 Key 升序、版本号降序去重，正确处理墓碑标记（Tombstone，即删除操作）。
* **Compaction（后台合并压缩）**：实现 Leveled Compaction（或 Simple Leveled），定期清理过期版本与墓碑，控制空间放大、读放大与写放大。

### 3.2 并发控制与事务（MVCC）
* 每个 Key 编码为 `(user_key, ts)`，其中 `ts` 单调递增。
* **Snapshot Isolation（快照隔离）**：读事务获取当前 `read_ts`，只可见 `<= read_ts` 的最新提交版本，实现读写完全无锁互不阻塞。
* **SSI / 写冲突检测**：提交前校验写集合在 `[read_ts, commit_ts]` 之间是否被其他事务修改，冲突则 Abort。
* **GC（Watermark）**：追踪当前最老的活跃读事务时间戳，Compaction 时安全回收更早的历史版本。

### 3.3 杀手级亮点：确定性仿真测试（Deterministic Simulation Testing）
参考 FoundationDB / TigerBeetle 的核心工程实践：
* 将所有**非确定性来源**抽象为接口（Trait）：
  * `Clock`（虚拟逻辑时钟，不调用系统真实 `now()`）
  * `Rng`（带固定 `seed` 的伪随机数生成器）
  * `FileSystem / Disk`（内存模拟磁盘，支持注入写入延迟、随机掉电、部分扇区写坏、fsync 丢失）
  * `Network`（模拟网络，支持注入丢包、乱序、延迟抖动、单向网络分区）
* **效果**：跑 1000 轮随机混沌测试，只要第 742 轮（`seed = 982341`）触发了数据丢失或线性一致性违背，只需运行 `cargo test -- --seed 982341`，就能在本地 1 秒内 100% 精准复现并单步调试！

### 3.4 分布式扩展（Raft 共识）
* 实现 Leader Election（带 Pre-Vote 防止分区节点扰乱集群）、Log Replication、Log Compaction（InstallSnapshot）与 ReadIndex 线性一致读。
* 在仿真框架中验证：任意杀死 Leader、网络一分为二、恢复后旧 Leader 脑裂等场景下依然满足线性一致性（Linearizability Checker，如 Porcupine 算法）。

---

## 4. 推荐技术栈与目录规划

* **首选语言**：Rust（内存布局可控、零 GC 抖动、Trait 抽象仿真环境非常优雅）或 Go（工程节奏快、易读）。
* **目录结构规划**：
  ```text
  01-lsm-raft-kv/
  ├── src/
  │   ├── storage/        # MemTable, WAL, SSTable, BloomFilter, Compaction
  │   ├── mvcc/           # 事务、时间戳分配、Watermark GC
  │   ├── raft/           # Raft 状态机、日志复制、快照
  │   ├── sim/            # 确定性时钟、虚拟磁盘、虚拟网络、故障注入器
  │   └── bin/            # CLI 与 Benchmark 入口
  ├── benches/            # Criterion / 吞吐与延迟基准测试
  ├── docs/               # 架构决策记录 (ADR)、Compaction 权衡分析
  └── README.md
  ```

---

## 5. 分阶段 MVP 路线图（约 6~8 周）

| 阶段 | 时间 | 核心目标 | 验收标准 |
| :--- | :---: | :--- | :--- |
| **Phase 1** | 第 1~2 周 | 单机基础 LSM-Tree（MemTable + SSTable + BloomFilter + MergeIterator） | 支持 `Put / Get / Delete / Scan`，通过单元测试与 100 万 Key 正确性校验 |
| **Phase 2** | 第 3 周 | WAL 崩溃恢复 + 后台 Leveled Compaction + Block Cache | 模拟进程 `kill -9` 重启零数据丢失；磁盘空间随删除自动回收 |
| **Phase 3** | 第 4~5 周 | MVCC 快照事务 + 确定性故障仿真测试框架 | 用随机种子注入掉电/损坏磁盘，连续跑 500 轮混沌测试零不一致 |
| **Phase 4** | 第 6~8 周 | Raft 多节点共识（或专注做单机极致性能压榨 + 与 RocksDB 对比） | 3~5 节点仿真集群在分区/宕机下通过线性一致性校验 + 输出 Benchmark 与火焰图 |

---

## 6. 怎么秀肌肉（README 必备交付物）

1. **性能对比表**：对比自家引擎与 RocksDB / SQLite 在 100 万条记录下的顺序写、随机写、随机读、范围扫描的 QPS、p50/p99 延迟和写放大比。
2. **故障复现 Demo**：一段终端 GIF，展示用 `--seed` 复现一个极端“写盘一半断电 + 网络分区”场景并验证数据零损坏。
3. **架构权衡文档**：写一篇 `docs/design.md`，说明为什么选 SkipList、Block 为什么定 4KB、BloomFilter 误判率怎么算、Compaction 怎么避免写停顿（Write Stall）。

---

## 7. 参考资料

* **Mini-LSM (Skyzh)**：手把手用 Rust 实现工业级 LSM-Tree 的神级教程（含完整测试用例）
* **《数据密集型应用系统设计》（DDIA）** 第 3 章（存储与检索）、第 7 章（事务）、第 9 章（一致性与共识）
* **MIT 6.5840 (原 6.824)**：分布式系统 Raft 论文与实验规范
* **TigerBeetle / FoundationDB 博客**：确定性仿真测试工程理念
