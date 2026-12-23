# 01-lsm-raft-kv 预研究报告（Pre-Research & ADR）

> **文档状态**：草案（待用户最终审阅确认；ADR-001 / ADR-002 已确认，ADR-003 ~ ADR-006 为架构师默认提案）  
> **目标仓库**：`d:\agy develop\01-lsm-raft-kv`  
> **配套规范**：[spec.md](./spec.md)  
> **更新日期**：2026-12-23

---

## 1. 项目定位与核心工程挑战

### 1.1 定位与对标
本项目旨在用 **Rust** 从零实现一个具备工业级容错能力的 KV 存储引擎：
- **单机存储内核**：对标 **RocksDB / LevelDB / Mini-LSM**，实现 LSM-Tree（SkipList MemTable、WAL、SSTable、Bloom Filter、Block Cache、Leveled Compaction）与 MVCC 快照事务（SI / SSI + Watermark GC）。
- **分布式共识层**：对标 **etcd-raft / `raft-rs`**，实现单 Raft Group（3–5 节点静态集群）的选举（Pre-Vote + CheckQuorum）、日志复制、快照安装（InstallSnapshot）与线性一致读（ReadIndex）。
- **核心差异化杀手锏**：对标 **FoundationDB / TigerBeetle** 的 **Deterministic Simulation Testing (DST)**——将时间、随机性、磁盘 I/O、网络与节点生命周期全部虚拟化并由固定种子（`seed`）驱动，实现极端复合故障（写盘掉电 + Compaction + 网络分区 + 旧 Leader 脑裂）的 100% 确定性复现。

### 1.2 本机环境基线
基于 `2026-12-23` 环境勘察：
- **操作系统**：Windows（当前工作区仅含 `IDEA.md`，尚未初始化 Git 仓库）。
- **编译器工具链**：`rustc 1.100.1`、`cargo 1.100.1`（采用 **Rust Edition 2024**）。
- **Go 环境**：未安装 `go`。
- **结论**：确定采用 **Rust** 作为唯一实现语言，内存布局可控、零 GC 抖动、Trait 抽象确定性边界自然且编译期约束强。

### 1.3 核心架构原则：DST 是一等公民
[IDEA.md](../IDEA.md) 初始路线图将 DST 排在 Phase 3。然而工程实践表明：**若 Phase 1–2 直接耦合了 `std::fs`、`std::time`、`std::collections::HashMap` 随机哈希与隐式 `std::thread` 后台线程，到 Phase 3 再改造为确定性架构几乎等价于重写引擎。**

因此本项目的最高工程约束是：
> **从 Phase 1 的第一行代码起，内核层就必须遵循 Sans-I/O 与显式环境注入（`Clock` / `DeterministicRng` / `FileSystem`），所有后台任务（Flush / Compaction / Raft Tick）均设计为可由外部驱动器按步推进的同步状态机。**

---

## 2. 业界参考系统深度调研

下表总结了 5 个标杆系统的核心工程思想，以及本项目“**借鉴什么 / 刻意放弃什么**”的取舍边界：

| 参考系统 | 核心借鉴（Adopt） | 刻意放弃（Defer / Omit） | 取舍原因 |
| :--- | :--- | :--- | :--- |
| **Mini-LSM (Skyzh)** | 清晰的分层 LSM 抽象；MVCC `Watermark` 追踪；按模块递进的单元测试与故障校验思路 | `Arc<RwLock<State>>` 全局状态锁 + 内部隐式 `std::thread` Flush/Compaction 后台线程 | 隐式 OS 线程调度会彻底破坏确定性仿真，导致 Compaction 与断电的交错无法用 `seed` 复现 |
| **RocksDB / LevelDB** | 4KB Data Block + 前缀压缩（Restart Points = 16）；10 bits/key Bloom Filter；`MANIFEST` + `CURRENT` 原子提交协议；Leveled Compaction（控制空间/读/写放大） | Column Families、Merge Operator、Universal/FIFO Compaction、Zstd 压缩字典、Direct I/O、`io_uring`、动态 Level 字节均衡调优 | 非核心特性会显著膨胀状态空间与故障表面积，分散对存储内核正确性与 DST 的投入 |
| **etcd-raft / `raft-rs`** | Sans-I/O 驱动模型（`tick()` / `step()` / `ready()` / `advance()`）；Pre-Vote、CheckQuorum；Leader 上任立即写 No-op 日志；`ReadIndex` 线性一致读 | Joint Consensus 动态成员变更、Learner 节点、Leadership Transfer、多 Raft（Multi-Raft / Region Split） | 静态 3–5 节点单 Raft Group 已足够验证完整共识容错与线性一致性，动态成员变更列为 Future Work |
| **FoundationDB / TigerBeetle (DST)** | 单线程离散事件队列（逻辑时间优先队列）；内存虚拟文件系统模拟未落盘脏页、Torn Write 与未 `sync_dir` 丢元数据（ALICE 崩溃语义）；全局种子复现与故障轨迹转储 | 模拟完整 POSIX 进程内核、内存映射（`mmap`）故障模型、跨机器确定性 TCP 协议栈字节流仿真 | 抽象到 `FileSystem` 与消息级 `Network` 语义即可覆盖 99% 存储与分布式核心 Bug，投入产出比最优 |
| **Porcupine (Anish Athalye)** | 基于操作调用/返回时间戳历史（History）的线性一致性检查器，利用 **Key 独立性分解** 将指数级搜索降为可行规模 | 完整分布式追踪系统、生产级 Jepsen 物理集群编排 | 仿真器内自带精确全局时钟与进程级故障，内置 Rust 版 Porcupine 风格校验器比外部框架更轻量、零延迟且可随测试自动运行 |

### 2.1 对标系统的关键启发
1. **ALICE 崩溃一致性研究**：大量生产数据库 Bug 并非出在“进程直接死掉”，而是出在“OS 缓存未刷盘时部分写入可见、或者文件 `rename` 完成但父目录未 `fsync` 导致重启后文件消失”。虚拟盘 `SimFs` 必须显式建模**易失写缓冲**与**持久化快照**两份状态，而非简单在崩溃时丢弃最后一次调用。
2. **TigerBeetle 的确定性铁律**：不仅是时间和随机数，**哈希表迭代顺序**、**优先队列同时间戳出队顺序**、**浮点运算**、**错误处理中的重试时序**都会破坏确定性。必须在编译器/Lint 层面阻断隐式随机源。
3. **etcd-raft 的 `Ready` / `Advance` 契约**：把共识状态转换与“落盘 `HardState` + `Entries`”、“发送网络消息”、“应用 `CommittedEntries` 到状态机”彻底分离，恰好与 Sans-I/O 单线程事件循环无缝衔接。

---

## 3. 架构决策记录（ADRs）

### ADR-001：终局形态选择完整分布式 Raft + MVCC + LSM + DST

- **Status**：Accepted（已由用户确认）
- **Context**：
  - **Problem**：`IDEA.md` 将 Phase 4 留为二选一（路线 A：完整 Raft + LSM + DST；路线 B：极致单机 LSM + 磁盘故障仿真 + 对标 RocksDB）。
  - **Constraints**：单人/AI 协作开发，预期周期 6–8 周；目标是做出在后端 / 基础架构 / 数据库内核方向极具辨识度的代表作。
- **Options Considered**：

| Option | Pros | Cons | Complexity | When Valid |
| :--- | :--- | :--- | :--- | :--- |
| **路线 A**：Raft + MVCC + LSM + 联合 DST | 架构闭环度最高，覆盖存储内核、事务、分布式共识与确定性仿真四座大山 | 需要从 Day 1 严守 I/O 解耦，单机极限吞吐非唯一优先 | High | 追求数据库内核/分布式系统全栈含金量 |
| **路线 B**：纯单机 LSM + 磁盘 DST + 对标 RocksDB | 6–8 周内更容易打磨单机极限性能与火焰图调优 | 缺失分布式共识、脑裂与线性一致性验证拼图 | Medium | 仅聚焦单机存储引擎性能工程 |

- **Decision**：**路线 A**（单 Raft Group 分布式 Raft + MVCC + LSM-Tree + 确定性仿真测试）。
- **Rationale**：
  1. 完整覆盖 DDIA 第 3、7、9 章三大核心命题，与 `IDEA.md` 一句话定位高度一致。
  2. “LSM 磁盘崩溃仿真 + Raft 网络分区仿真”统一在同一套确定性事件循环内，是普通玩具项目难以复制的核心壁垒。
- **Trade-offs Accepted**：
  - 不追求在 Phase 1–4 内通过 `unsafe`、SIMD、Direct I/O 或 `io_uring` 极限压榨单机 QPS（单机基准测试仍需对标 RocksDB/SQLite 并输出真实数据与分析）。
  - 分布式部分收敛到**单静态 Raft Group**，不做跨分片 2PC。
- **Consequences**：
  - **Positive**：模块边界清晰、测试可 100% 复现、作品展示力强。
  - **Negative**：开发总战线较长，需要严格的 Phase 门控。
  - **Mitigation**：按 Phase 1→2→3→4 独立交付并验收，每阶段结束即可独立演示和测试。
- **Revisit Trigger**：若 Phase 3 完成前发现进度严重超期，可在保留 Phase 1–3 成果的前提下将 Phase 4 收缩为精简版 Raft 核心（仍保留 Pre-Vote + ReadIndex + 线性一致性校验）。

---

### ADR-002：执行与仿真架构选择 Sans-I/O 同步核心 + 双驱动器

- **Status**：Accepted（已由用户确认）
- **Context**：
  - **Problem**：需要决定 LSM 与 Raft 的并发/异步模型，以及仿真测试框架如何接管时间和 I/O。
  - **Constraints**：本机使用 `rustc 1.100.1`，需要高可靠性、零工具链黑魔法、能精准单步调试 `seed`。
- **Options Considered**：

| Option | Pros | Cons | Complexity | When Valid |
| :--- | :--- | :--- | :--- | :--- |
| **方案 1**：Sans-I/O 同步核心 + 双驱动器（`SimDriver` / `RealRuntime`） | 100% 确定性（覆盖 Compaction 与掉电微秒级交错）；零第三方 runtime 魔改风险；高度对齐 TigerBeetle / `raft-rs` | 内核内禁止自起线程，Flush/Compaction 需设计为可步进任务单元 | Medium | 任何严肃的 DST 存储/共识项目 |
| **方案 2**：全栈 `async/await` + `madsim` / `turmoil` | 代码贴近常见 Rust 异步服务端写法 | `madsim` 强耦合特定 Rust/Tokio 版本且维护风险高；调度黑盒化，仍需自研异步虚拟盘 | High | 已有成熟异步业务服务做轻量网络集成测试 |
| **方案 3**：多线程真 LSM + 仅 Raft 层事件循环仿真 | Phase 1–2 可直接照搬 Mini-LSM 写法 | 后台 Compaction/Flush 线程受 OS 调度影响，无法 100% 复现复合故障 | Low | 仅需验证 Raft 逻辑而不在乎存储引擎掉电交错 |

- **Decision**：**方案 1（Sans-I/O 同步核心 + 双驱动器）**。
- **Rationale**：
  1. 彻底规避 `rustc 1.100.1` 与第三方魔改 async 运行时的版本兼容雷区。
  2. 将核心状态转移与 I/O 调度完全分离，让单线程事件循环能够精确控制“每一次 disk write、每一次 compaction 步进、每一条 Raft 消息”的先后顺序。
- **Trade-offs Accepted**：
  - 需要额外设计显式的 `step_compaction` / `ready()` / `advance()` 接口以及一层薄薄的 `RealRuntime` 适配层。
- **Consequences**：
  - **Positive**：所有故障 100% 可复现、可打印完整事件因果链、可在普通单元测试中毫秒级运行数百轮混沌场景。
  - **Negative**：初学阅读者需要适应显式驱动循环而非隐式后台线程。
  - **Mitigation**：在 `docs/spec.md` 中明确写出驱动循环伪代码与模块职责边界。
- **Revisit Trigger**：若未来确实需要面向生产的异步网络层高并发吞吐，只需扩展 `crates/runtime` 适配层，**无需修改** `crates/core` 契约。

---

### ADR-003：Cargo Workspace 三 Crate 分层（编译/Lint 期强守确定性）

- **Status**：Proposed（架构师提案，待用户确认）
- **Context**：
  - **Problem**：`IDEA.md` 草图为单 crate 多模块布局（`src/storage`, `src/mvcc`, `src/raft`, `src/sim`, `src/bin`）。但单 crate 下 `tokio`、`clap`、`rocksdb`、真实 `std::fs` 与核心算法混在一起，开发者容易误在核心中调用非确定性 API，且编译与测试变慢。
  - **Constraints**：需要零成本、自动化地阻止核心模块引入任何隐式非确定性依赖。
- **Options Considered**：

| Option | Pros | Cons | Complexity | When Valid |
| :--- | :--- | :--- | :--- | :--- |
| **三 Crate Workspace**（`core` / `sim` / `runtime`） | 可在 `core` 独立启用 `#![forbid(unsafe_code)]` 与严格 `clippy.toml` 禁用列表；依赖树极度干净；单核心可秒级编测 | 初始多写 3 个 `Cargo.toml` | Low | Sans-I/O + 双驱动器架构 |
| 单 Crate 多模块 | 文件总数略少 | 无法针对核心模块单独限制 `std::fs`/`std::time`/`tokio` 使用，Lint 规则容易相互冲突 | Low | 无确定性隔离要求的原型项目 |

- **Decision**：采用 **Cargo Workspace 三 Crate 分层**：`crates/core`（纯同步 Sans-I/O 内核）、`crates/sim`（虚拟环境、故障注入、混沌驱动、校验器）、`crates/runtime`（真实 OS/Tokio 驱动、CLI、Benchmark）。
- **Rationale**：把“不准用 `SystemTime`/`fs`/`thread`/`HashMap` 默认随机哈希”从口头约定升级为 CI 可阻断的硬规则。
- **Trade-offs Accepted**：少量 Workspace 配置文件开销，以及跨 crate 公共类型需注意可见性设计。
- **Consequences**：
  - **Positive**：依赖严格单向（`sim -> core`, `runtime -> core`），核心可在零外部 I/O 库的情况下独立通过全部属性与状态机测试。
  - **Negative**：`crates/core` 内不能直接写依赖 `SimFs` 的集成测试（仿真测试统一放在 `crates/sim/tests/`）。
  - **Mitigation**：单元测试（数据结构/编解码）留在 `crates/core`，故障恢复/混沌/分布式测试集中于 `crates/sim`。
- **Revisit Trigger**：若将来拆出独立的网络协议/RPC 层或独立 Benchmark crate，可按需追加 `crates/bench`（不影响现有三层边界）。

---

### ADR-004：核心存储引擎数据结构与压缩策略选型

- **Status**：Proposed（架构师提案，待用户确认）
- **Context**：
  - **Problem**：需要敲定 MemTable、SSTable Data Block、Bloom Filter、Compaction 四大存储内核组件的具体算法与默认参数。
  - **Constraints**：必须兼容 Sans-I/O 确定性原则，并在教学可读性、代码量与工业级性能特性之间取得平衡。
- **Options Considered**：

| 组件 | 选定方案 | 备选方案 | 取舍说明 |
| :--- | :--- | :--- | :--- |
| **MemTable** | 手写确定性 SkipList（注入 `DeterministicRng`，`max_height = 12`, `p = 0.25`） | `crossbeam-skiplist` / `BTreeMap` | `crossbeam-skiplist` 内部使用线程局部随机源，破坏确定性；`BTreeMap` 缺乏数据库内核手写跳表含金量；手写单写者确定性 SkipList 简洁且零 `unsafe` |
| **Data Block** | 目标 `4096 B` + 前缀压缩（`restart_interval = 16`） | 无压缩扁平 KV / LZ4 块压缩 | 前缀压缩 + Restart Point 二分查找是 LevelDB/RocksDB 最具代表性的块设计，性价比极高；通用块压缩（LZ4/Zstd）延后为可选优化 |
| **Bloom Filter** | `10 bits/key`（`k = 7`，误判率 ≈ 0.8%），确定性双哈希，**仅哈希 `user_key`** | 每键 16 bits / Cuckoo Filter / 哈希 `InternalKey` | 若哈希含 `ts` 则点查无法命中目标版本，必须只哈希 `user_key`；10 bits/key 是 RocksDB 默认经典平衡点 |
| **Compaction** | 可步进 Leveled Compaction（4 层起步 L0–L3，L0 触发阈值 4，级差 10x） | Tiered / Universal Compaction | Leveled Compaction 读放大与空间放大控制优秀，最契合 MVCC 点查/范围扫描与“磁盘空间随删除自动回收”验收标准 |

- **Decision**：采用上表选定方案。
- **Rationale**：每项参数均为工业界经典默认值，且在仿真配置中均支持缩小阈值（如 MemTable 改为 `4 KiB–64 KiB`、SSTable 目标大小改为 `16 KiB`），以便在几百次操作内高频触发 Flush 与多层 Compaction。
- **Trade-offs Accepted**：未引入 `unsafe` 无锁并发跳表（因为 Sans-I/O 单写者模型不需要并发写锁），也暂不支持块级 Zstd 压缩。
- **Consequences**：
  - **Positive**：全内核零 `unsafe`、确定性强、空间/读/写放大特征符合经典 LSM 预期。
  - **Negative**：大 Value 场景下 4KB Block 会自然超出目标大小（规范允许单条超大 KV 独占一个 Block）。
  - **Mitigation**：明确在 `spec.md` 中定义单条超过 4KB 时的块切分规则，并对 Key/Value 长度设合理上限保护。
- **Revisit Trigger**：若 Phase 4 对比 RocksDB Benchmark 显示块压缩缺失导致大文本数据集磁盘空间劣势过于明显，可在 Footer `version` 或 Block trailer 增加可选压缩标志位。

---

### ADR-005：单 Raft Group MVCC 设计（复用 Raft `log_index` 作为 `commit_ts`）

- **Status**：Proposed（架构师提案，待用户确认）
- **Context**：
  - **Problem**：分布式 MVCC 事务面临两大难题——如何生成全局单调且跨故障一致的 `commit_ts`，以及如何在 Leader 切换时保证写冲突检测结果不产生副本分歧。
  - **Constraints**：范围收敛为单 Raft Group（3–5 节点），不做跨分片 2PC。
- **Options Considered**：

| Option | Pros | Cons | Complexity | When Valid |
| :--- | :--- | :--- | :--- | :--- |
| **复用 `log_index` 作为 `commit_ts`，冲突校验在 `apply()` 内确定性执行** | 零额外 TSO 服务；全副本对同一笔事务算出 100% 相同的 `commit_ts` 与 Commit/Abort 结果；Leader 切换零窗口 Bug | 所有读写事务提交均需序列化过一次 Raft 日志（但单 Group 内本就串行化提交） | Medium | 单 Raft Group 强一致 MVCC |
| 独立 Oracle/TSO 时间戳 + Leader 本地预校验 | 预校验失败可不写 Raft 日志 | 需处理 Leader 租约、时间戳持久化与切换时的重复提交歧义，易破坏线性一致性 | High | 多分片/Percolator 2PC 系统 |

- **Decision**：单机模式由内存 `Oracle` 分配严格递增 `commit_ts`（重启时从 MANIFEST/WAL 最大 `ts` 恢复）；分布式模式下**直接复用严格单调递增的 Raft `log_index` 作为 `commit_ts`**，所有事务提交意图封装为 `TxnCommit { read_ts, read_set, write_set, isolation }` 写入 Raft 日志，并在每个副本的 `apply(log_index, cmd)` 中**纯确定性地执行冲突校验与落盘**。
- **Rationale**：
  1. Raft 保证所有副本以完全相同的顺序看到完全相同的 `(log_index, TxnCommit)`。
  2. 只要 `apply()` 逻辑确定，且 Conflict 历史/MVCC 版本一致，所有副本得出的 `Committed` / `Aborted` 判定必然逐比特相同，天然满足 State Machine Safety。
- **Trade-offs Accepted**：被判定 Abort 的冲突事务也会占用一条 Raft 日志槽位（以及一个空跳过的 `log_index`），并在状态机内记录结果映射供等待客户端返回（可随快照/过期机制回收）。
- **Consequences**：
  - **Positive**：彻底消除分布式时钟偏移与冲突判定分歧，大幅降低仿真测试排查难度。
  - **Negative**：高争用写热点下冲突事务会增加少量 Raft 日志流量。
  - **Mitigation**：单 Raft Group 目标场景足够高效；Leader 可在提议前可选做一次“乐观快速拒绝（hint）”，但不改变 `apply()` 的最终裁决权威性。
- **Revisit Trigger**：若未来扩展为多 Raft Group 分片事务（2PC / Percolator），才需引入独立 TSO。

---

### ADR-006：持久化分层（`raft_wal` 与 `LsmCore` 解耦 + `applied_index` 幂等恢复）

- **Status**：Proposed（架构师提案，待用户确认）
- **Context**：
  - **Problem**：Raft 需要持久化 `HardState`（`term` / `voted_for`）和未提交/已提交的 `RaftLog`，而 `LsmCore` 有自己的 `WAL`、`MemTable`、`SSTable` 和 `MANIFEST`。两者是否合用一个日志？
  - **Constraints**：Phase 1–3 必须能脱离 Raft 独立运行与崩溃恢复；Phase 4 加入 Raft 后必须保证快照安装与崩溃重放精确一致（不重不漏）。
- **Options Considered**：

| Option | Pros | Cons | Complexity | When Valid |
| :--- | :--- | :--- | :--- | :--- |
| **双 WAL 解耦**（`raft_wal` + `lsm_wal`）+ MANIFEST 记录 `applied_index` | Phase 1–3 单机引擎零 Raft 耦合；职责极其清晰；`InstallSnapshot` 切换状态机干净利落 | 单次分布式写入在真实磁盘上会写两次顺序日志（Raft WAL + LSM WAL） | Low | 单机/分布式一体化演进项目 |
| 共用单个底层日志（RaftLog 即 LSM WAL） | 少一次顺序写盘 | 强耦合 LSM 与 Raft 生命周期、截断规则与恢复逻辑，Phase 1–3 难以独立保持简洁 | High | 对写吞吐极度敏感的成熟存储底座 |

- **Decision**：采用**双 WAL 解耦**，并在 `LsmCore` 的 `MANIFEST` 中持久化 `applied_index` 与 `applied_term`（单机模式下两者恒为 `0`）。
- **Rationale**：
  1. 在 `LsmCore` 每次应用来自 Raft 的 `log_index`（无论是事务提交还是 No-op）时，将 `(applied_index, applied_term)` 随该批次同步记入 LSM WAL；在 Flush/Compaction 生成新版本时同步记入 `MANIFEST`。
  2. 节点崩溃重启后，先恢复 `LsmCore` 得到最大已应用 `applied_index`，再将 Raft 日志中 `log_index > applied_index` 的已提交条目依次重放；对 `log_index <= applied_index` 严格幂等跳过。
- **Trade-offs Accepted**：分布式写入路径多一次顺序 WAL 追加（在 LSM 引擎自身批处理与模拟盘延迟下完全可接受）。
- **Consequences**：
  - **Positive**：架构正交，单机与分布式共享完全同一套 `LsmCore` 崩溃恢复机制。
  - **Negative**：必须确保 `applied_index` 与业务 KV 变更在**同一个原子 WAL 帧**中落盘，否则会造成重启后重放重复或丢失。
  - **Mitigation**：在 `spec.md` 第 4.2 / 4.4 节将 `raft_meta: Option<(u64, u64)>` 纳入 `LsmWriteBatch` 帧格式强制约束。
- **Revisit Trigger**：若未来基准测试证明双 WAL 成为分布式写瓶颈，可引入可选的“Raft 模式禁用 LSM WAL、纯靠 `raft_wal` 重放 MemTable”优化模式。

---

## 4. 关键工程深坑与风险缓解矩阵

以下 8 类坑在自研 LSM + Raft + DST 系统中出现频率极高，且绝大多数会在普通单元测试中潜伏、直到极端故障才爆发。每一项都在 [spec.md](./spec.md) 中设置了硬约束：

| # | 高频致命坑 | 故障表现 | 根本原因 | 规范中的硬缓解措施 |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **`InternalKey` 扁平字节拼接排序错误** | Key `"a"` 与 `"ab"` 的多版本排序错乱，点查或 Scan 漏数据 | 若直接拼接 `[user_key][!ts]`，比较 `"a" + 8B` 与 `"ab" + 8B` 时，第 2 字节处 `!ts` 的高位会直接与 `'b'` 比较 | 严禁拼接字节序比较，强制使用结构化 `InternalKeyComparator`：`user_key` 升序 → `ts` 降序 → `kind` 降序 |
| 2 | **只 `fsync` 文件未 `sync_dir` 父目录** | 掉电重启后刚 `rename` 的 `MANIFEST` / `CURRENT` / 新 `.sst` 凭空消失 | POSIX 文件系统下目录项变更本身处于易失页缓存中，不 `sync_dir` 则元数据可能回滚 | `FileSystem` 抽象强制包含 `sync_dir`；`SimFs` 忠实模拟未 `sync_dir` 回滚；落盘严格走 4 步原子协议 |
| 3 | **默认 `HashMap` / `DefaultHasher` 破坏确定性** | 相同 `seed` 重跑测试，失败场景却无法复现 | Rust 标准库 `HashMap` 默认使用 OS 随机 `RandomState` 哈希种子，导致迭代顺序跨运行漂移 | `crates/core` 禁用 `std::collections::HashMap` 与 `HashSet`（Clippy `disallowed-types`），统一使用 `BTreeMap` / `BTreeSet` 或显式固定种子的确定性哈希器 |
| 4 | **Compaction 提前删除非底层 Tombstone** | 删除过的 Key 在重启或再次 Compaction 后“幽灵复活” | 删除操作只在 L0/L1 写了 Tombstone，若在未确认底层（L2..Ln）不存在同 Key 旧版本前就丢弃 Tombstone，下一次查询会穿透读到旧值 | 仅当满足**“目标层之下所有层均无与该 `user_key` 重叠的 SSTable（或经区间判定不可能存在更老版本）”**且 **`ts <= watermark`** 时，才允许丢弃 Tombstone |
| 5 | **MVCC Compaction 忽略 `Watermark`** | 长读事务读着读着突然报错或读到“数据凭空消失”，破坏快照隔离 | Compaction 只保留最新版本，误删了仍对某个活跃 `read_ts` 可见的历史版本 | 规范硬规定：对于任意 `user_key`，所有 `ts > watermark` 的版本，以及 `<= watermark` 中**最新的一条**版本（若非可清理 Tombstone），必须无条件保留 |
| 6 | **Raft 新 Leader 未提交本任期 No-op 就服务 `ReadIndex`** | 发生连续网络分区与选举切换后，线性一致读返回旧值（违背 Raft 论文 §5.4.2） | 新 Leader 刚上任时 `commit_index` 可能仍停留在上一任期的条目，尚不能安全判定已提交边界 | 新 Leader 当选时必须立刻向自身日志追加一条当前 `term` 的 **No-op** 条目；在该 No-op 提交前，挂起或拒绝 `ReadIndex` 请求 |
| 7 | **`InstallSnapshot` 中途崩溃导致半损坏** | 节点接收快照一半掉电重启，旧 SST 已清空、新 SST 不全，集群少一个可用副本 | 原地覆盖现有数据目录、边收边删旧文件，或沿用 Leader 的 `sst_id` 覆写本地活跃 SST | 所有快照分块先写入**本地新分配 `sst_id`** 的 `.tmp` 文件并 `sync_data` + `rename` + `sync_dir`（严格单层目录），全部校验通过后才通过单条 `MANIFEST::InstallSnapshot` 原子切换 |
| 8 | **仿真事件队列同时间戳排序不稳定** | 修改无关日志或轻微重构后，同一 `seed` 的事件执行顺序改变 | `BinaryHeap` 不保证相等键的 FIFO 顺序，同 `deliver_at_ms` 的事件会随机换序 | 所有仿真事件排序键强制为 `(deliver_at_ms: u64, seq: u64)`，其中 `seq` 为调度器单调递增计数器，确保全序无平局 |

---

## 5. 依赖选型基线

遵循**“核心极简、零异步污染、确定性可控”**原则，各 crate 依赖白名单规划如下（实施阶段再锁定精确版本号）：

### 5.1 `crates/core`（生产依赖白名单）
- `bytes`：零拷贝只读缓冲 `Bytes` / `BytesMut`，便于 SSTable 块切片与网络消息传递。
- `crc32fast`：高性能且确定性的 CRC32 校验和（用于 WAL、Block、Footer、MANIFEST、Snapshot 校验）。
- `thiserror`：强类型错误枚举 `KvError` 派生。
- `rand_chacha`（禁用 `default-features` 或仅启用确定性 PRNG，**严禁**调用 `thread_rng` / `OsRng` / `from_entropy`）：供 `DeterministicRng` 默认实现使用。

**明确禁止进入 `crates/core` 的依赖**：`tokio`、`async-trait`、`std::fs` / `std::net`（直接调用）、`std::time::{SystemTime, Instant}`、`std::thread`、`rand::thread_rng`、`serde_json`（无序 map 风险）以及任何带后台线程的第三方库。

### 5.2 `crates/sim`
- `lsm-raft-core`（workspace 内部依赖）。
- 确定性数据结构仅依赖 `std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque}` 与 `core::env::DeterministicRng`。
- 可选：`tracing`（仅做结构化事件轨迹输出，不改变控制流）。

### 5.3 `crates/runtime`
- `lsm-raft-core`（workspace 内部依赖）。
- `tokio`（仅在薄薄的网络/定时/CLI 驱动层使用，不进入 `core`）。
- `clap`（CLI 入口与 `--seed` 复现工具）。
- `tracing` / `tracing-subscriber`（日志观测）。
- `dev-dependencies`：`criterion`（微基准与吞吐/延迟分位统计）、`rocksdb` 与 `rusqlite`（用于 README 性能对比基线；注：Windows 下若 `rocksdb` C++ 编译耗时较长，可将其置于独立 optional feature `bench-rocksdb`，不阻塞常规 `cargo test`）。

---

## 6. 待确认事项与后续衔接

1. **已由用户拍板**：
   - ADR-001：路线 A（完整分布式 Raft + MVCC + LSM + DST）。
   - ADR-002：方案 1（Sans-I/O 同步核心 + 双驱动器）。
2. **本次提案、请用户核对**：
   - ADR-003：Cargo Workspace 三 Crate 分层（`core` / `sim` / `runtime`）。
   - ADR-004：手写确定性 SkipList + 4KB Block / 16-entry Restart + 10 bits/key Bloom Filter + 可步进 Leveled Compaction。
   - ADR-005：单 Raft Group 复用 `log_index` 作为 `commit_ts`，在 `apply()` 内确定性执行 SI/SSI 冲突校验。
   - ADR-006：`raft_wal` 与 `lsm_wal` 双日志解耦，MANIFEST 持久化 `applied_index` 实现幂等重启恢复。
3. **下一步**：用户审阅并批准本报告及 [spec.md](./spec.md) 后，进入 Phase 1 详细实施计划（`writing-plans`），并开始初始化仓库骨架。
