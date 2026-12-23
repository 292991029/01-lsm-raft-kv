# 01-lsm-raft-kv 工程与协议规范（Engineering Spec）

> **文档状态**：草案（已通过独立 Builder Check 审校后交付用户确认）  
> **版本**：v0.1.0  
> **配套预研**：[pre-research.md](./pre-research.md)  
> **字节序约定**：本文档中所有落盘与线协议整数**统一采用小端序（Little-Endian）**。  
> **编码规范约定**：文中标记为 **【默认工程裁决】** 的条目表示由架构师在既有方向内给出的具体缺省值，便于直接制定实施计划；用户如有偏好可随时覆写。

---

## 1. 目标、非目标与反目标

### 1.1 目标（Goals）
1. **完整的单机 LSM-Tree 引擎**：支持 `Put`、`Get`、`Delete`（Tombstone）、`Scan`（前闭后开范围查询），具备 WAL 崩溃恢复、Bloom Filter、4KB 前缀压缩 SSTable、LRU Block Cache 与后台可步进 Leveled Compaction。
2. **强隔离 MVCC 事务**：支持只读快照事务与读写事务；默认 **Snapshot Isolation (SI)**（First-Committer-Wins），支持配置启用 **Serializable Snapshot Isolation (SSI)**，并基于 `Watermark` 安全回收历史版本。
3. **单 Raft Group 分布式共识**：支持静态 3–5 节点集群，实现 Pre-Vote、CheckQuorum、No-op 首日志、快速日志回退、`ReadIndex` 线性一致读、分块 `InstallSnapshot` 原子安装。
4. **全链路确定性仿真测试（DST）**：涵盖磁盘（掉电、Torn Write、未 `sync_dir` 回滚、`EIO`、静默 BitFlip）、网络（丢包、乱序、重复、延迟、分区/愈合）、节点（`kill -9` 重启、假死 Pause）复合故障注入，支持 `--seed` 100% 精准复现并自动执行 Raft 不变量、Shadow Oracle 与线性一致性校验。
5. **可量化的性能与对比基线**：在 100 万条记录下输出与 RocksDB / SQLite 的 QPS、p50/p99 延迟、写放大（WAF）与空间放大（SAF）对比报告。

### 1.2 非目标（Non-Goals）
- **不做** Multi-Raft 分片、Range Split 与跨节点 2PC / Percolator 分布式事务。
- **不做** Raft 动态成员变更（Joint Consensus）、Learner 角色与 Leadership Transfer。
- **不做** SQL 解析器、二级索引、Column Families、Merge Operator、TTL 与块级压缩字典（Zstd）。
- **不做** 生产级 TLS 加密、鉴权 RBAC、多租户配额与完整运维管理平台。
- **不做** 低于 Snapshot Isolation 的弱隔离级别（如 Read Uncommitted / Read Committed）。
- **不做** 模拟真实 POSIX 内核、页表 `mmap` 或 `io_uring` 异步内核接口。

### 1.3 反目标（Anti-Goals — 即使技术上能跑也视为失败）
- 严禁靠增加 `sleep`、放宽超时或重跑测试来“掩盖”竞态或一致性 Bug。
- 严禁在 `crates/core` 中偷偷调用 `std::fs`、`std::time`、`std::thread` 或 OS 随机源（包括通过 `#[cfg(test)]` 绕过）。
- 严禁出现无法通过单个 `seed` 复现的间歇性 DST 失败。
- 严禁跳过 `MANIFEST` / `sync_dir` / CRC32 校验等容错步骤而声称“通过崩溃恢复验收”。

---

## 2. 总体架构与 Workspace 布局

### 2.1 分层与双驱动器架构

```mermaid
flowchart TB
    subgraph Drivers["驱动层（可替换执行环境）"]
        Sim["crates/sim: SimDriver (单线程离散事件队列 + 故障注入 + 校验器)"]
        Real["crates/runtime: RealRuntime (OS 线程 / Tokio + 真实磁盘 + TCP + CLI)"]
    end

    subgraph Core["crates/core (Sans-I/O 同步确定性核心, #![forbid(unsafe_code)])"]
        Node["KvNode (组合 RaftNode + LsmCore + MvccEngine)"]
        Raft["raft: RaftNode (tick / step / ready / advance)"]
        Mvcc["mvcc: Oracle + WatermarkTracker + TxnManager"]
        Lsm["storage: LsmCore (WAL / MemTable / SSTable / Compaction / Cache)"]
        Env["env traits: Clock / DeterministicRng / FileSystem"]
    end

    Sim -->|"注入 SimClock / SimRng / SimFs / SimNet"| Node
    Real -->|"注入 StdClock / ChaChaRng / StdFs / TcpTransport"| Node
    Node --> Raft
    Node --> Mvcc
    Mvcc --> Lsm
    Raft --> Env
    Lsm --> Env
```

### 2.2 完整读写数据流

```mermaid
flowchart LR
    Client["Client Request"] --> Type{"请求类型"}
    Type -->|"Write / TxnCommit"| Propose["Leader: raft.propose(TxnCommit)"]
    Propose --> Ready["Ready: 持久化 raft_wal + 广播 AppendEntries"]
    Ready --> Quorum["多数派持久化后推进 commit_index"]
    Quorum --> Apply["All Nodes: apply(log_index, cmd)"]
    Apply --> Conflict{"MVCC 冲突检测 (SI/SSI)"}
    Conflict -->|"冲突"| Abort["记录 TxnResult::Aborted (跳过写盘)"]
    Conflict -->|"无冲突"| Commit["LsmWriteBatch(commit_ts=log_index, raft_meta)"]
    Commit --> LsmWal["追加 lsm_wal + sync_data"]
    LsmWal --> Mem["写入 Active SkipList MemTable"]
    Mem -->|"写满冻结"| Imm["Immutable MemTables"]
    Imm -->|"步进 Flush"| L0["L0 SSTable + MANIFEST"]
    L0 -->|"步进 Leveled Compaction"| Ln["L1..L3 SSTables + MANIFEST"]

    Type -->|"Linearizable Read / Scan"| RIdx["Leader: raft.read_index(ctx)"]
    RIdx --> Hb["Heartbeat 确认 Quorum 仍承认当前 Leader"]
    Hb --> WaitApply["等待 applied_index >= read_index"]
    WaitApply --> ReadView["LsmReadView(read_ts) 无锁读 MemTable + SST + Cache"]
```

### 2.3 Workspace 目录布局与依赖关系

```text
01-lsm-raft-kv/
├── Cargo.toml                  # Workspace 定义（edition = "2024"）
├── clippy.toml                 # 确定性禁用 API / 类型配置
├── crates/
│   ├── core/                   # 零外部 I/O 依赖、零 unsafe、纯同步 Sans-I/O 核心
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs          # #![forbid(unsafe_code)] + lint 约束
│   │       ├── error.rs        # KvError / Result
│   │       ├── env.rs          # Clock / DeterministicRng / FileSystem Traits
│   │       ├── codec.rs        # InternalKey / Compare / Varint / CRC 辅助
│   │       ├── storage/        # wal, skiplist, memtable, bloom, sstable, block,
│   │       │                   # cache, manifest, merge_iter, compaction, lsm
│   │       ├── mvcc/           # oracle, watermark, txn, conflict
│   │       ├── raft/           # types, log, node, storage, ready
│   │       └── kv_node.rs      # 组合 Raft + MVCC + LSM 的单节点状态机外观
│   ├── sim/                    # 确定性仿真引擎与校验器（依赖 core）
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── clock.rs        # SimClock
│   │   │   ├── rng.rs          # SeededRng (ChaCha8Rng)
│   │   │   ├── fs.rs           # SimFs (脏页、Torn Write、sync_dir、BitFlip、EIO)
│   │   │   ├── net.rs          # SimNet (丢包、乱序、重复、抖动、分区)
│   │   │   ├── scheduler.rs    # 单线程离散事件队列 (deliver_at_ms, seq)
│   │   │   ├── cluster.rs      # SimCluster + 节点生命周期 + 混沌故障器
│   │   │   ├── oracle.rs       # 单机 Shadow Model (BTreeMap 多版本全量对账)
│   │   │   ├── linearize.rs    # Porcupine 风格线性一致性校验器（按 Key 分解）
│   │   │   └── invariants.rs   # Raft 4 大安全不变量 + MVCC 水位断言
│   │   └── tests/              # dst_lsm_crash.rs, dst_mvcc.rs, dst_raft_chaos.rs
│   └── runtime/                # 真实运行时适配、CLI 与 Benchmark（依赖 core）
│       ├── Cargo.toml
│       ├── src/
│       │   ├── lib.rs
│       │   ├── std_env.rs      # StdClock, StdFs, OsRandomSeed -> ChaCha8Rng
│       │   ├── driver.rs       # 单机与分布式真实驱动循环（独立 I/O 线程 / Tokio）
│       │   ├── transport.rs    # 轻量长度前缀 TCP Raft RPC 传输层
│       │   └── main.rs         # CLI 入口（单机服务 / 集群启动 / benchmark）
│       └── benches/
│           └── engine_bench.rs # Criterion 基准（对比 RocksDB / SQLite）
├── docs/
│   ├── pre-research.md
│   └── spec.md
└── README.md
```

**依赖 DAG**：`crates/sim -> crates/core`、`crates/runtime -> crates/core`。**严禁** `core` 依赖 `sim` 或 `runtime`，也**严禁** `sim` 与 `runtime` 互相依赖。

### 2.4 `crates/core` 确定性 Lint 强约束
- `crates/core/src/lib.rs` 顶部必须声明：
  ```rust
  #![forbid(unsafe_code)]
  #![deny(clippy::disallowed_types, clippy::disallowed_methods)]
  ```
- 仓库根目录 `clippy.toml`（或在 `crates/core/clippy.toml` 下）至少禁止以下类型与方法：
  - **禁用类型**：`std::collections::HashMap`、`std::collections::HashSet`、`std::collections::hash_map::RandomState`、`std::collections::hash_map::DefaultHasher`、`std::time::SystemTime`、`std::time::Instant`、`std::fs::File`、`std::thread::JoinHandle`。
  - **禁用方法**：`std::fs::read`、`std::fs::write`、`std::fs::rename`、`std::fs::remove_file`、`std::fs::read_dir`、`std::fs::create_dir_all`、`std::thread::spawn`、`std::thread::sleep`、`std::time::SystemTime::now`、`std::time::Instant::now`、`rand::thread_rng`。
- 在 `crates/core` 内需要映射/集合时，统一使用 `BTreeMap` / `BTreeSet`；确需 O(1) 哈希索引（如 LRU Block Cache 内部）时，必须传入**固定种子确定性哈希器**（如自实现的 FNV-1a / Murmur3 或 `BuildHasher` 固定常量种子）。

---

## 3. 环境抽象层规范（`crates/core/src/env.rs`）

### 3.1 核心 Trait 签名

```rust
use bytes::Bytes;
use std::ops::Range;
use crate::error::Result;

/// 逻辑时钟抽象。严禁在 core 内读取操作系统壁钟。
pub trait Clock {
    fn now_ms(&self) -> u64;
}

/// 确定性伪随机数生成器抽象。
pub trait DeterministicRng {
    fn next_u64(&mut self) -> u64;
    /// 返回 [range.start, range.end) 内的均匀分布随机整数。
    /// 若 range 为空则 panic（编程错误）。
    fn gen_range(&mut self, range: Range<u64>) -> u64;
}

/// 抽象文件系统。路径统一采用相对于数据根目录的 UTF-8 单层文件名
/// （如 "wal_000001.log", "sst_000003.sst", "MANIFEST-000001", "CURRENT"）。
pub trait FileSystem {
    type Writable: WritableFile;
    type Readable: ReadableFile;

    /// 以追加模式打开文件；若不存在则创建（新建目录项需经 sync_dir 才能保证崩溃持久）。
    fn open_append(&self, name: &str) -> Result<Self::Writable>;
    /// 创建新文件（若已存在则截断或返回 AlreadyExists，约定为排他创建并返回错误）。
    fn create_new(&self, name: &str) -> Result<Self::Writable>;
    /// 以只读随机访问模式打开文件。
    fn open_read(&self, name: &str) -> Result<Self::Readable>;
    /// 原子重命名（同一数据目录下覆盖目标文件，等价 POSIX rename(2)）。
    fn rename(&self, from: &str, to: &str) -> Result<()>;
    /// 删除指定文件（等价 POSIX unlink(2)）。
    fn remove(&self, name: &str) -> Result<()>;
    /// 列出数据目录下所有文件名；返回结果必须按字典序排序以保证跨平台确定性。
    fn list_dir(&self) -> Result<Vec<String>>;
    /// 强制刷盘目录项变更（create_new / rename / remove 的持久化屏障）。
    fn sync_dir(&self) -> Result<()>;
}

pub trait WritableFile {
    /// 顺序写入字节流。返回 Ok 仅代表进入内核/易失写缓冲，不保证断电持久。
    fn write_all(&mut self, data: &[u8]) -> Result<()>;
    /// 将该文件此前全部写入持久化到稳定介质（等价 fdatasync/fsync）。
    fn sync_data(&mut self) -> Result<()>;
}

pub trait ReadableFile {
    /// 从 offset 偏移量精确读取 len 字节；若越界则返回 Err(KvError::Corruption 或 UnexpectedEof)。
    fn read_at(&self, offset: u64, len: usize) -> Result<Bytes>;
    /// 返回文件当前逻辑长度（字节）。
    fn len(&self) -> Result<u64>;
    fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}
```

### 3.2 POSIX 崩溃一致性语义合约
`SimFs` 必须忠实模拟、且 `crates/core` 必须严格遵守以下合约：
1. **文件数据易失性**：`write_all` 写入的字节先进入易失缓冲（`dirty_buf`）。在调用 `sync_data()` 前若发生掉电（Power Loss），这些字节可能：
   - 全部丢失；
   - 仅保留任意前缀长度的连续字节（**Torn Write / 部分写**）；
   - 按任意子集顺序部分落盘（跨文件乱序）；
   - 最后 1 个未对齐扇区（512B 粒度）字节撕裂或写错。
2. **目录项易失性**：`create_new`、`rename`、`remove` 仅修改易失目录视图（`dirty_dir`）。在调用 `sync_dir()` 前若发生掉电，这些目录操作可能整体或部分回滚到上次 `sync_dir()` 时的状态。
   - **推论**：新建 SSTable 即使调用了 `sync_data()`，若未在 `rename` 后调用 `sync_dir()`，掉电后文件名仍可能消失或停留在 `.tmp`。
3. **`list_dir()` 确定性**：真实 OS（如 ext4 / NTFS）不保证目录枚举顺序，因此 `FileSystem::list_dir` 规范要求**返回前必须做字典序排序**。

---

## 4. 磁盘二进制格式规范

所有整数均为 **小端序（Little-Endian）**。任何长度前缀或偏移量在反序列化时必须校验不溢出且不越界，防止损坏文件触发 panic 或 OOM。

### 4.1 `InternalKey` 编码与比较器

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ValueKind {
    Put = 1,
    Delete = 2, // Tombstone
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InternalKey {
    pub user_key: Bytes,
    pub ts: u64,
    pub kind: ValueKind,
}
```

- **强制比较规则（`InternalKeyComparator`）**：
  1. `user_key` 字节序 **升序**（`a.user_key.cmp(&b.user_key)`）；
  2. `ts` 数值 **降序**（`b.ts.cmp(&a.ts)`，最新版本排在前面）；
  3. `kind` 数值 **降序**（`Delete(2)` 优先于 `Put(1)`，防同 `ts` 写入歧义；正常情况下同一 `ts` 对同一 `user_key` 至多出现一次）。
- **硬禁令**：**严禁**将 `user_key` 与 `!ts` 扁平拼接后按 `Vec<u8>` 字典序排序（会导致 `"a"` 与 `"ab"` 的前缀比较错误）。

### 4.2 WAL 文件格式（`wal_{id:06}.log` 与 `raft_wal_{id:06}.log`）

两个 WAL 复用完全相同的 CRC32 帧格式，便于共用编解码与恢复测试逻辑。

#### 单条记录帧布局（帧头固定 9 字节）

| 字段 | 字节数 | 类型 | 说明 |
| :--- | :---: | :--- | :--- |
| `crc32` | 4 | `u32` (LE) | CRC32 校验和，覆盖 `len` (4B) + `record_type` (1B) + `payload` (`len` B) |
| `len` | 4 | `u32` (LE) | 仅指 `payload` 的字节长度；单条记录上限 `64 MiB`（写入端超过则立即返回 `KvError::InvalidArgument`） |
| `record_type` | 1 | `u8` | `0x01 = LsmWriteBatch`, `0x02 = RaftEntries`, `0x03 = RaftHardState`, `0x04 = RaftTruncate` |
| `payload` | `len` | `[u8]` | 对应记录类型的载荷 |

> 说明：总帧大小 = `4 + 4 + 1 + len` 字节（最小合法帧 9 字节）。Key 与 Value 长度约束：单条 `user_key` 上限 **`65535 B`（`u16::MAX`）**（与 SSTable Data Block `shared_len`/`unshared_len` 一致）；单个 `LsmWriteBatch` 序列化后总字节不得超过 `64 MiB`。

#### 载荷格式明细
1. **`0x01 = LsmWriteBatch`**（单机写批 / Raft 已提交批次落盘，含 `No-op`、被 Abort 事务推进 `applied_index` 时使用 `op_count = 0`）：
   - `commit_ts: u64 (8)`
   - `has_raft_meta: u8 (1)`（`0` = 单机模式，`1` = Raft 模式）
   - 若 `has_raft_meta == 1`：`applied_index: u64 (8)` | `applied_term: u64 (8)` | `gc_floor: u64 (8)`
   - `client_dedup_count: u32 (4)`（【默认工程裁决】Raft 模式下记录本批更新的客户端幂等条目，单机模式下为 `0`）
   - 重复 `client_dedup_count` 次：`client_id: u64 (8)` | `seq_id: u64 (8)` | `outcome_code: u8 (1)` | `outcome_payload_len: u32 (4)` | `outcome_payload: [u8; outcome_payload_len]`（与业务 KV 写入在**同一原子 WAL 帧**中落盘，同时作为系统保留键或专用状态写入 LSM，随 Flush/Compaction 与快照同步！）
   - `op_count: u32 (4)`
   - 重复 `op_count` 次：`kind: u8 (1)` | `key_len: u32 (4)` | `key: [u8; key_len]` | `val_len: u32 (4)` | `val: [u8; val_len]`（`Delete` 时 `val_len = 0`）
2. **`0x02 = RaftEntries`**：
   - `entry_count: u32 (4)`
   - 重复 `entry_count` 次：`index: u64 (8)` | `term: u64 (8)` | `entry_type: u8 (1)`（`1 = Noop`, `2 = TxnCommit`, `3 = AdvanceGcFloor`）| `data_len: u32 (4)` | `data: [u8; data_len]`
3. **`0x03 = RaftHardState`**：
   - `current_term: u64 (8)` | `voted_for: u64 (8)`（`0` 表示 `None`，节点 ID 从 `1` 开始编号）| `commit_index: u64 (8)`
4. **`0x04 = RaftTruncate`**（快照压缩或覆盖冲突后缀时记录日志起点/截断点）：
   - `truncate_kind: u8 (1)`（`1 = TruncateSuffixFrom(index)`, `2 = CompactPrefixTo { snapshot_index, snapshot_term }`）| `index: u64 (8)` | `term: u64 (8)`

#### 崩溃恢复规则与 `EIO` 隔离（Torn Write 容错）
- **显式区分两种恢复模式（【默认工程裁决】）**：
  - **正常崩溃恢复模式（`RecoveryMode::TolerateTailTear`）**：启动时从偏移量 `0` 顺序扫描帧；遇到文件尾部残缺（`< 9` 或 `< 9 + len`）或**仅在文件最末尾连续未完整段落**出现的 CRC 校验失败时，截断丢弃残帧并记录 `warn_truncated_bytes`；若**坏帧之后仍存在任何完整且 CRC 合法的帧**，则视为历史中间损坏，必须返回 `KvError::Corruption`。恢复完毕后**立即轮转新建 `wal_{next_id:06}.log`** 接受后续写入，严禁续写已截断文件。
  - **严格介质校验模式（`RecoveryMode::Strict`）**：任意位置（含最后一帧）出现 CRC 错误或非预期截断均直接返回 `KvError::Corruption`。
- **BitFlip 测试口径**：针对已 `sync` 的历史数据的静默 BitFlip 注入测试，对于 **SSTable / MANIFEST / 非尾帧 WAL** 均在默认模式下 100% 返回 `KvError::Corruption`；对于 **WAL 尾帧** BitFlip 则通过 `RecoveryMode::Strict` 验证返回 `Corruption`（因为仅靠单份 WAL 文件字节本身在信息论上无法区分“尾帧掉电半写”与“尾帧落盘后 BitFlip”）。
- **`EIO` 句柄污染防护**：运行期任何 WAL `write_all()` 或 `sync_data()` 返回 `Err(KvError::Io)` 后，**严禁**继续向同一 WAL 文件句柄追加记录（避免在文件中间留下半帧）；必须立即将该句柄标废并轮转新 WAL（或触发节点崩溃重启走恢复流程）。

### 4.3 SSTable 文件格式（`sst_{id:06}.sst`）

SSTable 为不可变磁盘文件，自偏移量 `0` 起按如下顺序连续排列：

```text
+--------------------------------------------------+  offset = 0
| Data Block 0  (目标 4096 B, 可变长)                |
+--------------------------------------------------+
| Data Block 1                                     |
+--------------------------------------------------+
| ...                                              |
+--------------------------------------------------+
| Filter Block  (Bloom Filter + k + crc32)         |  filter_offset
+--------------------------------------------------+
| Index Block   (Block 索引条目 + crc32)            |  index_offset
+--------------------------------------------------+
| Meta Block    (Properties 元数据 + crc32)         |  meta_offset
+--------------------------------------------------+
| Footer        (固定 52 字节, 含 Magic + CRC32)    |  file_len - 52
+--------------------------------------------------+  file_len
```

#### 4.3.1 Data Block（目标 `4096 B`，`restart_interval = 16`）
- **前缀压缩条目**：每间隔 `16` 条记录（第 `0, 16, 32, ...` 条）为一个 **Restart Point**，强制 `shared_len = 0` 并保存完整 `user_key`，支持块内二分查找 Restart Point。
- **单条 Entry 布局**：
  `shared_len: u16 (2)` | `unshared_len: u16 (2)` | `ts: u64 (8)` | `kind: u8 (1)` | `val_len: u32 (4)` | `key_delta: [u8; unshared_len]` | `value: [u8; val_len]`
- **注意**：`shared_len` 仅针对相邻条目的 `user_key` 计算公共前缀（不跨入 `ts` / `kind` 字段），与 `InternalKeyComparator` 完全契合。单条 KV 总长度超过 `4096 B` 时允许单独构成一个大 Data Block。
- **Block Trailer 布局**：
  `restart_offsets: [u32; num_restarts]` | `num_restarts: u32 (4)` | `block_crc32: u32 (4)`（覆盖本块此前全部字节）。

#### 4.3.2 Filter Block（Bloom Filter）
- **参数**：`10 bits/key`，哈希函数个数 `k = 7`（理论误判率 FPR ≈ `0.82%`）。
- **哈希算法**：**仅对去重后的 `user_key` 字节切片计算**（绝不包含 `ts` 与 `kind`！同一 `user_key` 多版本只插入一次，避免虚高误判率），采用确定性 **MurmurHash3（双种子或 64 位拆分为 `h1, h2`）** + Kirsch-Mitzenmacher 派生：`gi = h1.wrapping_add(i.wrapping_mul(h2)) % m_bits`。
- **空过滤防护**：禁止落盘空 SSTable（0 条记录不生成文件）；反序列化/查询时若 `bit_len == 0`，直接返回 `false` 避免取模除零 panic。
- **布局**：
  `bit_len: u32 (4)` | `bitmap: [u8; ceil(bit_len / 8)]` | `k: u8 (1)` | `filter_crc32: u32 (4)`（覆盖此前全部字节）。

#### 4.3.3 Index Block
- 每 Data Block 对应一条有序索引项：
  `first_key_len: u16 (2)` | `first_user_key` | `first_ts: u64 (8)` | `first_kind: u8 (1)` | `last_key_len: u16 (2)` | `last_user_key` | `last_ts: u64 (8)` | `last_kind: u8 (1)` | `block_offset: u64 (8)` | `block_size: u32 (4)`
- 尾部：`entry_count: u32 (4)` | `index_crc32: u32 (4)`（覆盖此前全部字节）。
- **注**：`block_size` 包含 Data Block 自身的 Trailer（`restart_offsets` + `num_restarts` + `block_crc32`）。

#### 4.3.4 Meta / Properties Block
- 字段顺序：
  `min_ts: u64 (8)` | `max_ts: u64 (8)` | `entry_count: u64 (8)` | `tombstone_count: u64 (8)` | `first_user_key_len: u16 (2)` | `first_user_key` | `last_user_key_len: u16 (2)` | `last_user_key` | `meta_crc32: u32 (4)`（覆盖此前全部字节）。

#### 4.3.5 Footer（固定 **52 字节**）

| 偏移 | 字段 | 字节数 | 类型 | 说明 |
| :---: | :--- | :---: | :--- | :--- |
| 0 | `filter_offset` | 8 | `u64` (LE) | Filter Block 起始文件偏移 |
| 8 | `filter_size` | 4 | `u32` (LE) | Filter Block 字节长度（含 `filter_crc32`） |
| 12 | `index_offset` | 8 | `u64` (LE) | Index Block 起始文件偏移 |
| 20 | `index_size` | 4 | `u32` (LE) | Index Block 字节长度（含 `index_crc32`） |
| 24 | `meta_offset` | 8 | `u64` (LE) | Meta Block 起始文件偏移 |
| 32 | `meta_size` | 4 | `u32` (LE) | Meta Block 字节长度（含 `meta_crc32`） |
| 36 | `version` | 4 | `u32` (LE) | 格式版本号，当前固定为 `1` |
| 40 | `magic` | 8 | `u64` (LE) | 固定魔数 `0x4C53_4D52_4146_5431`（ASCII `"LSMRAFT1"`） |
| 48 | `footer_crc32` | 4 | `u32` (LE) | CRC32 校验和，覆盖偏移 `0..48` 共 48 字节 |

**字节数验算**：`8 + 4 + 8 + 4 + 8 + 4 + 4 + 8 + 4 = 52` 字节。

### 4.4 `MANIFEST` 与 `CURRENT` 原子落盘协议

- `CURRENT`：纯 UTF-8 文本文件，内容为当前生效的清单文件名（如 `"MANIFEST-000001\n"`），尾部可选附带 CRC32 校验行（`CURRENT` 写入同样走 `CURRENT.tmp` → `sync_data` → `rename` → `sync_dir`）。
- `MANIFEST-{seq:06}`：采用与 WAL 完全相同的 `[crc32: u32 | len: u32 | record_type: u8 | payload]` 帧格式，`record_type` 范围为 `0x10..=0x1F`：
  - `0x10 = AddL0 { sst_ids: Vec<u64>, min_wal_id: u64, max_ts: u64, applied_index: u64, applied_term: u64, gc_floor: u64 }`（**单次 Flush 产出的全部 L0 SST 一次性原子提交**，仅在整张 Immutable MemTable Flush 完毕后推进 `min_wal_id`，严防部分落盘丢数据）
  - `0x11 = Compaction { target_level: u8, input_sst_ids: Vec<u64>, output_sst_ids: Vec<u64> }`（包含 L0→L1 或 Lk→Lk+1；`input_sst_ids` 从对应源层移除，`output_sst_ids` 加入 `target_level`）
  - `0x12 = NewMemtable { new_wal_id: u64 }`（Active MemTable 冻结并切换新 WAL）
  - `0x13 = InstallSnapshot { snapshot_index: u64, snapshot_term: u64, gc_floor: u64, levels: Vec<Vec<u64>>, new_wal_id: u64 }`（原子替换整棵 LSM 版本视图、GC 下界与 Raft 应用水位；**`No-op` 与被 Abort 事务仅推进 `applied_index` 时统一使用 `op_count = 0` 的 `LsmWriteBatch` 落盘，无需频繁追加 MANIFEST**）
- **SSTable 编号与元数据约定**：
  - `sst_id` 全局单调递增；启动恢复时 `next_sst_id` 必须取 **`MANIFEST` 历史中曾出现过的最大 `sst_id`（含已删除的 `input_sst_ids` 与被替换的旧快照 SST）+ 1**，绝不仅取当前存活 SST 最大值，防止新文件复用旧 ID。
  - 每份 SSTable 的键范围（`first_user_key`, `last_user_key`）、时间戳范围（`min_ts`, `max_ts`）均自描述于文件自身的 Meta Block 中，无需在 MANIFEST 重复存储。
- **SSTable 文件引用计数与延迟删除（Snapshot Pin）**：当 Leader 正在分块导出快照时，对快照包含的全部 `sst_id` 持有 `pin_count`；Compaction 提交 `MANIFEST` 后，若某个被淘汰旧 `sst_id` 仍被快照或活跃 `LsmReadView` 持有，则延迟到引用归零后再执行 `remove()` + `sync_dir()`。
- **严格 4 步原子落盘顺序**：
  1. 写入新文件到临时名（如 `sst_000042.sst.tmp`）→ `sync_data()`；
  2. `rename("sst_000042.sst.tmp", "sst_000042.sst")` → `sync_dir()`；
  3. 追加 `MANIFEST` 记录 → `sync_data()`；
  4. **仅在步骤 3 完成后**（且无 `pin` 引用），才可 `remove()` 已被替代的旧 SST 或已涵盖的旧 WAL → `sync_dir()`。
- **`raft_wal` 轮转与快照压缩契约**：
  - 当 Raft 日志已应用条目超过 `snapshot_threshold_entries`（【默认工程裁决】真实运行 `10_000` 条，仿真可配 `30~100` 条）时触发快照；
  - 截断或删除旧 `raft_wal_*.log` 段之前，**必须先在新段 `raft_wal_{new_seq:06}.log` 中原子写入最新 `RaftHardState`（含 `current_term`、`voted_for`、`commit_index`）+ `RaftTruncate(CompactPrefixTo)` 并完成 `sync_data()` + `sync_dir()`**，严防删旧段导致投票状态丢失违背 Election Safety。
- **启动恢复精确流程**：
  1. 读取 `CURRENT`（若不存在则视为全新空库，初始化 `MANIFEST-000001` 与 `CURRENT`）；
  2. 重放 `MANIFEST` 重建各层 `sst_id` 列表、历史最大 `next_sst_id`、`min_wal_id`、`gc_floor` 与 `(applied_index, applied_term)`；
  3. 扫描 `list_dir()`：**删除**所有 `.tmp` 孤儿文件及未被 `MANIFEST` 引用的 `.sst` 文件（回收中断残余），再 `sync_dir()`；
  4. 按 `wal_id` 升序重放所有 `wal_id >= min_wal_id` 的 `wal_*.log`（恢复业务 KV、客户端幂等记录、`max_ts`、`gc_floor` 与 `(applied_index, applied_term)`）；
  5. 若目录中存在 `raft_wal_*.log`，重放恢复 Raft 的 `HardState` 与日志数组（若启动前存在已提交 `applied_index` 大于当前快照起点，仅重放 `log_index > applied_index` 的已提交条目）。

---

## 5. LSM 存储引擎核心规范

### 5.1 MemTable（确定性 SkipList）
- **结构**：手写确定性 SkipList（单写者语义，零 `unsafe`），`max_height = 12`，层高晋升概率 `p = 0.25`（使用注入的 `DeterministicRng`，每次 `gen_range(0..4) == 0` 则升层）。
- **阈值配置（`LsmOptions`）**：
  - `memtable_size_bytes`：真实运行默认 `4 MiB`；DST 仿真配置 `4 KiB ~ 64 KiB`。
  - `max_immutable_memtables`：默认 `4`。达到上限且尚未 Flush 完成时，写入返回 `Err(KvError::WriteStall)` 触发上层背压（**禁止**静默丢写或无界增长 OOM）。
  - `target_block_size_bytes`：默认 `4096`（仿真可配 `256 ~ 1024`）。
  - `target_sst_size_bytes`：默认 `4 MiB`（仿真可配 `4 KiB ~ 16 KiB`）。
  - `l0_compaction_trigger`：默认 `4`。
  - `level_count`：默认 `4`（`L0, L1, L2, L3`）。
  - `l1_base_bytes`：默认 `16 MiB`（仿真可配 `16 KiB`），每升一层容量乘以 `10x`（`level_multiplier = 10`）。
  - `block_cache_bytes`：默认 `16 MiB`（仿真可配 `8 KiB ~ 64 KiB`）。

### 5.2 并发读写分离与 `LsmReadView`
- `LsmCore` 内部**不包含任何 `Mutex` / `RwLock`**。
- 提供 `snapshot_view(&self) -> LsmReadView` 方法：以廉价 `Arc` 引用计数克隆当前的 Active MemTable 快照、Immutable MemTables 列表、L0–L3 SSTable 元数据列表及 `BlockCache` 句柄。
- **使用方式**：
  - 在 `crates/sim` 中：单线程直接持有 `LsmCore`，零锁确定性调用。
  - 在 `crates/runtime` 中：写线程短暂持锁更新 MemTable 并发布新 `LsmReadView`；读线程在锁外持有旧/新 `LsmReadView` 并发执行磁盘 I/O 与 Bloom Filter/Cache 查找。

### 5.3 `MergeIterator` 规范
- **子迭代器构成（按优先级）**：
  1. Active MemTable 迭代器（新）
  2. Immutable MemTables 迭代器（按冻结时间从新到旧）
  3. L0 SSTables 迭代器（按 `sst_id` 从大到小，即从新到旧）
  4. L1..L3 每层一个 `ConcatIterator`（同层 SSTable 键范围严格不相交且升序排列）
- **去重与可见性规则（给定 `read_ts`）**：
  1. 用最小堆（`BinaryHeap<Reverse<HeapItem>>`）按 `InternalKeyComparator` 吐出条目，平局时以子迭代器编号（优先级）破平局。
  2. 跳过所有 `entry.ts > read_ts` 的不可见未来版本。
  3. 对每个 `user_key`，仅向调用方产出 `<= read_ts` 的**最新一条**：
     - 若最新条目为 `Put`，产出 `(user_key, value)`；
     - 若最新条目为 `Delete`（Tombstone），隐藏该 `user_key` 并继续跳过其所有更老版本。
- **Range Scan 边界**：`scan(start, end, read_ts)` 语义为半开区间 `[start, end)`（`Bound` 可选支持）。点查 `get(key, read_ts)` 复用相同可见性逻辑，并依次经由 **MemTable → Immutable → L0（Bloom Filter 过滤）→ L1..Ln（按 `first_user_key..=last_user_key` 二分 SST 范围 + Bloom Filter 过滤 + Data Block `IndexBlock` 用完整 `InternalKey(user_key, read_ts, Delete)` 二分定位）** 短路返回。
- **Raw 版本扫描接口（仅供 MVCC 冲突检测使用）**：`scan_raw_max_ts(start, end)` / `get_latest_internal_key(key)`，直接读取包含 Tombstone 在内的最新 `InternalKey`（不经过会隐藏 `Delete` 的用户层 `MergeIterator`），确保**删除操作引起的写写/幻读冲突绝不被漏检**。

### 5.4 可步进 Leveled Compaction（与 Flush）
为支持仿真器在 Flush / Compaction 执行中途精确注入新写入、网络消息与断电，后台任务采用显式步进状态机：

```rust
pub enum CompactionProgress {
    /// 仍有未合并完的条目，驱动器可插入其他事件后继续步进
    InProgress,
    /// 已生成全部新 SSTable 并完成 MANIFEST 原子提交与旧文件清理
    Done { input_ssts: usize, output_ssts: usize },
}

impl LsmCore {
    /// 检查是否有待 Flush 的 Immutable MemTable，若有则返回任务句柄
    pub fn plan_flush(&self) -> Option<FlushTask>;
    /// 按预算步进一次 Flush（如最多编码 budget_entries 条记录）
    pub fn step_flush(&mut self, task: &mut FlushTask, budget_entries: usize) -> Result<CompactionProgress>;

    /// 根据 L0 数量与 L1..L(n-2) 字节水位挑选 Compaction 任务
    pub fn plan_compaction(&self) -> Option<CompactionTask>;
    /// 按预算步进一次 Compaction
    pub fn step_compaction(&mut self, task: &mut CompactionTask, budget_entries: usize) -> Result<CompactionProgress>;
}
```

- **【默认工程裁决】Compaction 挑选策略**：
  1. 优先检查 `L0.len() >= l0_compaction_trigger` → 选择**全部 L0** SSTable 与 L1 中键范围重叠的 SSTable 合并输出至 L1；
  2. 否则计算各层得分 `score = level_bytes / target_bytes`，选择得分 `>= 1.0` 且最高的层 `Lk`（`k >= 1`），挑出该层中 **key 范围最小或轮转（round-robin）** 的 1 个 SSTable 与 `Lk+1` 中键范围重叠的 SSTable 合并输出至 `Lk+1`；
  3. 输出按 `target_sst_size_bytes` 切分为有序、不相交的 SSTable 集合；**硬约束：Flush 与 Compaction 的切分边界只允许落在 `user_key` 变化处（严禁将同一个 `user_key` 的多版本链拆到两份相邻 SSTable 中！）**——若某单一 `user_key` 历史版本链本身超过 `target_sst_size_bytes`，允许该 SST 自然超长以保持同层 `user_key` 区间严格不相交。

### 5.5 MVCC GC 与 Tombstone 安全不变量
Compaction 合并输入记录时，设有效 GC 水位为：
- **单机模式**：`gc_watermark = watermark_tracker.watermark()`（当前最老活跃读事务的 `read_ts`；若无活跃读事务，则取 `current_max_committed_ts`）。
- **分布式 Raft 模式**：`gc_watermark = min(watermark_tracker.watermark(), replicated_gc_floor)`（其中 `replicated_gc_floor` 由 Leader 显式提议并经 Raft 复制的 **`AdvanceGcFloor(ts)`** 日志单调推进，且随快照持久化。默认策略：当某节点或 Leader 发现 `applied_index` 前进超过 `gc_window`（如 `1000` 条，仿真可配 `20~50` 条）时，提议 `AdvanceGcFloor(applied_index - gc_window)`）。**各副本绝不允许跳过 `replicated_gc_floor` 擅自提前 GC！**

对同一 `user_key` 的所有输入版本（按 `ts` 降序排列）：
1. **`ts > gc_watermark` 的版本**：**全部无条件保留**（可能被活跃并发事务看见，或在 Raft 冲突窗口内）。
2. **`ts <= gc_watermark` 的版本**：仅保留其中**最新的一条**（其余更老版本安全丢弃）。
3. **Tombstone 回收条件（极重要）**：上述 `<= gc_watermark` 的最新一条若为 `Delete`，**仅当同时满足**：
   - 本次 Compaction 目标层 `target_level` 之下所有层（`target_level + 1 .. level_count`）中**不存在任何与该 `user_key` 键范围重叠的 SSTable**；
   - 否则**必须保留该 Tombstone**，严防底层旧值复活。

### 5.6 Block Cache（确定性 LRU）
- 缓存键：`(sst_id: u64, block_offset: u64)`；缓存值：`Bytes`（已通过 CRC 校验的原始 Data Block 字节）。
- 淘汰策略：LRU（采用固定容量字节预算 `block_cache_bytes`）。
- **确定性实现约束**：内部映射必须使用 `BTreeMap` 或带固定常量种子的哈希表 + 索引式双向链表（严禁 `std::collections::HashMap` 与 `unsafe` 裸指针链表）。

---

## 6. MVCC 与事务规范

### 6.1 公共 API

```rust
pub enum IsolationLevel {
    /// 快照隔离：仅做 First-Committer-Wins 写写冲突检测（默认）
    SnapshotIsolation,
    /// 可串行化快照隔离：额外检测读写/幻读冲突
    SerializableSnapshot,
}

pub enum TxnOutcome {
    Committed { commit_ts: u64 },
    Aborted(AbortReason),
}

pub enum AbortReason {
    WriteWriteConflict { key: Bytes },
    ReadWriteConflict { key: Bytes },
    RangeConflict { start: Bytes, end: Bytes },
    StaleReadTimestamp { read_ts: u64, gc_floor: u64 },
    InvalidRequest,
}
```

- **单机核心 API**：
  - `get(&self, key: &[u8], read_ts: u64) -> Result<Option<Bytes>>`
  - `scan(&self, start: &[u8], end: &[u8], read_ts: u64) -> Result<Vec<(Bytes, Bytes)>>`
  - `begin_ro_txn(&mut self) -> ReadOnlyTxn`（注册 `read_ts` 到 `WatermarkTracker`，`drop`/finish 时释放）
  - `begin_rw_txn(&mut self, isolation: IsolationLevel) -> ReadWriteTxn`（提供 `get`、`scan`、`put`、`delete`、`commit`、`abort`；事务自身写缓冲 `write_set` 使用 `BTreeMap<Bytes, WriteOp>` 实现 Read-Your-Own-Writes）

### 6.2 `WatermarkTracker`
- 使用 `BTreeMap<u64, usize>` 记录活跃读/写事务的 `read_ts` 引用计数。
- `acquire(ts)` 计数加 1；`release(ts)` 计数减 1（归 0 时移除键）。
- `watermark()` 返回 `active.keys().next().copied().unwrap_or(self.safe_read_ts)`（确保没有活跃事务时可安全回收至当前已提交最大值）。

### 6.3 冲突检测规则（SI 与 SSI）
事务读快照 `read_ts` 必须小于提交时间戳 `commit_ts`。单机校验和 Raft 追加日志前的校验会拒绝不满足该条件的请求，返回 `Err(KvError::InvalidArgument)`。单笔事务的 Raft 日志负载和包含幂等记录的 LSM 提交负载均须满足 64 MiB 的单帧上限。如果旧版已经提交了读时间戳无效、写键过长、写入保留前缀或提交负载超限的日志，副本在应用该日志时记录 `TxnOutcome::Aborted(AbortReason::InvalidRequest)`，跳过业务写入并推进应用索引。幂等结果中的中止原因新增标签 `5`，原标签 `1` 至 `4` 的编码不变。解码及存储错误仍会中断应用。
- **底层检测原语**：冲突检测**必须**使用 §5.3 的 Raw 版本查询（包含 `Delete` Tombstone 在内的最新 `InternalKey.ts`），**严禁**误用过滤 Tombstone 的用户层 `MergeIterator`。
- **全局 GC 下界校验（Raft 模式强制）**：若 `read_ts < replicated_gc_floor`（已由 Raft 复制并经 `MANIFEST` / 快照持久化的全局下界），状态机**直接确定性地返回 `TxnOutcome::Aborted(AbortReason::StaleReadTimestamp { read_ts, gc_floor })`**，绝不依赖各节点本地易变的 `watermark_tracker`！所有副本由此 100% 达成相同的 Commit/Abort 裁决。
1. **写写冲突（SI 与 SSI 均必查）**：对 `write_set` 中的每个 `key`，检查其在 `(read_ts, commit_ts]` 之间是否已存在任何已提交版本（含 `Put` 和 `Delete`）。若存在 → `AbortReason::WriteWriteConflict`。
   - **【默认工程裁决】**：由于 §5.5 强制保留 `ts > gc_watermark` 的全部版本与 Tombstone（且 Raft 模式下 `gc_watermark <= replicated_gc_floor`），对任何通过 `read_ts >= replicated_gc_floor` 校验的事务，`LsmCore` 的 Raw 最新版本 `InternalKey.ts` 即可提供 100% 完整的冲突证据（无需担心重启丢失内存窗口）。单机模式同样由 `watermark_tracker` 保障活跃事务期间历史版本不被裁剪。
2. **读写 / 范围冲突（仅 SSI 启用）**：
   - 点查冲突：对 `read_set_keys` 中的每个 `key`，若在 `(read_ts, commit_ts]` 间被修改（含 Tombstone） → `AbortReason::ReadWriteConflict`。
   - 范围冲突：对 `read_set_ranges` 中的每个 `[start, end)`，扫描 Raw 版本（含 Tombstone），若存在任何已提交写键落入 `[start, end)` 且其 `ts` 处于 `(read_ts, commit_ts]` → `AbortReason::RangeConflict`。

### 6.4 单机与分布式集成边界
- **单机模式（Phase 3）**：`Oracle` 分配严格递增 `commit_ts`，本地完成冲突检测 → 写 `LsmWriteBatch` 到 `lsm_wal` + `sync_data` → 写入 Active MemTable。
- **分布式 Raft 模式（Phase 4）**：
  - **获取 `read_ts`**：分布式 `ReadWriteTxn` / `ReadOnlyTxn` 开始时，通过 Leader **`ReadIndex`** 获取线性一致的 `read_ts`（保证读到此前全部已提交事务）。
  - `TxnCommit { client_id, seq_id, read_ts, read_set_keys, read_set_ranges, write_set, isolation }` 序列化后作为 Raft 日志条目 `propose` 给 Leader。
  - **禁止**在 Raft 外的本地提前分配 `commit_ts` 并写入 LSM。
  - 所有副本在 `apply(log_index, entry)` 时，以 **`commit_ts = log_index`** 确定性执行冲突校验（含上述 `replicated_gc_floor` 校验），再通过带 `raft_meta: Some((log_index, entry.term, replicated_gc_floor))` 的 `LsmWriteBatch` 落盘（被 Abort 或 `No-op` 条目以 `op_count = 0` 的 `LsmWriteBatch` 原子推进 `applied_index`）。
  - **`WriteStall` 背压规则**：若 `apply()` 时 `LsmCore` 返回 `Err(KvError::WriteStall)`，驱动器**严禁**跳过该日志条目或调用 `advance()` 推进 `applied_index`；必须暂停 `apply` 循环并优先步进 `Flush`（完成后原地重试该条目的 `apply`）。
  - **持久化幂等防重（【默认工程裁决】）**：同一 `client_id` 采用单在途串行请求协议（`seq_id` 单调递增），幂等记录随 `LsmWriteBatch` 同步写入系统保留键空间（内部键前缀 `\x00__client_dedup/`，对用户 `Get/Scan` 不可见，或单独纳入 Snapshot 元数据段），从而天然随 Flush/Compaction 与 `InstallSnapshot` 跨重启、跨副本保持完全一致。若收到 `seq_id == last_seq` 则直接返回已记录的 `TxnOutcome` 不重复写入；若 `seq_id < last_seq` 则确定性忽略/返回 `InvalidArgument`。

---

## 7. Raft 共识层规范（Phase 4）

### 7.1 Sans-I/O 核心接口（`crates/core/src/raft/node.rs`）

```rust
pub type NodeId = u64; // 从 1 开始编号，0 保留为 None

pub struct Ready {
    /// 必须先于 send_messages 持久化到 raft_wal 的硬状态变更
    pub hard_state: Option<HardState>,
    /// 必须先于 send_messages 持久化到 raft_wal 的新增日志条目
    pub entries: Vec<RaftEntry>,
    /// 若收到更高 index 的合法快照，需原子安装的快照元数据与数据块
    pub snapshot: Option<SnapshotData>,
    /// 已被多数派提交、可按序 apply 到 KvNode 状态机的条目
    pub committed_entries: Vec<RaftEntry>,
    /// 需通过网络层发出的 RPC 消息（含 AppendEntries / Vote / PreVote / InstallSnapshot / Heartbeat）
    pub messages: Vec<RaftMessage>,
    /// 已满足 Quorum 确认、可响应线性一致读的 ReadIndex 列表
    pub read_states: Vec<ReadState>,
}

impl RaftNode {
    pub fn tick(&mut self);
    pub fn step(&mut self, msg: RaftMessage) -> Result<()>;
    pub fn propose(&mut self, cmd: RaftCommand) -> Result<()>;
    pub fn read_index(&mut self, ctx: ReadCtx) -> Result<()>;
    pub fn has_ready(&self) -> bool;
    pub fn ready(&mut self) -> Ready;
    /// 驱动器在完成 HardState/Entries 持久化与 committed_entries 应用后调用，推进内部游标
    pub fn advance(&mut self, ack: ReadyAck);
}
```

**铁律顺序（违者破坏安全性）**：驱动器处理 `Ready` 时，**必须先持久化 `hard_state` 和 `entries` 并 `sync_data` 完成后，才能发送涉及投票/追加响应的 `messages`**（若持久化返回 `Err(KvError::Io)`，**严禁**发送对应 `messages` 或调用 `advance()`，须立即轮转 `raft_wal` 或触发崩溃重启）。全部持久化成功后再发送 `messages`、按序应用 `committed_entries`（遇 `WriteStall` 暂停并先 Flush），最后调用 `advance`。

### 7.2 协议特性与默认参数
- `tick_interval`：`10 ms`（由驱动器每 `10 ms` 调用一次 `tick()`）
- `heartbeat_interval`：`3 ticks`（`30 ms`）
- `election_timeout`：`[10, 20) ticks`（`[100 ms, 200 ms)`，由 `DeterministicRng` 随机化）
- **Pre-Vote（必须）**：Follower 超时后先广播 `PreVoteRequest`（不自增 `current_term`、不修改 `voted_for`），仅当获得多数派预投票认可后才真正发起正式选举，防止被分区孤立节点反复推高全集群 `term`。
- **CheckQuorum（必须）**：
  - Leader 每个选举周期检查是否收到多数派 Follower 的活跃响应；若失去多数派联系，立即主动退位为 Follower。
  - **Follower 租约拒票规则（必须）**：Follower 在最近 `election_timeout` 内若收到来自合法 Leader 的心跳/`AppendEntries`，必须拒绝非强制的 `PreVoteRequest` 与正式 `VoteRequest`（防止孤立节点反复踢掉健康 Leader）。
- **Leader 当选首条 No-op（必须）**：新 Leader 当选瞬间立即追加一条 `(term = current_term, entry_type = Noop)` 日志；在该 No-op 提交（`commit_index` 覆盖当前 `term`）之前，**挂起所有 `ReadIndex` 请求**（严格遵守 Raft 论文 §5.4.2）。
- **快速日志回退（必须）**：`AppendEntriesResponse { success: false }` 必须携带 `conflict_term: u64` 与 `conflict_index: u64`，让 Leader 按任期快速回退 `next_index`，避免长滞后副本逐条回退。
- **`ReadIndex` 线性一致读（必须）**：记录 `read_idx = max(commit_index, current_term_noop_index)` → 广播带唯一 `ctx` 的心跳 → 收到多数派承认响应后输出 `ReadState { index: read_idx, ctx }` → 驱动器等到 `applied_index >= read_idx` 后从 `LsmReadView(read_ts = read_idx)` 执行快照读。
- **分块 `InstallSnapshot`（必须）**：
  - **打包格式**：`SnapshotMeta { snapshot_index: u64, snapshot_term: u64, gc_floor: u64, levels: Vec<Vec<SnapshotFileRef>>, client_dedup_snapshot: Vec<ClientDedupEntry> }` + 每份 SSTable 文件的原始字节块流（默认块大小 `64 KiB`，仿真可配 `4 KiB`），每块及整份文件均附带 CRC32 校验；Leader 导出期间对涉及的 `sst_id` 持有 **Snapshot Pin**，阻止并发 Compaction 删除。
  - **Follower 原子安装**：收到 `snapshot_index <= commit_index` 的旧快照直接忽略；接收合法新快照时，**必须为每份 SST 重新分配本地单调递增的新 `sst_id`**（严禁沿用 Leader 的 `sst_id` 覆写本地活跃文件！），全部写入 `sst_{local_id:06}.sst.tmp` 并 `sync_data` + `rename` + `sync_dir`（单层目录）且校验通过后，再通过 `Ready.snapshot` 追加单条 `MANIFEST::InstallSnapshot` 原子切换，随后新写 `raft_wal` 段保存 `HardState` 与 `CompactPrefixTo` 再回收旧段。

### 7.3 必须持续断言的 4 条 Raft 安全不变量
在 `crates/sim/src/invariants.rs` 中，每推进一次事件或 `tick`，全局校验器都会扫描所有节点内存与持久化日志：
1. **Election Safety**：同一 `term` 内，全集群至多存在 1 个 Leader。
2. **Leader Append-Only**：Leader 绝不覆盖或删除其日志中已有索引处的条目。
3. **Log Matching**：若任意两个节点在索引 `i` 处的日志条目具有相同的 `term`，则它们在 `[1..=i]` 上的所有索引与内容必须完全逐字节相同。
4. **State Machine Safety**：若任意节点已将索引 `i` 处的日志应用到状态机，则绝不存在任何其他节点在索引 `i` 处应用了不同条目（比对 `(index, term, cmd_hash, outcome)`）。

---

## 8. 确定性仿真测试（DST）与线性一致性校验规范

### 8.1 单线程离散事件引擎（`crates/sim/src/scheduler.rs`）
- 事件优先队列：`BinaryHeap<Reverse<SimEvent>>`。
- **全序排序键**：`(deliver_at_ms: u64, seq: u64)`，其中 `seq` 为调度器单调递增 `u64` 计数器。**严禁**出现无 `seq` 破平局的排序键。
- 所有组件（`SimClock`、`SimRng`、`SimFs`、`SimNet`、`KvNode`、客户端 Workload 生成器）运行于**同一 OS 线程**，零 `Mutex`、零真实壁钟、零网络 Socket。
- **事件类型**：`Tick { node }`、`NetDeliver { msg }`、`DiskFlushComplete`、`CompactionStep { node }`、`ClientOp`、`InjectCrash { node }`、`InjectRestart { node }`、`InjectPartition`、`HealPartition`、`InjectPause { node }`、`ResumePause { node }`。

### 8.2 故障注入矩阵与 Chaos Profiles

| 故障维度 | 具体故障类型 | Light | Medium（默认 CI） | Brutal（夜间/压测） |
| :--- | :--- | :---: | :---: | :---: |
| **`SimFs` 磁盘** | 单次 I/O 延迟（ms） | `1..5` | `1..15` | `0..40` |
| | 掉电丢弃全部未 `sync_data` 脏页 | 启用 | 启用 | 启用 |
| | 未 `sync_data` 尾部 Torn Write | 启用（10% 触发） | 启用（40% 触发） | 启用（70% 触发） |
| | 未 `sync_dir` 目录项回滚 | 启用（10% 触发） | 启用（40% 触发） | 启用（70% 触发） |
| | 随机 `EIO` 写入/读取错误 | 0% | 0.5% | 2% |
| | 历史已落盘数据静默 BitFlip | 仅专项损坏测试 | 仅专项损坏测试 | 仅专项损坏测试（验证必须返回 `Corruption` 而非静默读错） |
| **`SimNet` 网络** | 消息延迟（ms） | `2..10` | `2..30` | `1..120` |
| | 随机丢包率 | 1% | 5% | 15% |
| | 乱序 / 重复包率 | 1% | 5% | 15% |
| | 对称/非对称网络分区 | 低频短分区 | 中频（持续 `200..800 ms`） | 高频单向黑洞 + 脑裂切换 |
| **`SimCluster` 节点** | `kill -9` 崩溃 + 延迟重启 | 每轮 1–2 次 | 每轮 3–6 次 | 高频连续崩溃重启 |
| | 进程假死（Pause，暂停 Tick/收发） | 0 | `100..500 ms` | `200..1500 ms` |

> **重要区分**：掉电、Torn Write、未 `sync_dir` 回滚、网络分区、丢包与宕机属于**可恢复故障**，系统必须保持**零数据丢失（已确认提交）与零一致性违背**；而针对历史已 `sync` 字节的静默 BitFlip 属于**介质腐败故障**，系统必须**精准检测到 CRC 校验失败并返回 `KvError::Corruption`**，绝不静默返回错误 Value。

### 8.3 双校验器
1. **单机 Shadow Model Oracle（Phase 1–3）**：在仿真器外部同步维护一个极简内存参考模型 `BTreeMap<Bytes, Vec<(u64, ValueKind, Bytes)>>`，每当一次 `Put`/`Delete`/`TxnCommit` 返回成功即同步更新参考模型；随机穿插 `Get`、`Scan`、快照事务、掉电重启与 Compaction，逐条比对返回值与参考模型是否完全一致。
2. **分布式线性一致性与事务校验器（Phase 4）**：
   - **单键线性一致性（Porcupine 风格 Key 独立性分解）**：记录每个客户端操作的 `(client_id, key, op_kind, invoke_time_ms, return_time_ms, outcome)`，其中 `outcome` 严格区分为三态：**`Ok`**（明确成功）、**`DefiniteFail`**（明确未提交，如 `TxnAborted` / `StaleReadTimestamp`）、**`Unknown`**（分区/宕机/超时导致结果未知——校验器将未知写操作的有效区间延展至 `+∞`，允许其在线性化排序中生效或不生效，严防误报或漏报）。
   - **多键 MVCC 事务（SI / SSI）白盒校验**：由于 Porcupine 按 Key 分解仅适用于单键操作，多键事务由仿真器直接基于记录的 `(read_ts, commit_ts, read_set, write_set, outcome)` 全局依赖图校验：**无脏读、无丢失更新（SI）、SSI 下读写冲突环/Write Skew 零漏拦**，并辅以银行转账守恒与经典 Write Skew 专项测试。

### 8.4 复现与诊断协议
- 统一环境变量/参数入口：`DST_SEED=<u64>`（CLI 入口支持 `--seed <u64>`）。
- 单次随机测试失败时，Harness 必须立即打印结构化诊断块：
  ```text
  === DST FAILURE ===
  seed:        982341
  profile:     Medium
  scenario:    raft_chaos_with_disk_crash
  invariant:   StateMachineSafety (node 2 applied_index 47 mismatch)
  reproduce:   DST_SEED=982341 cargo test -p lsm-raft-sim --test dst_raft_chaos
  last_events: (最近 200 条事件 RingBuffer 摘要，含时间/seq/节点/动作)
  ```
- **【默认工程裁决】**：默认 CI 回归每个 DST 套件跑 `100` 个固定递增/随机派生种子（确保秒级至十秒级完成）；阶段验收压力测试跑 `500–1000` 个种子。

---

## 9. 工程标准、Benchmark 规范与分阶段验收标准

### 9.1 统一错误类型（`crates/core/src/error.rs`）

```rust
#[derive(Debug, thiserror::Error)]
pub enum KvError {
    #[error("I/O error: {0}")]
    Io(String),
    #[error("data corruption: {0}")]
    Corruption(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("file already exists: {0}")]
    AlreadyExists(String),
    #[error("file not found: {0}")]
    NotFound(String),
    #[error("write stall: immutable memtable queue full")]
    WriteStall,
    #[error("transaction aborted: {0:?}")]
    TxnAborted(AbortReason),
    #[error("not leader; hint={hint:?}")]
    NotLeader { hint: Option<NodeId> },
}
```

> 约定：`crates/core` 对外公共函数返回 `Result<T, KvError>`，**禁止**对可预期的磁盘损坏、越界读取或 `EIO` 使用 `.unwrap()` / `.expect()` 直接 panic。

### 9.2 Benchmark 对比规范（`crates/runtime/benches/engine_bench.rs`）
- **数据集**：`1,000,000` 条记录（Key `16 B`，Value `100 B`，原始逻辑数据 ≈ `116 MB`；另可选跑 1 个 `4 KB` 大 Value 辅助组）。
- **测试项（5 项）**：
  1. `seq_write`：顺序插入 100 万条；
  2. `rand_write`：固定种子打乱顺序随机写 100 万条；
  3. `point_get_hit`：随机命中读 10 万次；
  4. `point_get_miss`：随机未命中读 10 万次（重点展示 Bloom Filter 收益）；
  5. `range_scan_100`：随机起点顺序扫描 100 条 × 1 万次。
- **必报指标**：吞吐（QPS / ops/s）、延迟（`p50`、`p99`）、写放大比（`WAF = 实际磁盘写入字节 / 用户逻辑写入字节`）、空间放大比（`SAF = 稳定态磁盘目录总字节 / 有效数据逻辑字节`）。
- **对比基线**：同机器、同 fsync 策略下对比 `rocksdb`（optional feature `bench-rocksdb`）与 `rusqlite`（WAL 模式）。

### 9.3 分阶段里程碑与可执行验收标准

| 阶段 | 周期参考 | 核心交付内容 | 自动化验收标准与门槛 |
| :--- | :---: | :--- | :--- |
| **Phase 1**：单机基础 LSM | 第 1–2 周 | Workspace 骨架 + `env` Trait + `clippy.toml` + `SimFs`（基础版）+ `SkipList` + `SSTable`（4KB Block/前缀压缩/Bloom/Footer）+ `MergeIterator` | 1. `cargo clippy --all-targets` 零确定性违规；<br>2. 通过 `Put/Get/Delete/Scan` 单元与编码边界测试（含前缀键 `"a"`/`"ab"`、超大 KV、空 Value、CRC 损坏检测）；<br>3. 通过 `100 万` Key 随机读写与 Shadow Oracle 校验零差异。 |
| **Phase 2**：WAL + Compaction + Cache | 第 3 周 | `wal`（CRC32 + Torn Write 恢复）+ `MANIFEST`/`CURRENT` 原子提交 + 可步进 Leveled Compaction + LRU Block Cache + `SimFs` 完整掉电/Torn Write/`sync_dir` 注入 | 1. 注入掉电、部分写与未 `sync_dir` 回滚，跑 `200` 轮单机崩溃恢复 DST 零已确认数据丢失；<br>2. 静默 BitFlip 注入测试 100% 返回 `KvError::Corruption`；<br>3. 写入 10 万 Key 后全量删除并触发 Compaction，磁盘目录体积回落至初始活跃数据的 `< 15%`（验证 Tombstone 与空间回收生效）。 |
| **Phase 3**：MVCC + 全量单机 DST | 第 4–5 周 | `Oracle` + `WatermarkTracker` + SI/SSI 事务冲突检测 + GC 水位保护 + 完善 DST 诊断输出与 `--seed` 复现 | 1. 通过 SI 快照读与写写冲突测试、SSI 经典 Write Skew 异常拦截测试；<br>2. 活跃长读事务期间触发多轮 Compaction，验证长读视图数据零丢失且事务关闭后旧版本被回收；<br>3. 连续跑 `500` 轮混沌单机 DST（`Medium` Profile）零不一致，且任意指定 `--seed` 重跑结果逐比特相同。 |
| **Phase 4**：Raft 共识 + 联合 DST + Benchmark | 第 6–8 周 | `RaftNode`（Pre-Vote/CheckQuorum/No-op/快速回退/ReadIndex/分块 `InstallSnapshot`）+ `KvNode` + `SimNet`/`SimCluster` + 线性一致性校验器 + `runtime` CLI/TCP + Benchmark & README | 1. 3–5 节点集群在 `Medium` Profile（网络分区、丢包、乱序、节点宕机重启、Compaction 与写盘掉电并发）下跑满 `500` 轮零 Raft 4 大不变量违背、零线性一致性违背；<br>2. 输出真实 1M Key Benchmark 对比表（含 QPS、p50/p99、WAF、SAF）与 `docs/design.md` 权衡总结；<br>3. 提供一条 `--seed` 极端故障复现演示命令（可供录制终端 GIF）。 |

### 9.4 显式留给实现者的自由度（Left to the Builder）
以下细节在不违反上述协议与确定性约束的前提下，由实现者自行选用最简洁可靠的方案：
1. `crates/core` 内部子模块的文件拆分粒度与私有辅助函数命名。
2. 确定性 SkipList 的节点存储方式（`Vec` 索引式 Arena 或纯安全 `Option<Box<Node>>` / `Rc` 变体，前提是不使用 `unsafe`）。
3. `BlockCache` 内部精确采用 `BTreeMap` 还是固定种子哈希表 + 索引式双向链表。
4. `crates/runtime` TCP RPC 的简单帧头包装细节、CLI 子命令参数美化及 `tracing` 日志字段命名。
5. `SimCluster` 终端失败轨迹输出格式（只需确保完整包含 `seed`、`profile`、违背的不变量名与最后 `>= 200` 条事件摘要）。
6. Benchmark 脚本组织形式与图表/Markdown 输出排版。
