# Bifrost (`valkey-bifrost`) 架构与工程开发规范

> **文档定位**：本规范为 **Bifrost** 项目的权威架构与实现蓝图，面向人类工程师与 AI Coding Agent 直接驱动开发。所有模块命名、目录结构、命令协议、数据编码与并发安全约束均以本文档为准。

---

## 1. 项目概览与核心目标

### 1.1 项目定位
**Bifrost**（动态库 `libbifrost.so`）是一个基于 **Valkey 9.1.x**（BSD-3-Clause）的无侵入式 `ValkeyModule` 插件。它通过绕过 Valkey 原生 Keyspace 哈希表并关闭 RDB/AOF，将 Valkey 转化为一个**无状态、多线程、存算分离的混合计算引擎**，底层对接分布式强一致 KV 存储（TiKV），上层承载全文检索（Search）、无冲突复制数据类型（CRDT）与持久化 KV 原语。

### 1.2 核心设计原则
1. **100% 生态兼容**：完全复用 Valkey 9.1.x 的 RESP2/RESP3 协议、增强型多线程网络 I/O（`io-threads`）、TLS/ACL 安全体系及 Cluster 16384 Slot 路由。
2. **零 `fork()` 抖动**：关闭原生 RDB/AOF，所有持久化下沉至 TiKV。
3. **彻底绕过原生 Keyspace**：不调用 `ValkeyModule_OpenKey` 读写原生数据库，消除 `ValkeyModule_ThreadSafeContextLock` 全局锁竞争，实现模块内真多线程并发。
4. **可进可退**：卸载 `libbifrost.so` 即可无缝回退至原生纯内存 Valkey。

---

## 2. 命名规范与配置项

### 2.1 命名空间约定
* **仓库 / Crate 名**：`valkey-bifrost`
* **动态库产物**：`libbifrost.so`（macOS 为 `libbifrost.dylib`）
* **Valkey 模块注册名**：`bifrost`
* **INFO 监控分区**：`INFO bifrost`
* **命令前缀规范**（**严禁使用 `BF.` 前缀**，避免与 `valkey-bloom` 冲突）：
  * 通用 KV 与模块管理：`BR.*`（如 `BR.SET`、`BR.GET`、`BR.DEL`、`BR.SLOT.ACQUIRE`）
  * 全文检索子引擎：`FT.*` 或 `BR.FT.*`（按需配置，默认 `BR.FT.*`）
  * CRDT 子引擎：`CRDT.*`

### 2.2 模块启动配置参数
通过 `valkey.conf` 的 `loadmodule /path/to/libbifrost.so <args>` 传入：

| 参数名 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `pd_endpoints` | `String` | `127.0.0.1:2379` | TiKV PD 节点地址列表（逗号分隔） |
| `worker_threads` | `usize` | CPU 核数 | Tokio 异步 I/O 线程数（负责 TiKV RPC 与 Group Commit） |
| `compute_threads` | `usize` | CPU 核数 / 2 | 独立计算线程池大小（负责倒排求交、BM25 打分、CRDT 合并） |
| `memory_budget_mb` | `u64` | `4096` | 模块自管缓存内存上限（MB） |
| `group_commit_max_batch` | `usize` | `128` | Group Commit 单批次最大合并写请求数 |
| `group_commit_max_wait_us` | `u64` | `500` | Group Commit 最大攒批等待时间（微秒） |
| `replica_id` | `u64` | `1` | 当前集群/数据中心唯一 ID（供 CRDT HLC 与 Tag 生成使用） |

---

## 3. 总体架构与职责边界

```
+-----------------------------------------------------------------------+
|                Clients (valkey-glide / Jedis / go-redis / etc.)       |
+-----------------------------------+-----------------------------------+
                                    | RESP2 / RESP3 + Cluster MOVED/ASK
+-----------------------------------v-----------------------------------+
|                 Valkey 9.1.x 无状态协议与路由外壳                       |
|  - 多线程网络 I/O (io-threads)    - ACL 隔离 (禁用原生写命令)           |
|  - 主线程极薄分发器 (Cluster Slot 校验 + 快慢路径分发)                   |
|  - 关闭 RDB / AOF (原生 Keyspace Hashtable 永远为空)                   |
+-------------------+-----------------------------------+---------------+
                    | Fast Path (原地无锁读)              | Slow Path (BlockClient)
+-------------------v-----------------------------------v---------------+
|                     Bifrost Module (libbifrost.so / Rust)             |
|                                                                       |
|  +---------------------------------+  +----------------------------+  |
|  |   自管分片并发内存引擎 (Cache)    |  |   多核计算与异步 I/O 池      |  |
|  | - DashMap + Moka (TinyLFU)      |  | - Rayon/固定线程池 (计算)   |  |
|  | - 词典 FST / 热倒排 / 热 CRDT    |  | - Tokio Runtime (TiKV I/O) |  |
|  | - In-Flight Key Lock (写序列化)  |  | - Group Commit 批量写引擎   |  |
|  | - Singleflight (防穿透惊群)      |  | - Slot Fencing Epoch 管理  |  |
|  +----------------+----------------+  +-------------+--------------+  |
+-------------------|---------------------------------|-----------------+
                    |                                 | gRPC (tikv-client)
+-------------------v---------------------------------v-----------------+
|                     分布式强一致共享存储层 (TiKV)                        |
|  - 强一致持久化 (Raft)    - 原子事务 / CAS (Fencing Epoch 校验)         |
|  - 有序 Keyspace (Prefix/Range Scan) - Region 自动分裂与高可用          |
+-----------------------------------------------------------------------+
```

---

## 4. 工程目录结构（Rust Workspace）

推荐采用清晰的模块化目录结构，将 Valkey FFI 绑定层与核心业务/存储引擎彻底解耦，便于单元测试（不依赖启动 Valkey 即可跑通全部核心逻辑测试）：

```text
valkey-bifrost/
├── Cargo.toml
├── src/
│   ├── lib.rs                  # ValkeyModule 入口 (valkey_module! 宏、OnLoad/OnUnload)
│   ├── config.rs               # 模块启动参数解析与全局配置
│   ├── info.rs                 # INFO bifrost 指标注册与暴露
│   ├── ffi/
│   │   ├── mod.rs
│   │   ├── blocked.rs          # BlockedClientGuard (安全封装断连取消与 Unblock)
│   │   └── reply.rs            # 主线程统一回包转换器 (BifrostValue -> ValkeyValue)
│   ├── runtime/
│   │   ├── mod.rs              # Tokio Runtime + 计算线程池生命周期管理
│   │   ├── dispatcher.rs       # 快慢路径分发器与任务路由
│   │   ├── group_commit.rs     # 写请求攒批与 Group Commit 引擎
│   │   └── inflight.rs         # In-Flight Key Lock 与 Singleflight 实现
│   ├── storage/
│   │   ├── mod.rs              # StorageBackend Trait 定义
│   │   ├── tikv.rs             # TiKV 事务/RawKV 客户端封装与 Fencing 校验
│   │   ├── memory.rs           # Mock 内存存储后端（专供离线单测与 CI 使用）
│   │   └── encoding.rs         # TiKV Key 编码规范与字节序列化
│   ├── cache/
│   │   ├── mod.rs              # 分片并发缓存 (DashMap + Moka 业务感知淘汰)
│   │   └── slot_epoch.rs       # 本地 Slot 归属与 Fencing Epoch 状态表
│   ├── engines/
│   │   ├── mod.rs
│   │   ├── kv.rs               # 通用持久化 KV 原语 (BR.SET/GET/DEL/SCAN)
│   │   ├── search/             # 全文检索引擎 (FST 词典、WAL 消费、倒排求交、BM25)
│   │   └── crdt/               # CRDT 引擎 (HLC、PN-Counter、LWW-Map、OR-Set、GC)
│   └── commands/
│       ├── mod.rs              # 命令注册表 (含 key_specs 声明)
│       ├── kv_cmd.rs
│       ├── slot_cmd.rs         # BR.SLOT.ACQUIRE / RELEASE
│       ├── search_cmd.rs
│       └── crdt_cmd.rs
└── tests/
    └── integration_tests.rs    # 集成测试
```

---

## 5. 核心命令协议规范

所有面向单 Key 的命令在注册时**必须**正确声明 `firstkey`、`lastkey`、`keystep`（或 `key_specs`），以确保 Valkey Cluster 原生 `MOVED`/`ASK` 路由正常工作。

### 5.1 通用 KV 与管理命令
| 命令 | 语法 | 路径类型 | 说明 |
| :--- | :--- | :--- | :--- |
| `BR.SET` | `BR.SET key value [EX seconds]` | Slow Path | 写入 TiKV（Group Commit + Fencing 校验）并更新本地缓存 |
| `BR.GET` | `BR.GET key` | Fast / Slow | 优先主线程无锁读缓存；未命中则走 Slow Path + Singleflight 穿透 TiKV |
| `BR.DEL` | `BR.DEL key [key ...]` | Slow Path | 删除 TiKV 数据并失效本地缓存 |
| `BR.SCAN` | `BR.SCAN cursor [MATCH prefix] [COUNT n]` | Slow Path | 穿透 TiKV 执行 Prefix/Range Scan |
| `BR.SLOT.ACQUIRE` | `BR.SLOT.ACQUIRE slot_id` | Slow Path | 原子递增 TiKV 中该 Slot 的 Fencing Epoch，激活本地服务权 |
| `BR.SLOT.RELEASE` | `BR.SLOT.RELEASE slot_id` | Slow Path | 停止该 Slot 写入，刷完在途 Group Commit 队列，清空本地缓存 |

### 5.2 全文检索命令（Search）
| 命令 | 语法 | 说明 |
| :--- | :--- | :--- |
| `BR.FT.CREATE` | `BR.FT.CREATE index_name SCHEMA ...` | 创建索引元数据并持久化至 TiKV |
| `BR.FT.ADD` | `BR.FT.ADD index_name doc_id field val ...` | 写入 TiKV WAL 后立即返回；后台线程异步构建倒排索引 |
| `BR.FT.SEARCH` | `BR.FT.SEARCH index_name query [LIMIT offset num]` | 内存 FST 定位 + 异步拉取冷倒排 Block + 多核求交打分 + Top-K 回表 |
| `BR.FT.DEL` | `BR.FT.DEL index_name doc_id` | 更新删除位图（Roaring Bitmap）并持久化标记 |

### 5.3 CRDT 命令
| 命令 | 语法 | 说明 |
| :--- | :--- | :--- |
| `CRDT.PNINCR` | `CRDT.PNINCR key delta` | PN-Counter 递增/递减，生成确定性 Delta |
| `CRDT.PNGET` | `CRDT.PNGET key` | 读取 PN-Counter 当前聚合值（支持 Fast Path） |
| `CRDT.HSET` | `CRDT.HSET key field value` | LWW-Map 写入，附加 `(hlc_ts, replica_id)` |
| `CRDT.HDEL` | `CRDT.HDEL key field` | LWW-Map 删除，写入带时间戳的 Tombstone（墓碑） |
| `CRDT.HGET` | `CRDT.HGET key field` | LWW-Map 读取（过滤墓碑，支持 Fast Path） |
| `CRDT.MERGE` | `CRDT.MERGE key binary_delta` | 接收外部同步层的增量状态，按 CRDT 数学规则幂等合并 |

---

## 6. TiKV Key 编码规范与持久化机制

### 6.1 Key 编码规范（有序 Keyspace）
所有写入 TiKV 的 Key 均采用固定单字节 Namespace 前缀，确保 Range Scan 互不干扰：

| 数据类型 | TiKV Key 格式 | Value 格式 |
| :--- | :--- | :--- |
| **Slot Fencing 元数据** | `0x01 || slot_id(u16 BE)` | `epoch(u64 BE)` |
| **通用 KV 数据** | `0x02 || slot_id(u16 BE) || key_bytes` | `expire_ts(u64 BE) || raw_value` |
| **Search 原始文档** | `0x10 || idx_id(u32 BE) || "d" || doc_id(u64 BE)` | 压缩后的正排文档字节流 |
| **Search 倒排块** | `0x10 || idx_id(u32 BE) || "t" || term_bytes || 0x00 || block_id(u32 BE)` | SIMD-BP128 压缩倒排链 |
| **Search 写入 WAL** | `0x10 || idx_id(u32 BE) || "w" || seq_id(u64 BE)` | 序列化后的文档变更操作 |
| **CRDT 细粒度元素** | `0x20 || slot_id(u16 BE) || key_len(u16 BE) || key_bytes || elem_bytes` | `hlc_ts(u64) || replica_id(u64) || flags(u8) || payload` |

### 6.2 Fencing Token 原子防脑裂流程
每次写事务（包括 Group Commit 批次）在 TiKV 侧必须按如下逻辑执行：
1. 读取 `0x01 || slot_id` 对应的最新 `remote_epoch`。
2. 校验 `remote_epoch == local_epoch`。
3. 若相等，在同一 TiKV 事务（Percolator 2PC）中提交所有业务 Key 写入。
4. 若不等，中止事务并返回 `Err(BifrostError::FencingRejected(slot_id))`；本地节点立即清除该 Slot 的内存缓存并向客户端返回错误（触发客户端重定向）。

---

## 7. 核心 Rust 接口抽象（供 Agent 实现参考）

### 7.1 安全的客户端挂起守卫 (`src/ffi/blocked.rs`)
```rust
/// 严禁将裸指针 *mut ValkeyModuleBlockedClient 直接传递进异步任务。
/// 必须通过此 Guard 封装，防止客户端中途断连引发 Use-After-Free。
pub struct BlockedClientGuard {
    inner: Arc<Mutex<Option<RawBlockedClient>>>,
    cancelled: Arc<AtomicBool>,
}

impl BlockedClientGuard {
    /// 由 Valkey disconnect_callback 调用：置空指针并标记取消
    pub fn on_disconnect(&self);

    /// 由后台任务完成时调用：若未断连则安全触发 ValkeyModule_UnblockClient
    pub fn complete(self, reply: BifrostValue);
}
```

### 7.2 存储后端抽象 (`src/storage/mod.rs`)
```rust
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, BifrostError>;

    /// 带 Slot Fencing Epoch 校验的原子批量写（供 Group Commit 调用）
    async fn batch_write_with_fencing(
        &self,
        slot_id: u16,
        expected_epoch: u64,
        ops: Vec<WriteOp>,
    ) -> Result<(), BifrostError>;

    async fn scan_prefix(
        &self,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BifrostError>;

    /// 原子递增并返回新的 Fencing Epoch
    async fn acquire_slot_epoch(&self, slot_id: u16) -> Result<u64, BifrostError>;
}
```

---

## 8. AI Agent 开发强制约束（Hard Invariants）

Agent 在编写或修改代码时，**必须严格遵守以下五条红线**，违反任何一条都将导致进程崩溃或数据损坏：

1. **零接触 FFI 铁律**：在主线程命令回调中，必须立刻将 `argv` 拷贝为纯 Rust 类型（`Bytes` / `Vec<u8>`）。**Tokio 协程和计算线程池内严禁持有或调用任何 `ValkeyModule_*` 结构体与 API**，直到 `reply_callback` 回到主线程时再统一构造回包。
2. **禁止访问原生 Keyspace**：严禁调用 `ValkeyModule_OpenKey` 存储业务数据，严禁在后台线程调用 `ValkeyModule_ThreadSafeContextLock`。
3. **写路径严禁先改内存**：所有写操作必须遵守 `In-Flight Key Lock -> TiKV 事务提交成功 -> 更新本地缓存 -> 释放 Key Lock -> UnblockClient` 的严格顺序，禁止在持久化成功前污染内存视图。
4. **必须处理断连取消**：所有使用 `ValkeyModule_BlockClient` 的命令，必须注册 `disconnect_callback` 并通过 `BlockedClientGuard` 防止 Use-After-Free。
5. **Fast Path 必须绝对非阻塞**：主线程 Fast Path 仅允许调用 `try_read()` 等非阻塞锁操作；一旦锁竞争失败或缓存未命中，必须立即降级至 Slow Path（`BlockClient`），严禁在主线程自旋等待。

---

## 9. 分阶段实施与验收清单（Roadmap）

### Phase 1：骨架与核心 KV 引擎（MVP）
- [ ] 初始化 `valkey-bifrost` Cargo 工程，接入 `valkey-module`（兼容 Valkey 9.1.x）与 `tokio`。
- [ ] 实现 `BlockedClientGuard` 及断连安全测试。
- [ ] 实现 `StorageBackend` 的 `MemoryBackend`（用于单测）与 `TiKVBackend`。
- [ ] 实现 `In-Flight Key Lock`、`Singleflight` 与 `Group Commit` 批处理引擎。
- [ ] 实现 `BR.SET`、`BR.GET`（含 Fast/Slow Path）、`BR.DEL`、`BR.SLOT.ACQUIRE/RELEASE` 与 `INFO bifrost`。
- [ ] **验收标准**：在 Valkey 9.1.x（开启 `io-threads 4`，关闭 RDB/AOF）中加载 `libbifrost.so`，通过并发压测工具验证高并发同 Key 读写无乱序、客户端随机断连无崩溃、重启 Valkey 后数据从 TiKV 完整恢复。

### Phase 2：集群化与 Search 混合引擎
- [ ] 验证 Valkey Cluster 3 节点部署下的 `MOVED`/`ASK` 路由与零拷贝 Slot 迁移。
- [ ] 实现 Search 内存 FST 词典、TiKV WAL 写入与后台异步倒排构建。
- [ ] 实现独立计算线程池（Rayon）执行倒排求交、BM25 打分与 Top-K 正排回表。

### Phase 3：CRDT 引擎与多活同步
- [ ] 实现 HLC（混合逻辑时钟）与 PN-Counter、LWW-Map、OR-Set 核心逻辑。
- [ ] 实现细粒度元素落盘 TiKV 与 `CRDT.MERGE` 幂等合并。
- [ ] 实现后台 Tombstone GC 定时清理任务。