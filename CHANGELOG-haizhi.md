# Haizhi Rust RocksDB 发布记录

本文件记录 Haizhi 分支与 crates 版本的对应关系；上游变更历史见 [CHANGELOG.md](CHANGELOG.md)。Git 分支名与 crate 版本号分别记录，更新版本号或推送分支不等于完成 crates.io 发布。

## 0.2.13-dev.1 — EncEnv 存储加密（待发布）

- dev 包分支：`next-dev`；功能来源分支：`v0.21.0-haizhi-next-encryption`；Rust 基线 0.2.12 / `2f389c1bd66b64d504a8141bfdce9e187b628095`。
- C++ 分支：`v8.1.1-hz-next-encryption`；起始 gitlink `879126801e15aeb0c60e2e3775a04ed4d6c5daff`。
- 新增可选 `encryption` feature、`Env::encrypted` / `Env::encrypted_from_file`，复用既有 Options/Env 生命周期。
- 密钥文件为 64 位十六进制，可带末尾 LF/CRLF；native 使用 AES-256-CTR，文件头认证，SST 物理名增加 `.enc`。
- 文件格式、限制及 C API 记录见 [C++ Haizhi changelog](librocksdb-sys/rocksdb/CHANGELOG-haizhi.md)。
- 当前 C++ gitlink：`94737db7c9d464fb2e5d60598b17d12ea8b0dd91`；native changelog 记录对应功能提交。
- 验证：8 项加密专项、2 项原生文件操作和 44 项普通 DB 回归通过；2 项既有 trybuild 诊断文本随 Rust 版本变化而不匹配。Atlas 非事务/事务 × 明文/密文四组服务集成及重启验证通过（功能基线）；dev 发布包普通/加密构建及 Atlas 适配层检查在 Rust 1.86 通过，解包产物 8 项加密与 44 项普通测试在 Rust 1.93.1 通过（排除上述 2 项 trybuild）。
- 2026-12-08：本地准备预发布版本，尚未上传 crates.io。binding 为 `0.2.13-dev.1`，sys 为 `0.2.12-dev.1+8.1.1`；binding 精确依赖 sys `=0.2.12-dev.1`。
- 功能源提交 `ccadd535f6623f6e8ef384f20e20697e08db7dc0`；C++ gitlink 保持不变。先发布 sys，确认索引可获取后再发布 binding；不改变现有正式版引用。
- sys 打包范围与现有 0.2.11+8.1.1 发布包对齐：仅排除 RocksDB 文档静态资源和 Snappy 第三方测试依赖，保留全部旧包源码及新增加密源码。
- 正式发布前须验证实际 crate 解包后的普通/加密构建，确认原生源码完整且不需要从 GitHub 拉取子模块。

## 0.2.12 — 动态 iterator bounds

- 记录日期：2026-12-01。
- 本次分支：`v0.21.0-haizhi-next`。
- 上一版本分支：`v0.21.0-haizhi-event-listener-snapshot-periodic-compact-fix-lru-cache`。
- 主发布包：`haizhi-rocksdb = "0.2.12"`。
- native 依赖：`haizhi-librocksdb-sys = "0.2.11+8.1.1"`，保持不变，本次无需发布新的 sys 包。
- 发布状态：版本准备；本次操作仅提交和推送，未执行 `cargo publish`。

### 新增接口

- `ReadOptions::set_dynamic_iterate_bounds(max_bound_len, lower, upper) -> Result<(), Error>`：在创建 iterator 前显式启用，分别分配上下界固定缓冲。
- 普通 DB/CF raw iterator 的 `seek_with_bounds(key, lower, upper) -> Result<(), Error>`。
- 普通 DB/CF raw iterator 的 `seek_for_prev_with_bounds(key, lower, upper) -> Result<(), Error>`。

### 行为与限制

- 复用同一 native iterator 和快照，原地更新 bounds 后立即定位；更新过程不释放或重新分配缓冲。
- 固定的是容量和分配地址，有效长度可以变化；两侧长度均先检查，超容量报错且不修改旧范围／位置。
- 范围采用原生 `[lower, upper)` 语义。普通 `seek` 沿用最新 bounds，不自动恢复初始范围；未启用动态能力的旧用法保持兼容。
- 静态 bounds setter 会取消动态启用状态；tailing 不支持。首版接口限定普通 DB/CF raw iterator，不向事务 iterator 开放；受审路径为 BlockBasedTable。
- 调用者须遵循 CF comparator 和 prefix-seek 规则；不支持动态 null 边界转换。native seek 失败时新范围仍已安装。
- 仅修改 Rust binding，未修改 RocksDB C/C++；这属于本 fork 的受限扩展，不宣称为上游标准动态 bounds API。

### 验证

- 新增 2 个模块单测及 6 个动态 bounds 集成测试：范围切换、快照、正反向、旧 seek、超容量、native 错误、CF、comparator、prefix 模式和原生跳过量。
- `serde1` 与 `serde1,multi-threaded-cf` 两种配置各 30 项运行时／模块测试通过（使用 `--no-default-features`）。
- Valgrind 核心专项无错误、无确定泄漏；自定义 comparator 用例发现的既有 comparator 创建泄漏已用原有测试独立复现，未在本次修改。
- 旧 `test_iterator_outlive_db` 仍正确报生命周期错误，但 Rust 1.93.1 的诊断下划线与预期文本不同；记录该不匹配，未改预期文件。
- 默认压缩 feature 全组合、实际 io-uring、ASan 和 Atlas E2E 未在本次验证范围内。

## 0.2.11 — LRU cache 分片配置接口

- 版本分支：`v0.21.0-haizhi-event-listener-snapshot-periodic-compact-fix-lru-cache`。
- 主发布包：[haizhi-rocksdb 0.2.11](https://crates.io/crates/haizhi-rocksdb/0.2.11)。crates.io 发布日期：2026-10-15（UTC）。
- native 依赖：[haizhi-librocksdb-sys 0.2.11+8.1.1](https://crates.io/crates/haizhi-librocksdb-sys/0.2.11+8.1.1)。该 sys 版本沿用原包，不是本次 LRU 接口变更新发的包。
- 功能提交：`dc60349496043dcedffaafd941592d8b19ba8246`；主包版本提交：`f6bebc581392178c7b968f5b3e00b881bbe63e25`。

### 新增接口

- `LRUCacheOption`：LRU cache 创建选项，默认 `num_shard_bits = -1`。
- `LRUCacheOption::set_num_shard_bits(bits)`：`-1` 让 RocksDB 自动选择；`0..=19` 指定 `2^bits` 个 cache 分片。
- `Cache::new_lru_cache_with_option(capacity, &option) -> Result<Cache, Error>`：按字节容量和配置创建 LRU cache，在进入 C API 前校验分片位数。

原有 `Cache::new_lru_cache(capacity)` 保持兼容；cache 不借用 option，创建后 option 可销毁或复用。这里的 cache 分片与数据库 shard 无关，其余 LRU 选项沿用 RocksDB 默认值。

```rust
use haizhi_rocksdb::{Cache, LRUCacheOption};

let mut option = LRUCacheOption::default();
option.set_num_shard_bits(4); // 16 个 cache 分片
let cache = Cache::new_lru_cache_with_option(64 * 1024 * 1024, &option)?;
```
