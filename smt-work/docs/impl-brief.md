# SharedMergeTree v1 实现交办（公共部分，给每个实现子代理）

## 目标
在官方 ClickHouse 26.8 LTS 上实现表引擎 `SharedMergeTree`（`StorageSharedMergeTree final : public MergeTreeData`）。
多个服务共用对象存储（S3）上的一份数据；Keeper 是唯一事实来源；服务之间不传数据。

## 必读（按顺序）
1. 设计：`~/work-clickhouse-smt/docs/2026-12-16-smt-v1-design-r3.md` + 修订 `2026-12-16-smt-v1-design-r4-delta.md`（**修订优先于第三稿**）。
2. 接口约定：`~/work-clickhouse-smt/ClickHouse-v1/src/Storages/StorageSharedMergeTree.h`（已写，所有函数和成员的声明）。
3. 已写的代码（不要改，除非是明显的编译错误，改了要在报告里写）：
   `src/Storages/SharedMergeTree/SharedPartEntry.{h,cpp}`、`SharedPartManifest.{h,cpp}`、`SharedObjectRemover.{h,cpp}`、`SharedMergeTreeCommit.cpp`。
4. 参考实现：官方作者的 SimpleReplicatedMergeTree（PR #136245），源码 `~/work-clickhouse-smt/docs/official-sources/srmt-pr136245/src/Storages/`，
   协议精读 `~/work-clickhouse-smt/docs/notes-srmt-protocol.md`（带行号）。**能照搬就照搬，只改共享存储不同的地方**（设计 r3/r4 写明了哪些不同）。
   注意 SRMT 是对着 master 写的；我们是 26.8：所有官方 API 的签名以 `~/work-clickhouse-smt/ClickHouse-v1/src` 为准，用之前 grep 核对。
5. 官方 26.8 写入、合并路径笔记：`~/work-clickhouse-smt/docs/notes-insert-path.md`、`notes-merge-path.md`。

## 规则
- 只写分配给你的文件。头文件 `StorageSharedMergeTree.h`：**只能**在你主题那一段（`---- Commits` / `---- The state ... (Sync)` / `---- Lifecycle` / `---- Merges` / `---- Partitions` / `---- Cleanup` / `---- MergeTreeData`）里用小的 Edit 增加声明；不要改别人的段落，不要整体重写文件。别的子代理同时在改同一个头文件。
- 需要别的主题提供的函数：先看头文件里有没有；没有就在报告里写“需要 X 提供 …”，自己先按头文件声明调用，不要自己去实现别人的文件。
- 代码风格照 ClickHouse：英文注释，写清“为什么”；`LOG_*`；错误用 `Exception(ErrorCodes::…)`，在文件里声明用到的错误码；Keeper 用 `zkutil::`。不用 TSA 注解。
- 共享对象只能经 `SharedObjectRemover::remove` 删除（R9：只有确定私有、或 Keeper 授权的才删）。盘开了 `keep_objects_on_remove`，本地删除只删元数据。
- 所有修改公共集合的 Keeper 事务都走 `commitTransaction`（`SharedMergeTreeCommit.cpp`），它会写 `last_commit`、检查副本代；不要另写一套结果判定。
- 不要编译（构建机现在在跑对比测试），不要连任何集群，不要改 git 状态。写完自己通读一遍，核对每个官方 API 的签名。
- 第一版不做的功能一律抛 `NOT_IMPLEMENTED`，不静默忽略。

## 交回
1. 写了哪些文件、各多少行。
2. 头文件里加了哪些声明。
3. 依赖别的主题的函数清单（名字 + 约定的行为）。
4. 和设计不一致的地方、没把握的地方（标“推断”）。
5. 你认为需要的测试场景。
