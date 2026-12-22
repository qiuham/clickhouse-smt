# SharedMergeTree 第一版 进度（随时更新）

目标（用户 /goal）：完成第一版引擎；结构简洁优雅；功能对标官方文档，尽量复原 SMT；方案和代码多轮交 openai、agy 审。

## 位置
- 分支 `smt-v1`，worktree `~/work-clickhouse-smt/ClickHouse-v1`（起点 v26.8.65.19-lts）。原型分支 `smt-upstream` 不动。
- 构建机：源码 `/work/ClickHouse-v1`，编译目录 `/work/build-v1`（cmake 已配好，`/work/build-v1.sh`），同步：`git diff --name-only` + 新文件 tar 到 pod。
- 注意：构建机上对比测试在跑时不要编译（会干扰测量）。`/work/cmp-status` 出现 ALLDONE 后才能编译。

## 文档（`~/work-clickhouse-smt/docs/`）
- 方案第二稿：`2026-12-16-smt-v1-design-r2.md`（第一稿作废）
- 对标官方：`2026-12-15-smt-official-parity.md`；原始线索 `official-smt-raw.md`
- 外审第一轮：`review-openai-v1.md`、`review-agy-v1.md`
- 官方资料汇编：`official-sources/{web,local}/`（子代理搜集中）
- 源码笔记：`notes-insert-path.md`、`notes-merge-path.md`

## 外审
- openai 实例 `openai#8b7f51`，agy 实例 `agy1#f5247a`（追问用实例全名）。
- 第一轮：完成。第二轮（第二稿）：已派出，等结果。

## 代码进度（smt-v1）
- [x] 盘设置 `keep_objects_on_remove`（IMetadataStorage::keepsObjectsOnRemove、MetadataStorageFromDisk、工厂）
- [x] `SharedMergeTree/SharedPartManifest.{h,cpp}`、`SharedPartEntry.{h,cpp}`、`SharedObjectRemover.{h,cpp}`（未编译）
- [x] 盘补丁：缓存、路径包装类转发 keepsObjectsOnRemove；开关打开时禁止 persistent_removal_log、getBlobsToRemove 返回空
- [x] 注册（registerStorageMergeTree.cpp）、InterpreterCreateQuery 两处
- [x] `StorageSharedMergeTree.h`（接口约定；结构照 SRMT：一个类 + 按主题拆 cpp）
- [ ] cpp：StorageSharedMergeTree.cpp（生命周期、读写入口、拒绝清单）、SharedMergeTree/SharedMergeTreeCommit.cpp、
      SharedMergeTreeSync.cpp、SharedMergeTreeMerges.cpp、SharedMergeTreePartitions.cpp、SharedMergeTreeCleanup.cpp；
      独立类 SharedMergeTreeSink、SharedMergeTreeMergeTask
- [ ] CMake、AsyncBlockIDsCache 实例化、InterpreterSystemQuery（SYNC/DROP REPLICA）

## 方案演进
- 第三稿 `2026-12-16-smt-v1-design-r3.md`：协调协议改用 SRMT（PR #136245，源码 official-sources/srmt-pr136245，精读 notes-srmt-protocol.md）。
- 第三轮外审已派（openai 任务 489fc61e、agy 任务 755bb9ee）。
- 代码组织改为 SRMT 式（一个引擎类按主题拆文件），职责同第三稿第 15 节；第四稿或代码审时写明。
- [ ] 测试脚本（原型 38 项 + openai 16 个故障场景）

## 对比测试（原型并行加载版，2026-12-15 20:22–20:50 构建机时钟）
- 原型：写入 2.9 万批 0 出错，中位 153 毫秒；另一台查到新数据 中位 107 毫秒、p99 630 毫秒、最大 2.3 秒；同步一轮 p99 约 75 毫秒；Keeper 最多 5.7 万节点、35.7 MB、约 420 次/秒。
- ReplicatedMergeTree、MergeTree：在跑（RMT 的 A 段开头约 2 分钟受编译干扰）。结果在 `/work/cmp-scale-{rmt,mt}.log`。
