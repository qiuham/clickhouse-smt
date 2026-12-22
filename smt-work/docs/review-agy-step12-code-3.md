# 第 12 步（blobs.list 与紧凑 outdated 格式）代码审查 — 第 3 轮复审（小范围增量）

- **审查对象**：`/home/ham/work-clickhouse-smt/ClickHouse-official` 未提交改动（基于 `f25c4f6a9`）第 2 轮后增量（`MetadataStorageFromKeeper.cpp`、`step4_test.sh`）、报告 `docs/2026-12-18-step12-compact-report.md` 第 5.2/5.3.3 节与第六节
- **结论**：**放行**

---

## 一、逻辑漏洞与边界核查

1. **`createHardLink` 幂等返回前的实例检查**（`MetadataStorageFromKeeper.cpp:1773-1778, 1813-1818, 2183-2184, 2303`）：
   - `blobs.list → blobs.list` 路径同时标记 `nodes.at(listNodePath(source.part)).depended_on = true` 与 `nodes.at(listNodePath(target.part)).depended_on = true`；
   - 普通文件路径通过 `recordHolder(source)`（其内部已置 `source.depended_on = true`）再置链接记录和 `target.depended_on = true`，源、目标与链接记录三者均带检查；
   - `buildRequests()` 对已存在且 `depended_on` 的节点一律生成 `KeeperBlobManager::makeCheckStat(path, version, czxid)`，`commitImpl()` 因 `result.requests` 非空不会跳过 `send()`，真正由 Keeper 在提交瞬间核验两端实例未变化。
2. **普通提交（`NoCommitOptions`）对 `ZNODEEXISTS` 的重放**（`MetadataStorageFromKeeper.cpp:2443-2455`）：
   - `create_race = retryable && code == Coordination::Error::ZNODEEXISTS`，严格限定在普通单操作提交（不触碰 `tryCommit()` 与带 `additional_requests` 的表级事务），且与 `ZBADVERSION`、`is_refcount_conflict()` 共用 `MAX_COMMIT_REPLAY_ATTEMPTS = 10` 上限；
   - 顺带闭合了上一轮提到的“两副本同一微秒并发 `createDirectory(shadow/same/.../<part>)` 撞 `ZNODEEXISTS`”的极窄窗口（重放时 `createDirectory` 见目标已是目录即返回）；
   - 遇到真正冲突（目标为不同内容/不同对象、跨格式目标已存在、文件与目录撞名、`moveFile` 目标已存在）时，`replayOperations()` 在第一次重放中即抛 `FILE_ALREADY_EXISTS`，不会空转 10 轮；跨格式场景在 `replayOperations()` 头部先调 `dropCopiedObjects()`，不会泄漏上一轮复制对象。
3. **`logCurrentExceptionNoThrow` 注释与 `step4_test.sh` 第 15 节加固**：
   - `MetadataStorageFromKeeper.cpp:146-148` 注释已改为如实陈述实测现象与未查明 ABI 原因，表述准确；
   - `test/step4-merge/step4_test.sh:219-225` 在 35 轮 `ONCE` 故障注入前对两副本上所有非 `lk` 的 `SharedMergeTree` 表执行 `SYSTEM STOP MERGES`；核查后续第 16、17 节均新建独立表（`d.t1`、`d.nr`），无副作用，消除了 `ONCE` 被前序表后台合并抢耗的抖动源。
4. **报告已知边界与阻塞依赖登记**（`docs/2026-12-18-step12-compact-report.md:274, 301-306, 328-349`）：
   - 5.2 节已明确第 13 步垃圾清理为对象回收闭合的上线阻塞依赖；5.3 第 3 条已补清非同名并发失败场景下官方 `Backup` 清理共享 shadow 目录的已知边界。

---

## 二、官方做法接续 vs 自造核查

- 本轮增量未改动任何官方文件，未新增设置、事件、指标或协议节点；
- 唯一行为扩展（普通提交 `ZNODEEXISTS` 重放 + 幂等硬链接补 `CheckStat`）完全封装在私有 `MetadataStorageFromKeeper.cpp` 内，并紧贴现有 `ZBADVERSION` 重放与 `makeCheckStat` 机制，无多余自造抽象。

---

## 三、结论

本轮增量未引入新漏洞或回归，第 12 步（70/0）、第 4 步 blobs 模式（72/0）、第 11 步 blobs 模式（50/0）复验均已通过；待最终全量 `run_all.sh` 跑完无新增回归即可按本结论**放行**。
