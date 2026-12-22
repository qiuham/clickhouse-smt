# 第 1 步盘层代码复审（agy，第 4 轮：O-5 死队列改动）

复审对象：`KeeperBlobManager.{h,cpp}`、`MetadataStorageFromKeeper.{h,cpp}` 及 `/home/ham/work-clickhouse-smt/docs/2026-12-16-step1-disk-impl-report.md` 第八节。  
说明：只读审查，未改代码。

---

## 一、O3-5 两处改动核查

1. **`rememberEnqueued` + `hasPendingRemovalBlobs`（`MetadataStorageFromKeeper.cpp:1140-1141, 1222-1223`，`KeeperBlobManager.cpp:344-441`）**：
   - **无新问题**。`rememberEnqueued` 在 `ZOK && !objects_to_remove.empty()` 时按 `first_enqueue + i / MAX_OBJECTS_IN_BATCH` 准确对应各批 `CreateResponse::path_created`，全程 `noexcept` 不破坏发包后不外抛边界，并按 `MAX_REMEMBERED_OBJECTS = 100'000` 有界淘汰。
   - `hasPendingRemovalBlobs` 只查传入 `blobs` 命中的批节点，不再扫描整条死队列；仅在确有残留对象时惰性 `Set(dead_path)` 取一次 Keeper 时间，未到期批直接不计入 `pending`（保持了 A2-M2 避免 `delay > 0` 时 100 轮空转的效果），同时即时清理已删记录。
   - *(非阻塞细节：同一 `remote_path` 被 `forget` 后若极端情况下再次入队，`remembered_order` 中旧副本淘汰时可能提前忘掉新条目，仅跳过等待、无正确性问题；`hasPendingRemovalBlobs` 在 `delay_seconds > 0` 且刚入队时会发 1 次 `tryGet` + 1 次 `Set(dead_path)`，开销可控。)*

2. **死队列扫描遇未到期批跳过继续（`KeeperBlobManager.cpp:163-180`）**：
   - **无新问题**。`L178-179` 改为 `continue` 跳过未到期批，消除对顺序号与 `ctime` 严格单调的假设，同时保留 100 条分页与 `max_count` 提前退出。

---

## 二、结论

**无必须改项，未引入新问题，第 1 步盘层代码仍可放行。**
