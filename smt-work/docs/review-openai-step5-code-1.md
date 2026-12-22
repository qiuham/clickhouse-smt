# 第 5 步删除链代码审查（一，2026-12-16）

## 结论：不放行

新增删除链的服务器级线程组织基本符合官方形态：`Context` 持有 `PartsKillerThread`/`SnapshotCleanerThread`，表只注册/注销；A 的 OutdatedPartsQuorumThread 仍是每表任务，和 RMT cleanup task 形态一致。测试 45 项全过，但用户已说明没有覆盖拿锁后到 multi 前的同名重建窗口；该窗口有下列必须改。

## 必须改

### 1. condemned 已存在时，OutdatedPartsQuorumThread 仍可能错误清理 outdated 批

`OutdatedPartsQuorumThread.cpp:345–359,371–379`：一个 multi 同时 Set/Remove outdated 批和 Create `condemned_parts/<name>`。如果 condemned 已存在，代码只从 `to_move` 移除冲突分片并 `continue`，但上一轮 multi 可能已经成功修改 outdated 批、随后在 Create 处失败，或当前 batch 的 `remaining` 已经不再包含该分片。下一轮重新读时虽然单个冲突会保留，但“outdated 已删而 condemned 仍在”的状态必须有明确一致语义；当前只按 response index 处理 `ZNODEEXISTS`，没有核对批节点版本/内容后重建 `to_move`，可能把尚未成功写入 condemned 的其它分片和批内容推进到不一致状态。第 7 条待定“其余照常推进”需要先保证每个分片的 condemned 已存在才从 outdated 移除；不能把 multi 的部分响应当作部分成功。

### 2. PartsRemover 的分批删除在批次失败后会重复执行已成功的前缀，但没有持久进度边界

`SharedMergeTreePartsRemover.cpp:351–399`：分批循环每次以 `done` 推进，正常 ZOK 后才更新；如果 `transaction->tryCommit()` 已成功删除前缀文件但返回未知/非 ZOK，`done` 不变，下一轮又按同一批重删。盘事务的 `need_rollback_blobs=false` 会保留对象，但元数据批的结果未知不能简单当失败；重复删除虽使用 `if_exists=true`，却可能再次入死对象队列，且最终目录/记录的判断可能在前缀已删、后缀仍在时误处理。应对每批结果未知按目录实例和 metadata transaction 证据核验，已成功前缀不可重复提交；无法确认时保留 condemned 和临时锁，不能继续下一批或报普通失败。

### 3. `PartsKillerThread` 在 `period == 0` 时永远停止调度，运行时把 `snapshot_cleaner_period` 改回非零不会恢复

`PartsKillerThread.cpp:130–135`：周期为 0 直接 return；Context 服务器线程仍保留 task，但 `registerTable()` 不会重新 activate/schedule，因为 task 已经活着且调度循环继续每秒调用但仍 return。第 7 条计划声称“改 0 再改回要表重启才恢复”没有官方设置说明痕迹，且服务器设置是可配置的；至少应明确这是实现限制并与官方设置行为一致，或在周期从 0 变非零时重新为已注册表设置 `next_run=0`。当前无重启恢复，属于生命周期 bug。

## 7 个无痕迹点逐条结论

1. **确认任务周期借 `cleanup_delay_period(+random_add)`：找到部分痕迹/同意。** RMT cleanup 任务有同类周期，SMT 专用 settings 只给确认组/HTTP/上限；当前 `OutdatedPartsQuorumThread.cpp:141–146` 借 RMT 设置是合理推断，但必须保留推断，不称官方已证实。
2. **PartsKiller 池按表并行、表内顺序删：找到痕迹/同意。** `ServerSettings.cpp:1368–1372` 的 pool size/batch 上限，`PartsKillerThread.cpp:71–172` 的表级 running 标记和 ThreadPool 结构与服务器级任务模式一致；`SharedMergeTreePartsRemover` 对一张表按顺序处理记录，跨表并行。
3. **无 `snapshot_cleaner_max_replicas`，全活跃副本跑靠 lock：同意。** 未找到该设置；官方只有 `snapshot_cleaner_period/pool_size`（`ServerSettings.cpp:1374–1378`），ProfileEvents `SharedMergeTreeSnapshotParts*` 和设计 6.4 支持服务器级清理。临时 lock + record/snapshot lock 同 multi 互斥足够，不能另造副本上限设置。
4. **protocol_version=1、答案 0/1/2：无直接痕迹/同意作为推断。** 官方有 HTTP timeout、HTTP events 和每次最多 1000 的设置/事件（`MergeTreeSettings.cpp:1621–1628`、`ProfileEvents.cpp:1382–1385`），没有 endpoint 字符串、协议版本或枚举值。当前 endpoint 的未知版本/解析错误都挡删除，方向正确；协议格式必须版本化并把未知答案当 Unknown。
5. **服务器线程每 1 秒查到期表、period 0 改回需重启：前半找到实现依据，后半不同意。** `PartsKillerThread.cpp:37,128–174` 的 1 秒调度和每表 due time 合理；但官方 `ServerSettings.cpp:1374–1378` 只说明周期，不证明改回需要重启。当前 period=0 永久 return，改回非零不恢复，见必须改 3。
6. **快照锁按本机表 UUID 找：找到官方痕迹/同意。** `SharedMergeTreePartsRemover.cpp:66–69` 使用 `/clickhouse/snapshot/{table_uuid}/{part_name}`，设计稿 7.4–7.5 和官方快照相关事件/FailPoint 支持该路径；不解析内容、只检查存在性符合安全边界。
7. **condemned 已存在时只留这一条在 outdated，其余推进：无直接官方细节/不同意当前未核验写法。** 官方设置、事件和 changelog 只证明 condemned/PartsKiller 存在，不证明冲突处理细节。推荐每个分片只有在 condemned 已存在或与本次 Create 同 multi 成功时才能从 outdated 批移除；其余保持 outdated，先核当前批实例再重试。当前实现需按必须改 1 修正。

## 建议

- `OutdatedPartsQuorumThread::readReplicas()` 直接按本机墙钟记录失活起点；`host` mzxid 重新计时有设计旁证，但进程重启后的“首次看到缺失”仍是推断，应把连接/读失败和真实缺失分开记录。
- HTTP endpoint 已复用 interserver credentials、ReplicatedMergeTreeAddress 和 timeout，结构比自造独立 HTTP 服务简单；端点命名和 payload 保持推断标记。
- `SharedMergeTreePartsRemover` 的 request-byte 批大小按 `max_request_size` 估算并动态减半，符合计划，但仍需加入未知回包故障注入，不能只测 ZBADARGUMENTS。
- `SharedMergeTreeOutdatedPartsQuorumThread` 的每批处理使用表自身 schedule task，符合 RMT 每表 cleanup 任务；PartsKiller/SnapshotCleaner 则已正确放在 Context 管理的服务器级线程，二者不要合并成同一生命周期。
- 两张系统表的注册和列格式应继续保留推断标记；`shared_merge_tree_condemned_parts` 有 25.12 changelog 直接痕迹，outdated 表名有设置/ProfileEvents/设计旁证，但完整私有列仍未公开。
