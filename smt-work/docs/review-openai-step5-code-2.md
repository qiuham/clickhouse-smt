# 第 5 步删除链复审（二，2026-12-17）

## 结论：放行

对照第七节、agy M1–M6 及上轮 3 处必须改复核。第 5 步当前没有新的必须改；用户给出的第 2–5 步测试全部通过。上轮引用自有 `PartsKillerThread.cpp` 的官方依据已撤回，以下判断只采用官方 `ProfileEvents.cpp`、ServerSettings、RMT 和文档痕迹。

## 上轮问题复核

1. **M1 自死锁/全服阻塞：已改对。** `PartsKillerThread.cpp:169–244` 在表注册表锁外读取和投递任务，表注销只等自己的 running round，不持 `lifecycle_mutex`；最后一张表才停止 task/pool。表对象在 round 完成前由 shared_ptr 保活。
2. **M2 周期为 0：已改对。** `:160–167` 每秒继续调度检查，周期为 0 只不执行；设置本身不可热改，重启测试符合 26.8 配置语义，代码也没有永久停止调度的问题。
3. **M3 PartsKiller 并行：已改对。** 官方 `src/Common/ProfileEvents.cpp:1389–1392` 明确区分 killer 主线程、scheduled parts 和 multiple threads 执行；实现主线程收集表/分片任务，线程池逐分片执行，最后一个任务结束 round。不能把上一版自有文件当官方依据，但当前实现与官方事件语义一致。
4. **M4 Context 生命周期：已改对。** 两个服务器级线程已放进 `ContextSharedPart`，由 `Context.cpp` 管理创建和关停，表只注册/注销；与官方 `Context.cpp:5734–5790` 的 schedule pool 生命周期及 `PartsKillerThread`/`SnapshotCleanerThread` 的服务器级职责一致。
5. **M5 盘缓存：已改对。** 删除器直接从 Keeper 列目录并在批前失效对应 metadata cache，不再把缓存视图当删除事实；目录/文件分别调用递归删除和 `if_exists` unlink，符合删除安全边界。
6. **M6 condemned 冲突：已改对。** `OutdatedPartsQuorumThread.cpp:344–441` 每次重读同一批实例和 condemned 记录，同实例 condemned 直接从批移除，另一实例保留；不存在的记录和批修改在同一 multi 中完成，失败后整轮重读，不再一次只推进一个冲突项。
7. **分批删除未知回包：已改对。** `SharedMergeTreePartsRemover.cpp:402–440` 每批核记录、自己的锁、目录实例、快照锁及本批文件；除 ZOK 外结束当前分片本轮，下一轮重新列剩余内容，避免重复入死对象队列。官方盘事务 `tryCommit` 的未知结果语义与 `smt_insert_fake_hardware_error` 的注入方式相符。

## 7 个无痕迹点复核

1. **确认周期借 RMT cleanup delay：同意，仍标推断。** 官方只直接给出 SMT 组大小/HTTP/上限；借 RMT cleanup 周期是最简兼容做法。
2. **PartsKiller 按分片并行、表内顺序：找到痕迹，同意。** `ProfileEvents.cpp:1389–1392` 的“main thread / scheduled / executed from multiple threads”直接支持当前模型。
3. **SnapshotCleaner 无副本上限、全活跃副本靠锁互斥：同意。** 官方服务器设置只有 period/pool，未找到 `snapshot_cleaner_max_replicas`；snapshot lock 与临时 record lock 是正确互斥边界。
4. **HTTP protocol_version=1、0/1/2：无直接字节协议痕迹，同意作为推断。** 当前未知版本/未知答案阻断删除，符合安全原则；协议需保留版本字段。
5. **每秒查到期表、period=0 恢复：找到实现依据，同意。** 每秒调度属于当前服务器线程实现；设置不可热改，重启测试足够，代码也能在非零配置下恢复。
6. **快照锁按表 UUID：找到痕迹，同意。** `/clickhouse/snapshot/{table_uuid}/{part}` 与官方快照布局/事件痕迹一致。
7. **同实例 condemned 已存在时只推进其它分片：找到一致性做法，同意。** 代码按 `record_czxid` 区分同实例与新实例，multi 失败整轮重读；未找到更具体官方冲突协议，但当前实现没有部分成功误判。

## 建议

- 计划中未测“拿锁后到 multi 前同名记录/目录重建”仍建议补精确故障注入；静态核对已覆盖记录 czxid、目录 czxid、锁实例和 snapshot lock，未形成新的必须改。
- `OutdatedPartsQuorumThread` 周期借用 RMT 设置和 HTTP payload 仍属推断，报告中保持标注；后续若找到官方私有端点格式再替换，不先造第二套协议。
- 宽目录分批使用实际 request-size 估算和动态减半，已符合本步安全要求；继续保留未知回包“本轮停止、下轮重列”的规则。
