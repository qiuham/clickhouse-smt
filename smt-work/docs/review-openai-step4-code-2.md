# 第 4 步合并方式 A 复审（二，2026-12-16）

## 结论：放行

逐条核对第八节和 agy M1–M6：本轮修改已覆盖上一轮必须改，未发现新的必须改。

### 已核对

- **M1 计数**：`SharedMergeTreeMergeMutateTask` 构造/析构成对维护 `running_merges`，包括后台失败、取消和同步 OPTIMIZE；调度失败会取回 Claim 放回队头。`system.replicas.merges_in_queue` 的口径与实现一致。
- **结果未知**：提交循环区分 Committed、CommittedByRead、NotCommitted、Unknown；Keeper 读取失败继续退避，Unknown 不删对象并保留意图，由 Claim holder/后台按原实例处理。已提交后的本地事务失败走共享树重新加载，不 undo 已发布对象。
- **接管**：接管 multi 先 CheckStat 意图再 Set，并核版本加一、意图 ID、领取副本和副本代；容量满时不继续接管。
- **OPTIMIZE**：无参路径、FINAL、`optimize_skip_merged_partitions` 和 CLEANUP 限制均有对应处理；单分片 TTL 现在会被挑选。
- **领取/放弃**：领取核 `parts/<p>` 实例；Claim 结果未知会重新读取并核完整身份、版本和来源锁；放弃失败进入后台重试，冲突只在同一意图实例和版本下继续放弃。
- **缺来源与旧意图**：接管后 `finished=false`，缺来源由析构释放；本副本留下的旧意图由 `releaseOwnLeftIntentions` 清理，不受 STOP MERGES 或禁分配设置吞掉。

### 子请求数

`g+2k+9` 的理由成立：每个来源需要 `CheckStat(version, czxid)` 加带 version 的 Remove；Keeper Remove 本身不能核 czxid。意图领取 multi 的显式请求为 `k+4`（分区 Check、创建意图、k 个来源 Set、两个通知 Set），加 `check_session_valid` 的会话检查请求后按设计口径为 `k+5`。不能为省请求去掉来源 czxid 核验。

## 建议

1. `takeOverIntentions()` 在接管 multi 结果未知、随后读取仍不可用时，当前依赖下一轮 `releaseOwnLeftIntentions` 发现；可补一条针对该意图的待重试记录或更明确日志，但不构成当前正确性缺陷。
2. 第 4 步测试已覆盖 62 项及三步回归；同一范围两副本真实竞争仍建议后续补测，验证来源 CheckStat 冲突和放弃重试，但不影响本轮放行。
3. 意图文本格式、outdated 批格式、析构故障点语义、领取上限、缺来源策略和 ProfileEvents 细粒度仍是推断，报告已保留待定标记；未发现需要在本步提前引入额外机制的官方依据。
