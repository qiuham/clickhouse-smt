# stateless 修复第 1 批代码审查（第一轮，2026-12-19）

## 总体结论

**必须改。**

第 1、4、7、10 条主体实现方向基本符合计划，测试也覆盖了主要复现：组件追踪在宽范围测试中没有空组件；第 8 条三组 01079、00992、00993 通过；RESTART REPLICAS 不再无限等；local 不再报 `LOGICAL_ERROR`；系统日志没有被改写成 SMT。

但第 8 条结构等待的通知实现有一个明确的并发代码问题：`applyStructureVersion()` 的 `mutex` 作用域是空的，实际 `changed.notify_all()` 仍在释放锁之后执行，和代码注释声称的“在锁下通知，避免丢唤醒”不一致。必须修正并针对丢唤醒重测。除此之外，第 4 条 startup 的“两次取线程”偏离在当前生命周期约束下可以接受，不要求改成 `shared_ptr`；其余项本轮没有新的必须改逻辑。

## 一、第 8 条：合并提交和来源版本规则

### 结论：主体放行，需带通知修复后再验收

实现已把合并和普通变更的 metadata Check 去掉，并在 `prepare()` 的两条分支前按 RMT 规则检查来源分片版本：来源版本高于本副本实际 `metadata_snapshot` 版本时，不执行任务、抛中止、由意图持有者放回。这与官方 RMT `MergeFromLogEntryTask`/`shouldExecuteLogEntry` 的方向一致，没有自造“协调者先派变更”的规则。

当前实现保留了几个重要安全点：

- 结果版本来自任务的实际 `metadata_snapshot`，不是直接使用 Keeper 最新版本；
- 来源记录优先使用领意图时读到的记录，提交阶段仍对来源记录实例做版本/czxid 检查；
- `outdated_parts` 批次仍和来源退役/结果发布走同一提交请求，取来源最小版本；
- 结果未知路径未因删除 metadata Check 而改成可直接 undo/重放；
- 普通变更也受来源版本规则约束，并保留变更 entry 的版本检查。

这些满足计划第 3 轮的主要要求。

### 需要保留的边界

1. `source_records` 缺失时退回本地 part metadata，只能在本地 part 身份和当前意图来源已经由既有 intention/commit 检查约束住的前提下使用；实现阶段不能把缺记录静默当成版本 0。
2. 普通变更去掉整表 metadata Check 后，安全性依赖变更条目版本检查、`outdated_parts` 和 truncate 补洞；不能再把这条路径当成普通合并的“有来源所以天然安全”。
3. `ABORTED` 只代表本次任务没有按该 intention 完成，不代表可以删除对象；对象处理仍由原有 commit outcome 合同决定。

## 二、第 8 条：truncate 的 ZNONODE 补洞

### 结论：方向放行，需专项故障注入复核

`truncate()` 现在把扫描时看到的 `ZNONODE` 记成 `parts_changing`，本轮停止删除 ALTER 条目，只清理它之前已被证明安全的非 ALTER 前缀。这比原来“ZNONODE 直接跳过、继续按旧最小版本截断”安全，也与当前合并提交不再检查 table metadata 的协议相匹配。

但本轮报告也承认交错 ZNONODE 没有稳定构造，代码审查应保留以下验收要求：

- ZNONODE 发生在普通 part、意图、outdated 批次任一读取路径时，都不能误删 ALTER 前缀；
- 下一轮扫描能在对象稳定后继续推进，而不是永久卡在 `parts_changing`；
- 截断 multi 仍带 entry 版本 Check，旧扫描者不能删新实例；
- 变更提交、合并提交和 truncate 交错时，至少有一侧能提供可读的 part/intention/outdated 证明。

目前没有新的确定性逻辑错误，但应在第 8 条最终验收中加一次可控的 Keeper ZNONODE/删除交错测试；不能只靠 4 万行数据和最终校验和通过来证明这条并发协议。

## 三、第 8 条：`waitForStructureChange`

### 必须改：通知没有真正放在锁内

当前实现：

```cpp
publishReplicaMetadataVersion(...);
{
    std::lock_guard lock(mutex);
}
changed.notify_all();
```

注释说“在 `mutex` 下通知，等待方不会丢通知”，但实际锁在离开空作用域时已经释放，`notify_all()` 在锁外执行。这是实现和设计合同不一致，必须改为在持锁作用域内完成通知，或明确使用正确的 predicate/序列号协议并证明没有丢唤醒。

典型危险窗口是：

1. 等待方在 `mutex` 下读到旧版本；
2. 通知方发布新 metadata，取得并释放 `mutex`；
3. 通知方在等待方真正进入 condition-variable wait 前调用 `notify_all()`；
4. 等待方随后睡到 200ms 轮询才醒，甚至在其它错误实现下睡到 deadline。

当前 200ms 轮询降低了影响，但不能用轮询掩盖“声称锁下通知、实际锁外通知”的错误。建议直接把 `changed.notify_all()` 放进已持有 `mutex` 的作用域，并确认所有 `changed` notifier 都遵循同一合同。

### 其它等待逻辑

以下部分方向正确：

- 等待前触发 parts updater；
- 持 `mutex` 先检查本地 metadata version，再等待；
- 每次最多 200ms，期间检查 `shutdown_prepared_called`、`shutdown_called`、partial shutdown、取消和超时；
- `flushAndPrepareForShutdown`/`partialShutdown` 调 `notifyShutdown()`；
- 超时时读取 Keeper 版本和未完成 ALTER，输出诊断信息；
- 当前路径在 metadata Check 拒绝时尚未发送发布 multi，超时消息“这个分片没有提交”有代码依据。

实现时仍要核：`applyStructureVersion` 的所有成功/失败/被 KILL/会话失效终点是否至少由 200ms 轮询覆盖；如果将来新增 notifier，必须持锁通知或使用明确 predicate。

## 四、第 4 条：startup 两次取 server-wide threads

### 结论：偏离可接受，不要求改成 shared_ptr

当前 startup：

1. 开头调用 `getPartsKillerThread()`/`getSnapshotCleanerThread()`，确保服务器已停机时先抛 `ABORTED`，且表还没启动其它线程；
2. 启动并等待 restarting thread 首次激活；
3. 检查 `shutdown_called`，停机则不登记；
4. 再次取得两个 server-wide thread 并登记。

这和原计划“持有第一次引用到最后再登记”不同，但报告给出的生命周期理由成立：`ContextSharedPart::shutdown` 会移出并销毁这些线程，跨越首次激活等待保存引用有悬空风险。因此不应为了消除第二次 getter 而把普通引用改成仅为此用途的 `shared_ptr`，那会扩大官方文件/CLOUD 挂接改动。

需要保留两点：

- 第二次 getter 抛 `ABORTED` 时，startup 必须不再继续登记/启动回调；当前调用链应确认异常由 shutdown 合同接住，而不是变成新的 fatal；
- `restarting_thread` 在该窗口已启动时，shutdown 必须能按既有顺序停掉它；当前计划把这一点列为推断，建议补一次“首次激活等待中开始停机”的测试或至少核日志。

就当前代码审查而言，这个偏离是**建议测试，不是必须改**。

## 五、第 1、7、10 条

### 第 1 条组件名：放行

范围比计划多，但方向正确：入口、线程池 lambda、析构、cancel、release intention、HTTP endpoint、独立程序都补了线程内组件名。用 `enforce_keeper_component_tracking`、`abort_on_logical_error` 验证空组件为 0，属于官方已有机制，不是自造。

本轮测试中首次又发现 `SharedMergeTreeSinkPatch` 析构等遗漏，再补后宽范围空组件 0，说明验收方式有效。后续全量仍需完成；宽范围 109 个串行测试尚未全部结束，不能把当前 1461 个结果写成全量通过。

### 第 7 条 RESTART REPLICAS：放行

删除无限等待，返回只代表重启尝试完成、表可能仍只读，和 RMT 的“不等后台激活”一致。03920 被事务不支持挡住，不能据此判断第 7 条失败；独立无副本节点复现 0.15 秒返回并保持只读，证明核心路径有效。

第 9 条主动重启 Warning 仍未修，本批 01267 等失败归第 2 批是正确分类，不应在本批顺手吞掉日志。

### 第 10 条 local PlacementInfo：放行

构造函数不再读取可用区，改在 start 前置读取，且已 grep 确认没有其它提前读取点。local 现在报 `BAD_ARGUMENTS` 而不是 `LOGICAL_ERROR`，符合“local 不支持 SMT、但不能以内部错误退出”的目标。不要把这项扩展成让 clickhouse-local 支持 SMT。

## 六、官方接续与自造判断

- 组件追踪、RMT 来源版本推迟、RMT 的 restart 不等激活、官方 Cloud 引擎转换边界、`ABORTED` 错误码和 `PlacementInfo` 初始化约束，都有官方痕迹可接续；当前没有发现另造同层机制。
- truncate 的 `parts_changing` 是 SMT 自己协议上的安全补洞，没有公开 SMT 完整实现，应继续标为推断，并用交错测试证明。
- INSERT 条件变量等待和 200ms 轮询是本项目实现；使用现有 `lock_acquire_timeout`、不加新设置符合做减法，但不应称为 RMT 公开行为。
- startup 两次取线程是为适应现有 Context 线程销毁生命周期的本地实现选择；目前没有证据需要改公共接口成 `shared_ptr`。
- 官方文件仍只改此前自己的 CLOUD 块，未发现超出认可清单的公共官方逻辑改动。

## 七、未覆盖项分类

- **必须先修**：`applyStructureVersion()` 把 `notify_all()` 放到真正持有 `mutex` 的作用域内，并重跑第 8 条等待/停机测试。
- **建议补测**：startup 首次激活等待中停机后第二次 getter 抛 `ABORTED` 的路径；truncate 的可控 ZNONODE 交错；第 1 条剩余串行 stateless 测试。
- **本批已知未完成**：第 9 条主动 RESTART Warning、第 4 条 ABORTED 客户端窗口的确定性复现、stateless 全量和 cloud-full 全量；这些不应冒充本批已验收。

## 最终裁定

- 第 1 条：放行；
- 第 4 条：放行，startup 两次取线程偏离可接受，建议补停机窗口测试；
- 第 7 条：放行；
- 第 8 条：**必须改**，修复真正的锁内 `notify_all()` 后再放行；truncate 补洞方向可接受；
- 第 10 条：放行；
- 总体：**必须改**，唯一确定阻塞是第 8 条通知锁作用域错误。
