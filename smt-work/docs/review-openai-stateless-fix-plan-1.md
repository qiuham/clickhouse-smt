# 官方 stateless 失败修复计划审查（第一轮，2026-12-19）

## 总体结论

**必须改，暂不放行这份计划直接实施。**

20 条分类大体做对了，事务“不支持”、第 6 条 `index_granularity`、第 20 条 04102、以及 RMT 改写器自身造成的失败，不应硬修 SMT；第 4 条只改前面自己加的 CLOUD 块、第 3 条先做 CHECK 查询、第 8 条区分安全修复和官方语义，这些方向也基本正确。

但有三处计划级问题：

1. **第 8 条推荐方案 A 没有证明安全，且把本副本未应用的 metadata 直接用于写入重写，可能绕过 ALTER 顺序、列删除/重命名和分区版本边界。** 不能按当前文字直接实现。应优先选方案 B 作为最小安全止血，或先补完整的官方等价证明后再做 A。
2. **第 3 条只做 CHECK 查询可以作为本批范围，但必须把它明确登记为“官方 CHECK 后台线程/自动修复未完成”，不能把 80 行查询实现写成完整 CHECK TABLE 对齐；故障点位置和锁/取消语义还需要按官方接口核实。**
3. **第 4 条 `Context.cpp` 把停机后的 `LOGICAL_ERROR` 改成 `ABORTED` 不能只凭“避免崩溃”落地，必须确认调用者不会把 `ABORTED` 当正常启动失败继续重试或吞掉；系统日志不应被 cloud_mode_engine 改写仍是必须修，停机错误分类需接官方关闭合同。**

此外，第 1 条约 25 个入口的组件名补齐、第 2/3/12/15/16/17/19 条按官方 RMT/公共 MergeTree 对照补回，原则上可以继续，但需要每批的实际 diff 和针对性测试再审，当前计划不能凭“约 N 行”直接放行。

## 一、逐条判断

### 第 1 条：Keeper 入口缺 `setCurrentComponent`

**建议：放行计划，代码实现后复审。**

根因和官方依据成立。`enforce_keeper_component_tracking` 是官方测试配置，后台线程、线程池任务、HTTP endpoint、独立 garbage-cleaner 都必须在实际 Keeper 调用线程设置组件名；只在外层调度线程设置不够，因为组件名是线程局部状态。

需要保留的边界：

- 每个真正调用 Keeper 的入口都设，而不是只给报错栈加两行；
- 投进线程池的 lambda 在线程内再次设；
- 独立程序使用稳定的短组件名；
- 不能为了测试把 `zookeeper_enforce_component_name.yaml` 永久删掉；应恢复配置并在该配置下跑验证。

这不是自造功能，是接续官方已有的组件追踪约束。

### 第 4 条：cloud mode 改写系统日志、停机 LOGICAL_ERROR

**建议：必须把计划改成两件事分别验收；改法方向可接受。**

`cloud_mode_engine` 的官方设置语义是改写用户 DDL，不应无条件改写 `SystemLog` 的内部建表。`!internal` 和 system database 排除属于必要的最小边界，改官方文件中的既有 CLOUD 块也符合“只补自己加的 Cloud 挂接”。

但停机错误码从 `LOGICAL_ERROR` 改成 `ABORTED` 不能只作为日志修复：

- 先确认 `getPartsKillerThread`/相关 Context getter 的调用者在 shutdown 中如何处理 `ABORTED`；
- 不得把它吞成“线程存在但不可用”后继续创建共享表；
- 系统日志建表应在内部查询排除后走原有本地 MergeTree 路径，停机时不再触发 SMT server-thread getter，错误码改动只作最后防线。

官方有“云系统日志单独策略”的旁证，但没有公开 SMT 私有实现；这一块仍应标推断，不要说成官方已证实的系统日志部署规则。

### 第 7 条：`SYSTEM RESTART REPLICAS` 无限等

**建议：放行计划。**

照 RMT 的 `RESTART REPLICA` 行为，命令完成一次重启尝试后返回，激活失败留给后台重试；查询线程无限等待显然不对，也会拖住同一系统查询的其它表。需要明确：

- `restartReplica` 返回时区分“重启尝试完成”和“表已激活”；
- 不把只读表报告成成功激活；
- shutdown/取消时及时退出；
- 对既有 `restart_sync`/等待语义不扩大改动。

### 第 8 条：ALTER 期间 INSERT 等本副本结构追平

**结论：当前推荐 A 必须改；方案 B 可作为本批最小改法，但要标明与 RMT 的语义差异。**

计划已经核实一个重要事实：当前“发布时检查 metadata 版本，然后等待本副本 `applyStructure` 追上”是 SMT 自己增加的协议，RMT 普通写入并不等待本地结构转换。可见官方痕迹只能证明“官方不靠这个等待”，不能证明“读最新 Keeper metadata 后立即重写分片”是安全替代。

#### 方案 A 的问题

A 直接读 Keeper 最新 `metadata`/`columns`，在 `convertToCurrentStructure` 中只解析不应用，然后按最新结构重写分片，存在至少这些未闭合边界：

1. 最新 metadata 可能跨过多个 ALTER；分片实际只需要按其 `metadata_version` 顺序转换，不能把最终结构一次性套上而跳过中间的 RENAME/DROP/类型转换语义。
2. `applyStructure` 还有 ALTER 顺序、旧分区实例、变更未完成和 mutation/patch 视图的约束；“读同一对节点”不等于拥有完整的 `AltersSequence` 和分片版本上下文。
3. 在结构 ALTER 尚未对所有副本完成时，直接发布新结构分片可能改变官方预期的“旧分片提交后由变更补转换”路径，产生另一副本无法按 metadata version 读取的分片。
4. 只读最新 metadata 的 helper 若绕过表级 mutex/结构转换序列，可能和 `applyStructure` 并发，形成读到半套 metadata/columns 或错误的本地缓存视图。
5. “别的副本已经会提交这种分片”只能说明系统需要支持旧/新版本共存，不能证明本副本写入时可以无条件选最终结构重写。

因此 A 不是 40–60 行的已证等价修复，必须先补一个完整的官方依据/不变式证明：按哪个 `metadata_version` 写、如何保证 ALTER 顺序、如何处理 DROP/RENAME、如何与 patch/变更和旧分区实例配合、结果未知如何回收。没有这些，不应实现 A。

#### 方案 B 的判断

B（增加明确上限，超时返回可重试错误）不是官方 RMT 的最终语义，但比 A 安全、改动小、不会偷偷绕过结构版本协议。推荐：

- 本批先选 B，超时使用已有的查询/锁等待取消合同，不能硬编码新的 10 分钟常量；
- 错误应是可重试且明确说明“等待本副本结构版本应用超时”，不能报告成功；
- 记录指标/日志，便于定位 ALTER 数据阶段卡住；
- 在最终偏离总账登记：SMT 仍比 RMT 多一个本地结构追平等待；
- 后续若要去掉等待，再单独设计“照 RMT 允许旧结构分片发布”的完整方案，而不是先做 A。

若用户坚持“不接受偏离 RMT”，则 A 不能直接上，应该重做为“按 RMT 的分片 metadata_version 发布/后台转换”方案，并单独审查。

### 第 10 条：clickhouse-local 过早读取可用区

**建议：放行计划，但不要把 local 建 SMT 变成支持目标。**

把 PlacementInfo 的读取延后，或在无 Keeper/无 Cloud placement 时先走正常 `NO_ZOOKEEPER`/参数错误，是合理的健壮性修复。官方明确 local 不跑 Cloud SMT，46 个改写失败不能全部算 SMT 缺陷；计划把它们登记为官方跳过是成立的。

要特别避免：

- 构造函数里任何其它成员仍提前读取 PlacementInfo；
- 延后后在 `start/run` 又抛 `LOGICAL_ERROR`；
- 把 clickhouse-local 变成能运行共享表的承诺。

### 第 2 条：非 FINAL OPTIMIZE 看不到刚写分片

**建议：放行计划。**

官方 RMT 先拉取/刷新队列再选择，并且 OPTIMIZE 有重试；SMT 的非 FINAL 分支只拍一次过时 virtual-parts 视图，和无标签测试的预期不符。改成 FINAL 同样先刷新，并按 RMT 的 `NOTHING_TO_MERGE` 与其它冲突区分重试是合理的。

重试不能把真正的权限、结构变化、表被删错误吞成“继续”；必须有总超时和 shutdown/取消检查。第 20 条 04413 合并到此条复跑是合理的，但仍需检查合并结果顺序，而不是只看分片数。

### 第 3 条：CHECK TABLE

**建议：本批查询部分放行，整体计划必须改范围表述。**

官方 SMT 专属故障点、更新日志和测试注释都明确存在不同 CHECK 路径，因此实现 `getCheckTaskList`/`checkDataNext` 不是自造。逐分片检查、分区/分片/整表过滤、可重试 Keeper 错误透传、表关闭报 `ABORTED`，方向正确。

但当前计划需要补：

1. `checkDataNext` 的任务状态、取消、分批和结果聚合要照 `IStorage`/RMT 合同，不能一次性把整表所有分片塞进一个任务；
2. `require_checksums`、投影检查、坏分片错误码和 `CHECK TABLE ... ASYNC`/同步语义要逐项核；
3. 两个官方故障点的位置不能仅写“推断”，必须在对应 `checkData` 调用前/后按 failpoint 定义验证；
4. “不自动 DETACH”是本批选择，可以保留，但要明确这不是完整 `SharedMergeTreePartCheckThread`；
5. 后台 `SharedMergeTreePartCheckThread`、lost-forever 保护和自动修复必须登记后续依赖，不得把本批 CHECK 通过写成完整官方 CHECK 能力。

### 第 5 条：混合 ALTER 注释/设置丢失

**建议：有条件放行。**

照 RMT 在 Keeper 写入前本地保留 comment/settings 的做法，有官方代码可接续；但计划自己也指出“结构从 Keeper 生效时不能再覆盖本地注释”，这必须先核清。需要测试：

- comment + column；
- setting + column；
- 多副本、重启后 `SHOW CREATE`/system.tables；
- Keeper metadata watch 后本地 comment 是否仍保留。

没有这几个不变式前，不能简单复制 RMT 25 行。

### 第 6 条：`index_granularity` 不拒绝

**建议：不修，登记为官方行为。**

官方 CLOUD 块明确 `isSMTReadonlySetting` 对 `index_granularity` 允许修改，并注明 SharedMergeTree 的每个 part 带自己的 granularity。这里不存在“SMT 比官方保守/漏修”的问题，强行改回 READONLY 反而偏离官方。

### 第 9 条：RESTART REPLICA 原地重启 Warning

**建议：有条件放行。**

查询线程主动 restart 和后台会话失效重启应区分日志级别，这个目标合理。但不要为了测试静默所有只读激活问题：主动命令可 Debug/Info，后台失败仍 Warning，并且错误/状态要保留给 `system.replicas`。需要和第 7 条一起核 shutdown、取消和重启代数。

### 第 11 条：ADD/MODIFY STATISTICS 重复

**建议：放行。**

`removeImplicitStatistics` 是官方 `MergeTreeData::checkAlterIsPossible` 的直接既有步骤，补在 Shared ALTER 检查前是最小、明确的官方接续。

### 第 13a：REPLACE granularity 检查

**建议：必须先改边界，再放行。**

照 RMT 调 `canReplacePartition` 有依据，但计划的“本地没加载就退回表级判据”是自造 fallback，可能把一个本应拒绝的混合粒度来源放行。应：

- 读共享 Keeper 元数据/分片描述，不能只看本地 loaded parts；
- 对每个实际参与替换的来源分片做等价 granularity 检查；
- 无法证明来源完整时直接报错/重试，不退回一个较弱的表级判据。

### 第 13b：MOVE 目标反压

**建议：放行。**

RMT 和普通 MergeTree 都有 `delayInsertOrThrowIfNeeded(..., true)`，目标表 MOVE 复用该保护有清晰官方依据。要确保调用发生在跨表复制/提交前，失败不留下半发布状态。

### 第 13c：OPTIMIZE DEDUPLICATE 投影检查

**建议：放行。**

RMT/MergeTree 都有相同拒绝条件；复制到 SMT 的本地检查是最小接续。设置为 IGNORE 的分支也必须保持官方语义，不要一律拒绝。

### 第 14 条：同步 OPTIMIZE 把内部中止抛出

**建议：必须改方案，不能直接照当前枚举处理。**

把字符串改成枚举是对的，但“`IntentionLost` 且分区被删除范围覆盖就当完成”需要证明：

- 是当前 OPTIMIZE 自己的意图，不是另一个任务的意图；
- 删除范围确实覆盖原来源且已按实例收尾；
- 结果没有已经提交但本地未见的可能；
- `StructureChanged` 重试不会重复发布或使用旧分片对象。

官方 RMT 的 OPTIMIZE 主要是日志队列异步处理，不能直接把 RMT 的“不向用户抛内部中止”套到 SMT 的同步直跑任务。建议先把“内部中止不泄漏为成功”合同和结果未知处理写清，再实现；不能简单把所有 ABORTED 吞掉。

### 第 15 条：DETACH/ATTACH 分片 metadata version

**建议：原则上放行，但必须先核第 12 步/既有格式合同。**

官方注释直接支持：detached part 不能被当前表 metadata version 覆盖，应保留分片自身版本。给 detached 目录写 `metadata_version.txt`、attach 时取文件值与当前表版本的安全边界，方向正确。

必须确认：

- SMT 当前是否声明 `storesMetadataVersionInPartAttributes()`，以及 `metadata_version.txt` 是官方可加载格式还是自造文件；
- blobs.list/逐文件两种格式都能保存该版本；
- DETACH 结果未知、ATTACH 失败和同名新锁不会错写版本；
- RENAME 链已被清理时不能承诺恢复旧列名，需明确错误而非读错数据。

### 第 18 条：ATTACH 后 Error 级日志

**建议：放行计划，但只改日志级别/错误分类。**

副本不在 Keeper 时表只读是官方/两边一致语义，SMT 与 RMT 的差异在日志级别。Keeper 连接失败仍应 Error；明确的副本不存在/UUID 不匹配才 Warning。不要把异常吞掉导致表状态不透明。

### 第 12 条：STOP MERGES 后 mutation 视图滞后

**建议：放行，但测试必须分开“视图刷新”和“停止分配”两种语义。**

建 mutation/kill 后同步更新本地 mutation 视图、`SYSTEM SYNC REPLICA` 拉取 mutation，和 RMT 的 `pullLogsToQueue/updateMutations` 有官方接续。官方 cloud 可能对 STOP MERGES 有额外设置要求，因此不能把这一修复写成“STOP MERGES 已完整对齐”；它解决的是可见性，不改变后台分配是否停止。

### 第 16 条：part_log 计数和失败记录

**建议：放行计划。**

RMT/MergeTree 的 `ProfileEventsScope`、计数快照、投影时间和失败 part_log 都是直接官方路径。注意异常路径只写一次失败记录，不能和上层 catch 重复写；计数快照要在任务正确生命周期内抓取。

### 第 17 条：系统表字段

**建议：分项处理。**

- 03286 初始化 serialization hints：可放行，但必须在首次完整 part 加载后、锁保护下只做一次，不能每次更新清空已有提示。
- 04518 `startStatisticsCache()`：可放行，照 RMT/MergeTree startup；要确认 Shared 表的 cache 生命周期和 shutdown。
- 03526 移到第 15 条：合理，但在没有真实链式 rename 复现前不要把它定性成纯显示问题。
- 04626/04627 随第 16 条：合理。

### 第 19 条：`parts_in_progress_names`

**建议：必须先补状态不变式，再实现。**

照 RMT 填充字段有依据，但不能只建一个字符串集合：

- prepare、commit、异常、接管、取消和析构都必须成对登记/注销；
- 同一分片被多个 mutation/merge 任务处理时要按操作 ID 或版本区间区分；
- 查询结果不能在任务已经提交但 cleanup 还没做时长期残留；
- 与 KILL mutation 的状态读取必须同一把锁/快照。

计划提到作用域守卫，方向对；实现前补并发测试（任务被接管、被 KILL、结果未知）。

### 第 20 条：04102 / 04413

**建议按计划处理。**

04102 是 SharedEngineReplacer 随机路径碰撞，不能修 SMT。04413 可随第 2 条重跑，但若第 2 条修完仍失败，要单独检查排序稳定性，不能永久归因 OPTIMIZE 视图滞后。

## 二、事务不支持的判断

**建议：不修，改登记，判断成立。**

计划对原报告的更正是正确的：

- 故障点实际落在普通 `MergeTree::mutate`，不是 SMT 事务实现；
- 官方测试明确写了 `Transactions are not supported for SMT`；
- `IStorage::supportsTransactions()` 默认 false，RMT/SMT 没有覆盖；
- 相关 attach transaction 测试带 `no-shared-merge-tree`。

不能因为故障点名字带 `shared_merge_tree` 就反推 SMT 支持事务。01168 等应归官方不支持/跳过，不是本计划的修复项。

## 三、第 6 条和第 8 条用户问题

### 第 6 条

**不修站得住。** 这是官方允许的行为，不是失败修复。

### 第 8 条

**推荐选方案 B，不选当前方案 A。**

理由是：A 的“读最终 Keeper metadata 直接重写”缺少官方痕迹，也缺少 ALTER 顺序、分片 metadata version、旧结构读写、patch/变更和结果未知的完整证明；它可能比当前问题更危险，属于自造复杂机制。B 虽然不是最终 RMT 语义，但至少不改变发布结构协议，能避免 10 分钟无限等待，并把差异明确登记。后续如要完全照 RMT，应重做成“允许旧结构分片提交，后续按分片版本转换”的完整方案，不是采用 A。

## 四、官方文件改动判断

计划只改两个官方文件中此前我们自己增加的 CLOUD 块：

- `InterpreterCreateQuery.cpp`：排除 `internal` 和 system database；
- `Context.cpp`：停机后的 SMT 线程请求改为可控的 `ABORTED`。

**范围原则上可接受，但第 4 条必须先补调用者合同和停机测试。** 不应改官方的 `CloudPlacementInfo.cpp`，不应为了 local 测试把官方 Cloud 行为改成支持 local，也不应把公共 RMT 逻辑改成 SMT 特判。

## 五、最终裁定

- 总计划：**必须改**；
- 事务不支持：不修并登记，判断正确；
- 第 6 条：不修并登记为官方行为，判断正确；
- 第 8 条：当前方案 A 必须撤回或重做；推荐方案 B 作为最小安全修复，并登记暂时偏离 RMT；
- 第 3 条：本批 CHECK 查询可做，但必须明确不是完整 CHECK 后台线程/自动修复；补任务分批、取消、故障点和同步语义核验；
- 第 4 条：官方文件改动范围可接受，但停机错误码改动需补调用者合同和测试；
- 其余条目按上面的“放行/建议/必须改”分批实现，每批代码仍需单独审查；不能把本计划当成 330 行整体直接执行。
