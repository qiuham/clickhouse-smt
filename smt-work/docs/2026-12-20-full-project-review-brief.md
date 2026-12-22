# 全项目官方路径审查（第 1–13 步 + stateless 修复全部完成后）

仓库：/home/ham/work-clickhouse-smt/ClickHouse-official，分支 smt-official，HEAD 66c851b3b。
官方起点：6e37833a4（ClickHouse 26.8 antalya）。`git diff 6e37833a4 HEAD`：132 个文件，+26701 -11。
- 改了官方原有文件 32 个（+957 -11）：`git diff --stat --diff-filter=M 6e37833a4 HEAD`
- 新增 100 个文件（SMT 本体、Keeper 盘、garbage cleaner 等）：`git diff --name-only --diff-filter=A 6e37833a4 HEAD`

## 用户的要求（原话）
- “发现明明有官方路径可以走但是没有走的 都全部修正 不要自己造各种补丁”
- “理论上应该smt也是用这些挂载点和方法 应该不会对原始文件大改对吧 如果我们有大改或者是明明有官方方案能用但是自己写的 全都修正”
- “这种被删了的如果推断出来的 那可以的 不要那种官方明明有设计但是自己乱写的就行”
- 全部照官方 SMT 设计复刻：不比官方保守，也不比官方复杂。

## 审三方面
1. 代码逻辑漏洞、边界情况。
2. 官方有痕迹（CLOUD 块里的调用处、设置名和说明、ProfileEvents/CurrentMetrics、错误码和报错原文、故障点、system 表列、官方测试和文档、changelog）能推测或接续官方 cloud 做法的地方，我们有没有自造。
3. 照搬 RMT 或 MergeTree 的做法，是否不符合 SMT 自身逻辑而做歪了。SMT 要点：共享存储、副本之间不互拉数据；没有复制日志和复制队列；虚拟分片视图、分片按需加载；合并和变更靠 Keeper 意图节点认领；表结构版本异步生效（parts updater 执行 applyStructure）；s3_with_keeper 盘。

## 顺序和重点
1. 先逐行审 32 个官方原有文件的改动。每一处回答：这是官方被删内容的推断补回（依据是什么），还是我们自造？自造的，官方有没有现成挂接点可用？重点：InterpreterCreateQuery.cpp（+304）、Context.cpp（+171）、DataPartStorageOnDiskFull.cpp（+75）、InterpreterSystemQuery.cpp、registerStorageMergeTree.cpp、ReadFromMergeTree.cpp、ReadFromObjectStorageStep.cpp、Iceberg/Compaction.cpp、StorageTimeSeries.cpp。
2. 再审新增文件：按组件挑“官方有痕迹但我们没照着做”和“照搬 RMT 做歪”的地方。不要求逐行，但每个组件至少过一遍对外接口和核心流程。
3. 已登记、用户已知的偏离不重复报，除非你认为登记理由不成立：docs/2026-12-16-deviation-fix-list.md、2026-12-17-deviation-fix-report.md、2026-12-17-deviation-steps5-7-fix-report.md、2026-12-18-deviation-steps8-10-fix-report.md、2026-12-19-step13-final-report.md 第三节、2026-12-19-stateless-fix-plan.md 第七节。

## 输出
- 每条：文件:行号；属于哪一方面（1/2/3）；官方依据（原文出处）或 RMT/SMT 逻辑的依据；建议改法；严重度（必须改 / 建议 / 只登记）。
- 推断的写“推断”，没核实的写“没核实”。
- 只读，不改代码，不编译。报告写到 docs/review-<你的号>-full-project-1.md。
