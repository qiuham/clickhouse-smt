# 第 3 步虚拟分片更新复审（二，2026-12-16）

**可放行。** 第六节已正确处理上轮两处核心问题：`SharedMergeTreePartsUpdater.cpp:411–418` 切换前通过 `VirtualParts::isSame()` 比较完整 `(czxid, version, cversion, pzxid)`，并拒绝 incomplete/分区出现性变化；本机提交保护已在 `SharedMergeTreePartsUpdater.cpp:287–299,349–362,434–438` 绑定 `(part_name, partition_id, partition_czxid, round)`，分区实例变化不会复用旧保护。`VirtualParts.cpp:47–59` 的集合化删除也改对。

agy M1–M4 已覆盖：分区 stat 查询分批且非 `ZNONODE` 错误不吞；不完整分区不会被第二段作决定，强制更新循环到完整或报 `UNFINISHED`；两段锁拆开，单分区加载失败不拖垮其它分区；只读表 DROP 的路径核对不再创建共享目录或严格比结构。未发现新的必须改。

官方挂点改动范围最小：`InterpreterSystemQuery.cpp` 只补 `VirtualPartsUpdate` 分派、权限和 SMT `SYNC REPLICA` 分支；`attachSystemTables.cpp` 只注册官方文档列出的两张表。五条待定仍按报告标推断/阶段边界处理，没有把空列、事件计数或 STOP 第二段语义冒充官方事实。静态复审，未重跑测试。