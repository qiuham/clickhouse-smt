# 第 7 步 FREEZE 计划裁定

**结论：不同意当前直接照基类默认放开；坚持本步不实现或明确 `SUPPORT_IS_DISABLED`，直到找到官方 SMT/Cloud FREEZE 痕迹。**

agy 的依据成立一半：`MergeTreeData::freezePartitionsByMatcher()`（`src/Storages/MergeTree/MergeTreeData.cpp:11662–11772`）确实是官方基类实现，内部使用 `IDisk::freeze`/硬链接；`Backup.cpp:133–210` 也说明目标目录和硬链接操作走公开盘接口。因此，如果 SMT 的 `IDisk` 语义与普通本地/对象盘完全相同，复用基类是结构上最少的做法。

但目前没有找到官方 SMT/Cloud 的 FREEZE 痕迹：源码、Cloud 文档、测试、changelog 和 `docs/official-sources` 没有 SharedMergeTree 专用 FREEZE 路径、快照锁、跨副本命名或 UNFREEZE 协议。当前 SMT 的 `path_on_disk` 是所有副本共用的 Keeper 盘目录；基类却从每台机器本地 `<data>/shadow/increment.txt` 生成无名 backup 名（`MergeTreeData.cpp:11669–11694`），然后在共享树创建 `shadow/<backup_name>/...`。两副本同时执行无 `WITH NAME` FREEZE 会各自得到 `shadow/1`，第二次会撞目录；更重要的是，共享硬链接/引用计数和一台副本的 UNFREEZE 会影响所有副本。

因此“基类能调用”不是“SMT 语义已证正确”。最小风险做法：本步 `FREEZE/UNFREEZE` 报 `SUPPORT_IS_DISABLED`，不自造 shadow 布局；或仅在用户明确接受边界后支持**强制 `WITH NAME`、共享唯一命名、快照锁和引用生命周期测试**，仍不能把无名 FREEZE 当官方行为。

我接受 agy 关于“不要重写基类、先核公开 IDisk 接口”的意见，但不接受“有基类实现即可默认启用”。在找到官方 SMT/Cloud FREEZE 证据前，保守关闭是更符合“只按官方痕迹、不比官方复杂”的选择。