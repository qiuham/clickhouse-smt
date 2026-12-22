# 第 7 步 FREEZE 最终裁定（2026-12-17）

**接受照基类实现，但必须补测边界；撤回“默认 SUPPORT_IS_DISABLED”的坚持。**

核对结果：
- `MergeTreeData.h:1112–1135` 的 `freeze*/unfreeze*` 是非虚基类接口，`MergeTreeData::alterPartition()`（`:8824–8845`）直接分派；SharedMergeTree 没有替代挂接点。
- `MergeTreeData.cpp:11662–11772` 是官方 FREEZE 实现；唯一明确的 `SUPPORT_IS_DISABLED` 是 zero-copy 专项（`:11689–11691`），不是 SharedMergeTree/S3 盘通用禁用。
- 官方 FREEZE 测试中 `01417_freeze_partition_verbose*.sh`、`03612_freeze_partition_parallel_verbose_zookeeper.sh` 没有 `no-shared-merge-tree` 标签；agy 列出的若干编号中部分并非 FREEZE 测试，不能全部作为依据，但这两个有效样例足以说明公共测试路径没有普遍排除 Cloud。
- 基类文档明确 `shadow/<increment or WITH NAME>`，公开盘接口负责目录/硬链接；`DIRECTORY_ALREADY_EXISTS` 是合法冲突结果，不是数据错误。共享盘无名自增号碰撞应记录并测试，不能另造协议。

最终做法：照基类 FREEZE/UNFREEZE，不重写 shadow 布局；补测两副本无 `WITH NAME` 的碰撞、`WITH NAME` 并发、UNFREEZE 引用计数和共享对象仍可读。报告中明确这是基类行为，碰撞按官方 `DIRECTORY_ALREADY_EXISTS` 返回，不把它包装成 SMT 私有成功语义。