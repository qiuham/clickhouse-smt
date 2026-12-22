# 第 7 步 FREEZE 分歧回应

**结论**：**不接受** openai 报 `SUPPORT_IS_DISABLED`，**坚持照基类启用 FREEZE / UNFREEZE**（与官方 SMT 行为一致）。

**官方痕迹证据**：
1. **接口与开关**：`MergeTreeData.h:1112-1132` 的 `freeze*/unfreeze*` **均非虚函数**，在 `MergeTreeData::alterPartition`（`MergeTreeData.cpp:8821-8845`）直接分派；官方仅对 zero-copy 报 `SUPPORT_IS_DISABLED`（`MergeTreeData.cpp:11689-11691`），SMT 用 Keeper 盘硬链接引用计数、不走 zero-copy。
2. **官方测试**：`00952_part_frozen_info.sql`、`01325_freeze_mutation_stuck.sql`、`01414_freeze_does_not_prevent_alters.sql`、`01417_freeze_partition_verbose{,_zookeeper}.sh`、`03611/03612_freeze_partition_parallel_verbose*.sh` 等 **7 个官方 FREEZE/UNFREEZE 测试均无 `no-shared-merge-tree` 标签**（仅 `04046_unique_key_ddl.sql` 因 UNIQUE KEY 标了该标签），说明官方 Cloud CI 在 SMT 上照常跑基类 FREEZE（含命名与未命名）。
3. **官方语义**：`docs/reference/statements/alter/partition.mdx:215` 明确 `FREEZE` 不复制；若强行报 `SUPPORT_IS_DISABLED`，会直接违背官方行为并导致上述官方测试失败。

**安全性与最小安全方案**：
- `shadow/<name>/<path_on_disk>/<part>` 本身已在表外 `shadow/` 目录；`MetadataStorageFromKeeper` 硬链接有对象引用计数，`Unfreezer` 走 `removeRecursive` 只减计数，不会误删工作集或其它快照仍在引用的对象。
- 唯一边界是无 `WITH NAME` 时多副本各读本地 `shadow/increment.txt` 撞 `shadow/1/`：`Backup.cpp:146-149` 已有非空目录检查直接抛 `DIRECTORY_ALREADY_EXISTS`，不会静默覆盖或毁坏已有快照；同名 `WITH NAME` 跨副本 UNFREEZE 属于用户显式共名。
- **最小安全方案**：直接走基类、不改官方文件也不自造命名/锁协议；第 7 步测试验证 `FREEZE` / `UNFREEZE` 在 Keeper 盘上的硬链接保活、引用计数回收与重复目录名报 `DIRECTORY_ALREADY_EXISTS` 即可（附注：`Freeze.cpp:143` 的 `SYSTEM UNFREEZE` 只扫 `store`/`data`，不影响 `ALTER TABLE UNFREEZE`）。
