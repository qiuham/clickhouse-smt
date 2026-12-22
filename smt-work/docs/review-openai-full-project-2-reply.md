# 对 `review-openai-full-project-2.md` 必须改项的回复（2026-12-20）

## 1. `SharedMergeTreeMergeMutateTask.cpp:156-184`：source_records 回退

**撤回“必须改”。**

用户指出的行号和控制流核对成立：报告把 `SharedMergeTreeMergeMutateTask.cpp:156-184` 锚错了，相关来源版本代码实际在约 `:198-221`。

具体核对后的控制流是：

1. `StorageSharedMergeTree::readIntentionState`（约 `StorageSharedMergeTree.cpp:2171-2176`）在来源记录不存在、分区实例/czxid 不同、或 `locked_by` 不是该意图时，不能把该意图作为正常认领结果返回；
2. `SharedMergeTreeMergeSelectingTask.cpp:763-767` 只有在所有 `source_versions >= 0` 时才算认领成功；
3. 接管路径 `:853-854` 要求 `all_locked`，否则放弃并释放；
4. 因而正常进入 `SharedMergeTreeMergeMutateTask::prepare` 时，`source_records` 应已完整；报告所说的“缺记录时静默回退本地 part 版本”分支在正常认领合同下走不到；
5. 即使异常进入该分支，提交 multi 仍会对每个来源做 `CheckStat(czxid) + Remove`，来源实例不一致时整笔提交失败，不会直接发布错误结果。

我不能给出一个在当前认领/接管合同下让 `prepare` 读到空 `source_records`、又能继续执行并造成错误发布的具体失败序列。因此该项应从“必须改”撤回，最多保留为建议：**删除或改成显式 `LOGICAL_ERROR`/不可达保护的回退分支，避免未来修改破坏认领前提**。这不是当前提交阻塞项。

## 2. `StorageSharedMergeTree.cpp:2420-2520`：OPTIMIZE intention/outcome

**撤回“必须改”。**

我不能给出用户要求的具体失败序列：

- 两个副本的明确身份；
- 哪些 Keeper 节点在何时处于何种状态；
- 哪一行把什么状态误判成 `NOTHING_TO_MERGE`；
- OPTIMIZE 如何错误返回成功；
- 最终留下哪些未合并分片或产生何种用户可见错误。

前两轮专项审查已经针对这一块核过：

- 带 `PARTITION` 的等待按目标分区过滤；
- 不带 `PARTITION` 等全部非 patch 分区的 intention；
- FINAL 分区枚举使用 `updateFromKeeper(true)` 后的虚拟视图；
- patch、删除范围全覆盖/部分覆盖、意图与真实分片混合均已有边界测试；
- 结果未知不走确定未提交重选；
- 执行期重选受 deadline/取消/停机约束；
- 13a/14/22 节已由两家专项审查放行。

报告没有证明存在一个新的 stale/接管状态会绕过这些合同并被当成 `NOTHING_TO_MERGE` 成功。我不能用抽象的“可能交错”替代具体失败序列，因此该项应撤回“必须改”。

仍可保留为普通建议：继续保留两副本 intention 接管/结果未知故障注入，以及最终 Keeper parts、intention、锁和本地 Active parts 的一致性核对；但这不是本次提交阻塞项。

## 3. 关于报告第 7 行“未逐行审完全部 26,701 行”

这句话属实，应保留。之前报告没有逐行审完整个 `git diff 6e37833a4..HEAD`，不能把它描述成完整逐行全项目审查。

D 项列出的 7 个核心文件，我实际做的是按命令检索并阅读关键并发/异常路径和 diff 片段，**不是逐行通读**。文件总行数（执行的命令为 `wc -l`）如下：

| 文件 | 总行数 | 实际核查方式 |
|---|---:|---|
| `src/Storages/StorageSharedMergeTree.cpp` | 2958 | `rg` 定位并发/异常关键词 + 关键 diff/片段阅读；不是逐行通读 |
| `src/Storages/SharedMergeTree/SharedMergeTreeMergeMutateTask.cpp` | 607 | 同上；不是逐行通读 |
| `src/Storages/SharedMergeTree/SharedMergeTreeMutations.cpp` | 1169 | 同上；不是逐行通读 |
| `src/Storages/SharedMergeTree/SharedMergeTreeAlterMutations.cpp` | 715 | 同上；不是逐行通读 |
| `src/Storages/SharedMergeTree/SharedMergeTreePartitionCommands.cpp` | 1483 | 同上；不是逐行通读 |
| `src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp` | 1064 | 同上；不是逐行通读 |
| `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp` | 2756 | 同上；不是逐行通读 |

合计：`10752` 行。实际做过的命令包括：

```bash
wc -l <上述 7 个文件>
rg -n -i 'return nullptr|return false|NOT_IMPLEMENTED|TODO|推断' <上述文件>
git diff 6e37833a4 HEAD -- <核心文件>
```

因此，D 项不能声称“逐行过”；准确说法是“对 7 个核心文件做了关键词/差异定位并阅读关键并发、提交、结果未知、shutdown、异常路径”。这也是原报告需要更正的地方。

## 最终结论

两条“必须改”均撤回：

1. `source_records` 回退分支：撤回，最多建议删掉不可达回退；
2. OPTIMIZE intention/outcome：撤回，当前没有给出具体失败序列，且前两轮专项审查和边界测试已覆盖其主要合同。

该回复只修正审查结论和审查范围表述，不改代码。
