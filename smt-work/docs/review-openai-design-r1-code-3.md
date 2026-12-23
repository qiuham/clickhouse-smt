# design-r1 第 3 轮代码独立审查

仅审 `b1bbaa5d7..04624bf12 -- src`，9 个文件，+51/-36。S = `src/Storages/StorageSharedMergeTree.cpp`，U、P、L、R、M 分别是 `src/Storages/SharedMergeTree/SharedMergeTree{PartsUpdater,SinkPatch,LightweightUpdate,RestartingThread,Mutations}.cpp`。静态推演，未编译、未跑测试、未连 pod。

## 必须改

### M1 按需加载迟到时，本机可能根本没有 Outdated 可挡

S:2062–2077,2194–2206；U:691,746–758,802–823,833–837,876–880,900–908,1020–1027,1042–1046。上轮 M3 的原时序（B 先装成 Active 再转 Outdated）已挡住。下面改成 B 从来没有装过 X。

1. B 缺 X，协调者已选 X。分布式读在 B 上查到 Keeper 记录，U:1042 已把对象加载完，停在 `guard->finish` 前。此时 fetches 仍是 loading，工作集中没有 X。
2. A 执行 DROP PART X，Keeper 删除活动记录，暂缓物理清理。让 B 做一次强制同步。X 不在 wanted，也不在本机 Active，故没东西要移出，**不会产生 Outdated**。同步不需要等待这个不在 wanted 的 fetch；U:900–908 也跳过 loading。B 成功应用含 DROP 的视图。
3. B 的旧读继续，U:1023 直接调用 switchSharedParts。既没有同名 Active/PreActive，也没有 Outdated，S:2071 的新条件完全不执行。X 被加成 Active。此时另开普通 SELECT 能读到已同步删除的行，直到再追一轮。不是老查询能不能看旧快照的问题。

改法：不能把存在 Outdated 当作删除的唯一证据。按需读只供当前查询使用，或走能与分区切换串行、核对目标记录及已应用删除进度的安装入口；无法证明仍可安装则让查询重试。跨代 INSERT 的 S:2156–2157 也要用相同规则。无需另建 Keeper 协议。

### M2 更新器核了补丁分区，却没核决定补丁可见性的原分区

U:715–758,827–855,1183–1208,1244–1246；S:2068–2077；`SharedMergeTreePartitionCommands.cpp:976–986`；M:648–656。与 M1 不同，这里只用正常更新器，且确实有 Outdated。

1. 原分区 p 有未物化补丁 X，补丁分区为 q。B 的同步计划 T1 判断 p 无删除范围，q 要 X。加载完 X、放入 fetches 后停在切换 q 前。
2. B 的另一次同步 T2 复用已加载的 X 并转 Active。A 做 DROP PARTITION p，先不跑删除范围缩减任务。该 multi 在 **p** 下创建删除范围，不改 q 的记录或 stat。
3. B 的 T3 追上 DROP。U:718–743 按 p 的范围判定 X 被覆盖，把它转为 Outdated。保留较长 old_parts_lifetime。T1 恢复，在 U:840 只比较 q，仍相同。U:855 即使 to_replace 为空也传非空指针；补丁分区没有覆盖 X 的 Active 合并件，S:2071 放行，摘掉 Outdated 并将 X 重新装为 Active。
4. 已被 DROP 排除的补丁重新进入本地活跃补丁集合，M:650,655 会重新带入查询快照和结构版本下界。此处不声称单凭补丁就能复活原表行。`all_verified` 只在切换后看 T1 自己的旧快照，不会撤销切换。

改法：补丁计划保存计算 wanted 时所用的原分区状态（包括不存在），切换时在同一次视图检查里同时验证 p 和 q；原分区变化或不完整就重排。不要把“调用者是更新器”直接当成已核对全部依据。

## 建议

### S1 同步返回值与整轮已应用的判据分开了

U:277–285,303–307,473–475,872–880,1250–1253；R:285–288。① 强制同步完成第一阶段，释放 update_mutex；② 另一轮公布新 listing，已有分区尚未验证；③ 原同步才 makePlan。此时 complete 可以为真、all_verified 为假，finishCatchUp 不推进水位，但 catchUpLocally 仍返回真。直接后果是强制同步可以报成功而没有给该计划盖已应用标记。前一轮本身可能已经足够满足请求，不把它推成必然错读。建议让同步明确绑定自己完成的快照，或者统一用实际应用结果决定是否重试。

## 其余增量复核

- 上轮 M2 的窗口：M:429–451 不再消费 was_away，R:285–288 在装件后才清，第二次换历史仍核 removed。S:2116–2131 先取较大轮号再递增恢复计数；U:872–878 能挡上轮 M5 的中间快照开门。U:806–821 见 wanted 只有 PreActive 时整分区推迟，原 M4 不再假成功。
- L:232–235,285–293 已重查只读，先 makeQueryContext 再清缓存，与 MergeTreeCommitOrderSource 现成用法一致。P:201–206,448–457 在结构保护冲突重读时能区分节点换代和版本前进。未把已明确接受的并发换号语义再列问题。
- `SharedMergeTreeInterserverEndpoints.cpp:430–447,584–595,644–655` 去掉请求方在线缓存判断后，仍核应答方代号、记录 czxid 和结构版本；S:1890,1959–1964 接收方复核本地记录。未发现仅由去掉该缓存判断引入的错误时序。:641 注释仍写检查 cached replica set，可同步删去这半句。
- 本轮未见需要照搬 RMT 复制队列或另建协调协议的地方。`git diff --check` 通过，仅代表差异格式。

不放行

