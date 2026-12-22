# 全项目修复第 1、2 批代码复审，第 2 轮

**结论：代码放行，必须改 0 条。** 上轮双方的阻塞均已解除。建议补强 F1 和 step12 的观测条件；step12 首跑 68/2、重跑 70/0，不能判定首跑原因，也不能据重跑通过认定没有时序影响。F9 不在本轮。

基于 `smt-official` HEAD `66c851b3b`。上轮已逐行读取 1430 行，本轮以两份完整导出文件的 `diff -U1` 逐项核新增、替换和删除，再查工作树调用方、两份首审、计划第十五节及测试脚本。`git diff | cmp - ../docs/2026-12-20-fix-batch12-r2.diff` 一致（1581 行、20 文件、+714/-136），`git diff --check`、两个脚本 `bash -n` 通过。未编译、未执行集成测试或 TSan。运行数字均来自计划:232-238，不是本轮重跑。下文 SMT 文件位于 `src/Storages/SharedMergeTree/`；测试在仓库同级 `test/`。

## 一、逐项复核第十五节

| 项目 | 判断 | 源码、触发条件及三方面核对 |
|---|---|---|
| 1. F3b，openai M3 / agy M1 | 放行 | `SharedMergeTreeSink.cpp:1103-1119` 负值先归零，按 UInt64 上限扣会话毫秒、除 1000 再减 60，超界直接不删；等于界限也不会乘加溢出。`ZooKeeperArgs.h:49` 会话超时是 Int32，`ZooKeeperArgs.cpp:47` 拒负，故上限减 60 不下溢。正常 Keeper ctime 是非负毫秒，最大值减各 ctime 安全。Int64 最大设置不再误关最新桶。沿用 RMT 最新节点时间，未改 SMT 关桶 CAS 或结果未知判据。 |
| 2. F20，agy M2 | 放行 | `SharedMergeTreeMergeMutateTask.cpp:115-130` 先注销、reset 再 try trigger，取消、析构、正常完成共用这一处。`SharedMergeTreeMutations.cpp:699-703` 释放状态锁后才调度。调度异常只记日志，不从 noexcept 逃出，原周期仍会刷新，无新增线程。 |
| 3. F1，openai M1 | 放行 | `src/Interpreters/Context.cpp:6627-6688` 主锁内判断配置、按主锁→池锁摘池，官方 helper 抛出且配置变动时 reset 主指针再抛。原 A 已关闭而 B 创建失败，后续 `:6208-6219` 从当前 B 配置创建，不再走 `:6246` 复制 A 参数；回 A 时主指针为空或代表 B，均会摘掉 B 槽。`：6283-6316` 获取配置与取池锁无回填空档，新建成功才 ++generation。默认 Keeper 盘和表的池连接恢复路径一致。该证明指同一 Keeper 数据集切入口，不涉及独立集群迁移。 |
| 4. F20/F8，openai M2 | 放行 | `SharedMergeTreeMutations.cpp:910-932,1030-1038` 锁内算连续前缀、锁外保留不可变 entry 和 node_version，原有 keep、ALTER 最低版本及版本化 Check/Remove 未放松。用 mutex 正确，详见下节。 |
| 5. F20，openai 建议 1 | 放行 | `SharedMergeTreeMergeMutateTask.cpp:244-265` 传全部 mutation_ids；`SharedMergeTreeMutations.cpp:508-529,680-697` 在同一锁下逐一核存在、未完成、未 KILL 后才登记。若更新先赢，迟到任务 ABORTED，`:190` 不登记成变更失败；若登记先赢，`:353-365` 看到在途任务，取消后再刷新。尚未被本机观察的远端 KILL 仍由提交时 `MergeMutateTask.cpp:418-421` 条目版本拦截，不把本地锁当跨副本证明。 |
| 6. F6，openai 建议 2 | 放行 | `src/Storages/StorageSharedMergeTree.cpp:975-990,1003-1016` 抢到 flush_and_shutdown_mutex 后再次检查两个标志，停机先 reset、启动后抢到锁的反例不再订阅；反向由同锁 reset。保留官方 RMT try_lock，不在锁内等首次激活。 |
| 7. F18，openai 建议 3 / agy S3 | 放行 | `SharedMergeTreeMergeMutateTask.cpp:299-312,603-644` 仅确定提交且本地 commit 成功的非 mutation 填缓存。CommittedByRead、回退重新加载、mutation 都不进；异常记日志后继续成功 part log，不重新发送 multi。与 `MergeFromLogEntryTask.cpp:408-409,497-508` 以及 `MutateFromLogEntryTask.cpp:308` 的差别一致。共享盘没有套用 RMT 下载流程。 |
| 8. agy S1/S2 | 放行 | `Context.cpp:6634-6649` SCOPE_EXIT 比主锁先声明，析构在锁外，每个会话单独 try/catch，一个失败不跳过后续关闭。`SharedMergeTreeSink.cpp:1146-1158` 非 OK 先置 all_removed=false，空响应不取下标，也不按已清空删桶；下个批次仍查关闭实例。硬件异常由 `OutdatedPartsQuorumThread.cpp:420-429` 记录、下轮重新列。 |
| 9. 补测试，openai 建议 5 | F16 覆盖成立；F1 有区分力但有假通过路径；F11 仍未命中 | 详见第三节。F11 不新增故障点、F5 指标漂移按计划:223 登记，未把二者算成修复或复现。 |

## 二、`truncate` 持哪把锁：同意 `mutex`，前提要区分已发布对象和新对象

- `SharedMergeTreeMutations.cpp:217-223` 的 `update()` 是 `updateImpl()` 唯一调用点，持 `update_mutex`。检索所有对 `Status::is_done` 的写入：`:345` 普通完成、`:360` killed 收尾都在 `:330` 开始的 `mutex` 临界区，且仍在 `update_mutex` 下。两处对**共享对象**的写都拿了两把锁。
- 字面上“每一条赋值都持两把锁”不准确：`:293-294` 继承 `is_done/finish_time` 时只有 `update_mutex`，但目的对象是 `:262` 之后新建、尚未发布的 Status，`:341` 才在 mutex 下换入 `by_znode`；读取旧对象时有 update_mutex 排除另一写者。`:651` 是输出行字段，不是回写共享 Status。`noteFailure` 只改失败信息。
- `:922-929` 取 mutex 读取与上述发布/修改建立同步关系；出锁只带 `SharedMergeTreeMutationEntryPtr`（`SharedMergeTreeMutationEntry.h:42` 为 `shared_ptr<const ...>`）和按值复制的版本。之后另轮 update 或 KILL 不会修改旧 entry，Keeper 版本冲突使该批 multi 失败。无需在截断扫描期间持 update_mutex，更不能为此在状态锁内访问 Keeper。**原数据竞争已消除。**

## 三、F1 / F16 能否区分旧实现

### F1：能区分上一轮 M1 的特定失败回切，但不能单靠脚本证明每步都发生（建议）

`test/fix-full/fixfull_test.sh:10,159-204` 配置 4 槽，显式启用池，B 是同一 Keeper 的另一个入口；模板 `test/step2-engine/server1.xml:12` 与替换串相符。若确实走了主会话创建失败、B 建池、回 A 三步，撤 B 后 `:202-203` 的写入及行可见断言能抓住上一轮保留 B 的故障。计划:229,234 记录上一轮二进制这两条失败，本轮通过，属于有效对照；不是对更早完全不跟随热重载版本的通用判据。

- `:186-196` sed 未检查替换次数，固定 sleep，B down 的写入只输出 info，B up 的两条 SQL 也能在一直使用 A 时成功。若没有热重载或端口没改，全程 A 可通过。建议断言配置确实改变、主重建失败的特定日志或事件，并让转发器记录已接受的连接/流量，回切后核实已停止监听。`:185-189` 的 renewed 只覆盖一种重启原因；两版均 0 时不能证明无关配置没重启。可对比 `replicas/s1/is_active` 的 czxid，另验 B→A 后新激活。
- `:184` 仅用输出为空认成功。按 `test/step2-engine/common.sh:14` 的 timeout 包装，静默超时也可无输出；应同时检查退出码，最终核 k=3、4、5 各一次，而非仅 k=5 存在。`:200` 若 PID 核对不匹配会跳过 kill 后直接 wait，建议核对失败立即报错、加有界退出及清理。未直接观测 generation，不能声称已验证其数值。

### F16：能区分无过滤及仅过滤不隔离，不能区分已经有 F16 的两批二进制（放行，建议消除时序噪声）

`fixfull_test.sh:136-157` 实际顺序是先 FORGET 再等旧目录消失，关键在再次 INSERT 之前等完。`:150-152` 验覆盖者及三目录前置状态。未修版本按目录全挂会有 4 行、和 6；只过滤不改名的版本首次可得 2/3，但 `:155` 无两个 inactive_，第二次又会挂回两个来源。故不仅检查排序。上一轮二进制已经包含 F16，计划:234 两版均过符合预期，未见修复前二进制实跑。`:148-150` 启动后台合并后再 FINAL，精确 level=1 可能受再合并影响；`:157` 直接读 s2 也可能尚未追平。建议先核第二次 ATTACH 退出码、两端分别等到一致并复核目录和键集合，避免把命令失败、旧快照或不同 level 当成业务结论。

F11 `fixfull_test.sh:90-110` 仍只打印命中次数，没有命中证据；保留为回归测试，不算确定性复现。

## 四、step12 首跑 68/2、重跑 70/0

### 第 3 节：可能受本轮执行时序间接影响，没有查到本轮把 refcount 写错的直接路径

`test/step12-compact/step12_test.sh:14,22,51-52,77-88`：旧 part 存活 1 秒，cleanup 周期 1 秒，killer 2 秒。`:81` 等两表 mutations_sync=2，再做两次 hash、两台事件查询，才在 `:84` 单次读取全盘 `_blob_manager/refcount`；失败文字另读了一遍。`MetadataStorageFromKeeper.cpp:2243-2264` 两个所有者才保留节点，回到一个就删；`:2381-2399,2611` 共享事件是累计的。事件增长与取样时 0 完全可同时成立。`:87` 回落到 0 也不能证明观察到过峰值。

本轮确实经过 `MergeMutateTask.cpp:244-264,623` 的 mutation 登记和取消 mutate 预热，退出调度原来已有，本次只是捕获异常。它们能改变调度/返回时刻；未改变对象所有权计数、发布 multi、旧分片确认和删除条件。**不能说完全不经过修改路径，也不能仅凭 0→0 归咎实现。** 建议两副本先 STOP CLEANUP 目标表、等已开始的清理轮结束并取基线，变更后核共享事件和节点，再 START CLEANUP 等释放；或记录连续样本及对应旧目录消失时间。不要只延长最后一次等待，节点可能已经消失。

### 第 13 节：存在独立的测量缺陷，0→0 本身仍未定位

`step12_test.sh:11-13,19,194-205` 的 FP0 来自重启前进程，却从新进程计数中减去它；system.events 是进程级，不可跨重启相减。这个错误可让旧值非零时误报，**不能单独解释本次 0→0**。`:19` 屏蔽 stderr，事件缺行和查询失败也会显示 0。`:200` 的 s2 行数 300 并不证明重启期间同一批 part 的元数据仍可导出，表没有禁合并，120 秒缓存配置也不保证命中。

`SharedMergeTreePartsUpdater.cpp:890-904,1105` 尝试 peer 后可回退共享盘；`StorageSharedMergeTree.cpp:1848-1907` 只有拿到非空文件并重新匹配记录才加成功事件，异常允许回退；`SharedMergeTreeInterserverEndpoints.cpp:659-675` 还要两端 active、generation、record 及可导出缓存都匹配。300 行正确不推出 peer 成功。本轮无 peer 选取、协议或缓存导出修改；F1 是配置重载异常路径，不是普通进程重启；F6 复核发生在首次激活等待后；F18 是 mark/主键缓存而非这里的 Keeper 元数据缓存。后台合并与重启调度有间接可能，**没有直接因果证据**。

建议隔离测试表或抑制合并，固定两侧 part 名及实例；新进程单独核 `SharedMergeTreeDataPartsFetchAttempt` 和 `...FetchFromPeer`，严格检查查询退出码，避免其他表启动贡献假阳性。保留每次运行的两端日志、事件、active generation 和 part 列表，失败时先归档再重跑。当前首次日志已覆盖，不能确认是缓存未命中、候选/记录变化、请求失败还是脚本取值问题。

**最终：必须改 0，代码放行；建议优先补 F1 失败阶段证明、step12 可控引用窗口及同进程 peer 计数。**
