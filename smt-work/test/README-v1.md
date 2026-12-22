# SharedMergeTree 第一版验收脚本 v1_test.sh

依据：`docs/2026-12-16-smt-v1-design-r3.md` 加 `docs/2026-12-16-smt-v1-design-r4-delta.md`（两者冲突时以第四稿修订为准）。
脚本在原型验收 `prototype_test.sh` 的基础上改写：结构、辅助函数、S3 设置、按端口清理进程、输出格式都照原型。

## 怎么跑

1. 把下面这些文件复制到构建机的 `/work/test-config/`：
   - `v1_test.sh`
   - `server1-v1.xml`、`server2-v1.xml`（从 `server1.xml`、`server2.xml` 复制，只多了 `<keep_objects_on_remove>true</keep_objects_on_remove>`）
   - `keeper.xml`（和原型共用，没改）
   - `s3.env`、`ca-bundle.crt`（构建机上已有，和原型共用）
2. 运行：`bash /work/test-config/v1_test.sh <clickhouse 二进制>`。不给参数时用 `/work/build/programs/clickhouse`。
3. 看最后一行：`== 结果：通过 N 项，失败 M 项`。脚本的退出码等于失败项数。

注意事项：
- 脚本开头会删掉 `/work/test` 整个目录，并按端口 9181、9001、9002 杀掉上一次留下的进程（用 `lsof` 找 PID，不用 pkill）。
- 每次运行在 S3 测试桶里用一个新前缀 `run-<时间>/`，旧前缀不清理。
- 一整轮大约 35 分钟。其中两次各等约 6 分钟：引擎里“待删 → 删对象”的延迟是常量 300 秒（`SharedMergeTreeCleanup.cpp` 的 `PARTS_KILL_DELAY_SECONDS`），不能用设置调小。
- 服务日志在 `/work/test/s1/server.log`、`/work/test/s2/server.log`。失败项后面会打印诊断：Keeper 条目、`/outdated`、`/condemned`、两边的活跃块、正在跑的合并、最近的错误。

## 三张表

| 表 | Keeper 路径 | 用途 |
|---|---|---|
| `t` | `/clickhouse/tables/t` | 原型的 38 项，照原型的数据和步骤 |
| `tf` | `/clickhouse/tables/tf` | 去重、合并故障、合并分配后 kill。建表带 `shared_merge_tree_disable_merges_and_mutations_assignment = 1`：后台不分配新合并，只有 OPTIMIZE 分配，所以故障点一定落在测的那次合并上 |
| `tp` | `/clickhouse/tables/tp` | DROP PARTITION、TRUNCATE。按 `intDiv(k, 1000)` 分 4 个区 |

三张表都设 `old_parts_lifetime = 10`、`cleanup_delay_period = 1`、`cleanup_delay_period_random_add = 0`，让回收的前两步在十几秒内走完。

## 各节查什么

“Keeper 里已做出来的块”指 `/parts/<分区>/<块名>` 下类型不是 `drop`、`part id` 不为空的条目。`part id` 为空的是还没做出来的合并。

| 节 | 内容 | 检查 |
|---|---|---|
| 1 | 建表，两边写入 | 两边建表成功；`SHOW CREATE` 显示 SharedMergeTree；两边都是 5000 行；两边活跃块集合 = Keeper 里已做出来的块 |
| 2 | 服务1 OPTIMIZE FINAL | OPTIMIZE 成功；行数不变；与 Keeper 一致；服务2 只剩 1 个块 |
| 3 | 两边各并发写 40 批，后台合并同时进行 | 45000 行；与 Keeper 一致；没有重复的键。另外打印两边分配合并、从清单加载、分配冲突的次数 |
| 4 | 正常停服务2，服务1 写入，再启动服务2 | 46000 行；与 Keeper 一致 |
| 5 | 旧块回收 | 90 秒内 `/outdated` 清空、`/condemned` 有块（过期 → 待删）；两边本地元数据只剩新块；等最多 450 秒 `/condemned` 清空（删对象）；不在清单里的 S3 对象不超过 12 个（每表 4 个）；清单里的对象都在 S3；清单数 = 已做出来的块数 |
| 6 | 两边抢同一次合并（各写 300 万行） | 一边在合并时，另一边 `OPTIMIZE FINAL SETTINGS optimize_throw_if_noop = 1` 返回 `CANNOT_ASSIGN_OPTIMIZE`；服务1 的 OPTIMIZE 成功；6046000 行；与 Keeper 一致；Keeper 里没有残留的未做出来的合并 |
| 7 | 服务2 上约 120 秒的慢查询还在读时，服务1 把它读的块合并掉 | 合并后过 30 秒：这些旧块仍在 `/outdated`、不在 `/condemned`、都有服务2 的占用、对象都在 S3；慢查询读完 30000 行；查询结束后 90 秒内这些块离开 `/outdated` |
| 8a | 写入故障点 `smt_commit_write_zk_fail_after_op` | Keeper 里提交了但回复丢了：按 `last_commit` 判定为已提交，INSERT 成功返回；数据只有一份；与 Keeper 一致 |
| 8b | 写入故障点 `smt_commit_write_zk_fail_before_op` | 请求没发出：判定为没提交，用同一批对象重试，INSERT 成功返回；数据只有一份；没有留下待定记录 |
| 8c | 服务1 连续写 40 批时被 kill -9 | 每批要么全在、要么全不在；返回成功的批都在；重启后待定记录都判定完；两边行数一致；与 Keeper 一致 |
| 8d-1 | 合并故障点 `smt_commit_merge_mutate_zk_fail_after_op`，落在分配上 | 判定为已分配，OPTIMIZE 成功；行数不变；与 Keeper 一致；没有未做出来的合并 |
| 8d-2 | `smt_commit_merge_mutate_zk_fail_before_op`，落在分配上 | 重试后 OPTIMIZE 成功；行数不变；与 Keeper 一致 |
| 8d-3 | `smt_commit_merge_mutate_zk_fail_after_op`，落在发布上 | 判定为已发布，结果按清单加载；OPTIMIZE 成功；行数不变；与 Keeper 一致 |
| 8e | 合并结果在 Keeper 里发布后立即 kill -9 服务1 | 重启后行数不变；与 Keeper 一致；没有未做出来的合并；t、tf 都没有重复的键 |
| 9 | 去重（tf） | 同一 `insert_deduplication_token` 在两个服务各写一次只留一份；同一令牌、不同数据也去重；原块被 OPTIMIZE 合并后，同一令牌再写仍然去重；日志里至少 3 次去重 |
| 10 | DROP PARTITION、TRUNCATE（tp） | 服务2 删分区 1，两边都是 3000 行，服务1 和 Keeper 里分区 1 没有块；再写同样的数据没有被去重掉；第二次写同样的数据被去重（证明上一项测到了去重编号）；TRUNCATE 后两边 0 行；再写同样的 4000 行没有被去重掉；删除标记 60 秒内被清掉 |
| 11 | `SYSTEM SYNC REPLICA` | 服务1 写入后服务2 执行 `SYNC REPLICA t`，返回后立即看到新数据；`LIGHTWEIGHT`、`PULL` 都返回 |
| 12 | 不支持的功能 | `ALTER ADD COLUMN`、`ALTER UPDATE`、`DETACH PARTITION`、`select_sequential_consistency = 1` 都返回 `NOT_IMPLEMENTED`；表没有被改动 |
| 13 | 合并分配后、做出来之前 kill -9 服务1；服务2 之前没加载过来源（第四稿 R1 的验收） | Keeper 里确实有未做出来的合并；服务2 启动后按来源的清单加载，看到全部行（不等接管）；服务2 的 `SYNC REPLICA LIGHTWEIGHT` 返回；服务1 会话超时后它的占用全部消失；服务1 重启后两边行数一致；180 秒内合并被做完（服务2 接管或服务1 续做）；与 Keeper 一致；没有重复的键 |
| 14 | 最后核对 | 全部表与 Keeper 一致；每个已做出来的块都有两个服务的占用；全部 `/outdated`、`/condemned` 在 450 秒内清空；每张表的清单正好是已做出来的块；清单里的每个对象都在 S3；不在清单里的对象不超过 42 个（每表 4 个 + kill -9 留下的孤儿 30 个）；两边没有待定记录；正常停服务2 后它的占用和 `is_active` 都没了 |

## 和原型脚本的差别

| 原型 | 第一版 | 原因 |
|---|---|---|
| Keeper `/parts` 下直接是块，值里带对象列表 | `/parts/<分区>/<块名>` 是条目，对象列表在 `/manifests/<part_id>`（`object<TAB>键<TAB>字节数`） | 新布局 |
| `/claims` 残留检查 | 检查没有 `part id` 为空的 Merge 条目 | 第一版没有领取节点，合并分配就是替换条目 |
| `/removed` | `/outdated` → `/condemned` → 删除 | 回收分两步，删对象延迟 300 秒 |
| 抢合并失败的信息 `Cannot claim the merge` | `CANNOT_ASSIGN_OPTIMIZE` | 分配是按版本删来源的事务 |
| 慢查询：看对象数在查询期间没减少 | 看旧块在查询期间一直被服务2 占用、没进待删 | 有 300 秒延迟，只看对象数测不出占用是否起作用 |
| 8a：INSERT 报错 | 8a、8b：INSERT 成功返回 | 第一版按 `last_commit` 判定结果，判定出来就不报错 |
| 8c、8e 用暂停故障点 `shared_merge_tree_pause_after_*_commit_in_keeper` | 8c 写入途中随机 kill；8e 轮询到发布就 kill | 第一版没有这两个暂停故障点。kill 的位置不精确，见下 |
| 8 节最后核对 S3 对象 | 挪到第 14 节一起核对 | 每次核对都要等 300 秒 |

## 已知的限制

- 8c、8e 杀进程的位置不精确：8c 可能落在写入的任何一步；8e 轮询间隔约 50 毫秒，多数时候发布和本地提交都已做完。要精确测“Keeper 提交后、本地提交前”被杀，引擎需要加暂停故障点。
- 8c 如果正好杀在写入第 1、2 步之间（对象已写、待定记录没写），这些对象按设计成为孤儿（第三稿第 14 节）。第 14 节的上限多留了 30 个对象。
- 第 13 节服务2 是否接管只打印，不计入通过或失败：服务1 的 `is_active` 在会话超时（30 秒）后消失，服务2 才可以接管。最后只要求合并在服务1 重启后 180 秒内做完。
- 第四稿 R1 验收的第二条（全部服务停机超过全部超时、清空本地缓存后启动）没有测。
- `shared_merge_tree_disable_merges_and_mutations_assignment` 是官方声明的设置。如果建表时拒绝这个设置，tf 建表会失败，第 1 节第一项就会报出来。
