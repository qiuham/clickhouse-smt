# 全项目修复计划第 5 版复审：第八节 F9

**结论：暂不放行。普通写入的截断证明成立，但重启仍可能让新结构带旧版本发布；另外“什么都没提交、整条可安全重试”的承诺超出了现有提交粒度。** 第一个是数据正确性阻塞，第二个需要改错误语义和验收范围，不要求实现整条 INSERT 事务。基于 `66c851b3b` 只读核对，未编译、未跑测试，以下序列为静态推演。

## 一、认可的部分（主稿:110-117）

- 删除登记和块转换，旧快照即使晚到也能在首次读取或明确的护栏冲突后按 `val > part_v` 报可重试错误，不再依赖“此情况不可能”。长 M1 时本地 v1、公用 v2、节点 v1 的普通 INSERT 不受阻；不改变 ALTER 提交顺序和 `alter_sync=0`。与 RMT 在并发升版时允许成功的区别已明示，可接受。
- 对**真实布局与 part_v 一致**的分片，保留全副本（含离线）→ parts → outdated_parts 的读序、`parts_changing` 和旧批次最低版本；同一次 get 取值与 stat，发布 multi 检查**节点 version 和 czxid**。若截断已读 R≥N，此后旧 P<N 无法通过；若 P 已先提交，后扫 parts 或过期批次会保留转换记录。前提是同一副本实例节点单调。`SharedMergeTreeMutations.cpp:868-978`、`StorageSharedMergeTree.cpp:487-495`。这不是 RMT 的复制队列协议，是为共享视图推断的保护。
- 新副本注册 `StorageSharedMergeTree.cpp:576-579,701-749` 加与本次严格校验绑定的公共 metadata Check；具名索引区分表实例失败、结构冲突、已有副本重试，不能只刷新版本。放行。已登记普通离线副本只要原本地结构和节点匹配，也可按旧版读写等追上。
- `alter_sync=2/3` 无需等待写入令牌；`SharedMergeTreeAlterMutations.cpp:644-712` 仅对离线者用 inactive timeout，在线轮询检查查询时限、取消和停机，:117 修正正确。

## 二、阻塞 1：取消人为延迟不等于本地落盘和 Keeper 同步原子写（方面 1、3）

主稿:113 “重启无版本错标问题（节点与本地结构同步写）”与实际代码不符。`SharedMergeTreeMutations.cpp:1089` 调 `setTableStructure`，其 `SharedMergeTreeAlterMutations.cpp:112-126` 更新内存并调用数据库 `alterTable` 落本地结构；随后才在 `Mutations.cpp:1092-1096,1109-1116` 单独发布 Keeper 版本。`:1000-1008` 专门补写上轮失败的节点，已经说明两步可分离。

具体序列：

1. R 从 v0 的列 `a` 应用 RENAME `a→b` 到 v1，`.sql` 已是 `b`。在 Keeper Set 前进程退出，或 Set 明确失败后在补写前重启；R 节点仍是 0。这里无需长写、无需新登记机制。
2. `StorageSharedMergeTree.cpp:619-630` 读本地新列，发现 `0 < 公共版本 1`，执行 `withMetadataVersion(0)`，并不核对本地列是否真是 v0。`SharedMergeTreeRestartingThread.cpp:218-245` 调用 apply，但首次 `parts_loaded_once=false` 使 `Mutations.cpp:991-992` 直接返回。`:196-199` 开放写之后 updater 才异步追上。
3. 此时 `INSERT (id,b)` 取得 `b` 布局、版本 0，`MergeTreeDataWriter.cpp:961,1154` 用快照版本写 part。节点值 0、part_v 0、stat 未变，**新护栏通过**，P 的物理列是 `b`，PartRecord 却写 0。旧的公共 `Check(metadata,0)` 在这里会拒绝，因此这是本次放宽后新可达的发布，不仅是原有崩溃窗口。
4. 追到 v1 后，表级转换按 `0 < 1` 再执行 RENAME。`AlterConversions.cpp:197-212` 建映射，`IMergeTreeReader.cpp:360-361` 把请求的 `b` 改查旧名 `a`，而 P 里本来就是 `b`。即使历史完整也救不了错标。补丁取同一错误快照也不能靠节点 Check 自证。

**最小方向【推断】**：仅在恢复时本地版本归属不明的副本上设启动写入门槛，而非恢复全局 INSERT 等最新结构。不要把持久化布局直接认作旧节点值；能严格证明当前真实结构及版本则恢复对应版本，否则在启动完成后由 updater 按既有顺序核实/应用并确认发布前，普通写与补丁不得取得不可信快照（已取得的旧快照也不能在开门后照用）。不能在数据库启动线程同步等 `alterTable`，不能只等“节点等于刚贴的标签”，不能跳过未完成数据阶段。覆盖首次进程启动、部分重启及补写失败。验收强制在本地结构落盘后、Keeper Set 前中断，重启并压住首轮追赶；验证不存在物理 `b` 标 v0 的 P，恢复后查询具体列值。正常未发生重启的 M12 窗口仍须写成功。

## 三、阻塞 2：ABORTED 只能证明本次 part 未提交，不能证明整条 INSERT 未提交（方面 1、3）

主稿:112、115。`SharedMergeTreeSink.cpp:292-344` 是分区拆分、每个 chunk 调 `commitParts`；`:351-377` 对每个分区逐个 `commitPart`，`:788-831` 一次 multi 仅发布一个 part。分区 A 已成功，R 节点随 ALTER 前进，然后分区 B 读到 `val > part_v`，B 撤对象报 ABORTED；A 仍可见。单分区多 chunk 也一样。即使一次预读所有 stat 也挡不住两次 multi 间升版。

**改计划即可**：明确“这次被拒的 part 未提交，先前 part 可能已提交”，不要向客户端承诺整条没写。重试需启用去重、在窗口内并保持相同去重标识和分块/分区映射；`Sink.cpp:142` 窗口为 0 时即使给 token 也不能承诺。不要为了消除文案矛盾新增整查询事务。`test/step8-alter/step8_test.sh:146-165,259-274` 是单行请求，可只接受**指定结构冲突**的 ABORTED，原键限次重试，仍验证 400/120 个唯一键、值和两副本结果；不能简单忽略所有 ABORTED。另测两分区或两 chunk 首次已提交 A 后 B 被拒，验证 A 保留、B 无提交、稳定 token 重试无重复。

## 四、编码边界：补丁和结果未知

- 普通 INSERT 的节点初读/重读只能在确定未发或整笔明确拒绝时触发撤对象。`Sink.cpp:830-849,943-1020` 的 MaybeSent 必须先 fence 查 memo；已提交按成功处理，不能因节点随后升版改判 ABORTED；无法判定保留对象报 UNKNOWN。重发只处理护栏对应的失败下标，复用原锁、memo、磁盘事务和现有有限重试，不能在内层 `while(true)` 无界忙转。节点消失或副本实例变化不能当普通 version 冲突盲续。
- `MergeTreeData.cpp:12547,12597-12600,12619-12633` 以真正传给 interpreter 的基表快照为准；合成 patch metadata 不能当基表版本。`SharedMergeTreeLightweightUpdate.cpp:219-228,271-296` 初次和重算都要取对。`SinkPatch.cpp:119-173` 已先落共享盘，`:183-231` 整批表 multi 才对外发布。将入口值检查尽量放到落盘之前；如果已落盘，新增的取 stat、冲突重读异常也要按**确定没发 / 明确失败 / 结果未知**分类，不可裸抛遗留目录。保留原分区版本、锁和 attempt 判据。
- 建议在第八节允许的两个选项中，对结构已前进的补丁直接 ABORTED；现有 `:420-432` 重算针对分区命令，不是重新解析 ALTER 后的旧列名。`val <= part_v` 仅重发原整批，别先删目录；丢响应按 `:344-415` 的结果核对路径处理，不能仅凭结构变化删对象。保留前版新分区/FORGET 表级 ALTER 读转换以及旧 detached ATTACH 已登记边界。

**最终：第八节第 4 点需补重启真版本证明；第 3、6 点需收窄未提交与重试承诺。无需恢复第七节的写入登记。**
