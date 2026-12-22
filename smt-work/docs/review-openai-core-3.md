# SharedMergeTree 核心设计第三稿复审（2026-12-16）

**结论：不建议按第三稿直接实现。** 会话栅栏、删除锁顺序和零行产出方向正确。主要阻塞点是普通盘可能误删或假成功、分区命令引用了相反的上游行为、单片删除可被跨界合并抵消，以及旧结构写入与变更截断仍有竞态。第 17 节的“成立”不等于正文已经解决。

L 为第三稿行号。R 为 `src/Storages/StorageReplicatedMergeTree.cpp`，D 为 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp`，MTS 为 `src/Storages/MergeTree/MergeTreeSettings.cpp`。按 `ClickHouse-official` 26.8 源码查证。对 `docs/official-sources/{web,local}`、源码、设置及历史、测试和参考输出多轮查了精确名称、行为词和调用方；`web/NN` 指该目录编号。源码仓是浅克隆，历史检索还对照了 `local/git-history.md` 和收录的 PR 评论。未实时检索未收录的私有 PR；“未找到”不代表官方一定没有。只写本报告，未编译、运行测试或压测。以下时序为静态反例。

## 必须改

### 1. 先按真实接口改写提交（O2-1、2，L257–296、382–405、456）

- `DiskCommitTransactionOptions.h:18–24,91–105` 只有 `need_rollback_blobs`、`may_retry`、`zookeeper`、`additional_requests`。`check_session_valid=true` 应由私有元数据事务在调用 `tryMultiNoThrow` 等时传，不是给 `tryCommitTransaction` 增加字段。**两处示例都漏 `may_retry=true`，默认 false。** `DataPartStorageOnDiskPacked.cpp:569–613` 失败也会按 `mayRetryCommit` 清事务。此时下次重发无事务、显式 `undoTransaction()` 也可能空返。要留到判明结果或复用结束的尝试同时传 `may_retry=true, need_rollback_blobs=false`，证明终局未交才撤销；预提交异常、取消、丢回包分开测试。`may_retry` 不等于无条件重试。
- L272 表层从 `responses` 取盘内失败路径不可行。`DiskCommitTransactionOptions.h:32–52` 仅用户错误保证有响应；`IKeeper.h:161–171`、`ZooKeeperCommon.cpp:1360–1380` 的错误子响应不含原请求路径。`ZooKeeper.cpp:2009–2023,2040–2043` 是从**原请求数组**按失败索引找路径。D:736–754 已丢弃旧元数据事务。盘内冲突应在持有原请求的私有盘层分类重算，表层只定位自己的附加请求。需要换号时，独立核实目标目录确实存在，不把所有盘内 `ZNODEEXISTS` 当碰撞。无子响应的错误不调用 `getFailedOpIndex`。
- `check_session_valid` 能挡同一会话路径上的旧包，不能证明任意池连接已推进原会话版本。`ZooKeeper.cpp:1511–1565`、`ZooKeeper.h:228–236,622–636` 区分初始化和不杀旧会话的连接。正文 L283 主会话充分，池连接必须说明如何归属同一验证域；不满足时不得仅凭“会话换了”判失败。`ZSESSIONMOVED` 走未知结果核实。
- 普通盘 L289–296 的证明清理和关机仍有误删、假成功，见 15.3①。纯删、纯改名、仅目录或内联写也可能已提交，不能用“没有记录”判失败后盲重做。

### 2. 固定桶仍可能提前清；不明结果不限于 INSERT（O2-1、3、5，L378–411、440–478、547–549、643–649）

- B 在上传前选定，保护时限却从第一次不明尝试算。例：10:00 选桶，长上传或暂停到 10:32 才发布；活会话并未过期，清理方可能已经扫完该桶，或刚好在提交后删掉 M。此时“未过 1740 秒”不能证明没提交。跨桶暂停、连续明确失败后再试也一样。`check_session_valid` 不会阻止活会话往旧桶写。**先上传再在首次发布前选桶；不得向已进入清理的桶新发布；缺失可用于否定的时限以该桶最早可能失去证据为界**。要有与清理互斥的条件，或只在确定未发布时换桶。清理用实际设置，不写死 1800。若无证据保证、保留期缩短、读失败，结果未知，不撤销也不重发。
- L181 写“同一 multi 建顺序条目，并把条目名写入 `mutation_ops/<ID>`”不成立。顺序后缀由 Keeper 执行时分配（`KeeperStorageImpl.cpp:318–331`），请求预先编码。后续子请求不能引用前一项将来返回的名称。优先利用条目本身已有的操作 ID，在恢复时按 ID 查条目；若保留索引，只作存在证明，再核对同一提交 zxid/操作 ID。随条目截断后，缺失不能证明没建过。`x=x+1` 不能因此再发一条。`finished_mutations_to_keep=0` 是全保留（MTS:1796–1799），不是立即清空。
- 合并的 T 区分接管尝试合理，但 L466 的“意图不在且当前无 T”单独不是未提交证明，L470 已有反例。只在此前同批对象的每次尝试均已确定未交时，才可按最后的明确失败删对象。L469 要核同一个意图创建实例、领取者及锁后版本；仅同名、同版本会误认重建节点。补**首次写意图成功丢包**：自己的 U 存在时接回，不能简单遗弃，因为领取者仍在线，别的副本不会接管。析构不能在断网时无限阻塞；接管后也不应仅凭同副本名接回。
- MOVE/DETACH/ATTACH/REPLACE 的提交应答丢失也要有明确终点。不能拿新快照再做一次 MOVE 把随后到达的行又搬走，或把已被 ATTACH 消费的入口当作原操作失败。只对已知未发布的版本冲突重做；不明时先栅栏、核对本次结果，无法判定就报告未知，保留可能已交对象和引用。`SharedMergeTreePartitionOperationRetries`（`ProfileEvents.cpp:1400`）只证明并发变化重试。

### 3. 撤销在途锁的上游代码读反了（O2-4，L360–362、395、520–537、615、643–648、1248、1291）

1. R:9033–9103 的范围是**闭区间**，不是 `< N`。它跳过 `LEGACY_LOCK_OTHER`，只主动删以 `LEGACY_LOCK_INSERT` 结尾的锁；其他内容等消失，受 `lock_acquire_timeout` 和 shutdown 控制。`ReplicatedMergeTreeSink.cpp:937–940` 的新写传 `serializeCommittingBlockOpToString(NewPart)`，`EphemeralLockInZooKeeper.cpp:60–84` 优先用传入内容，`MergeTreeCommittingBlock.cpp:47–81` 是 `operation: …`，不是 legacy 后缀。**照 26.8 这条路径，现代操作锁走等待，不是删除所有小号锁。** 分界锁不可等自己，普通 DROP 用 `[0,N-1]`，REPLACE/MOVE 的分界锁有不同范围和类型（R:7241–7288）。
2. `ReplicatedMergeTreeSink.cpp:1182–1185` 明确：解锁子操作 `ZNONODE` 抛 `QUERY_WAS_CANCELLED`，不是“照 RMT 换更大号重试”。L395、522、615 应改。特别不能擅自撤销 Mutation、Update、另一笔分区操作的锁；L547 变更并不在同一笔删锁，撤销它不能阻止条目建立。若在 SMT 根据 op 精确取消 NewPart，也须单列为推断，不能说 RMT 就这么做。
3. **会话验证挡不住健康会话的老写。** A 的锁被 B 主动删除，随后清空、重建分区；C 拿到同名锁。A 的会话一直有效，L386 的普通 `Remove` 可删 C 的锁，旧析构也会（`EphemeralLockInZooKeeper.cpp:126–153,244–257`）。原发布和补偿释放须核原锁实例/所属会话，或者按上游等待使此时序不成立。`assumeUnlocked()` 不能只写在成功收到回包的分支，成功丢包及锁已取消时也要避免旧析构删新锁。
4. R:9617–9656 实际是先划界、登记操作意图、等范围内任务、取来源、检查补丁并校验分区操作版本；R:9761 才清在途 INSERT，`:9779` 对目标也检查分区操作版本。R:9325–9345,9501,10330–10351 有 `alter_partition_version`。第三稿可以选共享集合下更直接的等价办法，但不能把顺序写成官方原文并省略并发分区命令之间的互斥。

### 4. 无版本通知不能替代范围冲突检查（O2-3、4、5，L230、447–471、524–535、641–649）

- **跨界合并反例**：A+B 已领合并，B 被 `DROP PART`，先发 B 的范围，收尾暂停。L471 仍允许发布 A+B；结果不在 B 的精确范围内，B 复活。反过来，旧选择器在范围建立后、收尾前仍能锁 A+B，因为建立范围不改 B 版本。L535 事后解锁太晚。R:10148–10190,10214–10235 对单片要求原片活跃、未被占用，且明确不用假 MAX_LEVEL；`ReplicatedMergeTreeQueue.h:121–126` 单片删除分开处理。按精确目标在发布点验证并移出/禁止被新领取；已有跨界任务必须冲突，不能“重定目标”去删含其他行的大合并片。`DETACH PART` 也不是整个 `[0,N]`。
- **MOVE 与 DROP/REPLACE 反例**：A 读出 X，B 提交覆盖 X 的范围但暂停收尾，X 节点版本不变，A 仍能复制它。若是两次 MOVE 到两个目标，可出现双份。L643、648 的“每条来源版本”不证明有效集合没变。须核本次范围操作与其他已发布范围的相对顺序及集合。优先参照 R 的分区操作版本逻辑，只让冲突的范围操作互斥；不要恢复每次普通 INSERT 都打断合并的全分区 CAS。**来源应限定在界内**，不能读“全部记录”连 N 之后新写也复制、却只删除 ≤N。混合 REPLACE、TRUNCATE、新分区和补丁时也须同一发布点。
- R:7241–7288 假范围还带 `mutation=MAX_BLOCK_NUMBER`。`MergeTreePartInfo.h:84–98` 的 `contains` 比较 mutation。L524 只有 MAX_LEVEL 会漏掉已有变更版本的片。L534 若照文字先删子再查旧 `cversion`，本笔 Remove 已经改变它（`KeeperStorageImpl.cpp:629`），会永远失败；应 `CheckStat` 在前，随后删除和两次通知。普通 Check 只查 data version。失败区分“此批已删”和“锁、根或条件消失”，`ZNONODE` 使整个 multi 回滚，不能批内跳过后算成功。
- 同步清散列有 R:9154–9164,9761–9763,10282–10284 依据，但 L374 的“忽略旧散列”和 L385 无条件 Create 冲突：原路径还在即 `ZNODEEXISTS`。识别覆盖/旧实例后要按原节点身份清理或原子替换，缓存不能先判死。清散列后范围提交失败，旧数据还在却失去去重，需明确这一窗口，尤其不要在已知会因补丁或结构拒绝的命令前先破坏散列。不要宣称散列清理与跨表发布全局原子。
- L643 “先建不可见临时目录，最后改名”没有降低 L241 镜像树改名成本。Keeper 没有整棵有子节点的目录原子 rename；事先已发布的目录不能按 L249 仅回放内存链折叠。最后仍需按文件迁移，进程死后也没人执行失败清理。不能把这条当已解决超限。

### 5. 未应用补丁有明确测试，不是随 MOVE 直接搬走（L431、615、643–648）

`tests/queries/0_stateless/03100_lwu_22_detach_attach_patches.sql:1–10,45–59` 用可替换 RMT，**未标 no-shared-merge-tree**。有未应用补丁时 DETACH PARTITION、DETACH PART、MOVE、REPLACE 要 `SUPPORT_IS_DISABLED`，执行 `APPLY PATCHES` 后再成功。`03100_lwu_51_replace_partition_pending_patch.sql:4–8,41–62` 对普通 MT 同样验证，并解释只复制基片会丢更新。R:9300,9645,10209,10286–10301 正在调用 `MergeTreeData.cpp:10263–10318` 的 `assertNoPatchesForParts`，不是把补丁复制到目标。`StorageMergeTree.cpp:3125–3146` 也检查 FROM 来源。沿用该判定，只拒绝**影响所选源片且还没有应用的补丁**，不拒绝整个表有补丁，不扩展到普通 DROP、备份恢复。修订第一轮“取消一切补丁限制”的过宽解读。

L431 同一次锁切换是对的，但分别读各目录的 stat 仍可能得到旧基片+已删除补丁。要验证原分区和所有关联补丁来自同一有效切点（含新列集首次创建）；不能只把混合结果一起上锁。L615 先分批写多个可见范围与 L431 冲突。若以原分区范围为唯一可见边界，其他批只能做收尾，不能各自提前生效。

### 6. 表级通知、回包和变更仍有缺口（O2-5、6，L176–184、218–233、348、419–432、552–568、702–704）

- L348 建表遗漏 `virtual_parts`、`mutation_ops` 及建立分区节点的时机，首笔 Set/Create 子节点可能 `ZNONODE`。补父先子后。`virtual_parts` 无条件 Set 合理，但 watch 不是已应用凭证。A 收到通知向 leader 要数据，leader 尚未更新，回旧版本；A 丢弃后若无新写，会等 3600 秒。携带触发时已知版本下界，未达到就补拉或直读 Keeper；重新挂 watch 与读取联动，不能错过窗口。L233 与 L422 统一：不同 czxid 只有更新实例可接收，旧根列表的“分区不存在”也不能删除新实例。
- L704 普通 Create 响应没有 stat，`IKeeper.h:450–457`、`ZooKeeperCommon.cpp:367–396` 区分 Create 与 Create2。multi 子响应有 `zxid`（`:1380`），但 `MetaInKeeperCommitOutcome` 不承诺成功回传 responses。outdated 批移入点可直接读持久节点 `stat.czxid`，部分改写不能把 `mzxid` 当最初移入点。来源实例应在移入前取，批数据保留，不能事后从同名新片反推。
- L117/579 固定 `storesMetadataVersionInPartAttributes()=true`，L552 却说关 extra data 就读 `metadata_version.txt`。`MergedBlockOutputStream.cpp:473–479`、`MutateTask.cpp:1960–1962` 此时根本不写该文件，`web/62:800` 也说 SMT 不写。L218 又说缺省值。必须统一所需结构版本从何处来，不能依赖不存在的文件。
- L568 只看已发布旧片。A 用结构 v1 制片，尚未拿号；B RENAME 后表上无旧片，随后足够多变更令转换条目被截断；A 才拿号并发布。仅写 v1 属性也找不回旧转换。RMT 读时转换 `ReplicatedMergeTreeQueue.cpp:2338–2366` 并不证明无需在发布时核对。要让存在这种在途产出时转换仍可取，或在发布时检查已知结构仍兼容，不兼容则重做。KILL 后“跳过数据命令”不能同时丢掉必要结构转换。

### 7. 硬链接计数直接违背单测；删侧也须校验实例（O2-7，L186、196、317–332、716–728）

- `src/Disks/tests/gtest_metadata_local_disk.cpp:92–132`：单文件 `getHardlinkCount=0`，建第二个链接后两个路径都为 1，改写其中一个两边可见。`gtest_metadata_storage_from_memory.cpp:100,385–393,493` 和 R:10832–10838 也以 0 为无额外引用。L196 算出 1、2，整整差一。对象共享次数也不等于文件别名数，例如不同文件只共享部分对象。空文件、内联文件不能因没有对象就返回 1 或禁止链接。区分文件接口和对象最后引用，不要从几个对象计数的最小值推断文件链接关系。
- L317 链接校验创建实例，L318–321 删除只校验 version。旧 F=x 删除后同路径新 F=y 都为版本 0；迟到删除会删 y 的文件节点。删除、覆盖、替换、2→0 也要在同笔验证原文件和计数实例。`web/34:362–371` 后版 SMT removal lock 正用 `(version,czxid)` 防删同名别人的锁，是较贴近旁证。
- 父子锁同笔删除方向对。统一 L186 是 **3.1**，L332/717 错引 3.2。L718、727 补显式核原锁和父实例；拿锁前列到的旧记录和拿锁后的实际父记录要一致。成功后 `EphemeralNodeHolder::setAlreadyRemoved()`，不让析构按路径再删（`ZooKeeper.h:804–826`）。全失败和部分失败解锁也要校验原持有者，回写抛错不能让活会话永久占锁。L725 的“已持有就不可能进 condemned”在超过 cutoff 或关闭确认时不成立，最终靠 L728 对具体记录的实例和版本检查。

## 建议

- **容量（O2-8）**：L1045–1071 的 81.6 万是仅计 480 秒的下界；T 定义已含后续等待，另列 4000 condemned 时不能再拿总 T 算 outdated。分开 `T_out`、`T_cond`。若分别 480、40 秒，盘树为 `(3000+100×520)×16=88万`，40 秒是假设而非平均值。18 万 memo、9 万待删对象按该组数据成立。按 L446–462 明列项，意图 `k+4`（含会话），合并提交 `g+k+7`，非 `k+3`、`g+k+8`；单散列写 `f+8`。若额外 CheckStat 各来源、意图、分区及锁，按实际另加。`_transactions`、`mutation_ops` 及释放写、取锁 stat、散列预查也要计。全表通知的写入、watch 扇出、热点 cversion 连续变化和条件重试都要实测。L714、908 仍写分页，普通列表没有游标，须说明实际限量取法与坏记录占满首批时如何前进。
- **上轮两问**：L1151–1156 倾向保持；普通读允许不等于保证所有文件可取。只读时发现缺文件不直接判永久损坏，但重连后仍属活跃的缺失要复核。`ReadBufferFromS3.cpp:375–380,656–667` 比 `:61,146` 更直接。顺序读在无法满足栅栏时失败，不是只读状态必然报错。L1159–1165 区分客户端确定拒绝和服务端热改后只见断线（`KeeperTCPHandler.cpp:808–824`）。后者仍为未知，不得按超限直接删。超限必须包含长度前缀、跟踪及会话检查；0 仍有协议上限。后台退避另引 `ReplicatedMergeTreeQueue.cpp:1626–1655`。
- **补测试**：停收尾时 DROP PART 与 A+B 合并；MOVE 对撞另一 MOVE 或 REPLACE；现代锁等待与 legacy 取消；大上传跨桶；存活会话下旧析构遇同名新锁；变更条目成功后快速截断丢回包；旧结构上传暂停到转换被截断；HTTP 收到比通知旧的 leader 回复；非 leader 不刷新时关确认；临时锁丢失后同名重领；普通盘关机阻断 Keeper。`03100_lwu_22/51` 直接作为补丁验收，别再用“含补丁都可搬”作期望。

## 无问题

- O2-1 采用现成会话检查、每笔独立发布固定 M；O2-2 复用对象不自动回滚、只在回放时折叠；O2-3 尝试 T、锁后版本、真实空片、不能从意图消失判成功；O2-4 先处理界内在途操作、按来源检查、ATTACH 消费入口；O2-5 主动读 Keeper 再做合并判定、通知与选择分开、基片补丁同切；O2-6 用 `host.mzxid` 区分两次失活、确认包含本机、批内部分确认；O2-7 先删子锁再删父、分批核实例、`max_count=0` 不限；O2-8 区分插入和退出、对象和节点。**这些方向成立，未结案细节见上。**
- `FROM ZKPATH` 保留 RMT 路径、`optimize_skip_merged_partitions`、坏片数和字节、测试标签及补充故障用例已回应。是否跳过 HTTP、证据目录和副本可见接口没有直接实现可照抄，不应把推断升级为官方结论。

## 分歧结论：关掉 outdated 检查后是否仍推进

**未找到“0 时仍可按本机判断转 condemned”的直接痕迹；也没找到“0 时整个清理线程停止”的证据。推荐关闭这道检查时，不凭缺失确认推进这一批；已确认进入 condemned 的仍由 PartsKiller 正常删除。** 这不等于停掉整个清理链。

- 精确名：MTS:1555–1557、`docs/reference/settings/merge-tree-settings/shared-merge.mdx:61–65`、`web/30:108,644`、`local/docs.md:1520–1524` 仅写 `Enable outdated parts check`。`SettingsChangesHistory.cpp:1702` 25.1 只有 `Cloud sync`；`03999_settings_history_baseline.tsv:247` 默认 1；`src/Client/BuzzHouse/Generator/TableSettings.cpp:581` 随机布尔，没结果断言。没找到公开执行点、关闭后的参考输出、测试注释或收录 PR 评论。`web/00-index:115` 是整理者归纳，非上游实现。
- 按功能反查：MTS:1621–1628,1685–1691 分别有“确认后移除”、分组和失活保护；`ProfileEvents.cpp:1382–1388,1407–1408` 还区分确认、HTTP、Keeper、本地处理、最终删除；`FailPoint.cpp:148` 只给响应故障。既不能证明开关仅管 HTTP，也没有“只用于排障”的官方限定。`02491` 仅证明 SMT 不受 `ActionLocks::Cleanup` 控制，不能推出关闭本设置后仍删除。
- 反例不只是远端慢查询：A 已更新并超过本机 lifetime，B 在线但 `STOP VIRTUAL PARTS UPDATE`，仍把 X 当 active。按 L705，A 可以删 X，B **刚进来的普通读**就会失败，且它从未失活，cutoff 完全不适用。多个副本的设置可不同，只要清理方关闭便影响全体。`MergeTreeData.cpp:4266–4285` 公开清理也先排除正在使用的分片。若还需推进，必须有等价的远端不用证据；未找到，别另造。三方讨论应限于这处推断，不应以票数或设置字面冒充证据。

## 15.3 三处结论

### ① `_transactions` 清理与 Keeper 故障关机

**不设“两次会话超时”的下限，不假报成功。** `tests/casa_del_dolor/properties.py:678–683,1051–1054` 只证明配置可为 0，未见私有盘证明路径、保留条件。找到相近的官方处理：`src/Interpreters/TransactionLog.h:69–79` 明列缺记录可能是未交、回滚或已交后被删；`.cpp:284–336,354–383,445–477,642–678` 让清理避开仍需要证据的操作，未知延后判，可能报告 `UNKNOWN_STATUS_OF_TRANSACTION`。`web/34:52–81` 后版实验 SMT 事务也按仍在用的进度清日志。**只是原则旁证，不搬整套事务日志。**

建议最小推断：只给普通盘中必须判定的提交保留同笔成功证明；记录归属服务器实例，提交方收到成功或完成判定后才允许删。后台仅回收**已能确定原判定者不会再消费证据**的记录，年龄只是调度条件。可按 `ServerUUID` 分归属，由同一服务器在启动完成会话栅栏后、放行新提交前清前一进程遗留记录；运行时仅清已确认放弃判定的本机记录。`ServerUUID.cpp:31–45` 证明身份可持久，方案本身是推断，要求单一实例所有权；长期退役留下的证明不凭超时由其他机删除。代价是退役机可能遗留少量记录。若不能保证归属，宁可保留证据，不允许“缺证据→删活对象”。无新对象的操作可透传未知，不能谎称明确失败。

关机有现成边界：`IMetadataStorage.h:262–265` 明有 Cloud `shutdown()` 挂接，`DiskObjectStorage.cpp:547–556` 给出调用次序；D:643–686 的普通 `void commit()` 抛错即 `undo()`，正常返回即成功，私有标志对 D 无效。**在不改公共接口的前提下，二选一选等判定，不选假成功；不要在盘层自造强退。** `ServerSettings.cpp:131–132`、`programs/server/Server.cpp:3960–3997` 已有取消查询、`shutdown_wait_unfinished` 默认 120 秒及未退出连接/刷新任务/后台查询的强退路径。让现有服务器策略接管已覆盖的场景，不承诺它能解开任意后台磁盘线程。若有不受其覆盖的调用者，列为待验证阻塞；不能靠正常返回解决。已提交后的证明清理失败也不得从 `commit` 再抛入 `undo`。

### ② 如何判定副本可见、对端不可达等多久

**能定行为和部分超时，传输接口仍是推断。** `web/64:195–201`、`04758_alter_modify_projection_settings_replicated.sql:22–29` 明确结构变更等远端报告新 `metadata_version`，不是 SYNC 即可。`web/04:144–150` 明确三种跨表操作的例外。`web/60:166–186` 的 `mutations_pointer` 只证名字，不能证已装载或已执行。`web/34:183–193` 后版有 `processPartsUpdate` 写的 `processed_csn` 和 `virtual_parts_version`，是按表的实验事务进度，不是每副本 26.8 指针。

普通分片保留 L595 的 HTTP 询问，标推断。以已生效的本地快照为准：同一表/分区实例上，已应用不早于目标发布点的变化，结果或覆盖它的后继已可查，或已应用后续删除；未见该片不能单凭缺名回答成功。目标发布点可用现有分区通知 Set 的 `mzxid` 与本地成功切换的对应点，不新增每次读写的 Keeper 指针。按实际受影响分区判断，不能用全表任意更新后的最新 zxid 代替。变更还需等待执行结果，不能只等条目发布。R:818–849 也区分指针和内存完成。执行失败要能让等待端得知，不能只存在另外一台 worker 的内存里（R:749–763 解释这种等待会挂住）。

- `alter_sync=2` 等失活副本：按 `Core/Settings.cpp:1018–1026` 的 `replication_wait_for_inactive_replica_timeout`，默认 **120 秒**，0 不等，负数无限；到期仍失活报 `UNFINISHED`，不是统一 `TIMEOUT_EXCEEDED`。见 `docs/reference/statements/{alter/index.mdx:76–79,optimize.mdx:34–37,truncate.mdx:25–28}` 及 R:7731–7786,7811–7838。`=3` 只等活跃副本。`mutations_sync=2` 的 RMT 同类实现 R:809–816,913–917 遇失活报 `UNFINISHED`、后台继续，不应把 120 秒盲套所有同步级别。
- 对端 HTTP 不通但 `is_active` 仍在，不能直接视作失活或成功。MTS:1593–1598 的 100/10000 毫秒是单次通信超时。重新核成员，继续受查询取消、执行时限及关机控制，不凭空给在线等待定 120 秒。`04740:22–28` 是 RMT 对照，标了 `no-shared-merge-tree`。`SYNC REPLICA` 自身另用 `receive_timeout`（`InterpreterSystemQuery.cpp:2200–2207`）。

### ③ FORGET 后分区实例

**查到此前漏掉的直接文档，改变我第二轮对手动 FORGET 的建议。** `docs/reference/statements/alter/partition.mdx:80–86` 原文：`Make sure to execute only for partitions that will never be used again.` 手动 FORGET 只用于**以后不再使用**的空分区；空与未知检查见 `MergeTreeData.cpp:8423–8429`、R:8458–8476、`02995:32–45`。`Compaction/MergePredicates/ReplicatedMergeTreeMergePredicate.cpp:285–297` 明说变更完成判定可以遇到已 FORGET 的分区，没目录且没片就没有在途块。**不新增“有未结束变更就拒绝 FORGET”，也不为手动 FORGET 承诺复用安全而给所有记录另存代号。**

自动清空是另一件事。MTS:2275–2280 默认开、空 86400 秒；没有用户承诺永不复用。建议保留必要的 `czxid` 实例校验，优先**从现有 stat 推导，不在每份记录重复存**。例如同一 Keeper 树内，旧变更节点创建 zxid 早于当前 `block_numbers/<p>` 创建 zxid，则它不作用于此次重建的新数据。前提是建变更时原实例确实仍有效，分区清理和任何旧请求互斥，读取来自同一有效切点；同名锁、删旧缓存、快照、迟到请求也要核实例。原范围同步收尾且 `parts/<p>` 同笔删空后，不应再有旧范围需要另带一份代号。旧散列只在按发布实例校验后替换。`KeeperStorageImpl.cpp:383,1210–1235` 证明有创建身份和条件检查，不证明 SMT 使用该布局。若自动清理无法证明旧变更已隔离，先不对这个分区执行自动清理，不能让历史命令修改新数据；这与新增用户可见的 FORGET 拒绝条件不同。
