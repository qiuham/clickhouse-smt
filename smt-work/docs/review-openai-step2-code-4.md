# 第 2 步引擎骨架复审（四，2026-12-16）

**暂不放行。** 对照第十一节核了上轮五组，只列本轮修法带来的必须改。S=`src/Storages/StorageSharedMergeTree.cpp`，W=`src/Storages/SharedMergeTree/SharedMergeTreeSink.cpp`。静态审查，未重跑 108 项；不审第 3 步 PartsUpdater 算法。

## 1. DROP 在删完目录、写空标记之间崩溃，原盘也无法续清

S:591–604 将 `removeRecursiveWithLimit` 与清空 `path_on_disk` 分成两次提交。若最后一批已删、进程在 :604 前退出，临时锁消失但 `dropped` 和非空路径仍在。重启后原表对象已不存在，任何新 CREATE 在 :251–256 都以 `own_table=false` 续清，即使选择原盘也必走 :600–603 抛错。原副本已注销，新构造的对象也无法从 S:455–464 补回身份。与换错盘的情况不可区分，表路径永久卡住。应保留可核实的原盘命名空间，或把**最后删除目录根与写完成标记**放到同一笔 Keeper 事务，前面的内容仍可分批。验证应在最后一批成功、标记尚未写时中断并从原盘重建。

## 2. CREATE 接管清理时，表成员令牌活不过构造失败

S:152、251–256、531–564、577，`StorageSharedMergeTree.h:238`。`drop_lock_token` 在每个表对象上随机生成。新 CREATE 接管旧表时，抢锁成功但回包和回读都失败，或 `EphemeralNodeHolder::existing` 分配失败，异常直接退出构造，唯一令牌随对象销毁。Keeper 主会话属于 Context，仍可存活；下一次 CREATE 是新对象，令牌不同，:543 认不回锁，之后只能反复撞锁直到 :292 超限。成员令牌只解决了同对象重试。需在发送前保证未知抢锁的认领或条件释放责任不依赖本次构造成功，直到确认未获锁、已释放或原会话失效；不能仅按会话删同名锁。

## 3. 块号锁先移进 state 后，路径复制失败会丢掉刚拿的锁，甚至用旧路径释放

W:598–608 先 emplace，再置 `lock_czxid=-1`、保存 owner，最后 `state.lock->getPath()` 按值复制字符串（`MergeTree/EphemeralLockInZooKeeper.h:57–61`）。复制失败时 `state.lock_path` 仍为空或是上次撞号留下的旧路径。W:890、438–444 先 `assumeUnlocked` 并销毁唯一持有真实路径的锁，随后才传缓存路径；S:626–635 空路径直接返回，旧路径则配本次 owner、忽略 czxid 发送删除。新锁既未释放也没入待释放列表。应在路径和所有权信息完整交接后才放弃锁对象；异常时保留真实锁的清理责任，不得用前一把锁的路径。`tryReleaseBlockNumberLock` 的 catch（S:654–657）也需隔离诊断分配异常，避免在登记重试前再抛。

## 4. 已发布片重新装载时，失败清理漏掉刚加入工作集的片，后续可能把未可见当成功

这里只审 W:466–483 的已交恢复调用链。S:999–1004、954–976 在 `addTempPart` 成功后才 `added.push_back(part)`；若这次扩容抛错，片已在索引中处于 PreActive（`MergeTree/MergeTreeData.cpp:6892–6893,6906–6911`），`added` 却不含它。catch 清空事务后不会再撤这片；下次 :954 直接跳过 PreActive，:1022–1023 仍返回 true。这个窗口**不要求撤预登记本身再次失败**，一次分配失败即可触发。应在修改工作集前备好撤销所需空间，按本次实际插入的对象身份清理，异常路径不再分配；恢复成功应核实本地片或覆盖片确已 Active，不能仅凭读到 Keeper 记录返回成功。
