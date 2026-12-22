# 第 6 步协调合并代码复审（二，2026-12-17）

## 结论：放行

第 1 轮两处必须改已处理，未发现新的必须改。静态复核，未重跑测试；用户已说明第 5 步此前一次失败原因未知，本轮报告不把重跑通过当作故障原因已经解释。

## 一、逻辑与并发

### 任期与迟到分配

agy/本轮裁定的第二种方案成立。`MergeWorker.cpp:145–174` 收到 coordinator response 后再次 `findLeader()`，只有当前 leader term 仍等于请求前 term 才调用 `claimAssigned()`；任期变化则整批丢弃并快速重试。`MergeAssignmentResponse` 仍带 term，HTTP 请求/回复也有 protocol version。认领 multi 仍不额外写 term 是可接受的：第 4 步 claim 以 Keeper 分区实例、来源版本/`locked_by` 和意图名为最终写权限，方式 A 本来就允许任何副本合法 claim；旧 assignment 即使穿过二次读窗口，也只能在来源仍合法时生成一次合法意图，不会覆盖他人的锁或重复同名结果。新协调者随后从虚拟分片意图重建状态。报告第五节对此分析成立。

### Fresh metadata

`MergeCoordinator::startFetch/finishFetch`（`MergeCoordinator.cpp:347–407`）已改为记录 `virtual_parts` 的 mzxid，触发第一段更新，等 `getCompleteViewZxid() >= view_zxid` 后才提交 active/intention 快照和 `last_fetch`。未完成时不 filter/select，10ms 后重试；已准备分配继续保留。这样不再把异步 trigger 当成已完成刷新。

### 其他边界

- generation 变大时清理该 worker 旧 assignment，变小请求直接忽略；inactive worker 由 fresh metadata 过滤。副本增减和 coordinator 切换不会直接复用旧 worker 状态。
- `enable`/`activate` 分离、`STOP MERGES`/禁分配和方式 A takeover 交互保持第 2 稿语义；OPTIMIZE 仍走直接 claim，来源冲突由 Keeper 版本/锁决定。
- worker 回报改为复制发送，只有 coordinator 回复后才清理已发送结果；单条 claim 异常隔离，其它 assignment 继续处理。
- coordinator/worker/表关停路径会停任务、清状态、结束 BackgroundJobsAssignee；旧意图交第 4 步 release/retry 处理。没有发现新对象回滚或 assignment 泄漏路径。
- coordinator 批量 selector 的 `max_merge_request_size`、全 worker capacity 的 source-byte 上限、Sainte-Laguë/water-filling 负载计算均已接入；公式仍是官方设置名支持的实现推断，不冒充官方私有伪代码。

## 二、官方 Cloud 结构核对

`MergeTreeSettings.cpp:2145–2188`、`ProfileEvents.cpp:1558–1572`、`CurrentMetrics.cpp:547–549` 的设置/事件/指标均有对应路径；选举仍是表级 Context schedule task，符合 RMT 每表 `merge_selecting_task` 模式。HTTP 复用 interserver credentials、address 和 timeout；具体协议仍是无公开实现的推断，保留 protocol version 和未知版本拒绝是合理安全边界。类名 `MergeCoordinator/MergeWorker` 无官方源文件痕迹，但报告已标推断，不构成必须改。

## 建议

1. 测试仍没有稳定制造“response 已返回、leader 随后切换、worker 二次读前后”的极窄窗口；可加可控延迟故障点，但不影响当前正确性判断。
2. 同步等待后台 fetch 的总等待时间仍是每秒轮询、无总上限；RMT 同类等待允许查询取消/关停，本轮已补这两个退出条件。若后续发现客户端超时不传入 ProcessList，再补统一超时。
3. 第 5 步一次未知结果失败原因没有确定，建议单独保留原始日志/测试产物再重现，不将偶发失败归因于第 6 步。
4. Coordinated fetch 仍按第 6 步计划留到第 11 步；官方目前只有 `SharedMergeTreeSelectPartsForCoordinatedFetch*` 事件/文档痕迹，没有要求与 merge B 同步上线的证据。
