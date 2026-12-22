# 第 7 步代码审查（五，`review-agy-step7-code-5.md`，2026-12-17）

## 结论：**放行**

### 1. 代码增量核验（通过）
- `src/Storages/SharedMergeTree/ReduceBlockingPartsTask.cpp:304-321`：内层 `for (child : children_after)` 命中被覆盖记录/意图时置 `has_covered = true; break;`，出内层后再 `if (has_covered) continue;` 回到外层 `for (iteration)` 重读并先删迟到项，不落穿删范围也不提前返回，修复完全正确。

### 2. 第 30 节回归覆盖评估（非阻塞说明）
- **未真正命中 `:304-321` 的 `children_after` 分支**：`test/step7-partition/step7_test.sh` 第 30 节在 `SYSTEM START REDUCE BLOCKING PARTS` 之前就已注入 `intention-0_0_1_1`，因此 `reduceRange()` 首轮顶部 `:174` 读 `parts/0` 即看到该意图并在步骤 1（`:225-244`）删掉；进入步骤 3 时 `children_after` 已空（`has_covered == false`），上轮的错误代码也能跑过该节。第 30 节实际覆盖的是“范围内已有意图先于范围被收尾”的常规路径。
- **可补的覆盖场景（不自造官方外故障点）**：
  1. **确定性单测（推荐）**：在 C++ gtest 里对 `ReduceBlockingPartsTask` 注入受控 Keeper/Mock（在 `:174` 首次读返回空、`:299` 二次 `tryGetChildren` 返回迟到 `0_0_0_0` 或 `intention-0_0_1_1`），断言本轮不发删范围 multi 且下一轮先删迟到项再删范围；
  2. **集成压力补充**：无覆盖分片的空范围下，开启收尾的同时高频循环向 `parts/<p>` 注入范围内节点（或在解 `block-0` 锁的同一时刻写入 `0_0_0_0`），断言范围消失后 `parts/<p>` 绝不残留任何范围内记录。
- 鉴于 `:304-321` 修复逻辑清晰、静态可证且第 7 步 108/108 全过（0 次 `LOGICAL_ERROR`），不阻塞本步放行。
