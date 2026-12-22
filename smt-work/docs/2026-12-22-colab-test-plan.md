# Colab 重建与测试方案（2026-12-22，北京时间）

## 一、现状
- 旧 WSL 重装，smt pod（coder）连不上。源码、测试、文档从 GitHub 快照（2026-12-19 03:41）加历史会话记录重放得到。
- 源码核对：三个检查点的改动量和当时记录一致（132 文件 +26701 −11；第 1、2 批 20 文件 +714 −136；F9 含第 1 轮修改 18 文件 +738 −407）。曾多出 10 行重复代码（`SharedMergeTreeLightweightUpdate.cpp`），已在 `ae8442fdb` 去掉。
- 测试脚本核对：19 个脚本和配置的字节数和 pod 上记录全部一致；step8、step12、fixfull 三个有 md5 记录，也一致。
- 仓库：`main` = `ae8442fdb`。`e6b680be9` 是 F9 之前的本地参照提交（只在本机，没推送）。

## 二、Colab 环境
- 8 核、50 GB 内存、226 GB 盘；clang 21.1.8，Release，关掉调试符号、单元测试、JIT、DWARF、BLAKE3。
- 和原来 120 核 pod 的差别：S3 从 WEKA 换成本机 MinIO（WEKA 是内网，连不上）；核数少，时序更慢。

## 三、测试步骤
1. 脚本用 `/work/test-official-step2`、`/work/test-config-cloud` 原路径，只替换 `common.sh` 里的 S3 地址为 `http://127.0.0.1:9000/clickhouse-smt-test/`，不改任何断言。
2. 冒烟：step2。
3. fixfull、step3–step12、fix1、step13 六个；再跑 `SMT_BLOBS=1` 六组。端口和目录是写死的，同一台机器串行跑。
4. 官方 stateless：先跑受影响的 28 个，再跑全量。全量上次 32 并发约 3 小时（120 核），这里按 8 核降并发。

## 四、要两家判断的点
1. 用 MinIO 代替 WEKA，有哪些结论不能沿用（条件写、列举一致性、删除后立即读、分段上传、批量删除上限）？
2. 关掉 JIT / DWARF / BLAKE3 的二进制，stateless 结果和上次基线（13002 / 1301 / 528）怎么比才公平？
3. 8 核下哪些 step 用例的固定等待时间可能误报？
