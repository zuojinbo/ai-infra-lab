# W09 知识卡片：YARN、Spark Stage / Shuffle 与数据倾斜

> Albert · W9：YARN RM/NM、Spark DAG / Stage / Task / Shuffle、等值 Join 倾斜对照。**技术 L3 通过（2026-12-08，Asia/Shanghai）**；本卡片与 W8 卡片一并待开 PR，**未合并**。

## 这周解决什么问题

弄清 Spark 作业如何被切成 Stage 与 Task、Shuffle 读写各自发生在哪，以及 key 分布不均如何出现在**已经启动**的慢 Stage 的 Task 指标上。在同一套作业逻辑、同一行数、同一分区数与内存配置下，只改变订单 `user_id` 分布（近似均匀 → 少数热 key 占大部分），对照 Join 的 Shuffle Stage，用 Shuffle Read / 行数区分「数据倾斜」与「资源不足导致普遍 spill」。本轮默认 `local[4]`，不做 AQE / 广播 Join / 加盐优化。

## 核心概念

### YARN：分配与启动分开

- **ResourceManager (RM)** 只做抽象分配：节点、内存、vcores、`ContainerId`、token。分配完成时的 Container 是一张预约凭证，不是已经在跑的进程。
- **NodeManager (NM)** 在被选中的节点上真正启动并监督进程：先做 localization（把 `localResources` 落到本地），再执行启动命令（常见是 `java ...`，不是 curl）。超内存时由 NM 杀掉进程，并通过心跳把状态回报给 RM。
- **ApplicationMaster (AM)** 的第一个 Container 由 RM 请 NM 启动（AM 不能自己把自己拉起来）；之后的 Container 由 AM 带着 Container Launch Context 和 token 向 NM 申请。YARN 本身不绑定业务框架：每个框架自带 AM，CLC 对 NM 是不透明的。
- **注册关系**：AM 向 RM 注册；NM 向 RM 报告 Container 状态；AM 通过与 RM 的 allocate / heartbeat 回包得知 Container 状态。没有「业务 Container 必须向 AM 注册」这一通用步骤。Spark 的 Executor 启动后需要向 **Driver** 注册，才能收到 Task——那是 Spark 协议，不是 YARN 通用规则。
- **cluster / client**：指提交到集群管理器时 Driver 放在哪。cluster 模式下 Driver 与 AM 常在同一 Container；client 模式下 Driver 留在提交机，YARN 上的 AM 只负责申请 Executor Container。二者都不等于本机 `local` 模式。

### Spark：Job → Stage → Task → Shuffle

- **Action** 触发一个 Job，并形成 DAG。窄依赖可在同一 Stage 内流水线；宽依赖（`groupBy` / `reduceByKey` / `join` / `repartition` 等）是 Shuffle，也是 Stage 边界。Spark 常从结果端往回切，每遇到宽依赖切一刀。
- **Task** 默认是「某一 Stage 里的某一个分区」：一个 Task 对应一个分区，不是一个 Task 拥有多个分区。「单个 Task 太大」通常表示分区太少，因而每个 1:1 的 Task 很重。
- **Executor** 是长驻工作进程（YARN 上跑在已启动的 Container 里）。同一组 Executor / Container 会被多个 Stage 复用；启动命令不会随 Stage 换成新的 main class。Driver 下发的是序列化后的计算逻辑（常含 Stage 级广播一次的闭包 / 计划，加上 Task 级的分区 id），不是源码文件，也不是每 Stage 重新 `java -cp ... Main`。反序列化后是普通 JVM 对象；闭包带上可达对象图的本地拷贝，不是跨 JVM 指针。大只读共享宜用 broadcast。
- **Shuffle 写**在上游 Map Stage 的 Task 本地盘；Driver 记录 map 输出位置。**Shuffle 读**由下游 Executor 拉取（或经 External Shuffle Service），不是默认走 HDFS（源数据才可能在 HDFS）。
- **下游何时启动**：默认要等上游 Shuffle Map Stage **全部成功**且输出登记完，才提交下游 Stage。上游未完成时，下游通常是 pending / 未提交，而不是「已经在跑、在等上游写完」。UI 上的长 Fetch Wait / Shuffle Read 时间，只在下游已经启动之后才有意义。
- **Shuffle 文件清理**：上游 Stage 结束后文件仍保留给下游读；Driver 判定不再需要时可正常删除（不必重算）。应用结束也会清本地目录。意外丢失（例如无 ESS 时 Executor 消失）才会触发上游重算。Spill 临时文件是 Task 级，与 Stage 间 Shuffle 输出不是同一类东西。

### 两层内存

- `spark.executor.memory` / `-Xmx` 是 **堆**上限；YARN Container 上限通常还要加上 `memoryOverhead`（以及可能的 off-heap / PySpark worker）。堆压力表现为 spill / GC 或堆 OOM；进程超过 Container 上限则被 **NM 杀掉**（常见物理内存超限），即使堆还没满。本机 `local[4]` 没有独立 Executor Container，有效堆主要看 `spark.driver.memory`，**不能**用本轮演示「堆未满却被 NM 杀掉」。

### 等值 Join 与本周主现场

- 普通 Shuffle Join 是宽依赖：两边要按同一 key 重分布到相同分区，才会切 Stage、写 Shuffle、再读回来匹配。
- 本作业顺序是先 filter，再按 `user_id` Join 用户表，再聚合。把 Join 放在聚合前，是为了让原始订单行按 `user_id` 重分布，倾斜更容易在 Shuffle Read 上暴露；若先 `groupBy`，map 端合并常会压小读写量，热 key 不一定那么显眼。
- 关闭 AQE 与 `autoBroadcastJoinThreshold=-1` 是实验控制，保证 Join 走 Shuffle，**不是** W10 的优化建议，也不代表生产应永久关闭它们。

## 真实实验：条件与结果

正式对照完成于 **2026-12-07**（Asia/Shanghai），比较报告解读于 **2026-12-08** 按原文 L3 验收。环境为 WSL2 Ubuntu 22.04、官方 Spark 3.5.10 binary、JDK 17、`master=local[4]`、`spark.sql.shuffle.partitions=16`、driver/executor memory 各 2g、`adaptive.enabled=false`、`autoBroadcastJoinThreshold=-1`。数据：100 万订单、1 万用户、`seed=42`。均匀轮与倾斜轮只改 `user_id` 分布；倾斜方案为 `user_id=1` 占 40%、`user_id=2` 占 10%，其余近似均匀。结果目录：`/root/spark-lab/results/uniform-01`、`skewed-01`、`compare-01`。

作业结果核对：均匀轮 `amount_sum=5046248145`，倾斜轮 `5053211073`，两轮 `order_cnt=1000000`、`result_rows=10000`。主证据 Stage 两边均为 **Stage 4**（按 `user_id` 做等值 Join、重分布订单行的 Shuffle Stage，Task 数 16）。

### Stage 4 主证据（Shuffle Read / 行数）

| 指标 | 均匀 max/中位 | 倾斜 max/中位 | 说明 |
|---|---:|---:|---|
| Shuffle Read | 1.05（max 603.79 KB / med 575.00 KB） | **8.80**（max 2.49 MB / med 289.75 KB） | 倾斜轮少数分区读到的数据明显更大 |
| Shuffle Read 行数 | 1.05（max 66101 / med 63186.5） | **13.51**（max 432492 / med 32011.5） | 与热 key 计数对照的主证据 |
| 耗时 (ms) | 5.61（max 415 / med 74） | 4.39（max 349 / med 79.5） | 倾斜轮耗时 max/中位反而更低，**不能**当倾斜证据 |
| 磁盘 spill Task 数 | 0 | 0 | 两边都没有普遍 spill |

key 分布：均匀轮最大 key 约 141 行（份额 ~0.01%）；倾斜轮 `user_id=1` 为 **400000** 行（40%）。Shuffle Read 最大的那个 Task 读到 **432492** 行：约等于 40 万热 key，再加上同一哈希分区里其余 key（数量接近中位分区的约 3.2 万行）。哈希分区不会让 `user_id=1` 固定落到「分区 1」，必须以 Task 的 Shuffle Read 与 key count 对照为准，二者不必精确相等。

倾斜轮按耗时排序最慢的几个 Task 其实很瘦（约 280–300 KB）；读得最多的热分区 Task 只有约 **139 ms**，并不在最慢名单里。均匀轮耗时 max/中位更高，来自 `local[4]` 下第一波 Task 的启动与 GC，不是数据不均。只看耗时会把结论看反。

### 如何排除「资源不足 / 分区过少」

若只是资源不足或分区过少，更常见的是多数 Task 一起变慢、Shuffle 大小彼此接近，并出现较普遍的 spill / 较长 GC。本轮两边 spill 均为 0，GC 也接近；倾斜只在少数 Task 的 **Shuffle Read / 行数**上凸出。因此支持「key 分布不均」，而不是「两轮都资源不够」。本机 `local` 也看不到 YARN 上 NM 因 Container 上限杀进程。

### 不要误认主现场

- 上游未完成时下游一般还没提交：瓶颈在上游，不要把 pending 下游当成「在等 Shuffle read」。
- 最终把各分区收成很少行的全局聚合，不是本作业的主现场；主现场是已经启动、按 `user_id` 拉取原始订单行的 Join Shuffle Stage（本轮 Stage 4）。

## 证据支持的取舍

| 场景 | 优先看什么 | 不要忘记 |
|---|---|---|
| 怀疑数据倾斜 | 已启动慢 Stage 的 Shuffle Read / 行数分布，并对照 key 计数 | 耗时可能被启动顺序、GC、机器负载拉开；本轮倾斜轮耗时 max/中位反而更低 |
| 怀疑资源不足 | 多数 Task 是否一起慢、Shuffle 是否彼此接近、是否普遍 spill / 长 GC | 只有一两个 Task 数据量凸出时，先不要归因为「整体资源不够」 |
| 本机 `local` 实验 | 适合看清 Join Shuffle 与倾斜形态 | 不要外推集群绝对耗时；看不到跨节点 Fetch，也演示不了 NM 杀进程 |
| 想优化作业 | W10 再测广播 Join、AQE / skew join、加盐等 | 那些会改变 Shuffle 形态，不能和「只改 key 分布」混在同一张结果表里 |

## 易错点与边界

1. **「分配到的 Container 已经是在跑的进程。」** 错。RM 分配时它还只是凭证；NM 启动后才有进程。
2. **「下游 Stage 已经在跑，只是在等上游 Shuffle 写完。」** 错。默认上游 Shuffle Map 全部成功后才提交下游；未启动时去查上游。
3. **「一个 Task 默认可以拥有多个分区。」** 错。默认 1 Task ↔ 1 分区；「Task 太大」通常是分区太少。
4. **「Shuffle 文件要等整个 Job 结束才删；删了就一定要重算。」** 错。Driver 可在不再需要时正常清理且不必重算；意外丢失才重算。
5. **「Executor 堆上限就是 YARN Container 上限。」** 错。Container 通常还有 overhead；超 Container 是 NM 杀进程，与堆 OOM 不是同一层。
6. **「倾斜就是某个 Task 最慢。」** 错。本轮读得最多的 Task 并不最慢；主证据是 Shuffle Read / 行数与 key 计数。
7. **「均匀轮耗时 max/中位更大，所以均匀轮更倾斜。」** 错。均匀轮 Shuffle Read max/中位只有 1.05；耗时差来自 local 启动与 GC。
8. **「热 key 的订单数必须精确等于最胖 Task 的行数。」** 错。同一分区还有其它 key，本轮是 400000 对 432492。
9. **「关掉 AQE / 自动广播是生产建议。」** 错。那只是为了让本轮 Join 走 Shuffle 的实验条件。
10. **「本机 `local[4]` 的墙钟可以外推到 YARN 多 Executor。」** 错。也看不到跨节点拉取和 NM 杀进程。

其它口径：Shuffle Read 是逻辑读取量；一次作业、无重复测量与置信区间；P99 在 16 个 Task 时会非常靠近 max，需同时报告中位数与 max；冒烟规模（默认 2 万行）不能写入正式结论。

## 技术验收与交付状态

- **原计划本周达标是 L3**：能定位慢 Stage，并解释 Shuffle、倾斜和内存压力。
- **技术验收实际通过 L3**（2026-12-08，Asia/Shanghai）。依据是 `/root/spark-lab/results/uniform-01`、`skewed-01`、`compare-01` 的正式对照，以及比较报告中按 Stage 4 的 Shuffle Read / 行数写完的解读（耗时不当证据；无 spill，故非资源不足）。这不是因为概念讲解或 2026-12-04 周末自测先过了就自动算作 L3。
- **本卡片已写出。** W8 知识卡片此前已写好、暂缓入库；与本卡片一并开 PR，不自行合并。第一次求职检查点尚未开始。
- **仓库交付：本卡片待开 PR，未合并。** 技术 L3 与仓库交付分开记录。实验细节以实验机结果目录与比较报告为准；本轮仅入库知识卡片，不附带实验脚本与完整报告（除非另开交付）。

### 来源

数字取自 2026-12-07 正式对照与 2026-12-08 验收解读，未把冒烟结果抄入结果表。

- 均匀轮：`/root/spark-lab/results/uniform-01/`（`run_meta.json`、`query_stats.json`、`metrics/`、eventlog）
- 倾斜轮：`/root/spark-lab/results/skewed-01/`
- 对照汇总：`/root/spark-lab/results/compare-01/`（`summary.txt`、`comparison.md`、`report_draft.md`）
- 实验包：`w9-spark-lab.zip`（解压到 `~/spark-lab` 或 `/root/spark-lab`）
