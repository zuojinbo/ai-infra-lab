# W10 知识卡片：Spark Join 策略、AQE 与 Flink 对照

> Albert · W10：Broadcast / Shuffle Join、AQE（合并分区 / 动态 Join / skew join）、cache 与分区、批 Join 倾斜观测 vs Flink 反压/状态。**技术 L3 通过（2026-12-08，Asia/Shanghai）**；与 W8、W9 卡片一并开 PR，**不自行合并**。

## 这周解决什么问题

在 W9 已证明「倾斜出现在 Join Shuffle Stage 的 Shuffle Read」之后，弄清两条常见优化旋钮各自改掉什么、证据现场怎么变：①只允许自动广播；②只开 AQE（仍禁止广播）。再用同一套倾斜订单作业做单变量对照，记录计划、Stage / Shuffle 与墙钟；并对照 Flink：同一种热 key 问题，观测入口为何不同。

## 核心概念

### 三条线，不要搅在一起

1. **Shuffle Join**（SortMerge / Shuffle Hash）：两边按 Join 键重新分区（宽依赖 Exchange）→ Shuffle Write / Read → 本地匹配。热 key 会直接反映在某个 Task 的 Shuffle Read / 行数上。W9 关掉广播就是为了稳定走这条路。
2. **Broadcast Hash Join**：小表收集后广播到各 Executor，大表按现有分区本地探测。**一般不为这个 Join 再给大表做按 key 的 Shuffle**；广播走的是另一套分发，不是「在 Shuffle Read 里变身」。
3. **AQE（自适应查询执行）**：不是第四种 Join 算法，而是运行时根据统计**改后续计划**——常见包括合并过小分区、动态把 Shuffle Join 改成广播、对倾斜分区做 skew join 拆分。本周实验刻意把「广播」和「AQE」拆开测。

广播只改善 **Join（等值关联）怎么碰头**；`groupBy` / `distinct` / 显式 `repartition` 等该 Shuffle 还得 Shuffle。

### cache / persist 与 repartition / coalesce（概念）

- **cache / persist**：同一血统要被多个 action 反复用时，才值得物化；单 action 流水线常只有额外开销。标记不等于立刻算完，用完应 `unpersist`。
- **repartition**：通常完整 Shuffle，可加分区或按列重分；**coalesce**：减分区时尽量窄依赖合并。不能用 coalesce 冒充「按 key 对齐」。Shuffle 后大量空分区，可交给 AQE 合并，或人手 coalesce。

### Spark vs Flink（观测入口）

| | Spark（本周批 Join） | Flink（长跑流式） |
|---|---|---|
| 执行叙事 | Job → Stage（Shuffle 边界）→ Task | 算子流水线；并行 subtask |
| 倾斜怎么看见 | 已启动 Stage 的 **Shuffle Read / 行数** max vs 中位，并对照 key 计数 | **反压**、某 subtask 过载、**状态**膨胀 / checkpoint 变慢 |
| 小表思路 | Broadcast Hash Join | 广播维表类能力（另加时间与状态语义） |

偏批、要清晰 DAG / Shuffle 取证 → 更贴 Spark；要低延迟持续处理、状态与 watermark / TTL → 更贴 Flink。AQE **没有**同名 1:1 开关可对到 Flink。

## 真实实验：条件与结果

正式对照 **2026-12-08**（Asia/Shanghai）。环境与 W9 正式口径相同：WSL2、Spark 3.5.10、JDK 17、`local[4]`、2g、`shuffle.partitions=16`、倾斜数据 100 万订单 / 1 万用户 / `seed=42`（`user_id=1` 占 40%）。作业逻辑不变：filter → join(users) → groupBy 聚合。基线为 W9 `results/skewed-01`（AQE=false，broadcast=-1）。**每档只跑一次**；结果目录：`w10-broadcast-skewed-01`、`w10-aqe-skewed-01`、`w10-compare-01`。

| 项目 | 基线 skewed-01 | Opt A 只开广播 | Opt B 只开 AQE |
|---|---|---|---|
| `adaptive.enabled` | false | false | true |
| `autoBroadcastJoinThreshold` | -1 | 10485760（10MB） | -1 |
| `adaptive.skewJoin.enabled` | false | false | true |
| `adaptive.autoBroadcastJoinThreshold` | （默认） | （默认） | **-1**（禁止 AQE 中途改广播） |
| Join 计划 | SortMergeJoin | **BroadcastHashJoin** | SortMergeJoin |
| elapsed_sec | 5.643 | 5.041 | 3.875 |
| result_rows / amount_sum / order_cnt | 10000 / 5053211073 / 1000000 | 同左 | 同左 |

### Opt A：广播

- 总 Shuffle Read：约 **7.34 MB → 132 KB**；主证据 Stage 的 SR 字节/行 max÷中位从 **8.80 / 13.51 → ≈1.04 / 1.05**。
- 剩余小 Shuffle 是 Join **之后** `groupBy` 的 hash 分区交换（约用户数行量级），**不是**订单级 Join Shuffle。
- **倾斜分布没有从数据里消失**；消失的是 Join Shuffle 上的观测现场。groupBy Shuffle 体量小，指标上像「转移并淡化」。
- 墙钟只略降（约 −10%）：本机短作业里读表、本地计算、广播构建与固定开销仍占大头；Shuffle 字节与墙钟不必同比例。跨节点集群上同一改动往往更容易在墙上显现。

### Opt B：AQE（禁广播）

- 最终计划仍是 SortMergeJoin；出现 AdaptiveSparkPlan / AQEShuffleRead（**coalesced**）；eventlog 计划更新 3 次；**未见 skew-split**。
- Join 侧 Shuffle 总量仍约 **7.34 MB**；有效 Task **16 → 3**；行 max÷中位 **13.51 → 1.54**，最胖 Task 仍约 49.5 万行。
- 本轮能下结论的是：**合并分区**发生了；**不能**说「AQE 一定会拆倾斜或改 Join」——改 Join 被配置关掉，拆倾斜也未在计划中出现。

### 优化后如何取证

先认物理计划（以及 AQE 最终更新），再认「这个 Shuffle 属于哪个算子」。不要拿 W9 的 Stage 4 指标硬套；「现场消失」≠「倾斜消失」。墙钟只作参考；先核对三轮结果行一致。

## 证据支持的取舍

| 场景 | 优先做什么 | 不要忘记 |
|---|---|---|
| 维表明显小、要砍 Join Shuffle | 开广播（或确认阈值够大） | 小表装不进内存会反噬 Driver/Executor |
| Shuffle 后大量空/碎分区 | 开 AQE coalesce（或人手 coalesce） | 合并不消灭热 key；skew join 要另看计划是否真拆了 |
| 想测「纯 AQE」 | 显式禁止动态广播，保持单变量 | 不能把「本轮未见改 Join」写成「AQE 永不改 Join」 |
| 流式热 key | 看反压与状态，不硬套 Stage 4 | Spark UI 叙事搬不过去 |

## 易错点与边界

1. **「Broadcast 是在 Shuffle Read 时起作用。」** 错。它通常**跳过**这次为 Join 准备的 Exchange。
2. **「开了广播，倾斜就没了。」** 错。没了的是 Join Shuffle 证据链；数据仍可偏，本地探测或下游聚合仍可能不均。
3. **「AQE 等于自动广播 + 自动拆倾斜。」** 错。本轮只稳定看到 coalesce；能力取决于开关与运行时统计。
4. **「一个 Application 只能有一个 action / Job。」** 错。一次提交可有多个 action，通常对应多个 Job。
5. **`local[4]` 上的墙钟**不能外推集群绝对收益；也看不到 YARN Container 杀进程。

## 和前后周的衔接

- **W9**：固定关广播/AQE，用 Shuffle Read 证明倾斜。  
- **W10**：在同一倾斜作业上拆开测广播与 AQE，并写清取证方式如何随计划变化。  
- **之后**：可测「AQE + 允许动态广播」、加盐、或 YARN 多 Executor 上的网络 Fetch。

## 材料位置（本机）

- 实验包：`/root/spark-lab/w10-spark/`、`/workspace/w10-spark-lab.zip`
- 对照：`/root/spark-lab/results/w10-compare-01/`
- 优化报告：用户提交的 L3 终稿（分析段已验收）
