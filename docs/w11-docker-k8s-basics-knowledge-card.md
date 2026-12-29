# W11 知识卡片：Docker、Kubernetes 基础对象与本地 kind 实践

> Albert · W11：Docker、K8s 架构、Pod、Deployment、Job、Service、ConfigMap、PV/PVC。**原文目标 L2；本次实际评定 L2 基本通过（2026-12-17，Asia/Shanghai）**——kind 集群部署（Job / ConfigMap / PVC）与查日志已实操通过，概念自测已补齐；故障复现实验按本人要求跳过，排障实操顺延至 W12 合并完成。PR **不自行合并**。

## 这周解决什么问题

把容器（Docker）和编排层（Kubernetes）的职责边界拆清，理顺 Pod、Deployment、Job、Service、ConfigMap、PV/PVC 各自管什么；在本机用 kind 把一个数据处理任务从本地镜像导入、Job 运行、ConfigMap 覆盖到 PVC 跨 Pod 持久化完整跑通，并梳理 Pod 启动失败与资源异常的排查顺序。

## 核心概念

### 容器 vs Kubernetes

- **容器（Docker）**：解决应用与依赖的环境打包，以及单机层面的资源与视图隔离（Linux namespaces / cgroups，共享宿主机内核）。
- **Kubernetes**：解决多容器/跨节点的调度与声明式期望状态收敛。
  - **Control Plane**：API Server（统一入口）、etcd（集群状态存储）、Scheduler（为 Pod 选节点）、Controller Manager（持续对比期望状态与实际状态）。
  - **Node**：kubelet（节点代理，落实 Pod 生命周期）与容器运行时。

### Pod、Deployment、Job 各自适合什么场景

| 对象 | 职责与特点 | 典型场景 |
|---|---|---|
| **Pod** | 最小调度单元，本身是易逝（ephemeral）的；裸 Pod 异常退出后没有控制器替它重建 | 临时测试、一次性排障 |
| **Deployment** | 通过 ReplicaSet 维持期望副本数，实例退出会被补齐 | 常驻服务（长期运行、需要副本保持与滚动更新） |
| **Job** | 面向「跑完即结束」的批处理任务，运行到成功即停止 | 数据聚合、离线导入、一次性数据处理任务 |

为什么批处理任务用 Job 而不是 Deployment：数据处理任务正常跑完会退出；如果放进 Deployment，控制器会把正常退出视作副本缺失并反复拉起，而不是按完成收尾。

### Service、ConfigMap、PV / PVC

- **Service**：Pod 重建后 IP 会变化。Service 提供稳定的虚拟 IP，通过标签选择器（Label Selector）动态关联带匹配标签的后端 Pod，为调用方提供稳定访问入口与流量转发。
- **ConfigMap**：把非敏感配置从镜像里剥离。配置写死进镜像时，改配置必须**重新构建镜像**；运行时通过 ConfigMap 注入/挂载覆盖时，只需改配置本身，**镜像不用重做**。
- **PV 与 PVC**：PV 是存储提供方视角，PVC 是使用方（需求方）视角。Pod 挂载 PVC 而不是直接绑定某块具体存储，目的是**解耦**（业务只需声明需要怎样的容量和访问模式，不必写死具体磁盘）。数据能否在 Pod 销毁后留存，取决于存储本身是否独立于 Pod 生命周期，而不是取决于有没有经过 PVC。

## 真实实验：条件与结果

实操日期：**2026-12-16**（Asia/Shanghai）。环境：WSL（`root@zuojinbo`），实验目录 `~/w11-k8s`。

- **集群工具**：选用 **kind**（节点以 Docker 容器形式运行）。集群名 `w11`，节点 `w11-control-plane` Ready，Kubernetes **v1.37.0**；`kube-system` 核心组件（`coredns` ×2、`etcd`、`kindnet`、`kube-apiserver`、`kube-controller-manager`、`kube-proxy`、`kube-scheduler`）及 `local-path-provisioner` 均 Running。
- **本地镜像注意**：kind 节点容器看不到宿主机默认 Docker 镜像缓存，需要执行 `kind load docker-image` 导入集群，并在 Pod 模板中设置 `imagePullPolicy: Never`。

| 实验项 | 关键对象 / 配置 | 观察到的现象与结果 |
|---|---|---|
| 1. 基础批处理 Job | 镜像 `w11-agg:v1`，Job `w11-agg`，`restartPolicy: Never` | 刚创建时立即 `kubectl logs` 报 `waiting to start: ContainerCreating`；容器启动后日志输出 `u1,3,17` / `u2,2,11` / `u3,1,3`，状态 `Complete 1/1` |
| 2. ConfigMap 运行时覆盖 | 镜像 `w11-agg:v2`，ConfigMap `w11-agg-config`（`MIN_AMOUNT: "5"`），Job `w11-agg-config` | 日志输出 `MIN_AMOUNT=5` 及过滤结果 `u1,2,15` / `u2,1,7`，验证无需重改默认逻辑即可通过配置切换行为 |
| 3. PVC 跨 Pod 持久化 | 镜像 `w11-agg:v3`，PVC `w11-agg-data`，写入 Job `w11-agg-pvc`，读取 Pod `w11-agg-reader`（`read.yaml`） | PVC 创建初期处于 `Pending`（kind 默认 `standard` / `local-path` StorageClass 采用 `WaitForFirstConsumer`，等首个消费 Pod 调度后才绑定）；写入 Job 结束后，`w11-agg-reader` 读到一致的过滤结果，验证数据独立于写入 Pod 留存 |

未做实操项说明：Pod 启动失败与资源不足两项故障复现实验按本人要求跳过，改为文字描述与自测覆盖。

## 常见故障状态与排查顺序（概念梳理）

| 状态 | 第一步看什么 | 常见成因 |
|---|---|---|
| **Pending** | `kubectl describe pod` 的 **Events** | 资源请求无法满足（`FailedScheduling`），或卷/PVC/配置未就绪（`FailedMount`、PVC 仍 Pending） |
| **ImagePullBackOff / ErrImagePull / ErrImageNeverPull** | Events 与镜像字段 | 镜像名/tag 错、仓库拉取权限问题、`imagePullPolicy` 不匹配，或 kind 漏做 `kind load docker-image` |
| **CreateContainerConfigError** | Events | 引用的 ConfigMap / Secret 不存在或键名不匹配 |
| **CrashLoopBackOff** | `kubectl describe pod` 的 **Last State / Exit Code / Reason** 与 `kubectl logs --previous` | 容器启动后退出并被反复拉起；**不能直接等同于 OOM**，需区分 `OOMKilled`（如 Exit Code 137）、应用报错或启动命令错误 |

## 易错点与边界

1. **「Deployment 会通过 Service 做负载均衡和副本保持。」** 不准确。维持副本数是 Deployment（经 ReplicaSet）的职责，稳定入口和转发是 Service 的职责，两者不是同一个对象在做。
2. **「ConfigMap 只是方便改配置。」** 漏掉了构建边界：写死进镜像时改配置必须重建镜像；运行时用 ConfigMap 覆盖时不需要重做镜像。
3. **「Pod 直接绑存储，Pod 挂了数据就没了，所以需要 PV 持久化。」** 不成立。数据能不能留下来，取决于存储本身是否独立于 Pod 生命周期；PV/PVC 分层解决的是提供方与使用方的解耦。
4. **「CrashLoopBackOff 就是内存 OOM。」** 不成立。CrashLoopBackOff 只说明容器反复启动失败或退出，OOM 只是其中一种原因，必须先看上次退出原因和前一次容器日志。

## 和前后周的衔接

- **W11**：打通 Docker 与 K8s 基础对象心智，在 kind 集群完成 Job、ConfigMap、PVC 实操与查日志。
- **W12**：进入 Scheduler、`requests`/`limits`、QoS、Probe、HPA 与存储/网络，并结合 Events、Metrics 和日志补齐本周跳过的故障排查实操。

## 材料位置（本机）

- 实验目录（WSL）：`~/w11-k8s`（含 `read.yaml` 及各阶段 Job / ConfigMap / PVC 清单）
- 知识卡片本地副本：`/workspace/w11-docker-k8s-basics-knowledge-card.md`
