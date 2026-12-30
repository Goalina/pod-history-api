# pod-history-api 架构文档

> 最后更新：2026-12-04 | 对应代码版本：feat/binding-queue-timeline

## 1. 系统概述

pod-history-api 是一个多集群 K8s Pod 历史记录服务，对外提供符合 resource-deploy-core 3.8.1 规范的查询接口。核心能力：

- **Pod 生命周期历史**：watch 各集群 Pod 事件（ADDED/MODIFIED/DELETED），记录从 Pod 创建（含排队 Pending）到终止的完整生命周期
- **集群卡数快照**：每 5 分钟采集各集群加速卡（NPU/GPU）的总数、已用数、可用数
- **CI 工作流富化**：从 EphemeralRunner（GitHub Actions）/ AtomGit 注解 / Buildkite 注解中提取工作流信息，写入 Pod 记录
- **arc-fed 联邦排队时间线**：采集 Karmada CP 面 ResourceBinding 的排队/释放时间戳（`binding_history` 表），与 Pod 记录 join，输出资源不足被锁（held）→ 分配到集群 的完整排队时间轴（`fed_*` 字段）
- **Pod Event 归档**：各 collector 每 `EVENT_SYNC_INTERVAL`（默认 300s）全量 LIST Pod Event，按白名单（默认 `^\d+-pod$`、`^lease-env-`）落 `event_history`，保留 `EVENT_RETENTION_DAYS`（默认 30 天），供「为什么排队 / 被杀 / 起不来」回溯

## 2. 整体架构

```
┌───────────────────────── 006 管理集群（arc-history namespace）────────────────────────┐
│                                                                                       │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐       ┌──────────────────────┐ │
│  │ collector   │   │ collector   │   │ collector   │  ...  │ api-server           │ │
│  │ gy-006      │   │ gy-003~005  │   │ hk-001      │       │ (ThreadingHTTPServer)│ │
│  │ (in-cluster)│   │ (Vault kube)│   │ (Vault kube)│       │ GET /api/v1/envs/... │ │
│  └──────┬──────┘   └──────┬──────┘   └──────┬──────┘       └──────────┬───────────┘ │
│         │                 │                 │                          │             │
│  ┌──────┴─────────────────┴─────────────────┴──────┐  ┌────────────┐  │             │
│  │           PostgreSQL（共享 DB）                  │←─│ 读写数据   │──┘             │
│  │  pod_history / cluster_card_snapshot            │  └────────────┘                │
│  │  binding_history / event_history                │                                │
│  └─────────────────────────────────────────────────┘                                │
│                                                                                       │
│  ┌──────────────────────────┐  ┌─────────────────────────────────────────────────┐ │
│  │ collector-karmada-cp     │  │ collector-sz-lab                                │ │
│  │ (ER 跨写，不采集 Pod)     │  │ ┌──────────────┐  ┌─────────────────────────┐   │ │
│  │                          │  │ │ vpn sidecar  │  │ collector              │   │ │
│  │ 连 Karmada CP API        │  │ │ (OpenVPN)    │→ │ (连内网 10.0.254.x)   │   │ │
│  └──────────────────────────┘  │ └──────────────┘  └─────────────────────────┘   │ │
│                                └─────────────────────────────────────────────────┘ │
└───────────────────────────────────────────────────────────────────────────────────────┘
```

### 2.1 三种运行模式

| 模式 | 启动线程 | 用途 |
|------|---------|------|
| `collector` | watcher / flush / runner-sync / capacity | 只采集，不提供 HTTP |
| `api` | HTTP / cleanup | 只查询，不采集 |
| `standalone` | 全部 | 单机（开发/测试） |

### 2.2 特殊模式

| 环境变量 | 效果 | 用于 |
|----------|------|------|
| `ER_CROSS_ENRICH_ONLY=true` | 只跑 runner-sync（ER 跨写）+ binding-sync（arc-fed 排队时间线），不 watch Pod / 不采集容量 / 不启动 cleanup | Karmada CP 面 |
| `KUBECONFIG_PATH` | 指定远程集群 kubeconfig（Vault 注入） | 除 gy-006 外所有 collector |

## 3. 当前集群清单

| 集群 ID | 网络接入方式 | kubeconfig 来源 | 说明 |
|---------|-------------|----------------|------|
| gy006 | in-cluster | ServiceAccount | 部署在 006 集群本身 |
| gy003 | 公网 EIP | Vault `gy003` | |
| gy-001 | 公网 EIP | Vault `gy001` | |
| gy-004 | 公网 EIP | Vault `gy004` | |
| gy-005 | 公网 EIP | Vault `gy005` | |
| hk-001 | 公网 EIP | Vault `hk001` | |
| cn12-001 | 公网 EIP | Vault `cn12` | ARC 源集群，有 Liqo 虚拟节点 |
| aiframework-hb3 | 公网 EIP | Vault `aiframework-hb3` | |
| verl-hb3 | 公网 EIP | Vault `verl-hb3` | |
| wlcb-001 | 公网 EIP | Vault `wlcb001` | |
| sh-001 | 公网 EIP | Vault `sh001` | |
| sh-002 | 公网 EIP | Vault `sh002` | |
| wlcb-002 | 公网 EIP | Vault `wlcb002`（`116.204.93.19:6443`，证书 CA 正规校验） | A5：11 节点 / 8×8 卡 Ascend950DT；karmada 成员 |
| **sz-lab** | **VPN sidecar** | Vault `szlab`（内网地址 `10.0.254.194:6443`） | 华为云内网生产集群 |
| **karmada-cp** | 公网 EIP | Vault `karmadacp`（`1.95.146.120:32443`） | Karmada 控制面，ER 补写模式 |

## 4. 数据流与场景

### 4.1 场景 A：标准采集（12 个集群）

```
collector Pod ──watch──→ 目标集群 K8s API
  │                        ├─ Pod 事件 → _extract_record() → 缓冲 → flush → PostgreSQL
  │                        ├─ 每 30s：list EphemeralRunner → Part A（本集群 -workflow 记录富化）
  │                        └─ 每 5min：list nodes + list pods → 容量快照
  └─ 所有数据写入共享 PostgreSQL（cluster 列区分集群）
```

### 4.2 场景 B：Liqo 虚拟节点跨写（cn12-001）

**问题**：ARC 控制器在 cn12 上创建 EphemeralRunner 和 runner Pod，但 job Pod（`-workflow`）经 Liqo 虚拟节点 offload 到远端集群。远端集群的 collector 查不到 ER。

**方案**：cn12 的 collector 在 `_sync_ephemeral_runners` 的 Part B 中，找到 Liqo 虚拟节点上的 runner Pod，把本集群 ER 信息按 `name = <runner>-workflow` 跨写到远端集群的记录：

```sql
UPDATE pod_history SET extend_env_comments = %s
WHERE name = %s
  AND (created_at = '' OR created_at >= %s)  -- 历史空串或 runner 创建时间-1h（Pending 现为 creationTimestamp）
  AND COALESCE(extend_env_comments, '{}') IS DISTINCT FROM %s
```

### 4.3 场景 C：Karmada 分发 + ER 跨写（sz-lab + karmada-cp）

**问题**：ARC 控制器在 Karmada CP 面上创建 EphemeralRunner，job Pod 被分发到成员集群 sz-lab。sz-lab 的 collector 采集 Pod 正常，但查不到 ER（ER 只在 CP 面）。

**关键发现**：Karmada 分发 Pod 到成员集群时，成员集群创建**新的 Pod 对象**（UID 不同）。如果在 CP 面上也跑普通 collector，同一个物理 Pod 会产生两条记录（数据重复）。

**方案**：在 Karmada CP 面部署 `pod-history-collector-karmada-cp`，设 `ER_CROSS_ENRICH_ONLY=true`：
- 只查 CP 面的 EphemeralRunner（每 30s）
- 按 `(namespace, runner_name)` 跨写所有集群的 `-workflow` 记录（SQL 同上，额外加 `_namespace = %s` 过滤）
- **不** watch Pod、**不**采集容量（避免数据重复）
- **（2026-12）每 60s LIST 一次 CP 面的 ResourceBinding**（`spec.schedulerName=arc-dispatcher`），
  按注解提取 `ascend-ci.com/queued-since` / `ascend-ci.com/grant-opened-at`，UPSERT 到
  `binding_history` 表（`first_seen` 只在 INSERT 写入）。用 LIST 而非 watch：时间戳在
  注解里是权威的（dispatcher 时钟），binding 生命周期远大于 LIST 周期。查询时按
  `(namespace, runner_name)` 与 Pod 记录 join 输出 `fed_*` 字段；`released_at` 为空的
  行即"当前排队中"。凭证使用专用只读身份 `pod-history-cp-reader`（清单
  `rbac/karmada-cp-reader.yaml`：ephemeralrunners 与 resourcebindings 的 get/list）。

### 4.4 场景 D：VPN 接入内网集群（sz-lab）

**问题**：sz-lab（华为云内网生产集群）的 API（`10.0.254.194:6443`）从 006 Pod 不可达（无直连路由），公网 EIP 也不可达（安全组未放行 006 出口 IP）。

**方案**：Pod 内加 OpenVPN sidecar：

```
Pod（共享网络命名空间，NET_ADMIN）
├── vpn sidecar: openvpn-sidecar:1.0
│   ├── VPN 隧道到华为云内网（121.36.218.253:1194）
│   ├── 过滤 10.0.0.0/22 推送路由（与 006 Pod CIDR 冲突，否则连 PG 都断）
│   └── 仅走 10.0.254.0/24（生产集群网段）
└── collector: 等 tun0 就绪后启动，kubeconfig 指向 https://10.0.254.194:6443
```

**VPN Secret**：`szlab-vpn-config`（含 `client.conf` + `auth.txt`）

### 4.5 场景 E：upsert 空值保护

`extend_env_comments` 的 upsert 使用 CASE WHEN：

```sql
extend_env_comments = CASE WHEN EXCLUDED.extend_env_comments IN ('', '{}')
                           THEN pod_history.extend_env_comments  -- 保留旧值
                           ELSE EXCLUDED.extend_env_comments     -- 用新值
                      END
```

确保成员集群 collector 写入空 `{}`（因为查不到 ER）时，不会覆盖 karmada-cp 已跨写的工作流信息。

## 5. 数据模型

### 5.1 pod_history（Pod 生命周期，主表）

| 列 | 说明 |
|----|------|
| env_id | Pod UID（主键），Karmada 分发后 CP/成员集群 UID 不同 |
| name / cluster / status | Pod 名称 / 集群 ID / 生命周期状态 |
| created_at | 容器启动时间（`status.startTime`，ISO 8601 UTC）；未调度 Pending 无 `startTime` 时取 Pod 创建时刻兜底，进入 Running 后重写为 `startTime`（issue #82） |
| expires_at | 容器终止时间（ISO 8601 UTC），仅终态有值 |
| ttl_seconds / duration / wait_duration | 运行时长（未调度即删的 `expired` 为排队时长；从未启动终态 `ttl_seconds=0` 而 `duration` 为创建到终止时长）/ 调度等待（未调度记录为 `""`）；查询层另输出 `pending_duration` 与 `fed_*` 联邦排队字段（口径见 API.md） |
| groups / resource_summary / npu_list | 分组 / 资源规格 / NPU 物理卡号 |
| extend_env_comments | CI 工作流信息（GitHub Actions / AtomGit / Buildkite） |
| source | 来源（github-action / atomgit-action / buildkite / unknown） |
| node_ip / _namespace / _node / _image / _exit_code | 内部字段（API 输出时过滤） |

**保留与回填（issue #82）：** 启动迁移在迁移锁内幂等回填存量 `created_at=''` 且 `_pod_created` 非空的行；清理删除条件为 `created_at < cutoff AND created_at != ''`（空串行留给回填，避免滚动升级窗口旧副本写入的空串行被误删）。`_pod_created` 也为空的老行不回填、不清理。

### 5.2 cluster_card_snapshot（集群卡数快照）

| 列 | 说明 |
|----|------|
| cluster + snapshot_time | 主键，每集群每 5 分钟一行 |
| total_cards / used_cards / node_count | 总卡 / 已用 / 有加速卡的节点数 |
| nodes | JSON 数组：`[{node_ip, resource_name, service_type, cards, used}]` |
| status / error | ok / failed（采集失败如实记录） |

### 5.3 binding_history（arc-fed 排队时间线）

| 列 | 说明 |
|----|------|
| env_id | ResourceBinding UID（主键，与 pod_history 的 Pod UID 语义隔离） |
| namespace + runner_name | join 键：`spec.resource.name` = runner 名（workflow pod 名剥 `-workflow`） |
| queued_since / released_at | 注解时间戳：首次被观察到 held / 释放到集群 |
| released_cluster | `spec.clusters[0]`，分配到的成员集群 |
| created_at / first_seen | binding 创建时间（写入时归一化为 isoformat，与清理 cutoff 同形态）/ 采集器首见（识别 dispatcher 停机漏记） |
| cluster | CP 标识（karmada-cp；多联邦 CP 各一行区分） |

`released_at` 为空的行 = 当前仍在排队——**或排队中被取消后残留的行**（binding
被删除后行不再更新，最长存活 30 天）。把这张表当实时队列视图用时，用
`_updated_at` 陈旧度区分：超过约 2×LIST 周期（默认 120s）未更新即 binding
已消失（正常排队中的行每个 LIST 周期都会刷新 `_updated_at`）。保留策略与
pod_history 一致（30 天，按 created_at 清理）。UPSERT 的 `queued_since` /
`released_at` 带空值保护（CASE WHEN 保留旧值，同 4.5 场景 E）：异常路径抓到
空注解时不会覆盖已落库的时间线；坏 `creationTimestamp` 归一化失败写空串
（可被清理、同名去重时不误当最新）。

### 5.4 event_history（Pod Event 归档）

| 列 | 说明 |
|----|------|
| event_key | Event UID（主键）；无 UID 时回退 `cluster\|namespace\|name\|reason\|first_seen` |
| cluster / namespace / name | 归属集群、命名空间、Pod 名（与 `pod_history.name` 对齐） |
| env_id | Pod UID（与 `pod_history.env_id` 对齐，可 join） |
| type / reason / message | Normal/Warning、原因、消息（截断 500 字符） |
| count | Event 聚合次数（`max(旧值, 新值)`） |
| first_seen / last_seen | UTC ISO 8601（`+00:00`）；`first_seen` 只在 INSERT 写入 |
| _updated_at | 采集写入时刻 |

只归档白名单 Pod 名（`EVENT_POD_NAME_PATTERNS`，默认 `^\d+-pod$,^lease-env-`）。
`^\d+-pod$` 实际命中 **Karmada 创建并派发的 `<任务ID>-pod`**（控制面与虚拟集群为主），
成员集群原生负载（listener / buildkite / `-workflow`）不入库：**无事件 ≠ 没发生事件**。

`ON CONFLICT (event_key)` 保留 `first_seen`、`count`/`last_seen` 取 `GREATEST`；
写入前 `first_seen`/`last_seen` 归一为 `+00:00`（K8s 给 `Z`）。清理为分批
`DELETE ... WHERE ctid IN (... LIMIT 10000)`，由单进程（advisory lock）执行。

### 5.5 pod_spec_snapshot（Pod spec 快照）

复用 watcher 已拿到的完整 Pod 对象，白名单同 `event_history`
（`EVENT_POD_NAME_PATTERNS` 默认只命中 `^\d+-pod$`/`^lease-env-`，`-workflow` 不命中，`SKIP_NS` 跳过），每个 `env_id` 只存
**首次出现的一份**（`ON CONFLICT (env_id) DO NOTHING`，不版本化、不随 MODIFIED 更新；`created_at` 早于保留期 cutoff 的 Pod 跳过）。
仅成员集群采集（CP collector 无 Pod watcher）。

| 列 | 说明 |
|----|------|
| env_id | Pod UID（主键，与 `pod_history.env_id` / `event_history.env_id` 对齐） |
| cluster / namespace / name | 归属集群、命名空间、Pod 名 |
| spec | 脱敏后的 Pod JSON 文本：剥 `status` / `metadata.managedFields` / `last-applied-configuration` 及 key 命中 `token|secret|password|passwd|api[_-]?key` 的 annotation；其余 `annotations`/`labels` 保留；容器 `env[].value` 与 `httpHeaders[].value`（probe/lifecycle）置空（保留 key/name 与 `valueFrom`）；`command`/`args`/`volumes` 原样保留 |
| created_at | Pod `creationTimestamp`（UTC ISO 8601 `+00:00`，清理按此列） |
| _updated_at | 首次写入时刻 |

采集钩子：`_initial_scan`（启动时已存在的 Pod，含 Pending；跳过早于保留期 cutoff 的 Pod）与 `_watch_loop`（新事件）。
内存 `_pod_spec_seen` 挡 MODIFIED 洪峰（记录写入时刻，每小时按 30 天保留期修剪）；
写失败不记 seen，下个事件重试；跨重启幂等由 `ON CONFLICT DO NOTHING` 保证。
`_initial_scan` 收集记录按 200 条一批 `execute_values` 写入；索引由 `_ensure_pod_spec_indexes`
按 CONCURRENTLY + 无效索引自愈方式维护。清理并入 `_cleanup_old_history`（30 天 / 6h / advisory lock）；表带 aggressive autovacuum 参数（同 `event_history`）。

## 6. K8s API 最小权限

### 6.1 标准 collector（sz-lab 模板，其他集群同理）

```yaml
# ClusterRole: pod-history-collector-role
rules:
- apiGroups: [""]
  resources: [pods]
  verbs: [get, list, watch]       # watch Pod 事件 + list Pod（对账/容量）
- apiGroups: [""]
  resources: [events]
  verbs: [get, list]              # Pod Event 归档（全量 LIST，白名单过滤后落库）
- apiGroups: [""]
  resources: [nodes]
  verbs: [get, list]              # 容量采集 list_node
- apiGroups: [""]
  resources: [namespaces]
  verbs: [get, list]              # 保留（与 006 模板一致，代码未直接调用）
- apiGroups: [actions.github.com]
  resources: [ephemeralrunners]
  verbs: [get, list]              # EphemeralRunner 富化
```

### 6.2 Karmada CP 采集（karmada-cp 专用，ER 补写 + binding 时间线）

```yaml
# ClusterRole: pod-history-cp-reader-role（最小权限，只读）
# 完整清单（SA + ClusterRole + Binding）见 rbac/karmada-cp-reader.yaml
rules:
- apiGroups: [actions.github.com]
  resources: [ephemeralrunners]
  verbs: [get, list]              # ER 跨集群补写
- apiGroups: [work.karmada.io]
  resources: [resourcebindings]
  verbs: [get, list]              # arc-fed 排队时间线
- apiGroups: [""]
  resources: [events]
  verbs: [get, list]              # CP 创建 <任务ID>-pod 的 Event（event_history）
```

不需要 pods/nodes 权限（不 watch Pod、不采集容量）。CP 面 Pod Event 是事件归档
命中率最高的来源（卡在 CP 未派发的 Pod，Event 只存在于本面）。

### 6.3 权限创建命令（新集群接入时）

```bash
# 在目标集群上执行（需要 admin kubeconfig）
cat <<'EOF' | kubectl apply -f -
apiVersion: v1
kind: Namespace
metadata:
  name: arc-history
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: pod-history-collector
  namespace: arc-history
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: pod-history-collector-role
rules:
- apiGroups: [""]
  resources: [pods]
  verbs: [get, list, watch]
- apiGroups: [""]
  resources: [namespaces]
  verbs: [get, list]
- apiGroups: [""]
  resources: [nodes]
  verbs: [get, list]
- apiGroups: [actions.github.com]
  resources: [ephemeralrunners]
  verbs: [get, list]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: pod-history-collector-binding
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: pod-history-collector-role
subjects:
- kind: ServiceAccount
  name: pod-history-collector
  namespace: arc-history
---
apiVersion: v1
kind: Secret
metadata:
  name: pod-history-collector-token
  namespace: arc-history
  annotations:
    kubernetes.io/service-account.name: pod-history-collector
type: kubernetes.io/service-account-token
EOF

# 生成最小权限 kubeconfig
TOKEN=$(kubectl -n arc-history get secret pod-history-collector-token -o jsonpath='{.data.token}' | base64 -d)
CA=$(kubectl -n arc-history get secret pod-history-collector-token -o jsonpath='{.data.ca\.crt}')
cat > kubeconfig.yaml <<EOF
apiVersion: v1
kind: Config
clusters:
- name: <cluster-id>
  cluster:
    server: https://<API地址>:<端口>
    certificate-authority-data: ${CA}
users:
- name: pod-history-collector
  user:
    token: ${TOKEN}
contexts:
- name: default
  context:
    cluster: <cluster-id>
    user: pod-history-collector
current-context: default
EOF
```

### 6.4 Vault 存储

kubeconfig 存入 Vault 后由 Deployment 的 Vault Agent 注入：

```
Vault 路径: internal/data/ascend/npu-exporter
Key 命名:   <集群ID去掉连线和前缀>（如 gy001 / hk001 / szlab / karmadacp）
```

## 7. 对外接口

| 路由 | 模式 | 分页 | 用途 |
|------|------|------|------|
| `GET /api/v1/envs/history` | api | ❌（全量返回） | 全部来源 Pod 历史 |
| `GET /api/v1/envs/history/atomgit` | api | ✅ limit/offset | 仅 AtomGit CI |
| `GET /api/v1/envs/history/<cluster>` | api | 透传 | 远程集群 history 代理 |
| `GET /api/v1/envs/remote-history` | api | 每集群透传（默认 200，1~1000） | 全集群远程 history 聚合（fan-out） |
| `GET /api/v1/clusters/capacity` | api | ❌ | 各集群卡数（不带时间=最新，带时间=区间） |
| `GET /api/v1/pod/events` | api | ✅ limit/offset | Pod Event 归档（时间窗 + 白名单 Pod） |
| `GET /api/v1/health` | any | - | 健康检查 |

### 7.1 远程 history 聚合（fan-out）

`GET /api/v1/envs/remote-history` 并发查询 `REMOTE_HISTORY_TARGETS`（JSON，key=集群标识）配置的远程集群 `resource-api` `/api/v1/envs/history` 并合并返回：

- **传输**：与单集群代理相同，经目标 apiserver `pods/portforward` 隧道访问 `arc-system/resource-api`；目标集群统一使用专用 SA `arc-system/pod-history-remote`（`rbac/pod-history-remote.yaml`），kubeconfig 由 Vault 注入，api-key 从目标 `arc-system/api-keys` Secret 按 caller `pod-history-reader` 选取（缓存按 kubeconfig 隔离）
- **并发与超时**：共享有界线程池 + 入口并发上限 `REMOTE_FANOUT_MAX_CONCURRENCY`（超限 503）；远程 K8s 调用 `REMOTE_K8S_TIMEOUT`、握手 `REMOTE_PF_HANDSHAKE_TIMEOUT`、隧道读写 `REMOTE_HISTORY_TIMEOUT`、整体 deadline `REMOTE_FANOUT_TIMEOUT`；portforward 握手用看门线程兜底，按目标设上限 `REMOTE_PF_MAX_WATCHDOG`（挂死线程占名额，超限仅该目标 fail-fast）
- **聚合语义**：每条 env 追加 `cluster` 字段并按集群名稳定排序；`count`/`total` 为各集群总匹配数之和（`total` 仅全部成功集群都上报时输出）；`has_more` 任一真；`limit`/`offset` 透传各集群、各集群自自分页（跨集群统一翻页不可用）
- **失败语义**：单集群失败跳过并记入 body `failed_clusters`（`<集群>:<短码>`，按集群名排序）；零成功且非纯 protected-skip 时返回 502；`access_token` 保护的目标在单查时校验（401）、全量时按 `protected-skip` 跳过；入口校验 `limit` 1~1000、`offset` ≥ 0
- **部署**：api-server 注入各目标的 kubeconfig（Vault key `remote<集群>`）；sz-lab 经独立 VPN 代理 Deployment/Service `pod-history-szlab-vpn-proxy` 接入（openvpn-sidecar + `vpn_proxy.py` TCP `5443 → 内网 apiserver`，kubeconfig 用代理地址 + `tls-server-name`），VPN 故障只影响 sz-lab 目标、不影响 api-server Pod readiness；`pod-history-collector-sz-lab` 仍自带 vpn sidecar；目标端点必须从部署集群可达（部分集群走内网地址，详见运维交接文档）

## 8. 已知限制与待办

| Issue | 说明 |
|-------|------|
| #10 | 主路由大时间窗口无分页（35 万行 23s） |
| #9 | AtomGit collector 每 30s 刷 ER 404 日志 |
| - | TEXT 时间戳跨时区比较（parse_iso 未统一 UTC） |
| - | k8s 客户端无请求超时（集群不可达时重试 ~9 分钟） |
| - | cluster 命名不一致（gy003/gy006 vs gy-001/gy-004） |
| - | event_history 只收白名单 Pod 名，白名单外 Event 过期无法补采（不可逆） |
| - | Event 随 Namespace 删除消失，300s 轮询且 namespace 生命周期 < 5min 时会漏 |
| - | Event 归档停机超过 `--event-ttl`（默认 1h）会永久丢数（轮询无 RV 回放） |
| - | remote-history：上游 resource-api 版本不一致（部分集群忽略 `limit`、不返回 `total`），聚合层只能透传参数；跨集群统一翻页不可用 |
| - | remote-history：失败集群耗时受单目标超时链影响（K8s 15s + 握手 15s + socket 30s），全量请求延迟受最慢目标拖累（整体 deadline 兜底） |
| - | **容量上线复核义务**：`EVENT_RETENTION_DAYS=30` 只是默认值，上线 24h 后必须用试点库 `pg_total_relation_size('event_history')` × 30 对照 PVC 余量复核；超余量 60% 先降到 14 天，超 85% 扩卷（白名单命中率按集群 0.26%~100%，不能外推） |

## 9. 新集群接入流程

1. **准备**：在目标集群创建 Namespace + ServiceAccount + ClusterRole + Binding + Token Secret（见 6.3）
2. **生成 kubeconfig**：用 ServiceAccount token + 集群 CA + API 地址生成（见 6.3）
3. **存入 Vault**：`internal/data/ascend/npu-exporter` 下对应 key
4. **写 Deployment**：在 deploy.yaml 追加（参照现有模板）
5. **提 PR**：走 squash merge 流程
6. **构建镜像**：从 main 构建新镜像（`docker build + push`，tag `YYYYMMDD-HHMM`）
7. **bump tag + apply**：更新 deploy.yaml 全部 tag → `kubectl apply`
8. **验证**：collector pod Running → 日志正常 → DB 有数据 → 容量快照桶齐

### 9.1 VPN 集群额外步骤

- 在 006 集群创建 Secret `szlab-vpn-config`（VPN 配置 + 认证）
- VPN 配置需过滤冲突路由（`pull-filter ignore "route 10.0.0.0"` + `route 10.0.254.0 255.255.255.0`）
- Deployment 需加 vpn sidecar + `NET_ADMIN` + `/dev/net/tun` hostPath
- kubeconfig 的 server 用**内网地址**（VPN 可达），需确认服务端证书 SAN 包含该地址

### 9.2 Karmada CP 集群额外步骤

- Deployment 设 `ER_CROSS_ENRICH_ONLY=true`
- ClusterRole 用专用只读身份 `pod-history-cp-reader`（清单 `rbac/karmada-cp-reader.yaml`：`ephemeralrunners` + `resourcebindings` 的 get/list）
- **不要**加 watch Pod 权限（CP 面和成员集群 Pod UID 不同，会产生重复记录）
