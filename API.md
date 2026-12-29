# API 接口文档

## 路由总览

系统提供四类查询路由：两类 **Pod 历史**（`/envs/history`、`/envs/history/atomgit`，单条记录结构一致）、**远程集群 resource-api 代理与聚合**（`/envs/history/<cluster>` 单集群、`/envs/remote-history` 全集群 fan-out）、一类 **集群卡数快照**（`/clusters/capacity`，记录结构不同，见文末章节）、**Pod Event 归档**（`/pod/events`）。

| 路由 | 查询范围 | 分页 | 适用场景 |
|---|---|---|---|
| `GET /api/v1/envs/history` | **全部来源**的 Pod（`github-action` / `atomgit-action` / `buildkite` / `unknown`），可选 `?source=` 过滤单一来源 | ✅ `limit`/`offset`（默认 1000，1~5000） | 跨来源统计、NPU 占用汇总 |
| `GET /api/v1/envs/history/atomgit` | **仅 AtomGit CI**（`source=atomgit-action`）拉起的 Pod | ✅ `limit`/`offset` 分页 | 只关心 AtomGit CI 任务、数据量大需翻页 |
| `GET /api/v1/envs/history/<cluster>` | **远程代理**：目标集群 `resource-api` 的 env 历史（如 `wlcb`） | 由上游决定（透传 `limit`/`offset`） | 查询由 resource-api 管理、本服务未采集的集群历史 |
| `GET /api/v1/envs/remote-history` | **远程聚合（fan-out）**：并发查询所有远程集群 `resource-api`，env 追加 `cluster` 字段，单集群失败记入 body `failed_clusters`，全失败 502 | 每集群上限（默认 200，1~1000） | 一次查询跨全部 resource-api 集群 |
| `GET /api/v1/clusters/capacity` | 各集群加速卡 **总/已用/可用**（含节点级明细） | ❌ | 集群卡数总览与趋势 |
| `GET /api/v1/pod/events` | **Pod Event 归档**（白名单 Pod 的 OOMKilled / FailedScheduling 等） | ✅ `limit`/`offset` | 排障：为什么排队 / 被杀 / 起不来 |
| `GET /api/v1/pod/spec` | **Pod spec 快照**（白名单 Pod 首次出现时的脱敏 JSON） | — | 排障：当时 Pod 配置长什么样 |
| `GET /api/v1/health` | 健康检查 | — | 探活 |

两个路由共享同一套过滤参数（`start_time` / `end_time` / `match_mode` / `status` / `name_prefix` / `cluster`）与分页参数（`limit` / `offset`），下方「请求参数」「分页参数」章节通用。唯一差异是 `source` 过滤：主路由支持可选 `?source=`（如 `source=buildkite`），不传则返回全部来源；`/atomgit` 在过滤条件上**额外固定** `source = atomgit-action`，调用方无需也无法传 `source`。

### 两个路由的输入输出对照

| | `GET /api/v1/envs/history` | `GET /api/v1/envs/history/atomgit` |
|---|---|---|
| **必填输入** | `start_time`、`end_time` | 同左 |
| **可选输入** | `match_mode`、`status`、`name_prefix`、`cluster`、`source`、`limit`、`offset` | 同左（但 `source` 固定为 `atomgit-action`） |
| **返回范围** | 全部来源 | 仅 `atomgit-action` |
| **是否分页** | 是，默认每页 1000 条（上限 5000） | 是，默认每页 1000 条（上限 5000） |
| **输出顶层字段** | `count`、`limit`、`offset`、`has_more`、`envs` | `count`、`limit`、`offset`、`has_more`、`envs` |
| **单条记录结构** | 完全一致（含 `source` 字段） | 完全一致 |

### 分页参数（主路由与 `/atomgit` 通用）

主路由与 `/atomgit` **均强制分页**：SQL 层下推 `LIMIT/OFFSET`，避免大时间窗口全量拉取把 API server 内存打爆（实测 2 天窗口约 15 万行即可触发 2Gi OOM，issue #10）。

| 参数 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `limit` | integer | `1000` | 每页返回条数，取值范围 `1 ~ 5000`，越界返回 400 |
| `offset` | integer | `0` | 跳过的记录数，取值范围 `0 ~ 100000`（第 N 页 offset = (N-1) × limit），越界返回 400 |

响应在 `count` / `envs` 基础上包含：

| 字段 | 类型 | 说明 |
|---|---|---|
| `limit` | integer | 本次生效的每页条数 |
| `offset` | integer | 本次生效的偏移量 |
| `has_more` | boolean | 是否还有下一页（服务端多取 1 条判断，不执行 `COUNT(*)`） |

```json
{
  "count": 1000,
  "limit": 1000,
  "offset": 0,
  "has_more": true,
  "envs": [ /* ... 单条结构见下方字段说明 ... */ ]
}
```

> `count` 为**本页**返回条数（非总匹配数）；排序为 `created_at DESC, env_id DESC`（`env_id` 为唯一 tie-breaker，保证同秒记录翻页不重不漏）。
> 不返回 `total`：计算总数需要回表扫描全部命中行，在百万行表上月份区间要十几秒，且与 `limit` 无关（会导致取 1 条和取 1000 条一样慢）。
> 翻页判断：`has_more=true` 表示还有下一页（等价于本页 `count == limit`）；`has_more=false` 即最后一页。
> **兼容性提示**：主路由此前不分页、返回窗口内全部记录；现未传 `limit` 时最多返回 1000 条（响应带 `has_more` 标识，不再静默截断），需要更多请按 `offset` 翻页或缩小时间窗/加过滤条件。

### 快速用法示例

```bash
# 主路由：查某时间段全部来源的 Pod（默认每页 1000 条，翻页用 offset）
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history?\
start_time=2026-09-20T00:00:00Z&end_time=2026-09-20T23:59:59Z"

# 主路由：翻页，每页 100 条取第 3 页（offset = 2 × 100）
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history?\
start_time=2026-09-20T00:00:00Z&end_time=2026-09-20T23:59:59Z&limit=100&offset=200"

# atomgit 路由：查 AtomGit CI 的 Pod，第 1 页（默认每页 1000）
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history/atomgit?\
start_time=2026-09-20T00:00:00Z&end_time=2026-09-20T23:59:59Z"

# atomgit 路由：翻页，每页 100 条取第 3 页（offset = 2 × 100）
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history/atomgit?\
start_time=2026-09-20T00:00:00Z&end_time=2026-09-20T23:59:59Z&limit=100&offset=200"

# atomgit 路由：结合 cluster 过滤缩小范围
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history/atomgit?\
start_time=2026-09-20T00:00:00Z&end_time=2026-09-20T23:59:59Z&cluster=wlcb-001"
```

---

## 远程 history 聚合（fan-out）

查询所有远程集群（`REMOTE_HISTORY_TARGETS`）的 resource-api env 历史并合并返回。

```
GET /api/v1/envs/remote-history?start_time=...&end_time=...[&cluster=xxx][&name_prefix=...][&status=...][&match_mode=created|released|overlap][&limit=50][&offset=0]
```

- `start_time`/`end_time` 必填，透传各集群；`cluster` 可选（单查一个，须为配置的目标名）
- 每条 `envs[]` 追加 `cluster` 字段标识来源，按集群名稳定排序
- 单集群失败跳过，失败原因放在 body 的 `failed_clusters`（`"<集群>:<短错误码>"`，按集群名排序），HTTP 仍 200；
  **全部目标失败**（零成功且非纯 protected-skip）返回 502，body 同样含 `failed_clusters`；入口并发超过上限返回 503（`fanout busy`）
- 聚合口径：`count`/`total` 为各集群**总匹配数**之和（上游 count 即总匹配数，非本页条数；`total` 仅在所有成功集群都上报时输出，全 protected-skip 时为 0）；
  `has_more` 为任一集群为真；`limit`/`offset` 透传给各集群、各集群自自分页——**跨集群统一翻页不可用**（每集群上限，非全局上限）
- 入口校验：`limit` 1~1000、`offset` ≥ 0、非法参数 400（防上游 422 被吞成集群故障）
- 目标配置 `access_token` 时：单查须带匹配 token（401 否则）；全量查询时受保护目标计入 `protected-skip` 跳过

```json
{
  "count": 430,
  "total": 430,
  "has_more": true,
  "limit": 50, "offset": 0,
  "envs": [ { "env_id": "...", "name": "env", "status": "released", ..., "cluster": "hk-001" } ],
  "failed_clusters": ["sz-lab:timeout"]
}
```

## `GET /api/v1/envs/history`

查询 Pod 历史记录，符合 resource-deploy-core 3.8.1 规范。

---

### 请求参数

**必填**

| 参数 | 类型 | 示例 | 说明 |
|---|---|---|---|
| `start_time` | string | `2026-07-01T00:00:00Z` | 查询起始时间，ISO 8601 格式 |
| `end_time` | string | `2026-07-13T23:59:59Z` | 查询结束时间，ISO 8601 格式 |

**可选**

| 参数 | 类型 | 默认值 | 示例 | 说明 |
|---|---|---|---|---|
| `match_mode` | string | `created` | `overlap` | 时间匹配模式，见下表 |
| `status` | string（可多值） | — | `status=released&status=rejected` | 按状态过滤 |
| `name_prefix` | string | — | `my-job-` | 按 Pod 名称前缀过滤 |
| `cluster` | string | — | `gy006` | 按集群 ID 过滤 |
| `source` | string | — | `buildkite` | 按来源过滤（`github-action` / `atomgit-action` / `buildkite` / `unknown`），不传返回全部来源 |
| `limit` | integer | `1000` | 每页返回条数，取值范围 `1 ~ 5000`，越界返回 400 |
| `offset` | integer | `0` | 跳过的记录数，取值 `0 ~ 100000`（第 N 页 offset = (N-1) × limit），越界返回 400 |

**`match_mode` 取值**

| 值 | 过滤逻辑 | 适用场景 |
|---|---|---|
| `created` | `created_at` 在 `[start_time, end_time]` 内 | 查某个时间段内**启动**的 Pod（含未调度的排队 Pod：无 `startTime` 时 `created_at` 取 Pod 创建时刻） |
| `released` | `expires_at` 在 `[start_time, end_time]` 内（排除未终止的） | 查某个时间段内**结束**的 Pod |
| `overlap` | Pod 占用区间与 `[start_time, end_time]` 有交集（仅**已绑定节点**的 Pod；未调度的排队 Pod 不计入；极短窗口内已绑定节点但 kubelet 尚未 admit 的 Pod 可能按 Pod 创建时刻计入） | 查某个时间段内**正在运行**的 Pod（包括之前启动的、之后结束的） |

---

### 响应格式

```json
{
  "count": 1,
  "limit": 1000,
  "offset": 0,
  "has_more": false,
  "envs": [
    {
      "env_id": "08610abf-4ec8-4631-87c-731cfe6b0669",
      "name": "my-job-abc123-workflow",
      "cluster": "gy006",
      "status": "released",
      "created_at": "2026-07-13T10:00:00+00:00",
      "expires_at": "2026-07-13T12:30:00+00:00",
      "ttl_seconds": 9000,
      "duration": "2h30m",
      "wait_duration": "5s",
      "pending_duration": "5s",
      "groups": {
        "my-namespace": { "device_count": 1 }
      },
      "extend_env_comments": {
        "workflow_ref": "my-org/my-repo/.github/workflows/ci.yml@refs/heads/main",
        "workflow_run_id": "12345678901",
        "job_display_name": "build",
        "job_id": "42",
        "job_repository": "my-org/my-repo",
        "runner_id": "99",
        "organization": "my-org",
        "repository": "my-org/my-repo"
      },
      "resource_summary": {
        "total_devices": 1,
        "devices": [
          {
            "cpu": "4",
            "memory": "8Gi",
            "npu": 2,
            "pool": "npu-pool-1",
            "res_type": "npu",
            "device_model": "910b",
            "group": "my-namespace"
          }
        ]
      },
      "node_ip": "10.0.1.50",
      "npu_list": ["0", "1"],
      "fed_queue_since": "",
      "fed_hold_duration": "",
      "fed_released_at": "",
      "fed_released_cluster": "",
      "fed_propagation_duration": "",
      "fed_total_queue_duration": ""
    }
  ]
}
```

---

### 错误响应

```json
{ "error": "start_time 和 end_time 为必填参数，格式: 2026-06-10T00:00:00Z", "count": 0, "envs": [] }
```

| 状态码 | 触发条件 |
|---|---|
| `400` | 缺少 `start_time` 或 `end_time` / 时间格式非法 / `start_time > end_time` / `match_mode` 取值非法 / `limit` 非整数或超出 `1 ~ 5000` / `offset` 非整数或超出 `0 ~ 100000` |
| `404` | 请求路径不匹配 |

---

### 字段说明

#### 顶层

| 字段 | 类型 | 说明 |
|---|---|---|
| `count` | integer | 本页返回的记录条数（非总匹配数） |
| `limit` | integer | 本次生效的每页条数（默认 1000，上限 5000） |
| `offset` | integer | 本次生效的偏移量（上限 100000） |
| `has_more` | boolean | 是否还有下一页 |
| `envs` | array | 记录列表，按 `created_at DESC, env_id DESC` 稳定排序（最新在前） |

---

#### `envs[].env_id`

- **类型：** string
- **示例：** `"08610abf-4ec8-4631-87c-731cfe6b0669"`
- **说明：** Pod 的 Kubernetes UID，全局唯一。同一 Pod 从创建到删除，UID 不变。接口用此字段作为记录的唯一标识

---

#### `envs[].name`

- **类型：** string
- **示例：** `"my-job-abc123"`
- **说明：** Pod 名称，对应 K8s 的 `metadata.name`
- **GHA 场景：** GitHub Actions Runner Pod 名称以 `-workflow` 结尾（如 `runner-abc123-workflow`）。系统检测到此后缀时，会自动查找同 namespace 下名为 `runner-abc123` 的 `EphemeralRunner` CRD，将工作流信息填入 `extend_env_comments`

---

#### `envs[].cluster`

- **类型：** string
- **示例：** `"gy006"`、`"hk-001"`、`"aiframework-hb3"`
- **说明：** 该 Pod 所属的集群标识。由 collector 的 `CLUSTER_ID` 环境变量指定，通过 `cluster` 查询参数可按集群过滤

---

#### `envs[].status`

- **类型：** string
- **取值：** `provisioning` | `active` | `released` | `rejected` | `expired`
- **映射关系：**

| 值 | 对应 K8s Phase | 含义 |
|---|---|---|
| `provisioning` | `Pending` | 等待调度、镜像拉取或资源分配 |
| `active` | `Running` | 容器正在运行 |
| `released` | `Succeeded` | 所有容器正常退出 |
| `rejected` | `Failed` | 至少一个容器异常退出 |
| `expired` | `Unknown` | 节点失联导致状态不可达 |

- **补充：** 若 Pod 在 Running/Pending 状态被直接删除（未走正常终止流程），状态也会被设为 `expired`

---

#### `envs[].created_at`

- **类型：** string（ISO 8601）
- **示例：** `"2026-07-13T10:00:00+00:00"`
- **说明：** 容器**开始运行**的时间点，即 Pod 从 Pending 进入 Running 的时刻（`status.startTime`）；**未调度的 Pending Pod** 没有 `startTime`，此时取 Pod 创建时刻（`metadata.creationTimestamp`）兜底，使排队中的 Pod 可按 `match_mode=created` 查询；进入 Running 后该值更新为 `startTime`
- **时间桶漂移：** 同一 Pod 在 Pending 期间按 Pod 创建时刻参与 `match_mode=created` 过滤，进入 Running 后改写为 `startTime`，可能从一个时间桶跳到另一个时间桶；按小时聚合或增量游标拉取的消费方需知悉（同一 Pod 可能重复出现或从窗口消失）
- **与 `pending_duration` 的关系：** `pending_duration = created_at - Pod创建时间`（`wait_duration` 在联邦记录上被覆盖为总等待，直连记录上与 `pending_duration` 同值；未调度记录该字段为 `""`）
- **用途：** `match_mode=created` 依据此字段过滤

---

#### `envs[].expires_at`

- **类型：** string（ISO 8601）或空字符串 `""`
- **示例：** `"2026-07-13T12:30:00+00:00"` 或 `""`
- **说明：** 容器**终止**的时间点，取自容器 `state.terminated.finishedAt`
- **条件：** 仅已终止的 Pod 有值（`released`/`rejected`/`expired`），运行中的 Pod 为空字符串
- **用途：** `match_mode=released` 依据此字段过滤；`match_mode=overlap` 结合 `created_at` 判断生命周期交集

---

#### `envs[].ttl_seconds`

- **类型：** integer
- **示例：** `9000`
- **说明：** 容器实际运行的秒数，计算方式：`expires_at - created_at`；**从未调度的 Pod**（排队中即被删除，`status=expired`）没有运行段，此时为排队等待时长（`expires_at` − Pod 创建时刻）
- **条件：** 仅已终止 Pod 且两个字段都存在时才计算，运行中 Pod 为 `0`
- **存量数据：** 上述未调度即删的排队时长语义仅对新采集记录保证；历史回填只补 `created_at`，存量此类 `expired` 行可能为 `ttl_seconds=0` / `duration=""`（不回填）

---

#### `envs[].duration`

- **类型：** string
- **示例：** `"2h30m"`、`"1d5h4m3s"`、`"30s"`、`"0s"`
- **说明：** 运行时长的可读格式，按天/小时/分钟/秒组合，非零单位才出现
- **已终止 Pod：** 一般等于 `ttl_seconds` 的格式化（从未调度即被删的 Pod 为排队时长；存量历史行见 `ttl_seconds` 说明）；**从未启动的终态记录**（如 failed-before-start，`status=rejected`、无 `startTime`）`ttl_seconds=0`，`duration` 为 Pod 创建到终止的时长，二者不等
- **运行中/排队中 Pod：** 由 API **实时计算** `当前时间 - created_at`，每次查询结果可能不同（`provisioning` 的 `duration` 即已排队时长）

---

#### `envs[].wait_duration`

- **类型：** string
- **示例：** `"5s"`、`"2m10s"`、`"0s"`
- **说明：** 任务**开始等到容器开始运行**的等待时长。直连提交（不经联邦）= Pending 阶段耗时（同 `pending_duration`）；联邦提交 = 总等待（hold + Work 传播 + Pending，同 `fed_total_queue_duration`）。用于"任务等了多久才跑起来"的统计
- **计算：** 直连：`status.startTime - metadata.creationTimestamp`；联邦：`status.startTime - fed_queue_since`
- **未调度记录：** 无 `status.startTime` 时为 `""`；已排队时长看 `duration`
- **联邦记录值覆盖：** 命中 ResourceBinding 且已开始运行的记录，此字段值同
  `fed_total_queue_duration`，下游按 `wait_duration` 统计"等待多久跑起来"时
  自动覆盖此前看不见的联邦排队段。覆盖发生在查询输出层，纯 Pending 原值见
  `pending_duration`，数据库亦存有原值。**边界：** `/api/v1/envs/history/<cluster>`
  代理路由为远端实例响应的原样透传，远端未升级时无此覆盖（也无
  `pending_duration`），从代理路由统计需注意版本

---

#### `envs[].pending_duration`

- **类型：** string
- **示例：** `"5s"`、`"2m10s"`、`"0s"`
- **说明：** Pod 从创建到容器开始运行的等待时长，即**纯 Pending 阶段**耗时
  （调度等待、镜像拉取、资源分配等），全记录统一口径、不受提交路径影响——
  `wait_duration` 的原语义整体迁移至此
- **计算：** `status.startTime - metadata.creationTimestamp`（即未覆盖前的
  `wait_duration`）
- **未调度记录：** 未调度的排队记录（无 `status.startTime`）该字段为 `""`，
  此时 `created_at` 为 Pod 创建时刻兜底；已排队时长看 `duration`
- **用途：** 集群调度 / Pending 性能分析一律读此字段；联邦记录的
  `wait_duration` 已被总等待覆盖，勿再用于该场景

---

#### `envs[].fed_queue_since` / `fed_hold_duration` / `fed_released_at` / `fed_released_cluster` / `fed_propagation_duration` / `fed_total_queue_duration`

- **类型：** string（时间字段为 ISO 8601，时长字段与 `wait_duration` 同格式）
- **示例：**
  ```json
  {
    "fed_queue_since":   "2026-12-03T02:00:00Z",
    "fed_hold_duration": "18m40s",
    "fed_released_at":   "2026-12-03T02:18:40Z",
    "fed_released_cluster": "gy-004",
    "fed_propagation_duration": "20s",
    "fed_total_queue_duration": "21m10s"
  }
  ```
- **说明：** arc-fedsched 联邦排队时间线。6 个字段**全量出现**，缺省值为
  空串 `""`（与 `created_at` / `wait_duration` 的缺省语义一致，响应 schema
  稳定）。直连提交（不经联邦）与关联降级的记录全组为 `""`。时间轴：
  ```
  fed_queue_since ─(fed_hold_duration)─ fed_released_at ─(Karmada Work 传播)─ Pod 创建
                  ─(pending_duration)─ 容器运行
  fed_total_queue_duration = 容器开始运行时刻 − fed_queue_since
  ```
- **来源：** Karmada CP 面 ResourceBinding 上的注解
  （`ascend-ci.com/queued-since`、`ascend-ci.com/grant-opened-at`），按
  `(namespace, runner 名)` 与 Pod 记录关联
- **提交路径判别：** `fed_queue_since` 与 `fed_released_at` 均为 `""` = 直连
  提交（或极少数关联降级——服务端日志会有 warning，可区分）
- **适用范围：** "全量出现"语义保证于本实例直接返回的
  `/api/v1/envs/history`（含 `/atomgit`）；`/api/v1/envs/history/<cluster>`
  是远端实例响应的**原样透传**，`fed_*` 形态以远端实例版本为准（滚动升级
  期或异构远端可能 schema 混杂）
- **口径注意（`fed_propagation_duration`）：** 同一 join 键使 runner pod 记录
  与 `-workflow` 记录都带该字段，两者口径不同——runner pod 记录上是真·
  Karmada Work 传播延迟；`-workflow` 记录上额外叠加 runner 启动 + job pod
  创建耗时。统计传播延迟请以 runner pod 记录为准。
- **字段取值条件（不满足时为 `""`，不是字段缺席）：**
  - `fed_hold_duration`：排队与释放时间戳都存在才有值
  - `fed_propagation_duration`：需要 `_pod_created`（新采集的记录起存，历史记录为 `""`）
  - `fed_total_queue_duration`：Pod 已开始运行才有值（排队中的记录为 `""`）
  - binding 仍在排队（未释放）：基础字段有值，时长字段全为 `""`
  - binding 存在但从未排队（资源充足直接放行，dispatcher 未 stamp
    `queued-since`）：`fed_queue_since` 为 `""` 而 `fed_released_at` /
    `fed_released_cluster` 有值——与直连（全组 `""`）不同形态，勿当作异常排查
- **语义注意：** `queued-since` 是 dispatcher **首次观察到** binding 被锁住的
  时刻；dispatcher 停机或冷启动慢的时段会低估 hold 时长（数据库
  `binding_history.first_seen` 可用于识别漏记）。shadow 灰度期 binding 照常被
  stamp/释放，期间数据是切换基线而非正式容量数据。仍在排队（未释放）的记录
  时长字段为 `""`。

---

#### `envs[].groups`

- **类型：** object
- **示例：** `{"my-namespace": {"device_count": 1}}`
- **说明：** 以 namespace 分组，key 是 namespace 名称，`device_count` 是该 namespace 下的容器数量
- **注意：** 单 Pod 记录通常只有一个 namespace 条目

---

#### `envs[].extend_env_comments`

- **类型：** object
- **说明：** 扩展元信息，用于关联 CI 工作流数据。字段结构取决于 `source`
- **触发条件：**
  - `source=github-action`：Pod 名称以 `-workflow` 结尾时，由采集器查询 EphemeralRunner CRD 异步填充
  - `source=atomgit-action`：采集时直接从 `octopus.io/` 前缀 annotation 提取
  - 多机 CI worker pod（LWS / Volcano Job 等）：由采集器关联到拉起它的 `-workflow` job pod 后，继承该 job 的 `source` 与 `extend_env_comments`（含 PR / workflow_run_id 等信息）
  - 其余情况为空对象 `{}`
- **子字段（`source=github-action`）：**

| 字段 | 类型 | 示例 | 说明 |
|---|---|---|---|
| `workflow_ref` | string | `my-org/my-repo/.github/workflows/ci.yml@refs/heads/main` | 工作流文件引用，包含仓库、文件路径和触发分支 |
| `workflow_run_id` | string | `12345678901` | Workflow Run ID |
| `job_display_name` | string | `build` | Job 在 GitHub UI 中的显示名 |
| `job_id` | string | `42` | Job 唯一 ID |
| `job_repository` | string | `my-org/my-repo` | Job 所属仓库 |
| `runner_id` | string | `99` | GitHub Runner ID |
| `organization` | string | `my-org` | 所属 GitHub 组织 |
| `repository` | string | `my-org/my-repo` | 所属 GitHub 仓库（含组织前缀） |

- **子字段（`source=atomgit-action`）：** 取自 Pod 的 `octopus.io/` 前缀 annotation，共 11 个字段

| 字段 | 类型 | 示例 | 来源 annotation |
|---|---|---|---|
| `repository` | string | `Ascend/MindSpeed-MM` | `octopus.io/pc-repository` |
| `organization` | string | `Ascend` | `octopus.io/pc-repository-owner` |
| `repository_url` | string | `https://gitcode.com/Ascend/MindSpeed-MM.git` | `octopus.io/pc-repository-url` |
| `workflow_ref` | string | `Ascend/MindSpeed-MM/.gitcode/workflows/ci.yml@refs/heads/master` | `octopus.io/pc-workflow-ref` |
| `pipeline_id` | string | `eb80ae42a2fe4d4faa299a7b6f890443` | `octopus.io/pc-pipeline-id` |
| `pipeline_run_id` | string | `0b5e335e0fca46a6ba3a5691941a0283` | `octopus.io/pc-pipeline-run-id` |
| `job_display_name` | string | `UT-pool` | `octopus.io/job-name` |
| `job_external_id` | string | `478fde37728142028a315aadb30fc4a5` | `octopus.io/job-external-id` |
| `project_id` | string | `bf93426ae91d46a5b21f59aa60d83c3e` | `octopus.io/project-id` |
| `pr_number` | string | `48165` | `octopus.io/pc-pr-number` |
| `pr_head_sha` | string | `26d5adb1f638ab41e782c1a8496220dc508d78c9` | `octopus.io/pc-pr-head-sha` |

- **子字段（`source=buildkite`）：** 取自 Pod 的 `buildkite.com/` 前缀 annotation 与 label，直接提取无需额外 K8s API

| 字段 | 类型 | 示例 | 来源 |
|---|---|---|---|
| `pipeline_slug` | string | `vllm-omni-npu-ci` | annotation `buildkite.com/pipeline-slug` |
| `build_url` | string | `https://buildkite.com/vllm/vllm-omni-npu-ci/builds/10236` | annotation `buildkite.com/build-url` |
| `build_number` | string | `10236` | 从 `build-url` 的 `/builds/<n>` 解析 |
| `build_branch` | string | `ischencheng:perf/qwen3-omni-mixed-handoff` | annotation `buildkite.com/build-branch`（可为 `fork:branch` 或 `main`） |
| `repository_url` | string | `https://github.com/vllm-project/vllm-omni.git` | annotation `buildkite.com/build-repo`（完整 git URL，语义同上方 `repository_url`） |
| `job_url` | string | `https://buildkite.com/vllm/vllm-omni-npu-ci/builds/10236#01a18a84-…` | annotation `buildkite.com/job-url` |
| `job_priority` | string | `0` | annotation `buildkite.com/job-priority` |
| `job_uuid` | string | `01a18a84-9166-47fd-9fe0-f13e70062bde` | label `buildkite.com/job-uuid` |
| `controller_id` | string | `linux-aarch64-a3-agent-stack-k8s` | label `buildkite.com/controller-id` |
| `queue` | string | `ascend-a3` | label `tag.buildkite.com/queue` |
| `resource_class` | string | `npu-2` | label `tag.buildkite.com/resource_class` |

> 仅非空字段会出现，不同 Pod 返回的字段子集可能不同。

**拼接 GitHub URL：**

根据 `extend_env_comments` 中的字段可以拼出以下 GitHub 页面链接：

| 页面 | URL 拼接方式 | 示例 |
|---|---|---|
| **Workflow Run 详情** | `https://github.com/{repository}/actions/runs/{workflow_run_id}` | `https://github.com/my-org/my-repo/actions/runs/12345678901` |
| **工作流文件** | `https://github.com/{workflow_ref}` | `https://github.com/my-org/my-repo/.github/workflows/ci.yml@refs/heads/main` |
| **仓库首页** | `https://github.com/{repository}` | `https://github.com/my-org/my-repo` |

代码示例：

```python
def build_github_urls(comments: dict) -> dict:
    repo = comments.get("repository", "")
    run_id = comments.get("workflow_run_id", "")
    workflow_ref = comments.get("workflow_ref", "")

    urls = {}
    if repo and run_id:
        urls["workflow_run_url"] = f"https://github.com/{repo}/actions/runs/{run_id}"
    if workflow_ref:
        urls["workflow_file_url"] = f"https://github.com/{workflow_ref}"
    if repo:
        urls["repo_url"] = f"https://github.com/{repo}"
    return urls
```

```javascript
function buildGithubUrls(comments) {
  const { repository, workflow_run_id, workflow_ref } = comments;
  const urls = {};
  if (repository && workflow_run_id)
    urls.workflow_run_url = `https://github.com/${repository}/actions/runs/${workflow_run_id}`;
  if (workflow_ref)
    urls.workflow_file_url = `https://github.com/${workflow_ref}`;
  if (repository)
    urls.repo_url = `https://github.com/${repository}`;
  return urls;
}
```

---

#### `envs[].resource_summary`

- **类型：** object
- **说明：** Pod 的资源请求摘要，数据取自容器 `resources.requests`（若为空则回退到 `resources.limits`）

| 字段 | 类型 | 说明 |
|---|---|---|
| `total_devices` | integer | Pod 中的容器数量 |
| `devices` | array | 每个容器的资源详情，顺序与 `spec.containers` 一致 |

**`devices[]` 字段：**

| 字段 | 类型 | 示例 | 说明 |
|---|---|---|---|
| `cpu` | string | `"4"`、`"500m"` | 请求的 CPU 核数。整数表示完整核，`m` 后缀表示千分之核（500m = 0.5 核） |
| `memory` | string | `"8Gi"`、`"4096Mi"` | 请求的内存。`Gi` = Gibibyte，`Mi` = Mebibyte |
| `npu` | integer | `2`、`0` | 加速卡数量。从资源键名中含 `ascend`/`npu`/`gpu` 的字段解析。无加速卡为 `0` |
| `pool` | string | `"npu-pool-1"`、`""` | 节点调度池，来自 `spec.nodeSelector.pool`，无则为空 |
| `res_type` | string | `"npu"`、`"gpu"`、`"container"` | 资源类型。键名含 `gpu`（不含 `ascend`）→ `"gpu"`；含 `ascend`/`npu` → `"npu"`；否则 → `"container"`（仅 CPU/内存） |
| `device_model` | string | `"910b"`、`""` | 加速卡型号，从资源键名解析（如 `huawei.com/Ascend910B` → `"910b"`），无加速卡为空 |
| `group` | string | `"my-namespace"` | 所属 namespace |

---

#### `envs[].node_ip`

- **类型：** string
- **示例：** `"10.0.1.50"`
- **说明：** Pod 所在 K8s 节点的 IP 地址（`status.hostIP`）。Pending 状态未调度时可能为空

---

#### `envs[].npu_list`

- **类型：** array of string
- **示例：** `["0", "1"]`、`[]`
- **说明：** Pod 使用的 NPU 物理卡号列表，从 Pod 注解 `huawei.com/AscendReal` 解析
- **解析规则：** 注解值如 `"Ascend910-0 Ascend910-1"` → 提取末尾数字 → `["0", "1"]`
- **条件：** 仅华为云昇腾环境且 Pod 带有该注解时有值，否则为空数组

---

#### `envs[].source`

- **类型：** string
- **取值：** `github-action` | `atomgit-action` | `buildkite` | `unknown`
- **说明：** Pod 的来源类型，采集时按 label/annotation 判断，不依赖 Pod 名字

| 值 | 判断依据 | 含义 |
|---|---|---|
| `github-action` | Pod 带 `actions-ephemeral-runner: "True"` label（runner pod）或 `runner-pod` label（workflow pod） | GitHub Actions ARC 拉起 |
| `atomgit-action` | Pod 带 `octopus.io/job-run-id` annotation | AtomGit CI 拉起 |
| `buildkite` | Pod 带 `buildkite.com/job-uuid` label 或 `buildkite.com/pipeline-slug` annotation | Buildkite（agent-stack-k8s）CI 拉起 |
| `unknown` | 以上均不匹配 | 来源无法识别 |

> `atomgit-action` / `buildkite` 类型的 Pod，其 `extend_env_comments` 直接从对应前缀的 annotation/label 提取（见上方 `extend_env_comments` 的 AtomGit / Buildkite 字段）。
>
> 多机 CI 的 worker pod（LWS、Volcano Job 等，本身不带 CI label/annotation）会由采集器关联到其来源 job pod，`source` 随之继承为 `github-action` / `atomgit-action`；关联不唯一时保持 `unknown`。

---

### 常见查询示例

服务域名：`pod-history-api.test.osinfra.cn`

```bash
# 查询今天所有已终止的 Pod
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history?\
start_time=2026-08-27T00:00:00Z&end_time=2026-08-27T23:59:59Z&status=released&status=rejected"

# 查询某个时间点正在运行的 Pod（overlap 模式）
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history?\
start_time=2026-08-27T10:00:00Z&end_time=2026-08-27T10:00:00Z&match_mode=overlap"

# 按集群过滤
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history?\
start_time=2026-08-01T00:00:00Z&end_time=2026-08-27T23:59:59Z&cluster=gy006"

# 按 Pod 名称前缀过滤
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history?\
start_time=2026-08-01T00:00:00Z&end_time=2026-08-27T23:59:59Z&name_prefix=my-job-"
```

**分页遍历**（主路由与 `/atomgit` 通用；本页不足 `limit` 即为最后一页）：

```python
import requests

BASE = "https://pod-history-api.test.osinfra.cn/api/v1/envs/history"  # 或 /envs/history/atomgit
params = {
    "start_time": "2026-09-20T00:00:00Z",
    "end_time":   "2026-09-20T23:59:59Z",
    "limit": 1000,
    "offset": 0,
}
all_envs = []
while True:
    r = requests.get(BASE, params=params).json()
    all_envs.extend(r["envs"])
    if not r["has_more"]:         # 没有下一页，翻完（也可用 count < limit 判断）
        break
    params["offset"] += r["limit"]

print(f"共 {len(all_envs)} 条 AtomGit CI 记录")
```

---

## `GET /api/v1/envs/history/<cluster>`（远程集群代理）

将目标集群 **`resource-api`（resource-deploy-core 3.8.1）**的 `/api/v1/envs/history` 原样代理返回，适用于目标集群的 env 历史**由 resource-api 管理、并非本服务采集**的场景（如 `wlcb`）。

**请求参数**：与主路由一致（`start_time`/`end_time` 必填，`match_mode`/`status`/`name_prefix`/`limit`/`offset` 透传给上游）。

**响应**：保持上游结构（`count` / `envs`）。

**示例**：

```bash
curl "https://pod-history-api.test.osinfra.cn/api/v1/envs/history/wlcb?start_time=2026-10-10T00:00:00Z&end_time=2026-10-12T00:00:00Z"
```

**错误**：

| 状态码 | 触发条件 |
|---|---|
| `400` | 缺少/非法 `start_time`、`end_time`，或 `match_mode` 非法 |
| `404` | 该 `<cluster>` 未在服务端配置 |
| `401` | 目标配置了 `access_token`，但请求未带 `X-Auth-Token` / `?token=` 或值不符 |
| `502` | 无法连接目标集群（kubeconfig 缺失、找不到 Running 的 resource-api pod、隧道失败等） |
| 其他 | 上游非 200 时原样透传其状态码 |

**实现说明**：api 模式的 Pod 与目标集群之间通常只有 apiserver 可达，而 apiserver 的 service-proxy 会消耗 `Authorization` 头而无法透传应用层 api-key，故采用 `pods/portforward` 建原始 TCP 隧道后在隧道内自行构造带 `Authorization` 的 HTTP 请求。目标集群需为所持 kubeconfig 对应的 ServiceAccount 授予 `pods/portforward: create`（见 `rbac/pod-history-remote.yaml`）。

---

## `GET /api/v1/clusters/capacity`

集群加速卡数快照。每个 collector 每 **5 分钟**采集一次本集群各节点的加速卡 `allocatable`（总卡）与已用卡，写库后由本接口聚合查询；数据保留 30 天。

### 请求参数

| 参数 | 必填 | 类型 | 说明 |
|---|---|---|---|
| `start_time` | 视情况 | string | ISO 8601，如 `2026-09-30T00:00:00Z` |
| `end_time` | 视情况 | string | ISO 8601 |
| `cluster` | 否 | string | 按集群 ID 过滤，如 `hk-001` |

- **不带 `start_time`/`end_time`**：返回**每个集群最近一次**记录（看最新直接省略时间参数）。
- **同时带 `start_time`/`end_time`**：返回该区间内**全部**快照（每 5 分钟一条）。
- 只提供其中一个：返回 `400`。

### 响应格式

```json
{
  "count": 1,
  "snapshots": [
    {
      "cluster": "gy-006",
      "snapshot_time": "2026-09-30T09:45:00+00:00",
      "total_cards": 28,
      "used_cards": 3,
      "available_cards": 25,
      "node_count": 2,
      "node_cards": { "10.0.1.111": 20, "172.22.6.177": 8 },
      "node_used":  { "10.0.1.111": 0, "172.22.6.177": 3 },
      "nodes": [
        {"node_ip": "10.0.1.111", "resource_name": "huawei.com/ascend-1980", "service_type": "", "cards": 20, "used": 0},
        {"node_ip": "172.22.6.177", "resource_name": "huawei.com/ascend-1980", "service_type": "Ascend910B-20", "cards": 8, "used": 3}
      ],
      "status": "ok",
      "error": ""
    }
  ]
}
```

### 字段说明

| 字段 | 类型 | 说明 |
|---|---|---|
| `cluster` | string | 集群 ID |
| `snapshot_time` | string | 快照时间（ISO 8601 UTC，**对齐到整 5 分钟**） |
| `total_cards` | integer | 该集群所有节点加速卡 `allocatable` 之和 |
| `used_cards` | integer | 已用卡：未终止（非 Succeeded/Failed）且已绑定节点的 Pod 的 `resources.requests` 加速卡数之和（含所有 namespace） |
| `available_cards` | integer | `total_cards - used_cards` |
| `node_count` | integer | 有加速卡的节点数 |
| `node_cards` | object | `node_ip -> 总卡数` 扁平映射 |
| `node_used` | object | `node_ip -> 已用卡数` 扁平映射 |
| `nodes` | array | 节点级明细（见下） |
| `status` | string | `ok` / `failed` |
| `error` | string | `status=failed` 时的原因 |

`nodes[]` 每项：

| 字段 | 类型 | 说明 |
|---|---|---|
| `node_ip` | string | 节点 InternalIP |
| `resource_name` | string | 加速卡资源键，如 `huawei.com/ascend-1980`、`huawei.com/ascend-310`、`huawei.com/Ascend910` |
| `service_type` | string | 节点 label `servertype`（无则空串） |
| `cards` | integer | 该节点该资源的总卡数 |
| `used` | integer | 该节点该资源的已用卡数 |

- 资源键匹配 `ascend`/`npu`/`gpu`；**跳过值为 0 的键**与无加速卡的节点。
- 采集失败时写入一条 `status="failed"`：`total_cards=used_cards=node_count=0`、`nodes=[]`，`error` 记原因（如实记录，不伪造成 0）。

### 错误响应

| HTTP | 触发条件 |
|---|---|
| `400` | 只提供 `start_time`/`end_time` 之一、时间格式非法、`start_time > end_time` |
| `404` | 路径不存在 |

### 请求示例

```bash
# 1) 各集群最新
curl "https://pod-history-api.test.osinfra.cn/api/v1/clusters/capacity"

# 2) 单集群最新
curl "https://pod-history-api.test.osinfra.cn/api/v1/clusters/capacity?cluster=hk-001"

# 3) 单集群某时间段（每 5 分钟一条）
curl "https://pod-history-api.test.osinfra.cn/api/v1/clusters/capacity?\
cluster=hk-001&start_time=2026-09-30T00:00:00Z&end_time=2026-09-30T06:00:00Z"
```

## `GET /api/v1/pod/events`

查询归档的 Pod Event（`event_history`）。只归档白名单 Pod 名（默认
`^\d+-pod$`、`^lease-env-`，即 Karmada 创建的 `<任务ID>-pod` 与租约 Pod）；
**没有返回事件不代表没发生过事件**，可能只是该 Pod 不在白名单内。

### 请求参数

| 参数 | 必填 | 说明 |
|------|:---:|------|
| `env_id` | 否 | Pod UID，精确匹配（推荐；Pod 名会被复用） |
| `name` | 否 | Pod 名，精确匹配 |
| `namespace` | 否 | 命名空间，精确匹配 |
| `cluster` | 否 | 集群过滤（同名 Pod 跨集群时必带） |
| `start_time` / `end_time` | 否 | UTC ISO 8601，**需同时提供**；都不传 = 最近 `EVENT_RETENTION_DAYS`（默认 30）天。支持 `Z` 与 `+08:00`，服务端统一归一化到 UTC |
| `match_mode` | 否 | `overlap`（默认，窗口内发生过或仍在更新）/ `first`（首次出现）/ `last`（最后更新） |
| `limit` | 否 | 默认 200，范围 1~5000 |
| `offset` | 否 | 默认 0 |

`SKIP_NS`（`kube-system` / `kube-public` / `kube-node-lease` / `arc-history` /
`arc-systems`）固定排除。

### 响应

```json
{
  "count": 1,
  "limit": 200,
  "offset": 0,
  "events": [
    {
      "cluster": "karmada-cp",
      "namespace": "arc-fedsched",
      "name": "1582337754756571143-pod",
      "env_id": "8de0c2ad-9340-422a-a8c8-46cf1a9416ec",
      "type": "Warning",
      "reason": "FailedScheduling",
      "message": "0/120 nodes are available: ...",
      "count": 17,
      "first_seen": "2026-12-14T10:00:00+00:00",
      "last_seen": "2026-12-14T10:05:30+00:00"
    }
  ]
}
```

排序固定 `last_seen DESC, event_key`（同 `last_seen` 时不加 tiebreak 会让
`LIMIT/OFFSET` 翻页重复或丢行）。

> 不提供总数 `COUNT(*)`：与 `/atomgit` 一样，`count` 是**本页条数**。

### 错误响应

| HTTP | 触发条件 |
|---|---|
| `400` | 只提供 `start_time`/`end_time` 之一、时间格式非法、`start_time > end_time`、`match_mode` 非法、`limit`/`offset` 非整数或越界 |
| `404` | 路径不存在 |

错误体固定为 `{"error": "...", "count": 0, "events": []}`（与 `/envs/history`
的 `envs` 键区分）。

### 请求示例

```bash
# 1) 最近 30 天（默认窗口）
curl "https://pod-history-api.test.osinfra.cn/api/v1/pod/events?name=1582337754756571143-pod"

# 2) 按 Pod UID 查（Pod 名会被复用，优先用 env_id）
curl "https://pod-history-api.test.osinfra.cn/api/v1/pod/events?\
env_id=8de0c2ad-9340-422a-a8c8-46cf1a9416ec"

# 3) 时间窗 + 翻页
curl "https://pod-history-api.test.osinfra.cn/api/v1/pod/events?\
start_time=2026-12-14T00:00:00Z&end_time=2026-12-15T00:00:00Z&\
cluster=karmada-cp&match_mode=overlap&limit=100&offset=0"
```

## `GET /api/v1/pod/spec`

按 `env_id`（Pod UID）返回该 Pod **首次出现时**归档的脱敏 spec 快照（`pod_spec_snapshot` 表）。每个 `env_id` 只有一份，不版本化。

### 请求参数

| 参数 | 必填 | 说明 |
|---|---|---|
| `env_id` | ✅ | Pod UID（与 `/envs/history`、`/pod/events` 的 `env_id` 一致） |

### 响应示例

```json
{
  "env_id": "8de0c2ad-9340-422a-a8c8-46cf1a9416ec",
  "cluster": "cn12-001",
  "namespace": "argo",
  "name": "1582337754756571143-pod",
  "created_at": "2026-12-15T10:00:00+00:00",
  "spec": {
    "apiVersion": "v1",
    "kind": "Pod",
    "metadata": {
      "name": "1582337754756571143-pod",
      "namespace": "argo",
      "uid": "8de0c2ad-9340-422a-a8c8-46cf1a9416ec",
      "annotations": {},
      "labels": {}
    },
    "spec": {
      "containers": [
        {"name": "main", "image": "...", "env": [{"name": "TOKEN", "value": ""}]}
      ]
    }
  }
}
```

脱敏口径：
- 剥离 `status`、`metadata.managedFields`；
- 剥离 annotation `kubectl.kubernetes.io/last-applied-configuration`，以及 key 命中 `token|secret|password|passwd|api[_-]?key` 的 annotation；其余 `annotations`/`labels` 保留；
- `containers`/`initContainers`/`ephemeralContainers` 的 `env[].value` 置空（保留 key 与 `valueFrom`），probe / lifecycle hook 的 `httpHeaders[].value` 置空（保留 header name）；
- **未脱敏边界**：`command`/`args`、`volumes`、`imagePullSecrets`、`serviceAccountName` 等原样保留，可能含敏感引用；接口与现有路由一样无内置鉴权，请按内网/网关鉴权要求暴露。

白名单同 Pod Event：`EVENT_POD_NAME_PATTERNS` 默认 `^\d+-pod$,^lease-env-`，`SKIP_NS` 跳过；`-workflow` 是默认正则不命中（非显式排除）。

### 错误响应

| HTTP | 触发条件 |
|---|---|
| `400` | 缺少 `env_id` |
| `404` | 该 `env_id` 无快照 |

错误体固定为 `{"error": "...", "count": 0, "spec": null}`（与 `/envs/history` 的 `envs` 键区分；成功响应 `spec` 为对象）。

### 请求示例

```bash
curl "https://pod-history-api.test.osinfra.cn/api/v1/pod/spec?env_id=8de0c2ad-9340-422a-a8c8-46cf1a9416ec"
```
