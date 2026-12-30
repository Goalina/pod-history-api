# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/zh-CN/1.0.0/).

## [Unreleased]

### Added
- 新增 sz-lab VPN 独立代理 `pod-history-szlab-vpn-proxy`（Deployment + Service + `vpn_proxy.py`：OpenVPN sidecar 与 TCP 转发 5443 → `10.0.254.194:6443` 同 Pod）：api-server/collector 通过代理 Service 访问 sz-lab，VPN `AUTH_FAILED` 时不再拖垮 api-server Pod readiness（仅 sz-lab 目标失败）；Vault `remoteszlab` kubeconfig 改为代理地址 + `tls-server-name` 后恢复 sz-lab target
- 新增全集群远程 history 聚合接口 `GET /api/v1/envs/remote-history`：共享有界线程池并发查询 `REMOTE_HISTORY_TARGETS`（10 个 resource-api 集群），合并返回 `count`/`envs`/`has_more`/`limit`/`offset`/`failed_clusters`（`total` 仅当全部成功集群上报时输出），每条 env 追加 `cluster` 字段并按其稳定排序；单集群失败跳过并记入 `failed_clusters`，全部目标失败返回 502；`cluster` 参数可单查一个。聚合口径：`count`/`total` 为各集群总匹配数之和、`has_more` 任一真、`limit`/`offset` 各集群自自分页（跨集群统一翻页不可用）。单集群路由 `/api/v1/envs/history/<cluster>` 保留。
  - 目标集群（10）：hk-001 / gy-001 / gy-004 / gy-005 / cn12-001 / aiframework-hb3 / verl-hb3 / sh-001 / sz-lab / wlcb（保留旧名，存量 /history/wlcb 调用兼容），统一专用身份 `arc-system/pod-history-remote`（pods list + portforward + 仅 api-keys Secret 读），kubeconfig 经 vault 注入（key `remote<集群>`），api_key 按 caller `pod-history-reader` 选取；清单模板见 `rbac/pod-history-remote.yaml`
  - sz-lab 经 api-server 的 OpenVPN sidecar 接入（复用 `szlab-vpn-config`，同 sz-lab collector 模式；共用凭据需注意 VPN 服务端并发连接数限制）
  - 超时/健壮性：远程 K8s 调用 `_request_timeout`、client `retries=0`、portforward 握手看门线程（`REMOTE_PF_HANDSHAKE_TIMEOUT`，每目标上限 `REMOTE_PF_MAX_WATCHDOG` 超限 fail-fast）、fanout 整体 deadline（`REMOTE_FANOUT_TIMEOUT`=100s，超时取消排队任务）、fanout 入口并发上限（`REMOTE_FANOUT_MAX_CONCURRENCY`，超限 503）；`failed_clusters` 按集群名排序；api-key 缓存按 kubeconfig 隔离；单集群畸形响应只判该集群失败；`limit`/`offset` 入口校验；保留单集群路由 502 固定文案；`X-Auth-Token`/access_token 校验与 `hmac.compare_digest`
  - 文档：ARCHITECTURE.md 补充 `/envs/remote-history` 路由表、fan-out 架构（传输/并发超时/聚合与失败语义/部署）及已知限制
- 退役 wlcb-prtest 旧身份（`WLCB_KUBECONFIG` 简写代码保留为 deprecated 兼容路径，新部署用 `REMOTE_HISTORY_TARGETS` 显式配置）；9 个集群公网端点沿用 readonly 体系的 `insecure-skip-tls-verify`（证书 SAN 不含公网 IP，与 k001/khb/kpy 等既有 readonly kubeconfig 同一折中）
- 新增 `source=atomgit-runner`（karc 平台侧 octopus runner pod，名字形如 `runnerset-<hash>`）：识别 annotation/label `octopus.io/runner-set-name`（无 `octopus.io/job-run-id`）的 pod，此前落 `unknown`、档位信息丢失；ext 带 `runner_set_name`（及同 annotation 家族的 `project_id` 等）。同时 `atomgit-action` 作业 pod 的 ext 新增 `runner_set_name` 字段（`octopus.io/runner-set-name` annotation，值如 `default-npu-1`，标识作业所属 runner-set 档位，fedsched 派单按它校验）。历史已落 `unknown` 的 runnerset pod 在下一轮对账/重启初始扫描时自动重分类
- 新增 Pod spec 快照归档与查询（`pod_spec_snapshot` + `GET /api/v1/pod/spec`，issue #72）：
  - 复用 watcher 已有 Pod 对象，不新增采集通道；白名单同 Pod Event（`EVENT_POD_NAME_PATTERNS` 默认 `^\d+-pod$,^lease-env-`，`-workflow` 不命中，`SKIP_NS` 跳过）；仅成员集群采集（CP collector 无 Pod watcher）
  - 每个 `env_id`（Pod UID）只存**首次出现的一份**：`INSERT ... ON CONFLICT (env_id) DO NOTHING`，不版本化、不随 MODIFIED 更新；内存 `_pod_spec_seen` 挡 MODIFIED 洪峰（记录写入时刻，每小时按 30 天保留期修剪，复用 `_k8s_core.api_client` 序列化），写失败不记 seen 下个事件重试，异常吞掉不杀 watcher；采集钩子挂在 `_initial_scan`（含 Pending）与 `_watch_loop`；`created_at` 早于保留期 cutoff 的 Pod 直接跳过
  - 脱敏：剥 `status`、`metadata.managedFields`、annotation `kubectl.kubernetes.io/last-applied-configuration` 及 key 命中 `token|secret|password|passwd|api[_-]?key` 的 annotation；其余 `annotations`/`labels` 保留；容器 `env[].value` 与 `httpHeaders[].value`（probe/lifecycle）置空（保留 key/name 与 `valueFrom`）；`command`/`args`/`volumes` 未脱敏（文档已写明边界）
  - 清理并入 `_cleanup_old_history`（`RETENTION_DAYS` 默认 30 天、每 6h、advisory lock 单进程），按 `created_at`（Pod `creationTimestamp`）删除，新增 `idx_pod_spec_created` 索引（CONCURRENTLY + 无效索引自愈）；表启用 aggressive autovacuum（同 `event_history`）
  - `_initial_scan` 存量白名单 Pod 按 200 条/批 `execute_values` 归档（跳过早于保留期 cutoff 的 Pod），逐 Pod 刷新 watcher 心跳，避免慢 DB 下触发 watchdog 重启循环
  - 新接口 `GET /api/v1/pod/spec?env_id=<Pod UID>`：返回解析后的脱敏 `spec` 对象；缺 `env_id` → 400，无快照 → 404，错误体 `spec: null`；坏 JSON 回退原始文本并 warning
  - 实测容量（2026-12-17）：脱敏后 ~24KB/份，白名单增量 ~2,400/天，30 天约 7.5 万份 ≈ 1.8GB 原始 / ~0.5GB 落盘（TOAST 压缩），占 20Gi pg PVC 约 2–9%
- 新增 `wlcb-002` 集群 collector（Vault key `wlcb002`，新 key 起干净名字不带历史 `ascend` 前缀）：A5 世代集群（11 节点 / 8×8 卡 Ascend950DT 96G / karmada 成员 / ephemeralrunners CRD 已装）。端点 `116.204.93.19:6443` 经白名单放行（面板机 `119.8.52.77` + 006 集群 NAT 出口 EIP 池）；证书 SAN 含端点 IP，**kubeconfig 走 CA 正规校验**（区别于 sh-002/wlcb-001 的 insecure 模式）。身份 `arc-history:pod-history-collector`（最小权限：pods list/watch、nodes list、events list、ephemeralrunners get/list），上线前置的 SA/RBAC/token 已线上创建并验证
- 新增 Pod Event 归档与查询（`event_history` + `GET /api/v1/pod/events`）：
  - collector / standalone（含 `ER_CROSS_ENRICH_ONLY` 的 karmada-cp 分支）新增 `event-sync` 线程，每 `EVENT_SYNC_INTERVAL`（默认 300s）全量 LIST Pod Event。用轮询而非 watch：Event 独立于 Pod、TTL 约 1h，level-triggered 即可，不需要 resourceVersion 回放；代价是停机超过 TTL 会永久丢数
  - 白名单过滤 `EVENT_POD_NAME_PATTERNS`（默认 `^\d+-pod$,^lease-env-`，非法正则启动即失败）：`^\d+-pod$` 命中 Karmada 创建并派发的 `<任务ID>-pod`（控制面/虚拟集群为主），`-workflow` 与成员集群原生负载不入库。每轮打 `匹配 X / 跳过 Y` 统计，匹配率骤降可发现命名漂移
  - 新表 `event_history`（主键 = Event UID；`first_seen` 仅 INSERT 写入，`count`/`last_seen` 取 `GREATEST`；表级 autovacuum 参数用幂等 `ALTER TABLE` 设置），4 个索引：`idx_event_env` / `idx_event_name` / `idx_event_cluster` / `idx_event_last`，由 `_ensure_event_indexes` 以 `CREATE INDEX CONCURRENTLY` 构建并检测 `indisvalid=false` 重建
  - 分页拉取：每页 `limit=500` 原始 JSON 逐页解析并显式 `release_conn()`；`continue` 轮内一致、410 或任一分页失败整轮作废；整轮 `EVENT_ROUND_TIMEOUT`（默认 600s）deadline
  - 时间戳回退链 `firstTimestamp → eventTime → series.lastObservedTime → metadata.creationTimestamp`：判空用 truthy（实测大量 Event 的老字段是 `null`），`year < 1970` 的零值与非法值丢弃，写入与查询参数统一归一化成 `+00:00`
  - 增量写入阈值默认开启：`count` 不变且 `last_seen` 推进不足一个轮询周期则不写；commit 成功后才推进已写状态，整轮成功后按本轮 key 集合驱逐已消失的 Event。同轮无 UID 回退键撞键先就地合并（`count` 取大、`last_seen`/message 取较新行），避免 `ON CONFLICT` 一批内重复命中同一行导致整轮失败
  - 新接口 `GET /api/v1/pod/events`：`env_id` / `name` / `namespace` / `cluster` / `start_time` / `end_time` / `match_mode=overlap|first|last` / `limit` / `offset`，排序 `last_seen DESC, event_key`，固定排除 `SKIP_NS`，时间参数支持 `Z`/`+08:00` 并归一化
  - 事件线程纳入 `_watchdog_check`（`_EVENT_IDLE_MAX = EVENT_ROUND_TIMEOUT + 2 * EVENT_SYNC_INTERVAL + 120`）；心跳在每轮进/出各刷一次（失败轮也刷），否则 403/网络持续失败会让看门狗把 collector 打成重启-失败循环。`ER_CROSS_ENRICH_ONLY`（karmada-cp）分支也启动 watchdog，且 CP 模式下 `_watchdog_check` 只查 event 线程（无 watcher/capacity 线程，查了必误杀）；清理线程在 DB 瞬断（connect 失败）时保留存活等下一轮
  - 保留期 `EVENT_RETENTION_DAYS`（默认 30 天）；清理改为**启动即跑 + 每 6h**（旧实现首轮 `sleep(86400)`，Pod 活不到 24h 时等于从不清理），多副本用 `pg_try_advisory_lock` 只让一个进程执行，事件表按 10,000 行分批 `DELETE`。清理锁挂在**独立非池化连接**上（finally `close()`），避免池化连接复用后会话永久持锁导致其它进程再也清不了
  - RBAC：`deploy.yaml` 的 ClusterRole 与 `rbac/karmada-cp-reader.yaml` 补 `events` get/list
- 新增 arc-fed 联邦排队时间线，补齐 Karmada 化后 `wait_duration`（Pod Pending 段）看不见的"资源不足被 hold 在 CP 面 → 分配到集群"排队段：
  - karmada-cp collector（`ER_CROSS_ENRICH_ONLY` 模式）新增 binding-sync 线程：每 `BINDING_SYNC_INTERVAL`（默认 60s）LIST CP 面 `spec.schedulerName=arc-dispatcher` 的 ResourceBinding，按注解 `ascend-ci.com/queued-since` / `grant-opened-at` 提取排队/释放时间戳，UPSERT 新表 `binding_history`（主键 = binding UID；`first_seen` 仅 INSERT 写入，upsert 保留旧值；`released_at` 为空 = 当前排队中）。用 LIST 而非 watch：时间戳在注解里是权威的（dispatcher 时钟），binding 生命周期远大于 LIST 周期。前置：CP 侧专用只读身份 `pod-history-cp-reader`（清单 `rbac/karmada-cp-reader.yaml`：`ephemeralrunners` 与 `resourcebindings` 的 get/list，凭据经 Vault 注入）
  - 主路由 `GET /api/v1/envs/history` 的 `envs[]` 查询时按 `(namespace, runner 名)` 关联（与 ER 跨写同键；键分批 `IN`，每批 2000 行构造器，避免无分页主路由的巨型 SQL），新增 6 个字段：`fed_queue_since` / `fed_hold_duration`（资源不足 → 分配到集群）/ `fed_released_at` / `fed_released_cluster` / `fed_propagation_duration`（释放 → Pod 创建，Karmada Work 传播延迟）/ `fed_total_queue_duration`（排队开始 → 容器运行，完整口径）。6 字段**全量出现、缺省值为空串**（与 `created_at` / `wait_duration` 缺省语义一致，schema 稳定无漂移）：直连提交与关联降级全组为 `""`；关联失败降级不影响主查询
  - `pod_history` 新增 `_pod_created` 列（Pod `metadata.creationTimestamp`；`created_at` 存的是 `status.startTime`），使 Work 传播延迟可计算（新采集的记录起存）
  - 语义边界（详见 API.md）：`queued-since` 是 dispatcher 首次观察到 held 的时刻（停机/冷启动时段低估，`first_seen` 可识别漏记）；shadow 灰度期 binding 照常 stamp/释放，期间数据是切换基线而非正式容量数据
  - 保留策略与 `pod_history` 一致（30 天，按 `created_at` 清理，并入每日清理；`created_at` 写入时归一化为 isoformat 与 cutoff 同形态）
- 新增 `ER_CROSS_ENRICH_ONLY` 模式（Karmada CP 面用）：只周期性查本面 EphemeralRunner 并按 runner 名跨写所有集群的 `-workflow` 记录的 `extend_env_comments`（复用 Liqo Part B 的 SQL：name 匹配 + 时间窗口 + IS DISTINCT FROM 去重）；**不 watch pod / 不采集容量**，避免与成员集群 collector 产生重复记录（Karmada 分发后 CP 面和成员集群的 Pod UID 不同，同一物理 pod 会产生两条记录）。新增 Deployment `pod-history-collector-karmada-cp`（CLUSTER_ID=karmada-cp，Vault 注入 kubeconfig，前置：Vault `karmadacp` key）
- 新增 `sz-lab` 集群 collector（华为云内网生产集群，VPN 接入）：Pod 内 OpenVPN sidecar（`openvpn-sidecar:1.0`，过滤 `10.0.0.0/22` 推送路由避免与 Pod CIDR 冲突，仅走 `10.0.254.0/24`）+ collector（kubeconfig 由 Vault 注入，server 指向内网 `https://10.0.254.194:6443`）。前置：Secret `szlab-vpn-config`（VPN 配置+认证，已创建）+ Vault `internal/data/ascend/npu-exporter` 下 `szlab` key（内网版 kubeconfig）
- 新增 `source=buildkite`：识别 Buildkite（`agent-stack-k8s`）拉起的 CI Pod（判据：`buildkite.com/job-uuid` label 或 `buildkite.com/pipeline-slug` annotation，如 vllm-project 的 `vllm-omni-npu-ci`），从 Pod annotation/label 提取构建元数据写入 `extend_env_comments`：`pipeline_slug`/`build_url`/`build_number`（从 build-url 的 `/builds/<n>` 解析）/`build_branch`/`repository_url`（完整 git URL，与 atomgit 的 `repository_url` 语义一致）/`job_url`/`job_priority`/`job_uuid`/`controller_id`/`queue`/`resource_class`，无需额外 K8s API 调用。复用现有接口与字段，不新增路由/列
- 主路由 `GET /api/v1/envs/history` 新增可选 `source` 查询参数（如 `?source=buildkite`），按来源在 SQL 层过滤（复用 `idx_source` 索引），不传则返回全部来源（行为不变）；避免调用方只能拉全量后自行过滤
- AtomGit CI 的 `extend_env_comments` 新增 `pr_number`、`pr_head_sha` 两个字段，分别取自 Pod annotation `octopus.io/pc-pr-number`、`octopus.io/pc-pr-head-sha`
- 新增远程集群 history 代理接口 `GET /api/v1/envs/history/<cluster>`（如 `/api/v1/envs/history/wlcb`）：把目标集群 `resource-api`（resource-deploy-core 3.8.1）的 `/api/v1/envs/history` 原样返回，参数（`start_time`/`end_time`/`match_mode`/`status`/`name_prefix`/`limit`/`offset`）透传，响应保持上游 `count`/`envs` 结构
  - 适用场景：api 模式的 Pod 与目标集群之间只有 apiserver 可达，且 apiserver 的 service-proxy 会消耗 `Authorization` 头，无法把 resource-api 的应用层 api-key 透传过去
  - 实现：用目标集群 kubeconfig 经 apiserver 建 `pods/portforward` 原始 TCP 隧道，在隧道内自行构造带 `Authorization` 的 HTTP 请求；不 exec、不改动目标集群工作负载
  - api-key 来源：优先配置里的 `api_key`；否则用 kubeconfig 读目标 `arc-system/api-keys` Secret 取 caller=`external-history-reader`（scope `envs:read`），带 60s 缓存
  - 配置：环境变量 `REMOTE_HISTORY_TARGETS`（JSON，key=集群标识）；兼容简写 `WLCB_KUBECONFIG`
  - 协议：目标未配置 → 404；`start_time`/`end_time` 缺失或非法 → 400；upstream 不可达 → 502；上游非 200 原样透传状态码
  - 可选访问令牌：目标配置里设 `access_token` 后，该路由要求请求带 `X-Auth-Token`（或 `?token=`），不设则不校验
  - 部署：`pod-history-api-server` 需 Vault 注入目标集群 kubeconfig（env `WLCB_KUBECONFIG`）；目标集群侧需给该 kubeconfig 对应 ServiceAccount 授权 `pods` get/list、`pods/portforward` get+create、`secrets` get（`resourceNames: api-keys`），清单见 `rbac/pod-history-wlcb-prtest.yaml`
- 新增集群卡数快照与查询接口：
  - collector/standalone 新增 `_capacity_loop` 线程，每 `CAPACITY_INTERVAL`（默认 300s，`snapshot_time` 对齐整 5 分钟）采集本集群各节点加速卡 `allocatable`（总卡）与已用卡，写入新表 `cluster_card_snapshot`（**一集群一行**）：`total_cards`、`used_cards`、`node_count`、`nodes`（JSON 数组，含 `node_ip`/`resource_name`/`service_type`/`cards`/`used`）
  - `used`（已用）= 按 `(node, 资源键)` 汇总未终止（非 Succeeded/Failed）且已绑定节点的 Pod 的 `resources.requests` 加速卡数，含所有 namespace；`available = total - used`
  - `service_type` 取节点 label `servertype`；资源键匹配 `ascend|npu|gpu`，跳过值为 0 的键与无加速卡的节点；`node_ip` 取 `InternalIP`
  - 采集失败写一条 `status='failed'`（`total_cards=0`、`nodes=[]`、`error` 记原因），如实记录不伪造成 0
  - 新增接口 `GET /api/v1/clusters/capacity[?cluster=..]`：**不带时间时返回各集群最近一次记录**（看最新直接省略时间参数）；**带 `start_time`/`end_time` 时返回该区间内全部快照**（两者需同时提供）。每条含 `total_cards`/`used_cards`/`available_cards`、`node_cards`（`node_ip -> 总卡`）与 `node_used`（`node_ip -> 已用`）扁平映射，以及 `nodes` 明细（含 per-node `cards`/`used`）
  - 保留期沿用 30 天（并入现有每日清理）
- 多机 CI worker pod 自动关联到拉起它的 job pod：对 LWS（`leaderworkerset.sigs.k8s.io/name` label）和 Volcano Job（`batch.volcano.sh` ownerRef）等由 K8s 控制器创建的 worker pod，由 `_sync_worker_pods` 事后在 DB 中关联到同 cluster 有工作流信息的 job pod，继承其 `extend_env_comments`（PR / workflow_run_id 等）与 `source`；不修改任何 CI/业务代码
  - **路径 A1 — run-id label 精确匹配**（sglang 多机 Volcano）：worker pod 带 `run-id` label（= `github.run_id`，sglang 模板 `k8s_multi_pd_*.yaml.jinja2` 注入），与 job 的 `extend_env_comments.workflow_run_id` 精确相等即命中，确定性最高
  - **路径 A2 — BENCHMARK_JOB_NAME 精确匹配**（vllm-ascend LWS）：从 pod env 读 `BENCHMARK_JOB_NAME` 原始值，用 job 的 `job_display_name` 括号内 `(branch, matrix_name)` 重建 `"{branch}-{matrix_name}"` 精确比较（vllm-ascend 专用格式）；兼容任意分支名（含 `-`），且避免"某个 matrix 是另一个后缀"的碰撞；实测 gy-005 集群 4/4 命中，零误配
  - **路径 B — token 匹配 fallback**（前两路不适用时）：从 pod name/command/env 提取归一化 token，只计在候选 job 中唯一出现（df==1）的 token 计分，唯一最高分（≥5）才写入
  - 路径 A1/A2 精确命中多个时（同一 config 在窗口内重复跑），取 worker 之前最近创建的 job（latest-preceding），而非直接放弃；创建时间并列才保持 `unknown`
  - 时间窗口：job 先于 worker 创建（5min 余量），差值不超过 24h
  - 启动时 `_initial_scan` 对存量运行中的 worker pod 重新提取一次，回填 `_worker_kind`/`_worker_tokens`/`_worker_run_id`，使部署前已存在的 worker 也能被关联
  - **当前覆盖范围**：github-action 来源的 job pod（vllm-ascend / sglang）；atomgit-action 多机场景生产暂未出现，若出现走路径 B，届时需验证
- 新增内部列 `_worker_kind`（`lws` / `volcano`）、`_worker_tokens`（LWS 存 `BENCHMARK_JOB_NAME` 原始值；Volcano 等存 token 串）与 `_worker_run_id`（worker pod 的 `run-id` label），随建表/迁移自动创建，不对外暴露
- 新增 `source` 字段（`github-action` / `atomgit-action` / `unknown`），在写入时由 `_extract_record` 按 label/annotation 判断填充：
  - `github-action`：Pod 带 `actions-ephemeral-runner: "True"` label（runner pod）或 `runner-pod` label（workflow pod）
  - `atomgit-action`：Pod 带 `octopus.io/job-run-id` annotation（AtomGit/GitCode CI 拉起）
  - `unknown`：来源无法识别的 Pod
- 新增 AtomGit CI pod 的 `extend_env_comments` 提取：直接从 `octopus.io/` 前缀 annotation 读取 9 个字段（`repository`、`organization`、`repository_url`、`workflow_ref`、`pipeline_id`、`pipeline_run_id`、`job_display_name`、`job_external_id`、`project_id`），无需额外 K8s API 调用
- 新增路由 `GET /api/v1/envs/history/atomgit`：固定只返回 `source=atomgit-action` 的记录，参数与原路由完全一致，不影响原有接口行为
- `/atomgit` 路由支持分页：`limit`（默认 1000，范围 1~5000）+ `offset`（默认 0），响应新增 `total`（满足条件的总条数）、`limit`、`offset` 字段。主路由不分页，行为保持不变
- 新增 sh-001 / sh-002 集群 collector（Vault key `sh001` / `sh002`），使用只读 ServiceAccount kubeconfig 采集 Pod 与卡数快照

### Changed
- **临时止血**：`pod-history-api-server` 移除 `sz-lab` 远程 history 目标（`REMOTE_HISTORY_TARGETS` 去掉 `sz-lab`）、vpn sidecar 及 `remoteszlab` vault 注入注解——OpenVPN 账号返回 `AUTH_FAILED` 导致 vpn 容器 CrashLoop、Pod NotReady、全站 503；先以 9 集群 + 无 VPN 依赖恢复服务，VPN 侧恢复后再加回（sz-lab collector 仍保留 `szlab-vpn-config`）
- `wait_duration` 语义拆分（联邦排队时间线配套）：**新增 `pending_duration`** 承载原语义（纯 Pending 段 = `status.startTime - Pod 创建时间`，全记录统一口径，直连记录上与 `wait_duration` 同值，集群调度/Pending 性能分析一律读此字段）；联邦命中且已运行的记录 `wait_duration` 值覆盖为总等待（同 `fed_total_queue_duration`，hold + Work 传播 + Pending），下游统计"等待多久跑起来"无需改造即可覆盖联邦排队段。覆盖仅发生在查询输出层，DB 存原值
- `fed_*` 排队字段（本特性未发布前的修订）从"条件性出现"改为**全量出现 + 空串缺省**：与接口既有缺省语义（`created_at` / `wait_duration`）一致，消费方无需处理 schema 漂移；"字段不在"只剩一种含义（异常路径）。直连提交与关联降级全组为 `""`，判别见 API.md"提交路径判别"
- `/atomgit` 分页**去掉 `total` 字段**：原实现每次请求都跑 `SELECT COUNT(*)` 算总数，需回表扫描全部命中行，在 120 万行表上月份区间要十几秒，且与 `limit` 无关——导致「取 1 条」和「取 1000 条」一样慢。现只做 SQL 层 `LIMIT/OFFSET`，响应为 `count`/`limit`/`offset`/`envs`，翻页以「本页 `count < limit`」判断。主路由行为不变
- 集群卡数采集改用原始 JSON（`_preload_content=False` + `json.loads`），跳过 kubernetes 客户端逐对象模型反序列化：实测 741 Pod / 8.1MB 的 `list_pod_for_all_namespaces` 从 **~30s（默认反序列化）降到 ~10s**，整轮采集（含 `list_node`）从 30s+ 降到 ~8s，显著减少 CPU 占用与对同进程 watcher/flush 的 GIL 挤压
- upsert 的 `source` 更新改为：新值为 `unknown` 且旧值非 `unknown` 时保留旧值。避免多机 worker pod 被关联后，进入终态被 watcher 重新提取（`source=unknown`）时把已继承的 `source` 冲掉
- `source` 列已加入 DB schema（`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`），存量记录默认值为 `unknown`，服务启动时自动迁移，无需手动执行 SQL
- ARC source 判断从依赖 Pod 名字后缀改为依赖可靠的 label（`actions-ephemeral-runner`、`runner-pod`）
- `_build_query` 拆分为 `_build_where`（只出 WHERE 子句），SELECT/ORDER/LIMIT 由 `query_history` 拼接，以支持分页与 COUNT 复用同一套过滤条件
- `_init_db` 迁移流程加固（免人工预热、多副本并发安全、建索引不停写）：
  - DDL 改用独立 `autocommit` 连接：`CREATE INDEX CONCURRENTLY` 不能在事务块内执行，且每条语句独立提交、单条失败不连累其它语句（原来所有 DDL 在单事务内，任一句失败会全部回滚并导致进程退出）
  - 索引统一由 `_ensure_indexes` 以 `CREATE INDEX CONCURRENTLY` 构建（索引定义收敛为 `_INDEXES` 列表），建索引期间不阻塞读写；索引失败仅告警、不影响服务启动（表结构/加列失败仍致命）
  - 多副本并发启动用 `pg_try_advisory_lock` 轮询串行化迁移：阻塞式 `pg_advisory_lock` 的等待事务会持有快照，与持锁进程的 `CREATE INDEX CONCURRENTLY` 互相等待形成死锁（实测可复现）
  - 检测 `indisvalid=false` 的无效索引（并发构建失败遗留、`IF NOT EXISTS` 永不重建）并自动 `DROP INDEX CONCURRENTLY` 后重建
  - 拿不到迁移锁时校验 `pod_history` 必需列是否齐全：缺列则快速失败重启重试，避免带缺列对外服务；迁移在 autocommit 下逐条提交、非原子，要求所有迁移语句幂等

### Fixed
- issue #82：Karmada 排队中（已派发到成员集群、但从未调度成功）的 Pod 无法经 `/api/v1/envs/history` 查询——Pending Pod 无 `status.startTime`，`created_at` 落空串，被 `created`/`overlap`/`released` 三种 `match_mode` 的时间窗全部过滤；且 retention 清理 `DELETE ... WHERE created_at < cutoff` 把空串当最旧数据首轮误删。修复：`_extract_record` 对未调度 Pod 以 Pod 创建时刻（`creationTimestamp`）兜底 `created_at`（进入 Running 后照旧重写为 `startTime`）；`match_mode=overlap` 守卫改为 `COALESCE(_node, '') != '' AND created_at != ''`（未调度未占用节点，不计入占用区间；历史空串行仍排除）；启动迁移时幂等回填存量 `created_at=''` 行（`_pod_created`）；retention 清理 `DELETE` 加 `AND created_at != ''`，滚动升级窗口旧副本写入的空串行不再被误删；`_attach_from_bindings` 仅对 `wait_duration` 非空（已开始运行）的记录计算 `fed_total_queue_duration` 并覆盖 `wait_duration`，避免未调度/从未启动记录被写入错误的排队总时长；`provisioning` 记录的 `duration` 由空变为已排队时长、未调度即删（`expired`）的 `ttl_seconds`/`duration` 为排队时长；API.md/README.md/ARCHITECTURE.md 同步说明（含未调度记录 `pending_duration`/`wait_duration` 为 `""`、从未启动终态 `ttl_seconds=0` 而 `duration` 为创建到终止时长）
- 历史清理线程可能永远不执行：`_cleanup_loop` 首轮 `time.sleep(86400)`，而 deploy 滚动更新频繁、Pod 很少活满 24h；且 `api`/`standalone` 与**所有 collector** 都启动该线程，多进程并发对同一批表执行全局 `DELETE`。改为**启动后立即执行一次 + 每 6h**，并用 `pg_try_advisory_lock` 保证多副本只有一个进程清理（拿不到锁直接跳过本轮）
- 容量采集线程 LIST 无客户端超时会永久挂死（#65，2026-12-14 hk-001 卡死 18h）：`_list_items_raw` 及所有直接 K8s LIST/GET 调用统一加 `_request_timeout`（容量/对账/初始扫描/ER 列表/ResourceBinding 列表 60s，`_extract_record` 单点 get 15s，Liqo Part B 30s；**值必须 int**——kubernetes==31.0.0 只认 int，float 被静默忽略）；新增 `_capacity_heartbeat`（采集前后各刷一次）与 `_watchdog_check`，watchdog 同时监控 watcher / capacity 两线程，容量线程心跳缺席超过 `2×CAPACITY_INTERVAL+120s` 时进程 `os._exit(1)` 由 K8s 拉起——同类挂死的检出窗口从 18h 缩到最坏 13 分钟（心跳阈值 720s + 看门狗轮询 60s）。配套：`_extract_record` 的 ER get 失败分级打日志（404 → debug 属常态，超时/网络类 → warning，不再静默吞在 debug）；容量/ER/binding 等 LIST 调用超时后异常正常抛出、走各自线程的下一轮重试
- karmada-cp collector 的 ER 轮询间隔 `RUNNER_SYNC_INTERVAL` 30 → 10（deploy.yaml，仅该 deployment）：CP 面 EphemeralRunner 的 `status.job*` 元数据可见窗口常短于 30s 轮询周期，且 runner 释放后 ER 即被删除，短命（<1min）联邦 job 的 `-workflow` 记录 `extend_env_comments` 缺 `workflow_ref/workflow_run_id/job_display_name/job_id/job_repository`（2026-12-09 实测缺失率 29%，#54）。10s 轮询后可见窗口 ≥30s 的短命 job 大幅命中；<10s 窗口仍会漏——彻底消除竞态需把 CP `ephemeralrunners` 采集从轮询改为 watch 事件流（后续独立 PR）。性能评估（2026-12-10）：补写 UPDATE 走 `idx_name` 单条 0.19ms，每轮 100-400 条 ER ≈ 20-80ms，collector 现用 4m CPU/199Mi（限额 500m/512Mi），CP apiserver 每 30s → 10s 一次 list 负载可忽略
- watchdog 启动顺序：`_watcher_watchdog` 原在 `_load_uids_from_db()` / `_initial_scan()` **之后**启动，而初始扫描的 `list_pod_for_all_namespaces()` 无超时——远端集群 API 半开时主线程永久阻塞，此时进程内只剩阻塞的单个线程，`os._exit(1)` 保命逻辑根本没起来（2026-12-10 事故：hk-001 / sh-001 / sh-002 / aiframework-hb3 / wlcb-001 共 5 个 collector 静默卡死 4.5h，pod 全程 `1/1 Running`，`Threads: 1`）。改为 watchdog 先启动、再执行 DB 加载与初始扫描，初始扫描卡死也能在 `_WATCHER_IDLE_MAX`（400s）内退出重启。实测 `_load_uids_from_db` + `_initial_scan` 合计最坏 116s（gy-006，含 115.8s 的 11 万 UID 加载），400s 预算余量 284s，不误杀慢启动。**注意范围**：本改动只覆盖 `_initial_scan` 段；`_watch_loop` 首轮的 `_reconcile()` 同样是心跳刷新前的无超时 `list_pod_for_all_namespaces`，那条路径仍会崩-重启循环，归 #52 处理；`_init_db()`（实测 368.8s，含 600s 迁移锁上限）在模块级执行、早于心跳基线，本改动也覆盖不到（#55）
- fed 字段关联（`_attach_queue_fields`）整体兜底 try/except（Bug 5 同款）：连接池耗尽时 `_get_conn()` 在 `_fetch_bindings` 的 try 外抛 PoolError，原会穿透 `query_history` → `do_GET` 造成 TCP reset、主查询结果全丢；现在降级为无 `fed_*` 字段的记录并打 warning
- `binding_history` UPSERT 的 `queued_since` / `released_at` 加空值保护（CASE WHEN 保留旧值，与 `extend_env_comments` 同款）：若某轮 LIST 恰好抓到注解被清空/重写且 binding 随即删除，原会把空值永久落库（时间线丢失，行被误读成"排队中/取消残留"）
- binding 坏 `created_at`（`creationTimestamp` 不可解析）改为写空串而非保留原文：非 ISO 文本在 TEXT 排序里大于一切时间戳，保留原文会让脏行在同名去重时"最新获胜"、且永不命中 30 天清理；空串两个坑都消掉
- `test_upsert_sql_shape` 计数口径修正：只数 `_flush_buffer` 的 executemany 参数元组内项数（`r.get(` + `now_utc().isoformat()`），排除尾部清理块的游离 `r.get("env_id")`——原口径与元组缺项恰好抵消（23+1=24），属巧合通过
- 远程集群 history 代理的 api-key 选择改为同 caller 下优先最小权限 key（优先 `envs:read` 且无 `*`/写权限），避免误选同 caller 的 `*` 全权限 key；新增 `WLCB_API_KEY_CALLER` 覆盖 wlcb 简写的 caller，wlcb 改为使用 `octopus-scheduler` caller 下的只读 key
- 集群卡数快照排除 Liqo 虚拟节点：跳过带 `liqo.io/type=virtual-node` 标签的节点（如 hk-001 里的 `gy001`/`sz-lab`/`wlcb001`），不再把虚拟节点卡数计入 total/used（原先 hk-001 虚高 152/256 卡）
- 修复集群卡数快照桶漂移：`_capacity_loop` 原为「采集后 `sleep(CAPACITY_INTERVAL)`」，而采集本身耗时（`list nodes` + `list pods`，实测约 40s）会叠加到周期上，导致每轮相位漂移、约每 7~8 轮**跳过整个 bucket**（实测 gy-001/hk-001 丢了 09:00 桶）。改为**先睡到下一个整 bucket 边界再采集**（`_next_capacity_sleep`），保证每轮恰好前进一个 bucket；且首轮即对齐，消除启动相位随机导致的错标/跳桶
- 修复迁移在繁忙大表上 crashloop：`ALTER TABLE ADD COLUMN IF NOT EXISTS` 即使列已存在也要先拿 `ACCESS EXCLUSIVE` 锁，之前设的 `lock_timeout=15s` 在生产 121 万行表上拿不到锁即超时失败（致命）→ 新 pod 反复重启。改为先 `_schema_ready` 校验，列已齐全则完全跳过 DDL（不再加锁），仅缺列时才执行且不设 `lock_timeout`（等待而非超时崩溃）
- 补充 `idx_expires_at` 索引：`match_mode=released` 按 `expires_at` 范围过滤，但 `_CREATE_INDEXES_SQL` 只有 `status`/`created_at`/`cluster`/`name`/`source`，缺 `expires_at` 索引，导致全表 Seq Scan；默认 `created` 路径命中 `idx_created_at`，故去掉 `match_mode` 反而更快。50 万行实测：`released` 53.6ms（Parallel Seq Scan）→ 0.118ms（`Index Scan using idx_expires_at`），与 `created` 对齐
- `_init_db` 迁移顺序：`ALTER TABLE ADD COLUMN source` 必须在 `CREATE INDEX idx_source` 之前执行。原顺序在存量表（`CREATE TABLE IF NOT EXISTS` 跳过）上会因 `source` 列不存在导致建索引崩溃、服务无法启动
- `_MIGRATE_SQL` 中 `source` 默认值 `'plain'` 更正为 `'unknown'`，与建表 SQL 一致；去掉其中重复的 `idx_source` 建索引（统一由 `_ensure_indexes` 负责）

### Removed
- 删除已退役的 `rbac/pod-history-wlcb-prtest.yaml`（wlcb 旧身份 `arc-system/pod-history-wlcb-prtest` 已从集群清理，`/history/wlcb` 统一走 `arc-system/pod-history-remote`）

---

## [2026-09-16]

### Added
- 新增 wlcb-001 集群 collector（Vault key ascendwlcb001）

---

## [2026-09-09]

### Added
- 新增 gy-001 集群 collector（Vault key ascendGY001）

### Fixed
- collector 命名统一 gy001 → gy-001

---

## [2026-09-01]

### Added
- cn12 侧跨集群补写（`_sync_remote_workflow_pods`，Part B）：Liqo 多集群场景下 runner pod 经虚拟节点 offload 到远端集群后，`-workflow` job pod 落在远端但其 `EphemeralRunner` CR 留在 ARC 源集群（cn12）。cn12 通过 `liqo.io/type=virtual-node` 标签识别虚拟节点、`spec.nodeName` 定位其上的 Running runner pod，本地读 ER 后按 `name=<runner>-workflow` 把工作流信息 UPDATE 到共享 DB 的远端记录；远端 collector 无需任何跨集群查询

### Changed
- `_sync_ephemeral_runners` 合并为单函数两段（Part A 本集群 active/provisioning 记录刷新 + Part B 跨集群推送），共用一次本地 ER list，消除重复列举
- 虚拟节点探测改用 `list_node(label_selector="liqo.io/type=virtual-node")`，只取 vnode 而非全部节点，减小传输
- 抽出 `_er_to_info()` 统一 ER→工作流信息提取逻辑

### Fixed
- upsert 的 `extend_env_comments` 加 `CASE WHEN 新值空 THEN 保留旧值`：远端 collector 重跑 `_extract_record` 时不再冲掉 cn12 已推送的工作流信息；同时修了本地 `-workflow` pod 进终态时若 ER 已删会把已 enrich 的值冲回 `{}` 的问题
- `_sync_remote_workflow_pods` 按 `created_at >= runner 创建时间-1h` 限定记录范围，避免 runner 名复用撞旧终态记录

---

## [2026-08-31]

### Added
- 启动对账 `_reconcile()`：collector 启动或 watcher 410 Gone 后，对账 DB 中 active/provisioning 记录与 K8s 实际状态，把已消失的 pod 标为 expired
- `_watcher_watchdog` 线程：心跳超过 400s 无活动则 `os._exit(1)`，由 K8s 自动重启，防止 watcher 静默卡死

### Changed
- `_reconcile()` 仅在 `_last_resource_version` 为空时执行（进程重启、410 Gone 后），有断点时 K8s 回放保证事件完整性，无需额外对账
- `_reconcile()` 复用 `list_pod_for_all_namespaces()` 结果读取 finishedAt，消除 N 次额外 API 调用，所有 DB 更新合并为单次 `executemany`

### Fixed
- resourceVersion 断点续传：watcher 重连时携带断点，K8s 回放宕机期间漏采事件；410 Gone 自动回退全量重连
- 心跳刷新时机：`_watcher_heartbeat` 仅在 stream 成功建立后更新，确保连接持续失败时 watchdog 能触发
- watcher 断线后指数退避重连（5→10→20→40→60s），stream 正常超时后立即重连

---

## [2026-08-29]

### Fixed
- Bug 1：`_flush_buffer` 数据丢失——`clear()` 移到 commit 成功后执行
- Bug 2：watch loop DB 异常导致整个 watcher 重启——内层 except 改为 log.warning，不再 raise
- Bug 3：watcher 重连后 terminal pod 被重写为 active——else 分支加 `_is_terminal` 守卫
- Bug 4：`_sync_ephemeral_runners` 长时间持有连接——改为先收集再 executemany 一次性提交
- Bug 5：`query_history` flush 异常穿透为 TCP reset——`_flush_buffer()` 加 try/except
- Bug 6：`_rows_to_records` falsy 判断跳过空字符串——改为 `is not None`
- Pending pod 被错误计入 NPU 占用统计：`created_at` 不再 fallback 到 `creation_ts`，overlap 查询加 `created_at != ''` 条件
- 服务重启后 provisioning pod 无法更新 `created_at`：`_load_uids_from_db` 只把 active 加入 `_running_uids`
- expired pod 的 `ttl_seconds`/`duration` 始终为 0

---

## [2026-08-17]

### Added
- 迁移存储至 PostgreSQL，解决多 collector 并发写导致的 SQLite 索引损坏问题
- 新增 `node_ip` 字段（`status.hostIP`）
- 新增 `npu_list` 字段（解析 `huawei.com/AscendReal` 注解）

### Fixed
- PostgreSQL 连接池连接状态管理：写操作异常时 rollback 再归还，SELECT 完成后显式 commit
- psycopg2 LIKE 子句中 `%` 未转义导致 EphemeralRunner 同步持续报错

---

## [2026-08-03]

### Added
- 从 EphemeralRunner CRD 获取 workflow 信息写入 `extend_env_comments`
- `runner-sync` 线程：每 30s 批量同步 EphemeralRunner 信息到运行中 `-workflow` pod 记录
- 多集群 collector/api 架构：collector 写独立存储，api 模式聚合查询

### Changed
- 存储从 ConfigMap 迁移到 SQLite（WAL 模式 + 索引）
- 内存缓冲 + 定时刷盘（5s），查询下推 SQL WHERE，不再全量加载内存过滤

### Fixed
- 运行中 Pod 状态变更时更新数据库（Pending→Active）
- SQLite journal_mode WAL → DELETE，兼容 NFS/SFS Turbo 文件锁

---

## [2026-07-13]

### Added
- 初始版本：Watch K8s Pod 生命周期事件，记录历史到 ConfigMap
- `GET /api/v1/envs/history`，符合 resource-deploy-core 3.8.1 规范
- 支持 `match_mode`（created/released/overlap）、`status`、`name_prefix` 过滤
- 30 天 retention，每日自动清理
