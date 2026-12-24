#!/usr/bin/env python3
"""
Pod 历史记录服务 — GET /api/v1/envs/history
符合 resource-deploy-core 3.8.1 规范，支持多集群架构：

  MODE=collector  连目标集群 watch pod，写入 PostgreSQL
  MODE=api        聚合所有集群数据，提供 HTTP 接口
  MODE=standalone 单集群模式（默认，兼容旧部署）

存储：PostgreSQL（单库多集群，cluster 列区分）
"""

import base64
import hmac
import copy
import json
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as _CfTimeoutError
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, urlencode, quote

import psycopg2
import psycopg2.extras
import psycopg2.pool
from kubernetes import client as k8s_client, config as k8s_config, watch as k8s_watch
from kubernetes.stream import portforward

# ──────────────────────────────────────────────────────────
# 配置
# ──────────────────────────────────────────────────────────
RETENTION_DAYS  = int(os.environ.get("RETENTION_DAYS", "30"))
PORT            = int(os.environ.get("PORT", "8080"))
FLUSH_INTERVAL  = int(os.environ.get("FLUSH_INTERVAL", "5"))
DATABASE_URL    = os.environ.get("DATABASE_URL", "")

CLUSTER_ID      = os.environ.get("CLUSTER_ID", "")
KUBECONFIG_PATH = os.environ.get("KUBECONFIG_PATH", "")
MODE            = os.environ.get("MODE", "standalone")

RUNNER_SYNC_INTERVAL = int(os.environ.get("RUNNER_SYNC_INTERVAL", "30"))

# ER 跨集群补写模式（Karmada CP 用）：只查本面 EphemeralRunner 并按 runner 名
# 补写所有集群的 -workflow 记录的 extend_env_comments；不 watch pod、不采集容量
# （避免与成员集群 collector 产生重复记录：Karmada 分发后 CP 面和成员集群的
# Pod UID 不同）。
ER_CROSS_ENRICH_ONLY = os.environ.get("ER_CROSS_ENRICH_ONLY", "").strip().lower() not in ("", "0", "false", "no", "off")

# ── arc-fed 排队时间线（ResourceBinding 采集，Karmada CP 面）────────────────
# arc-fedsched 把资源不足的 binding 锁在 CP 面（held），此时任何成员集群都没有
# Pod，原 wait_duration 语义（现 pending_duration，纯 Pending 段）只覆盖
# "释放后"的段。binding 上的注解提供排队段：
#   ascend-ci.com/queued-since   首次被观察到 held 的时刻（dispatcher 写一次）
#   ascend-ci.com/grant-opened-at 释放到集群的时刻
# 采集与 ER 同步同构：周期 LIST（时间戳在注解里是权威的，不需要 watch）。
BINDING_SYNC_INTERVAL = int(os.environ.get("BINDING_SYNC_INTERVAL", "60"))
ARC_FED_SCHEDULER_NAME = os.environ.get("ARC_FED_SCHEDULER_NAME", "arc-dispatcher")
ANN_QUEUED_SINCE   = "ascend-ci.com/queued-since"
ANN_GRANT_OPENED_AT = "ascend-ci.com/grant-opened-at"

# 集群卡数快照：采集/对齐粒度（秒），默认 5 分钟；snapshot_time 对齐到其整数倍
CAPACITY_INTERVAL = int(os.environ.get("CAPACITY_INTERVAL", "300"))
_CAPACITY_BUCKET  = CAPACITY_INTERVAL

# ── Pod Event 归档（event_history）────────────────────────────────────────
# 周期全量 LIST，不用 watch：Event 独立于 Pod、默认 TTL 1h，level-triggered
# 轮询已足够；代价是停机超过 TTL 会永久丢数（文档与告警需写明）。
# 只归档白名单 Pod 名（默认 Karmada 创建的 `<任务ID>-pod` 与 lease-env 租约
# Pod），其余条数只参与 LIST/解析、不落库。
EVENT_RETENTION_DAYS    = int(os.environ.get("EVENT_RETENTION_DAYS", "30"))
EVENT_SYNC_INTERVAL     = int(os.environ.get("EVENT_SYNC_INTERVAL", "300"))
EVENT_ROUND_TIMEOUT     = int(os.environ.get("EVENT_ROUND_TIMEOUT", "600"))
EVENT_PAGE_LIMIT        = int(os.environ.get("EVENT_PAGE_LIMIT", "500"))
EVENT_POD_NAME_PATTERNS = os.environ.get(
    "EVENT_POD_NAME_PATTERNS", r"^\d+-pod$,^lease-env-"
) or ""

SKIP_NS = {
    "kube-system", "kube-public", "kube-node-lease",
    "arc-history", "arc-systems",
}

PHASE_TO_STATUS = {
    "Pending":   "provisioning",
    "Running":   "active",
    "Succeeded": "released",
    "Failed":    "rejected",
    "Unknown":   "expired",
}
TERMINAL_PHASES = {"Succeeded", "Failed", "Unknown"}
RUNNING_PHASES  = {"Pending", "Running"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────
# K8s 客户端
# ──────────────────────────────────────────────────────────
_k8s_core: k8s_client.CoreV1Api = None
_k8s_custom: k8s_client.CustomObjectsApi = None


def _init_k8s():
    global _k8s_core, _k8s_custom
    if KUBECONFIG_PATH:
        cfg = k8s_client.Configuration()
        k8s_config.load_kube_config(
            config_file=KUBECONFIG_PATH,
            client_configuration=cfg,
        )
        api_client = k8s_client.ApiClient(cfg)
        _k8s_core = k8s_client.CoreV1Api(api_client)
        _k8s_custom = k8s_client.CustomObjectsApi(api_client)
        log.info(f"K8s 客户端: {KUBECONFIG_PATH}")
    else:
        try:
            k8s_config.load_incluster_config()
            log.info("K8s 客户端: in-cluster ServiceAccount")
        except k8s_client.ConfigException:
            k8s_config.load_kube_config()
            log.info("K8s 客户端: kubeconfig 文件")
        _k8s_core = k8s_client.CoreV1Api()
        _k8s_custom = k8s_client.CustomObjectsApi()


if MODE in ("collector", "standalone"):
    _init_k8s()


# ──────────────────────────────────────────────────────────
# 远程集群 resource-api history 代理（pods/portforward 隧道）
# ──────────────────────────────────────────────────────────
# 场景：api 模式的 Pod 与目标集群（如 wlcb）之间只有 apiserver 可达，且
# apiserver 的 service-proxy 会消耗掉 Authorization 头，无法把 resource-api
# 的应用层 api-key 透传过去。因此改用 pods/portforward 建立一条原始 TCP 隧道，
# 在隧道内自行构造 HTTP 请求（含 Authorization），把目标集群 resource-api 的
# /api/v1/envs/history 原样返回。
#
# 配置：环境变量 REMOTE_HISTORY_TARGETS（JSON），key=路由后缀（集群标识），
# value 为目标配置，缺省项用 _DEFAULT_REMOTE_TARGET 补齐。示例：
#   {"wlcb": {"kubeconfig": "/vault/secrets/wlcb001.yaml",
#             "namespace": "arc-system",
#             "label_selector": "app=resource-api",
#             "port": 8080,
#             "api_key_secret": "api-keys",
#             "api_key_caller": "external-history-reader",
#             "api_key": "",
#             "access_token": ""}}
# 兼容简写：WLCB_KUBECONFIG 存在且未显式配置时自动注册 wlcb 目标。
_DEFAULT_REMOTE_TARGET = {
    "namespace": "arc-system",
    "label_selector": "app=resource-api",
    "port": 8080,
    "api_key_secret": "api-keys",
    "api_key_caller": "external-history-reader",
    "api_key": "",       # 非空则直接用该 key，不再读 Secret
    "access_token": "",  # 非空则对外路由要求校验该 token
}

REMOTE_HISTORY_TARGETS: dict[str, dict] = {}
_remote_raw = os.environ.get("REMOTE_HISTORY_TARGETS", "")
if _remote_raw:
    try:
        for _name, _cfg in (json.loads(_remote_raw) or {}).items():
            REMOTE_HISTORY_TARGETS[_name] = {**_DEFAULT_REMOTE_TARGET, **(_cfg or {})}
    except Exception as _e:
        log.error(f"REMOTE_HISTORY_TARGETS 解析失败，已忽略: {_e}")
_wlcb_kubeconfig = os.environ.get("WLCB_KUBECONFIG", "")
_wlcb_caller = os.environ.get("WLCB_API_KEY_CALLER", "")
if _wlcb_kubeconfig and "wlcb" not in REMOTE_HISTORY_TARGETS:
    _wlcb_target = {**_DEFAULT_REMOTE_TARGET, "kubeconfig": _wlcb_kubeconfig}
    if _wlcb_caller:
        _wlcb_target["api_key_caller"] = _wlcb_caller
    REMOTE_HISTORY_TARGETS["wlcb"] = _wlcb_target
if REMOTE_HISTORY_TARGETS:
    log.info(f"远程 history 代理目标: {sorted(REMOTE_HISTORY_TARGETS)}")

_REMOTE_CLIENTS: dict[str, k8s_client.CoreV1Api] = {}
_REMOTE_CLIENTS_LOCK = threading.Lock()
_REMOTE_KEY_CACHE: dict[tuple, tuple] = {}
_REMOTE_KEY_TTL = 60  # 秒
_REMOTE_KEY_CACHE_LOCK = threading.Lock()
_REMOTE_SOCK_TIMEOUT = int(os.environ.get("REMOTE_HISTORY_TIMEOUT", "30"))  # 隧道读写超时(秒)
# fan-out 整体 deadline：as_completed(timeout=...) 的总预算（含建隧道+请求+读响应）。
# 底层 K8s 调用各有 _request_timeout，这里是兜底——单集群挂死不拖垮整个聚合请求
_REMOTE_FANOUT_TIMEOUT = int(os.environ.get("REMOTE_FANOUT_TIMEOUT", "75"))
_REMOTE_PF_HANDSHAKE_TIMEOUT = int(os.environ.get("REMOTE_PF_HANDSHAKE_TIMEOUT", "15"))
# 握手超时熔断冷却（秒）：该窗口内同一目标直接 fail-fast，限制看门线程泄漏速率
_REMOTE_PF_COOLDOWN = int(os.environ.get("REMOTE_PF_COOLDOWN", "60"))
_PF_HANDSHAKE_COOLDOWN: dict = {}
# 每目标在途握手看门线程数上限（Longwt123 P2①：泄漏封顶——冷却生效前的
# 并发窗口内每个请求各开一个线程，超限 fail-fast）
_REMOTE_PF_MAX_INFLIGHT = int(os.environ.get("REMOTE_PF_MAX_INFLIGHT", "5"))
_PF_INFLIGHT: dict = {}
_PF_INFLIGHT_LOCK = threading.Lock()


def _remote_core_api(target: dict) -> k8s_client.CoreV1Api:
    """按 kubeconfig 建/取（带缓存）目标集群 CoreV1Api。

    客户端按 kubeconfig 路径缓存；kubeconfig 轮换后需重启 Pod 才能生效
    （Vault 注入为 pre-populate-only，本身也要重启才刷新，故一致）。
    """
    path = target.get("kubeconfig") or ""
    if not path:
        raise RuntimeError("目标未配置 kubeconfig")
    with _REMOTE_CLIENTS_LOCK:
        core = _REMOTE_CLIENTS.get(path)
        if core is None:
            cfg = k8s_client.Configuration()
            k8s_config.load_kube_config(config_file=path, client_configuration=cfg)
            # 禁默认 urllib3 Retry(total=3)：60s 超时最坏放大 ~240s，fanout 的
            # 整体 deadline 返回后 worker 仍长时间重试占用线程（review #76 三轮）
            cfg.retries = 0
            core = k8s_client.CoreV1Api(k8s_client.ApiClient(cfg))
            _REMOTE_CLIENTS[path] = core
        return core


def _api_key_scopes(v) -> list:
    return v.get("scopes", []) if isinstance(v, dict) else ["*"]


def _api_key_rank(v):
    """同 caller 多把 key 时的优先级：优先 envs:read 只读，避免误用 * 全权限 key。"""
    scopes = set(_api_key_scopes(v))
    wildcard = "*" in scopes
    writes = any(str(s).endswith(":write") for s in scopes)
    env_read = "envs:read" in scopes
    if env_read and not wildcard and not writes:
        tier = 0
    elif not wildcard and not writes:
        tier = 1
    else:
        tier = 2
    return (tier, len(scopes))


def _select_api_key(keys: dict, caller: str) -> str:
    matches = [
        (k, v) for k, v in keys.items()
        if (v.get("caller") if isinstance(v, dict) else v) == caller
    ]
    if matches:
        return sorted(matches, key=lambda kv: _api_key_rank(kv[1]))[0][0]

    # 回退：任一带 envs:read 或 * 的 key，同样按最小权限排序
    fallback = [
        (k, v) for k, v in keys.items()
        if "*" in _api_key_scopes(v) or "envs:read" in _api_key_scopes(v)
    ]
    if fallback:
        return sorted(fallback, key=lambda kv: _api_key_rank(kv[1]))[0][0]
    return ""


def _remote_api_key(core: k8s_client.CoreV1Api, target: dict) -> str:
    """取 resource-api 的应用层 api-key：优先配置里的 api_key，否则读 Secret。"""
    if target.get("api_key"):
        return target["api_key"]
    secret_name = target.get("api_key_secret", "api-keys")
    ns = target.get("namespace", "arc-system")
    caller = target.get("api_key_caller", "external-history-reader")
    # cache_key 必须含 kubeconfig 维度：多目标 fan-out 时各集群的 api-keys Secret
    # 内容不同（各自的 pod-history-reader key），只按 (ns, secret, caller) 缓存会让
    # 第一个完成读取的集群把 key "串用"给其余集群（review #76 阻塞项）
    cache_key = (target.get("kubeconfig") or "", ns, secret_name, caller)
    cached = _REMOTE_KEY_CACHE.get(cache_key)
    if cached and time.monotonic() - cached[1] < _REMOTE_KEY_TTL:
        return cached[0]

    with _REMOTE_KEY_CACHE_LOCK:
        # double-check：并发回源时后到者直接复用先到者的结果
        cached = _REMOTE_KEY_CACHE.get(cache_key)
        if cached and time.monotonic() - cached[1] < _REMOTE_KEY_TTL:
            return cached[0]

    # Secret 读取（网络 IO）在锁外执行：持全局锁做 IO 会让 10 个目标的首次并发
    # 读取串行化，慢/挂集群阻塞所有集群的 key 获取（review #76 二轮）。
    # 代价是并发过期时可能重复读取（各读各的 Secret，幂等无害）。
    secret = core.read_namespaced_secret(secret_name, ns, _request_timeout=60)
    raw = (secret.data or {}).get("keys.json", "")
    keys = json.loads(base64.b64decode(raw).decode()) if raw else {}
    key = _select_api_key(keys, caller)
    if not key:
        raise RuntimeError(f"Secret {ns}/{secret_name} 中未找到可用 api-key")

    # 写回仅锁一小段：后到者覆盖先到者（同一值）无副作用
    with _REMOTE_KEY_CACHE_LOCK:
        _REMOTE_KEY_CACHE[cache_key] = (key, time.monotonic())
    return key


def _remote_history_request(target: dict, path: str, query: dict) -> tuple[int, str]:
    """经 pods/portforward 隧道向目标 resource-api 发一个 GET，返回 (status, body)。"""
    # 握手熔断（review #76 四轮）：上次超时的目标 60s 内直接 fail-fast，
    # 不再发起任何 K8s 调用/握手——永久挂起的目标每请求泄漏一个看门线程
    # （无法取消线程本身），熔断把泄漏速率限制为"每目标每分钟至多 1 个"。
    # 哨兵必须是 None 而非 0（Longwt123 P1①：monotonic() < COOLDOWN 的进程
    # 早期会把空表误判为冷却中）；空 kubeconfig 属配置错误，走 _remote_core_api
    _pf_path = target.get("kubeconfig") or ""
    if _pf_path:
        _last_fail = _PF_HANDSHAKE_COOLDOWN.get(_pf_path)
        if _last_fail is not None and time.monotonic() - _last_fail < _REMOTE_PF_COOLDOWN:
            raise TimeoutError("portforward handshake cooldown")
        # in-flight 上限（Longwt123 P2①：冷却生效前的并发窗口内，每个请求都
        # 会各开一个看门线程；超限直接 fail-fast，泄漏线程数封顶）
        _n = _PF_INFLIGHT.get(_pf_path, 0)
        if _n >= _REMOTE_PF_MAX_INFLIGHT:
            raise TimeoutError("portforward handshake backlog")

    core = _remote_core_api(target)
    ns = target.get("namespace", "arc-system")
    label = target.get("label_selector", "app=resource-api")
    port = int(target.get("port", 8080))

    pods = core.list_namespaced_pod(ns, label_selector=label, _request_timeout=60)
    ready_pods = []
    for p in pods.items:
        st = p.status
        if not st or st.phase != "Running":
            continue
        statuses = st.container_statuses or []
        # Running 且所有容器就绪，避免选到刚拉起/未就绪的副本
        if statuses and all(cs.ready for cs in statuses):
            ready_pods.append(p)
    if not ready_pods:
        raise RuntimeError(f"{ns} 下没有 Running 且就绪的 {label} pod")
    pod = ready_pods[0].metadata.name

    key = _remote_api_key(core, target)
    # _ 前缀是调用方内部传参（_limit_int 等），不得透传给上游
    # （review #76 二轮：实测 _limit_int 会被 urlencode 发给目标集群）
    qs = urlencode(
        {k: v for k, v in query.items()
         if v not in (None, "", []) and not k.startswith("_")}, doseq=True
    )
    req_path = path + ("?" + qs if qs else "")

    # portforward 握手走 WebSocket，kubernetes==31.0.0 的 portforward_call 不会把
    # _request_timeout 传给 create_websocket（review #76 二轮：参数无效，握手仍可能
    # 永久挂起）。daemon 线程 + join 超时兜底：超时即放弃（泄漏一个 daemon 线程，
    # 不阻塞请求线程；ThreadingHTTPServer 的入站线程必须能返回）。
    _pf_box = {"pf": None, "err": None, "abandoned": False}
    _pf_lock = threading.Lock()
    if _pf_path:
        _PF_INFLIGHT[_pf_path] = _PF_INFLIGHT.get(_pf_path, 0) + 1

    def _pf_worker():
        try:
            pf = portforward(
                core.connect_get_namespaced_pod_portforward,
                pod, ns, ports=str(port), _preload_content=False,
            )
        except Exception as e:
            with _pf_lock:
                _pf_box["err"] = e
            if _pf_path:
                with _PF_INFLIGHT_LOCK:
                    _PF_INFLIGHT[_pf_path] = max(0, _PF_INFLIGHT.get(_pf_path, 1) - 1)
            return
        with _pf_lock:
            if _pf_box["abandoned"]:
                # 主线程已超时放弃：锁内确认后锁外关闭，避免 websocket/fd 泄漏
                pass
            else:
                _pf_box["pf"] = pf
                if _pf_path:
                    with _PF_INFLIGHT_LOCK:
                        _PF_INFLIGHT[_pf_path] = max(0, _PF_INFLIGHT.get(_pf_path, 1) - 1)
                return
        try:
            pf.close()
        except Exception:
            pass
        finally:
            if _pf_path:
                with _PF_INFLIGHT_LOCK:
                    _PF_INFLIGHT[_pf_path] = max(0, _PF_INFLIGHT.get(_pf_path, 1) - 1)

    _pf_t = threading.Thread(target=_pf_worker, daemon=True)
    _pf_t.start()
    _pf_t.join(timeout=_REMOTE_PF_HANDSHAKE_TIMEOUT)
    with _pf_lock:
        pf, err = _pf_box["pf"], _pf_box["err"]
        if pf is None and err is None:
            # join 超时且 worker 未完成：锁内置位（与 worker 的"发布 pf"互斥，
            # 消除四轮指出的交错竞态），并记录熔断
            _pf_box["abandoned"] = True
            _PF_HANDSHAKE_COOLDOWN[_pf_path] = time.monotonic()
            err = TimeoutError("portforward handshake timeout")
    if pf is None:
        raise err
    try:
        sock = pf.socket(port)
        # 必须设超时：上游挂起时 recv 会永久阻塞，ThreadingHTTPServer 线程被占满后服务不可用
        sock.settimeout(_REMOTE_SOCK_TIMEOUT)
        request = (
            f"GET {req_path} HTTP/1.1\r\n"
            f"Host: 127.0.0.1\r\n"
            f"Authorization: Bearer {key}\r\n"
            f"Accept: application/json\r\n"
            f"Connection: close\r\n\r\n"
        )
        sock.sendall(request.encode())
        chunks = []
        while True:
            try:
                data = sock.recv(65536)
            except Exception:
                break
            if not data:
                break
            chunks.append(data)
        sock.close()
    finally:
        try:
            pf.close()
        except Exception:
            pass

    raw = b"".join(chunks)
    head, _, body = raw.partition(b"\r\n\r\n")
    status = 502
    parts = head.split(b"\r\n", 1)[0].split()
    if len(parts) >= 2 and parts[1].isdigit():
        status = int(parts[1])
    return status, body.decode(errors="replace")


def _fail_code(e: BaseException) -> str:
    """失败原因 → 短英文码（响应头用）。原始中文消息只进日志。

    直接把异常消息 percent-encode 后放响应头会超长：10 个集群的常见中文异常
    编码后每个 ~300 字符，截断到 180 只剩 2 个集群可见（review #76 二轮）。
    短码（timeout / upstream-401 / RuntimeError…）短且 ASCII，10 集群全容纳。
    """
    if isinstance(e, TimeoutError) or "timeout" in str(e).lower():
        return "timeout"
    status = getattr(e, "status", None)
    if status:
        return f"upstream-{status}"
    # _fetch 把非 200 包装成 RuntimeError("upstream status NNN")——解析出状态码
    msg = str(e)
    if "upstream status " in msg:
        return msg.replace("upstream status ", "upstream-").strip()[:24]
    name = type(e).__name__
    return name if name.isascii() else "error"


def _header_safe(value: str) -> str:
    """响应头值 ASCII 安全化：中文直接 send_header 触发 latin-1
    UnicodeEncodeError（end_headers 之前抛出 → 连接关闭无响应，review #76 阻塞项）；
    CR/LF 造成头注入。percent-encode + 总长上限兜底。
    """
    out = quote(str(value), safe=": -._~()[]/,@")
    return out[:600]


def _remote_fanout_history(query: dict, cluster_filter: str = None) -> tuple:
    """并发聚合所有 REMOTE_HISTORY_TARGETS 的 resource-api /envs/history。

    响应格式与单集群转发完全一致（count/envs/has_more/limit/offset/total），
    仅两条差异（设计评审确定）：
    1. 每条 env 追加一个 cluster 字段——合并后区分来源（跨集群同名 env 常见）
    2. 失败集群不进 body，只记入返回的 failed 列表（调用方放响应头），其余照常

    聚合口径（review #76 契约复核）：上游实测 count == total（**总匹配数**，
    非本页条数）——聚合 count/total 均为各集群总匹配数之和，与单集群语义一致；
    has_more = 任一集群为 true；limit/offset 按上游规则归一（默认 200/0，
    整数类型）。各集群自自分页（每集群上限，非全局上限）——跨集群统一翻页
    是"纯聚合"的天然边界。

    超时：整体 deadline（_REMOTE_FANOUT_TIMEOUT），到期未完成的集群记
    fanout-timeout 并放弃等待（executor shutdown(wait=False)）；底层 K8s
    调用各自带 _request_timeout（与 #65 同风格），单集群挂死不会拖垮整个请求。
    """
    targets = dict(REMOTE_HISTORY_TARGETS)
    if cluster_filter:
        if cluster_filter not in targets:
            raise KeyError(cluster_filter)
        targets = {cluster_filter: targets[cluster_filter]}
    # handler 传入的受保护目标（token 不匹配）：跳过并记 failed，不进上游
    _protected = [n for n in (query.get("_protected_skip") or []) if n in targets]
    for name in _protected:
        targets.pop(name)

    limit_int = query.get("_limit_int", 200)
    offset_int = query.get("_offset_int", 0)
    # 受保护跳过的目标直接计入 failed（响应头可见，review #76 三轮）
    envs, failed = [], [f"{n}:protected-skip" for n in _protected]
    count, total, has_more = 0, 0, False
    total_seen = False
    ok_clusters = 0      # 成功收敛的集群数（全失败判 502 用）
    total_reporters = 0  # 上报了 total 的成功集群数（部分上报则不输出 total，五轮④）
    if not targets:
        # 全部目标被 protected-skip 时也要带 failed（review #76 四轮：
        # 调用方须能区分"没有数据"和"所有目标被跳过"）；total=0 保持
        # 与成功响应的键集一致（Longwt123 P3①）
        return {"count": 0, "total": 0, "envs": [], "has_more": False,
                "limit": limit_int, "offset": offset_int}, failed, 0

    def _fetch(name: str, target: dict):
        status, body = _remote_history_request(target, "/api/v1/envs/history", query)
        if status != 200:
            raise RuntimeError(f"upstream status {status}")
        data = json.loads(body)  # 非 JSON 由异常路径统一接住
        if not isinstance(data, dict) or not isinstance(data.get("envs"), list):
            raise RuntimeError("upstream response shape invalid")
        return data

    def _consume(name: str, fut):
        """收敛一个已完成 future 的结果/异常（正常路径与超时路径共用）。

        整个解析/校验/累加都在约束内（review #76 五轮②）：单集群畸形响应
        （count 非 int、envs 混入非 dict 等）只判该集群失败，不抛到外层
        打挂整个聚合。
        """
        nonlocal envs, failed, count, total, has_more, total_seen, ok_clusters, total_reporters
        try:
            data = fut.result()
            if not isinstance(data, dict) or not isinstance(data.get("envs"), list):
                raise ValueError("shape-invalid")
            _count = data.get("count")
            if not isinstance(_count, int):
                # count 类型畸形视为该集群 shape-invalid 整体失败（五轮②：
                # 与"尽量收敛"相比，失败可见性更重要——部分字段坏掉的响应
                # 其它字段也不可信）
                raise ValueError("shape-invalid")

            if not all(isinstance(e, dict) for e in data["envs"]):
                # 混入非 dict = shape-invalid 整体失败（与 count 畸形同规则，
                # 五轮②：坏元素会打挂 envs.sort，部分坏掉的响应整体不可信）
                raise ValueError("shape-invalid")
            for env in data["envs"]:
                env["cluster"] = name
            envs.extend(data["envs"])
            count += _count
            if isinstance(data.get("total"), int):
                total += data["total"]
                total_seen = True
                total_reporters += 1
            has_more = has_more or bool(data.get("has_more"))
            ok_clusters += 1
        except Exception as e:
            # 不把上游原始 body/地址回给调用方，仅服务端日志 + 响应头可见
            log.error(f"[remote-fanout] {name} 失败（跳过）: {e}")
            failed.append(f"{name}:{_fail_code(e)}")
            # 超时类失败记入该目标的握手冷却（五轮③：熔断不再只覆盖握手超时，
            # list/secret/整体超时同样进入冷却，限制 worker 线程的存活放大）
            if isinstance(e, (TimeoutError, _CfTimeoutError)) or "timeout" in str(e).lower():
                _kc = REMOTE_HISTORY_TARGETS.get(name, {}).get("kubeconfig") or ""
                if _kc:
                    _PF_HANDSHAKE_COOLDOWN[_kc] = time.monotonic()

    workers = min(8, len(targets))
    pool = ThreadPoolExecutor(max_workers=workers)
    futures = {pool.submit(_fetch, n, t): n for n, t in targets.items()}
    processed = set()
    try:
        for fut in as_completed(futures, timeout=_REMOTE_FANOUT_TIMEOUT):
            name = futures[fut]
            processed.add(name)
            _consume(name, fut)
    except (TimeoutError, _CfTimeoutError):
        # as_completed 的整体 deadline 到期（Python <3.11 抛
        # concurrent.futures._base.TimeoutError，3.11+ 是 builtin 别名）。
        # 已完成但未被 as_completed yield 的（race），按正常路径收敛；
        # 未完成的记 fanout-timeout——两类都不允许静默丢失（review #76 三轮）。
        for fut, name in futures.items():
            if name in processed:
                continue
            if fut.done():
                processed.add(name)
                _consume(name, fut)
            else:
                log.error(f"[remote-fanout] {name} 整体超时（放弃等待）")
                failed.append(f"{name}:fanout-timeout")
    finally:
        pool.shutdown(wait=False, cancel_futures=True)

    # 各集群结果按集群名稳定排序，避免并发完成顺序导致翻页不稳定
    envs.sort(key=lambda e: e.get("cluster", ""))
    result = {"count": count, "envs": envs, "has_more": has_more,
              "limit": limit_int, "offset": offset_int}
    # 只有全部成功集群都上报了 total 才输出（五轮④：部分上报的求和会静默
    # 少算，被当成权威值误导调用方；缺失时省略键）
    if total_seen and total_reporters == ok_clusters and ok_clusters > 0:
        result["total"] = total
    return result, failed, ok_clusters


# ──────────────────────────────────────────────────────────
# 工具函数
# ──────────────────────────────────────────────────────────

def format_duration(seconds: int) -> str:
    if seconds is None or seconds < 0:
        return ""
    d, r = divmod(seconds, 86400)
    h, r = divmod(r, 3600)
    m, s = divmod(r, 60)
    parts = []
    if d: parts.append(f"{d}d")
    if h: parts.append(f"{h}h")
    if m: parts.append(f"{m}m")
    if s or not parts: parts.append(f"{s}s")
    return "".join(parts)


def parse_iso(s: str) -> datetime | None:
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def _history_cutoff() -> datetime:
    """历史清理 cutoff：当天 UTC 零点往前 RETENTION_DAYS 天。"""
    midnight = now_utc().replace(hour=0, minute=0, second=0, microsecond=0)
    return datetime.fromtimestamp(
        midnight.timestamp() - RETENTION_DAYS * 86400, tz=timezone.utc)


# ──────────────────────────────────────────────────────────
# PostgreSQL 连接池
# ──────────────────────────────────────────────────────────

_pool: psycopg2.pool.ThreadedConnectionPool = None

_CREATE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS pod_history (
        env_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        cluster TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,
        created_at TEXT,
        expires_at TEXT,
        ttl_seconds INTEGER DEFAULT 0,
        duration TEXT DEFAULT '',
        wait_duration TEXT DEFAULT '',
        groups TEXT DEFAULT '{}',
        extend_env_comments TEXT DEFAULT '{}',
        resource_summary TEXT DEFAULT '{}',
        node_ip TEXT DEFAULT '',
        npu_list TEXT DEFAULT '[]',
        source TEXT DEFAULT 'unknown',
        _namespace TEXT DEFAULT '',
        _node TEXT DEFAULT '',
        _image TEXT DEFAULT '',
        _exit_code INTEGER,
        _worker_kind TEXT DEFAULT '',
        _worker_tokens TEXT DEFAULT '',
        _worker_run_id TEXT DEFAULT '',
        _updated_at TEXT NOT NULL
    )
"""

# 索引定义：(索引名, 列表达式)。建索引语句由 _ensure_indexes 统一生成并以
# CREATE INDEX CONCURRENTLY 执行，避免大表建索引时阻塞写入。
_INDEXES = [
    ("idx_status",     "status"),
    ("idx_created_at", "created_at"),
    ("idx_expires_at", "expires_at"),
    ("idx_cluster",    "cluster"),
    ("idx_name",       "name"),
    ("idx_source",     "source"),
]

# 迁移用 session 级 advisory lock：多副本并发启动时只允许一个执行 DDL，
# 避免并发 CREATE INDEX 触发死锁 / duplicate key 并留下无效索引。
_MIGRATION_LOCK_KEY = 0x706F645F68697374  # 任意固定值
# 历史清理互斥：全局 DELETE 不按 cluster 过滤，多副本只允许一个进程执行
_CLEANUP_LOCK_KEY   = 0x706F645F636C6E

# 注意：DDL 在 autocommit 连接上逐条提交（见 _init_db），迁移不是原子的。
# 所有迁移语句必须幂等（目前均为 ADD COLUMN IF NOT EXISTS），中途崩溃下次重跑从头执行；
# 若未来新增非幂等迁移（如数据回填 UPDATE），需自行保证可重入。
_MIGRATE_SQL = [
    # 加列必须在 _ensure_indexes 之前执行（见 _init_db）；索引由 _ensure_indexes 统一负责
    "ALTER TABLE pod_history ADD COLUMN IF NOT EXISTS source TEXT DEFAULT 'unknown'",
    # 多机 CI worker pod 识别/关联（LWS、Volcano Job 等）
    "ALTER TABLE pod_history ADD COLUMN IF NOT EXISTS _worker_kind TEXT DEFAULT ''",
    "ALTER TABLE pod_history ADD COLUMN IF NOT EXISTS _worker_tokens TEXT DEFAULT ''",
    "ALTER TABLE pod_history ADD COLUMN IF NOT EXISTS _worker_run_id TEXT DEFAULT ''",
    # Pod 的 metadata.creationTimestamp（created_at 存的是 status.startTime）：
    # 配合 binding_history.released_at 计算 Karmada Work 传播延迟
    "ALTER TABLE pod_history ADD COLUMN IF NOT EXISTS _pod_created TEXT DEFAULT ''",
]

# 拿不到迁移锁时用它校验 schema 是否已由其它副本迁移完成，避免带缺列对外服务
_REQUIRED_COLUMNS = {
    "env_id", "name", "cluster", "status", "created_at", "expires_at",
    "ttl_seconds", "duration", "wait_duration", "groups", "extend_env_comments",
    "resource_summary", "node_ip", "npu_list", "source", "_namespace", "_node",
    "_image", "_exit_code", "_worker_kind", "_worker_tokens", "_worker_run_id",
    "_pod_created", "_updated_at",
}

# ── 集群卡数快照（一集群一行 / 每 CAPACITY_INTERVAL 秒）──────────────────
# nodes 为 JSON 数组：[{"node_ip","resource_name","service_type","cards"}, ...]
_CAPACITY_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS cluster_card_snapshot (
        cluster TEXT NOT NULL,
        snapshot_time TEXT NOT NULL,
        total_cards INTEGER DEFAULT 0,
        used_cards INTEGER DEFAULT 0,
        node_count INTEGER DEFAULT 0,
        nodes TEXT DEFAULT '[]',
        status TEXT NOT NULL DEFAULT 'ok',
        error TEXT DEFAULT '',
        _updated_at TEXT NOT NULL,
        PRIMARY KEY (cluster, snapshot_time)
    )
"""

_CAPACITY_INDEXES_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_cap_time ON cluster_card_snapshot(snapshot_time)",
    "CREATE INDEX IF NOT EXISTS idx_cap_cluster ON cluster_card_snapshot(cluster)",
]

# ── arc-fed 排队时间线（binding_history）──────────────────────────────────
# 独立表而非补写进 pod_history：held 期间 Pod 记录还不存在（补写落不了库）；
# binding 与 pod 时序错开（binding 先出现），查询时 join 才稳；顺带得到
# "当前排队中" 的实时视图（released_at 为空的行即当前队列）。
# 主键 = binding UID，与 pod_history 的 env_id（Pod UID）语义隔离。
_BINDING_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS binding_history (
        env_id           TEXT PRIMARY KEY,   -- ResourceBinding UID
        namespace        TEXT NOT NULL,
        runner_name      TEXT NOT NULL,      -- spec.resource.name，与 pod 记录的 join 键
        cluster          TEXT NOT NULL DEFAULT '',  -- CP 标识（karmada-cp）
        queued_since     TEXT DEFAULT '',    -- 注解 ascend-ci.com/queued-since
        released_at      TEXT DEFAULT '',    -- 注解 ascend-ci.com/grant-opened-at
        released_cluster TEXT DEFAULT '',    -- spec.clusters[0]
        created_at       TEXT DEFAULT '',    -- binding creationTimestamp
        first_seen       TEXT NOT NULL,      -- 采集器首见时刻（识别 dispatcher 停机漏记）
        _updated_at      TEXT NOT NULL
    )
"""

_BINDING_INDEXES_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_binding_runner ON binding_history(namespace, runner_name)",
    "CREATE INDEX IF NOT EXISTS idx_binding_queued ON binding_history(queued_since)",
    "CREATE INDEX IF NOT EXISTS idx_binding_cluster ON binding_history(cluster)",
]

# first_seen 只在 INSERT 时写入：ON CONFLICT 保留原值（与 queued-since "写一次"
# 的语义对齐，重启不会把首见时间刷成最新）。
# queued_since / released_at 空值保护（与 extend_env_comments 的 CASE WHEN
# 同类，见"场景 E"）：若某轮 LIST 恰好抓到注解被清空/重写（break-glass、
# re-queue）且 binding 在下一轮 LIST 前被删除，最后落库的不能是空值——
# 时间线永久丢失，行还会被误读成"排队中/取消残留"。前提是注解按设计只增
# 不改，空值只可能来自异常路径，故保留旧值。
_BINDING_UPSERT_SQL = """
    INSERT INTO binding_history
        (env_id, namespace, runner_name, cluster, queued_since, released_at,
         released_cluster, created_at, first_seen, _updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (env_id) DO UPDATE SET
        namespace = EXCLUDED.namespace,
        runner_name = EXCLUDED.runner_name,
        cluster = EXCLUDED.cluster,
        queued_since = CASE WHEN EXCLUDED.queued_since = ''
                            THEN binding_history.queued_since
                            ELSE EXCLUDED.queued_since END,
        released_at = CASE WHEN EXCLUDED.released_at = ''
                           THEN binding_history.released_at
                           ELSE EXCLUDED.released_at END,
        released_cluster = EXCLUDED.released_cluster,
        created_at = EXCLUDED.created_at,
        first_seen = binding_history.first_seen,
        _updated_at = EXCLUDED._updated_at
"""

# ── Pod Event 归档（event_history）────────────────────────────────────────
# event_key = Event UID（跨集群唯一）；无 UID 时回退 cluster|ns|name|reason|first_seen。
# 时间列沿用仓库现有 TEXT ISO 8601 UTC 口径；TEXT 排序承担 GREATEST / 窗口比较 /
# cleanup cutoff 三处语义，写入前必须归一成 +00:00。
_EVENT_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS event_history (
        event_key   TEXT PRIMARY KEY,
        cluster     TEXT NOT NULL,
        namespace   TEXT,
        name        TEXT NOT NULL,
        env_id      TEXT,
        type        TEXT,
        reason      TEXT,
        message     TEXT,
        count       INTEGER NOT NULL DEFAULT 1,
        first_seen  TEXT NOT NULL,
        last_seen   TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    ) WITH (
        autovacuum_vacuum_scale_factor  = 0.02,
        autovacuum_analyze_scale_factor = 0.01
    )
"""

# (索引名, 目标定义)：与 _INDEXES 同构，交给 _ensure_event_indexes 自愈
_EVENT_INDEXES = [
    ("idx_event_env", "event_history(env_id, last_seen DESC)"),
    ("idx_event_name", "event_history(name, last_seen DESC)"),
    ("idx_event_cluster", "event_history(cluster, last_seen DESC)"),
    ("idx_event_last", "event_history(last_seen)"),
]

# CREATE TABLE IF NOT EXISTS ... WITH (...) 对已存在的表不会重设参数
_EVENT_ALTER_SQL = (
    "ALTER TABLE event_history SET ("
    "autovacuum_vacuum_scale_factor = 0.02, "
    "autovacuum_analyze_scale_factor = 0.01)"
)

_EVENT_REQUIRED_COLUMNS = {
    "event_key", "cluster", "namespace", "name", "env_id", "type", "reason",
    "message", "count", "first_seen", "last_seen", "_updated_at",
}

_EVENT_UPSERT_SQL = """
    INSERT INTO event_history
        (event_key, cluster, namespace, name, env_id, type, reason, message,
         count, first_seen, last_seen, _updated_at)
    VALUES %s
    ON CONFLICT (event_key) DO UPDATE SET
        cluster = EXCLUDED.cluster,
        namespace = EXCLUDED.namespace,
        name = EXCLUDED.name,
        env_id = EXCLUDED.env_id,
        type = EXCLUDED.type,
        reason = EXCLUDED.reason,
        message = EXCLUDED.message,
        count = GREATEST(event_history.count, EXCLUDED.count),
        first_seen = event_history.first_seen,
        last_seen = GREATEST(event_history.last_seen, EXCLUDED.last_seen),
        _updated_at = EXCLUDED._updated_at
"""

# ── Pod spec 快照（pod_spec_snapshot）────────────────────────────────────
# 复用 watcher 已拿到的 Pod 对象，白名单同 Pod Event；每个 env_id 只存首次一份
# （ON CONFLICT DO NOTHING），不版本化。spec 为脱敏后的 Pod JSON 文本。
_POD_SPEC_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS pod_spec_snapshot (
        env_id      TEXT PRIMARY KEY,
        cluster     TEXT NOT NULL DEFAULT '',
        namespace   TEXT NOT NULL DEFAULT '',
        name        TEXT NOT NULL,
        spec        TEXT NOT NULL,
        created_at  TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    ) WITH (
        autovacuum_vacuum_scale_factor  = 0.02,
        autovacuum_analyze_scale_factor = 0.01
    )
"""

# CREATE TABLE ... WITH 对已存在的表不生效，单独 ALTER 保证滚动升级后也生效
_POD_SPEC_ALTER_SQL = (
    "ALTER TABLE pod_spec_snapshot SET ("
    "autovacuum_vacuum_scale_factor = 0.02, "
    "autovacuum_analyze_scale_factor = 0.01)"
)

_POD_SPEC_INDEXES = [
    ("idx_pod_spec_created", "pod_spec_snapshot(created_at)"),
]

_POD_SPEC_REQUIRED_COLUMNS = {
    "env_id", "cluster", "namespace", "name", "spec", "created_at", "_updated_at",
}

_POD_SPEC_INSERT_SQL = """
    INSERT INTO pod_spec_snapshot
        (env_id, cluster, namespace, name, spec, created_at, _updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (env_id) DO NOTHING
"""

_POD_SPEC_INSERT_MANY_SQL = """
    INSERT INTO pod_spec_snapshot
        (env_id, cluster, namespace, name, spec, created_at, _updated_at)
    VALUES %s
    ON CONFLICT (env_id) DO NOTHING
"""

_CAPACITY_UPSERT_SQL = """
    INSERT INTO cluster_card_snapshot
        (cluster, snapshot_time, total_cards, used_cards, node_count, nodes, status, error, _updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (cluster, snapshot_time) DO UPDATE SET
        total_cards = EXCLUDED.total_cards,
        used_cards = EXCLUDED.used_cards,
        node_count = EXCLUDED.node_count,
        nodes = EXCLUDED.nodes,
        status = EXCLUDED.status,
        error = EXCLUDED.error,
        _updated_at = EXCLUDED._updated_at
"""

_UPSERT_SQL = """
    INSERT INTO pod_history
        (env_id, name, cluster, status, created_at, expires_at, ttl_seconds, duration,
         wait_duration, groups, extend_env_comments, resource_summary,
         node_ip, npu_list, source, _namespace, _node, _image, _exit_code,
         _worker_kind, _worker_tokens, _worker_run_id, _pod_created, _updated_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (env_id) DO UPDATE SET
        name = EXCLUDED.name,
        cluster = EXCLUDED.cluster,
        status = EXCLUDED.status,
        created_at = EXCLUDED.created_at,
        expires_at = EXCLUDED.expires_at,
        ttl_seconds = EXCLUDED.ttl_seconds,
        duration = EXCLUDED.duration,
        wait_duration = EXCLUDED.wait_duration,
        groups = EXCLUDED.groups,
        extend_env_comments = CASE WHEN EXCLUDED.extend_env_comments IN ('', '{}')
                                    THEN pod_history.extend_env_comments
                                    ELSE EXCLUDED.extend_env_comments END,
        resource_summary = EXCLUDED.resource_summary,
        node_ip = EXCLUDED.node_ip,
        npu_list = EXCLUDED.npu_list,
        source = CASE WHEN EXCLUDED.source = 'unknown' AND pod_history.source <> 'unknown'
                      THEN pod_history.source ELSE EXCLUDED.source END,
        _namespace = EXCLUDED._namespace,
        _node = EXCLUDED._node,
        _image = EXCLUDED._image,
        _exit_code = EXCLUDED._exit_code,
        _worker_kind = EXCLUDED._worker_kind,
        _worker_tokens = EXCLUDED._worker_tokens,
        _worker_run_id = EXCLUDED._worker_run_id,
        _pod_created = EXCLUDED._pod_created,
        _updated_at = EXCLUDED._updated_at
"""


def _get_conn():
    return _pool.getconn()


def _put_conn(conn, error=False):
    if error:
        try:
            conn.rollback()
        except Exception:
            pass
    _pool.putconn(conn)


def _index_state(cur, name: str):
    """索引状态：True 有效 / False 无效（存在但 indisvalid=false）/ None 不存在。"""
    cur.execute(
        "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(%s)",
        (name,),
    )
    row = cur.fetchone()
    return None if row is None else bool(row[0])


def _ensure_indexes(cur):
    """确保所有索引存在且有效。

    以 CREATE INDEX CONCURRENTLY 构建，建索引期间不阻塞读写。失败的并发构建会留下
    indisvalid=false 的无效索引（planner 不采用，且 IF NOT EXISTS 不会再重建），
    这里检测到后 DROP 再重建。索引属性能优化项，失败仅告警，不影响服务启动。
    """
    for name, column in _INDEXES:
        ready = False
        for attempt in (1, 2):
            try:
                state = _index_state(cur, name)
                if state is True:
                    ready = True
                    break
                if state is False:
                    log.warning(f"索引 {name} 无效（indisvalid=false），删除重建")
                    cur.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
                cur.execute(
                    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} "
                    f"ON pod_history({column})"
                )
                if _index_state(cur, name) is True:
                    ready = True
                    break
                log.error(f"索引 {name} 创建后仍无效（第 {attempt} 次）")
            except Exception as e:
                log.error(f"索引 {name} 处理失败（第 {attempt} 次）: {e}")
        if not ready:
            log.error(f"索引 {name} 未就绪，本次跳过（相关查询可能变慢）")


def _ensure_named_indexes(cur, indexes, label: str):
    """索引自愈：CONCURRENTLY 构建，检测 indisvalid=false 后重建。

    CREATE INDEX IF NOT EXISTS 永远不会修复并发构建失败留下的无效索引；
    planner 不采用它，查询会悄悄退化为全表扫。DDL 跑在迁移锁内的 autocommit
    连接上，同一时刻只有一个进程在建索引。
    """
    for name, target in indexes:
        try:
            state = _index_state(cur, name)
            if state is True:
                continue
            if state is False:
                log.warning(f"索引 {name} 无效（indisvalid=false），删除重建")
                cur.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
            cur.execute(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {target}"
            )
            if _index_state(cur, name) is not True:
                log.error(f"索引 {name} 创建后仍无效，本次跳过")
        except Exception as e:
            log.error(f"索引 {name} 处理失败（{label}可能变慢）: {e}")

def _ensure_event_indexes(cur):
    _ensure_named_indexes(cur, _EVENT_INDEXES, "事件查询")

def _ensure_pod_spec_indexes(cur):
    _ensure_named_indexes(cur, _POD_SPEC_INDEXES, "快照清理")

def _try_migration_lock(mig) -> bool:
    """非阻塞尝试获取迁移 advisory lock，每次尝试都是独立短事务。

    不能用阻塞式 pg_advisory_lock：等待事务会持有快照，而持锁进程的
    CREATE INDEX CONCURRENTLY 又要等该快照结束，二者互相等待形成死锁。
    轮询式 try-lock 在两次尝试之间不持有任何事务，避免该死锁。
    """
    with mig.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (_MIGRATION_LOCK_KEY,))
        return bool(cur.fetchone()[0])


def _acquire_migration_lock(mig, timeout_s: int = 600) -> bool:
    deadline = time.monotonic() + timeout_s
    while not _try_migration_lock(mig):
        if time.monotonic() >= deadline:
            return False
        time.sleep(2)
    return True


def _schema_ready(cur) -> bool:
    """pod_history 是否已具备所有必需列（用于拿不到迁移锁时的完整性校验）。"""
    cur.execute(
        "SELECT count(*) FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'pod_history' "
        "AND column_name = ANY(%s)",
        (list(_REQUIRED_COLUMNS),),
    )
    return cur.fetchone()[0] == len(_REQUIRED_COLUMNS)

def _event_schema_ready(cur) -> bool:
    """event_history 是否已存在且具备所有必需列（新表，缺失要快速失败重启重试）。"""
    cur.execute(
        "SELECT count(*) FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'event_history' "
        "AND column_name = ANY(%s)",
        (list(_EVENT_REQUIRED_COLUMNS),),
    )
    return cur.fetchone()[0] == len(_EVENT_REQUIRED_COLUMNS)


def _pod_spec_schema_ready(cur) -> bool:
    """pod_spec_snapshot 是否已存在且具备所有必需列。"""
    cur.execute(
        "SELECT count(*) FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = 'pod_spec_snapshot' "
        "AND column_name = ANY(%s)",
        (list(_POD_SPEC_REQUIRED_COLUMNS),),
    )
    return cur.fetchone()[0] == len(_POD_SPEC_REQUIRED_COLUMNS)

def _init_db():
    global _pool
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL 环境变量未设置")
    _pool = psycopg2.pool.ThreadedConnectionPool(2, 10, dsn=DATABASE_URL)

    # DDL 使用独立的 autocommit 连接：
    #  1) CREATE INDEX CONCURRENTLY 不能在事务块内执行；
    #  2) 每条语句独立事务，单条失败不会回滚 / 连累其它语句。
    mig = psycopg2.connect(DATABASE_URL)
    mig.autocommit = True
    try:
        if not _acquire_migration_lock(mig):
            # 超时说明另一个副本长时间持有迁移锁（通常在建索引，列迁移早已完成）。
            # 不能盲目跳过：先校验列是否齐全，缺列则快速失败让 K8s 重启重试，
            # 避免带着缺列的 schema 对外服务。
            with mig.cursor() as cur:
                ready = (_schema_ready(cur) and _event_schema_ready(cur)
                         and _pod_spec_schema_ready(cur))
            if not ready:
                raise RuntimeError("获取迁移锁超时且 schema 不完整，重启重试")
            log.warning("获取迁移锁超时，schema 已就绪，跳过本次迁移（索引由其它副本构建）")
        else:
            try:
                # 先校验 schema：列已齐全则完全跳过 DDL。
                # ADD COLUMN IF NOT EXISTS 即使列已存在，也要先拿 ACCESS EXCLUSIVE 锁，
                # 在繁忙大表上会导致无谓的锁等待甚至超时失败，故仅缺列时才执行。
                with mig.cursor() as cur:
                    schema_complete = _schema_ready(cur)
                if not schema_complete:
                    # 表结构 / 加列：失败致命（查询依赖这些列）。此处不设 lock_timeout，
                    # 与旧行为一致——等待锁而非超时崩溃。
                    with mig.cursor() as ddl:
                        ddl.execute(_CREATE_TABLE_SQL)
                        for sql in _MIGRATE_SQL:
                            ddl.execute(sql)
                    with mig.cursor() as cur:
                        if not _schema_ready(cur):
                            raise RuntimeError("schema 迁移后仍不完整")
                # 索引：并发构建 + 无效索引恢复，失败仅告警
                with mig.cursor() as idx_cur:
                    _ensure_indexes(idx_cur)
                # 容量快照表（新表，空表建索引无锁竞争）
                with mig.cursor() as cap_cur:
                    cap_cur.execute(_CAPACITY_TABLE_SQL)
                    for sql in _CAPACITY_INDEXES_SQL:
                        cap_cur.execute(sql)
                # arc-fed 排队时间线表（新表，同上）
                with mig.cursor() as bind_cur:
                    bind_cur.execute(_BINDING_TABLE_SQL)
                    for sql in _BINDING_INDEXES_SQL:
                        bind_cur.execute(sql)
                # Pod Event 归档表（新表，同上；autovacuum 参数单独 ALTER，
                # CREATE TABLE ... WITH 对已存在的表不生效）
                with mig.cursor() as evt_cur:
                    evt_cur.execute(_EVENT_TABLE_SQL)
                    evt_cur.execute(_EVENT_ALTER_SQL)
                    _ensure_event_indexes(evt_cur)
                # Pod spec 快照表（新表，同上）
                with mig.cursor() as spec_cur:
                    spec_cur.execute(_POD_SPEC_TABLE_SQL)
                    spec_cur.execute(_POD_SPEC_ALTER_SQL)
                    _ensure_pod_spec_indexes(spec_cur)
                with mig.cursor() as cur:
                    if not (_event_schema_ready(cur) and _pod_spec_schema_ready(cur)):
                        raise RuntimeError("event_history / pod_spec_snapshot 建表后仍不完整")
            finally:
                with mig.cursor() as unlock:
                    unlock.execute("SELECT pg_advisory_unlock(%s)", (_MIGRATION_LOCK_KEY,))
    finally:
        mig.close()
    log.info(f"PostgreSQL 已连接: {DATABASE_URL.split('@')[-1]}")


_init_db()


# ──────────────────────────────────────────────────────────
# UID 去重（运行中 / 终态 分离）
# ──────────────────────────────────────────────────────────
_running_uids: set = set()
_terminal_uids: set = set()
_uid_lock = threading.Lock()

# ──────────────────────────────────────────────────────────
# Watcher 心跳（watchdog 用）
# ──────────────────────────────────────────────────────────
_WATCHER_IDLE_MAX        = 400   # 超过此秒数无心跳则视为卡死
_watcher_heartbeat       = time.monotonic()
_last_resource_version   = None  # 断点续传：上次成功处理的 resourceVersion

# 容量线程心跳：正常一轮 = 睡到桶边界(≤CAPACITY_INTERVAL) + 采集耗时，
# 阈值给 2 个桶周期 + 120s 余量。
# 背景（issue #65）：2026-12-14 hk-001 容量线程挂在无超时的 LIST 上 18h 无感知
# ——watchdog 此前只盯 watcher 心跳，容量线程没有心跳、挂死不告警。
_CAPACITY_IDLE_MAX        = 2 * _CAPACITY_BUCKET + 120
_capacity_heartbeat       = time.monotonic()
# Event 采集线程：LIST 打在半开连接上会无限阻塞且不抛异常，只能靠心跳缺席检出
# 阈值必须覆盖「一整轮跑到 EVENT_ROUND_TIMEOUT + 一个 sleep 周期」，否则正常的
# 慢轮（分页多 / apiserver 慢但没到 deadline）会被 watchdog 当卡死杀掉。
_EVENT_IDLE_MAX           = EVENT_ROUND_TIMEOUT + 2 * EVENT_SYNC_INTERVAL + 120
_event_heartbeat          = time.monotonic()


def _load_uids_from_db():
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT env_id, status FROM pod_history WHERE cluster = %s", (CLUSTER_ID,))
            rows = cur.fetchall()
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)
    with _uid_lock:
        for uid, status in rows:
            if uid:
                if status in ("released", "rejected", "expired"):
                    _terminal_uids.add(uid)
                elif status == "active":
                    # Only truly-running pods go into _running_uids.
                    # provisioning (Pending) pods are intentionally excluded so
                    # the watch MODIFIED→Running event can re-record them with
                    # the correct start_time as created_at.
                    _running_uids.add(uid)
    log.info(f"从数据库加载 {len(_terminal_uids)} 条终态 UID, {len(_running_uids)} 条运行中 UID")


def _is_running(uid: str) -> bool:
    with _uid_lock:
        return uid in _running_uids


def _is_terminal(uid: str) -> bool:
    with _uid_lock:
        return uid in _terminal_uids


def _mark_running(uid: str):
    with _uid_lock:
        _running_uids.add(uid)


def _mark_terminal(uid: str):
    with _uid_lock:
        _running_uids.discard(uid)
        _terminal_uids.add(uid)


# ──────────────────────────────────────────────────────────
# 写入缓冲 + 定时刷盘
# ──────────────────────────────────────────────────────────
_pending_records: dict[str, dict] = {}
_pending_lock = threading.Lock()


def _buffer_record(record: dict):
    uid = record.get("env_id", "")
    if not uid:
        return
    with _pending_lock:
        _pending_records[uid] = record


def _flush_buffer():
    with _pending_lock:
        if not _pending_records:
            return
        records = list(_pending_records.values())
        # Bug 1 fix: do NOT clear here; clear only after successful commit.

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(_UPSERT_SQL, [
                (
                    r.get("env_id", ""),
                    r.get("name", ""),
                    r.get("cluster", ""),
                    r.get("status", ""),
                    r.get("created_at", ""),
                    r.get("expires_at", ""),
                    r.get("ttl_seconds", 0),
                    r.get("duration", ""),
                    r.get("wait_duration", ""),
                    json.dumps(r.get("groups", {}), ensure_ascii=False),
                    json.dumps(r.get("extend_env_comments", {}), ensure_ascii=False),
                    json.dumps(r.get("resource_summary", {}), ensure_ascii=False),
                    r.get("node_ip", ""),
                    json.dumps(r.get("npu_list", []), ensure_ascii=False),
                    r.get("source", "unknown"),
                    r.get("_namespace", ""),
                    r.get("_node", ""),
                    r.get("_image", ""),
                    r.get("_exit_code"),
                    r.get("_worker_kind", ""),
                    r.get("_worker_tokens", ""),
                    r.get("_worker_run_id", ""),
                    r.get("_pod_created", ""),
                    now_utc().isoformat(),
                ) for r in records
            ])
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)
        # Clear only after successful commit so records survive DB exceptions.
        with _pending_lock:
            for r in records:
                uid = r.get("env_id", "")
                # Only remove if still the same record (not superseded by a newer event).
                if uid and _pending_records.get(uid) is r:
                    del _pending_records[uid]
    log.info(f"刷盘 {len(records)} 条记录")


def _flush_loop():
    while True:
        time.sleep(FLUSH_INTERVAL)
        try:
            _flush_buffer()
        except Exception as e:
            log.error(f"刷盘失败: {e}")


# ──────────────────────────────────────────────────────────
# Pod → 3.8.1 格式记录提取
# ──────────────────────────────────────────────────────────

def _get_exit_code(status) -> int | None:
    for cs in (status.container_statuses or []):
        if cs.state and cs.state.terminated:
            return cs.state.terminated.exit_code
    return None


_NPU_RE = re.compile(r'ascend|npu|gpu', re.IGNORECASE)

_OCTOPUS_ANNOTATION_MAP = {
    "octopus.io/pc-repository":       "repository",
    "octopus.io/pc-repository-owner": "organization",
    "octopus.io/pc-repository-url":   "repository_url",
    "octopus.io/pc-workflow-ref":     "workflow_ref",
    "octopus.io/pc-pipeline-id":      "pipeline_id",
    "octopus.io/pc-pipeline-run-id":  "pipeline_run_id",
    "octopus.io/job-name":            "job_display_name",
    "octopus.io/job-external-id":     "job_external_id",
    "octopus.io/project-id":          "project_id",
    "octopus.io/pc-pr-number":        "pr_number",
    "octopus.io/pc-pr-head-sha":      "pr_head_sha",
    # 作业 pod 也带（karc 平台侧打的档位标记）；runner pod 侧见 source=atomgit-runner
    "octopus.io/runner-set-name":     "runner_set_name",
}

# Buildkite（agent-stack-k8s）CI pod 的构建元数据：直接从 Pod annotation/label 读，无需额外 K8s API
_BUILDKITE_ANNOTATION_MAP = {
    "buildkite.com/pipeline-slug": "pipeline_slug",
    "buildkite.com/build-url":     "build_url",
    "buildkite.com/build-branch":  "build_branch",
    # build-repo 是完整 git URL（如 https://github.com/vllm-project/vllm-omni.git），
    # 与 atomgit 的 repository_url 语义一致；不派生 owner/repo 短形式（SSH / GitLab 子组等无法 100% 可靠解析）
    "buildkite.com/build-repo":    "repository_url",
    "buildkite.com/job-url":       "job_url",
    "buildkite.com/job-priority":  "job_priority",
}
_BUILDKITE_LABEL_MAP = {
    "buildkite.com/job-uuid":           "job_uuid",
    "buildkite.com/controller-id":      "controller_id",
    "tag.buildkite.com/queue":          "queue",
    "tag.buildkite.com/resource_class": "resource_class",
}


def _parse_npu(reqs):
    for key, val in (reqs or {}).items():
        if _NPU_RE.search(key):
            try:
                count = int(str(val))
            except (ValueError, TypeError):
                count = 1 if val else 0
            model = key.split("/")[-1]
            res_type = "gpu" if "gpu" in key.lower() and "ascend" not in key.lower() else "npu"
            return count, model, res_type
    return 0, "", "container"


def _parse_npu_list(annotations: dict) -> list:
    """从 huawei.com/AscendReal 注解提取 NPU 卡号列表，如 'Ascend910-0 Ascend910-1' → ['0', '1']"""
    val = (annotations or {}).get("huawei.com/AscendReal", "")
    if not val:
        return []
    ids = []
    for part in re.split(r'[,\s]+', val.strip()):
        m = re.search(r'(\d+)$', part)
        if m:
            ids.append(m.group(1))
    return ids


# ──────────────────────────────────────────────────────────
# 多机 CI worker pod 识别（LWS / Volcano Job 等）
# ──────────────────────────────────────────────────────────
# 这些 pod 由 K8s 控制器（LeaderWorkerSet / Volcano 等）创建，K8s 不保存
# 发起创建它们的 CI job pod 身份。_worker_tokens 列存储：
#   - LWS pod（vllm-ascend）：BENCHMARK_JOB_NAME 原始值，用于精确匹配
#   - Volcano pod（sglang 等）：name/command/env token 集合，用于 token 匹配 fallback
# 由 _sync_worker_pods 事后与 DB 中 job pod 的 job_display_name 关联。

_WORKER_TOKEN_MIN_LEN = 4
_WORKER_TOKEN_CAP     = 4000

_WORKER_STOPWORDS = {
    "true", "false", "none", "null", "default", "scheduler", "kubernetes",
    "container", "containers", "value", "valuefrom", "fieldref", "metadata",
    "path", "config", "test", "tests", "main", "nightly", "multi", "node",
    "project", "image", "always", "running", "pending", "succeeded", "failed",
    "unknown", "please", "http", "https", "github", "gitcode", "com", "cn",
    "swr", "base", "dockerhub", "local", "root", "cache", "data", "workspace",
    "driver", "tools", "ascend", "sglang", "vllm", "aten", "cann", "yaml",
    "runner", "build", "ubuntu", "python", "latest", "linux", "aarch64",
    "amd64", "arm64", "x86", "docker", "mirror", "tuna", "tsinghua", "edu",
}

_TOKEN_RE = re.compile(r'[a-z0-9]+')


def _tokenize(text: str) -> set:
    """归一化文本为去重 token 集合（小写、去通用词、去纯数字/过短）。"""
    if not text:
        return set()
    toks = set()
    for t in _TOKEN_RE.findall(text.lower()):
        if len(t) < _WORKER_TOKEN_MIN_LEN or t.isdigit():
            continue
        if t in _WORKER_STOPWORDS:
            continue
        toks.add(t)
    return toks


def _worker_kind(pod) -> str:
    """判断 pod 是否为多机 CI worker pod：lws / volcano。"""
    labels = pod.metadata.labels or {}
    if labels.get("leaderworkerset.sigs.k8s.io/name"):
        return "lws"
    for ref in (pod.metadata.owner_references or []):
        if (ref.api_version or "").startswith("batch.volcano.sh"):
            return "volcano"
    return ""


def _worker_bench_key(pod) -> str:
    """从 pod env 读取 BENCHMARK_JOB_NAME 原始值（vllm-ascend LWS 专用）。

    存储原始值而非 strip 分支前缀，匹配时用 endswith 兼容任意分支名。
    分支名含 / 时 CI 脚本会 tr '/' '-'，本身也可能含 -，故不能用 split('-',1)。
    例：v0.11.0-dev-QWEN3_235B_PD → 原始值，匹配时 endswith('-QWEN3_235B_PD')。
    """
    for c in (pod.spec.containers or []):
        for e in (c.env or []):
            if e.name == "BENCHMARK_JOB_NAME" and e.value:
                return e.value.strip()
    return ""


def _worker_tokens_from_pod(pod) -> str:
    """收集 worker pod 的 token（name/command/env），用于 token fallback 匹配。

    适用于没有 BENCHMARK_JOB_NAME 的场景（如 sglang Volcano pod）。
    env 里过长的值（JSON、设备配置等）不参与，避免噪声。
    """
    parts = [pod.metadata.name or ""]
    spec = pod.spec
    for c in (spec.containers or []):
        if c.command:
            parts.extend(c.command)
        if c.args:
            parts.extend(c.args)
        for e in (c.env or []):
            v = e.value
            if v and len(v) <= 200 and not v.startswith(("{", "[")):
                parts.append(v)
    return " ".join(sorted(_tokenize(" ".join(parts))))[:_WORKER_TOKEN_CAP]


def _extract_record(pod) -> dict | None:
    meta   = pod.metadata
    spec   = pod.spec
    status = pod.status

    phase = (status.phase or "Unknown") if status else "Unknown"
    if phase not in PHASE_TO_STATUS:
        return None

    env_status  = PHASE_TO_STATUS[phase]
    is_terminal = phase in TERMINAL_PHASES

    creation_ts = meta.creation_timestamp
    start_time  = status.start_time if status else None
    end_time    = None

    if is_terminal:
        for cs in (status.container_statuses or []):
            if cs.state and cs.state.terminated and cs.state.terminated.finished_at:
                end_time = cs.state.terminated.finished_at
                break

    created_at = start_time  # None for Pending pods; creation_ts is NOT used as fallback
    expires_at = (end_time or now_utc()) if is_terminal else None

    ttl_seconds = 0
    if is_terminal and start_time and end_time:
        ttl_seconds = max(0, int((end_time - start_time).total_seconds()))

    wait_duration = ""
    if creation_ts and start_time:
        wait_sec = int((start_time - creation_ts).total_seconds())
        wait_duration = format_duration(wait_sec) if wait_sec > 0 else "0s"

    if is_terminal:
        if ttl_seconds:
            duration = format_duration(ttl_seconds)
        elif start_time and end_time:
            duration = format_duration(max(0, int((end_time - start_time).total_seconds())))
        elif creation_ts and end_time:
            duration = format_duration(max(0, int((end_time - creation_ts).total_seconds())))
        else:
            duration = ""
    else:
        duration = ""

    devices = []
    for c in (spec.containers or []):
        res = c.resources
        cpu = mem = ""
        reqs = (res.requests if res else None) or (res.limits if res else None)
        if reqs:
            cpu = reqs.get("cpu", "")
            mem = reqs.get("memory", "")
        npu, device_model, res_type = _parse_npu(reqs)
        pool_label = (spec.node_selector or {}).get("pool", "")
        devices.append({
            "cpu": cpu, "memory": mem, "npu": npu,
            "pool": pool_label, "res_type": res_type,
            "device_model": device_model, "group": meta.namespace,
        })

    resource_summary = {"total_devices": len(devices), "devices": devices} if devices else {}
    groups = {meta.namespace: {"device_count": len(devices)}}

    annotations = meta.annotations or {}
    labels = meta.labels or {}

    # 判断 source，按可靠的 label/annotation，不依赖名字
    if annotations.get("octopus.io/job-run-id"):
        source = "atomgit-action"
    elif (annotations.get("octopus.io/runner-set-name")
          or labels.get("octopus.io/runner-set-name")):
        # karc 平台侧的 runner pod（名字形如 runnerset-<hash>，无 job-run-id）：
        # 之前落 unknown，档位信息丢失。识别出来单列 source，按 runner-set 统计
        source = "atomgit-runner"
    elif labels.get("actions-ephemeral-runner") == "True" or labels.get("runner-pod"):
        source = "github-action"
    elif labels.get("buildkite.com/job-uuid") or annotations.get("buildkite.com/pipeline-slug"):
        source = "buildkite"
    else:
        source = "unknown"

    # Octopus/AtomGit CI pod 直接从 annotation 读 extend_env_comments
    # ARC workflow pod 由 _sync_ephemeral_runners 异步填充，_extract_record 时先置空
    if source in ("atomgit-action", "atomgit-runner"):
        extend_env_comments = {
            v: annotations[k]
            for k, v in _OCTOPUS_ANNOTATION_MAP.items()
            if annotations.get(k)
        }
        if source == "atomgit-runner":
            # runner-set-name 只在 label 上时（annotation 缺失）兜底
            rsn = (labels.get("octopus.io/runner-set-name")
                   or annotations.get("octopus.io/runner-set-name") or "")
            if rsn and not extend_env_comments.get("runner_set_name"):
                extend_env_comments["runner_set_name"] = rsn
            log.info(f"  AtomGit runner pod {meta.name}: set={extend_env_comments.get('runner_set_name', '')}")
        else:
            log.info(f"  AtomGit CI pod {meta.name}: job={extend_env_comments.get('job_display_name', '')}")
    elif source == "buildkite":
        # Buildkite CI pod 直接从 annotation/label 读构建元数据
        extend_env_comments = {
            v: annotations[k]
            for k, v in _BUILDKITE_ANNOTATION_MAP.items()
            if annotations.get(k)
        }
        for k, v in _BUILDKITE_LABEL_MAP.items():
            if labels.get(k):
                extend_env_comments[v] = labels[k]
        # build_number 无独立字段，从 build-url 的 /builds/<n> 解析
        burl = annotations.get("buildkite.com/build-url", "")
        if "/builds/" in burl:
            extend_env_comments["build_number"] = burl.rsplit("/builds/", 1)[1].split("/")[0].split("?")[0]
        log.info(f"  Buildkite pod {meta.name}: pipeline={extend_env_comments.get('pipeline_slug', '')} build={extend_env_comments.get('build_number', '')}")
    else:
        extend_env_comments = {}
        if meta.name.endswith("-workflow") and _k8s_custom:
            runner_name = meta.name[: -len("-workflow")]
            try:
                runner = _k8s_custom.get_namespaced_custom_object(
                    group="actions.github.com",
                    version="v1alpha1",
                    namespace=meta.namespace,
                    plural="ephemeralrunners",
                    name=runner_name,
                    _request_timeout=15,
                )
                rs = runner.get("status", {})
                rl = runner.get("metadata", {}).get("labels", {})
                extend_env_comments = {
                    "workflow_ref": rs.get("jobWorkflowRef", ""),
                    "workflow_run_id": str(rs.get("workflowRunId", "")) if rs.get("workflowRunId") else "",
                    "job_display_name": rs.get("jobDisplayName", ""),
                    "job_id": rs.get("jobId", ""),
                    "job_repository": rs.get("jobRepositoryName", ""),
                    "runner_id": str(rs.get("runnerId", "")) if rs.get("runnerId") else "",
                    "organization": rl.get("actions.github.com/organization", ""),
                    "repository": rl.get("actions.github.com/repository", ""),
                }
                extend_env_comments = {k: v for k, v in extend_env_comments.items() if v}
                if extend_env_comments:
                    log.info(f"  EphemeralRunner {runner_name}: job={extend_env_comments.get('job_display_name', '')}")
            except Exception as e:
                if getattr(e, "status", None) == 404:
                    # ER 已删除：pod 终态事件晚于 CR 删除是常态，不是故障
                    log.debug(f"获取 EphemeralRunner {runner_name} 失败（已删除）: {e}")
                else:
                    # 超时/网络类失败（如 _request_timeout=15 触发）：静默 debug 会
                    # 让 extend_env_comments 缺字段无迹可寻，至少 warning 可见
                    log.warning(f"获取 EphemeralRunner {runner_name} 失败: {e}")

    worker_kind = _worker_kind(pod)
    if worker_kind == "lws":
        worker_tokens = _worker_bench_key(pod) or _worker_tokens_from_pod(pod)
    elif worker_kind:
        worker_tokens = _worker_tokens_from_pod(pod)
    else:
        worker_tokens = ""
    # worker pod 上的 run-id label（sglang 多机 CI 会注入 = github.run_id），
    # 可直接与 job pod 的 extend_env_comments.workflow_run_id 精确关联
    worker_run_id = ((meta.labels or {}).get("run-id") or "").strip() if worker_kind else ""

    return {
        "env_id":              meta.uid,
        "name":                meta.name,
        "cluster":             CLUSTER_ID,
        "status":              env_status,
        "created_at":          created_at.isoformat() if created_at else "",
        "expires_at":          expires_at.isoformat() if expires_at else "",
        "ttl_seconds":         ttl_seconds,
        "duration":            duration,
        "wait_duration":       wait_duration,
        "groups":              groups,
        "extend_env_comments": extend_env_comments,
        "resource_summary":    resource_summary,
        "node_ip":             (status.host_ip or "") if status else "",
        "npu_list":            _parse_npu_list(annotations),
        "source":              source,
        "_namespace":          meta.namespace,
        "_node":               (spec.node_name or ""),
        "_image":              (spec.containers[0].image if spec.containers else ""),
        "_exit_code":          _get_exit_code(status) if is_terminal else None,
        "_worker_kind":        worker_kind,
        "_worker_tokens":      worker_tokens,
        "_worker_run_id":      worker_run_id,
        "_pod_created":        creation_ts.isoformat() if creation_ts else "",
    }


# ──────────────────────────────────────────────────────────
# 后台线程 1：Watch Pod 事件（collector / standalone 模式）
# ──────────────────────────────────────────────────────────

def _watch_loop():
    global _watcher_heartbeat, _last_resource_version
    log.info(f"Pod watcher 启动，监听集群 [{CLUSTER_ID or 'local'}] 所有 namespace …")
    retry_delay = 5
    while True:
        # 无断点时才对账：进程重启、410 Gone 后 resourceVersion 为空，
        # 说明有事件遗漏；有断点时 K8s 会通过 resourceVersion 回放所有漏采事件。
        if not _last_resource_version:
            _reconcile()
        try:
            w = k8s_watch.Watch()
            kwargs = {"timeout_seconds": 300}
            if _last_resource_version:
                kwargs["resource_version"] = _last_resource_version
                log.info(f"Pod watcher 断点续传，resourceVersion={_last_resource_version} …")
            else:
                log.info("Pod watcher 全量连接，开始监听事件 …")
            # 心跳仅在成功建立连接后刷新，确保连接失败时 watchdog 能触发
            _watcher_heartbeat = time.monotonic()
            for event in w.stream(
                _k8s_core.list_pod_for_all_namespaces,
                **kwargs,
            ):
                _watcher_heartbeat = time.monotonic()
                # 持续更新 resourceVersion，断线后可从断点续传
                rv = event["object"].metadata.resource_version
                if rv:
                    _last_resource_version = rv
                etype = event["type"]
                pod   = event["object"]
                ns    = pod.metadata.namespace
                uid   = pod.metadata.uid
                phase = (pod.status.phase or "Unknown") if pod.status else "Unknown"

                if ns in SKIP_NS:
                    continue

                # 白名单 Pod 首次出现时归档一份脱敏 spec 快照（同 Pod Event 白名单）
                _maybe_save_pod_spec(pod)

                if phase in TERMINAL_PHASES:
                    if _is_terminal(uid):
                        continue
                    record = _extract_record(pod)
                    if record:
                        log.info(
                            f"[{record['status']}] {ns}/{record['name']} "
                            f"时长={record['duration']} 节点={record['_node']}"
                        )
                        _buffer_record(record)
                        _mark_terminal(uid)

                elif phase in RUNNING_PHASES:
                    if etype == "DELETED":
                        if not _is_terminal(uid):
                            record = _extract_record(pod)
                            if record:
                                now = now_utc()
                                record["status"]     = "expired"
                                record["expires_at"] = now.isoformat()
                                created_dt = parse_iso(record.get("created_at", ""))
                                if created_dt:
                                    elapsed = max(0, int((now - created_dt).total_seconds()))
                                    record["ttl_seconds"] = elapsed
                                    record["duration"]    = format_duration(elapsed)
                                _buffer_record(record)
                                _mark_terminal(uid)
                    elif _is_running(uid):
                        new_status = PHASE_TO_STATUS.get(phase)
                        if new_status:
                            conn = _get_conn()
                            try:
                                with conn.cursor() as cur:
                                    cur.execute(
                                        "SELECT status FROM pod_history WHERE env_id = %s",
                                        (uid,),
                                    )
                                    row = cur.fetchone()
                                if row and row[0] != new_status:
                                    with conn.cursor() as cur:
                                        cur.execute(
                                            "UPDATE pod_history SET status = %s WHERE env_id = %s",
                                            (new_status, uid),
                                        )
                                    conn.commit()
                                    log.info(f"[{new_status}] {ns}/{pod.metadata.name} 状态更新（原 {row[0]}）")
                                else:
                                    conn.commit()
                            except Exception as _db_err:
                                # Bug 2 fix: DB error in status update must not restart the
                                # entire watch stream; log and continue to the next event.
                                _put_conn(conn, error=True)
                                log.warning(f"状态更新失败 {uid}: {_db_err}")
                            else:
                                _put_conn(conn)
                    else:
                        # Bug 3 fix: skip pods already in terminal state to avoid
                        # re-writing "active"/"provisioning" on watcher reconnect replay.
                        if _is_terminal(uid):
                            continue
                        record = _extract_record(pod)
                        if record:
                            _buffer_record(record)
                            # Only mark_running for truly Running pods; Pending pods
                            # must not be marked so the next MODIFIED→Running event
                            # re-enters this branch and updates created_at to start_time.
                            if phase == "Running":
                                _mark_running(uid)

            # stream 正常超时结束，立即重连（无需等待）
            log.info("Pod watcher 流超时，重新连接 …")
            retry_delay = 5

        except Exception as e:
            # resourceVersion 过期（410 Gone）：丢弃断点，下次全量重连
            if "410" in str(e) or "Gone" in str(e) or "too old" in str(e).lower():
                log.warning(f"Pod watcher resourceVersion 已过期，将全量重连: {e}")
                _last_resource_version = None
            else:
                log.error(f"Pod watcher 异常 (将在 {retry_delay}s 后重连): {e}")
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, 60)
            # 注意：此处不刷新心跳，连接持续失败时 watchdog 将在 400s 后触发重启


def _watchdog_check(now: float) -> tuple | None:
    """心跳巡检（纯函数，可单测）：返回 (线程名, 无活动秒数)，全部健康返回 None。

    ER_CROSS_ENRICH_ONLY（karmada-cp）没有 watcher / capacity 线程，两者心跳
    永不刷新——直接查会在阈值后 100% 误杀；CP 分支只挂 event 线程。
    """
    if ER_CROSS_ENRICH_ONLY:
        evt_idle = now - _event_heartbeat
        if evt_idle > _EVENT_IDLE_MAX:
            return "event", evt_idle
        return None
    idle = now - _watcher_heartbeat
    if idle > _WATCHER_IDLE_MAX:
        return "watcher", idle
    cap_idle = now - _capacity_heartbeat
    if cap_idle > _CAPACITY_IDLE_MAX:
        return "capacity", cap_idle
    evt_idle = now - _event_heartbeat
    if evt_idle > _EVENT_IDLE_MAX:
        return "event", evt_idle
    return None


def _watcher_watchdog():
    """监控 watcher / 容量线程心跳，超时则重启进程（由 K8s 自动拉起）。

    容量线程的挂死形态是"无异常抛出"（issue #65：LIST 打在半开连接上
    永不返回），try/except 接不住，只能靠心跳缺席检出。
    """
    while True:
        time.sleep(60)
        stale = _watchdog_check(time.monotonic())
        if stale:
            name, idle = stale
            log.error(f"{name} 线程心跳超时 ({int(idle)}s 无活动)，重启进程 …")
            os._exit(1)


# ──────────────────────────────────────────────────────────
# 对账：清理 DB 中已消失 Pod 的僵尸 active 记录
# ──────────────────────────────────────────────────────────

def _reconcile():
    """对账 DB 与 K8s 实际状态：将 K8s 中已不存在的 active/provisioning 记录标为 expired。

    仅在 _last_resource_version 为空时调用（进程重启、410 Gone 后），有断点时由
    resourceVersion 回放保证事件完整性，无需额外对账。
    """
    if not CLUSTER_ID:
        return

    log.info(f"启动对账：检查集群 [{CLUSTER_ID}] 中僵尸 active 记录 …")

    # 1. 从 DB 拉出该集群所有 active/provisioning 记录
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT env_id, name, _namespace, created_at, _updated_at "
                "FROM pod_history "
                "WHERE cluster = %s AND status IN ('active', 'provisioning')",
                (CLUSTER_ID,),
            )
            db_records = cur.fetchall()
    except Exception as e:
        log.error(f"[对账] 查询 DB 失败: {e}")
        _put_conn(conn, error=True)
        return
    _put_conn(conn)

    if not db_records:
        return

    # 2. 获取 K8s 当前所有 Pod：live_uids 只含 Running/Pending（真正在跑的）；
    #    all_by_uid 含全部（包括 Succeeded/Failed 但尚未 GC 的），用于读取 finishedAt。
    try:
        pods = _k8s_core.list_pod_for_all_namespaces(_request_timeout=60)
        live_uids  = {p.metadata.uid for p in pods.items
                      if p.status and p.status.phase in RUNNING_PHASES}
        all_by_uid = {p.metadata.uid: p for p in pods.items}
    except Exception as e:
        log.error(f"[对账] 获取 K8s pod 列表失败，跳过: {e}")
        return

    now = now_utc()
    _max_downtime = timedelta(seconds=_WATCHER_IDLE_MAX + 120)
    updates   = []  # (expires_at, ttl_seconds, duration, now_iso, env_id)
    log_lines = []

    for env_id, name, namespace, created_at_str, updated_at_str in db_records:
        if env_id in live_uids:
            continue  # pod 仍在运行，无需处理

        # 从已拉取的列表中查找终止时间，不额外发起 API 请求
        finished_at = None
        existing_pod = all_by_uid.get(env_id)
        if existing_pod and existing_pod.status:
            for cs in (existing_pod.status.container_statuses or []):
                if cs.state and cs.state.terminated and cs.state.terminated.finished_at:
                    ft = cs.state.terminated.finished_at
                    finished_at = ft if ft.tzinfo else ft.replace(tzinfo=timezone.utc)
                    break

        # expires_at：真实终止时间，或 max(_updated_at, now - watchdog窗口) 兜底。
        if finished_at:
            expires_at = finished_at
        else:
            try:
                updated_at = parse_iso(str(updated_at_str))
                expires_at = max(updated_at, now - _max_downtime) if updated_at else now - _max_downtime
            except Exception:
                expires_at = now - _max_downtime

        ttl_seconds = 0
        duration = ""
        if created_at_str:
            created_dt = parse_iso(str(created_at_str))
            if created_dt:
                ttl_seconds = max(0, int((expires_at - created_dt).total_seconds()))
                duration = format_duration(ttl_seconds)

        updates.append((expires_at.isoformat(), ttl_seconds, duration, now.isoformat(), env_id))
        _mark_terminal(env_id)
        source = "K8s finishedAt" if finished_at else "max(_updated_at, now-watchdog窗口)"
        log_lines.append(
            f"[对账] {namespace}/{name} → expired "
            f"(expires_at={expires_at.isoformat()[:19]}, 来源={source})"
        )

    expired_count = len(updates)
    if updates:
        conn = _get_conn()
        try:
            with conn.cursor() as cur:
                cur.executemany(
                    "UPDATE pod_history "
                    "SET status='expired', expires_at=%s, ttl_seconds=%s, duration=%s, _updated_at=%s "
                    "WHERE env_id=%s",
                    updates,
                )
            conn.commit()
            for line in log_lines:
                log.info(line)
        except Exception as e:
            log.warning(f"[对账] 批量更新失败: {e}")
            try:
                conn.rollback()
            except Exception:
                pass
        finally:
            _put_conn(conn)

    if expired_count:
        log.info(f"[对账] 完成：{expired_count}/{len(db_records)} 条记录标记为 expired")


# ──────────────────────────────────────────────────────────
# 启动时全量扫描运行中 Pod（collector / standalone 模式）
# ──────────────────────────────────────────────────────────

def _initial_scan():
    global _watcher_heartbeat
    log.info(f"初始扫描集群 [{CLUSTER_ID or 'local'}] 运行中 Pod …")
    try:
        pods = _k8s_core.list_pod_for_all_namespaces(_request_timeout=60)
        count = 0
        spec_batch = []

        def flush_spec_batch():
            if not spec_batch:
                return
            recs = list(spec_batch)
            spec_batch.clear()
            try:
                _insert_pod_specs(recs)
            except Exception as e:
                log.warning(f"初始扫描保存 Pod spec 快照失败（{len(recs)} 条）: {e}")
                return
            now = time.time()
            for r in recs:
                _pod_spec_seen[r["env_id"]] = now
            _maybe_prune_pod_spec_seen(now)

        cutoff_iso = _history_cutoff().isoformat()
        for pod in pods.items:
            # 初始扫描可能较慢；刷新心跳避免 watchdog 误杀
            _watcher_heartbeat = time.monotonic()
            if pod.metadata.namespace in SKIP_NS:
                continue
            # 启动时已存在的白名单 Pod（含 Pending）先归档首次 spec 快照；
            # 早于保留期 cutoff 的 Pod 不归档（否则入库即被清理，重启反复重写）
            ts = pod.metadata.creation_timestamp
            if isinstance(ts, datetime):
                ts = (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc))
                created = ts.astimezone(timezone.utc).isoformat()
            else:
                created = _event_ts(ts)
            if not created or created >= cutoff_iso:
                try:
                    rec = _pod_spec_record_from_pod(pod)
                except Exception as e:
                    log.warning(f"初始扫描构造 Pod spec 快照失败: {e}")
                    rec = None
                if rec:
                    spec_batch.append(rec)
                    if len(spec_batch) >= 200:
                        flush_spec_batch()
            phase = (pod.status.phase or "Unknown") if pod.status else "Unknown"
            if phase not in RUNNING_PHASES:
                continue
            # 多机 worker pod 即使已在运行集合中，也重新提取一次：部署新版本后
            # 为存量运行中的 worker 回填 _worker_kind/_worker_tokens/_worker_run_id，
            # 让它们也能被 _sync_worker_pods 关联（upsert 会保留已有 comments/source）。
            is_worker = _worker_kind(pod) != ""
            if not is_worker and (_is_running(pod.metadata.uid) or _is_terminal(pod.metadata.uid)):
                continue
            record = _extract_record(pod)
            if record:
                _buffer_record(record)
                # Only mark_running for truly Running pods; Pending pods must NOT be
                # marked here so the MODIFIED→Running event can re-record them with
                # the correct start_time (created_at).
                if phase == "Running":
                    _mark_running(pod.metadata.uid)
                count += 1
        flush_spec_batch()
        log.info(f"初始扫描完成，缓冲 {count} 条运行中记录")
    except Exception as e:
        log.error(f"初始扫描失败: {e}")


# ──────────────────────────────────────────────────────────
# 后台线程 2：每天清理过期历史
# ──────────────────────────────────────────────────────────

def _cleanup_old_history():
    cutoff = _history_cutoff()
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM pod_history WHERE created_at < %s",
                (cutoff.isoformat(),),
            )
            deleted = cur.rowcount
            cur.execute(
                "DELETE FROM cluster_card_snapshot WHERE snapshot_time < %s",
                (cutoff.isoformat(),),
            )
            deleted_cap = cur.rowcount
            cur.execute(
                "DELETE FROM binding_history WHERE created_at < %s",
                (cutoff.isoformat(),),
            )
            deleted_bind = cur.rowcount
            cur.execute(
                "DELETE FROM pod_spec_snapshot WHERE created_at < %s",
                (cutoff.isoformat(),),
            )
            deleted_spec = cur.rowcount
        conn.commit()
        if deleted or deleted_cap or deleted_bind or deleted_spec:
            log.info(
                f"清理历史: pod_history {deleted} 条, "
                f"cluster_card_snapshot {deleted_cap} 条, "
                f"binding_history {deleted_bind} 条, "
                f"pod_spec_snapshot {deleted_spec} 条（{cutoff.isoformat()} 之前）"
            )
    except Exception as e:
        log.error(f"清理历史失败: {e}")
        _put_conn(conn, error=True)
        return
    _put_conn(conn)

def _cleanup_old_events(cutoff_iso: str) -> int:
    """分批删除过期 Event：百万行级的表不能一条 DELETE 全扫（长事务 + bloat 尖峰）。

    每批 10,000 行独立 commit，循环到不足一批为止；返回总删除行数。
    """
    total = 0
    conn = _get_conn()
    try:
        while True:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM event_history WHERE ctid IN "
                    "(SELECT ctid FROM event_history WHERE last_seen < %s LIMIT 10000)",
                    (cutoff_iso,),
                )
                deleted = cur.rowcount
            conn.commit()
            total += deleted
            if deleted < 10000:
                break
    except Exception:
        _put_conn(conn, error=True)
        raise
    _put_conn(conn)
    return total


def _cleanup_loop():
    while True:
        # 启动后立即跑一次：旧实现首轮 sleep(86400)，deploy 滚动更新频繁时
        # Pod 活不到 24h，等于清理永远不执行（表只增不减）。
        # 清理是全局 DELETE（不按 cluster 过滤），多副本里只允许一个执行：
        # 用 session 级 advisory lock 抢占，拿不到就跳过本轮。
        # 锁必须挂在**独立连接**上：池化连接会被复用，一旦解锁失败（或异常
        # 路径吞掉），该会话会永久持锁，其它进程再也清不了（rollback 不解锁）。
        # 用非池化连接 + finally close：连接关闭即释放所有 session 锁。
        # connect 在 try 内：DB 瞬断（发布窗口 / PG 重启）时线程必须活着
        # 等下一轮，否则三个历史表从此不再清理（表只增不减）。
        conn = None
        got = False
        try:
            conn = psycopg2.connect(DATABASE_URL)
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (_CLEANUP_LOCK_KEY,))
                got = bool(cur.fetchone()[0])
            conn.commit()
            if got:
                log.info("开始清理过期历史 …")
                _cleanup_old_history()
                cutoff = (now_utc() - timedelta(days=EVENT_RETENTION_DAYS)).isoformat()
                deleted = _cleanup_old_events(cutoff)
                if deleted:
                    log.info(f"清理 event_history: {deleted} 条（{cutoff} 之前）")
            else:
                log.info("其它进程正在清理历史，本轮跳过")
        except Exception as e:
            log.error(f"清理历史时出错（下轮重试）: {e}")
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
        finally:
            if got and conn is not None:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SELECT pg_advisory_unlock(%s)", (_CLEANUP_LOCK_KEY,))
                    conn.commit()
                except Exception as e:
                    log.warning(f"释放清理锁失败（连接即将关闭，锁随会话释放）: {e}")
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        time.sleep(6 * 3600)


def _list_items_raw(api_call, timeout=60, **kwargs) -> list:
    """以原始 JSON 取列表，跳过 kubernetes 客户端逐对象反序列化。

    后者对上千对象的列表极慢（实测 741 个 Pod、8MB：默认反序列化 30s，
    原始 JSON 仅 ~10s），且纯 CPU 占用 GIL，会拖慢同进程 watcher/flush。

    timeout：客户端超时秒数，**必须传 int**——kubernetes==31.0.0 的
    rest.py isinstance 检查只认 int，float 会被静默忽略（超时不生效；
    新版 SDK 已认 float）。无超时的 LIST 打在半开连接上会永久挂死线程
    （issue #65：hk-001 容量线程卡死 18h）。urllib3.Timeout(total)
    覆盖连接与读取两个阶段：等不到响应头、或 body 读停滞（单次 recv
    无数据）超阈值都会抛异常，交给上层 except 走重试。
    """
    resp = api_call(_preload_content=False, _request_timeout=int(timeout), **kwargs)
    return json.loads(resp.read()).get("items", []) or []


def _node_internal_ip(node: dict) -> str:
    """从原始节点 dict 取 InternalIP；无则回退到节点名。"""
    for addr in (((node.get("status") or {}).get("addresses")) or []):
        if addr.get("type") == "InternalIP" and addr.get("address"):
            return addr["address"]
    return (node.get("metadata") or {}).get("name", "")


def _capacity_snapshot_time(now: datetime) -> str:
    """对齐到整 _CAPACITY_BUCKET 秒的 UTC ISO 时间。"""
    epoch = int(now.timestamp())
    aligned = epoch - (epoch % _CAPACITY_BUCKET)
    return datetime.fromtimestamp(aligned, tz=timezone.utc).isoformat()


def _write_capacity(snapshot_iso: str, total: int, used: int, node_count: int,
                    nodes: list, status: str, error: str):
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(_CAPACITY_UPSERT_SQL, (
                CLUSTER_ID, snapshot_iso, total, used, node_count,
                json.dumps(nodes, ensure_ascii=False), status, error,
                now_utc().isoformat(),
            ))
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)


def _used_cards_by_node(pod_items: list) -> dict:
    """按 (node_name, resource_key) 汇总未终止 Pod 申请的加速卡数。

    以容器 resources.requests 为准（与设备插件 counting 一致），只统计已绑定节点
    (spec.nodeName 非空) 且未进入 Succeeded/Failed 的 Pod；包含所有 namespace。
    入参为原始 Pod dict 列表（见 _list_items_raw）。
    """
    used = {}
    for p in pod_items:
        spec = p.get("spec") or {}
        node_name = spec.get("nodeName")
        if not node_name:
            continue
        phase = ((p.get("status") or {}).get("phase")) or ""
        if phase in ("Succeeded", "Failed"):
            continue
        for c in (spec.get("containers") or []):
            reqs = ((c.get("resources") or {}).get("requests")) or {}
            for key, val in reqs.items():
                if not _NPU_RE.search(key):
                    continue
                try:
                    n = int(str(val))
                except (ValueError, TypeError):
                    continue
                if n <= 0:
                    continue
                k = (node_name, key)
                used[k] = used.get(k, 0) + n
    return used


def _collect_capacity():
    """采集本集群所有节点的加速卡 allocatable 与已用数，写一条快照。

    记录粒度：一个集群每个 _CAPACITY_BUCKET 秒一条，nodes 内为逐节点明细。
    采集失败（含 Pod 列表失败，会导致 used 不准）也会写一条 status='failed'
    的记录（如实记录，不伪造成 0）。
    """
    snapshot_iso = _capacity_snapshot_time(now_utc())
    try:
        node_items = _list_items_raw(_k8s_core.list_node)
        pod_items  = _list_items_raw(_k8s_core.list_pod_for_all_namespaces)
        used_map = _used_cards_by_node(pod_items)
        entries = []
        for n in node_items:
            meta = n.get("metadata") or {}
            labels = meta.get("labels") or {}
            # 跳过 Liqo 等虚拟节点（如 hk-001 里的 gy001/sz-lab/wlcb001），
            # 虚拟节点的卡数不计入统计。
            if labels.get("liqo.io/type") == "virtual-node":
                continue
            service_type = labels.get("servertype", "")
            node_name = meta.get("name", "")
            node_ip = _node_internal_ip(n)
            for key, val in (((n.get("status") or {}).get("allocatable")) or {}).items():
                if not _NPU_RE.search(key):
                    continue
                try:
                    cards = int(str(val))
                except (ValueError, TypeError):
                    continue
                if cards <= 0:
                    continue
                entries.append({
                    "node_ip":       node_ip,
                    "resource_name": key,
                    "service_type":  service_type,
                    "cards":         cards,
                    "used":          used_map.get((node_name, key), 0),
                })
        entries.sort(key=lambda e: (e["node_ip"], e["resource_name"]))
        total = sum(e["cards"] for e in entries)
        used_cards = sum(e["used"] for e in entries)
        node_count = len({e["node_ip"] for e in entries})
        _write_capacity(snapshot_iso, total, used_cards, node_count, entries, "ok", "")
        log.info(f"[容量] {CLUSTER_ID or 'local'}: {node_count} 个节点, "
                 f"总 {total} 卡, 已用 {used_cards} 卡")
    except Exception as e:
        _write_capacity(snapshot_iso, 0, 0, 0, [], "failed", str(e))
        log.error(f"[容量] {CLUSTER_ID or 'local'} 采集失败: {e}")


def _next_capacity_sleep(now: float) -> float:
    """距离下一个整 _CAPACITY_BUCKET 边界的秒数（至少 1s）。"""
    next_ts = (int(now // _CAPACITY_BUCKET) + 1) * _CAPACITY_BUCKET
    return max(1.0, next_ts - now)


def _capacity_loop():
    global _capacity_heartbeat
    while True:
        # 先睡到下一个整 bucket 边界再采集，保证 snapshot_time 与采集时刻一致，
        # 且从第一个桶起就连续：
        #  - 若采集后再 sleep(CAPACITY_INTERVAL)，采集耗时（list nodes+pods，实测
        #    数秒~数十秒）会叠加到周期上，相位逐轮漂移、周期性跳过整个 bucket；
        #  - 若启动后立即采集，首轮相位随机，会产生错标/跳桶（实测 hk-001 丢过桶）。
        time.sleep(_next_capacity_sleep(time.time()))
        # 心跳：采集前后各刷一次。若 _collect_capacity 挂死（issue #65），
        # 心跳停更，由 _watcher_watchdog 检出后重启进程兜底。
        _capacity_heartbeat = time.monotonic()
        try:
            _collect_capacity()
        except Exception as e:
            log.error(f"[容量] 循环异常: {e}")
        _capacity_heartbeat = time.monotonic()

# ──────────────────────────────────────────────────────────
# Pod Event 归档（周期全量 LIST + 白名单 + 增量 upsert）
# ──────────────────────────────────────────────────────────

def _compile_event_patterns(spec: str) -> list:
    """白名单正则：逗号分隔，非法正则启动即失败（静默漏采比启动失败更贵）。"""
    patterns = []
    for part in (p.strip() for p in (spec or "").split(",")):
        if not part:
            continue
        try:
            patterns.append(re.compile(part))
        except re.error as e:
            raise RuntimeError(f"EVENT_POD_NAME_PATTERNS 正则不合法 {part!r}: {e}")
    if not patterns:
        raise RuntimeError("EVENT_POD_NAME_PATTERNS 不能为空（至少一条正则）")
    return patterns

_EVENT_PATTERNS = _compile_event_patterns(EVENT_POD_NAME_PATTERNS)

# 已写入库的状态：event_key -> (count, last_seen)。只与「已写」比较，跳过的行
# 不推进，下一轮累计到阈值再写；commit 成功后才更新，写失败保持旧值重试。
_event_written: dict = {}

def _event_ts(value) -> str | None:
    """Event 时间戳 → UTC ISO（+00:00）；空值 / 零值 / 非法一律 None。

    K8s 老字段给 RFC3339 `Z`，新 clientset 的 eventTime 带微秒；`0001-01-01`
    零值必须丢弃，否则会产生永远命中任意窗口、cleanup 清不掉的行。
    """
    if not value or not isinstance(value, str):
        return None
    dt = parse_iso(value)
    if dt is None or dt.year < 1970:
        return None
    return dt.astimezone(timezone.utc).isoformat()

def _event_record(ev: dict, cluster: str) -> dict | None:
    """Event 对象 → 落库记录；非 Pod / 跳过 ns / 不在白名单 / 无时间戳返回 None。"""
    io = ev.get("involvedObject") or {}
    if (io.get("kind") or "Pod") != "Pod":
        return None
    name = io.get("name") or ""
    ns = io.get("namespace") or ""
    if not _event_whitelisted(name, ns):
        return None

    meta = ev.get("metadata") or {}
    series = ev.get("series") or {}
    first = (_event_ts(ev.get("firstTimestamp"))
             or _event_ts(ev.get("eventTime"))
             or _event_ts(series.get("lastObservedTime"))
             or _event_ts(meta.get("creationTimestamp")))
    candidates = [t for t in (
        _event_ts(ev.get("lastTimestamp")),
        _event_ts(series.get("lastObservedTime")),
        _event_ts(ev.get("eventTime")),
        _event_ts(meta.get("creationTimestamp")),
    ) if t]
    last = max(candidates) if candidates else first
    if not first or not last:
        return None
    if last < first:
        last = first

    try:
        count = min(2 ** 31 - 1,
                    max(1, int(ev.get("count") or series.get("count") or 1)))
    except (TypeError, ValueError):
        count = 1

    event_key = meta.get("uid") or "|".join(
        (cluster, ns, name, ev.get("reason") or "", first)
    )
    return {
        "event_key":   event_key,
        "cluster":     cluster,
        "namespace":   ns,
        "name":        name,
        "env_id":      io.get("uid") or "",
        "type":        ev.get("type") or "",
        "reason":      ev.get("reason") or "",
        "message":     (ev.get("message") or "")[:500],
        "count":       count,
        "first_seen":  first,
        "last_seen":   last,
        "_updated_at": now_utc().isoformat(),
    }

def _event_page(api, cont: str) -> tuple:
    """取一页 Event（原始 JSON），返回 (items, 下一页 continue)。

    continue token 绑定当轮的 resourceVersion：**轮内一致**，跨轮才不是快照。
    410（token 过期）由调用方整轮重来，不续拼半份数据。
    """
    resp = api.list_event_for_all_namespaces(
        field_selector="involvedObject.kind=Pod",
        limit=EVENT_PAGE_LIMIT,
        _continue=cont or None,
        _preload_content=False,
        _request_timeout=(5, 30),
    )
    try:
        data = json.loads(resp.read())
    finally:
        # 必须显式释放：一轮 50+ 页连续调用会耗尽 urllib3 连接池，
        # 表现为线程静默卡死（#52 / #65 同类）。
        resp.release_conn()
    return (data.get("items") or []), ((data.get("metadata") or {}).get("continue") or "")

def _event_upsert(records: list):
    rows = [
        (r["event_key"], r["cluster"], r["namespace"], r["name"], r["env_id"],
         r["type"], r["reason"], r["message"], r["count"],
         r["first_seen"], r["last_seen"], r["_updated_at"])
        for r in records
    ]
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, _EVENT_UPSERT_SQL, rows, page_size=500)
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)

def _event_sync_once():
    """一轮全量 LIST → 白名单 → 阈值 diff → upsert；任一分页失败整轮作废。"""
    started = time.monotonic()
    deadline = started + EVENT_ROUND_TIMEOUT
    seen, pending_by_key = set(), {}
    total = skipped = 0
    cont = ""
    while True:
        if time.monotonic() > deadline:
            raise TimeoutError(f"Event LIST 整轮超过 {EVENT_ROUND_TIMEOUT}s")
        items, cont = _event_page(_k8s_core, cont)
        for ev in items:
            total += 1
            rec = _event_record(ev, CLUSTER_ID)
            if rec is None:
                skipped += 1
                continue
            seen.add(rec["event_key"])
            prev = _event_written.get(rec["event_key"])
            if prev and rec["count"] == prev[0]:
                prev_last = parse_iso(prev[1])
                if prev_last and (
                    parse_iso(rec["last_seen"]) - prev_last
                ).total_seconds() < EVENT_SYNC_INTERVAL:
                    continue
            prev_pending = pending_by_key.get(rec["event_key"])
            if prev_pending is None:
                pending_by_key[rec["event_key"]] = rec
            elif rec["last_seen"] >= prev_pending["last_seen"]:
                # 回退键（无 UID）可能同轮撞键：ON CONFLICT 不允许同一批里
                # 重复命中同一行（affect row a second time），先就地合并。
                prev_pending["count"] = max(prev_pending["count"], rec["count"])
                prev_pending.update(
                    count=prev_pending["count"],
                    last_seen=rec["last_seen"],
                    message=rec["message"],
                    type=rec["type"],
                    reason=rec["reason"],
                )
        if not cont:
            break

    pending = list(pending_by_key.values())
    if pending:
        _event_upsert(pending)          # 成功才推进「已写」状态
        for rec in pending:
            _event_written[rec["event_key"]] = (rec["count"], rec["last_seen"])

    # commit 之后、整轮成功才驱逐：否则 1h TTL 后 key 只增不减
    for key in [k for k in _event_written if k not in seen]:
        _event_written.pop(key, None)

    log.info(
        f"[Event] {CLUSTER_ID or 'local'}: 匹配 {len(seen)} 条 / 跳过 {skipped} 条, "
        f"写入 {len(pending)} 条, 共 {total} 条, {time.monotonic() - started:.1f}s"
    )

def _event_sync_loop():
    global _event_heartbeat
    while True:
        # 前后各刷一次（照 _capacity_loop）：心跳只表示「线程还活着」。
        # 若只在成功轮后刷新，403/网络持续失败会让心跳停在启动时刻，
        # watchdog 720s 后杀进程 → 重启 → 再失败，全天 crash loop，
        # 连带 watcher / flush 一起反复重启。
        _event_heartbeat = time.monotonic()
        try:
            _event_sync_once()
        except Exception as e:
            if getattr(e, "status", None) == 403:
                log.error(
                    f"[Event] LIST events 被拒绝 (403)：检查 ClusterRole 的 "
                    f"events get/list 权限 —— {e}"
                )
            else:
                log.error(f"[Event] 采集失败（保留旧状态，下轮重试）: {e}")
        finally:
            _event_heartbeat = time.monotonic()
        time.sleep(EVENT_SYNC_INTERVAL)


# ──────────────────────────────────────────────────────────
# Pod spec 快照（pod_spec_snapshot）
# ──────────────────────────────────────────────────────────

_pod_spec_seen: dict = {}   # uid -> 写入时刻 (time.time())
_POD_SPEC_PRUNE_INTERVAL = 3600
_pod_spec_last_prune = time.time()
# annotation 里明确敏感的词根；命中则整条删除（其余 annotations 完整保留）
_SENSITIVE_ANNOTATION_RE = re.compile(
    r"(token|secret|password|passwd|api[_-]?key)", re.I)

def _event_whitelisted(name: str, ns: str) -> bool:
    """Pod 名白名单（与 Pod Event 完全同一口径）。"""
    if not name or ns in SKIP_NS:
        return False
    return any(p.match(name) for p in _EVENT_PATTERNS)

def _prune_pod_spec_seen(now: float | None = None):
    """修剪超过保留期的 seen 记录（快照已被 30 天清理删掉，下次出现可重存）。"""
    cutoff = (now if now is not None else time.time()) - RETENTION_DAYS * 86400
    for uid in [u for u, ts in _pod_spec_seen.items() if ts < cutoff]:
        _pod_spec_seen.pop(uid, None)

def _maybe_prune_pod_spec_seen(now: float | None = None):
    """按小时触发修剪，避免每新增一个 Pod 就全量扫描 seen。"""
    global _pod_spec_last_prune
    now = time.time() if now is None else now
    if now - _pod_spec_last_prune >= _POD_SPEC_PRUNE_INTERVAL:
        _prune_pod_spec_seen(now)
        _pod_spec_last_prune = now

def _scrub_http_headers(obj):
    """递归清空容器内所有 httpHeaders[].value（probe / lifecycle hook 等）。"""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "httpHeaders" and isinstance(v, list):
                for h in v:
                    if isinstance(h, dict) and "value" in h:
                        h["value"] = ""
            else:
                _scrub_http_headers(v)
    elif isinstance(obj, list):
        for item in obj:
            _scrub_http_headers(item)

def _sanitize_pod_spec(pod_dict: dict) -> dict:
    """剥 status/managedFields/敏感 annotation；annotations/labels 其余保留；env value 清空。"""
    # 只拷贝 metadata/spec（status 可能很大，不必深拷贝后再丢）
    clean = {k: v for k, v in pod_dict.items() if k != "status"}
    meta = clean.get("metadata")
    if isinstance(meta, dict):
        meta = copy.deepcopy(meta)
        clean["metadata"] = meta
        meta.pop("managedFields", None)
        annotations = meta.get("annotations")
        if isinstance(annotations, dict):
            # last-applied-configuration 含 kubectl apply 时的原始清单（明文 env 等）
            annotations.pop("kubectl.kubernetes.io/last-applied-configuration", None)
            for k in [k for k in annotations if _SENSITIVE_ANNOTATION_RE.search(k)]:
                annotations.pop(k, None)
    spec = clean.get("spec")
    if isinstance(spec, dict):
        spec = copy.deepcopy(spec)
        clean["spec"] = spec
        for field in ("containers", "initContainers", "ephemeralContainers"):
            for c in spec.get(field) or []:
                if not isinstance(c, dict):
                    continue
                for e in c.get("env") or []:
                    if isinstance(e, dict) and "value" in e:
                        e["value"] = ""
                # probe / lifecycle hook 的 httpHeaders 常被用来带鉴权头
                _scrub_http_headers(c)
    return clean

def _pod_spec_record(pod_dict: dict, cluster: str) -> dict | None:
    """Pod 原始 dict → 快照记录；白名单同 Pod Event（_EVENT_PATTERNS + SKIP_NS）。"""
    meta = pod_dict.get("metadata") or {}
    name = meta.get("name") or ""
    ns = meta.get("namespace") or ""
    if not _event_whitelisted(name, ns):
        return None
    uid = meta.get("uid") or ""
    if not uid:
        return None
    created = _event_ts(meta.get("creationTimestamp")) or now_utc().isoformat()
    if created < _history_cutoff().isoformat():
        return None
    clean = _sanitize_pod_spec(pod_dict)
    return {
        "env_id":     uid,
        "cluster":    cluster or "",
        "namespace":  ns,
        "name":       name,
        "spec":       json.dumps(clean, ensure_ascii=False, separators=(",", ":")),
        "created_at": created,
        "_updated_at": now_utc().isoformat(),
    }

def _pod_spec_record_from_pod(pod) -> dict | None:
    """V1Pod → 快照记录（白名单 / UID 校验后序列化）。"""
    meta = pod.metadata
    if not _event_whitelisted(meta.name or "", meta.namespace or ""):
        return None
    if not (meta.uid or ""):
        return None
    api_client = getattr(_k8s_core, "api_client", None) or k8s_client.ApiClient()
    pod_dict = api_client.sanitize_for_serialization(pod)
    return _pod_spec_record(pod_dict, CLUSTER_ID)

def _insert_pod_spec(rec: dict):
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(_POD_SPEC_INSERT_SQL, (
                rec["env_id"], rec["cluster"], rec["namespace"], rec["name"],
                rec["spec"], rec["created_at"], rec["_updated_at"],
            ))
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)

def _insert_pod_specs(recs: list):
    """批量写入（初始扫描用）：一次事务 + execute_values，减少连接池往返。"""
    if not recs:
        return
    rows = [
        (r["env_id"], r["cluster"], r["namespace"], r["name"],
         r["spec"], r["created_at"], r["_updated_at"])
        for r in recs
    ]
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(
                cur, _POD_SPEC_INSERT_MANY_SQL, rows, page_size=500)
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)

def _maybe_save_pod_spec(pod):
    """watcher 收到 Pod 事件时调用：白名单 + 首次出现才落一份快照。

    seen 集合挡住 MODIFIED 洪峰反复打 DB；跨重启幂等由 ON CONFLICT DO NOTHING
    保证。写失败不记 seen，下个事件重试；异常吞掉不杀 watcher。
    """
    try:
        meta = pod.metadata
        if not _event_whitelisted(meta.name or "", meta.namespace or ""):
            return
        uid = meta.uid or ""
        if not uid or uid in _pod_spec_seen:
            return
        rec = _pod_spec_record_from_pod(pod)
        if rec is None:
            # 白名单 / uid 已校验，None 只可能是超保留期跳过；记 seen 避免
            # 该 Pod 后续每个 MODIFIED 事件都重复序列化
            _pod_spec_seen[uid] = time.time()
            _maybe_prune_pod_spec_seen()
            return
        _insert_pod_spec(rec)
        now = time.time()
        _pod_spec_seen[uid] = now
        _maybe_prune_pod_spec_seen(now)
    except Exception as e:
        log.warning(f"保存 Pod spec 快照失败: {e}")

def _er_to_info(er) -> dict:
    """从 EphemeralRunner 对象提取工作流信息（仅保留非空字段）。"""
    rs = er.get("status", {})
    rl = er.get("metadata", {}).get("labels", {})
    info = {
        "workflow_ref": rs.get("jobWorkflowRef", ""),
        "workflow_run_id": str(rs.get("workflowRunId", "")) if rs.get("workflowRunId") else "",
        "job_display_name": rs.get("jobDisplayName", ""),
        "job_id": rs.get("jobId", ""),
        "job_repository": rs.get("jobRepositoryName", ""),
        "runner_id": str(rs.get("runnerId", "")) if rs.get("runnerId") else "",
        "organization": rl.get("actions.github.com/organization", ""),
        "repository": rl.get("actions.github.com/repository", ""),
    }
    return {k: v for k, v in info.items() if v}


def _sync_ephemeral_runners():
    """同步 EphemeralRunner 工作流信息到 pod_history（每 RUNNER_SYNC_INTERVAL 秒）。

    Part A：本集群 active/provisioning 的 -workflow 记录，按 (namespace, runner_name)
    从本地 ER 补/更新。
    Part B（_sync_remote_workflow_pods）：Liqo 虚拟节点上的 runner pod，把本地 ER 信息
    按 name=<runner>-workflow 推到远端集群的 -workflow 记录（cn12 等 ARC 源集群用）。
    两者共用一次本地 ER list。
    """
    if not _k8s_custom:
        return
    try:
        runners = _k8s_custom.list_cluster_custom_object(
            group="actions.github.com",
            version="v1alpha1",
            plural="ephemeralrunners",
            _request_timeout=60,
        )
    except Exception as e:
        log.error(f"列举 EphemeralRunner 失败: {e}")
        return

    runner_map = {}
    er_lower_bounds = {}  # (ns, name) -> 时间窗口下界（仅 ER_CROSS_ENRICH_ONLY 用）
    for item in runners.get("items", []):
        name = item.get("metadata", {}).get("name", "")
        ns = item.get("metadata", {}).get("namespace", "")
        if not name:
            continue
        runner_map[(ns, name)] = _er_to_info(item)
        if ER_CROSS_ENRICH_ONLY:
            creation = item.get("metadata", {}).get("creationTimestamp", "")
            if creation:
                try:
                    dt = datetime.fromisoformat(creation.replace("Z", "+00:00"))
                    er_lower_bounds[(ns, name)] = (dt - timedelta(hours=1)).isoformat()
                except (ValueError, TypeError):
                    pass

    # ── ER 跨集群补写模式（Karmada CP）：只做跨写，跳过 Part A/B ──
    if ER_CROSS_ENRICH_ONLY:
        _cross_enrich_workflow_pods(runner_map, er_lower_bounds)
        return

    # ── Part A：本集群 active/provisioning -workflow 记录 ──
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT env_id, name, _namespace, extend_env_comments FROM pod_history "
                "WHERE status IN ('active', 'provisioning') AND name LIKE '%%-workflow' AND cluster = %s",
                (CLUSTER_ID,),
            )
            rows = cur.fetchall()

        # Bug 4 fix: collect all updates first, then executemany in one shot to
        # minimise how long the connection is held.
        updates = []
        for uid, pod_name, ns, comments_json in rows:
            runner_name = pod_name[: -len("-workflow")]
            info = runner_map.get((ns, runner_name))
            if not info:
                continue
            old_comments = {}
            try:
                old_comments = json.loads(comments_json or "{}")
            except Exception:
                pass
            if info == old_comments:
                continue
            updates.append((json.dumps(info, ensure_ascii=False), uid))

        updated = len(updates)
        if updates:
            with conn.cursor() as cur:
                cur.executemany(
                    "UPDATE pod_history SET extend_env_comments = %s WHERE env_id = %s",
                    updates,
                )
        conn.commit()
        if updated:
            log.info(f"EphemeralRunner 同步: 更新 {updated} 条 workflow Pod 信息")
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)

    # ── Part B：跨集群 —— 虚拟节点上的 runner pod → 远端 -workflow 记录 ──
    _sync_remote_workflow_pods(runner_map)


def _sync_remote_workflow_pods(runner_map: dict):
    """Part B：对调度到 Liqo 虚拟节点且 Running 的 runner pod，把 runner_map 中的
    工作流信息写入远端 -workflow job pod 记录（name = <runner>-workflow）。

    runner pod（不带 -workflow 后缀，名 == EphemeralRunner 名）经 Liqo 虚拟节点 offload
    到远端集群后，-workflow job pod 落在远端（其记录由远端 collector 写入，但远端本地
    查不到 ER）。本集群（ARC 源，如 cn12）持有 ER 本地副本，按 name 配对直接 UPDATE
    共享 DB，远端 collector 无需跨集群查询。

    按本 runner 创建时间限定记录范围（created_at >= runner创建-1h，或 Pending 空值），
    避免 runner 名复用撞旧终态记录。仅本地存在虚拟节点时执行（否则立即返回）。
    """
    try:
        nodes = _k8s_core.list_node(
            label_selector="liqo.io/type=virtual-node",
            _request_timeout=30).items
    except Exception as e:
        log.error(f"[跨集群] 列节点失败: {e}")
        return
    vnode_set = {n.metadata.name for n in nodes}
    if not vnode_set:
        return

    candidates = []  # (ns, runner_name, runner_creation)
    for vn in vnode_set:
        try:
            pods = _k8s_core.list_pod_for_all_namespaces(
                field_selector=f"spec.nodeName={vn}",
                _request_timeout=30).items
        except Exception as e:
            log.error(f"[跨集群] 列 {vn} 上 pod 失败: {e}")
            continue
        for p in pods:
            if p.metadata.namespace in SKIP_NS:
                continue
            if (p.status.phase if p.status else "") != "Running":
                continue
            name = p.metadata.name
            if name.endswith("-workflow"):
                continue  # -workflow 是 job pod，runner pod 不带此后缀
            candidates.append((p.metadata.namespace, name, p.metadata.creation_timestamp))
    if not candidates:
        return

    info_list = []  # (info_json, wf_name, lower_bound, info_json) 末位用于 IS DISTINCT FROM
    for ns, runner_name, runner_creation in candidates:
        info = runner_map.get((ns, runner_name))
        if not info:
            continue
        lower = ""
        if runner_creation:
            lower = (runner_creation - timedelta(hours=1)).isoformat()
        info_json = json.dumps(info, ensure_ascii=False)
        info_list.append((info_json, runner_name + "-workflow", lower, info_json))

    if not info_list:
        return

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(
                "UPDATE pod_history SET extend_env_comments = %s "
                "WHERE name = %s "
                "AND (created_at = '' OR created_at >= %s) "
                "AND COALESCE(extend_env_comments, '{}') IS DISTINCT FROM %s",
                info_list,
            )
        conn.commit()
        log.info(f"[跨集群] cn12 为 {len(info_list)} 个远端 -workflow pod 补写工作流信息")
    except Exception as e:
        log.warning(f"[跨集群] 补写失败: {e}")
        _put_conn(conn, error=True)
        return
    _put_conn(conn)


_WORKER_MATCH_MAX_AGE   = timedelta(hours=24)
_WORKER_MATCH_MIN_SCORE = 5

# vllm-ascend 专用：job_display_name 格式固定为
# "{type} ({branch}, {matrix_name}, {yaml}, {path})"
# 括号内第 1 段是 branch、第 2 段是 matrix_name，用于与 BENCHMARK_JOB_NAME 精确匹配。
# 其他 CI（sglang 等）格式不同，不能用此正则，走 token fallback。
_DISPLAY_PARTS_RE = re.compile(r'\(([^,]*),\s*([^,]*),')


def _extract_display_parts(job_display_name: str) -> tuple:
    """从 vllm-ascend job_display_name 提取 (branch, matrix_name)。

    形如 "double-node (main, multi-node-qwen-disagg-pd, ...)"
    → ("main", "multi-node-qwen-disagg-pd")。解析失败返回 ("", "")。
    """
    if not job_display_name:
        return "", ""
    m = _DISPLAY_PARTS_RE.search(job_display_name)
    if not m:
        return "", ""
    return m.group(1).strip(), m.group(2).strip()


def _bench_matches(bench_raw: str, branch: str, matrix_name: str) -> bool:
    """判断 BENCHMARK_JOB_NAME 与 (branch, matrix_name) 是否精确匹配（大小写不敏感）。

    CI 规则：BENCHMARK_JOB_NAME = "{branch}-{matrix_name}"。
      - 解析到 branch 时：按 "{branch}-{matrix_name}" 精确重建比较。分支名含 -、
        CI 把 / tr 成 - 都无所谓（不做 split），也避免"某个 matrix 是另一个后缀"
        的碰撞（如 qwen-disagg-pd vs multi-node-qwen-disagg-pd）。
      - 解析不到 branch 时：退化为 bench == matrix 或 bench.endswith("-" + matrix)。
    """
    if not bench_raw or not matrix_name:
        return False
    b = bench_raw.strip().lower()
    m = matrix_name.strip().lower()
    if branch:
        return b == f"{branch.strip().lower()}-{m}"
    return b == m or b.endswith("-" + m)


def _in_worker_window(j, w_created: datetime) -> bool:
    """job 是否落在 worker 关联的合理时间窗内。

    job 必须早于 worker 创建（留 5min 余量）、不早于 worker 结束、且不超过 24h。
    """
    if not w_created:
        return False
    if j["created"]:
        if j["created"] > w_created + timedelta(minutes=5):
            return False
        if w_created - j["created"] > _WORKER_MATCH_MAX_AGE:
            return False
    if j["expires"] and j["expires"] < w_created:
        return False
    return True


def _latest_preceding(cands: list):
    """精确命中多个时，取 worker 之前最近创建的那个；创建时间并列则放弃（不硬猜）。

    同一 config 在窗口内重复运行时（如 qwen-disagg-pd 连跑两次），worker 总在
    其父 job 启动后约 1 分钟内创建，取最近创建者可稳定消歧。
    """
    if not cands:
        return None
    if len(cands) == 1:
        return cands[0]
    floor = datetime.min.replace(tzinfo=timezone.utc)
    ranked = sorted(cands, key=lambda j: j["created"] or floor, reverse=True)
    if ranked[0]["created"] == ranked[1]["created"]:
        return None
    return ranked[0]


def _best_job_for_worker(wtoks: set, w_created: datetime, jobs: list, df: dict):
    """token fallback：在候选 job 中为 worker 选唯一最佳匹配。

    只计在所有候选 job 中唯一出现（df==1）的 token，避免通用词误配。
    最高分不唯一或未达阈值时返回 None，不硬猜。
    """
    if not wtoks or not w_created:
        return None
    scored = []
    for j in jobs:
        if not _in_worker_window(j, w_created):
            continue
        score = sum(len(t) for t in (wtoks & j["tokens"]) if df.get(t, 0) == 1)
        if score:
            scored.append((score, j))
    if not scored:
        return None
    scored.sort(key=lambda x: x[0], reverse=True)
    if len(scored) > 1 and scored[0][0] == scored[1][0]:
        return None
    score, best = scored[0]
    if score < _WORKER_MATCH_MIN_SCORE:
        return None
    return score, best


def _sync_worker_pods():
    """把多机 CI worker pod（LWS / Volcano Job 等）关联到拉起它的 job pod。

    三路匹配策略，均基于 pod 自身信息，不依赖 CI/业务代码修改：

    路径 A1 — run-id label 精确匹配（sglang 多机 Volcano）：
      worker pod 带 label run-id（= github.run_id，sglang 模板注入），与 job pod 的
      extend_env_comments.workflow_run_id 精确相等即命中。确定性最高。

    路径 A2 — BENCHMARK_JOB_NAME 精确匹配（vllm-ascend LWS）：
      _worker_tokens 存 BENCHMARK_JOB_NAME 原始值，用 job_display_name 括号内的
      (branch, matrix_name) 重建 "{branch}-{matrix_name}" 精确比较，兼容任意分支名
      且无后缀碰撞；4/4 实测零误配。
      注：job_display_name 解析格式为 vllm-ascend 专用。

    路径 B — token 匹配 fallback（前两路都不适用时）：
      _worker_tokens 存 name/command/env 归一化 token，只计 df==1 的唯一 token
      计分，唯一最高分（>=5）才写入。命中率取决于 token 区分度，并发同类 job 时
      可能匹配失败，保持 unknown（不误配）。

    路径 A1/A2 精确命中多个时（同 config 窗口内重复跑），取 worker 之前最近创建的
    那个（_latest_preceding），而不是直接放弃；创建时间并列才保持 unknown。
    """
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            # 取所有待关联的 worker pod（有 _worker_kind，comments 为空）
            cur.execute(
                "SELECT env_id, name, created_at, _worker_tokens, _worker_run_id FROM pod_history "
                "WHERE cluster = %s AND _worker_kind <> '' "
                "AND COALESCE(extend_env_comments, '{}') IN ('{}', '') "
                "AND created_at <> ''",
                (CLUSTER_ID,),
            )
            workers = cur.fetchall()
            # 取所有同 cluster 有工作流信息的 job pod（不限 namespace，不限 -workflow 后缀）
            # TODO(buildkite): 目前 buildkite job pod 是 batch/v1 Job，不会拉起多机 worker，故不在候选内。
            #   若将来 buildkite 任务也经 LWS/Volcano 拉多机 worker，需把 'buildkite' 加入 source IN 列表，
            #   worker 才能继承 buildkite 的 extend_env_comments。
            cur.execute(
                "SELECT env_id, name, created_at, expires_at, source, extend_env_comments "
                "FROM pod_history "
                "WHERE cluster = %s AND source IN ('github-action', 'atomgit-action') "
                "AND COALESCE(extend_env_comments, '{}') NOT IN ('{}', '') "
                "AND COALESCE(_worker_kind, '') = ''",
                (CLUSTER_ID,),
            )
            job_rows = cur.fetchall()
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)

    if not workers:
        return

    # 预处理 job：同时提取 (branch, matrix_name)（路径 A）和 token 集合（路径 B）
    jobs = []
    for env_id, _name, created, expires, source, comments_json in job_rows:
        try:
            comments = json.loads(comments_json or "{}")
        except (json.JSONDecodeError, TypeError):
            comments = {}
        jdn = comments.get("job_display_name", "")
        branch, matrix_name = _extract_display_parts(jdn)
        toks = _tokenize(jdn or comments.get("workflow_ref", ""))
        if not matrix_name and not toks:
            continue
        jobs.append({
            "env_id":      env_id,
            "branch":      branch,
            "matrix_name": matrix_name,
            "created":     parse_iso(str(created)) if created else None,
            "expires":     parse_iso(str(expires)) if expires else None,
            "source":      source,
            "comments":    comments,
            "tokens":      toks,
        })

    if not jobs:
        return

    # df 仅用于路径 B token 匹配
    df = {}
    for j in jobs:
        for t in j["tokens"]:
            df[t] = df.get(t, 0) + 1

    updates = []
    for env_id, worker_name, created_at, worker_tokens, worker_run_id in workers:
        w_created = parse_iso(str(created_at)) if created_at else None
        best = None

        # 路径 A1：run-id label == job.workflow_run_id（sglang 多机）
        if worker_run_id:
            rid = str(worker_run_id)
            cands = [
                j for j in jobs
                if str(j["comments"].get("workflow_run_id", "")) == rid
                and _in_worker_window(j, w_created)
            ]
            best = _latest_preceding(cands)
            if best:
                log.info(f"[多机关联/run-id] {worker_name} -> {best['comments'].get('job_display_name', best['env_id'])} (run={rid})")

        # 路径 A2：BENCHMARK_JOB_NAME 精确匹配（vllm-ascend LWS）
        if best is None and worker_tokens:
            cands = [
                j for j in jobs
                if j["matrix_name"]
                and _bench_matches(worker_tokens, j.get("branch", ""), j["matrix_name"])
                and _in_worker_window(j, w_created)
            ]
            best = _latest_preceding(cands)
            if best:
                log.info(f"[多机关联/bench] {worker_name} -> {best['comments'].get('job_display_name', best['env_id'])}")

        # 路径 B：token fallback
        if best is None:
            wtoks = set((worker_tokens or "").split()) if worker_tokens else set()
            if not wtoks and worker_tokens:
                wtoks = _tokenize(worker_tokens)
            result = _best_job_for_worker(wtoks, w_created, jobs, df)
            if result:
                score, best = result
                log.info(f"[多机关联/token] {worker_name} -> {best['comments'].get('job_display_name', best['env_id'])} (score={score})")

        if best is None:
            continue

        updates.append((
            best["source"],
            json.dumps(best["comments"], ensure_ascii=False),
            now_utc().isoformat(),
            env_id,
        ))

    if not updates:
        return
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(
                "UPDATE pod_history SET source = %s, extend_env_comments = %s, _updated_at = %s "
                "WHERE env_id = %s AND COALESCE(extend_env_comments, '{}') IN ('{}', '')",
                updates,
            )
        conn.commit()
        log.info(f"[多机关联] 更新 {len(updates)} 条 worker pod 的 CI 信息")
    except Exception as e:
        log.warning(f"[多机关联] 更新失败: {e}")
        _put_conn(conn, error=True)
        return
    _put_conn(conn)


def _cross_enrich_workflow_pods(runner_map: dict, lower_bounds: dict):
    """ER 跨集群补写（Karmada CP 场景）：把本面查到的 EphemeralRunner 信息，
    按 (namespace, runner 名) 补写到所有集群的 -workflow 记录。

    与 Liqo 的 _sync_remote_workflow_pods（Part B）互补：
    - Liqo 场景：ER 在本集群、job pod 在远端 → 找虚拟节点上的 runner pod 触发
    - Karmada 场景：ER 在 CP 面、job pod 在成员集群 → 直接用全量 runner_map

    SQL 复用 Part B：按 name 匹配 + 时间窗口（runner 创建-1h）+ IS DISTINCT FROM 去重。
    额外加 _namespace 过滤（不同 ns 下同名 runner 不会互相串写）。
    """
    if not runner_map:
        return

    info_list = []  # (info_json, wf_name, wf_ns, lower_bound, info_json)
    for (ns, runner_name), info in runner_map.items():
        if not info:
            continue  # 空 info 不覆盖已补写的数据
        lower = lower_bounds.get((ns, runner_name), "")
        info_json = json.dumps(info, ensure_ascii=False)
        info_list.append((info_json, runner_name + "-workflow", ns, lower, info_json))

    if not info_list:
        return

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(
                "UPDATE pod_history SET extend_env_comments = %s "
                "WHERE name = %s "
                "AND _namespace = %s "
                "AND (created_at = '' OR created_at >= %s) "
                "AND COALESCE(extend_env_comments, '{}') IS DISTINCT FROM %s",
                info_list,
            )
            updated = cur.rowcount
        conn.commit()
        if updated > 0:
            log.info(f"[ER跨写] {CLUSTER_ID or 'karmada-cp'} 补写 {updated} 条 -workflow 记录")
    except Exception as e:
        log.warning(f"[ER跨写] 补写失败: {e}")
        _put_conn(conn, error=True)
        return
    _put_conn(conn)


def _runner_sync_loop():
    while True:
        time.sleep(RUNNER_SYNC_INTERVAL)
        try:
            _sync_ephemeral_runners()
        except Exception as e:
            log.error(f"EphemeralRunner 同步失败: {e}")
        if not ER_CROSS_ENRICH_ONLY:
            # 正常 collector 才做多机 worker 关联（Karmada CP 面无 pod 数据）
            try:
                _sync_worker_pods()
            except Exception as e:
                log.error(f"多机 worker 关联失败: {e}")


# ──────────────────────────────────────────────────────────
# arc-fed 排队时间线：ResourceBinding 同步（Karmada CP 面）
# ──────────────────────────────────────────────────────────

def _binding_to_record(rb: dict) -> dict | None:
    """从 ResourceBinding 提取排队时间线字段。

    只处理 arc-fedsched 管的 binding（spec.schedulerName 过滤）：Karmada 原生
    调度的 binding 没有排队语义。时间戳取注解（dispatcher 时钟权威），
    不用采集时刻。
    """
    meta = rb.get("metadata", {})
    spec = rb.get("spec", {})
    if spec.get("schedulerName") != ARC_FED_SCHEDULER_NAME:
        return None
    uid = meta.get("uid", "")
    ns = meta.get("namespace", "")
    runner_name = (spec.get("resource") or {}).get("name", "")
    if not uid or not ns or not runner_name:
        return None
    ann = meta.get("annotations") or {}
    clusters = spec.get("clusters") or []
    # creationTimestamp 是 "...Z" 形态，与清理 cutoff 的 isoformat（带
    # +00:00）混做 TEXT 比较有边界误差：写入时归一化成同一形态。归一化
    # 失败写空串而非保留原文：非 ISO 文本在 TEXT 排序里大于一切时间戳，
    # 保留原文会让脏行在同名去重时"最新获胜"、且永不命中 30 天清理；
    # 空串两个坑都消掉（排序最小 + 小于任何 cutoff）。
    created = meta.get("creationTimestamp", "")
    if created:
        parsed = parse_iso(created)
        created = parsed.isoformat() if parsed else ""
    return {
        "env_id": uid,
        "namespace": ns,
        "runner_name": runner_name,
        "cluster": CLUSTER_ID or "karmada-cp",
        "queued_since": ann.get(ANN_QUEUED_SINCE, ""),
        "released_at": ann.get(ANN_GRANT_OPENED_AT, ""),
        "released_cluster": clusters[0].get("name", "") if clusters else "",
        "created_at": created,
        "first_seen": now_utc().isoformat(),
        "_updated_at": now_utc().isoformat(),
    }


def _sync_resource_bindings():
    """周期 LIST ResourceBinding → UPSERT binding_history。

    用 LIST 而非 watch：排队/释放时间戳在注解里是权威的，采集时刻无关精度；
    binding 生命周期（排队+运行）远大于 LIST 周期，不会漏中间状态；删除
    本身无需事件（记录已落库，released_at 为空即"仍在排队"）。
    失败只告警，不影响同进程的 ER 补写。
    """
    if not _k8s_custom:
        return
    try:
        rbs = _k8s_custom.list_cluster_custom_object(
            group="work.karmada.io",
            version="v1alpha2",
            plural="resourcebindings",
            _request_timeout=60,
        )
    except Exception as e:
        log.error(f"列举 ResourceBinding 失败: {e}")
        return

    now = now_utc().isoformat()
    rows = []
    for item in rbs.get("items", []):
        rec = _binding_to_record(item)
        if rec:
            rec["_updated_at"] = now
            rows.append((
                rec["env_id"], rec["namespace"], rec["runner_name"], rec["cluster"],
                rec["queued_since"], rec["released_at"], rec["released_cluster"],
                rec["created_at"], rec["first_seen"], rec["_updated_at"],
            ))
    if not rows:
        return

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.executemany(_BINDING_UPSERT_SQL, rows)
        conn.commit()
        log.info(f"ResourceBinding 同步: {len(rows)} 条")
    except Exception as e:
        log.error(f"ResourceBinding 同步失败: {e}")
        _put_conn(conn, error=True)
        return
    _put_conn(conn)


def _binding_sync_loop():
    if not ER_CROSS_ENRICH_ONLY:
        # binding 只存在于 Karmada CP 面；普通成员集群 collector 不跑
        return
    while True:
        time.sleep(BINDING_SYNC_INTERVAL)
        try:
            _sync_resource_bindings()
        except Exception as e:
            log.error(f"ResourceBinding 同步线程异常: {e}")


# ──────────────────────────────────────────────────────────
# 3.8.1 查询逻辑（SQL）
# ──────────────────────────────────────────────────────────

def _build_where(start_time: datetime, end_time: datetime,
                 status=None, match_mode: str = "created",
                 name_prefix: str = None, cluster_filter: str = None,
                 source_filter: str = None) -> tuple[str, list]:
    """只构造 WHERE 子句和参数，SELECT/ORDER/LIMIT 由调用方拼接。"""
    conditions = []
    params = []

    ns_placeholders = ",".join("%s" for _ in SKIP_NS)
    conditions.append(f"_namespace NOT IN ({ns_placeholders})")
    params.extend(SKIP_NS)

    if match_mode == "created":
        conditions.append("created_at >= %s")
        params.append(start_time.isoformat())
        conditions.append("created_at <= %s")
        params.append(end_time.isoformat())
    elif match_mode == "released":
        conditions.append("expires_at >= %s")
        params.append(start_time.isoformat())
        conditions.append("expires_at <= %s")
        params.append(end_time.isoformat())
        conditions.append("expires_at IS NOT NULL")
        conditions.append("expires_at != ''")
    elif match_mode == "overlap":
        # Exclude pods that never left Pending (created_at is empty when start_time was None)
        conditions.append("created_at != ''")
        conditions.append("created_at <= %s")
        params.append(end_time.isoformat())
        conditions.append("(expires_at IS NULL OR expires_at = '' OR expires_at >= %s)")
        params.append(start_time.isoformat())

    if status:
        placeholders = ",".join("%s" for _ in status)
        conditions.append(f"status IN ({placeholders})")
        params.extend(status)

    if name_prefix:
        conditions.append("name LIKE %s")
        params.append(f"{name_prefix}%")

    if cluster_filter:
        conditions.append("cluster = %s")
        params.append(cluster_filter)

    if source_filter:
        conditions.append("source = %s")
        params.append(source_filter)

    where = " AND ".join(conditions)
    return where, params


_JSON_FIELDS = ("groups", "extend_env_comments", "resource_summary", "npu_list")


def _rows_to_records(rows, col_names) -> list:
    now = now_utc()
    result = []
    for row in rows:
        r = dict(zip(col_names, row))
        for json_field in _JSON_FIELDS:
            # Bug 6 fix: use 'is not None' so empty string "" is also parsed
            # (truthy check skips "" and causes clients to receive a raw string).
            if r.get(json_field) is not None:
                try:
                    r[json_field] = json.loads(r[json_field])
                except (json.JSONDecodeError, TypeError):
                    r[json_field] = [] if json_field == "npu_list" else {}
        if r.get("status") in ("active", "provisioning") and r.get("created_at"):
            r_created = parse_iso(r["created_at"])
            if r_created:
                elapsed = max(0, int((now - r_created).total_seconds()))
                r["duration"] = format_duration(elapsed)
        result.append(r)
    return result


# ── arc-fed 排队时间线 join（查询时关联，写时两边时序错开必丢）──────────────

def _runner_join_key(rec: dict) -> tuple | None:
    """pod 记录 → binding join 键 (namespace, runner_name)。

    与 ER 补写同键：workflow pod 名 = <runner>-workflow；runner pod 本身
    名 = <runner>。两者都关联（同一 job 的时间线）。
    """
    ns = rec.get("_namespace") or ""
    name = rec.get("name") or ""
    if not ns or not name:
        return None
    if name.endswith("-workflow"):
        return (ns, name[: -len("-workflow")])
    return (ns, name)


# fed_* 全量输出字段：所有记录都带这 6 个键，缺省值为空串（与 created_at /
# wait_duration 的既有缺省语义一致，消费方无 schema 漂移）。直连提交与
# 关联降级的记录全组为 ""——判据见 API.md。
_FED_FIELDS = (
    "fed_queue_since", "fed_hold_duration", "fed_released_at",
    "fed_released_cluster", "fed_propagation_duration",
    "fed_total_queue_duration",
)


def _attach_from_bindings(records: list, bindings: dict) -> list:
    """把 binding 时间线合并进 pod 记录（纯函数，可单测）。

    只在命中 binding 时写值（fed_ 前缀）；全量铺 "" 由 _attach_queue_fields
    负责（含直连与降级路径）。时间轴：
      queued_since ─(fed_hold_duration)─ released_at ─(Work 传播)─ pod 创建
                    ─(pending_duration)─ 容器运行
      fed_total_queue_duration = 容器开始运行时刻 − queued_since
      （命中且已运行的记录，wait_duration 被覆盖为 fed_total_queue_duration）
    """
    for rec in records:
        key = _runner_join_key(rec)
        b = bindings.get(key) if key else None
        if not b:
            continue
        rec["fed_queue_since"] = b.get("queued_since") or ""
        rec["fed_released_at"] = b.get("released_at") or ""
        rec["fed_released_cluster"] = b.get("released_cluster") or ""
        q = parse_iso(b.get("queued_since") or "")
        r = parse_iso(b.get("released_at") or "")
        if q and r:
            rec["fed_hold_duration"] = format_duration(
                max(0, int((r - q).total_seconds())))
        # 释放 → pod 创建 = Karmada Work 传播延迟（需 _pod_created，历史行没有）
        p = parse_iso(rec.get("_pod_created") or "")
        if r and p:
            rec["fed_propagation_duration"] = format_duration(
                max(0, int((p - r).total_seconds())))
        # 完整排队 = 容器开始运行 − 开始排队（created_at 即 status.startTime）
        s = parse_iso(rec.get("created_at") or "")
        if q and s:
            total = format_duration(max(0, int((s - q).total_seconds())))
            rec["fed_total_queue_duration"] = total
            # 联邦记录的 wait_duration 值升级为总等待（hold + Work 传播 +
            # Pending）：下游以 wait_duration 统计"等待多久跑起来"时自动
            # 覆盖此前看不见的联邦排队段。原值（纯 Pending 段）由
            # pending_duration 承载；仅覆盖查询输出，DB 存原值，语义见
            # API.md，随时可回退。
            rec["wait_duration"] = total
    return records


# 单条 IN 的行构造器数上限：主路由无分页（已知 issue #10，大窗口可回
# 数十万行），巨型 SQL 的 psycopg2 adapt + PG parse/plan 开销会叠在本来就
# 最慢的端点上，每次查询都要付。
_FETCH_BINDINGS_BATCH = 2000


def _fetch_bindings(keys: set) -> dict:
    """按 (namespace, runner_name) 键集批量取 binding 时间线。

    键分批查询后合并：批间键互斥；批内 ORDER BY created_at ASC 让同名
    复用（同 join 键多行）时最新一条覆盖旧值（P3 防御，现网零重复）。
    """
    if not keys:
        return {}
    # psycopg2 适配形状：list 渲染为 ARRAY[...]（IN 右侧是 PG 语法错误，每次
    # 查询必失败并静默降级）；tuple 渲染为行构造器列表 ((a,b),(c,d))。
    key_list = tuple(keys)
    result = {}
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            for i in range(0, len(key_list), _FETCH_BINDINGS_BATCH):
                batch = key_list[i:i + _FETCH_BINDINGS_BATCH]
                cur.execute(
                    "SELECT namespace, runner_name, queued_since, released_at, "
                    "released_cluster FROM binding_history "
                    "WHERE (namespace, runner_name) IN %s "
                    "ORDER BY created_at ASC",
                    (batch,),
                )
                for ns, runner, qs, ra, rc in cur.fetchall():
                    result[(ns, runner)] = {
                        "queued_since": qs or "",
                        "released_at": ra or "",
                        "released_cluster": rc or "",
                    }
        conn.commit()
    except Exception as e:
        # join 失败不能影响主查询：降级为无排队字段（与直连记录同形）
        log.warning(f"binding_history 关联查询失败（忽略）: {e}")
        _put_conn(conn, error=True)
        return {}
    _put_conn(conn)
    return result


def _attach_queue_fields(records: list) -> list:
    # 全量铺 "" 默认值放在 try 之前：无论后续 join 成功、无 binding（直连）
    # 还是异常降级，字段永远在——"字段不在"只剩一种含义（真·异常路径）。
    for rec in records:
        for f in _FED_FIELDS:
            rec[f] = ""
    # wait_duration 语义拆分：pending_duration 承载原语义（纯 Pending 段，
    # 全记录统一口径，直连记录上与 wait_duration 同值）；wait_duration 在
    # 联邦记录上被 _attach_from_bindings 覆盖为总等待。拷贝必须先于覆盖。
    for rec in records:
        rec["pending_duration"] = rec.get("wait_duration") or ""
    # Bug 5 同款兜底：join 路径任何失败（含连接池耗尽——_get_conn 在
    # _fetch_bindings 的 try 外，池满即 PoolError）都不能穿透 query_history
    # → do_GET，否则客户端收到 TCP reset，主查询结果全丢。
    try:
        keys = set()
        for rec in records:
            key = _runner_join_key(rec)
            if key:
                keys.add(key)
        return _attach_from_bindings(records, _fetch_bindings(keys))
    except Exception as e:
        log.warning(f"fed 字段关联失败（忽略，降级为全空 fed_ 字段）: {e}")
        return records


def query_history(start_time: datetime, end_time: datetime,
                  status=None,
                  match_mode: str = "created",
                  name_prefix: str = None,
                  cluster_filter: str = None,
                  source_filter: str = None,
                  limit: int = None,
                  offset: int = 0):
    """查询历史记录。

    - 不分页（limit is None）：返回 list[dict]，兼容主路由原有行为。
    - 分页（limit 给定）：SQL 层 LIMIT/OFFSET，返回 list[dict]。

    不计算 total：COUNT(*) 需回表扫描全部命中行，在 120 万行表上月份区间要
    十几秒，且与 limit 无关，会让 limit=1 和 limit=1000 一样慢。
    """
    if MODE in ("collector", "standalone"):
        try:
            _flush_buffer()
        except Exception as _flush_err:
            # Bug 5 fix: flush failure must not abort the query or reset the TCP
            # connection; the HTTP client would get no response at all.
            log.warning(f"query_history 前 flush 失败（忽略）: {_flush_err}")

    where, params = _build_where(start_time, end_time, status, match_mode,
                                 name_prefix, cluster_filter, source_filter)

    data_sql = f"SELECT * FROM pod_history WHERE {where} ORDER BY created_at DESC"
    data_params = list(params)
    if limit is not None:
        data_sql += " LIMIT %s OFFSET %s"
        data_params.extend([limit, offset])

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(data_sql, data_params)
            rows = cur.fetchall()
            col_names = [d[0] for d in cur.description]
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)

    return _attach_queue_fields(_rows_to_records(rows, col_names))


def _capacity_rows_to_records(rows) -> list:
    """DB 行 → 接口记录；由 nodes JSON 额外生成 node_cards 扁平映射。"""
    result = []
    for cluster, snapshot_time, total_cards, used_cards, node_count, nodes_json, status, error in rows:
        try:
            nodes = json.loads(nodes_json) if nodes_json else []
            if not isinstance(nodes, list):
                nodes = []
        except (json.JSONDecodeError, TypeError):
            nodes = []
        node_cards = {}
        node_used = {}
        for e in nodes:
            ip = e.get("node_ip", "")
            if ip:
                node_cards[ip] = node_cards.get(ip, 0) + int(e.get("cards", 0) or 0)
                node_used[ip] = node_used.get(ip, 0) + int(e.get("used", 0) or 0)
        result.append({
            "cluster":          cluster,
            "snapshot_time":    snapshot_time,
            "total_cards":      total_cards,
            "used_cards":       used_cards,
            "available_cards":  (total_cards or 0) - (used_cards or 0),
            "node_count":       node_count,
            "node_cards":       node_cards,
            "node_used":        node_used,
            "nodes":            nodes,
            "status":           status,
            "error":            error,
        })
    return result


_CAPACITY_SELECT = (
    "SELECT cluster, snapshot_time, total_cards, used_cards, node_count, nodes, status, error "
    "FROM cluster_card_snapshot "
)


def query_capacity(start_time: datetime, end_time: datetime, cluster_filter: str = None) -> list:
    """按时间段查询集群卡数快照（snapshot_time 倒序）。"""
    conditions = ["snapshot_time >= %s", "snapshot_time <= %s"]
    params = [start_time.isoformat(), end_time.isoformat()]
    if cluster_filter:
        conditions.append("cluster = %s")
        params.append(cluster_filter)
    sql = _CAPACITY_SELECT + "WHERE " + " AND ".join(conditions) + " ORDER BY snapshot_time DESC, cluster"

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)
    return _capacity_rows_to_records(rows)


def query_capacity_latest(cluster_filter: str = None) -> list:
    """不带时间时：返回每个集群最近一次快照。"""
    where = "WHERE c.cluster = %s" if cluster_filter else ""
    params = [cluster_filter] if cluster_filter else []
    sql = (
        "SELECT c.cluster, c.snapshot_time, c.total_cards, c.used_cards, c.node_count, c.nodes, c.status, c.error "
        "FROM cluster_card_snapshot c "
        "JOIN (SELECT cluster, MAX(snapshot_time) AS t "
        "FROM cluster_card_snapshot GROUP BY cluster) m "
        "ON c.cluster = m.cluster AND c.snapshot_time = m.t "
        + where + " ORDER BY c.cluster"
    )
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)
    return _capacity_rows_to_records(rows)


_EVENT_SELECT = (
    "SELECT cluster, namespace, name, env_id, type, reason, message, count, "
    "first_seen, last_seen FROM event_history "
)

def query_events(start_time: datetime, end_time: datetime, name: str = None,
                 namespace: str = None, cluster_filter: str = None,
                 env_id: str = None, match_mode: str = "overlap",
                 limit: int = 200, offset: int = 0) -> list:
    """按时间窗查询 Event（last_seen 倒序 + event_key tiebreak 保证翻页稳定）。

    overlap 不能被 last_seen 单条件替代：10:00 发生、10:25 仍在刷 count 的
    FailedScheduling，用 [10:00, 10:01] 查 last_seen 会漏。
    """
    # 归一化不依赖 handler：第二个调用方忘了 astimezone 就会让 TEXT 比较错位
    start_iso = start_time.astimezone(timezone.utc).isoformat()
    end_iso = end_time.astimezone(timezone.utc).isoformat()
    conditions, params = [], []
    if match_mode == "first":
        # 冗余谓词 last_seen >= start：恒成立（last_seen >= first_seen），
        # 让 planner 能用上 idx_event_last，避免全表扫。
        conditions += ["first_seen >= %s", "first_seen <= %s", "last_seen >= %s"]
        params += [start_iso, end_iso, start_iso]
    elif match_mode == "last":
        conditions += ["last_seen >= %s", "last_seen <= %s"]
        params += [start_iso, end_iso]
    else:
        conditions += ["first_seen <= %s", "last_seen >= %s"]
        params += [end_iso, start_iso]

    if env_id:
        conditions.append("env_id = %s")
        params.append(env_id)
    if name:
        conditions.append("name = %s")
        params.append(name)
    if namespace:
        conditions.append("namespace = %s")
        params.append(namespace)
    if cluster_filter:
        conditions.append("cluster = %s")
        params.append(cluster_filter)
    if SKIP_NS:
        conditions.append("namespace <> ALL(%s)")
        params.append(list(SKIP_NS))

    sql = (_EVENT_SELECT + "WHERE " + " AND ".join(conditions)
           + " ORDER BY last_seen DESC, event_key LIMIT %s OFFSET %s")
    params += [limit, offset]

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)
    cols = ("cluster", "namespace", "name", "env_id", "type", "reason",
            "message", "count", "first_seen", "last_seen")
    return [dict(zip(cols, row)) for row in rows]


def query_pod_spec(env_id: str) -> dict | None:
    """按 env_id 取首次归档的脱敏 Pod spec 快照。"""
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT cluster, namespace, name, spec, created_at "
                "FROM pod_spec_snapshot WHERE env_id = %s",
                (env_id,),
            )
            row = cur.fetchone()
        conn.commit()
    except Exception:
        _put_conn(conn, error=True)
        raise
    else:
        _put_conn(conn)
    if not row:
        return None
    try:
        spec = json.loads(row[3])
    except (TypeError, ValueError):
        log.warning(f"pod_spec_snapshot env_id={env_id} spec 不是合法 JSON，返回原始文本")
        spec = row[3]
    return {
        "env_id":     env_id,
        "cluster":    row[0],
        "namespace":  row[1],
        "name":       row[2],
        "created_at": row[4],
        "spec":       spec,
    }

# ──────────────────────────────────────────────────────────
# HTTP Handler（api / standalone 模式）
# ──────────────────────────────────────────────────────────

class Handler(BaseHTTPRequestHandler):

    def _ok(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False, indent=2)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body.encode())

    def _err(self, msg, status=400, list_key="envs", null_list=False):
        self._ok({"error": str(msg), "count": 0,
                  list_key: None if null_list else []}, status)

    def log_message(self, fmt, *args):
        pass

    def _remote_history(self, cluster, params):
        """把目标集群 resource-api 的 /api/v1/envs/history 原样返回。"""
        target = REMOTE_HISTORY_TARGETS.get(cluster)
        if not target:
            return self._err(f"未配置远程集群: {cluster}", 404)

        token = target.get("access_token", "")
        if token:
            provided = self.headers.get("X-Auth-Token") or params.get("token", [""])[0]
            # bytes 化：str 版 compare_digest 仅接受 ASCII，非 ASCII token 会
            # TypeError 崩连接（lyh 六轮新②）
            if not hmac.compare_digest(provided.encode("utf-8", "replace"),
                                        token.encode("utf-8", "replace")):
                return self._err("invalid or missing token", 401)

        st_str = params.get("start_time", [None])[0]
        et_str = params.get("end_time",   [None])[0]
        if not st_str or not et_str:
            return self._err("start_time 和 end_time 为必填参数，格式: 2026-06-10T00:00:00Z")

        start_time = parse_iso(st_str)
        end_time   = parse_iso(et_str)
        if not start_time or not end_time:
            return self._err("时间格式不合法，请使用 ISO 8601 格式")
        if start_time > end_time:
            return self._err("start_time 不能晚于 end_time")

        match_mode = params.get("match_mode", ["created"])[0]
        if match_mode not in ("created", "released", "overlap"):
            return self._err("match_mode 取值: created / released / overlap")

        query = {"start_time": st_str, "end_time": et_str, "match_mode": match_mode}
        if params.get("name_prefix"):
            query["name_prefix"] = params["name_prefix"][0]
        if params.get("status"):
            query["status"] = params["status"]
        if params.get("limit"):
            query["limit"] = params["limit"][0]
        if params.get("offset"):
            query["offset"] = params["offset"][0]

        try:
            status, body = _remote_history_request(
                target, "/api/v1/envs/history", query
            )
        except Exception as e:
            log.error(f"远程 history 请求失败 [{cluster}]: {e}")
            # 固定文案：原始异常可能含内部地址（lyh 六轮新③），细节只进日志
            return self._ok(
                {"error": "upstream unavailable", "count": 0, "envs": []}, 502
            )

        try:
            data = json.loads(body)
        except (json.JSONDecodeError, TypeError):
            # 不把上游原始 body 回给调用方（可能含内部地址/凭据细节），仅服务端记录
            log.error(
                f"上游非 JSON 响应 [{cluster}]: status={status}, body={body[:2000]}"
            )
            return self._ok(
                {"error": "upstream returned non-JSON response", "count": 0, "envs": []},
                502 if status >= 500 else status,
            )
        return self._ok(data, status)

    def _remote_history_fanout(self, params):
        """GET /api/v1/envs/remote-history：聚合所有远程集群的 history。

        响应格式与单集群转发一致（仅 env 加 cluster 字段）；单集群失败跳过、
        经响应头 X-Remote-Failed-Clusters 可见，不影响其余集群结果。
        """
        st_str = params.get("start_time", [None])[0]
        et_str = params.get("end_time",   [None])[0]
        if not st_str or not et_str:
            return self._err("start_time 和 end_time 为必填参数，格式: 2026-06-10T00:00:00Z")

        start_time = parse_iso(st_str)
        end_time   = parse_iso(et_str)
        if not start_time or not end_time:
            return self._err("时间格式不合法，请使用 ISO 8601 格式")
        if start_time > end_time:
            return self._err("start_time 不能晚于 end_time")

        match_mode = params.get("match_mode", ["created"])[0]
        if match_mode not in ("created", "released", "overlap"):
            return self._err("match_mode 取值: created / released / overlap")

        query = {"start_time": st_str, "end_time": et_str, "match_mode": match_mode}
        if params.get("name_prefix"):
            query["name_prefix"] = params["name_prefix"][0]
        if params.get("status"):
            query["status"] = params["status"]

        # limit/offset 入口校验（与 /atomgit、/pod/events 一致）：非法值若透传，
        # 上游 422 会被当成"全部集群故障"跳过，客户端参数错误被伪装成集群故障
        # （review #76 边界行为）。归一为整数回显（与单集群上游响应类型一致）。
        limit_int, offset_int = 200, 0
        try:
            if params.get("limit"):
                limit_int = int(params["limit"][0])
            if params.get("offset"):
                offset_int = int(params["offset"][0])
        except ValueError:
            return self._err("limit / offset 必须为整数")
        if limit_int < 1 or limit_int > 1000:
            return self._err("limit 取值范围: 1 ~ 1000")
        if offset_int < 0:
            return self._err("offset 不能为负数")
        query["limit"] = str(limit_int)
        query["offset"] = str(offset_int)
        query["_limit_int"] = limit_int
        query["_offset_int"] = offset_int

        cluster = params.get("cluster", [None])[0]

        # access_token 鉴权（与单集群 /history/<cluster> 一致，review #76 三轮：
        # fanout 不得成为绕过入口）：
        # - 单查：校验该目标 token，不匹配 401
        # - 全量：受保护目标须 token 匹配，否则该目标计入 failed 跳过（数据不外泄，
        #   也不让单个受保护目标挡住整个查询）
        provided_token = self.headers.get("X-Auth-Token") or params.get("token", [""])[0]
        if cluster:
            target = REMOTE_HISTORY_TARGETS.get(cluster)
            if target and target.get("access_token") and not hmac.compare_digest(
                    provided_token.encode("utf-8", "replace"),
                    target["access_token"].encode("utf-8", "replace")):
                return self._err("invalid or missing token", 401)
        else:
            for name, target in REMOTE_HISTORY_TARGETS.items():
                if target.get("access_token") and not hmac.compare_digest(
                        provided_token.encode("utf-8", "replace"),
                        target["access_token"].encode("utf-8", "replace")):
                    query.setdefault("_protected_skip", []).append(name)

        try:
            result, failed, ok_clusters = _remote_fanout_history(query, cluster)
        except KeyError:
            return self._err(f"未配置远程集群: {cluster}", 404)
        except Exception as e:
            # 固定文案：原始异常可能含内部地址/细节（与单集群路由的做法一致，
            # review #76 五轮⑤），细节只进日志
            log.error(f"[remote-fanout] 聚合失败: {e}")
            return self._ok(
                {"error": "fanout failed", "count": 0, "envs": []}, 502)

        # 全部目标失败（零成功且非纯 protected-skip）时 502（五轮①+七轮新①：
        # 判据是 ok_clusters==0 而非 count==0——其余集群"恰好空数据"是合法空
        # 结果不算故障）。502 响应同样带失败头与 CORS（七轮新④）
        status = 200
        _skip_only = all(f.endswith(":protected-skip") for f in failed) if failed else True
        if failed and ok_clusters == 0 and not _skip_only:
            log.error(f"[remote-fanout] 全部目标失败: {failed}")
            result = {"error": "all targets failed", "count": 0, "envs": []}
            status = 502

        body = json.dumps(result, ensure_ascii=False, indent=2)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        # CORS：跨域 fetch/XHR 默认读不到自定义头，必须显式 Expose
        # （review #76 三轮：前端会把部分集群失败误判为完整成功）
        self.send_header("Access-Control-Expose-Headers", "X-Remote-Failed-Clusters")
        if failed:
            # header 值 ASCII 安全化：中文异常消息 latin-1 编码失败会把响应打崩
            # （review #76 阻塞项）；percent-encode 保信息且防 CR/LF 注入
            self.send_header("X-Remote-Failed-Clusters",
                             _header_safe(", ".join(failed)))
        self.end_headers()
        self.wfile.write(body.encode())

    def _pod_events(self, params):
        """GET /api/v1/pod/events：Pod Event 归档查询。"""
        st_str = params.get("start_time", [None])[0]
        et_str = params.get("end_time",   [None])[0]
        if bool(st_str) != bool(et_str):
            return self._err(
                "start_time 和 end_time 需同时提供，或都不提供以使用默认窗口",
                list_key="events",
            )
        end_time = parse_iso(et_str) if et_str else now_utc()
        start_time = (parse_iso(st_str) if st_str
                      else end_time - timedelta(days=EVENT_RETENTION_DAYS))
        if not start_time or not end_time:
            return self._err("时间格式不合法，请使用 ISO 8601 格式", list_key="events")
        if start_time > end_time:
            return self._err("start_time 不能晚于 end_time", list_key="events")
        # 归一化到 UTC：+08:00 与 Z 指向同一时刻，TEXT 比较才对得上
        start_time = start_time.astimezone(timezone.utc)
        end_time = end_time.astimezone(timezone.utc)

        match_mode = params.get("match_mode", ["overlap"])[0]
        if match_mode not in ("overlap", "first", "last"):
            return self._err("match_mode 取值: overlap / first / last", list_key="events")

        limit, offset = 200, 0
        try:
            if params.get("limit"):
                limit = int(params["limit"][0])
            if params.get("offset"):
                offset = int(params["offset"][0])
        except ValueError:
            return self._err("limit / offset 必须为整数", list_key="events")
        if limit < 1 or limit > 5000:
            return self._err("limit 取值范围: 1 ~ 5000", list_key="events")
        if offset < 0:
            return self._err("offset 不能为负数", list_key="events")

        events = query_events(
            start_time=start_time,
            end_time=end_time,
            name=params.get("name", [None])[0],
            namespace=params.get("namespace", [None])[0],
            cluster_filter=params.get("cluster", [None])[0],
            env_id=params.get("env_id", [None])[0],
            match_mode=match_mode,
            limit=limit,
            offset=offset,
        )
        return self._ok({"count": len(events), "limit": limit,
                         "offset": offset, "events": events})

    def _pod_spec(self, params):
        """GET /api/v1/pod/spec：按 env_id 取脱敏 Pod spec 快照。"""
        env_id = (params.get("env_id", [None])[0] or "").strip()
        if not env_id:
            return self._err("env_id 为必填参数", list_key="spec", null_list=True)
        rec = query_pod_spec(env_id)
        if rec is None:
            return self._err("未找到该 env_id 的 Pod spec 快照", status=404,
                             list_key="spec", null_list=True)
        return self._ok(rec)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Auth-Token")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path   = parsed.path.rstrip("/")
        params = parse_qs(parsed.query)

        if path == "/api/v1/health":
            return self._ok({"status": "ok", "service": "pod-history-api", "mode": MODE})

        if path == "/api/v1/clusters/capacity":
            st_str = params.get("start_time", [None])[0]
            et_str = params.get("end_time",   [None])[0]
            cluster_filter = params.get("cluster", [None])[0]

            # 不带时间：返回每个集群最近一次记录
            if not st_str and not et_str:
                snapshots = query_capacity_latest(cluster_filter)
                return self._ok({"count": len(snapshots), "snapshots": snapshots})

            # 带时间：两者必须同时提供
            if not st_str or not et_str:
                return self._err("start_time 和 end_time 需同时提供，或都不提供以查询各集群最新记录")
            start_time = parse_iso(st_str)
            end_time   = parse_iso(et_str)
            if not start_time or not end_time:
                return self._err("时间格式不合法，请使用 ISO 8601 格式")
            if start_time > end_time:
                return self._err("start_time 不能晚于 end_time")
            snapshots = query_capacity(start_time, end_time, cluster_filter)
            return self._ok({"count": len(snapshots), "snapshots": snapshots})

        if path == "/api/v1/pod/events":
            return self._pod_events(params)

        if path == "/api/v1/pod/spec":
            return self._pod_spec(params)

        # 远程集群聚合查询：并发 fan-out 所有 REMOTE_HISTORY_TARGETS
        if path == "/api/v1/envs/remote-history":
            return self._remote_history_fanout(params)

        # 远程集群代理：/api/v1/envs/history/<cluster>
        # 只在配置了该集群时才接管，避免遮挡未来的本地子路由（如 /github）
        if path.startswith("/api/v1/envs/history/"):
            remote_cluster = path[len("/api/v1/envs/history/"):]
            if remote_cluster in REMOTE_HISTORY_TARGETS:
                return self._remote_history(remote_cluster, params)

        if path in ("/api/v1/envs/history", "/api/v1/envs/history/atomgit"):
            st_str = params.get("start_time", [None])[0]
            et_str = params.get("end_time",   [None])[0]
            if not st_str or not et_str:
                return self._err("start_time 和 end_time 为必填参数，格式: 2026-06-10T00:00:00Z")

            start_time = parse_iso(st_str)
            end_time   = parse_iso(et_str)
            if not start_time or not end_time:
                return self._err("时间格式不合法，请使用 ISO 8601 格式")
            if start_time > end_time:
                return self._err("start_time 不能晚于 end_time")

            status_filter  = params.get("status",      [])
            match_mode     = params.get("match_mode",  ["created"])[0]
            name_prefix    = params.get("name_prefix", [None])[0]
            cluster_filter = params.get("cluster",     [None])[0]

            if match_mode not in ("created", "released", "overlap"):
                return self._err("match_mode 取值: created / released / overlap")

            is_atomgit = path.endswith("/atomgit")
            # /atomgit 路由固定只返回 atomgit-action 来源的记录；
            # 主路由支持可选 ?source= 过滤（如 source=buildkite），不传则返回全部来源（行为不变）
            source_filter = "atomgit-action" if is_atomgit else params.get("source", [None])[0]

            # 仅 /atomgit 路由支持分页；主路由保持原有全量返回行为不变
            limit = offset = None
            if is_atomgit:
                limit, offset = 1000, 0
                if params.get("limit"):
                    try:
                        limit = int(params["limit"][0])
                    except ValueError:
                        return self._err("limit 必须为整数")
                    if limit < 1 or limit > 5000:
                        return self._err("limit 取值范围: 1 ~ 5000")
                if params.get("offset"):
                    try:
                        offset = int(params["offset"][0])
                    except ValueError:
                        return self._err("offset 必须为整数")
                    if offset < 0:
                        return self._err("offset 不能为负数")

            result = query_history(
                start_time=start_time,
                end_time=end_time,
                status=status_filter,
                match_mode=match_mode,
                name_prefix=name_prefix,
                cluster_filter=cluster_filter,
                source_filter=source_filter,
                limit=limit,
                offset=offset,
            )

            if is_atomgit:
                clean_envs = [
                    {k: v for k, v in e.items() if not k.startswith("_")}
                    for e in result
                ]
                return self._ok({
                    "count": len(clean_envs),
                    "limit": limit,
                    "offset": offset,
                    "envs": clean_envs,
                })

            clean_envs = [
                {k: v for k, v in e.items() if not k.startswith("_")}
                for e in result
            ]
            return self._ok({"count": len(clean_envs), "envs": clean_envs})

        self._err("not found", 404)


# ──────────────────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────────────────

if __name__ == "__main__":
    log.info(f"启动模式: {MODE}, 集群: [{CLUSTER_ID or 'local'}]")

    if ER_CROSS_ENRICH_ONLY:
        # Karmada CP ER 跨写模式：不 watch pod / 不采集容量（避免与成员集群
        # collector 的记录重复），只周期性查本面 ER 并跨写 -workflow 记录。
        # 不启动 cleanup（全局 DELETE 不按 cluster 过滤，保留期由 api/standalone 管）。
        if MODE not in ("collector", "standalone"):
            log.error(f"ER_CROSS_ENRICH_ONLY 需要 MODE=collector/standalone（当前 {MODE}），"
                      "否则 k8s 客户端不会初始化，线程将空转")
            sys.exit(1)
        log.info("ER 跨集群补写模式（Karmada CP），仅同步 EphemeralRunner …")
        # CP 分支同样要武装 watchdog：event-sync 是白名单命中率最高的来源，
        # 挂死无人检出等于这个分支白跑（watchdog_check 在 CP 模式只查 event）。
        threading.Thread(target=_watcher_watchdog, daemon=True, name="watcher-watchdog").start()
        threading.Thread(target=_runner_sync_loop, daemon=True, name="runner-sync").start()
        # arc-fed 排队时间线：binding 只在 CP 面，同一 collector 顺带采集
        threading.Thread(target=_binding_sync_loop, daemon=True, name="binding-sync").start()
        # Pod Event：CP 创建的 Pod 名就是 <任务ID>-pod，正是白名单要收的对象；
        # 卡在 CP 未派发的 Pod，Event 只存在于本面，这条分支漏掉就丢一半价值。
        threading.Thread(target=_event_sync_loop, daemon=True, name="event-sync").start()
        threading.Event().wait()

    if MODE in ("collector", "standalone"):
        # watchdog 必须先于 DB 加载与初始扫描启动：_initial_scan /
        # _load_uids_from_db 仍可能长时间阻塞（慢 DB 查询、远端 API 慢），
        # 虽然现在 K8s LIST 已带 _request_timeout，但 watchdog 是最后一道
        # 自愈防线——先武装，任何卡死都能在阈值内退出重启（2026-12-10
        # 事故：5 个 collector 静默 4.5h，#55）。
        threading.Thread(target=_watcher_watchdog, daemon=True, name="watcher-watchdog").start()
        _load_uids_from_db()
        _initial_scan()
        threading.Thread(target=_watch_loop, daemon=True, name="watcher").start()
        threading.Thread(target=_flush_loop, daemon=True, name="flush").start()
        threading.Thread(target=_runner_sync_loop, daemon=True, name="runner-sync").start()
        threading.Thread(target=_capacity_loop, daemon=True, name="capacity").start()
        threading.Thread(target=_event_sync_loop, daemon=True, name="event-sync").start()

    if MODE in ("api", "standalone"):
        threading.Thread(target=_cleanup_loop, daemon=True, name="cleanup").start()
        log.info(f"HTTP 服务启动，端口 {PORT}")
        server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
        server.serve_forever()
    else:
        threading.Thread(target=_cleanup_loop, daemon=True, name="cleanup").start()
        log.info("collector 模式运行中，等待 Pod 事件 …")
        threading.Event().wait()
