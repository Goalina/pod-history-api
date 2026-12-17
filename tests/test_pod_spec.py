# Pod spec 快照（pod_spec_snapshot）单元测试。
#
# 与 test_event_sync.py 同一做法：exec server.py 到独立命名空间，只测纯逻辑
# + fake DB，不依赖真实 K8s / Postgres。
#
# 运行：
#     python3 tests/test_pod_spec.py
#     pytest tests/test_pod_spec.py
#
# 覆盖：
# 1. 脱敏：剥 status/managedFields，保留 annotations/labels，env value 清空
# 2. 白名单：同 Pod Event（^\d+-pod$ / ^lease-env-），-workflow / SKIP_NS 拒绝
# 3. 只存首次：seen 守卫 + ON CONFLICT DO NOTHING；写失败不推进 seen
# 4. 清理：_cleanup_old_history 同步删 pod_spec_snapshot
# 5. 查询：query_pod_spec / Handler._pod_spec
import json
import os
from datetime import datetime, timedelta, timezone

os.environ.setdefault("MODE", "api")
os.environ.setdefault("DATABASE_URL", "postgresql://unused@localhost/unused")

_SERVER_PY = os.path.join(os.path.dirname(__file__), "..", "server.py")


def _load_server_ns():
    src = open(_SERVER_PY, encoding="utf-8").read()
    src = src.replace("\n_init_db()\n", "\n# _init_db()  # neutralized for test\n")
    ns = {"__name__": "server_under_test"}
    exec(compile(src, "server.py", "exec"), ns)  # noqa: S102
    return ns


def _pod_dict(name="1582337754756571143-pod", ns="argo", uid="pod-uid-1",
              creation=None):
    if creation is None:
        creation = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": ns,
            "uid": uid,
            "creationTimestamp": creation,
            "annotations": {
                "workflow-ref": "org/repo/.github/workflows/ci.yml@main",
                "kubectl.kubernetes.io/last-applied-configuration": "{\"secret\":\"x\"}",
                "ci.example.com/api-token": "leak-me",
            },
            "labels": {"run-id": "12345"},
            "managedFields": [{"manager": "kube-controller-manager"}],
            "resourceVersion": "999",
        },
        "spec": {
            "nodeSelector": {"pool": "npu"},
            "containers": [{
                "name": "main",
                "image": "swr.example/ci:latest",
                "env": [
                    {"name": "TOKEN", "value": "secret-value"},
                    {"name": "FROM_SECRET",
                     "valueFrom": {"secretKeyRef": {"name": "s", "key": "k"}}},
                ],
                "livenessProbe": {"httpGet": {"httpHeaders": [
                    {"name": "Authorization", "value": "Bearer leak"},
                ]}},
                "lifecycle": {"postStart": {"httpGet": {"httpHeaders": [
                    {"name": "X-Token", "value": "lifecycle-leak"},
                ]}}},
            }],
            "initContainers": [{
                "name": "init",
                "env": [{"name": "PASS", "value": "p"}],
            }],
        },
        "status": {"phase": "Pending"},
    }


# ── 1. 脱敏 ──────────────────────────────────────────────────────────────
def test_sanitize_strips_status_managed_fields_and_masks_env():
    ns = _load_server_ns()
    raw = _pod_dict()
    clean = ns["_sanitize_pod_spec"](raw)

    assert "status" not in clean
    assert "managedFields" not in clean["metadata"]
    # annotations / labels 保留，但 last-applied 与敏感 key 必须剥掉
    assert clean["metadata"]["annotations"] == {
        "workflow-ref": "org/repo/.github/workflows/ci.yml@main"
    }, clean["metadata"]["annotations"]
    assert clean["metadata"]["labels"] == raw["metadata"]["labels"]
    # probe 的 httpHeaders.value 清空
    hdr = clean["spec"]["containers"][0]["livenessProbe"]["httpGet"]["httpHeaders"][0]
    assert hdr == {"name": "Authorization", "value": ""}, hdr
    hook_hdr = clean["spec"]["containers"][0]["lifecycle"]["postStart"]["httpGet"]["httpHeaders"][0]
    assert hook_hdr == {"name": "X-Token", "value": ""}, hook_hdr
    # env value 清空，key 与 valueFrom 保留
    envs = clean["spec"]["containers"][0]["env"]
    assert envs[0] == {"name": "TOKEN", "value": ""}, envs[0]
    assert envs[1]["valueFrom"]["secretKeyRef"]["key"] == "k"
    # initContainers 同样脱敏
    assert clean["spec"]["initContainers"][0]["env"][0]["value"] == ""
    # 输入不被原地修改
    assert raw["metadata"]["managedFields"] == [{"manager": "kube-controller-manager"}]
    assert "kubectl.kubernetes.io/last-applied-configuration" in raw["metadata"]["annotations"]
    assert raw["metadata"]["annotations"]["ci.example.com/api-token"] == "leak-me"
    assert raw["spec"]["containers"][0]["env"][0]["value"] == "secret-value"
    assert raw["spec"]["containers"][0]["livenessProbe"]["httpGet"]["httpHeaders"][0]["value"] == "Bearer leak"
    assert raw["spec"]["containers"][0]["lifecycle"]["postStart"]["httpGet"]["httpHeaders"][0]["value"] == "lifecycle-leak"
    assert raw["status"]["phase"] == "Pending"


def test_pod_spec_record_skips_pods_older_than_retention():
    ns = _load_server_ns()
    old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
    assert ns["_pod_spec_record"](_pod_dict(creation=old), "c") is None


# ── 2. 白名单 / 记录构造 ─────────────────────────────────────────────────
def test_pod_spec_record_whitelist_matches_event_whitelist():
    ns = _load_server_ns()
    for name in ["1582337754756571143-pod",
                 "lease-env-fe6c0-480658cdc2ddd2cc17a934b6e40b96b3-main-0"]:
        raw = _pod_dict(name=name, uid="u-" + name)
        rec = ns["_pod_spec_record"](raw, "cn12-001")
        assert rec, name
        assert rec["env_id"] == "u-" + name
        assert rec["cluster"] == "cn12-001"
        assert rec["namespace"] == "argo"
        assert rec["name"] == name
        assert rec["created_at"] == ns["_event_ts"](
            raw["metadata"]["creationTimestamp"]), rec["created_at"]
        spec = json.loads(rec["spec"])
        assert "status" not in spec and "managedFields" not in spec["metadata"]

    for name in ["runner-abc-workflow", "linux-aarch64-x-listener",
                 "1582337754756571143-podx"]:
        assert ns["_pod_spec_record"](_pod_dict(name=name), "c") is None, name
    assert ns["_pod_spec_record"](_pod_dict(ns="kube-system"), "c") is None
    # 无 uid 的 Pod 不能当 env_id 关联
    assert ns["_pod_spec_record"](_pod_dict(uid=""), "c") is None


# ── 3. 只存首次 + 失败重试 ───────────────────────────────────────────────
def test_maybe_save_only_inserts_once_per_env_id():
    ns = _load_server_ns()
    saved = []
    ns["_insert_pod_spec"] = lambda rec: saved.append(rec)

    pod = ns["k8s_client"].V1Pod(
        metadata=ns["k8s_client"].V1ObjectMeta(
            name="1582337754756571143-pod", namespace="argo",
            uid="pod-uid-1",
            annotations={"workflow-ref": "x"},
            labels={"run-id": "1"},
            managed_fields=[ns["k8s_client"].V1ManagedFieldsEntry(manager="m")],
        ),
        spec=ns["k8s_client"].V1PodSpec(
            containers=[ns["k8s_client"].V1Container(
                name="main", image="img",
                env=[ns["k8s_client"].V1EnvVar(name="TOKEN", value="secret")],
            )],
        ),
    )
    ns["_maybe_save_pod_spec"](pod)
    ns["_maybe_save_pod_spec"](pod)
    assert len(saved) == 1, f"同一 env_id 只能写一次，实际 {len(saved)}"
    spec = json.loads(saved[0]["spec"])
    assert spec["spec"]["containers"][0]["env"][0]["value"] == ""
    assert spec["metadata"]["annotations"] == {"workflow-ref": "x"}

    # 非白名单 Pod 不写
    other = ns["k8s_client"].V1Pod(metadata=ns["k8s_client"].V1ObjectMeta(
        name="runner-abc-workflow", namespace="argo", uid="u-2"))
    ns["_maybe_save_pod_spec"](other)
    assert len(saved) == 1


def test_maybe_save_marks_seen_for_old_pod_without_insert():
    ns = _load_server_ns()
    saved = []
    ns["_insert_pod_spec"] = lambda rec: saved.append(rec)
    old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
    pod = ns["k8s_client"].V1Pod(metadata=ns["k8s_client"].V1ObjectMeta(
        name="1-pod", namespace="argo", uid="u-old",
        creation_timestamp=old))
    calls = []
    real = ns["_pod_spec_record_from_pod"]
    ns["_pod_spec_record_from_pod"] = lambda p: (calls.append(1), real(p))[1]
    ns["_maybe_save_pod_spec"](pod)
    ns["_maybe_save_pod_spec"](pod)
    assert not saved
    assert len(calls) == 1 and "u-old" in ns["_pod_spec_seen"]


def test_maybe_save_failure_not_marked_seen():
    ns = _load_server_ns()
    attempts = {"n": 0}

    def boom(_rec):
        attempts["n"] += 1
        raise RuntimeError("db down")

    ns["_insert_pod_spec"] = boom
    pod = ns["k8s_client"].V1Pod(metadata=ns["k8s_client"].V1ObjectMeta(
        name="1-pod", namespace="argo", uid="u-retry"))
    ns["_maybe_save_pod_spec"](pod)  # 吞掉异常，不杀 watcher
    ns["_maybe_save_pod_spec"](pod)
    assert attempts["n"] == 2, "写失败不能标记已存，下一事件必须重试"


def test_insert_sql_is_first_only():
    ns = _load_server_ns()
    assert "ON CONFLICT (env_id) DO NOTHING" in ns["_POD_SPEC_INSERT_SQL"]


# ── 3b. seen 集合按保留期修剪 ────────────────────────────────────────────
def test_prune_pod_spec_seen_drops_expired_entries():
    ns = _load_server_ns()
    now = 10_000_000.0
    ns["_pod_spec_seen"].update({
        "old": now - 31 * 86400,
        "new": now - 1 * 86400,
    })
    ns["_prune_pod_spec_seen"](now)
    assert "old" not in ns["_pod_spec_seen"]
    assert "new" in ns["_pod_spec_seen"]


# ── 3c. 采集钩子 / 迁移 / 清理 / 查询边界 ───────────────────────────────
def test_initial_scan_saves_spec_for_whitelisted_pod():
    ns = _load_server_ns()
    k8s = ns["k8s_client"]
    recent = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
    pod = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="1582337754756571143-pod", namespace="argo",
            uid="u-pending", creation_timestamp=recent),
        status=k8s.V1PodStatus(phase="Pending"),
    )
    old_pod = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="1582337754756571144-pod", namespace="argo",
            uid="u-old", creation_timestamp=old),
        status=k8s.V1PodStatus(phase="Succeeded"),
    )
    ns["_k8s_core"] = type("Core", (), {
        "list_pod_for_all_namespaces":
            staticmethod(lambda **kw: type("L", (), {"items": [pod, old_pod]})()),
    })()
    ns["_extract_record"] = lambda _p: None
    inserted = []
    ns["_insert_pod_specs"] = lambda recs: inserted.extend(recs)
    ns["_initial_scan"]()
    assert len(inserted) == 1 and inserted[0]["env_id"] == "u-pending"


def test_watch_loop_calls_maybe_save_pod_spec():
    ns = _load_server_ns()
    k8s = ns["k8s_client"]
    pod = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="1582337754756571143-pod", namespace="argo",
            uid="u-watch", resource_version="5"),
        status=k8s.V1PodStatus(phase="Unknown"),
    )

    class FakeWatch:
        def stream(self, *_a, **_kw):
            yield {"type": "ADDED", "object": pod}
            raise KeyboardInterrupt

    ns["k8s_watch"] = type("W", (), {"Watch": FakeWatch})
    ns["_k8s_core"] = type("Core", (), {
        "list_pod_for_all_namespaces": staticmethod(lambda **kw: None),
    })()
    ns["_last_resource_version"] = "1"  # 跳过 _reconcile
    ns["_extract_record"] = lambda _p: None
    seen = []
    ns["_maybe_save_pod_spec"] = lambda p: seen.append(p)
    try:
        ns["_watch_loop"]()
    except KeyboardInterrupt:
        pass
    assert len(seen) == 1 and seen[0] is pod


def test_init_db_creates_pod_spec_table_and_index():
    ns = _load_server_ns()
    executed = []

    class FakeCur:
        def execute(self, sql, params=None):
            executed.append(sql)

        def fetchone(self):
            return (0,)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class FakeConn:
        autocommit = False

        def cursor(self):
            return FakeCur()

        def close(self):
            pass

    class FakePg:
        class pool:
            @staticmethod
            def ThreadedConnectionPool(*a, **kw):
                return None

        @staticmethod
        def connect(_dsn):
            return FakeConn()

    ns["psycopg2"] = FakePg
    ns["_acquire_migration_lock"] = lambda _m: True
    ns["_schema_ready"] = lambda _c: True
    ns["_event_schema_ready"] = lambda _c: True
    ns["_pod_spec_schema_ready"] = lambda _c: True
    ns["_ensure_indexes"] = lambda _c: None
    ns["_ensure_event_indexes"] = lambda _c: None
    ns["_init_db"]()
    assert any("CREATE TABLE IF NOT EXISTS pod_spec_snapshot" in s for s in executed), executed
    assert any("ALTER TABLE pod_spec_snapshot SET" in s for s in executed), executed
    assert any("idx_pod_spec_created" in s and "CONCURRENTLY" in s
               for s in executed), executed


def test_insert_uses_connection_pool():
    ns = _load_server_ns()
    executed = []

    class FakeCur:
        def execute(self, sql, params):
            executed.append((sql, params))

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    conn = type("C", (), {
        "cursor": lambda self: FakeCur(),
        "commit": lambda self: executed.append("commit"),
    })()
    put = []
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: put.append(error)
    ns["_insert_pod_spec"]({
        "env_id": "u1", "cluster": "c", "namespace": "ns", "name": "1-pod",
        "spec": "{}", "created_at": "2026-12-15T10:00:00+00:00",
        "_updated_at": "2026-12-15T10:00:00+00:00",
    })
    assert "commit" in executed and put == [False]
    sql, params = executed[0]
    assert "pod_spec_snapshot" in sql and params[0] == "u1"


def test_insert_pod_specs_batch_uses_execute_values():
    ns = _load_server_ns()
    calls = []

    class FakeExtras:
        @staticmethod
        def execute_values(cur, sql, rows, page_size=500):
            calls.append((sql, rows, page_size))

    ns["psycopg2"] = type("PG", (), {"extras": FakeExtras})()
    conn = type("C", (), {"cursor": lambda self: type("Cur", (), {
        "__enter__": lambda s: s, "__exit__": lambda s, *a: False})(),
        "commit": lambda self: None})()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None
    rec = {"env_id": "u1", "cluster": "c", "namespace": "ns", "name": "1-pod",
           "spec": "{}", "created_at": "2026-12-15T10:00:00+00:00",
           "_updated_at": "2026-12-15T10:00:00+00:00"}
    ns["_insert_pod_specs"]([rec, {**rec, "env_id": "u2"}])
    assert calls and "ON CONFLICT (env_id) DO NOTHING" in calls[0][0]
    assert len(calls[0][1]) == 2 and calls[0][1][0][0] == "u1"


def test_maybe_prune_pod_spec_seen_runs_at_interval():
    ns = _load_server_ns()
    now = 10_000_000.0
    ns["_pod_spec_seen"].clear()
    ns["_pod_spec_seen"].update({"old": now - 31 * 86400})
    ns["_pod_spec_last_prune"] = now - 10  # 未到间隔，不修剪
    ns["_maybe_prune_pod_spec_seen"](now)
    assert "old" in ns["_pod_spec_seen"]
    ns["_maybe_prune_pod_spec_seen"](now + 3600)
    assert "old" not in ns["_pod_spec_seen"]


# ── 4. 清理 ──────────────────────────────────────────────────────────────
def test_cleanup_old_history_also_deletes_pod_spec():
    ns = _load_server_ns()
    statements = []

    class FakeCur:
        rowcount = 0

        def execute(self, sql, params=None):
            statements.append((sql, params))

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    conn = type("C", (), {
        "cursor": lambda self: FakeCur(),
        "commit": lambda self: None,
    })()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None
    ns["_cleanup_old_history"]()
    spec_dels = [(s, p) for s, p in statements
                 if "DELETE FROM pod_spec_snapshot" in s]
    assert spec_dels, statements
    assert "created_at <" in spec_dels[0][0]
    assert spec_dels[0][1] == (spec_dels[0][1][0],) and spec_dels[0][1][0].endswith("+00:00")


# ── 5. 查询接口 ──────────────────────────────────────────────────────────
def test_query_pod_spec_returns_parsed_spec():
    ns = _load_server_ns()
    row = ("cn12-001", "argo", "1-pod",
           json.dumps({"metadata": {"name": "1-pod"}}),
           "2026-12-15T10:00:00+00:00")

    class FakeCur:
        def execute(self, sql, params):
            assert "pod_spec_snapshot" in sql and params == ("u1",)

        def fetchone(self):
            return row

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    conn = type("C", (), {"cursor": lambda self: FakeCur(),
                          "commit": lambda self: None})()
    ns["_get_conn"] = lambda: conn
    ns["_put_conn"] = lambda c, error=False: None
    got = ns["query_pod_spec"]("u1")
    assert got["env_id"] == "u1"
    assert got["cluster"] == "cn12-001"
    assert got["spec"] == {"metadata": {"name": "1-pod"}}
    assert got["created_at"] == "2026-12-15T10:00:00+00:00"

    # 不存在 → None
    class EmptyCur(FakeCur):
        def execute(self, sql, params):
            assert "pod_spec_snapshot" in sql

        def fetchone(self):
            return None

    conn2 = type("C", (), {"cursor": lambda self: EmptyCur(),
                           "commit": lambda self: None})()
    ns["_get_conn"] = lambda: conn2
    assert ns["query_pod_spec"]("nope") is None

    # 存量坏 JSON 回退为原始字符串，不 500
    class BadCur(FakeCur):
        def execute(self, sql, params):
            pass

        def fetchone(self):
            return ("c", "ns", "1-pod", "not-json", "2026-12-15T10:00:00+00:00")

    conn3 = type("C", (), {"cursor": lambda self: BadCur(),
                           "commit": lambda self: None})()
    ns["_get_conn"] = lambda: conn3
    assert ns["query_pod_spec"]("u1")["spec"] == "not-json"


def test_handler_pod_spec_validates_env_id():
    ns = _load_server_ns()
    ok_calls = []
    err_calls = []

    class FakeHandler:
        def _ok(self, data, status=200):
            ok_calls.append((data, status))
            return data

        def _err(self, msg, status=400, list_key="envs", null_list=False):
            err_calls.append((msg, status, list_key, null_list))
            return None

    h = FakeHandler()
    ns["Handler"]._pod_spec(h, {})
    assert err_calls and err_calls[0][1] == 400 and err_calls[0][2] == "spec"
    assert err_calls[0][3] is True

    ns["query_pod_spec"] = lambda env_id: None
    ns["Handler"]._pod_spec(h, {"env_id": ["missing"]})
    assert err_calls[-1][1] == 404

    ns["query_pod_spec"] = lambda env_id: {"env_id": env_id, "spec": {}}
    ns["Handler"]._pod_spec(h, {"env_id": ["u1"]})
    assert ok_calls and ok_calls[-1][0]["env_id"] == "u1"

    # 真实 Handler._err：错误体 spec 为 null（不是 []）
    h2 = object.__new__(ns["Handler"])
    bodies = []
    h2._ok = lambda data, status=200: bodies.append((data, status))
    ns["Handler"]._err(h2, "bad", 400, "spec", True)
    assert bodies[-1][0] == {"error": "bad", "count": 0, "spec": None}


if __name__ == "__main__":
    import traceback
    failed = 0
    fns = [(k, v) for k, v in sorted(globals().items())
           if k.startswith("test_") and callable(v)]
    for name, fn in fns:
        try:
            fn()
            print(f"  PASS {name}")
        except Exception:
            failed += 1
            print(f"  FAIL {name}")
            traceback.print_exc()
    print("OK" if not failed else f"{failed} FAILED")
    raise SystemExit(1 if failed else 0)
